package ticketview

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Graph builds a bounded graph around a visible ticket.
func (c *View) Graph(ctx context.Context, sc Scope, p rpc.GraphParams) (any, error) {
	g, _, err := c.graphWalk(ctx, sc, p)
	if err != nil {
		return nil, err
	}
	return g, nil
}

// graphWalk builds the graph and returns the thread of every node it read,
// so the timeline (JOB-1103) reads history once.
func (c *View) graphWalk(ctx context.Context, sc Scope, p rpc.GraphParams) (rpc.GraphResult, map[string]store.Thread, error) {
	if p.Limit < 0 || p.Limit > 2000 {
		return rpc.GraphResult{}, nil, fmt.Errorf("%w: graph limit must be between 1 and 2000", domain.ErrInvalid)
	}
	if p.Limit == 0 {
		p.Limit = 500
	}
	id, err := c.traceReference(ctx, sc, p.ID)
	if err != nil {
		return rpc.GraphResult{}, nil, err
	}
	threads := map[string]store.Thread{}
	creators := creatorMemo{}
	root, err := c.topTicket(ctx, sc, id, creators)
	if err != nil {
		return rpc.GraphResult{}, nil, err
	}
	out := rpc.GraphResult{Root: root, Requested: id, Nodes: []rpc.GraphNode{}, Relations: []rpc.GraphRelation{}, External: []rpc.GraphExternal{}}
	cfg := c.Config()
	queue := []string{id}
	seen := map[string]bool{id: true}
	relations := map[rpc.GraphRelation]bool{}
	enqueue := func(ids ...string) {
		for _, next := range ids {
			if !seen[next] {
				seen[next] = true
				if len(queue) < p.Limit {
					queue = append(queue, next)
				} else {
					out.Truncated = true
				}
			}
		}
	}
	connect := func(from, to, kind string) {
		if from == "" || to == "" || from == to {
			return
		}
		r := rpc.GraphRelation{From: from, To: to, Kind: kind}
		if !relations[r] {
			relations[r] = true
			out.Relations = append(out.Relations, r)
		}
		enqueue(from, to)
	}
	// Wait relations (#1091): one per waiting ticket and target, the
	// newest wait winning. An external target is a node of its own.
	waitAt := map[[2]string]int{}
	externals := map[string]int{}
	connectWait := func(w graphWait) {
		r := w.rel
		if w.ext == nil {
			if r.To == r.From {
				return
			}
			if _, err := c.Store.Get(ctx, r.To); err != nil {
				return // a wait on a ticket that does not exist has nothing to show
			}
			enqueue(r.To)
		} else if i, ok := externals[w.ext.ID]; ok {
			if r.Since.Before(out.External[i].At) {
				out.External[i].At = r.Since
			}
		} else {
			externals[w.ext.ID] = len(out.External)
			e := *w.ext
			e.At = r.Since
			out.External = append(out.External, e)
		}
		key := [2]string{r.From, r.To}
		if i, ok := waitAt[key]; ok {
			out.Relations[i] = r
			return
		}
		waitAt[key] = len(out.Relations)
		out.Relations = append(out.Relations, r)
	}
	for i := 0; i < len(queue); i++ {
		t, err := c.Store.Get(ctx, queue[i])
		if err != nil {
			return rpc.GraphResult{}, nil, err
		}
		if !sc.Admin && t.Project != sc.Project {
			if i == 0 {
				return rpc.GraphResult{}, nil, fmt.Errorf("%w: ticket belongs to another project", rpc.ErrForbidden)
			}
			continue
		}
		th, err := c.Store.Thread(ctx, t.ID, store.AllParts)
		if err != nil {
			return rpc.GraphResult{}, nil, err
		}
		threads[t.ID] = th
		out.Nodes = append(out.Nodes, rpc.GraphNode{Ticket: t, Links: graphLinks(cfg, t, th.Comments)})
		connect(t.ParentID, t.ID, "parent")
		for _, edge := range th.Edges {
			connect(edge.From, edge.To, string(edge.Kind))
		}
		for _, w := range graphWaits(cfg, t, th) {
			connectWait(w)
		}
		// A created relation is found from both sides (JOB-190): from the
		// holder to what it created, and from the ticket to what its
		// creator held, so every member of a graph reaches the same set.
		held, err := creators.of(ctx, c, t)
		if err != nil {
			return rpc.GraphResult{}, nil, err
		}
		for _, holder := range held {
			connect(holder, t.ID, "created")
		}
		kids, err := c.childIDs(ctx, t.ID, holdWindows(th.History, c.Now()))
		if err != nil {
			return rpc.GraphResult{}, nil, err
		}
		for _, kid := range kids {
			child, err := c.Store.Get(ctx, kid)
			if err != nil {
				return rpc.GraphResult{}, nil, err
			}
			kind := "created"
			if child.ParentID == t.ID {
				kind = "parent"
			}
			connect(t.ID, kid, kind)
		}
	}
	// A bounded graph never contains dangling or out-of-scope endpoints.
	out.Relations = slices.DeleteFunc(out.Relations, func(r rpc.GraphRelation) bool {
		_, from := threads[r.From]
		_, to := threads[r.To]
		_, external := externals[r.To]
		return !from || !to && !external
	})
	return out, threads, nil
}

const githubLinkPattern = `^https://github\.com/[\w.-]+/[\w.-]+/(?:issues|pull)/\d+`

var trackerLink = regexp.MustCompile(githubLinkPattern + `|^https://linear\.app/[\w./%+-]+`)

func scanLinks(pattern *regexp.Regexp, body string, comments []domain.Comment, add func(string)) {
	scan := func(text string) {
		for _, raw := range domain.LinkCandidates(text) {
			if link := pattern.FindString(raw); link != "" {
				add(link)
			}
		}
	}
	scan(body)
	for _, cm := range comments {
		scan(cm.Body)
	}
}

func graphLinks(cfg *config.Config, t domain.Ticket, comments []domain.Comment) []string {
	out := []string{}
	add := func(raw string) {
		u, err := url.Parse(raw)
		if err == nil && (u.Scheme == "https" || u.Scheme == "http") && u.Host != "" && !slices.Contains(out, raw) {
			out = append(out, raw)
		}
	}
	var meta struct {
		GitHub struct {
			Repo  string      `json:"repo"`
			Issue json.Number `json:"issue"`
			PR    json.Number `json:"pr"`
		} `json:"github"`
		Linear struct {
			Issue      string `json:"issue"`
			Identifier string `json:"identifier"`
			Workspace  string `json:"workspace"`
			URL        string `json:"url"`
		} `json:"linear"`
	}
	if len(t.Meta) == 0 || json.Unmarshal(t.Meta, &meta) == nil {
		gh, ln := meta.GitHub, meta.Linear
		if t.Kind == domain.KindRun {
			if f, err := domain.DecodeFields[domain.RunFields](t); err == nil {
				gh.Repo = cmp.Or(gh.Repo, f.Vars["repo"])
				gh.PR = cmp.Or(gh.PR, json.Number(f.Vars["pr"]))
				ln.Issue = cmp.Or(ln.Issue, f.Vars["issue"])
			}
		}
		if gh.Repo != "" {
			if _, err := gh.Issue.Int64(); err == nil {
				add("https://github.com/" + gh.Repo + "/issues/" + gh.Issue.String())
			}
			if _, err := gh.PR.Int64(); err == nil {
				add("https://github.com/" + gh.Repo + "/pull/" + gh.PR.String())
			}
		}
		if ln.URL != "" {
			add(ln.URL)
		} else if key := cmp.Or(ln.Issue, ln.Identifier); key != "" {
			add(linearIssueURL(cfg, t.Project, key, ln.Workspace))
		}
	}
	scanLinks(trackerLink, t.Body, comments, add)
	return out
}

// stepPRComment is the handoff line a step records for its PR: "PR <url>
// head <sha>" at the start of a line (the pr-work prompts, JOB-131). A PR
// merely mentioned in a comment does not match.
var stepPRComment = regexp.MustCompile(`(?m)^PR (https://github\.com/[\w.-]+/[\w.-]+/pull/\d+)(?:\s|$)`)

// appendStepPRLinks adds the PRs a step records itself: those its wait conditions
// watch (structured, set right after the PR is opened) and those it
// announced with a "PR <url>" comment. It never reads an issue number or
// a casual mention.
func appendStepPRLinks(out []string, t domain.Ticket, comments []domain.Comment) []string {
	add := func(link string) {
		if !slices.Contains(out, link) {
			out = append(out, link)
		}
	}
	if w := domain.WaitOf(t); w != nil {
		for _, cd := range w.Conds {
			if cd.Repo != "" && cd.PR > 0 {
				add(fmt.Sprintf("https://github.com/%s/pull/%d", cd.Repo, cd.PR))
			}
		}
	}
	for _, cm := range comments {
		for _, m := range stepPRComment.FindAllStringSubmatch(cm.Body, -1) {
			add(m[1])
		}
	}
	return out
}

// RunLinks returns a run's links: what its vars and meta name, plus the PRs
// its steps recorded after it started (JOB-131), in step order. The state
// tells "no PR yet" from "could not tell" (#1294): a step whose comments
// cannot be read, or a run with no steps to read, leaves the lookup
// incomplete, so with no PR found the state is unavailable, not none. A
// read error does not fail the call: the links found elsewhere still show.
// Only the caller's cancelled context does.
func (c *View) RunLinks(ctx context.Context, run domain.Ticket, steps []domain.Ticket) ([]string, string, error) {
	links := graphLinks(c.Config(), run, nil)
	complete := len(steps) > 0
	for _, s := range steps {
		th, err := c.Store.Thread(ctx, s.ID, store.Parts{Comments: true})
		if err != nil {
			if ctx.Err() != nil {
				return nil, "", err
			}
			c.Log.WarnContext(ctx, "run PR links: step comments unreadable", "run", run.ID, "step", s.ID, "err", err)
			complete = false
		}
		links = appendStepPRLinks(links, s, th.Comments)
	}
	state := rpc.PRNone
	switch {
	case slices.ContainsFunc(links, func(l string) bool { return strings.Contains(l, "/pull/") }):
		state = rpc.PRLinked
	case !complete:
		state = rpc.PRUnavailable
	}
	return links, state, nil
}
