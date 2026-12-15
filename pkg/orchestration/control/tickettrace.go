package control

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// ghLink matches GitHub issue and PR URLs in ticket bodies and comments.
var ghLink = regexp.MustCompile(githubLinkPattern)

const defaultTraceDepth = 5

// trace builds the chain from a ticket: its trigger, holders, links, and the
// tickets it led to. A child is a ticket whose parent is this one, or one a
// holder session created while it held this ticket. The second rule is what
// connects a plan ticket to the dev tickets its planner filed.
func (c *Controller) trace(ctx context.Context, sc scope, p rpc.TraceParams) (any, error) {
	id, err := c.traceReference(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	depth := p.Depth
	if depth <= 0 {
		depth = defaultTraceDepth
	}
	seen := map[string]bool{}
	return c.traceNode(ctx, id, depth, seen)
}

// traceReference resolves the current ticket, an id or an external reference
// without guessing between roots.
func (c *Controller) traceReference(ctx context.Context, sc scope, ref string) (string, error) {
	ref, err := c.current(ctx, sc, ref)
	if err != nil {
		return "", err
	}
	if _, err := c.store.Get(ctx, ref); err == nil {
		return ref, nil
	} else if !errors.Is(err, domain.ErrNotFound) {
		return "", err
	}
	filter := store.Filter{Limit: 10001}
	var prReference *regexp.Regexp
	if !sc.admin {
		filter.Project = sc.project
	}
	repo, number, github := strings.Cut(ref, "#")
	if !github {
		filter.MetaPack, filter.MetaKey, filter.MetaValue = "linear", "issue", strings.ToUpper(ref)
	} else {
		filter.Query = ref
		pattern := regexp.QuoteMeta(repo)
		if !strings.Contains(repo, "/") {
			pattern = `[\w.-]+/` + pattern
		}
		prReference = regexp.MustCompile(`(?i)(?:^|[^\w./-])` + pattern + `(?:#|/pull/|/issues/)` + regexp.QuoteMeta(number) + `(?:$|[^0-9])`)
	}
	tickets, err := c.store.List(ctx, filter)
	if err != nil {
		return "", err
	}
	if len(tickets) > 10000 {
		return "", fmt.Errorf("%w: reference search is too broad, use a ticket id", domain.ErrInvalid)
	}
	var root string
	for _, t := range tickets {
		if github {
			var m struct {
				GitHub map[string]any `json:"github"`
			}
			_ = json.Unmarshal(t.Meta, &m)
			actual := fmt.Sprint(m.GitHub["repo"])
			_, name, qualified := strings.Cut(actual, "/")
			matchesRepo := strings.EqualFold(repo, actual) || qualified && strings.EqualFold(repo, name)
			matchesNumber := number == fmt.Sprint(m.GitHub["pr"]) || number == fmt.Sprint(m.GitHub["issue"])
			if (!matchesRepo || !matchesNumber) && !prReference.MatchString(t.Title+"\n"+t.Body) {
				continue
			}
		}
		candidate := metaString(t.Meta, runMetaPack, "id")
		if candidate == "" {
			candidate = t.ID
			if t.Kind == domain.KindStep && t.ParentID != "" {
				candidate = t.ParentID
			}
		}
		if root != "" && candidate != root {
			return "", fmt.Errorf("%w: multiple roots reference %q, use a ticket id", domain.ErrConflict, ref)
		}
		root = candidate
	}
	if root == "" {
		return "", fmt.Errorf("%w: no ticket records reference %q", domain.ErrNotFound, ref)
	}
	return root, nil
}

func (c *Controller) traceNode(ctx context.Context, id string, depth int, seen map[string]bool) (rpc.TraceNode, error) {
	seen[id] = true
	t, err := c.store.Get(ctx, id)
	if err != nil {
		return rpc.TraceNode{}, err
	}
	n := rpc.TraceNode{
		Kind: t.Kind, CreatedAt: t.CreatedAt, UpdatedAt: t.UpdatedAt, ClosedAt: t.ClosedAt,
		ID: t.ID, Title: t.Title, Pool: t.Pool, Status: t.Status,
		Resolution: t.Resolution, CreatedBy: t.CreatedBy, Trigger: triggerName(t.Meta),
	}
	if t.Status == domain.StatusInProgress {
		n.Holder = t.Holder
	}
	th, err := c.store.Thread(ctx, id, store.AllParts)
	if err != nil {
		return n, err
	}
	n.Edges = th.Edges
	scanLinks(ghLink, t.Body, th.Comments, func(link string) {
		if !slices.Contains(n.Links, link) {
			n.Links = append(n.Links, link)
		}
	})
	windows := holdWindows(th.History, c.now())
	for _, w := range windows {
		if !slices.Contains(n.Holders, w.holder) {
			n.Holders = append(n.Holders, w.holder)
		}
	}
	if depth <= 1 {
		return n, nil
	}
	kids, err := c.childIDs(ctx, id, windows)
	if err != nil {
		return n, err
	}
	for _, k := range kids {
		if seen[k] {
			continue
		}
		child, err := c.traceNode(ctx, k, depth-1, seen)
		if err != nil {
			return n, err
		}
		n.Children = append(n.Children, child)
	}
	return n, nil
}

// holdWindow is one claim of a ticket, from claim to the next close,
// release or lease expiry.
type holdWindow struct {
	holder     string
	start, end time.Time
}

func (w holdWindow) contains(at time.Time) bool {
	return !at.Before(w.start) && !at.After(w.end)
}

func holdWindows(hist []store.HistoryEntry, now time.Time) []holdWindow {
	var out []holdWindow
	open := -1
	for _, h := range hist {
		switch h.Op {
		case "claim":
			if open >= 0 && out[open].holder == h.Actor {
				continue // re-claim by the same holder extends the window
			}
			if open >= 0 {
				out[open].end = h.At
			}
			out = append(out, holdWindow{holder: h.Actor, start: h.At, end: now})
			open = len(out) - 1
		case "close", "release", "lease_expired":
			if open >= 0 {
				out[open].end = h.At
				open = -1
			}
		}
	}
	return out
}

func (c *Controller) childIDs(ctx context.Context, id string, windows []holdWindow) ([]string, error) {
	var out []string
	kids, err := c.store.List(ctx, store.Filter{ParentID: id, Limit: store.NoLimit})
	if err != nil {
		return nil, err
	}
	for _, k := range kids {
		out = append(out, k.ID)
	}
	for _, w := range windows {
		made, err := c.store.List(ctx, store.Filter{CreatedBy: w.holder, Limit: store.NoLimit})
		if err != nil {
			return nil, err
		}
		for _, k := range made {
			if k.Kind == domain.KindSession || k.ID == id || slices.Contains(out, k.ID) {
				continue
			}
			if w.contains(k.CreatedAt) {
				out = append(out, k.ID)
			}
		}
	}
	return out, nil
}

func triggerName(meta json.RawMessage) string {
	var m struct {
		Trigger struct {
			Name string `json:"name"`
		} `json:"trigger"`
	}
	if len(meta) == 0 || json.Unmarshal(meta, &m) != nil {
		return ""
	}
	return m.Trigger.Name
}

// creatorIDs are the tickets t's creator held when it created t: childIDs
// read the other way, with the same rule (a hold window of the creator
// that contains the creation time, session tickets skipped). The parent
// is left out, parent_id already connects it.
func (c *Controller) creatorIDs(ctx context.Context, t domain.Ticket) ([]string, error) {
	if t.Kind == domain.KindSession || t.CreatedBy == "" {
		return nil, nil
	}
	held, err := c.store.HeldAt(ctx, t.CreatedBy, t.CreatedAt)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, id := range held {
		if id == t.ID || id == t.ParentID {
			continue
		}
		th, err := c.store.Thread(ctx, id, store.Parts{History: true})
		if err != nil {
			return nil, err
		}
		for _, w := range holdWindows(th.History, c.now()) {
			if w.holder == t.CreatedBy && w.contains(t.CreatedAt) {
				out = append(out, id)
				break
			}
		}
	}
	return out, nil
}

// creatorMemo remembers creatorIDs for one walk, so the climb to the top
// ticket and the walk itself read each ticket's creator once.
type creatorMemo map[string][]string

func (m creatorMemo) of(ctx context.Context, c *Controller, t domain.Ticket) ([]string, error) {
	if ids, ok := m[t.ID]; ok {
		return ids, nil
	}
	ids, err := c.creatorIDs(ctx, t)
	if err != nil {
		return nil, err
	}
	m[t.ID] = ids
	return ids, nil
}

// maxClimb bounds the tickets read looking for the top of a graph.
const maxClimb = 2000

// topTicket is the top of the graph id belongs to (JOB-190): the ticket
// reached by climbing parent and created links from id that has nothing
// above it. With several such tickets (a ticket created while its creator
// held two tickets, each with its own top) the oldest wins, then the
// lowest id, so the answer is the same whichever member is asked about.
// A ticket outside the caller's project is not climbed through. A cycle
// has no top: the oldest ticket in it is.
func (c *Controller) topTicket(ctx context.Context, sc scope, id string, creators creatorMemo) (string, error) {
	var oldest, top domain.Ticket
	visited := 0
	queue := []string{id}
	queued := map[string]bool{id: true}
	for i := 0; i < len(queue) && visited < maxClimb; i++ {
		t, err := c.store.Get(ctx, queue[i])
		if err != nil {
			if i > 0 && errors.Is(err, domain.ErrNotFound) {
				continue
			}
			return "", err
		}
		if !sc.admin && t.Project != sc.project {
			if i == 0 {
				return "", forbidden("ticket belongs to another project")
			}
			continue
		}
		visited++
		above, err := creators.of(ctx, c, t)
		if err != nil {
			return "", err
		}
		if t.ParentID != "" && t.ParentID != t.ID {
			above = append([]string{t.ParentID}, above...)
		}
		olderThan := func(other *domain.Ticket) bool {
			return other.ID == "" || t.CreatedAt.Before(other.CreatedAt) || t.CreatedAt.Equal(other.CreatedAt) && t.ID < other.ID
		}
		if olderThan(&oldest) {
			oldest = t
		}
		if len(above) == 0 && olderThan(&top) {
			top = t
		}
		for _, a := range above {
			if !queued[a] {
				queued[a] = true
				queue = append(queue, a)
			}
		}
	}
	return cmp.Or(top.ID, oldest.ID), nil
}
