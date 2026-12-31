package ticketview

import (
	"cmp"
	"context"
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

// Trace builds the chain from a ticket: its trigger, holders, links, and the
// tickets it led to. A child is a ticket whose parent is this one, or one a
// holder session created while it held this ticket. The second rule is what
// connects a plan ticket to the dev tickets its planner filed.
func (c *View) Trace(ctx context.Context, sc rpc.Whoami, p rpc.TraceParams) (any, error) {
	id, err := c.traceReference(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	depth := p.Depth
	if depth <= 0 {
		depth = defaultTraceDepth
	}
	if hide, err := c.hidden(ctx, sc, id); err != nil {
		return nil, err
	} else if hide {
		return nil, fmt.Errorf("%w: %s is outside %s's projects", rpc.ErrForbidden, id, sc.Actor)
	}
	seen := map[string]bool{}
	return c.traceNode(ctx, sc, id, depth, seen)
}

// hidden reports a ticket outside a project-limited Desk user's projects.
// Sessions trace across projects, so it hides nothing from them.
func (c *View) hidden(ctx context.Context, sc rpc.Whoami, id string) (bool, error) {
	if !sc.Admin || len(sc.Projects) == 0 {
		return false, nil
	}
	t, err := c.Store.Get(ctx, id)
	return err == nil && !sc.Sees(t.Project), err
}

// traceReference resolves the current ticket, an id or an external reference
// without guessing between roots.
func (c *View) traceReference(ctx context.Context, sc rpc.Whoami, ref string) (string, error) {
	if c.Current != nil {
		var err error
		ref, err = c.Current(ctx, sc, ref)
		if err != nil {
			return "", err
		}
	}
	if _, err := c.Store.Get(ctx, ref); err == nil {
		return ref, nil
	} else if !errors.Is(err, domain.ErrNotFound) {
		return "", err
	}
	filter := store.Filter{Limit: 10001}
	if !sc.Admin {
		filter.Project = sc.Project
	}
	filter.Projects = sc.Projects
	repo, number, github := strings.Cut(ref, "#")
	var prReference *regexp.Regexp
	if github {
		pattern := regexp.QuoteMeta(repo)
		if !strings.Contains(repo, "/") {
			pattern = `[\w.-]+/` + pattern
		}
		prReference = regexp.MustCompile(`(?i)(?:^|[^\w./-])` + pattern + `(?:#|/pull/|/issues/)` + regexp.QuoteMeta(number) + `(?:$|[^0-9])`)
	}
	// rootOf is the one root the tickets that reference ref lead to, or ""
	// when none does.
	rootOf := func(tickets []domain.Ticket) (string, error) {
		if len(tickets) > 10000 {
			return "", fmt.Errorf("%w: reference search is too broad, use a ticket id", domain.ErrInvalid)
		}
		var root string
		for _, t := range tickets {
			if github {
				gh, _ := domain.DecodeMeta[map[string]any](t.Meta, "github")
				actual := fmt.Sprint(gh["repo"])
				_, name, qualified := strings.Cut(actual, "/")
				matchesRepo := strings.EqualFold(repo, actual) || qualified && strings.EqualFold(repo, name)
				matchesNumber := number == fmt.Sprint(gh["pr"]) || number == fmt.Sprint(gh["issue"])
				if (!matchesRepo || !matchesNumber) && !prReference.MatchString(t.Title+"\n"+t.Body) {
					continue
				}
			}
			candidate := domain.MetaString(t.Meta, domain.MetaRun, "id")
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
		return root, nil
	}
	var root string
	if github {
		// ticket_meta is indexed, the text search reads every ticket
		// (JOB-240): search the text only when no ticket records the number.
		tickets, err := c.githubMetaTickets(ctx, filter, number)
		if err != nil {
			return "", err
		}
		if root, err = rootOf(tickets); err != nil {
			return "", err
		}
		filter.Query = ref
	} else {
		filter.MetaPack, filter.MetaKey, filter.MetaValue = "linear", "issue", strings.ToUpper(ref)
	}
	if root == "" {
		tickets, err := c.Store.List(ctx, filter)
		if err != nil {
			return "", err
		}
		if root, err = rootOf(tickets); err != nil {
			return "", err
		}
	}
	if root == "" {
		return "", fmt.Errorf("%w: no ticket records reference %q", domain.ErrNotFound, ref)
	}
	return root, nil
}

// githubMetaTickets lists the tickets whose meta.github.pr or issue is
// number.
func (c *View) githubMetaTickets(ctx context.Context, filter store.Filter, number string) ([]domain.Ticket, error) {
	var out []domain.Ticket
	seen := map[string]bool{}
	for _, key := range []string{"pr", "issue"} {
		filter.MetaPack, filter.MetaKey, filter.MetaValue = "github", key, number
		found, err := c.Store.List(ctx, filter)
		if err != nil {
			return nil, err
		}
		for _, t := range found {
			if !seen[t.ID] {
				seen[t.ID] = true
				out = append(out, t)
			}
		}
	}
	return out, nil
}

func (c *View) traceNode(ctx context.Context, sc rpc.Whoami, id string, depth int, seen map[string]bool) (rpc.TraceNode, error) {
	seen[id] = true
	t, err := c.Store.Get(ctx, id)
	if err != nil {
		return rpc.TraceNode{}, err
	}
	n := rpc.TraceNode{
		Kind: t.Kind, CreatedAt: t.CreatedAt, UpdatedAt: t.UpdatedAt, ClosedAt: t.ClosedAt,
		ID: t.ID, Title: t.Title, Pool: t.Pool, Status: t.Status,
		Resolution: t.Resolution, CreatedBy: t.CreatedBy, Trigger: domain.MetaString(t.Meta, "trigger", "name"),
	}
	if t.Status == domain.StatusInProgress {
		n.Holder = t.Holder
	}
	th, err := c.Store.Thread(ctx, id, store.AllParts)
	if err != nil {
		return n, err
	}
	n.Edges = th.Edges
	scanLinks(ghLink, t.Body, th.Comments, func(link string) {
		if !slices.Contains(n.Links, link) {
			n.Links = append(n.Links, link)
		}
	})
	windows := holdWindows(th.History, c.Now())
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
		if hide, err := c.hidden(ctx, sc, k); err != nil {
			return n, err
		} else if hide {
			continue
		}
		child, err := c.traceNode(ctx, sc, k, depth-1, seen)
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

// systemActor reports a creator that is not a holder session: the
// controller, an admin, a Desk user or an automation. They hold no tickets,
// so a hold-window lookup for them can only come back empty and costs a
// scan of the history (JOB-240).
func systemActor(actor string) bool {
	return actor == "" || actor == "controller" || actor == "admin" ||
		strings.HasPrefix(actor, "desk:") || strings.HasPrefix(actor, "automation:")
}

func (c *View) childIDs(ctx context.Context, id string, windows []holdWindow) ([]string, error) {
	var out []string
	kids, err := c.Store.List(ctx, store.Filter{ParentID: id, Limit: store.NoLimit})
	if err != nil {
		return nil, err
	}
	for _, k := range kids {
		out = append(out, k.ID)
	}
	for _, w := range windows {
		if systemActor(w.holder) {
			continue
		}
		// Created is [Since, Until) and a window ends inclusive.
		made, err := c.Store.List(ctx, store.Filter{
			CreatedBy: w.holder, Limit: store.NoLimit,
			Created: &store.TimeRange{Since: w.start, Until: w.end.Add(time.Nanosecond)},
		})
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

// creatorIDs are the tickets t's creator held when it created t: childIDs
// read the other way, with the same rule (a hold window of the creator
// that contains the creation time, session tickets skipped). The parent
// is left out, parent_id already connects it.
func (c *View) creatorIDs(ctx context.Context, t domain.Ticket) ([]string, error) {
	if t.Kind == domain.KindSession || systemActor(t.CreatedBy) {
		return nil, nil
	}
	held, err := c.Store.HeldAt(ctx, t.CreatedBy, t.CreatedAt)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, id := range held {
		if id == t.ID || id == t.ParentID {
			continue
		}
		th, err := c.Store.Thread(ctx, id, store.Parts{History: true})
		if err != nil {
			return nil, err
		}
		for _, w := range holdWindows(th.History, c.Now()) {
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

func (m creatorMemo) of(ctx context.Context, c *View, t domain.Ticket) ([]string, error) {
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
func (c *View) topTicket(ctx context.Context, sc rpc.Whoami, id string, creators creatorMemo) (string, error) {
	var oldest, top domain.Ticket
	visited := 0
	queue := []string{id}
	queued := map[string]bool{id: true}
	for i := 0; i < len(queue) && visited < maxClimb; i++ {
		t, err := c.Store.Get(ctx, queue[i])
		if err != nil {
			if i > 0 && errors.Is(err, domain.ErrNotFound) {
				continue
			}
			return "", err
		}
		if !sc.Admin && t.Project != sc.Project {
			if i == 0 {
				return "", fmt.Errorf("%w: ticket belongs to another project", rpc.ErrForbidden)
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
