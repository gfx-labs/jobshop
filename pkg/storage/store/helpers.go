package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/domain"
)

// Create inserts one ticket. A helper over Apply (#579), not a Store
// method.
func Create(ctx context.Context, s Store, actor string, nt NewTicket) (domain.Ticket, error) {
	out, err := s.Apply(ctx, actor, Graph{Tickets: []NewTicket{nt}})
	if err != nil {
		return domain.Ticket{}, err
	}
	return out[0], nil
}

// AddEdge records one relation. Blocking edges that would form a cycle
// fail with ErrCycle. A helper over Apply.
func AddEdge(ctx context.Context, s Store, actor string, e domain.Edge) error {
	_, err := s.Apply(ctx, actor, Graph{Edges: []domain.Edge{e}})
	return err
}

// RemoveEdge deletes one relation; a missing edge is ErrNotFound. A
// helper over Apply.
func RemoveEdge(ctx context.Context, s Store, actor string, e domain.Edge) error {
	_, err := s.Apply(ctx, actor, Graph{RemoveEdges: []domain.Edge{e}})
	return err
}

// Close closes ticket id with resolution, fenced by c when non-nil. A
// helper over Release (#579), not a Store method.
func Close(ctx context.Context, s Store, actor, id string, c *Claim, resolution string) (domain.Ticket, error) {
	return s.Release(ctx, actor, id, c, Outcome{Close: resolution})
}

// Helpers over Thread and Changes (#579: helpers wrap the interface in
// package store; they are not Store methods).

// Edges returns the edges in either direction touching id.
func Edges(ctx context.Context, s Store, id string) ([]domain.Edge, error) {
	th, err := s.Thread(ctx, id, Parts{Edges: true})
	return th.Edges, err
}

// Comments returns id's comments oldest first.
func Comments(ctx context.Context, s Store, id string) ([]domain.Comment, error) {
	th, err := s.Thread(ctx, id, Parts{Comments: true})
	return th.Comments, err
}

// History returns id's audit log oldest first.
func History(ctx context.Context, s Store, id string) ([]HistoryEntry, error) {
	th, err := s.Thread(ctx, id, Parts{History: true})
	return th.History, err
}

// LastSeq is the newest history seq, 0 when there is none.
func LastSeq(ctx context.Context, s Store) (int64, error) {
	p, err := s.Changes(ctx, 0, -1)
	return p.Last, err
}

// LastClaimant is the actor of id's last claim, "" when none.
func LastClaimant(ctx context.Context, s Store, id string) string {
	hist, err := History(ctx, s, id)
	if err != nil {
		return ""
	}
	for i := len(hist) - 1; i >= 0; i-- {
		if hist[i].Op == "claim" {
			return hist[i].Actor
		}
	}
	return ""
}

// AddLabel adds a label; an existing one is a no-op. A helper over
// Update (#579).
func AddLabel(ctx context.Context, s Store, actor, id, label string) error {
	_, err := s.Update(ctx, actor, id, Update{AddLabels: []string{label}})
	return err
}

// RemoveLabel removes a label; a missing one is a no-op. A helper over
// Update.
func RemoveLabel(ctx context.Context, s Store, actor, id, label string) error {
	_, err := s.Update(ctx, actor, id, Update{RemoveLabels: []string{label}})
	return err
}

// Reopen returns a closed ticket to open. A helper over Update.
func Reopen(ctx context.Context, s Store, actor, id string) (domain.Ticket, error) {
	return s.Update(ctx, actor, id, Update{Reopen: true})
}

// AddComment appends a comment and returns it. A helper over Update:
// the comment is read back as the newest one by author with this body.
func AddComment(ctx context.Context, s Store, author, id, body string) (domain.Comment, error) {
	if strings.TrimSpace(body) == "" {
		return domain.Comment{}, fmt.Errorf("%w: empty comment", domain.ErrInvalid)
	}
	if _, err := s.Update(ctx, author, id, Update{Comment: body}); err != nil {
		return domain.Comment{}, err
	}
	th, err := s.Thread(ctx, id, Parts{Comments: true})
	if err != nil {
		return domain.Comment{}, err
	}
	for i := len(th.Comments) - 1; i >= 0; i-- {
		if c := th.Comments[i]; c.Author == author && c.Body == body {
			return c, nil
		}
	}
	return domain.Comment{}, fmt.Errorf("%w: comment on %s not found after write", domain.ErrNotFound, id)
}

// Helpers over List for common shapes (#579: helpers wrap the interface
// in package store; they are not Store methods).

// QueryTerms bounds text search and escapes literal terms for SQL LIKE with ESCAPE '!'.
// A qualified reference's # separates its repository and number, also matching metadata.
func QueryTerms(query string) ([]string, error) {
	terms := strings.Fields(strings.ReplaceAll(query, "#", " "))
	if len(query) > 512 || len(terms) > 16 {
		return nil, fmt.Errorf("%w: query exceeds 512 bytes or 16 terms", domain.ErrInvalid)
	}
	escape := strings.NewReplacer("!", "!!", "%", "!%", "_", "!_")
	for i, term := range terms {
		terms[i] = "%" + escape.Replace(strings.ToLower(term)) + "%"
	}
	return terms, nil
}

// Children returns id's children in fields.index order (a run's steps).
func Children(ctx context.Context, s Store, id string) ([]domain.Ticket, error) {
	return s.List(ctx, Filter{ParentID: id, Order: OrderIndex, Limit: NoLimit})
}

// FindOne returns the first ticket matching f, or ErrNotFound.
func FindOne(ctx context.Context, s Store, f Filter) (domain.Ticket, error) {
	f.Limit = 1
	ts, err := s.List(ctx, f)
	if err != nil {
		return domain.Ticket{}, err
	}
	if len(ts) == 0 {
		return domain.Ticket{}, fmt.Errorf("%w: no %s ticket with key %q", domain.ErrNotFound, f.Kind, f.Key)
	}
	return ts[0], nil
}

// OpenRun returns the open run of workflow with key, or ErrNotFound.
// The controller serializes starts, so there is at most one.
func OpenRun(ctx context.Context, s Store, workflow, key string) (domain.Ticket, error) {
	if workflow == "" || key == "" {
		// An empty Filter field matches all; no run has an empty key.
		return domain.Ticket{}, fmt.Errorf("%w: open run %s key %q", domain.ErrNotFound, workflow, key)
	}
	return FindOne(ctx, s, Filter{Kind: domain.KindRun, Statuses: domain.OpenStatuses, Workflow: workflow, Key: key, Order: OrderOldest})
}

// OpenBatch returns the open batch of project with key, or ErrNotFound.
func OpenBatch(ctx context.Context, s Store, project, key string) (domain.Ticket, error) {
	if key == "" {
		return domain.Ticket{}, fmt.Errorf("%w: open batch %s key %q", domain.ErrNotFound, project, key)
	}
	return FindOne(ctx, s, Filter{Kind: domain.KindBatch, Statuses: domain.OpenStatuses, Project: project, Key: key, Order: OrderOldest})
}

const (
	editMaxAttempts = 6
	casMaxAttempts  = 10
)

// UpdateCAS reads key from col, passes it to fn, and writes it back with
// revision CAS, retrying on ErrConflict. Returning changed == false skips
// the write and returns the current record.
func UpdateCAS(ctx context.Context, col Collection, key string, fn func(*Record) (bool, error)) (Record, error) {
	for range casMaxAttempts {
		r, err := col.Get(ctx, key)
		if err != nil {
			return Record{}, err
		}
		changed, err := fn(&r)
		if err != nil || !changed {
			return r, err
		}
		r, err = col.Update(ctx, r)
		if errors.Is(err, domain.ErrConflict) {
			continue
		}
		return r, err
	}
	return Record{}, fmt.Errorf("%w: record %q: lost every race", domain.ErrConflict, key)
}

// Upsert inserts init into col; if a record already exists, it applies update
// to the stored record and writes it back with revision CAS, retrying on
// ErrConflict. Returning changed == false skips the write and returns the
// stored record.
func Upsert(ctx context.Context, col Collection, init Record, update func(*Record) (bool, error)) (Record, bool, error) {
	for range casMaxAttempts {
		r, created, err := col.Put(ctx, init)
		if err != nil || created {
			return r, created, err
		}
		changed, err := update(&r)
		if err != nil || !changed {
			return r, false, err
		}
		r, err = col.Update(ctx, r)
		if errors.Is(err, domain.ErrConflict) {
			continue
		}
		return r, false, err
	}
	return Record{}, false, fmt.Errorf("%w: record %q: lost every race", domain.ErrConflict, init.Key)
}

// EditFields reads id, decodes its typed fields, passes the ticket and fields
// to fn, and writes the result back with IfRevision, retrying on ErrConflict.
// Returning changed == false skips the write and returns the current ticket.
func EditFields[T domain.Fields](ctx context.Context, s Store, actor, id string, fn func(domain.Ticket, *T) (bool, error)) (domain.Ticket, error) {
	for attempt := range editMaxAttempts {
		t, err := s.Get(ctx, id)
		if err != nil {
			return t, err
		}
		f, err := domain.DecodeFields[T](t)
		if err != nil {
			return t, err
		}
		changed, err := fn(t, &f)
		if err != nil || !changed {
			return t, err
		}
		b, err := json.Marshal(f)
		if err != nil {
			return t, err
		}
		t, err = s.Update(ctx, actor, id, Update{Fields: b, IfRevision: t.Revision})
		if attempt == editMaxAttempts-1 || !errors.Is(err, domain.ErrConflict) {
			return t, err
		}
	}
	return domain.Ticket{}, fmt.Errorf("%w: %s kept changing", domain.ErrConflict, id)
}

// EditMeta reads id, passes the ticket and its decoded meta map to fn, and
// writes the result back with IfRevision, retrying on ErrConflict. Returning
// changed == false skips the write and returns the current ticket.
func EditMeta(ctx context.Context, s Store, actor, id string, fn func(domain.Ticket, map[string]json.RawMessage) (bool, error)) (domain.Ticket, error) {
	for attempt := range editMaxAttempts {
		t, err := s.Get(ctx, id)
		if err != nil {
			return t, err
		}
		m := domain.MetaMap(t.Meta)
		if m == nil {
			m = map[string]json.RawMessage{}
		}
		changed, err := fn(t, m)
		if err != nil || !changed {
			return t, err
		}
		b, err := json.Marshal(m)
		if err != nil {
			return t, err
		}
		t, err = s.Update(ctx, actor, id, Update{Meta: b, IfRevision: t.Revision})
		if attempt == editMaxAttempts-1 || !errors.Is(err, domain.ErrConflict) {
			return t, err
		}
	}
	return domain.Ticket{}, fmt.Errorf("%w: %s kept changing", domain.ErrConflict, id)
}
