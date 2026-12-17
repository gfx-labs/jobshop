package ticketstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"github.com/nullism/bqb"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// Thread and Changes are built in Go (#579 step 3), like List.

// Thread reads the parts of id's thread that p asks for.
func (s *Core) Thread(ctx context.Context, id string, p store.Parts) (th store.Thread, err error) {
	defer slow(ctx, "thread", "", time.Now(), &err)
	if p.Edges {
		th.Edges = []domain.Edge{}
		err = s.Each(ctx, bqb.New("SELECT from_id, to_id, kind, created_at FROM edges "+
			"WHERE from_id = ? OR to_id = ? ORDER BY created_at, from_id, to_id, kind", id, id),
			func(r *sql.Rows) error {
				var e domain.Edge
				var at int64
				if err := r.Scan(&e.From, &e.To, &e.Kind, &at); err != nil {
					return err
				}
				e.CreatedAt = FromNS(at)
				th.Edges = append(th.Edges, e)
				return nil
			})
		if err != nil {
			return store.Thread{}, err
		}
	}
	if p.Comments {
		th.Comments = []domain.Comment{}
		err = s.Each(ctx, bqb.New("SELECT id, ticket_id, author, body, created_at FROM comments "+
			"WHERE ticket_id = ? AND deleted = 0 ORDER BY id", id),
			func(r *sql.Rows) error {
				var c domain.Comment
				var at int64
				if err := r.Scan(&c.ID, &c.TicketID, &c.Author, &c.Body, &at); err != nil {
					return err
				}
				c.CreatedAt = FromNS(at)
				th.Comments = append(th.Comments, c)
				return nil
			})
		if err != nil {
			return store.Thread{}, err
		}
	}
	if p.History {
		if th.History, err = s.historyRows(ctx, bqb.New("WHERE ticket_id = ? ORDER BY seq", id)); err != nil {
			return store.Thread{}, err
		}
	}
	return th, nil
}

// CommentsFor reads the comments of every id in one query.
func (s *Core) CommentsFor(ctx context.Context, ids []string) (out map[string][]domain.Comment, err error) {
	defer slow(ctx, "comments_for", "", time.Now(), &err)
	out = map[string][]domain.Comment{}
	if len(ids) == 0 {
		return out, nil
	}
	err = s.Each(ctx, bqb.New("SELECT id, ticket_id, author, body, created_at FROM comments "+
		"WHERE ticket_id IN (?) AND deleted = 0 ORDER BY id", ids),
		func(r *sql.Rows) error {
			var c domain.Comment
			var at int64
			if err := r.Scan(&c.ID, &c.TicketID, &c.Author, &c.Body, &at); err != nil {
				return err
			}
			c.CreatedAt = FromNS(at)
			out[c.TicketID] = append(out[c.TicketID], c)
			return nil
		})
	return out, err
}

// Changes returns history rows of every ticket after seq, oldest first,
// and the newest seq.
func (s *Core) Changes(ctx context.Context, after int64, n int) (p store.ChangePage, err error) {
	defer slow(ctx, "changes", "", time.Now(), &err)
	err = s.Each(ctx, bqb.New("SELECT CAST(COALESCE(MAX(seq), 0) AS BIGINT) FROM history"),
		func(r *sql.Rows) error { return r.Scan(&p.Last) })
	if err != nil || n < 0 {
		return p, err
	}
	if n == 0 {
		n = store.DefaultLimit
	}
	// Rows past Last are left for the next page, so Last never trails a
	// row the caller has seen.
	p.Changes, err = s.historyRows(ctx, bqb.New("WHERE seq > ? AND seq <= ? ORDER BY seq LIMIT ?", after, p.Last, n))
	return p, err
}

func (s *Core) historyRows(ctx context.Context, where *bqb.Query) ([]store.HistoryEntry, error) {
	out := []store.HistoryEntry{}
	err := s.Each(ctx, bqb.New("SELECT seq, ticket_id, at, actor, op, revision, diff FROM history ?", where),
		func(r *sql.Rows) error {
			var h store.HistoryEntry
			var at int64
			var diff string
			if err := r.Scan(&h.Seq, &h.TicketID, &at, &h.Actor, &h.Op, &h.Revision, &diff); err != nil {
				return err
			}
			h.At, h.Diff = FromNS(at), json.RawMessage(diff)
			out = append(out, h)
			return nil
		})
	return out, err
}

// HeldAt lists the tickets actor may have held at time at: those with a
// claim by actor at or before at that no close, release, lease expiry or
// claim by another actor ended before at. It is a cheap superset for the
// trace to confirm with the ticket's hold windows (JOB-190).
func (s *Core) HeldAt(ctx context.Context, actor string, at time.Time) (out []string, err error) {
	defer slow(ctx, "held_at", "", time.Now(), &err)
	out = []string{}
	err = s.Each(ctx, bqb.New("SELECT h.ticket_id FROM history h WHERE h.op = 'claim' AND h.actor = ? AND h.at <= ? "+
		"AND NOT EXISTS (SELECT 1 FROM history e WHERE e.ticket_id = h.ticket_id AND e.seq > h.seq AND e.at < ? "+
		"AND (e.op IN ('close', 'release', 'lease_expired') OR (e.op = 'claim' AND e.actor <> h.actor))) "+
		"GROUP BY h.ticket_id ORDER BY MIN(h.seq)", actor, NS(at), NS(at)),
		func(r *sql.Rows) error {
			var id string
			if err := r.Scan(&id); err != nil {
				return err
			}
			out = append(out, id)
			return nil
		})
	return out, err
}
