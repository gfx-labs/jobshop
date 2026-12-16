package ticketstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storerules"
)

func (s *Core) claim(t *domain.Ticket, holder string, lease time.Duration) (store.Claim, any) {
	c, d, _ := storerules.Claim(t, holder, lease, s.now())
	return c, d
}

func checkLease(holder string, lease time.Duration) error {
	return storerules.CheckLease(holder, lease)
}

// claimWrite is the guarded write of a claim: it holds only if the
// ticket is still unblocked when written (#406).
func claimWrite(ctx context.Context, q Queries, t domain.Ticket, prev int64, now time.Time) (int64, error) {
	return q.ClaimWriteTicket(ctx, ClaimWriteTicketParams{
		Status: string(t.Status), Holder: t.Holder, LeaseUntil: ns(t.LeaseUntil), Fence: t.Fence,
		Revision: t.Revision, UpdatedAt: ns(now), ID: t.ID, ExpectedRevision: prev,
	})
}

// claimNextTries bounds how many candidates ClaimNext tries when other
// claimers win the race for them.
const claimNextTries = 64

// ClaimNext claims the holder's next ticket. A ticket the holder already has
// in progress is returned again with the same fence and a renewed lease.
// A candidate lost to a concurrent claimer (or blocked meanwhile) is
// skipped for the next one, up to claimNextTries.
func (s *Core) ClaimNext(ctx context.Context, req store.ClaimNext) (t domain.Ticket, c store.Claim, err error) {
	if err := checkLease(req.Holder, req.Lease); err != nil {
		return t, c, err
	}
	for range claimNextTries {
		t, c, err = s.claimNextOnce(ctx, req)
		if !errors.Is(err, domain.ErrConflict) {
			return t, c, err
		}
	}
	return t, c, err
}

func (s *Core) claimNextOnce(ctx context.Context, req store.ClaimNext) (t domain.Ticket, c store.Claim, err error) {
	err = s.engine.Write(ctx, func(tx *sql.Tx) error {
		q := s.engine.Bind(tx)
		id, err := s.engine.Candidate(ctx, tx, req)
		if errors.Is(err, sql.ErrNoRows) {
			return domain.ErrNoWork
		}
		if err != nil {
			return err
		}
		fresh := false
		t, err = s.mutateWith(ctx, q, id, req.Holder, "claim", func(t *domain.Ticket) (any, error) {
			if err := storerules.StillCandidate(*t, req.Holder); err != nil {
				return nil, err
			}
			fresh = t.Status == domain.StatusOpen
			var d any
			c, d = s.claim(t, req.Holder, req.Lease)
			return d, nil
		}, claimWrite)
		if err != nil || !fresh {
			return err
		}
		// A fresh claim takes its provider slots (#407).
		return s.takeSlots(ctx, q, t)
	})
	return t, c, err
}

// Claim claims one specific ticket. It must be open and either unassigned or
// pre-assigned to holder, and unblocked.
func (s *Core) Claim(ctx context.Context, id, holder string, lease time.Duration) (t domain.Ticket, c store.Claim, err error) {
	if err := checkLease(holder, lease); err != nil {
		return t, c, err
	}
	err = s.tx(ctx, func(q Queries) error {
		blocked, err := s.blocked(ctx, q, id)
		if err != nil {
			return err
		}
		full, err := q.ResourceFull(ctx, id)
		if err != nil {
			return err
		}
		empty, err := q.ProviderEmpty(ctx, id)
		if err != nil {
			return err
		}
		fresh := false
		t, err = s.mutateWith(ctx, q, id, holder, "claim", func(t *domain.Ticket) (any, error) {
			if err := storerules.CanClaim(*t, holder, blocked, full != 0 || empty != 0); err != nil {
				return nil, err
			}
			fresh = t.Status == domain.StatusOpen
			var d any
			c, d = s.claim(t, holder, lease)
			return d, nil
		}, claimWrite)
		if err != nil || !fresh {
			return err
		}
		return s.takeSlots(ctx, q, t)
	})
	return t, c, err
}

func (s *Core) blocked(ctx context.Context, q Queries, id string) (bool, error) {
	edges, err := q.ListEdges(ctx, id)
	if err != nil {
		return false, err
	}
	for _, e := range edges {
		if e.FromID != id || !domain.EdgeKind(e.Kind).Blocking() {
			continue
		}
		b, err := q.GetTicket(ctx, e.ToID)
		if err != nil {
			return false, err
		}
		if b.Status != string(domain.StatusClosed) {
			return true, nil
		}
		// A step unblocks the next only when it closed done or skipped
		// (matches notBlocked in list.go).
		if b.Kind == string(domain.KindStep) && b.Resolution != "done" && b.Resolution != domain.StepSkipped {
			return true, nil
		}
	}
	return false, nil
}

// Heartbeat extends a held lease without a revision bump.
func (s *Core) Heartbeat(ctx context.Context, c store.Claim, lease time.Duration) (store.Claim, error) {
	if err := checkLease(c.Holder, lease); err != nil {
		return c, err
	}
	now := s.now()
	c.LeaseUntil = storerules.Stamp(now.Add(lease))
	// Through tx so a lost race (Postgres 40001) is rerun and, at the
	// limit, reported as ErrConflict, not a raw driver error (JOB-38).
	var n int64
	err := s.tx(ctx, func(q Queries) error {
		var err error
		n, err = q.Heartbeat(ctx, HeartbeatParams{
			LeaseUntil: ns(c.LeaseUntil), Now: ns(now), ID: c.TicketID, Holder: c.Holder, Fence: c.Fence,
		})
		return err
	})
	if err != nil {
		return c, err
	}
	if n == 0 {
		return c, fmt.Errorf("%w: %s", domain.ErrNotHolder, c.TicketID)
	}
	return c, nil
}

func reopen(t *domain.Ticket) { storerules.Reopen(t) }

// Release lets go of a ticket as o says (#579): close, hand off, or
// return to open.
func (s *Core) Release(ctx context.Context, actor, id string, c *store.Claim, o store.Outcome) (domain.Ticket, error) {
	if id == "" && c != nil {
		id = c.TicketID
	}
	if c != nil && c.TicketID != "" && c.TicketID != id {
		return domain.Ticket{}, fmt.Errorf("%w: claim is for %s, not %s", domain.ErrInvalid, c.TicketID, id)
	}
	if actor == "" && c != nil {
		actor = c.Holder
	}
	switch {
	case o.Close != "" && o.Pool != "":
		return domain.Ticket{}, fmt.Errorf("%w: release: close and pool are exclusive", domain.ErrInvalid)
	case o.Close != "":
		return s.closeTicket(ctx, actor, id, c, o)
	case o.Pool != "":
		return s.handoff(ctx, actor, id, c, o.Pool, o.Note)
	case c == nil:
		return domain.Ticket{}, fmt.Errorf("%w: release to open needs a claim", domain.ErrInvalid)
	}
	return s.release(ctx, *c, o.Reason, o.Until)
}

// Expire reopens what holder held or was assigned, or with holder ""
// every ticket whose lease expired (#579).
func (s *Core) Expire(ctx context.Context, actor, holder, reason string) ([]string, error) {
	if holder == "" {
		return s.sweepLeases(ctx, actor)
	}
	return s.releaseHolder(ctx, actor, holder, reason)
}

// release returns a held ticket to open and unassigned.
func (s *Core) release(ctx context.Context, c store.Claim, reason string, until time.Time) (t domain.Ticket, err error) {
	err = s.tx(ctx, func(q Queries) error {
		var note string
		t, err = s.mutate(ctx, q, c.TicketID, c.Holder, "release", func(t *domain.Ticket) (any, error) {
			d, n, err := storerules.Release(t, c, reason, until, s.now())
			note = n
			return d, err
		})
		if err != nil {
			return err
		}
		return s.note(ctx, q, t.ID, note)
	})
	return t, err
}

// handoff moves a ticket to pool, releases its holder, bumps the fence
// and adds note as a comment by actor, all in one transaction (#492).
// A non-nil claim must still hold the ticket. It is not a step failure.
func (s *Core) handoff(ctx context.Context, actor, id string, c *store.Claim, pool, note string) (t domain.Ticket, err error) {
	if pool == "" {
		return domain.Ticket{}, fmt.Errorf("%w: handoff needs a pool", domain.ErrInvalid)
	}
	err = s.tx(ctx, func(q Queries) error {
		t, err = s.mutate(ctx, q, id, actor, "handoff", func(t *domain.Ticket) (any, error) {
			return storerules.Handoff(t, c, pool, note)
		})
		if err != nil || strings.TrimSpace(note) == "" {
			return err
		}
		_, err = q.InsertComment(ctx, InsertCommentParams{TicketID: id, Author: actor, Body: note, CreatedAt: ns(s.now())})
		return err
	})
	return t, err
}

// note adds a controller comment inside a transaction; empty is a no-op.
func (s *Core) note(ctx context.Context, q Queries, id, body string) error {
	if body == "" {
		return nil
	}
	_, err := q.InsertComment(ctx, InsertCommentParams{TicketID: id, Author: "controller", Body: body, CreatedAt: ns(s.now())})
	return err
}

// closeTicket closes a ticket with o.Close, fenced by c when non-nil. A
// request_changes close of a step within its round cap reopens o.Reopen
// in the same transaction (JOB-98).
func (s *Core) closeTicket(ctx context.Context, actor, id string, c *store.Claim, o store.Outcome) (t domain.Ticket, err error) {
	err = s.tx(ctx, func(q Queries) error {
		var note string
		t, err = s.mutate(ctx, q, id, actor, "close", func(t *domain.Ticket) (any, error) {
			d, n, err := storerules.Close(t, c, o.Close, s.now(), o.StepResult)
			note = n
			return d, err
		})
		if err != nil {
			return err
		}
		if err := s.note(ctx, q, t.ID, note); err != nil {
			return err
		}
		if o.Close != domain.ResolutionRequestChanges || t.Kind != domain.KindStep || t.Status == domain.StatusClosed {
			return nil
		}
		if o.Reopen == "" {
			return fmt.Errorf("%w: request_changes on %s names no step to reopen", domain.ErrInvalid, id)
		}
		var tnote string
		target, err := s.mutate(ctx, q, o.Reopen, actor, "reopen", func(tt *domain.Ticket) (any, error) {
			d, n, err := storerules.RequestChanges(tt, t, o.Note)
			tnote = n
			return d, err
		})
		if err != nil {
			return err
		}
		return s.note(ctx, q, target.ID, tnote)
	})
	return t, err
}

// reopen returns a closed ticket to open, keeping its holder unset.
func (s *Core) reopen(ctx context.Context, q Queries, actor, id string, ifRev int64) (domain.Ticket, error) {
	return s.mutate(ctx, q, id, actor, "reopen", func(t *domain.Ticket) (any, error) {
		return nil, storerules.ReopenClosed(t, ifRev)
	})
}

func (s *Core) reopenAll(ctx context.Context, actor, op string, ids func(q Queries) ([]string, error), diff any, w writeFn) (out []string, err error) {
	err = s.tx(ctx, func(q Queries) error {
		// tx reruns this after a lost write race: ids a rolled-back
		// attempt reopened must not be reported (JOB-38).
		out = nil
		list, err := ids(q)
		if err != nil {
			return err
		}
		for _, id := range list {
			var note string
			_, err := s.mutateWith(ctx, q, id, actor, op, func(t *domain.Ticket) (any, error) {
				extra, _ := diff.(map[string]any)
				d, n, err := storerules.Expire(t, op, extra, s.now())
				note = n
				return d, err
			}, w)
			if errors.Is(err, domain.ErrConflict) {
				// Changed since the list was read (renewed, released or
				// closed by its holder): not this sweep's to reopen.
				continue
			}
			if err != nil {
				return err
			}
			out = append(out, id)
			if err := s.note(ctx, q, id, note); err != nil {
				return err
			}
		}
		return nil
	})
	return out, err
}

// releaseHolder reopens everything a dead holder held or was assigned.
func (s *Core) releaseHolder(ctx context.Context, actor, holder, reason string) ([]string, error) {
	if holder == "" {
		return nil, fmt.Errorf("%w: holder is required", domain.ErrInvalid)
	}
	return s.reopenAll(ctx, actor, "release",
		func(q Queries) ([]string, error) { return q.HeldBy(ctx, holder) },
		map[string]any{"reason": reason}, nil)
}

// sweepLeases reopens tickets whose lease expired. Each write re-checks
// the expiry, so a lease renewed after the list was read is kept.
func (s *Core) sweepLeases(ctx context.Context, actor string) ([]string, error) {
	now := s.now()
	if s.engine.PrecheckLeases {
		// The supervisor sweeps every tick and almost always finds nothing.
		// Look on the reader first: opening a write transaction to find
		// nothing queued every tick behind whatever else held the writer
		// (25s in one slow tick, #1273). A lease that expires just after the
		// read is swept next tick.
		due, err := s.engine.Reader.ExpiredLeases(ctx, ns(now))
		if err != nil {
			return nil, err
		}
		if len(due) == 0 {
			return nil, nil
		}
	}
	return s.reopenAll(ctx, actor, "lease_expired",
		func(q Queries) ([]string, error) { return q.ExpiredLeases(ctx, ns(now)) }, nil,
		func(ctx context.Context, q Queries, t domain.Ticket, prev int64, at time.Time) (int64, error) {
			return q.ExpireWriteTicket(ctx, ExpireWriteTicketParams{
				Status: string(t.Status), Resolution: t.Resolution, Holder: t.Holder,
				LeaseUntil: ns(t.LeaseUntil), Fields: string(t.Fields), Revision: t.Revision,
				UpdatedAt: ns(at), ClosedAt: ns(t.ClosedAt), ID: t.ID, ExpectedRevision: prev, Now: ns(now),
			})
		})
}
