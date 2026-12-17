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
)

// claimNextTries bounds how many candidates ClaimNext tries when other
// claimers win the race for them.
const claimNextTries = 64

// ClaimNext claims the holder's next ticket. A ticket the holder already has
// in progress is returned again with the same fence and a renewed lease.
// A candidate lost to a concurrent claimer (or blocked meanwhile) is
// skipped for the next one, up to claimNextTries.
func (s *Core) ClaimNext(ctx context.Context, req store.ClaimNext) (t domain.Ticket, c store.Claim, err error) {
	defer slow(ctx, "claim_next", "", time.Now(), &err)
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
		db := s.bind(tx)
		id, err := s.candidateID(ctx, tx, req)
		if errors.Is(err, sql.ErrNoRows) {
			return domain.ErrNoWork
		}
		if err != nil {
			return err
		}
		fresh := false
		t, err = s.mutateWith(ctx, db, id, req.Holder, "claim", func(t *domain.Ticket) (any, error) {
			if err := stillCandidate(*t, req.Holder); err != nil {
				return nil, err
			}
			var d any
			c, d, fresh = claimTicket(t, req.Holder, req.Lease, s.now())
			return d, nil
		}, claimWriteTicket)
		if err != nil || !fresh {
			return err
		}
		// A fresh claim takes its provider slots (#407).
		return s.takeSlots(ctx, db, t)
	})
	return t, c, err
}

// Claim claims one specific ticket. It must be open and either unassigned or
// pre-assigned to holder, and unblocked.
func (s *Core) Claim(ctx context.Context, id, holder string, lease time.Duration) (t domain.Ticket, c store.Claim, err error) {
	defer slow(ctx, "claim", "", time.Now(), &err)
	if err := checkLease(holder, lease); err != nil {
		return t, c, err
	}
	err = s.tx(ctx, func(db DBTX) error {
		blocked, err := s.blocked(ctx, db, id)
		if err != nil {
			return err
		}
		full, err := scanVal[int64](ctx, db, resourceFullSQL, id)
		if err != nil {
			return err
		}
		empty, err := scanVal[int64](ctx, db, providerEmptySQL, id)
		if err != nil {
			return err
		}
		fresh := false
		t, err = s.mutateWith(ctx, db, id, holder, "claim", func(t *domain.Ticket) (any, error) {
			if err := canClaim(*t, holder, blocked, full != 0 || empty != 0); err != nil {
				return nil, err
			}
			var d any
			c, d, fresh = claimTicket(t, holder, lease, s.now())
			return d, nil
		}, claimWriteTicket)
		if err != nil || !fresh {
			return err
		}
		return s.takeSlots(ctx, db, t)
	})
	return t, c, err
}

func (s *Core) blocked(ctx context.Context, db DBTX, id string) (bool, error) {
	edges, err := scanMany(ctx, db, listEdgesSQL, func(r RowScanner) (domain.Edge, error) {
		var e domain.Edge
		var at int64
		return e, r.Scan(&e.From, &e.To, &e.Kind, &at)
	}, id)
	if err != nil {
		return false, err
	}
	for _, e := range edges {
		if e.From != id || !e.Kind.Blocking() {
			continue
		}
		b, err := scanTicket(db.QueryRowContext(ctx, getTicketSQL, e.To))
		if err != nil {
			return false, err
		}
		if b.Status != string(domain.StatusClosed) {
			return true, nil
		}
		// A step unblocks the next only when it closed done or skipped
		// (matches NotBlocked in list.go).
		if b.Kind == string(domain.KindStep) && b.Resolution != "done" && b.Resolution != domain.StepSkipped {
			return true, nil
		}
	}
	return false, nil
}

// Heartbeat extends a held lease without a revision bump.
func (s *Core) Heartbeat(ctx context.Context, c store.Claim, lease time.Duration) (out store.Claim, err error) {
	defer slow(ctx, "heartbeat", "", time.Now(), &err)
	if err := checkLease(c.Holder, lease); err != nil {
		return c, err
	}
	now := s.now()
	c.LeaseUntil = stamp(now.Add(lease))
	// Through tx so a lost race (Postgres 40001) is rerun and, at the
	// limit, reported as ErrConflict, not a raw driver error (JOB-38).
	var n int64
	err = s.tx(ctx, func(db DBTX) error {
		var err error
		n, err = execRows(ctx, db, heartbeatSQL, NS(c.LeaseUntil), NS(now), c.TicketID, c.Holder, c.Fence)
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

// Release lets go of a ticket as o says (#579): close, hand off, or
// return to open.
func (s *Core) Release(ctx context.Context, actor, id string, c *store.Claim, o store.Outcome) (t domain.Ticket, err error) {
	defer slow(ctx, "release", "", time.Now(), &err)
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
func (s *Core) Expire(ctx context.Context, actor, holder, reason string) (out []string, err error) {
	defer slow(ctx, "expire", "", time.Now(), &err)
	if holder == "" {
		return s.sweepLeases(ctx, actor)
	}
	return s.releaseHolder(ctx, actor, holder, reason)
}

// release returns a held ticket to open and unassigned.
func (s *Core) release(ctx context.Context, c store.Claim, reason string, until time.Time) (t domain.Ticket, err error) {
	err = s.tx(ctx, func(db DBTX) error {
		var note string
		t, err = s.mutate(ctx, db, c.TicketID, c.Holder, "release", func(t *domain.Ticket) (any, error) {
			d, n, err := releaseRule(t, c, reason, until, s.now())
			note = n
			return d, err
		})
		if err != nil {
			return err
		}
		return s.note(ctx, db, t.ID, note)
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
	err = s.tx(ctx, func(db DBTX) error {
		t, err = s.mutate(ctx, db, id, actor, "handoff", func(t *domain.Ticket) (any, error) {
			return handoffRule(t, c, pool, note)
		})
		if err != nil || strings.TrimSpace(note) == "" {
			return err
		}
		_, err = scanVal[int64](ctx, db, insertCommentSQL, id, actor, note, NS(s.now()))
		return err
	})
	return t, err
}

// note adds a controller comment inside a transaction; empty is a no-op.
func (s *Core) note(ctx context.Context, db DBTX, id, body string) error {
	if body == "" {
		return nil
	}
	_, err := scanVal[int64](ctx, db, insertCommentSQL, id, "controller", body, NS(s.now()))
	return err
}

// closeTicket closes a ticket with o.Close, fenced by c when non-nil. A
// request_changes close of a step within its round cap reopens o.Reopen
// in the same transaction (JOB-98).
func (s *Core) closeTicket(ctx context.Context, actor, id string, c *store.Claim, o store.Outcome) (t domain.Ticket, err error) {
	err = s.tx(ctx, func(db DBTX) error {
		var note string
		t, err = s.mutate(ctx, db, id, actor, "close", func(t *domain.Ticket) (any, error) {
			d, n, err := closeRule(t, c, o.Close, s.now(), o.StepResult)
			note = n
			return d, err
		})
		if err != nil {
			return err
		}
		if err := s.note(ctx, db, t.ID, note); err != nil {
			return err
		}
		if o.Close != domain.ResolutionRequestChanges || t.Kind != domain.KindStep || t.Status == domain.StatusClosed {
			return nil
		}
		if o.Reopen == "" {
			return fmt.Errorf("%w: request_changes on %s names no step to reopen", domain.ErrInvalid, id)
		}
		var tnote string
		target, err := s.mutate(ctx, db, o.Reopen, actor, "reopen", func(tt *domain.Ticket) (any, error) {
			d, n, err := requestChanges(tt, t, o.Note)
			tnote = n
			return d, err
		})
		if err != nil {
			return err
		}
		return s.note(ctx, db, target.ID, tnote)
	})
	return t, err
}

// reopen returns a closed ticket to open, keeping its holder unset.
func (s *Core) reopen(ctx context.Context, db DBTX, actor, id string, ifRev int64) (domain.Ticket, error) {
	return s.mutate(ctx, db, id, actor, "reopen", func(t *domain.Ticket) (any, error) {
		return nil, reopenClosedRule(t, ifRev)
	})
}

func (s *Core) reopenAll(ctx context.Context, actor, op string, ids func(db DBTX) ([]string, error), diff any, w writeFn) (out []string, err error) {
	err = s.tx(ctx, func(db DBTX) error {
		// tx reruns this after a lost write race: ids a rolled-back
		// attempt reopened must not be reported (JOB-38).
		out = nil
		list, err := ids(db)
		if err != nil {
			return err
		}
		for _, id := range list {
			var note string
			_, err := s.mutateWith(ctx, db, id, actor, op, func(t *domain.Ticket) (any, error) {
				extra, _ := diff.(map[string]any)
				d, n, err := expireRule(t, op, extra, s.now())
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
			if err := s.note(ctx, db, id, note); err != nil {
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
		func(db DBTX) ([]string, error) { return scanStrings(ctx, db, heldBySQL, holder) },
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
		due, err := scanStrings(ctx, s.engine.Reader, expiredLeasesSQL, NS(now))
		if err != nil {
			return nil, err
		}
		if len(due) == 0 {
			return nil, nil
		}
	}
	return s.reopenAll(ctx, actor, "lease_expired",
		func(db DBTX) ([]string, error) { return scanStrings(ctx, db, expiredLeasesSQL, NS(now)) }, nil,
		func(ctx context.Context, db DBTX, t domain.Ticket, prev int64, at time.Time) (int64, error) {
			return expireWriteTicket(ctx, db, t, prev, at, now)
		})
}
