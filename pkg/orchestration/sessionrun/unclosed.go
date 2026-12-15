package sessionrun

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// Stuck ends a session whose turns keep leaving tickets unclosed.
const Stuck = "stuck"

// Unclosed tracks consecutive releases on one host. Ticket history still
// bounds repeated releases across controller restarts.
type Unclosed struct{ releases int }

// Check returns the tickets to release. A ticket turn gets one reminder
// and a fresh read, since the agent may have closed or released its claim.
func (u *Unclosed) Check(ctx context.Context, list ListTickets, id string, now func() time.Time, remind func(Prompt) error) []domain.Ticket {
	held, err := promptable(ctx, list, id, now)
	if err != nil {
		return nil
	}
	if len(held) == 0 {
		u.releases = 0
		return nil
	}
	if remind != nil {
		if err := remind(Prompt{Text: UnclosedReminder(TicketIDs(held))}); err != nil {
			return nil
		}
		if held, err = promptable(ctx, list, id, now); err != nil {
			return nil
		}
	}
	return held
}

// Released counts only successful releases, never lost claim races.
func (u *Unclosed) Released() { u.releases++ }

// CheckStuck detects repeated turns without ticket closure.
func (u *Unclosed) CheckStuck(stop string, said func() string) error {
	if u.releases < 2 {
		return nil
	}
	return End{Resolution: Stuck, Reason: fmt.Sprintf("%d turns in a row ended without closing or releasing; %s", u.releases, turnEndReason(stop, said()))}
}

// promptable lists the in-progress tickets the session holds, except
// those deferred into the future (#664): ClaimNext never prompts the
// session with one, so a turn cannot be expected to close it. Without
// this, a ticket claimed for the session by id while a turn was ending
// got the unclosed reminder and the agent closed it.
func promptable(ctx context.Context, list ListTickets, id string, now func() time.Time) ([]domain.Ticket, error) {
	held, err := list(ctx, store.Filter{Holder: id, Status: domain.StatusInProgress})
	if err != nil {
		return nil, err
	}
	at := now()
	return slices.DeleteFunc(held, func(t domain.Ticket) bool { return t.DeferUntil.After(at) }), nil
}

const unclosedReason = "agent turn ended without closing or releasing"

// turnEndReason describes how the last turn ended, for the stuck reason.
func turnEndReason(stop, said string) string {
	said = strings.Join(strings.Fields(said), " ")
	if n := len(said); n > 200 {
		said = "..." + said[n-200:]
	}
	if stop == "" {
		stop = "unknown"
	}
	if said == "" {
		return "last turn stop_reason " + stop
	}
	return fmt.Sprintf("last turn stop_reason %s, agent said: %q", stop, said)
}

// UnclosedRelease defers the first release or any release during an outage.
// A repeat counts toward the retry limit, so defer it after the release.
func UnclosedRelease(now time.Time, history []store.HistoryEntry, outage bool) (store.Outcome, time.Time) {
	until := now.Add(10 * time.Minute)
	if !outage {
		for _, h := range history {
			if h.Op == "release" && strings.Contains(string(h.Diff), unclosedReason) {
				return store.Outcome{Reason: unclosedReason}, until
			}
		}
	}
	return store.Outcome{Reason: unclosedReason, Until: until}, time.Time{}
}

// TicketIDs lists the claims in delivery or reminder order.
func TicketIDs(ts []domain.Ticket) string {
	s := make([]string, len(ts))
	for i, t := range ts {
		s[i] = t.ID
	}
	return strings.Join(s, ", ")
}
