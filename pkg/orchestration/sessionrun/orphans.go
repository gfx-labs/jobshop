package sessionrun

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// ScanState is shared by housekeeping, session.list and explicit reaps.
// Its zero value is ready for use. No lock is held during I/O.
type ScanState struct {
	mu          sync.Mutex
	orphans     []string
	scanned     bool
	endedFilled bool

	deadMu sync.Mutex
	dead   map[string]bool // closed tickets whose hosts have stopped
	pruned map[string]bool // subset already pruned
}

// ScanReader is the read side of the session ticket store.
type ScanReader interface {
	Get(context.Context, string) (domain.Ticket, error)
	List(context.Context, store.Filter) ([]domain.Ticket, error)
	ClosedSessions(context.Context) ([]store.ClosedSession, error)
}

// Scanner walks session directories and rechecks candidates before pruning.
type Scanner struct {
	State     *ScanState
	Store     ScanReader
	Log       *slog.Logger
	Dir       func(string) string
	HostAlive func(string) bool
	Now       func() time.Time
}

// ScannedOrphans returns the last housekeeping pass's orphaned host ids.
// Before the first pass it walks the directories itself.
func (s Scanner) ScannedOrphans(ctx context.Context, open []domain.Ticket) []string {
	s.State.mu.Lock()
	ids, ok := slices.Clone(s.State.orphans), s.State.scanned
	s.State.mu.Unlock()
	if !ok {
		return s.Orphans(ctx, open)
	}
	return ids
}

// Orphans walks for live hosts without open tickets, even after a scan.
func (s Scanner) Orphans(ctx context.Context, open []domain.Ticket) []string {
	closed := closedSessions{store: s.Store, log: s.Log}
	return s.walk(ctx, open, closed.has, nil)
}

// walk skips dead hosts of closed sessions (#1311). Without that cache
// every pass would probe every session ever made. Report even skipped
// directories to each so the scan timings account for the whole walk.
func (s Scanner) walk(ctx context.Context, open []domain.Ticket, closed func(context.Context, string) bool, each func(string, time.Duration)) []string {
	keep := map[string]bool{}
	for _, t := range open {
		keep[t.ID] = true
	}
	entries, err := os.ReadDir(s.Dir(""))
	if err != nil {
		return nil
	}
	// Decide which directories need a probe first, so the probes can run
	// together; the results are applied in directory order below.
	var probe []string
	for _, e := range entries {
		id := e.Name()
		if keep[id] {
			// Open again (a closed session can be reopened): forget it
			// so the next time it closes its host is checked.
			s.State.forgetDead(id)
		} else if !s.State.isDead(id) {
			probe = append(probe, id)
		}
	}
	alive, took := session.ProbeHosts(probe, s.Dir, s.HostAlive, s.Now)
	var out []string
	p := 0
	for _, e := range entries {
		id := e.Name()
		var d time.Duration
		if p < len(probe) && probe[p] == id {
			if alive[p] {
				out = append(out, id)
			} else if closed(ctx, id) {
				s.State.markDead(id)
			}
			d = took[p]
			p++
		}
		if each != nil {
			each(id, d)
		}
	}
	return out
}

// directClosedGets is how many directories closedSessions checks with one
// Get each before it reads all closed session ids in one query. A
// steady-state scan has a few new directories, where a Get is cheaper than
// listing thousands of tickets; the first scan after a start has thousands.
const directClosedGets = 8

// closedSessions tells whether a session directory's ticket is closed. A
// directory with no ticket, or a ticket in another state, is not: its host
// may not have started yet, so it is probed again next scan. Past
// directClosedGets lookups it answers from one ClosedSessions read, which
// Scan loads first when backfilling Ended (#1345). That read returns
// ids and an ended flag, not whole tickets (#1361). One walk owns it.
type closedSessions struct {
	store ScanReader
	log   *slog.Logger
	list  []store.ClosedSession
	ids   map[string]bool // nil until loaded
	gets  int
}

// load reads every closed session once.
func (s *closedSessions) load(ctx context.Context) error {
	closed, err := s.store.ClosedSessions(ctx)
	if err != nil {
		return err
	}
	s.list = closed
	s.ids = make(map[string]bool, len(closed))
	for _, cs := range closed {
		s.ids[cs.ID] = true
	}
	return nil
}

func (s *closedSessions) has(ctx context.Context, id string) bool {
	if s.ids == nil && s.gets >= directClosedGets {
		if err := s.load(ctx); err != nil {
			s.log.WarnContext(ctx, "scan sessions: list closed tickets", "err", err)
		}
	}
	if s.ids != nil {
		return s.ids[id]
	}
	s.gets++
	t, err := s.store.Get(ctx, id)
	if err != nil {
		if !errors.Is(err, domain.ErrNotFound) {
			s.log.WarnContext(ctx, "scan sessions: get ticket", "session", id, "err", err)
		}
		return false
	}
	return t.Kind == domain.KindSession && t.Status == domain.StatusClosed
}

func (s *ScanState) isDead(id string) bool {
	s.deadMu.Lock()
	defer s.deadMu.Unlock()
	return s.dead[id]
}

func (s *ScanState) markDead(id string) {
	s.deadMu.Lock()
	defer s.deadMu.Unlock()
	if s.dead == nil {
		s.dead = map[string]bool{}
	}
	s.dead[id] = true
}

func (s *ScanState) forgetDead(id string) {
	s.deadMu.Lock()
	defer s.deadMu.Unlock()
	delete(s.dead, id)
	delete(s.pruned, id)
}

// pruneCandidates lists the dead-closed ids not yet pruned.
func (s *ScanState) pruneCandidates() []string {
	s.deadMu.Lock()
	defer s.deadMu.Unlock()
	var ids []string
	for id := range s.dead {
		if !s.pruned[id] {
			ids = append(ids, id)
		}
	}
	return ids
}

func (s *ScanState) markPruned(id string) {
	s.deadMu.Lock()
	defer s.deadMu.Unlock()
	if s.pruned == nil {
		s.pruned = map[string]bool{}
	}
	s.pruned[id] = true
}
