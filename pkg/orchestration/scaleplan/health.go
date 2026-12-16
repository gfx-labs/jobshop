package scaleplan

import (
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
)

type crashLoop struct {
	recent []time.Time
	pause  Pause
}

// Pause is a temporary crash-loop quarantine.
type Pause struct {
	Until time.Time
	Why   string
}

// Health is a detached snapshot for status, attention and trigger scans.
type Health struct {
	Quarantined map[string]string
	Paused      map[string]Pause
}

// Health snapshots quarantined pools and active crash pauses.
func (s *Scheduler) Health(now time.Time) Health {
	s.mu.Lock()
	defer s.mu.Unlock()
	h := Health{Quarantined: make(map[string]string, len(s.quarantined)), Paused: map[string]Pause{}}
	maps.Copy(h.Quarantined, s.quarantined)
	for pool, c := range s.crashes {
		if now.Before(c.pause.Until) {
			h.Paused[pool] = c.pause
		}
	}
	return h
}

// Paused reports whether a temporary or permanent quarantine blocks starts.
func (s *Scheduler) Paused(pool string, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, permanent := s.quarantined[pool]
	return permanent || now.Before(s.crashes[pool].pause.Until)
}

// RecordCrash starts a pause immediately at the crash limit. The controller
// can then run preflight without holding up the scheduler.
func (s *Scheduler) RecordCrash(pool string, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.crashes == nil {
		s.crashes = map[string]crashLoop{}
	}
	c := s.crashes[pool]
	recent, pause := PoolCrash(c.recent, now)
	c.recent = recent
	if pause {
		c.pause.Until = now.Add(PoolPause)
		c.pause.Why = cmp.Or(c.pause.Why, "sessions crash-looping")
	}
	s.crashes[pool] = c
	return pause
}

// SetPauseReason attaches the failed session and preflight diagnostics.
func (s *Scheduler) SetPauseReason(pool, why string) time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := s.crashes[pool]
	if !c.pause.Until.IsZero() {
		c.pause.Why = why
		s.crashes[pool] = c
	}
	return c.pause.Until
}

// Quarantine records a permanent spawn failure and reports whether the
// pool was already quarantined.
func (s *Scheduler) Quarantine(pool, reason string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.quarantined == nil {
		s.quarantined = map[string]string{}
	}
	_, already := s.quarantined[pool]
	s.quarantined[pool] = reason
	return already
}

// Unquarantine also resets the pool's crash window, even if a temporary
// pause was its only quarantine.
func (s *Scheduler) Unquarantine(pool string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.quarantined, pool)
	delete(s.crashes, pool)
}

// ClearExcept lifts permanent quarantines after reload except for failed
// preflights. Unlike an explicit unquarantine, it retains crash history.
func (s *Scheduler) ClearExcept(failed map[string]string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var cleared []string
	for pool := range s.quarantined {
		if _, keep := failed[pool]; keep {
			continue
		}
		delete(s.quarantined, pool)
		if c, ok := s.crashes[pool]; ok {
			c.pause = Pause{}
			s.crashes[pool] = c
		}
		cleared = append(cleared, pool)
	}
	return cleared
}

const (
	// CrashReleaseReason marks a release by a crashed session in history,
	// so crashes per ticket can be counted.
	CrashReleaseReason = "session crashed"
	// QuarantineLabel excludes a ticket from normal assignment.
	QuarantineLabel   = "quarantined"
	quarantineCrashes = 3
	quarantineFor     = time.Hour
	// PoolMetaPack identifies pool escalation metadata.
	PoolMetaPack = "pool"
	// PoolPause is the cooldown after repeated crashes.
	PoolPause = 15 * time.Minute
)

// TicketCrashes tracks crash releases since the last quarantine label change.
type TicketCrashes []string

// Record folds one history entry into the current crash window.
func (c *TicketCrashes) Record(op, actor string, diff json.RawMessage) {
	var d struct {
		Reason string `json:"reason"`
		Label  string `json:"label"`
	}
	_ = json.Unmarshal(diff, &d)
	switch {
	case (op == "label_add" || op == "label_remove") && d.Label == QuarantineLabel:
		*c = nil
	case op == "release" && d.Reason == CrashReleaseReason:
		*c = append(*c, actor)
	}
}

// Quarantine reports whether the crash threshold has been reached.
func (c TicketCrashes) Quarantine() bool { return len(c) >= quarantineCrashes }

// Until returns the expiry for a new quarantine.
func (c TicketCrashes) Until(now time.Time) time.Time { return now.Add(quarantineFor) }

// Comment explains the crash history and how to release the ticket.
func (c TicketCrashes) Comment(id string, until time.Time, reasons map[string]string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Quarantined until %s: released by %d crashed sessions.\n", until.UTC().Format(time.RFC3339), len(c))
	for _, s := range c {
		fmt.Fprintf(&b, "- %s: %s\n", s, cmp.Or(reasons[s], "unknown"))
	}
	b.WriteString("Undo with `ticket update " + id + " --defer 0` and `label rm " + id + " quarantined`.")
	return b.String()
}

// Escalation describes the ticket for a paused pool.
type Escalation struct {
	Project, Pool, Title, Body string
	Meta                       json.RawMessage
}

// PoolEscalation routes a permanent spawn error to an unaffected pool.
func PoolEscalation(cfg *config.Config, pool, reason string) (Escalation, error) {
	proj := cmp.Or(cfg.Pools[pool].Project, cfg.DefaultProject)
	// The escalation goes where run escalations go (a workflow's
	// escalate_pool in the same project), never to the quarantined pool.
	dest := ""
	for _, name := range slices.Sorted(maps.Keys(cfg.Workflows)) {
		ep := cfg.Workflows[name].EscalatePool
		if q, ok := cfg.Pools[ep]; ok && ep != pool && q.Project == proj {
			dest = ep
			break
		}
	}
	var payload struct {
		Pool struct {
			Name       string `json:"name"`
			Quarantine string `json:"quarantine"`
		} `json:"pool"`
	}
	payload.Pool.Name, payload.Pool.Quarantine = pool, reason
	meta, err := json.Marshal(payload)
	if err != nil {
		return Escalation{}, err
	}
	body := fmt.Sprintf("Pool %s starts no sessions: a spawn failed with an error that will repeat on every attempt.\n\n%s\n\n"+
		"This is a host config problem (a repo or workspace path, an agent command). Fix the config, then `jobshop reload` "+
		"or `jobshop pool unquarantine %s`, and close this ticket.", pool, reason, pool)
	return Escalation{Project: proj, Pool: dest, Title: fmt.Sprintf("Pool %s quarantined: %s", pool, reason), Body: body, Meta: meta}, nil
}
