package control

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	host "github.com/gfx-labs/acphost/pkg/acphost"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/orchestration/tickprobe"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// Session list state (JOB-32). session.list used to walk every session
// directory and read the exit file and journal tail of every closed
// session on each request. A closed session's host state no longer
// changes, so it is saved on the ticket when the session ends, and the
// directory walk for orphaned hosts runs once per housekeeping pass.
// Liveness of open sessions is still read at request time: a stored
// value goes stale on a host crash or controller restart.

const (
	// endedBackfillBatch bounds how many old closed sessions one pass fills.
	endedBackfillBatch = 100
	// directClosedGets is how many directories closedSessions checks with one
	// Get each before it reads all closed session ids in one query. A
	// steady-state scan has a few new directories, where a Get is cheaper than
	// listing thousands of tickets; the first scan after a start has thousands.
	directClosedGets = 8
	// pruneBatch bounds the directories one housekeeping pass prunes, so the
	// first pass after enabling the setting on thousands of directories does
	// not hold the housekeeping lock for long. The rest follow on later passes.
	pruneBatch = 200
)

// keptSessionFiles are what stays of a pruned session directory: the
// journal in either form and its index (Desk, recall, `session attach`,
// the session list's tail), spec.json (what the session was started
// with) and exit.json (the exit reason session.list shows for a dead
// host). Everything else is host runtime state, sockets or scratch.
var keptSessionFiles = map[string]bool{
	host.JournalFile:           true,
	host.CompressedJournalFile: true,
	host.IndexFile:             true,
	"spec.json":                true,
	host.ExitFile:              true,
	deadMarkerFile:             true,
}

// deadMarkerFile is written into the directory of a closed session whose
// host has stopped, so the first scan after a controller restart does not
// probe every such directory again (#1540). spawnHost and a scan that finds
// the ticket open again remove it.
const deadMarkerFile = "scan.dead"

// idleRecheck is how often the scan probes the directories it found with a
// stopped host and no closed ticket (no ticket, or one in another state),
// which have no dead marker. Between rechecks they are skipped, not
// probed (two opens and a marker stat each, 1.2s over 11353 directories,
// #1558). A host that starts in one is the spawn path's own: it clears the
// mark through forgetDead, and the recheck is the backstop.
const idleRecheck = 10 * time.Minute

// scanState is shared by housekeeping, session.list and explicit reaps.
// Its zero value is ready for use. No lock is held during I/O.
type scanState struct {
	mu          sync.Mutex
	orphans     []string
	scanned     bool
	endedFilled bool
	// idle is the directories the last walk probed as stopped without a
	// closed ticket; idleAt is when it last probed all of them.
	idle   map[string]bool
	idleAt time.Time

	deadMu sync.Mutex
	dead   map[string]bool // closed tickets whose hosts have stopped
	pruned map[string]bool // subset already pruned
}

func (s *scanState) isDead(id string) bool {
	s.deadMu.Lock()
	defer s.deadMu.Unlock()
	return s.dead[id]
}

func (s *scanState) markDead(id string) {
	s.deadMu.Lock()
	defer s.deadMu.Unlock()
	if s.dead == nil {
		s.dead = map[string]bool{}
	}
	s.dead[id] = true
}

func (s *scanState) forgetDead(id string) {
	s.deadMu.Lock()
	defer s.deadMu.Unlock()
	delete(s.dead, id)
	delete(s.pruned, id)
}

// pruneCandidates lists the dead-closed ids not yet pruned.
func (s *scanState) pruneCandidates() []string {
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

func (s *scanState) markPruned(id string) {
	s.deadMu.Lock()
	defer s.deadMu.Unlock()
	if s.pruned == nil {
		s.pruned = map[string]bool{}
	}
	s.pruned[id] = true
}

// markDead remembers that the closed session's host has stopped, in memory
// and in its directory. The file is best effort: a directory the controller
// cannot write is probed again after a restart.
func (c *Controller) markDead(id string) {
	c.super.scan.markDead(id)
	_ = os.WriteFile(filepath.Join(c.root.SessionDir(id), deadMarkerFile), nil, 0o600)
}

// forgetDead drops the dead mark of a session that is open again or whose
// host is starting.
func (c *Controller) forgetDead(id string) {
	c.super.scan.forgetDead(id)
	_ = os.Remove(filepath.Join(c.root.SessionDir(id), deadMarkerFile))
}

// knownDead tells whether the closed session's host is known stopped: from
// memory, or from the marker an earlier controller wrote, which it then
// loads into memory.
func (c *Controller) knownDead(id string) bool {
	if c.super.scan.isDead(id) {
		return true
	}
	if _, err := os.Stat(filepath.Join(c.root.SessionDir(id), deadMarkerFile)); err != nil {
		return false
	}
	c.super.scan.markDead(id)
	return true
}

func (c *Controller) isHostAlive(dir string) bool {
	if c.hostAlive != nil {
		return c.hostAlive(dir)
	}
	return session.HostAlive(dir)
}

// slowScan is the scan length that gets a log line: the slow tick threshold.
func (c *Controller) slowScan() time.Duration {
	if c.probe != nil {
		return c.probe.Threshold
	}
	return tickprobe.DefaultThreshold
}

// hostEnded reads a stopped host's state from its session directory.
func hostEnded(dir string) domain.SessionEnded {
	e := domain.SessionEnded{HostPid: session.HostPid(dir)}
	if ex, ok := host.ReadExit(dir); ok {
		e.Exit = ex.Reason
	}
	if seq, at := host.JournalTail(dir); seq > 0 {
		e.Seq, e.SeqTime = seq, &at
	}
	return e
}

// saveEnded stores the host state of a session that just ended.
func (c *Controller) saveEnded(ctx context.Context, id string) {
	e := hostEnded(c.root.SessionDir(id))
	if err := c.updateSessionFields(ctx, id, func(f *domain.SessionFields) { f.Ended = &e }); err != nil {
		c.log.WarnContext(ctx, "save ended session state", "session", id, "err", err)
	}
}

// reapOrphans stops hosts whose session is not open: leftovers from a crash
// between spawn and record, or from a session closed while the controller
// was down.
func (c *Controller) reapOrphans(ctx context.Context, open []domain.Ticket) {
	for _, id := range c.orphans(ctx, open) {
		c.log.WarnContext(ctx, "stopping orphaned host", "session", id)
		c.stopHost(c.root.SessionDir(id))
	}
}

// scannedOrphans returns the last housekeeping pass's orphaned host ids.
// Before the first pass it walks the directories itself.
func (c *Controller) scannedOrphans(ctx context.Context, open []domain.Ticket) []string {
	c.super.scan.mu.Lock()
	ids, ok := slices.Clone(c.super.scan.orphans), c.super.scan.scanned
	c.super.scan.mu.Unlock()
	if !ok {
		return c.orphans(ctx, open)
	}
	return ids
}

// orphans walks for live hosts without open tickets, even after a scan.
func (c *Controller) orphans(ctx context.Context, open []domain.Ticket) []string {
	closed := closedSessions{store: c.store, log: c.log}
	return c.walkSessionDirs(ctx, open, closed.has, nil)
}

// walkSessionDirs skips dead hosts of closed sessions (#1311). Without that
// cache every pass would probe every session ever made. The cache is also the
// scan.dead marker in each directory, so a restart starts with it (#1540). Report even skipped
// directories to each so the scan timings account for the whole walk.
func (c *Controller) walkSessionDirs(ctx context.Context, open []domain.Ticket, closed func(context.Context, string) bool, each func(string, time.Duration)) []string {
	return c.walkDirs(ctx, open, closed, each, false)
}

// walkDirs is walkSessionDirs; with skipIdle (the housekeeping scan) it
// leaves out the directories the last walk found idle until idleRecheck
// has passed.
func (c *Controller) walkDirs(ctx context.Context, open []domain.Ticket, closed func(context.Context, string) bool, each func(string, time.Duration), skipIdle bool) []string {
	var idle map[string]bool // skipped this walk; nil when all are probed
	now := c.now()
	full := true
	if skipIdle {
		c.super.scan.mu.Lock()
		if !c.super.scan.idleAt.IsZero() && now.Sub(c.super.scan.idleAt) < idleRecheck {
			idle, full = c.super.scan.idle, false
		}
		c.super.scan.mu.Unlock()
	}
	nextIdle := map[string]bool{}
	keep := map[string]bool{}
	for _, t := range open {
		keep[t.ID] = true
	}
	entries, err := os.ReadDir(c.root.SessionDir(""))
	if err != nil {
		return nil
	}
	// Decide which directories need a probe first, so the probes can run
	// together; the results are applied in directory order below.
	var probe []string
	for _, e := range entries {
		id := e.Name()
		switch {
		case keep[id]:
			// Open again (a closed session can be reopened): forget it
			// so the next time it closes its host is checked.
			c.forgetDead(id)
		case idle[id]:
			nextIdle[id] = true
		case !c.knownDead(id):
			probe = append(probe, id)
		}
	}
	alive, took := session.ProbeHosts(probe, c.root.SessionDir, c.isHostAlive, c.now)
	var out []string
	p := 0
	for _, e := range entries {
		id := e.Name()
		var d time.Duration
		if p < len(probe) && probe[p] == id {
			switch {
			case alive[p]:
				out = append(out, id)
			case closed(ctx, id):
				c.markDead(id)
			default:
				nextIdle[id] = true
			}
			d = took[p]
			p++
		}
		if each != nil {
			each(id, d)
		}
	}
	if skipIdle {
		c.super.scan.mu.Lock()
		c.super.scan.idle = nextIdle
		if full {
			c.super.scan.idleAt = now
		}
		c.super.scan.mu.Unlock()
	}
	return out
}

// closedSessions tells whether a session directory's ticket is closed. A
// directory with no ticket, or a ticket in another state, is not: its host
// may not have started yet, so it is probed again next scan. Past
// directClosedGets lookups it answers from one ClosedSessions read, which
// scanSessions loads first when backfilling Ended (#1345). That read returns
// ids and an ended flag, not whole tickets (#1361). One walk owns it.
type closedSessions struct {
	store store.Store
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

// scanSessions walks the session directories: it keeps the ids with a live
// host and no open session ticket, and fills Ended on closed sessions that
// ended before it was recorded. It is a housekeeping step, not a tick
// step (JOB-221): it does file I/O for every session directory ever made
// (thousands) and, until Ended is filled, reads the journal tail of closed
// sessions, which can decompress a whole journal. Under tickMu it held the
// pass for up to 31s while the host was under CPU pressure. A scan at or
// over the slow tick threshold logs "slow scan_sessions" with the
// substep times.
func (c *Controller) scanSessions(ctx context.Context) {
	c.scanSessionsWith(ctx, c.slowScan(), c.scanHook)
}

func (c *Controller) scanSessionsWith(ctx context.Context, threshold time.Duration, hook func(string)) {
	tm := &scanTimes{now: c.now, hook: hook, last: c.now()}
	if c.probe != nil {
		// The same evidence as a slow tick (#1535): the writer holders and
		// longest hold in the scan's window, read only if the scan is slow.
		a := c.probe.Snap()
		tm.evidence = func() []attribute.KeyValue {
			return c.probe.Report(a, c.probe.Snap(), nil).Attrs()
		}
	}
	defer tm.report(ctx, c.log, threshold)
	open, err := c.store.List(ctx, store.Filter{Kind: domain.KindSession, Statuses: []domain.Status{domain.StatusOpen, domain.StatusInProgress}, Limit: math.MaxInt32})
	tm.mark(&tm.ListOpen, "list_open")
	if err != nil {
		return
	}
	closed := closedSessions{store: c.store, log: c.log}
	// Until Ended is filled the closed tickets are needed for the backfill
	// anyway: read them once before the walk, so the walk does not read one
	// ticket per directory (#1345).
	c.super.scan.mu.Lock()
	done := c.super.scan.endedFilled
	c.super.scan.mu.Unlock()
	var listErr error
	if !done {
		listErr = closed.load(ctx)
		tm.mark(&tm.ListClosed, "list_closed")
	}
	orphans := c.walkDirs(ctx, open, closed.has, tm.directory, true)
	tm.mark(&tm.Walk, "walk")
	tm.Orphans = len(orphans)
	c.super.scan.mu.Lock()
	c.super.scan.orphans = orphans
	c.super.scan.scanned = true
	c.super.scan.mu.Unlock()
	if !done && listErr == nil {
		defer tm.mark(&tm.Backfill, "backfill")
		if tm.fillEnded(ctx, orphans, closed.list, c.saveEnded) {
			c.super.scan.mu.Lock()
			c.super.scan.endedFilled = true
			c.super.scan.mu.Unlock()
		}
	}
}

// scanTimes is where one scan spent its time (JOB-221): the substeps,
// what each walked, and the slowest single directory or session, so a
// slow scan names its cause.
type scanTimes struct {
	now                                  func() time.Time
	hook                                 func(string)
	evidence                             func() []attribute.KeyValue
	last                                 time.Time
	ListOpen, Walk, ListClosed, Backfill time.Duration
	Dirs, Orphans, Filled                int
	SlowestDir, SlowestEnded             time.Duration
	SlowestDirID, SlowestEndedID         string
}

func (s scanTimes) total() time.Duration { return s.ListOpen + s.Walk + s.ListClosed + s.Backfill }

// attrs is the span and log form of the times.
func (s scanTimes) attrs() []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.Float64("jobshop.scan.list_open_seconds", s.ListOpen.Seconds()),
		attribute.Float64("jobshop.scan.walk_seconds", s.Walk.Seconds()),
		attribute.Int("jobshop.scan.dirs", s.Dirs),
		attribute.Int("jobshop.scan.orphans", s.Orphans),
		attribute.Float64("jobshop.scan.slowest_dir_seconds", s.SlowestDir.Seconds()),
		attribute.String("jobshop.scan.slowest_dir", s.SlowestDirID),
		attribute.Float64("jobshop.scan.list_closed_seconds", s.ListClosed.Seconds()),
		attribute.Float64("jobshop.scan.backfill_seconds", s.Backfill.Seconds()),
		attribute.Int("jobshop.scan.backfilled", s.Filled),
		attribute.Float64("jobshop.scan.slowest_ended_seconds", s.SlowestEnded.Seconds()),
		attribute.String("jobshop.scan.slowest_ended", s.SlowestEndedID),
	}
}

// mark adds the elapsed time to the current substep.
func (s *scanTimes) mark(d *time.Duration, name string) {
	if s.hook != nil {
		s.hook(name)
	}
	now := s.now()
	*d += now.Sub(s.last)
	s.last = now
}

// directory records one directory and tracks the slowest lookup.
func (s *scanTimes) directory(id string, took time.Duration) {
	s.Dirs++
	if took > s.SlowestDir {
		s.SlowestDir, s.SlowestDirID = took, id
	}
}

// report annotates the scan span and logs slow scans.
func (s *scanTimes) report(ctx context.Context, log *slog.Logger, threshold time.Duration) {
	trace.SpanFromContext(ctx).SetAttributes(s.attrs()...)
	if s.total() < threshold {
		return
	}
	args := []any{"seconds", fmt.Sprintf("%.3f", s.total().Seconds())}
	for _, kv := range s.attrs() {
		args = append(args, strings.TrimPrefix(string(kv.Key), "jobshop.scan."), kv.Value.String())
	}
	if s.evidence != nil {
		for _, kv := range s.evidence() {
			args = append(args, strings.TrimPrefix(string(kv.Key), "jobshop.tick."), kv.Value.String())
		}
	}
	log.WarnContext(ctx, "slow scan_sessions", args...)
}

// fillEnded skips live orphans and reports whether backfill is complete.
func (s *scanTimes) fillEnded(ctx context.Context, orphans []string, closed []store.ClosedSession, save func(context.Context, string)) bool {
	n := 0
	for _, cs := range closed {
		if cs.Ended || slices.Contains(orphans, cs.ID) {
			continue // host still running: filled once it is reaped
		}
		if n == endedBackfillBatch {
			return false
		}
		n++
		s.Filled++
		start := s.now()
		save(ctx, cs.ID)
		if took := s.now().Sub(start); took > s.SlowestEnded {
			s.SlowestEnded, s.SlowestEndedID = took, cs.ID
		}
	}
	return true
}

// pruneSessions removes the runtime files, sockets, scratch and worktree
// of closed sessions whose host is dead and which closed more than
// sessions.prune_after ago (#1324). It runs after scanSessions.
func (c *Controller) pruneSessions(ctx context.Context, cfg *config.Config) {
	after := cfg.Sessions.PruneAfter.Or(0)
	if after <= 0 {
		return
	}
	cutoff := c.now().Add(-after)
	n := 0
	for _, id := range c.super.scan.pruneCandidates() {
		if ctx.Err() != nil || n >= pruneBatch {
			break
		}
		if c.pruneSession(ctx, cfg, id, cutoff) {
			n++
		}
	}
	if n > 0 {
		c.log.InfoContext(ctx, "session dirs pruned", "dirs", n)
	}
}

// pruneSession prunes one directory and reports whether it removed
// anything. A directory with nothing left to remove is marked pruned and
// not looked at again.
func (c *Controller) pruneSession(ctx context.Context, cfg *config.Config, id string, cutoff time.Time) bool {
	dir := c.root.SessionDir(id)
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			c.super.scan.markPruned(id)
		}
		return false
	}
	var rm []string
	for _, e := range entries {
		if !keptSessionFiles[e.Name()] {
			rm = append(rm, e.Name())
		}
	}
	if len(rm) == 0 {
		c.super.scan.markPruned(id)
		return false
	}
	// The ticket is read again here, not trusted from the scan: it may
	// have been reopened since.
	t, err := c.store.Get(ctx, id)
	if err != nil || t.Kind != domain.KindSession || t.Status != domain.StatusClosed ||
		t.ClosedAt.IsZero() || !t.ClosedAt.Before(cutoff) {
		return false
	}
	if c.isHostAlive(dir) {
		c.forgetDead(id)
		return false
	}
	// A worktree is removed through git so the pool repo forgets it.
	// removeWorktree is a no-op without one.
	c.removeWorktree(cfg, t, "session prune")
	for _, name := range rm {
		if _, err := os.Lstat(filepath.Join(dir, name)); err != nil {
			continue // removed already, by git for the worktree
		}
		if name == "work" {
			// git did not remove it (pool gone from the config, repo
			// moved): a plain delete would leave a locked worktree
			// entry in the repo, so it stays for a person.
			c.log.WarnContext(ctx, "session prune: worktree left", "session", id)
			continue
		}
		if err := os.RemoveAll(filepath.Join(dir, name)); err != nil {
			c.log.WarnContext(ctx, "session prune: remove", "session", id, "name", name, "err", err)
		}
	}
	c.super.scan.markPruned(id)
	return true
}
