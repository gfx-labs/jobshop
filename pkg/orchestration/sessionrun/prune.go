package sessionrun

import (
	"context"
	"os"
	"path/filepath"
	"time"

	host "github.com/gfx-labs/acphost/pkg/acphost"
	"github.com/gfx-labs/jobshop/pkg/domain"
)

// pruneBatch bounds the directories one housekeeping pass prunes, so the
// first pass after enabling the setting on thousands of directories does
// not hold the housekeeping lock for long. The rest follow on later passes.
const pruneBatch = 200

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
}

// Prune removes expired session data. Recheck the ticket and host before
// removing files. The controller serializes worktree removals through git.
func (s Scanner) Prune(ctx context.Context, cutoff time.Time, removeWorktree func(domain.Ticket)) {
	n := 0
	for _, id := range s.State.pruneCandidates() {
		if ctx.Err() != nil || n >= pruneBatch {
			break
		}
		if s.pruneSession(ctx, id, cutoff, removeWorktree) {
			n++
		}
	}
	if n > 0 {
		s.Log.InfoContext(ctx, "session dirs pruned", "dirs", n)
	}
}

// pruneSession prunes one directory and reports whether it removed
// anything. A directory with nothing left to remove is marked pruned and
// not looked at again.
func (s Scanner) pruneSession(ctx context.Context, id string, cutoff time.Time, removeWorktree func(domain.Ticket)) bool {
	dir := s.Dir(id)
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			s.State.markPruned(id)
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
		s.State.markPruned(id)
		return false
	}
	// The ticket is read again here, not trusted from the scan: it may
	// have been reopened since.
	t, err := s.Store.Get(ctx, id)
	if err != nil || t.Kind != domain.KindSession || t.Status != domain.StatusClosed ||
		t.ClosedAt.IsZero() || !t.ClosedAt.Before(cutoff) {
		return false
	}
	if s.HostAlive(dir) {
		s.State.forgetDead(id)
		return false
	}
	// A worktree is removed through git so the pool repo forgets it.
	// removeWorktree is a no-op without one.
	removeWorktree(t)
	for _, name := range rm {
		if _, err := os.Lstat(filepath.Join(dir, name)); err != nil {
			continue // removed already, by git for the worktree
		}
		if name == "work" {
			// git did not remove it (pool gone from the config, repo
			// moved): a plain delete would leave a locked worktree
			// entry in the repo, so it stays for a person.
			s.Log.WarnContext(ctx, "session prune: worktree left", "session", id)
			continue
		}
		if err := os.RemoveAll(filepath.Join(dir, name)); err != nil {
			s.Log.WarnContext(ctx, "session prune: remove", "session", id, "name", name, "err", err)
		}
	}
	s.State.markPruned(id)
	return true
}
