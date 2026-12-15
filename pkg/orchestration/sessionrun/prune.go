package sessionrun

import (
	"context"
	"log/slog"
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

// Pruner rechecks the ticket and host before deleting runtime files. The
// controller serializes git removals and owns the scan and pruning caches.
type Pruner struct {
	Dir                    func(string) string
	Get                    func(context.Context, string) (domain.Ticket, error)
	HostAlive              func(string) bool
	RemoveWorktree         func(domain.Ticket)
	MarkPruned, ForgetDead func(string)
	Log                    *slog.Logger
}

// Prune removes expired session data.
func (p Pruner) Prune(ctx context.Context, ids []string, cutoff time.Time) {
	n := 0
	for _, id := range ids {
		if ctx.Err() != nil || n >= pruneBatch {
			break
		}
		if p.pruneSession(ctx, id, cutoff) {
			n++
		}
	}
	if n > 0 {
		p.Log.InfoContext(ctx, "session dirs pruned", "dirs", n)
	}
}

// pruneSession prunes one directory and reports whether it removed
// anything. A directory with nothing left to remove is marked pruned and
// not looked at again.
func (p Pruner) pruneSession(ctx context.Context, id string, cutoff time.Time) bool {
	dir := p.Dir(id)
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			p.MarkPruned(id)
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
		p.MarkPruned(id)
		return false
	}
	// The ticket is read again here, not trusted from the scan: it may
	// have been reopened since.
	t, err := p.Get(ctx, id)
	if err != nil || t.Kind != domain.KindSession || t.Status != domain.StatusClosed ||
		t.ClosedAt.IsZero() || !t.ClosedAt.Before(cutoff) {
		return false
	}
	if p.HostAlive(dir) {
		p.ForgetDead(id)
		return false
	}
	// A worktree is removed through git so the pool repo forgets it.
	// removeWorktree is a no-op without one.
	p.RemoveWorktree(t)
	for _, name := range rm {
		if _, err := os.Lstat(filepath.Join(dir, name)); err != nil {
			continue // removed already, by git for the worktree
		}
		if name == "work" {
			// git did not remove it (pool gone from the config, repo
			// moved): a plain delete would leave a locked worktree
			// entry in the repo, so it stays for a person.
			p.Log.WarnContext(ctx, "session prune: worktree left", "session", id)
			continue
		}
		if err := os.RemoveAll(filepath.Join(dir, name)); err != nil {
			p.Log.WarnContext(ctx, "session prune: remove", "session", id, "name", name, "err", err)
		}
	}
	p.MarkPruned(id)
	return true
}
