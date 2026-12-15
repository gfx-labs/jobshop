package session

import (
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"strings"

	host "github.com/gfx-labs/acphost/pkg/acphost"
)

// AddWorktree makes a locked, detached worktree of repo at ref (default
// HEAD) in cwd unless cwd exists. what names the owner in errors.
func AddWorktree(log *slog.Logger, repo, ref, cwd, reason, what string) error {
	if _, err := os.Stat(cwd); err == nil {
		return nil
	}
	if st, err := os.Stat(repo); err != nil {
		return host.Permanentf("%s repo %s: %w", what, repo, err)
	} else if !st.IsDir() {
		return host.Permanentf("%s repo %s is not a directory", what, repo)
	}
	if ref == "" {
		ref = "HEAD"
	}
	// Start from the latest remote state; a failed fetch (offline, no
	// remote) still allows a worktree from what is there.
	if out, err := exec.Command("git", "-C", repo, "fetch", "--quiet", "--prune").CombinedOutput(); err != nil {
		log.Warn("git fetch", "repo", repo, "err", err, "out", strings.TrimSpace(string(out)))
	}
	// A worktree deleted without git (rm -rf) stays registered and makes
	// `worktree add` refuse the same path. It is locked (below) and prune
	// skips locked entries, so unlock it first.
	_ = exec.Command("git", "-C", repo, "worktree", "unlock", cwd).Run()
	if out, err := exec.Command("git", "-C", repo, "worktree", "prune").CombinedOutput(); err != nil {
		log.Warn("git worktree prune", "repo", repo, "err", err, "out", strings.TrimSpace(string(out)))
	}
	out, err := exec.Command("git", "-C", repo, "worktree", "add", "--detach",
		"--lock", "--reason", reason, cwd, ref).CombinedOutput()
	if err != nil {
		err = fmt.Errorf("git worktree add: %w: %s", err, strings.TrimSpace(string(out)))
		if worktreeAddPermanent(string(out)) {
			err = &host.PermanentError{Err: err}
		}
		return err
	}
	return nil
}

// worktreeAddPermanent matches git's messages for a repo or ref that is
// not there; lock and transient I/O failures are not matched.
func worktreeAddPermanent(out string) bool {
	for _, s := range []string{"not a git repository", "invalid reference", "not a valid object name", "Permission denied", "No such file or directory"} {
		if strings.Contains(out, s) {
			return true
		}
	}
	return false
}

// RemoveWorktree removes a locked checkout. The caller serializes git operations.
func RemoveWorktree(log *slog.Logger, id, repo, cwd string) {
	// The worktree is locked so outside `git worktree remove` (gh pr merge
	// removing the worktree of a deleted branch) fails; two --force
	// override the lock.
	if out, err := exec.Command("git", "-C", repo, "worktree", "remove", "--force", "--force", cwd).CombinedOutput(); err != nil {
		log.Warn("git worktree remove", "session", id, "err", err, "out", strings.TrimSpace(string(out)))
	}
}
