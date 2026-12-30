package session

import (
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	host "github.com/gfx-labs/acphost/pkg/acphost"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/execution/sandbox"
)

// A pool with isolation.user runs its agent as a mapped host uid that is
// not the controller user, and the controller's home is 0700, so the
// sandbox's "~/" rw paths (build caches, agent state) cannot be bound
// from it (JOB-19). Such a session gets a home of its own under
// <root>/homes, granted to the mapped uid by ACL: per pool, or per slot
// with per_session ids. "~/" rw paths bind from there to the same path
// inside the sandbox, and the agent's credentials files are copied in.
//
// This file holds the filesystem side. Which slot a session has, and
// whether its ticket is closed, are durable state the controller keeps:
// it passes the answers in.

// MappedUser is the host uid and gids a session's agent runs as under u,
// or ok false when u is nil (the pool has no isolation.user).
func MappedUser(u *config.IsolationUser, slot *int) (uid int, gids []int, ok bool, err error) {
	if u == nil {
		return 0, nil, false, nil
	}
	uid, gid := u.MapUID, u.MapGID
	if u.Slots() > 0 && slot != nil {
		uid, gid = uid+*slot, gid+*slot
	}
	gids = []int{gid}
	if u.Slots() > 0 {
		// Per-session agents get no supplementary groups (ApplySlot).
		return uid, gids, true, nil
	}
	for _, g := range u.Groups {
		n, err := config.LookupGroup(g)
		if err != nil {
			return 0, nil, false, host.Permanentf("isolation user: %w", err)
		}
		gids = append(gids, n)
	}
	return uid, gids, true, nil
}

// Homes is the mapped users' home directories under one controller root.
type Homes struct {
	// Root is the controller root dir; homes live in <Root>/homes.
	Root string
	Log  *slog.Logger
}

// Dir is the home for pool's mapped user: one per pool, or one per slot
// with per_session ids so sessions do not share files.
func (h Homes) Dir(pool string, u *config.IsolationUser, slot *int) string {
	name := pool
	if u != nil && u.Slots() > 0 && slot != nil {
		name += "-" + strconv.Itoa(*slot)
	}
	return filepath.Join(h.Root, "homes", name)
}

// Prepare creates home, grants it to uid (and the first gid, so the
// controller's group can still clean up) and copies the agent's
// credentials files into it.
func (h Homes) Prepare(home string, uid int, gids []int, creds []string) error {
	if err := os.MkdirAll(home, 0o700); err != nil {
		return host.Permanentf("isolation home %s: %w", home, err)
	}
	if err := sandbox.RestrictDir(home, uid, gids[0], false); err != nil {
		return err
	}
	for _, p := range creds {
		rel, ok := strings.CutPrefix(p, "~/")
		if !ok {
			continue
		}
		dst := filepath.Join(home, rel)
		if err := os.MkdirAll(filepath.Dir(dst), 0o770); err != nil {
			return host.Permanentf("isolation credentials %s: %w", p, err)
		}
		if err := sandbox.CopyCredential(sandbox.ExpandHome(p), dst); err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				h.Log.Warn("isolation: agent credentials file missing", "path", sandbox.ExpandHome(p))
				continue
			}
			return host.Permanentf("isolation credentials %s: %w", p, err)
		}
	}
	// Directories made above inherit the home's default ACL; files copied
	// in get it too. Redo the tree so the copy is readable by uid.
	return sandbox.RestrictDir(home, uid, gids[0], true)
}

// RemoveSlot deletes a closed per_session session's home (JOB-28), so
// the next session given the same slot starts empty and cannot read what
// this one left. The caller has checked the session is closed and its
// pool has per_session ids; a live host in sessionDir keeps the home.
// The controller can delete agent files through the pool group's default
// ACL entry; a failure is logged, and the next spawn in the slot still
// re-grants the dir.
func (h Homes) RemoveSlot(session, sessionDir, home string) {
	if HostAlive(sessionDir) {
		return
	}
	if err := os.RemoveAll(home); err != nil {
		h.Log.Warn("remove per-session home", "session", session, "home", home, "err", err)
	}
}

// CheckAccess checks every mount source and the cwd of spec are usable
// by the mapped uid, so a wrong mode is one clear permanent error.
// Unsandboxed, the agent opens its session dir and home through the 0700
// root, so it is first let through the root, sessions and homes dirs;
// sandboxed, bwrap binds them as the controller and no grant is needed
// (JOB-53).
func (h Homes) CheckAccess(spec host.Spec, uid int, gids []int) error {
	if spec.Sandbox == nil {
		for _, d := range []string{h.Root, filepath.Join(h.Root, "sessions"), filepath.Join(h.Root, "homes")} {
			if err := sandbox.GrantSearch(d, uid); err != nil {
				return host.Permanentf("isolation: let uid %d through %s: %w", uid, d, err)
			}
		}
	}
	return sandbox.CheckMounts(spec.Sandbox, spec.Dir, uid, gids)
}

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
		// cwd did not exist before the call, so whatever is there is
		// the partial checkout of this attempt.
		cleanPartialWorktree(log, repo, cwd)
		err = fmt.Errorf("git worktree add: %w: %s", err, boundOutput(string(out)))
		if worktreeAddPermanent(string(out)) {
			err = &host.PermanentError{Err: err}
		}
		return err
	}
	return nil
}

// Limits for git output kept in an error: a failed checkout prints one
// line per file, and the error becomes the session's crash reason.
const (
	maxOutputLines = 5
	maxOutputBytes = 1024
)

// boundOutput keeps the first lines of git output and says how many were
// omitted; the first line is the cause.
func boundOutput(out string) string {
	lines := strings.Split(strings.TrimSpace(out), "\n")
	omitted := 0
	if len(lines) > maxOutputLines {
		omitted = len(lines) - maxOutputLines
		lines = lines[:maxOutputLines]
	}
	s := strings.Join(lines, "\n")
	if len(s) > maxOutputBytes {
		s = strings.ToValidUTF8(s[:maxOutputBytes], "") + "..."
	}
	if omitted > 0 {
		s += fmt.Sprintf("\n... and %d more lines", omitted)
	}
	return s
}

// cleanPartialWorktree removes the directory and registration a failed
// `worktree add` left, so a retry starts clean.
func cleanPartialWorktree(log *slog.Logger, repo, cwd string) {
	// The worktree is locked at add time; unlock so remove and prune act.
	_ = exec.Command("git", "-C", repo, "worktree", "unlock", cwd).Run()
	_ = exec.Command("git", "-C", repo, "worktree", "remove", "--force", "--force", cwd).Run()
	if err := os.RemoveAll(cwd); err != nil {
		log.Warn("remove partial worktree", "dir", cwd, "err", err)
	}
	if out, err := exec.Command("git", "-C", repo, "worktree", "prune").CombinedOutput(); err != nil {
		log.Warn("git worktree prune", "repo", repo, "err", err, "out", boundOutput(string(out)))
	}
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
