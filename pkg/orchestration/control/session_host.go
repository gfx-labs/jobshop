package control

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	host "github.com/gfx-labs/acphost/pkg/acphost"
	"github.com/gfx-labs/acphost/pkg/proc"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/sandbox"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// sessionCwd is where the agent works: the session worktree or pool dir.
func (c *Controller) sessionCwd(t domain.Ticket) string { return c.sessionCwdIn(c.config(), t) }

// sessionCwdIn is sessionCwd under cfg.
func (c *Controller) sessionCwdIn(cfg *config.Config, t domain.Ticket) string {
	p, ok := cfg.Pools[t.Pool]
	if ok && p.Repo != "" {
		return filepath.Join(c.root.SessionDir(t.ID), "work")
	}
	if ok {
		return p.Dir
	}
	return c.root.SessionDir(t.ID)
}

// hostSpec builds the spec a new host for t would get. EnvHash also covers
// the env the host inherits from this controller, so a deploy that changes
// either is noticed when a live host is adopted.
func (c *Controller) hostSpec(t domain.Ticket, f domain.SessionFields) (session.Spec, string, error) {
	cfg := c.config()
	agent, ok := cfg.Agents[f.Agent]
	if !ok {
		return session.Spec{}, "", fmt.Errorf("unknown agent %q", f.Agent)
	}
	exe, err := c.hostExe()
	if err != nil {
		return session.Spec{}, "", err
	}
	return session.BuildSpec(agent, session.Launch{
		ID: t.ID, HostDir: c.root.SessionDir(t.ID), Socket: c.socketPath(t.ID),
		Exe: exe, Cwd: c.sessionCwdIn(cfg, t), TraceParent: f.TraceParent,
		SandboxKey: sandbox.Key(cfg, t.Pool), IsolationKey: c.isolationKey(t.Pool),
	}), exe, nil
}

// spawnHost prepares the session directory and starts a detached host.
func (c *Controller) spawnHost(t domain.Ticket, f domain.SessionFields) error {
	spec, exe, err := c.hostSpec(t, f)
	if err != nil {
		return err
	}
	dir := c.root.SessionDir(t.ID)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	// A host is about to run here: a dead marker from an earlier close
	// would hide it from the orphan scan.
	c.forgetDead(t.ID)
	worktree, err := c.ensureWorktree(t, spec.Dir)
	if err != nil {
		return err
	}
	home, err := c.sessionMappedHome(t, f)
	if err != nil {
		return err
	}
	cfg := c.config()
	if spec.Sandbox, err = sandbox.BuildSandbox(cfg, t.Pool, dir, exe, spec.Dir, home); err != nil {
		return err
	}
	if err := c.dnsChecks.Check(cfg, t.Pool, spec.Sandbox); err != nil {
		return err
	}
	spec.SetHome(home)
	if err := c.applyIsolation(&spec.Spec, t.Pool); err != nil {
		return err
	}
	if err := spec.Restrict(dir, cfg.IsolationFor(t.Pool).User, f.Slot); err != nil {
		return err
	}
	if home != "" {
		if err := c.checkMappedAccess(spec.Spec, f.Slot, t.Pool); err != nil {
			return err
		}
	}
	if err := spec.Prepare(dir, worktree, c.opt.ShellProbe); err != nil {
		return err
	}
	if c.opt.Hosts != nil {
		if err := c.opt.Hosts.Start(dir); err != nil {
			return err
		}
		c.log.Info("spawned host", "session", t.ID, "in_process", true, "agent", f.Agent)
		return nil
	}
	d, err := c.startDetachedHost(t.ID, dir)
	if err != nil {
		return err
	}
	c.log.Info("spawned host", "session", t.ID, "pid", d.Pid, "agent", f.Agent)
	return nil
}

// hostExe locates the binary shared by sessions and command steps.
func (c *Controller) hostExe() (string, error) {
	if c.opt.HostExe != "" {
		return c.opt.HostExe, nil
	}
	// The host runs the exact build of this controller even if the release
	// symlink moves later.
	return os.Readlink("/proc/self/exe")
}

// stopHost asks a host to stop (it forwards SIGTERM to the agent's group),
// waits for it on its lock, and kills it if it is still running after
// session.HostStopWait. Then it stops what is left of the session's
// processes. In-process hosts (Options.Hosts, tests) stop through their
// runner.
func (c *Controller) stopHost(dir string) {
	if c.opt.Hosts != nil && c.opt.Hosts.Stop(dir) {
		return
	}
	if session.StopDetached(dir, session.HostStopWait) {
		session.StopProcs(dir)
	}
}

// startDetachedHost starts the session host for dir where the config
// places it (JOB-91, #992), see session.StartDetached.
func (c *Controller) startDetachedHost(id, dir string) (*proc.Detached, error) {
	return session.StartDetached(id, dir, session.InheritedEnv(), c.cgroups.HostPlacement(c.config().Limits), c.log)
}

// ensureWorktree makes the session's worktree of the pool repo. It reports
// whether the pool uses a worktree. A missing repo, or a ref or path git
// rejects, is a permanent error (#146).
func (c *Controller) ensureWorktree(t domain.Ticket, cwd string) (bool, error) {
	repo, ref := c.sessionCheckout(c.config(), t)
	if repo == "" {
		return false, nil
	}
	return true, c.addWorktree(repo, ref, cwd, "jobshop session "+t.ID, "pool "+t.Pool)
}

// sessionCheckout is the git checkout and ref session t takes its
// worktree from: the pool's Repos entry for the session's repo key
// (JOB-207), else the pool's repo. "" when the pool has no repo.
func (c *Controller) sessionCheckout(cfg *config.Config, t domain.Ticket) (repo, ref string) {
	p, ok := cfg.Pools[t.Pool]
	if !ok || p.Repo == "" {
		return "", ""
	}
	key := ""
	if f, err := domain.DecodeFields[domain.SessionFields](t); err == nil {
		key = f.Repo
	}
	return p.Checkout(key)
}

// claimNext narrows a pool queue claim to the session's repo key on a
// pool keyed by repo (JOB-207): a keyed session takes only its repo's
// tickets, a default session every other repo's.
func claimNext(cfg *config.Config, pool, repo string, req store.ClaimNext) store.ClaimNext {
	p := cfg.Pools[pool]
	if len(p.Repos) == 0 {
		return req
	}
	if key := p.RepoKey(repo); key != "" {
		req.Repo = key
	} else {
		req.RepoNotIn = p.RepoKeys()
	}
	return req
}

// addWorktree serializes git changes with removals and other users of the checkout.
func (c *Controller) addWorktree(repo, ref, cwd, reason, what string) error {
	c.gitMu.Lock()
	defer c.gitMu.Unlock()
	return session.AddWorktree(c.log, repo, ref, cwd, reason, what)
}

// removeWorktree deletes a session's worktree. caller names the code path
// in the log (#154). The routine removal of a closed session logs at Info;
// the refusal and a failed remove stay Warn. It refuses while the ticket is
// open or the host is alive: a live session's worktree must never go.
func (c *Controller) removeWorktree(cfg *config.Config, t domain.Ticket, caller string) {
	repo, _ := c.sessionCheckout(cfg, t)
	if repo == "" {
		return
	}
	cwd := c.sessionCwdIn(cfg, t)
	if _, err := os.Stat(cwd); err != nil {
		return
	}
	if t.Status != domain.StatusClosed || session.HostAlive(c.root.SessionDir(t.ID)) {
		c.log.Warn("refusing to remove worktree of live session", "session", t.ID, "caller", caller,
			"status", t.Status, "cwd", cwd)
		return
	}
	c.log.Info("removing session worktree", "session", t.ID, "caller", caller, "cwd", cwd)
	c.gitMu.Lock()
	defer c.gitMu.Unlock()
	session.RemoveWorktree(c.log, t.ID, repo, cwd)
}

// The mapped uid, home and ACL work lives in execution/session and execution/sandbox (see
// execution/session/home.go for why a mapped user gets a home of its own). The
// controller keeps what needs config and the durable session fields: which
// pool user applies, the slot, and whether the ticket is closed.

// mappedUser is the host uid and gids a session's agent runs as, or ok
// false when its pool has no isolation.user.
func (c *Controller) mappedUser(pool string, slot *int) (uid int, gids []int, ok bool, err error) {
	return session.MappedUser(c.config().IsolationFor(pool).User, slot)
}

// homes is the mapped users' homes under the controller root.
func (c *Controller) homes() session.Homes {
	return session.Homes{Root: c.root.Dir, Log: c.log}
}

// mappedHomeDir is the home for pool's mapped user: one per pool, or one
// per slot with per_session ids so sessions do not share files.
func (c *Controller) mappedHomeDir(pool string, slot *int) string {
	return c.mappedHomeDirIn(c.config(), pool, slot)
}

// mappedHomeDirIn is mappedHomeDir under cfg.
func (c *Controller) mappedHomeDirIn(cfg *config.Config, pool string, slot *int) string {
	return c.homes().Dir(pool, cfg.IsolationFor(pool).User, slot)
}

// sessionMappedHome returns the mapped user's home for t, prepared, or ""
// when the pool has no isolation.user.
func (c *Controller) sessionMappedHome(t domain.Ticket, f domain.SessionFields) (string, error) {
	uid, gids, ok, err := c.mappedUser(t.Pool, f.Slot)
	if err != nil || !ok {
		return "", err
	}
	cfg := c.config()
	agent := cfg.Agents[cfg.Pools[t.Pool].Agent]
	home := c.mappedHomeDirIn(cfg, t.Pool, f.Slot)
	if err := c.homes().Prepare(home, uid, gids, agent.Credentials); err != nil {
		return "", err
	}
	return home, nil
}

// removeSlotHome deletes a closed per_session session's home (JOB-28).
// Per-pool homes are shared by design and kept. The decision (closed
// session, per_session pool, a slot on the row) is the controller's; the
// deletion is execution/session's.
func (c *Controller) removeSlotHome(cfg *config.Config, t domain.Ticket) {
	u := cfg.IsolationFor(t.Pool).User
	if t.Kind != domain.KindSession || t.Status != domain.StatusClosed || u == nil || u.Slots() == 0 {
		return
	}
	f, err := domain.DecodeFields[domain.SessionFields](t)
	if err != nil || f.Slot == nil {
		return
	}
	c.homes().RemoveSlot(t.ID, c.root.SessionDir(t.ID), c.mappedHomeDirIn(cfg, t.Pool, f.Slot))
}

// checkMappedAccess checks every mount source and the cwd are usable by
// the session's mapped uid, so a wrong mode is one clear permanent error.
func (c *Controller) checkMappedAccess(spec host.Spec, slot *int, pool string) error {
	uid, gids, ok, err := c.mappedUser(pool, slot)
	if err != nil || !ok {
		return err
	}
	return c.homes().CheckAccess(spec, uid, gids)
}

// Per-session isolation (#540): see execution/session/slot.go. The slot is part of
// the session's durable fields, so choosing it stays here: newSession
// holds c.super.slotMu from the pick until the row is created.

// slotStore reads the slots of open sessions from the store. It
// implements session.SlotSource.
type slotStore struct{ store store.Store }

// UsedSlots is the slots of pool's open sessions.
func (s slotStore) UsedSlots(ctx context.Context, pool string) (map[int]bool, error) {
	open, err := s.store.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen, Pool: pool})
	if err != nil {
		return nil, err
	}
	used := map[int]bool{}
	for _, t := range open {
		if f, err := domain.DecodeFields[domain.SessionFields](t); err == nil && f.Slot != nil {
			used[*f.Slot] = true
		}
	}
	return used, nil
}

// slotCapacity is how many more sessions pool may start, or -1 for no
// per-session limit.
func (c *Controller) slotCapacity(ctx context.Context, cfg *config.Config, pool string) int {
	u := cfg.IsolationFor(pool).User
	if u == nil || u.Slots() == 0 {
		return -1
	}
	n, err := session.FreeSlots(ctx, slotStore{c.store}, pool, u.Slots())
	if err != nil {
		return 0
	}
	return n
}

// errSlotsFull is a pool whose per-session range is all in use.
var errSlotsFull = errors.New("per_session range full")

// sessionSlot picks a slot for a new session of pool, or nil when the
// pool does not use per-session ids. Called under c.super.slotMu by newSession,
// so two creates cannot pick the same slot.
func (c *Controller) sessionSlot(ctx context.Context, cfg *config.Config, pool string) (*int, error) {
	u := cfg.IsolationFor(pool).User
	if u == nil || u.Slots() == 0 {
		return nil, nil
	}
	s, ok, err := session.AllocSlot(ctx, slotStore{c.store}, pool, u.Slots())
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("%w: pool %s uses all %d per-session ids", errSlotsFull, pool, u.Slots())
	}
	return &s, nil
}
