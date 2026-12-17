package control

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/scaleplan"
	packpkg "github.com/gfx-labs/jobshop/pkg/pack"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite/sqlitetest"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/testutil"
)

// nixosProfile is the part of NixOS's generated /etc/profile that reset
// PATH in a resumed session's tool shell (#253).
const nixosProfile = `if [ -z "$__NIXOS_SET_ENVIRONMENT_DONE" ]; then
  export PATH=/run/current-system/sw/bin
fi
`

func specController(t *testing.T, dir, exe string, cfg *config.Config) *Controller {
	t.Helper()
	c := &Controller{
		root: config.Root{Dir: dir},
		live: new(atomic.Pointer[liveConfig]),
		log:  testutil.DiscardLog(),
		opt:  Options{HostExe: exe},
	}
	installConfig(t, c, cfg)
	return c
}

// TestResumeShellEnv (#253): after a resume jcode runs tools as `bash
// -lc`, which reads /etc/profile. The host spec env must survive that
// with the session PATH (jobshop first) and JOBSHOP_* intact.
func TestResumeShellEnv(t *testing.T) {
	t.Parallel()
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("no bash")
	}
	dir := t.TempDir()
	exe := filepath.Join(t.TempDir(), "bin", "jobshop")
	cfg := &config.Config{
		Agents: map[string]config.Agent{"fake": {Command: "/bin/false"}},
		Pools:  map[string]config.Pool{"dev": {Agent: "fake", Dir: dir}},
	}
	c := specController(t, dir, exe, cfg)
	spec, _, err := c.hostSpec(domain.Ticket{ID: "js-s1", Pool: "dev"}, domain.SessionFields{Agent: "fake"})
	require.NoError(t, err)
	assert.Contains(t, spec.Env, "__NIXOS_SET_ENVIRONMENT_DONE=1")

	profile := filepath.Join(t.TempDir(), "profile")
	testutil.WriteText(t, profile, nixosProfile)
	run := func(script string) string {
		cmd := exec.Command(bash, "--noprofile", "--norc", "-c", script)
		cmd.Env = append([]string{"HOME=" + t.TempDir()}, spec.Env...)
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, string(out))
		return strings.TrimSpace(string(out))
	}
	got := run(". " + profile + `; echo "$PATH|$JOBSHOP_SESSION"`)
	assert.True(t, strings.HasPrefix(got, filepath.Dir(exe)+":"), "session PATH kept: %s", got)
	assert.True(t, strings.HasSuffix(got, "|js-s1"), got)

	// On a NixOS host, the real login shell too.
	if b, err := os.ReadFile("/etc/profile"); err == nil && strings.Contains(string(b), "__NIXOS_SET_ENVIRONMENT_DONE") {
		cmd := exec.Command(bash, "-lc", `echo "$PATH"`)
		cmd.Env = append([]string{"HOME=" + t.TempDir()}, spec.Env...)
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, string(out))
		assert.True(t, strings.HasPrefix(strings.TrimSpace(string(out)), filepath.Dir(exe)+":"), string(out))
	}
}

// TestSessionDirArgExpands (#566): ${SESSION_DIR} in a pack's agent args
// loads without an escape and the controller expands it at session start.
func TestSessionDirArgExpands(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	pack := filepath.Join(dir, "pk")
	require.NoError(t, os.MkdirAll(pack, 0o750))
	testutil.WriteText(t, filepath.Join(pack, packpkg.FileName), `packs: pk: {path: ".", prefix: "", vars: {n: 1}
agents: j: {command: "/bin/true", args: ["acp", "--socket", "${SESSION_DIR}/jcode.sock"]}
pools: dev: {agent: "j", dir: "/tmp", prompt: "x 1"}
}`)
	root := config.Root{Dir: dir}
	testutil.WriteText(t, root.Config(), "projects: {js: {}}\npack: "+filepath.Join(pack, packpkg.FileName)+"\n")
	cfg := loadConfig(t, root)

	c := specController(t, dir, "/bin/jobshop", cfg)
	spec, _, err := c.hostSpec(domain.Ticket{ID: "js-s1", Pool: "dev"}, domain.SessionFields{Agent: "j"})
	require.NoError(t, err)
	assert.Equal(t, []string{"acp", "--socket", filepath.Join(root.SessionDir("js-s1"), "jcode.sock")}, spec.Args)
}

type levelLog struct {
	mu   sync.Mutex
	msgs map[string]slog.Level
}

func (l *levelLog) Enabled(context.Context, slog.Level) bool { return true }
func (l *levelLog) WithAttrs([]slog.Attr) slog.Handler       { return l }
func (l *levelLog) WithGroup(string) slog.Handler            { return l }

func (l *levelLog) Handle(_ context.Context, r slog.Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.msgs[r.Message] = r.Level
	return nil
}

// TestRemoveWorktreeLogLevel: removing a closed session's worktree is
// routine (Info); refusing an open ticket's worktree stays a Warn.
func TestRemoveWorktreeLogLevel(t *testing.T) {
	t.Parallel()
	git := func(dir string, args ...string) {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", dir, "-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false"}, args...)...)
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, string(out))
	}
	repo := t.TempDir()
	git(repo, "init", "-q")
	git(repo, "commit", "-q", "--allow-empty", "-m", "init")

	root := config.Root{Dir: t.TempDir()}
	cfg := &config.Config{Pools: map[string]config.Pool{"dev": {Repo: repo}}}
	rec := &levelLog{msgs: map[string]slog.Level{}}
	c := &Controller{root: root, log: slog.New(rec)}

	tk := domain.Ticket{ID: "js-s-1", Pool: "dev", Status: domain.StatusOpen}
	work := c.sessionCwdIn(cfg, tk)
	require.NoError(t, os.MkdirAll(filepath.Dir(work), 0o755))
	git(repo, "worktree", "add", "-q", "--detach", work)

	c.removeWorktree(cfg, tk, "test")
	assert.Equal(t, slog.LevelWarn, rec.msgs["refusing to remove worktree of live session"])
	assert.NotContains(t, rec.msgs, "removing session worktree")
	assert.DirExists(t, work)

	tk.Status = domain.StatusClosed
	c.removeWorktree(cfg, tk, "test")
	assert.Equal(t, slog.LevelInfo, rec.msgs["removing session worktree"])
	assert.NotContains(t, rec.msgs, "git worktree remove", "the remove succeeded")
	assert.NoDirExists(t, work)
}

func newSlotController(t *testing.T) (*Controller, *config.Config) {
	t.Helper()
	dir := t.TempDir()
	cfg := &config.Config{
		Projects: map[string]config.Project{"js": {}},
		Agents:   map[string]config.Agent{"fake": {Command: "/bin/false"}},
		Pools: map[string]config.Pool{
			"dev": {
				Agent: "fake", Dir: dir,
				Isolation: &config.Isolation{User: &config.IsolationUser{
					UID: 1000, MapUID: 100000, MapGID: 100000, Groups: []string{"100"},
					PerSession: &config.PerSession{Range: 2},
				}},
			},
			"plain": {Agent: "fake", Dir: dir},
		},
	}
	c := fixtureController(t, config.Root{Dir: dir}, cfg, nil, nil)
	t.Cleanup(c.wg.Wait)
	return c, cfg
}

func slotOf(t *testing.T, tk domain.Ticket) int {
	t.Helper()
	f, err := domain.DecodeFields[domain.SessionFields](tk)
	require.NoError(t, err)
	require.NotNil(t, f.Slot)
	return *f.Slot
}

func TestSlotAllocationAndRestart(t *testing.T) {
	t.Parallel()
	c, cfg := newSlotController(t)
	ctx := t.Context()

	assert.Equal(t, 2, c.slotCapacity(ctx, cfg, "dev"))
	assert.Equal(t, -1, c.slotCapacity(ctx, cfg, "plain"), "no per_session: no limit")
	plain, err := c.newSession(ctx, cfg, "test", "js", "plain", "external", "", "s", "", "")
	require.NoError(t, err)
	t.Cleanup(func() { c.closeSession(plain.ID) })
	pf, err := domain.DecodeFields[domain.SessionFields](plain)
	require.NoError(t, err)
	assert.Nil(t, pf.Slot)

	a, err := c.newSession(ctx, cfg, "test", "js", "dev", "external", "", "s", "", "")
	require.NoError(t, err)
	t.Cleanup(func() { c.closeSession(a.ID) })
	assert.Equal(t, 0, slotOf(t, a))

	// A new controller over the same store sees persisted slot 0 and allocates slot 1.
	c2 := &Controller{
		root:  c.root,
		live:  new(atomic.Pointer[liveConfig]),
		store: c.store,
		ctx:   ctx,
		log:   testutil.DiscardLog(),
	}
	installConfig(t, c2, cfg)
	t.Cleanup(c2.wg.Wait)
	b, err := c2.newSession(ctx, cfg, "test", "js", "dev", "external", "", "s", "", "")
	require.NoError(t, err)
	t.Cleanup(func() { c2.closeSession(b.ID) })
	assert.Equal(t, 1, slotOf(t, b))
	assert.Equal(t, 0, c2.slotCapacity(ctx, cfg, "dev"))

	_, err = c2.newSession(ctx, cfg, "test", "js", "dev", "external", "", "s", "", "")
	require.ErrorIs(t, err, errSlotsFull)

	// Ending slot 0 frees the lowest slot for reuse.
	storetest.Close(t, c.store, a.ID, "done")
	assert.Equal(t, 1, c2.slotCapacity(ctx, cfg, "dev"))
	d, err := c2.newSession(ctx, cfg, "test", "js", "dev", "external", "", "s", "", "")
	require.NoError(t, err)
	t.Cleanup(func() { c2.closeSession(d.ID) })
	assert.Equal(t, 0, slotOf(t, d))
}

func TestRemoveSlotHome(t *testing.T) {
	t.Parallel()
	c, cfg := newSlotController(t)
	ctx := t.Context()
	a, err := c.newSession(ctx, cfg, "test", "js", "dev", "external", "", "s", "", "")
	require.NoError(t, err)
	t.Cleanup(func() { c.closeSession(a.ID) })
	b, err := c.newSession(ctx, cfg, "test", "js", "dev", "external", "", "s", "", "")
	require.NoError(t, err)
	t.Cleanup(func() { c.closeSession(b.ID) })
	ha, hb := c.mappedHomeDir("dev", new(slotOf(t, a))), c.mappedHomeDir("dev", new(slotOf(t, b)))
	for _, h := range []string{ha, hb} {
		require.NoError(t, os.MkdirAll(filepath.Join(h, ".cache"), 0o700))
		testutil.WriteText(t, filepath.Join(h, ".cache", "f"), "x")
	}

	c.removeSlotHome(cfg, a)
	assert.DirExists(t, ha, "open session keeps its home")

	closed := storetest.Close(t, c.store, a.ID, "done")
	c.removeSlotHome(cfg, closed)
	assert.NoDirExists(t, ha)
	assert.DirExists(t, hb)
}

type parkedReadCounter struct {
	store.Store
	batch, point int
	batchErr     bool
}

func (s *parkedReadCounter) List(ctx context.Context, f store.Filter) ([]domain.Ticket, error) {
	if f.Ready && len(f.Holders) != 0 {
		s.batch++
		if s.batchErr {
			return nil, errors.New("batch unavailable")
		}
	}
	if f.Ready && f.Holder != "" {
		s.point++
	}
	return s.Store.List(ctx, f)
}

func TestReadyParkedBatchesKeepFirstMatch(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	st, clk := sqlitetest.Open(t)
	var parked []scaleplan.Parked
	for i := range 33 {
		parked = append(parked, scaleplan.Parked{ID: "p" + strconv.Itoa(i)})
	}
	mk := func(holder string, priority int, delay time.Duration) domain.Ticket {
		clk.Advance(time.Second)
		ticket, err := store.Create(ctx, st, "controller", store.NewTicket{
			Project: "js", Kind: domain.KindTask, Title: "test", Pool: "dev",
			Holder: holder, Priority: &priority, DeferUntil: clk.Now().Add(delay),
		})
		require.NoError(t, err)
		return ticket
	}
	mk("p0", 4, 0)
	mk("p0", 1, time.Hour) // ineligible despite its priority
	top := mk("p0", 2, 0)
	last := mk("p32", 3, 0)
	mk("", 1, 0) // an unassigned ready ticket is not a resume candidate

	s := &parkedReadCounter{Store: st}
	want := []scaleplan.ReadyParked{{Parked: parked[0], Since: top.UpdatedAt.UnixNano()}, {Parked: parked[32], Since: last.UpdatedAt.UnixNano()}}
	assert.Equal(t, want, readyParked(ctx, s.List, "js", parked))
	assert.Equal(t, 1, s.batch)
	assert.Equal(t, 1, s.point)

	s.batchErr, s.batch, s.point = true, 0, 0
	assert.Equal(t, want, readyParked(ctx, s.List, "js", parked))
	assert.Equal(t, 1, s.batch)
	assert.Equal(t, 33, s.point)
}
