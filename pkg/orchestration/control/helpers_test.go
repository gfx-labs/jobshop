package control_test

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control/controltest"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// testLog writes to the test's output, so controller logs show only for
// a failing test or with -v (JOB-49).
func testLog(t *testing.T) *slog.Logger {
	return slog.New(slog.NewTextHandler(t.Output(), nil))
}

// noRaceExitSleep sets atexit_sleep_ms=0 in GORACE for the processes the
// tests start. The race runtime sleeps 1s at exit by default (to let
// racing goroutines report), and every host, agent and command step a
// test spawns is this test binary, so each child that exits cost a second
// of wall time under -race (JOB-82). Children inherit the env. A value
// already in GORACE is kept. A build without -race ignores GORACE.
func noRaceExitSleep() {
	v := os.Getenv("GORACE")
	if strings.Contains(v, "atexit_sleep_ms") {
		return
	}
	_ = os.Setenv("GORACE", strings.TrimSpace(v+" atexit_sleep_ms=0"))
}

// seedStore opens root's database while no controller runs on it and
// passes it to fn. Tests that need more rows than one page write them
// here in one transaction: one RPC per row cost seconds under -race
// (JOB-117).
func seedStore(t *testing.T, root config.Root, fn func(st store.Store)) {
	t.Helper()
	st, err := sqlite.Open(t.Context(), root.DB(), sqlite.Options{Now: func() time.Time { return controltest.Epoch }})
	require.NoError(t, err)
	fn(st)
	require.NoError(t, st.Close())
}

func stepFields(t *testing.T, s domain.Ticket) domain.StepFields {
	t.Helper()
	f, err := domain.DecodeFields[domain.StepFields](s)
	require.NoError(t, err)
	return f
}

// claimAs claims ticket id for holder through the admin socket.
func claimAs(t *testing.T, admin *rpc.Client, id, holder string) rpc.ClaimResult {
	t.Helper()
	var cl rpc.ClaimResult
	require.NoError(t, admin.Call(t.Context(), rpc.MethodClaim, rpc.ClaimParams{ID: id, Holder: holder}, &cl))
	return cl
}

func ticketOf(t *testing.T, client *rpc.Client, id string) domain.Ticket {
	t.Helper()
	return getTicket(t, client, id).Ticket
}

func appendConfig(t *testing.T, root config.Root, extra string) {
	t.Helper()
	b, err := os.ReadFile(root.Config())
	require.NoError(t, err)
	testutil.WriteFile(t, root.Config(), append(b, extra...), 0o600)
}

func patchFile(t *testing.T, path, old, replacement string) {
	t.Helper()
	b, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Contains(t, string(b), old)
	testutil.WriteText(t, path, strings.Replace(string(b), old, replacement, 1))
}

// poolOpts sets the fast fake-clock intervals used by fake-agent pool tests.
// A fake clock starting at time.Now() matches child fake-agent subprocesses
// that compute deadlines against wall time (e.g. timed deferrals).
func poolOpts(opt control.Options) control.Options {
	if opt.Clock == nil {
		opt.Clock = clock.NewFake(time.Now())
	}
	if opt.Backoff == 0 {
		opt.Backoff = 100 * time.Millisecond
	}
	if opt.Poll == 0 {
		opt.Poll = 50 * time.Millisecond
	}
	if opt.RestartDelay == 0 {
		opt.RestartDelay = 50 * time.Millisecond
	}
	if opt.MessagePoll == 0 {
		opt.MessagePoll = 50 * time.Millisecond
	}
	return opt
}

// startPool starts a controller with fast fake-clock pool intervals and
// in-process hosts.
func startPool(t *testing.T, root config.Root, opts ...control.Options) *controltest.Controller {
	t.Helper()
	var opt control.Options
	if len(opts) > 0 {
		opt = opts[0]
	}
	return controltest.Start(t, root, poolOpts(opt))
}

// startPoolReal starts a controller with fast fake-clock pool intervals and
// real detached host processes (controller -> host -> agent).
func startPoolReal(t *testing.T, root config.Root, opts ...control.Options) *controltest.Controller {
	t.Helper()
	var opt control.Options
	if len(opts) > 0 {
		opt = opts[0]
	}
	opt.Hosts = controltest.RealHosts
	return controltest.Start(t, root, poolOpts(opt))
}

// waitTicketClosed runs supervisor passes (stepping fake time) until ticket id
// is closed.
func waitTicketClosed(t *testing.T, c *controltest.Controller, id string) {
	t.Helper()
	c.PassEventually(func() bool {
		var got domain.Ticket
		err := c.Admin.Call(t.Context(), rpc.MethodTicketShow, rpc.IDParams{ID: id}, &struct {
			Ticket *domain.Ticket `json:"ticket"`
		}{&got})
		return err == nil && got.Status == domain.StatusClosed
	}, "ticket did not close after supervisor passes")
}

func waitTurn(t *testing.T, c *controltest.Controller) {
	t.Helper()
	c.PassEventually(func() bool {
		_, err := os.Stat(filepath.Join(c.Root.Dir, "started"))
		return err == nil
	}, "agent did not start a turn")
}

func waitRespawn(t *testing.T, c *controltest.Controller, sdir string, oldPid int) int {
	t.Helper()
	var pid int
	c.PassEventually(func() bool {
		pid = hostPidOf(t, sdir)
		return pid != 0 && pid != oldPid && hostRunning(sdir)
	}, "host respawned")
	return pid
}

// cfgBuilder builds a controller YAML config without repeating the
// projects/agents/pools scaffolding. "$ROOT" is expanded on write.
type cfgBuilder struct {
	packFile string
	defProj  string
	projs    []string
	agent    string // "", "fake", "noop", "self"
	cmd      string // overrides os.Args[0] for fake/self agent
	args     []string
	envs     []cfgKV
	agentExt []string
	pools    []cfgPool
	extras   []string
}

type (
	cfgKV   struct{ k, v string }
	cfgPool struct{ name, body string }
)

func newConfig() *cfgBuilder {
	return &cfgBuilder{projs: []string{"js"}}
}

func (b *cfgBuilder) pack(file string) *cfgBuilder {
	b.packFile = file
	return b
}

func (b *cfgBuilder) defaultProject(name string) *cfgBuilder {
	b.defProj = name
	return b
}

func (b *cfgBuilder) projects(names ...string) *cfgBuilder {
	b.projs = names
	return b
}

func (b *cfgBuilder) fakeAgent() *cfgBuilder {
	b.agent = "fake"
	return b
}

func (b *cfgBuilder) noopAgent() *cfgBuilder {
	b.agent = "noop"
	return b
}

func (b *cfgBuilder) selfAgent() *cfgBuilder {
	b.agent = "self"
	return b
}

func (b *cfgBuilder) agentCommand(cmd string) *cfgBuilder {
	b.agent = "fake"
	b.cmd = cmd
	return b
}

func (b *cfgBuilder) agentExtra(raw string) *cfgBuilder {
	b.agent = "fake"
	if s := trimBlock(raw); s != "" {
		b.agentExt = append(b.agentExt, s)
	}
	return b
}

func (b *cfgBuilder) agentArgs(extra ...string) *cfgBuilder {
	b.agent = "fake"
	b.args = append(b.args, extra...)
	return b
}

func (b *cfgBuilder) agentEnv(k, v string) *cfgBuilder {
	b.agent = "fake"
	b.envs = append(b.envs, cfgKV{k, v})
	return b
}

// pool adds a pool with default project: js, agent: fake and (unless repo: or
// dir: is set) dir: "$ROOT".
func (b *cfgBuilder) pool(name, body string) *cfgBuilder {
	body = trimBlock(body)
	var head strings.Builder
	if !hasYAMLKey(body, "project") {
		head.WriteString("project: js\n")
	}
	if !hasYAMLKey(body, "agent") {
		head.WriteString("agent: fake\n")
	}
	if !hasYAMLKey(body, "dir") && !hasYAMLKey(body, "repo") {
		head.WriteString("dir: \"$ROOT\"\n")
	}
	head.WriteString(body)
	b.pools = append(b.pools, cfgPool{name: name, body: trimBlock(head.String())})
	return b
}

// fakePool adds a spawning fake-agent pool (defaulting max_sessions: 1 and
// idle_timeout: 1m).
func (b *cfgBuilder) fakePool(name, body string) *cfgBuilder {
	if b.agent == "" {
		b.agent = "fake"
	}
	body = trimBlock(body)
	var extra strings.Builder
	if !hasYAMLKey(body, "max_sessions") {
		extra.WriteString("max_sessions: 1\n")
	}
	if !hasYAMLKey(body, "idle_timeout") {
		extra.WriteString("idle_timeout: 1m\n")
	}
	extra.WriteString(body)
	return b.pool(name, extra.String())
}

// idlePool adds a non-spawning pool (max_sessions: 0, defaulting agent to
// command: false when none is chosen).
func (b *cfgBuilder) idlePool(name, body string) *cfgBuilder {
	if b.agent == "" {
		b.agent = "noop"
	}
	body = trimBlock(body)
	var extra strings.Builder
	if !hasYAMLKey(body, "max_sessions") {
		extra.WriteString("max_sessions: 0\n")
	}
	extra.WriteString(body)
	return b.pool(name, extra.String())
}

// chatPool adds a chat-type fake-agent pool.
func (b *cfgBuilder) chatPool(name, body string) *cfgBuilder {
	if b.agent == "" {
		b.agent = "fake"
	}
	body = trimBlock(body)
	var extra strings.Builder
	if !hasYAMLKey(body, "type") {
		extra.WriteString("type: chat\n")
	}
	extra.WriteString(body)
	return b.pool(name, extra.String())
}

// with appends a raw top-level YAML block (triggers, hooks, workflows, ...).
func (b *cfgBuilder) with(raw string) *cfgBuilder {
	if s := strings.TrimSpace(raw); s != "" {
		b.extras = append(b.extras, s)
	}
	return b
}

func (b *cfgBuilder) string() string {
	var sb strings.Builder
	if b.packFile != "" {
		fmt.Fprintf(&sb, "pack: %s\n", b.packFile)
	}
	if b.defProj != "" {
		fmt.Fprintf(&sb, "default_project: %s\n", b.defProj)
	}
	if len(b.projs) > 0 {
		sb.WriteString("projects:\n")
		for _, p := range b.projs {
			fmt.Fprintf(&sb, "  %s: {}\n", p)
		}
	}
	cmd := b.cmd
	if cmd == "" {
		cmd = os.Args[0]
	}
	switch b.agent {
	case "fake":
		fmt.Fprintf(&sb, "agents:\n  fake:\n    command: %q\n    args: [fake-agent", cmd)
		for _, a := range b.args {
			fmt.Fprintf(&sb, ", %q", a)
		}
		sb.WriteString("]\n")
		if len(b.envs) > 0 {
			sb.WriteString("    env:\n")
			for _, kv := range b.envs {
				fmt.Fprintf(&sb, "      %s: %q\n", kv.k, kv.v)
			}
		}
		for _, ext := range b.agentExt {
			for line := range strings.Lines(ext) {
				if strings.TrimSpace(line) == "" {
					continue
				}
				sb.WriteString("    ")
				sb.WriteString(strings.TrimRight(line, "\n"))
				sb.WriteByte('\n')
			}
		}
	case "noop":
		sb.WriteString("agents:\n  fake:\n    command: \"false\"\n")
	case "self":
		fmt.Fprintf(&sb, "agents:\n  fake:\n    command: %q\n", cmd)
	}
	if len(b.pools) > 0 {
		sb.WriteString("pools:\n")
		for _, p := range b.pools {
			fmt.Fprintf(&sb, "  %s:\n", p.name)
			for line := range strings.Lines(p.body) {
				if strings.TrimSpace(line) == "" {
					continue
				}
				sb.WriteString("    ")
				sb.WriteString(strings.TrimRight(line, "\n"))
				sb.WriteByte('\n')
			}
		}
	}
	for _, e := range b.extras {
		sb.WriteString(e)
		sb.WriteByte('\n')
	}
	return sb.String()
}

func (b *cfgBuilder) root(t *testing.T) config.Root {
	t.Helper()
	return controltest.NewRoot(t, b.string())
}

func (b *cfgBuilder) write(t *testing.T, root config.Root) {
	t.Helper()
	controltest.WriteConfig(t, root, b.string())
}

func trimBlock(s string) string {
	s = strings.Trim(s, "\n")
	lines := strings.Split(s, "\n")
	minIndent := -1
	for _, l := range lines {
		if strings.TrimSpace(l) == "" {
			continue
		}
		n := len(l) - len(strings.TrimLeft(l, " \t"))
		if minIndent < 0 || n < minIndent {
			minIndent = n
		}
	}
	if minIndent <= 0 {
		return s
	}
	for i, l := range lines {
		if len(l) >= minIndent {
			lines[i] = l[minIndent:]
		}
	}
	return strings.Join(lines, "\n")
}

func hasYAMLKey(body, key string) bool {
	prefix := key + ":"
	for line := range strings.Lines(body) {
		if strings.HasPrefix(line, prefix) {
			return true
		}
	}
	return false
}
