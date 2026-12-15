package control_test

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	host "github.com/gfx-labs/acphost/pkg/acphost"
	"github.com/gfx-labs/acphost/pkg/cgroup"
	"github.com/gfx-labs/acphost/pkg/proc"
	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Runner state across a controller restart (JOB-196). Each test stops the
// controller while the runner holds state that is only worth anything if
// the next controller reads it back, and checks that behavior.

// sessionFieldsOf reads a session's stored fields.
func sessionFieldsOf(t *testing.T, admin *rpc.Client, id string) domain.SessionFields {
	t.Helper()
	var got rpc.ShowResult
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketShow, rpc.IDParams{ID: id}, &got))
	f, err := domain.DecodeFields[domain.SessionFields](got.Ticket)
	require.NoError(t, err)
	return f
}

// promptLog is the prompts the fake agent received, oldest first.
func promptLog(t *testing.T, dir string) []string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, "prompts"))
	if err != nil {
		return nil
	}
	var out []string
	for line := range strings.Lines(string(b)) {
		var s string
		require.NoError(t, json.Unmarshal([]byte(line), &s))
		out = append(out, s)
	}
	return out
}

// TestRestartKeepsBackoff stops the controller while a session waits out a
// provider rate limit: the next controller does not prompt until the stored
// backoff has passed, then retries the same ticket.
func TestRestartKeepsBackoff(t *testing.T) {
	backoffs := new(atomic.Int32)
	root, start := poolRootOpt(t, "1m", control.Options{
		Hosts: realHosts{}, Log: slog.New(backoffLog{testLog(t).Handler(), backoffs}),
	})
	require.NoError(t, os.WriteFile(filepath.Join(root.Dir, "ratelimit"), []byte("1"), 0o600))
	stop := start()
	defer func() { stop() }()
	admin := dial(t, root.AdminSocket())

	var task domain.Ticket
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketCreate, rpc.CreateParams{Title: "t", Pool: "dev"}, &task))
	show := func(id string) domain.Ticket {
		var got rpc.ShowResult
		require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketShow, rpc.IDParams{ID: id}, &got))
		return got.Ticket
	}
	// Passes only, no clock steps: the backoff must not run out here.
	var id string
	passUntil(t, root.Dir, func() bool {
		var list []domain.Ticket
		require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketList, rpc.ListParams{Kind: domain.KindSession}, &list))
		if len(list) != 1 {
			return false
		}
		id = list[0].ID
		return backoffs.Load() == 1 && sessionFieldsOf(t, admin, id).BackoffUntil != nil
	}, "backoff stored")
	until := *sessionFieldsOf(t, admin, id).BackoffUntil
	require.Len(t, promptLog(t, root.Dir), 1, "the rate limited prompt")

	stop()
	stop = start()
	admin = dial(t, root.AdminSocket())
	// The restarted runner reads the stored backoff and shows it.
	passUntil(t, root.Dir, func() bool {
		var list []rpc.SessionInfo
		require.NoError(t, admin.Call(t.Context(), rpc.MethodSessionList, rpc.SessionListParams{}, &list))
		return len(list) == 1 && list[0].BackoffUntil != nil
	}, "backoff read after restart")
	var list []rpc.SessionInfo
	require.NoError(t, admin.Call(t.Context(), rpc.MethodSessionList, rpc.SessionListParams{}, &list))
	assert.True(t, list[0].BackoffUntil.Equal(until), "same backoff end: %s vs %s", list[0].BackoffUntil, until)
	pass(t, root.Dir, 5)
	assert.Len(t, promptLog(t, root.Dir), 1, "no prompt while the backoff runs")
	assert.Equal(t, domain.StatusInProgress, show(task.ID).Status, "claim kept")

	// Past the backoff the ticket is retried and closed.
	passEventually(t, root.Dir, func() bool { return show(task.ID).Status == domain.StatusClosed }, "ticket not retried")
	assert.Len(t, promptLog(t, root.Dir), 2)
	assert.Nil(t, sessionFieldsOf(t, admin, id).BackoffUntil, "backoff cleared once it passed")
}

// TestRestartKeepsChatPoolPrompt restarts the controller between two chat
// messages: the second turn does not carry the pool prompt again.
func TestRestartKeepsChatPoolPrompt(t *testing.T) {
	root, start := poolRoot(t, "1m")
	f, err := os.OpenFile(filepath.Join(root.Dir, config.FileName), os.O_APPEND|os.O_WRONLY, 0o600)
	require.NoError(t, err)
	_, err = fmt.Fprintf(f, "  chat:\n    project: js\n    agent: fake\n    type: chat\n    prompt: CHAT-POOL-PROMPT\n    dir: %q\nprompt_rules:\n  - {name: chat-always, text: CHAT-ALWAYS, at: before, inject: always, match: {pools: [chat]}}\n", root.Dir)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	stop := start()
	defer func() { stop() }()
	admin := dial(t, root.AdminSocket())
	send := func(text string) rpc.SessionSendResult {
		t.Helper()
		var res rpc.SessionSendResult
		require.NoError(t, admin.Call(t.Context(), rpc.MethodSessionSend, rpc.SessionSendParams{Pool: "chat", Key: "matrix:r:1", Text: text}, &res))
		return res
	}
	first := send("hello")
	passEventually(t, root.Dir, func() bool { return len(promptLog(t, root.Dir)) == 1 }, "first message delivered")
	passEventually(t, root.Dir, func() bool { return sessionFieldsOf(t, admin, first.Session).Delivered != nil }, "delivery stored")
	assert.Contains(t, promptLog(t, root.Dir)[0], "CHAT-POOL-PROMPT")
	assert.Contains(t, promptLog(t, root.Dir)[0], "CHAT-ALWAYS")
	stored := sessionFieldsOf(t, admin, first.Session)
	assert.Contains(t, stored.Injected, "@pool")

	stop()
	stop = start()
	admin = dial(t, root.AdminSocket())
	again := send("after the restart")
	assert.Equal(t, first.Session, again.Session)
	passEventually(t, root.Dir, func() bool { return len(promptLog(t, root.Dir)) == 2 }, "second message delivered")
	p := promptLog(t, root.Dir)[1]
	assert.Contains(t, p, "after the restart")
	assert.NotContains(t, p, "CHAT-POOL-PROMPT", "pool prompt not resent after a controller restart")
	assert.NotContains(t, p, "CHAT-ALWAYS", "pool prompt turn rules not resent: the chat is past its first message turn")
	assert.NotNil(t, sessionFieldsOf(t, admin, first.Session).Delivered)
}

// TestRestartKeepsRecoveryAndSummary respawns a host whose conversation
// cannot be reloaded, and restarts the controller before the next prompt:
// that prompt still opens with the recovery note and the journal summary.
func TestRestartKeepsRecoveryAndSummary(t *testing.T) {
	root, start := poolRootReal(t, "1m")
	stop := start()
	defer func() { stop() }()
	admin := dial(t, root.AdminSocket())
	show := func(id string) domain.Ticket {
		var got rpc.ShowResult
		require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketShow, rpc.IDParams{ID: id}, &got))
		return got.Ticket
	}
	var first domain.Ticket
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketCreate, rpc.CreateParams{Title: "first-ticket-title", Pool: "dev"}, &first))
	passEventually(t, root.Dir, func() bool { return show(first.ID).Status == domain.StatusClosed }, "first ticket not closed")
	var sessions []domain.Ticket
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketList, rpc.ListParams{Kind: domain.KindSession}, &sessions))
	require.Len(t, sessions, 1)
	id := sessions[0].ID
	sdir := root.SessionDir(id)
	pid := hostPidOf(t, sdir)

	require.NoError(t, os.WriteFile(filepath.Join(root.Dir, "loadfail"), nil, 0o600))
	require.NoError(t, admin.Call(t.Context(), rpc.MethodSessionRestart, rpc.SessionRestartParams{ID: id}, nil))
	passEventually(t, root.Dir, func() bool {
		p := hostPidOf(t, sdir)
		f := sessionFieldsOf(t, admin, id)
		return p != 0 && p != pid && hostRunning(sdir) && f.SeedDue && f.RecoveryDue
	}, "host respawned with a new conversation")
	f := sessionFieldsOf(t, admin, id)
	assert.NotEmpty(t, f.ACPSession)
	pid = hostPidOf(t, sdir)

	stop()
	require.True(t, hostRunning(sdir), "host outlives the controller")
	stop = start()
	admin = dial(t, root.AdminSocket())
	var second domain.Ticket
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketCreate, rpc.CreateParams{Title: "second-ticket-title", Pool: "dev"}, &second))
	passEventually(t, root.Dir, func() bool { return show(second.ID).Status == domain.StatusClosed }, "second ticket not closed")
	assert.Equal(t, pid, hostPidOf(t, sdir), "the new controller adopted the respawned host")

	prompts := promptLog(t, root.Dir)
	var p string
	for _, s := range prompts {
		if strings.Contains(s, "second-ticket-title") {
			p = s
		}
	}
	require.NotEmpty(t, p)
	before, after, ok := strings.Cut(p, host.SummaryEnd)
	require.True(t, ok, "prompt seeded with a summary: %q", p)
	assert.Contains(t, before, "first-ticket-title", "summary rebuilt from the journal")
	assert.Contains(t, after, "this session was resumed", "recovery note kept")
	assert.Equal(t, 1, strings.Count(strings.Join(prompts, "\n"), "this session was resumed"), "note once")
	got := sessionFieldsOf(t, admin, id)
	assert.False(t, got.SeedDue || got.RecoveryDue, "marks cleared once the prompt carried them")
}

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// TestOrphanedTickets covers both reasons: a ticket with no pool and one
// whose pool is not configured are listed and warned about once; setting
// a configured pool drops the ticket out.
func TestOrphanedTickets(t *testing.T) {
	var logs syncBuf
	root, start := poolRootOpt(t, "1m", control.Options{Log: slog.New(slog.NewTextHandler(&logs, nil))})
	stop := start()
	defer stop()
	admin := dial(t, root.AdminSocket())

	var none, gone domain.Ticket
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketCreate, rpc.CreateParams{Project: "js", Title: "none"}, &none))
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketCreate, rpc.CreateParams{Project: "js", Title: "gone", Pool: "gone"}, &gone))

	orphaned := func(project string) []string {
		var out []domain.Ticket
		require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketList, rpc.ListParams{Orphaned: true, Project: project}, &out))
		ids := []string{}
		for _, o := range out {
			ids = append(ids, o.ID)
		}
		return ids
	}
	assert.ElementsMatch(t, []string{none.ID, gone.ID}, orphaned(""))
	assert.Empty(t, orphaned("other"))

	warned := func(id, reason string) int {
		n := 0
		for _, l := range strings.Split(logs.String(), "\n") {
			if strings.Contains(l, "ticket has no claimable pool") && strings.Contains(l, "ticket="+id) &&
				strings.Contains(l, "reason="+reason) {
				n++
			}
		}
		return n
	}
	passEventually(t, root.Dir, func() bool {
		return warned(none.ID, "no_pool") == 1 && warned(gone.ID, "unknown_pool") == 1
	}, "condition not met after supervisor passes")
	pass(t, root.Dir, 3)
	assert.Equal(t, 1, warned(none.ID, "no_pool"), "warn once, not every tick")
	assert.Equal(t, 1, warned(gone.ID, "unknown_pool"))

	dev := "dev"
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketUpdate, rpc.UpdateParams{ID: none.ID, Pool: &dev}, nil))
	assert.Equal(t, []string{gone.ID}, orphaned(""))
}

// TestSystemdScopeRestart (#944): with limits.cgroup_driver systemd a
// limited pool's agent runs in a transient scope in the sessions slice.
// The controller restarts twice mid-turn (JOB-99); the host is adopted
// and the scope keeps its memory.max, pids.max and cpu.max. Skipped
// without a systemd manager this process can reach (a user manager, or
// root).
func TestSystemdScopeRestart(t *testing.T) {
	if err := cgroup.CheckManager(); err != nil {
		t.Skipf("no systemd manager: %v", err)
	}
	// A non-root caller must be in its user manager's tree to hand it a
	// process (acphost note 226); a CI runner's job usually is not.
	if b, err := os.ReadFile("/proc/self/cgroup"); os.Geteuid() != 0 && (err != nil || !strings.Contains(string(b), fmt.Sprintf("/user@%d.service/", os.Geteuid()))) {
		t.Skip("not in the user manager's cgroup tree (run under systemd-run --user --scope)")
	}
	root, start := poolRootReal(t, "1m")
	// No dash: a dash nests the slice under its prefix's slice.
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	slice := "jstest" + hex.EncodeToString(b) + ".slice"
	// systemd makes the slice on first use and keeps it; stopping it also
	// ends any scope a failed run left in it.
	t.Cleanup(func() {
		args := []string{"stop", slice}
		if os.Geteuid() != 0 {
			args = append([]string{"--user"}, args...)
		}
		_ = exec.Command("systemctl", args...).Run()
	})
	cfg := fmt.Sprintf(`projects:
  js: {}
agents:
  fake:
    command: %q
    args: [fake-agent]
pools:
  dev:
    project: js
    agent: fake
    max_sessions: 1
    idle_timeout: 1m
    dir: %q
    isolation:
      limits: {memory: 256M, pids: 512, cpu: "1.5"}
limits:
  cgroup_driver: systemd
  sessions_slice: %s
`, os.Args[0], root.Dir, slice)
	require.NoError(t, os.WriteFile(filepath.Join(root.Dir, config.FileName), []byte(cfg), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(root.Dir, "block"), nil, 0o600))
	stop := start()
	admin := dial(t, root.AdminSocket())
	var task domain.Ticket
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketCreate, rpc.CreateParams{Title: "t", Pool: "dev"}, &task))
	passEventually(t, root.Dir, func() bool {
		quarantined(t, admin)
		_, err := os.Stat(filepath.Join(root.Dir, "started"))
		return err == nil
	}, "limited agent started its turn")

	var sessions []domain.Ticket
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketList, rpc.ListParams{Kind: domain.KindSession}, &sessions))
	require.Len(t, sessions, 1)
	sdir := root.SessionDir(sessions[0].ID)
	iso, ok, err := host.ReadIsolation(sdir)
	require.NoError(t, err)
	require.True(t, ok)
	require.NotNil(t, iso.Cgroup)
	assert.Equal(t, cgroup.DriverSystemd, iso.Cgroup.Driver)
	unit, err := cgroup.ScopeUnit(sessions[0].ID, 1)
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(iso.Cgroup.Unit, strings.TrimSuffix(unit, "1.scope")), iso.Cgroup.Unit)
	assert.Contains(t, iso.Cgroup.Dir, "/"+slice+"/", "the scope is in the sessions slice")
	limits := func() map[string]string {
		m := map[string]string{}
		for _, f := range []string{"memory.max", "pids.max", "cpu.max"} {
			b, err := os.ReadFile(filepath.Join(iso.Cgroup.Dir, f))
			require.NoError(t, err, f)
			m[f] = strings.TrimSpace(string(b))
		}
		return m
	}
	before := limits()
	assert.Equal(t, map[string]string{"memory.max": "268435456", "pids.max": "512", "cpu.max": "150000 100000"}, before)
	procs, err := os.ReadFile(filepath.Join(iso.Cgroup.Dir, "cmd", "cgroup.procs"))
	require.NoError(t, err)
	assert.NotEmpty(t, strings.TrimSpace(string(procs)), "the agent runs in the scope's leaf")
	pid, err := os.ReadFile(filepath.Join(sdir, proc.SupervisorPidFile))
	require.NoError(t, err)
	// The host is in its own scope in the slice, outside the controller's
	// unit (#992).
	hcg, err := os.ReadFile(filepath.Join("/proc", strings.TrimSpace(string(pid)), "cgroup"))
	require.NoError(t, err)
	hostUnit, err := cgroup.HostScopeUnit(sessions[0].ID, 1)
	require.NoError(t, err)
	assert.Contains(t, string(hcg), "/"+slice+"/"+strings.TrimSuffix(hostUnit, "1.scope"), "host in an acphost-host scope in the slice")
	assert.True(t, strings.HasSuffix(strings.TrimSpace(string(hcg)), ".scope"), string(hcg))

	// Two restarts (JOB-99): the cgroupfs EBUSY of JOB-97 showed on the
	// restart after the first.
	for i := range 2 {
		stop()
		require.True(t, hostRunning(sdir), "host outlives the controller (restart %d)", i+1)
		stop = start()
		// Serving: a stop during startup cancels the migration.
		admin = dial(t, root.AdminSocket())
		assert.Equal(t, before, limits(), "the scope keeps its limits across restart %d", i+1)
	}
	defer func() { stop() }()

	require.NoError(t, os.WriteFile(filepath.Join(root.Dir, "go"), nil, 0o600))
	passEventually(t, root.Dir, func() bool {
		var got domain.Ticket
		require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketShow, rpc.IDParams{ID: task.ID}, &struct {
			Ticket *domain.Ticket `json:"ticket"`
		}{&got}))
		return got.Status == domain.StatusClosed
	}, "the adopted turn closes the ticket")
	pid2, err := os.ReadFile(filepath.Join(sdir, proc.SupervisorPidFile))
	require.NoError(t, err)
	assert.Equal(t, string(pid), string(pid2), "same host adopted")
	assert.Equal(t, before, limits(), "limits unchanged after the turn")
}
