package control_test

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	host "github.com/gfx-labs/acphost/pkg/acphost"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// TestControllerRestart restarts the controller mid-turn: the host and
// agent survive, the new controller adopts them, and the turn's result
// still closes the ticket.
func TestControllerRestart(t *testing.T) {
	t.Parallel()
	root := newConfig().fakePool("dev", "").root(t)
	writeMarker(t, root, "block")
	c := startPoolReal(t, root)

	task := createTicket(t, c.Admin, rpc.CreateParams{Title: "t", Pool: "dev"})
	waitTurn(t, c)

	sessions := sessionTickets(t, c.Admin)
	require.Len(t, sessions, 1)
	sdir := root.SessionDir(sessions[0].ID)
	pid := hostPidOf(t, sdir)
	require.NotZero(t, pid)

	c.Stop()
	require.True(t, hostRunning(sdir), "host outlives the controller")
	c = c.Restart()
	// The agent's JOBSHOP_SOCKET is served again by the new controller
	// (#325), so it can still comment, close or release.
	cli := c.Dial(filepath.Join(sdir, "cli.sock"))
	assert.Equal(t, task.ID, ticketOf(t, cli, task.ID).ID)
	writeMarker(t, root, "go")

	waitTicketClosed(t, c, task.ID)
	assert.Equal(t, pid, hostPidOf(t, sdir), "same host adopted")
	assert.Equal(t, domain.StatusOpen, ticketOf(t, c.Admin, sessions[0].ID).Status)
}

// TestEnvRefresh adopts an idle host whose spec env no longer matches what
// the controller would write: it is respawned and the session stays open.
func TestEnvRefresh(t *testing.T) {
	t.Parallel()
	root := newConfig().fakePool("dev", "").root(t)
	c := startPoolReal(t, root)

	task := createTicket(t, c.Admin, rpc.CreateParams{Title: "t", Pool: "dev"})
	waitTicketClosed(t, c, task.ID)
	sessions := sessionTickets(t, c.Admin)
	require.Len(t, sessions, 1)
	sdir := root.SessionDir(sessions[0].ID)
	pid := hostPidOf(t, sdir)
	require.NotZero(t, pid)
	c.Stop()

	// Pretend the host was spawned by an older deploy with another env.
	spec, err := session.Read(sdir)
	require.NoError(t, err)
	spec.Env = append(spec.Env, "OLD_DEPLOY=1")
	spec.EnvHash = "old"
	require.NoError(t, session.Write(sdir, spec))

	// The respawned agent's tool shell keeps the session env (#780).
	writeMarker(t, root, "shellenv")
	c = c.Restart()
	waitRespawn(t, c, sdir, pid)
	c.PassEventually(func() bool {
		_, err := os.Stat(filepath.Join(root.Dir, "shellenv.out"))
		return err == nil
	}, "respawned agent ran its shell")
	out, err := os.ReadFile(filepath.Join(root.Dir, "shellenv.out"))
	require.NoError(t, err)
	shell := strings.TrimSpace(string(out))
	assert.True(t, strings.HasPrefix(shell, filepath.Dir(os.Args[0])+":"), "jobshop's dir first on the shell PATH: %s", shell)
	assert.True(t, strings.HasSuffix(shell, "|"+sessions[0].ID), "JOBSHOP_SESSION in the shell: %s", shell)
	assert.Contains(t, shell, os.Getenv("PATH"), "the controller PATH is kept")
	c.PassEventually(func() bool {
		s, err := session.Read(sdir)
		return err == nil && s.EnvHash != "old"
	}, "spec env hash updated")
	assert.Equal(t, domain.StatusOpen, ticketOf(t, c.Admin, sessions[0].ID).Status)

	// The refreshed host resumed the conversation: a new ticket gets a turn.
	next := createTicket(t, c.Admin, rpc.CreateParams{Title: "after refresh", Pool: "dev"})
	waitTicketClosed(t, c, next.ID)
	assert.Equal(t, domain.StatusOpen, ticketOf(t, c.Admin, sessions[0].ID).Status, "same session, not crashed")
}

// TestSessionRestartIdle restarts an idle session: the host is replaced
// with a freshly built spec, a ticket it holds stays claimed, and the crash
// counter does not move.
func TestSessionRestartIdle(t *testing.T) {
	t.Parallel()
	root := newConfig().fakePool("dev", "").root(t)
	c := startPoolReal(t, root)
	admin := c.Admin
	task := createTicket(t, admin, rpc.CreateParams{Title: "t", Pool: "dev"})
	waitTicketClosed(t, c, task.ID)
	sessions := sessionTickets(t, admin)
	require.Len(t, sessions, 1)
	id := sessions[0].ID
	sdir := root.SessionDir(id)
	pid := hostPidOf(t, sdir)

	// A ticket the session holds but will not be prompted with (deferred).
	// Defer before claiming: the idle runner polls ClaimNext, which resumes
	// any undeferred ticket the session holds and the agent would close it.
	// Claim by id ignores defer_until.
	held := createTicket(t, admin, rpc.CreateParams{Title: "held", Pool: "other", Project: "js"})
	later := time.Now().Add(time.Hour)
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketUpdate, rpc.UpdateParams{ID: held.ID, DeferUntil: &later}, nil))
	claimAs(t, admin, held.ID, id)

	// Change the agent's env in the config and reload. The idle runner
	// re-checks the env hash on every poll (#106) and refreshes the host
	// by itself, so wait for that before restarting: asserting the old
	// spec right after the reload raced the refresh (#327).
	oldSpec, err := session.Read(sdir)
	require.NoError(t, err)
	require.NotContains(t, oldSpec.Env, "RESTART_MARK=1")
	newConfig().agentEnv("RESTART_MARK", "1").fakePool("dev", "").write(t, root)
	require.NoError(t, admin.Call(t.Context(), rpc.MethodReload, struct{}{}, nil))
	c.PassEventually(func() bool {
		s, err := session.Read(sdir)
		p := hostPidOf(t, sdir)
		return err == nil && slices.Contains(s.Env, "RESTART_MARK=1") && p != 0 && p != pid && hostRunning(sdir)
	}, "reload refreshed the host")
	refreshed, err := session.Read(sdir)
	require.NoError(t, err)
	assert.NotEqual(t, oldSpec.EnvHash, refreshed.EnvHash, "fresh spec")
	pid = hostPidOf(t, sdir)

	var res rpc.SessionRestartResult
	require.NoError(t, admin.Call(t.Context(), rpc.MethodSessionRestart, rpc.SessionRestartParams{ID: id}, &res))
	assert.Equal(t, pid, res.HostPid)
	waitRespawn(t, c, sdir, pid)
	s, err := session.Read(sdir)
	require.NoError(t, err)
	assert.Contains(t, s.Env, "RESTART_MARK=1", "spec reflects the reloaded config")

	got := ticketOf(t, admin, held.ID)
	assert.Equal(t, domain.StatusInProgress, got.Status, "claim kept")
	assert.Equal(t, id, got.Holder)
	assert.Equal(t, domain.StatusOpen, ticketOf(t, admin, id).Status)
	infos := listSessions(t, admin, rpc.SessionListParams{})
	require.Len(t, infos, 1)
	assert.Zero(t, infos[0].Crashes, "not a crash")

	// The resumed conversation takes new work. Release the held ticket
	// first: the fake agent closes "the current ticket", which needs one.
	require.NoError(t, admin.Call(t.Context(), rpc.MethodRelease, rpc.ReleaseParams{ID: held.ID, Reason: "test"}, nil))
	next := createTicket(t, admin, rpc.CreateParams{Title: "after", Pool: "dev"})
	waitTicketClosed(t, c, next.ID)

	// Unknown, closed and non-session ids are errors.
	assert.ErrorIs(t, admin.Call(t.Context(), rpc.MethodSessionRestart, rpc.SessionRestartParams{ID: "js-nope"}, nil), domain.ErrNotFound)
	assert.Error(t, admin.Call(t.Context(), rpc.MethodSessionRestart, rpc.SessionRestartParams{ID: next.ID}, nil))
	ext := newSession(t, admin, rpc.SessionNewParams{Agent: "ext"})
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketClose, rpc.CloseParams{ID: ext.Ticket.ID}, nil))
	assert.Error(t, admin.Call(t.Context(), rpc.MethodSessionRestart, rpc.SessionRestartParams{ID: ext.Ticket.ID}, nil))
	sess := c.Dial(filepath.Join(sdir, "cli.sock"))
	assert.ErrorIs(t, sess.Call(t.Context(), rpc.MethodSessionRestart, rpc.SessionRestartParams{ID: id}, nil), rpc.ErrForbidden)
}

// TestSessionRestartBusy: a restart waits for the running turn; --now
// cancels it and the restarted host gets the still-claimed ticket again.
func TestSessionRestartBusy(t *testing.T) {
	t.Parallel()
	root := newConfig().fakePool("dev", "").root(t)
	writeMarker(t, root, "block")
	c := startPoolReal(t, root)
	admin := c.Admin
	started := filepath.Join(root.Dir, "started")
	first := createTicket(t, admin, rpc.CreateParams{Title: "a", Pool: "dev"})
	waitTurn(t, c)
	sessions := sessionTickets(t, admin)
	require.Len(t, sessions, 1)
	id := sessions[0].ID
	sdir := root.SessionDir(id)
	pid := hostPidOf(t, sdir)

	// Without --now the turn keeps running.
	require.NoError(t, admin.Call(t.Context(), rpc.MethodSessionRestart, rpc.SessionRestartParams{ID: id}, nil))
	c.Pass(3)
	assert.Equal(t, pid, hostPidOf(t, sdir), "busy host not restarted")
	assert.Equal(t, domain.StatusInProgress, ticketOf(t, admin, first.ID).Status)
	writeMarker(t, root, "go")
	waitTicketClosed(t, c, first.ID)
	pid = waitRespawn(t, c, sdir, pid)

	// --now cancels a running turn; the ticket stays claimed.
	require.NoError(t, os.Remove(filepath.Join(root.Dir, "go")))
	require.NoError(t, os.Remove(started))
	second := createTicket(t, admin, rpc.CreateParams{Title: "b", Pool: "dev"})
	waitTurn(t, c)
	require.NoError(t, os.Remove(started))
	require.NoError(t, admin.Call(t.Context(), rpc.MethodSessionRestart, rpc.SessionRestartParams{ID: id, Now: true}, nil))
	waitRespawn(t, c, sdir, pid)
	got := ticketOf(t, admin, second.ID)
	assert.Equal(t, domain.StatusInProgress, got.Status, "claim kept")
	assert.Equal(t, id, got.Holder)
	waitTurn(t, c) // the new host is prompted with the held ticket
	writeMarker(t, root, "go")
	waitTicketClosed(t, c, second.ID)
	assert.Equal(t, domain.StatusOpen, ticketOf(t, admin, id).Status)
	infos := listSessions(t, admin, rpc.SessionListParams{})
	require.Len(t, infos, 1)
	assert.Zero(t, infos[0].Crashes)
}

// TestWorktreeDeleted removes a live session's git worktree, as happened on
// gasserver (2026-11-01): the session respawns its host with a new worktree
// and keeps working instead of failing every tool call.
func TestWorktreeDeleted(t *testing.T) {
	t.Parallel()
	root := newConfig().root(t)
	repo := initGitRepo(t, filepath.Join(root.Dir, "repo"))
	newConfig().fakePool("dev", fmt.Sprintf("repo: %q\nref: master", repo)).write(t, root)
	c := startPoolReal(t, root)
	admin := c.Admin

	first := createTicket(t, admin, rpc.CreateParams{Title: "a", Pool: "dev"})
	waitTicketClosed(t, c, first.ID)

	sessions := sessionTickets(t, admin)
	require.Len(t, sessions, 1)
	sdir := root.SessionDir(sessions[0].ID)
	work := filepath.Join(sdir, "work")
	oldPid := hostPidOf(t, sdir)
	require.NotZero(t, oldPid)

	// #154: an outside `git worktree remove --force` (gh pr merge deleting
	// the branch's worktree) must not remove a live session's worktree.
	out, err := exec.Command("git", "-C", repo, "worktree", "remove", "--force", work).CombinedOutput()
	require.Error(t, err, "locked worktree removed: %s", out)
	assert.Contains(t, string(out), "locked")
	_, err = os.Stat(work)
	require.NoError(t, err, "worktree still there")

	require.NoError(t, os.RemoveAll(work))

	c.PassEventually(func() bool {
		pid := hostPidOf(t, sdir)
		_, werr := os.Stat(work)
		return pid != 0 && pid != oldPid && werr == nil
	}, "host respawned with a new worktree")

	second := createTicket(t, admin, rpc.CreateParams{Title: "b", Pool: "dev"})
	waitTicketClosed(t, c, second.ID)
	sessions = sessionTickets(t, admin)
	assert.Len(t, sessions, 1, "same session, not a new one")
	assert.Equal(t, domain.StatusOpen, sessions[0].Status)
}

// TestLoadFallback respawns a session whose agent cannot reload the old
// conversation, either because it lacks LoadSession or because
// session/load fails: the session starts a new conversation and the next
// prompt opens with a summary of the journal, without crash-looping.
func TestLoadFallback(t *testing.T) {
	t.Parallel()
	// nojournal: session/load fails and the journal file is gone too
	// (JOB-14); the summary comes from the recall index.
	for _, name := range []string{"noload", "loadfail", "nojournal"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			marker := name
			if name == "nojournal" {
				marker = "loadfail"
			}
			root := newConfig().fakePool("dev", "").root(t)
			c := startPoolReal(t, root)
			admin := c.Admin
			first := createTicket(t, admin, rpc.CreateParams{Title: "first-ticket-title", Pool: "dev"})
			waitTicketClosed(t, c, first.ID)
			sessions := sessionTickets(t, admin)
			require.Len(t, sessions, 1)
			id := sessions[0].ID
			sdir := root.SessionDir(id)
			pid := hostPidOf(t, sdir)

			writeMarker(t, root, marker)
			if name == "nojournal" {
				// The agent closes the ticket mid-turn and the journal is
				// indexed when the turn ends (afterTurn): wait for the
				// record before deleting the file, or there is nothing to
				// summarize from (#1024).
				c.PassEventually(func() bool {
					var hits []store.RecallHit
					err := admin.Call(t.Context(), rpc.MethodRecall, rpc.RecallParams{Query: "first-ticket-title", Kind: "journal"}, &hits)
					return err == nil && slices.ContainsFunc(hits, func(h store.RecallHit) bool { return h.Ref == id })
				}, "journal indexed for recall")
				require.NoError(t, os.Remove(filepath.Join(sdir, host.JournalFile)))
			}
			require.NoError(t, admin.Call(t.Context(), rpc.MethodSessionRestart, rpc.SessionRestartParams{ID: id}, nil))
			waitRespawn(t, c, sdir, pid)

			second := createTicket(t, admin, rpc.CreateParams{Title: "second-ticket-title", Pool: "dev"})
			waitTicketClosed(t, c, second.ID)

			prompts := readPrompts(t, root)
			idx := slices.IndexFunc(prompts, func(p string) bool { return strings.Contains(p, "second-ticket-title") })
			require.GreaterOrEqual(t, idx, 0)
			p := prompts[idx]
			assert.True(t, strings.HasPrefix(p, "Summary of the earlier conversation"), "summary first: %q", p)
			before, after, ok := strings.Cut(p, host.SummaryEnd)
			require.True(t, ok)
			assert.Contains(t, before, "first-ticket-title", "summary covers the old turn")
			assert.Contains(t, after, "You have claimed Jobshop ticket "+second.ID)
			const note = "this session was resumed"
			assert.Contains(t, after, note, "resumed session gets the recovery note")
			assert.NotContains(t, prompts[0], note, "a new session gets no recovery note")
			assert.Equal(t, 1, strings.Count(strings.Join(prompts, "\n"), note), "note once per respawn")
			assert.NotContains(t, prompts[idx-1], host.SummaryEnd, "no extra turn for the summary")

			infos := listSessions(t, admin, rpc.SessionListParams{})
			require.Len(t, infos, 1)
			assert.Zero(t, infos[0].Crashes, "not crash-looping")
			assert.Equal(t, domain.StatusOpen, ticketOf(t, admin, id).Status)
		})
	}
}

// TestUnknownSessionFallback: the agent rejects the stored ACP session id
// mid-session. The runner opens one new conversation on the same host,
// seeded with the journal summary, without a restart and keeping the
// held ticket (JOB-65).
func TestUnknownSessionFallback(t *testing.T) {
	t.Parallel()
	// The forget file's content picks the agent's error: empty is jcode's
	// -32602, "towa" is -32002 with data.sessionId (JOB-214).
	for name, forget := range map[string]string{"jcode": "", "towa": "towa"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			testUnknownSessionFallback(t, forget)
		})
	}
}

func testUnknownSessionFallback(t *testing.T, forget string) {
	root := newConfig().fakePool("dev", "").root(t)
	c := startPool(t, root)
	admin := c.Admin
	first := createTicket(t, admin, rpc.CreateParams{Title: "first-ticket-title", Pool: "dev"})
	waitTicketClosed(t, c, first.ID)
	sessions := sessionTickets(t, admin)
	require.Len(t, sessions, 1)
	id := sessions[0].ID
	sf := func() domain.SessionFields {
		f, err := domain.DecodeFields[domain.SessionFields](ticketOf(t, admin, id))
		require.NoError(t, err)
		return f
	}
	oldACP := sf().ACPSession
	require.NotEmpty(t, oldACP)

	testutil.WriteText(t, filepath.Join(root.Dir, "forget"), forget)
	second := createTicket(t, admin, rpc.CreateParams{Title: "second-ticket-title", Pool: "dev"})
	waitTicketClosed(t, c, second.ID)

	got := ticketOf(t, admin, second.ID)
	assert.Equal(t, domain.StatusClosed, got.Status)
	assert.NotEqual(t, "failed", got.Resolution, "held ticket finished, not failed")
	newACP := sf().ACPSession
	assert.NotEqual(t, oldACP, newACP, "one new conversation")
	assert.Equal(t, "s2", newACP, "exactly one session/new after the first")

	prompts := readPrompts(t, root)
	idx := slices.IndexFunc(prompts, func(p string) bool { return strings.Contains(p, "second-ticket-title") })
	require.GreaterOrEqual(t, idx, 0)
	before, after, ok := strings.Cut(prompts[idx], host.SummaryEnd)
	require.True(t, ok, "prompt seeded with a summary: %q", prompts[idx])
	assert.Contains(t, before, "first-ticket-title", "summary covers the old turn")
	assert.Contains(t, after, "You have claimed Jobshop ticket "+second.ID)

	infos := listSessions(t, admin, rpc.SessionListParams{})
	require.Len(t, infos, 1)
	assert.Zero(t, infos[0].Crashes, "no restart counted")
	assert.Equal(t, domain.StatusOpen, ticketOf(t, admin, id).Status)
}

// TestQuarantine runs an agent that dies on every prompt: three crashed
// sessions quarantine the ticket and pause the pool.
func TestQuarantine(t *testing.T) {
	t.Parallel()
	// In-process hosts: the agent still crashes as a process (#467).
	root := newConfig().fakePool("dev", "").root(t)
	writeMarker(t, root, "crash")
	c := startPool(t, root, control.Options{RestartDelay: 10 * time.Millisecond})
	admin := c.Admin

	task := createTicket(t, admin, rpc.CreateParams{Title: "t", Pool: "dev"})
	c.PassEventually(func() bool { return slices.Contains(ticketOf(t, admin, task.ID).Labels, "quarantined") }, "ticket quarantined")
	got := ticketOf(t, admin, task.ID)
	assert.Equal(t, domain.StatusOpen, got.Status)
	assert.True(t, got.DeferUntil.After(time.Now().Add(50*time.Minute)), "deferred about an hour")

	sessions := sessionTickets(t, admin)
	require.Len(t, sessions, 3)
	for _, s := range sessions {
		assert.Equal(t, "crashed", s.Resolution)
	}

	// The pool is paused: ready work starts no session.
	createTicket(t, admin, rpc.CreateParams{Title: "u", Pool: "dev"})
	c.Pass(3)
	assert.Len(t, sessionTickets(t, admin), 3, "pool paused")
}

// TestStuck runs an agent that never closes its ticket: after two unclosed
// turns the session ends as stuck instead of claiming more work.
func TestStuck(t *testing.T) {
	t.Parallel()
	root := newConfig().fakePool("dev", "").root(t)
	writeMarker(t, root, "noclose")
	c := startPoolReal(t, root)
	admin := c.Admin

	for _, title := range []string{"a", "b", "c"} {
		createTicket(t, admin, rpc.CreateParams{Title: title, Pool: "dev"})
	}
	var sessions []domain.Ticket
	c.PassEventually(func() bool {
		sessions = listTickets(t, admin, rpc.ListParams{Kind: domain.KindSession, Status: domain.StatusClosed})
		return len(sessions) > 0
	}, "stuck session closed")
	assert.Equal(t, "stuck", sessions[0].Resolution)
	// #301: the reminder says no wake will come, and the stuck reason
	// records how the last turn ended.
	b, _ := os.ReadFile(filepath.Join(root.Dir, "prompts"))
	assert.Contains(t, string(b), "Nothing will wake you")
	var got rpc.ShowResult
	c.PassEventually(func() bool {
		got = getTicket(t, admin, sessions[0].ID)
		return len(got.Comments) > 0
	}, "stuck reason recorded")
	reason := got.Comments[len(got.Comments)-1].Body
	assert.Contains(t, reason, "stop_reason end_turn")
	assert.Contains(t, reason, "Waiting on the CI wake.")
}

// TestAgentBusy has the agent refuse prompts as "Already processing a
// message", as jcode did on gasserver (2026-11-01, two dev sessions ended
// crashed). The session cancels, then respawns its host, and the ticket
// still closes without the session ending crashed.
func TestAgentBusy(t *testing.T) {
	t.Parallel()
	root := newConfig().fakePool("dev", "").root(t)
	testutil.WriteText(t, filepath.Join(root.Dir, "busy"), "5")
	c := startPoolReal(t, root)
	admin := c.Admin

	task := createTicket(t, admin, rpc.CreateParams{Title: "t", Pool: "dev"})
	waitTicketClosed(t, c, task.ID)
	assert.Equal(t, "done", ticketOf(t, admin, task.ID).Resolution)

	sessions := sessionTickets(t, admin)
	require.Len(t, sessions, 1)
	assert.Equal(t, domain.StatusOpen, sessions[0].Status, "session did not end crashed")
}

// backoffLog counts the controller's rate-limit backoff log records. The
// backoff lasts 100-400ms, so polling session.list for BackoffUntil missed
// it under -race load (#372); a log record cannot be missed.
type backoffLog struct {
	slog.Handler
	n *atomic.Int32
}

func (h backoffLog) Handle(ctx context.Context, r slog.Record) error {
	if r.Message == "provider rate limited, backing off" || r.Message == "provider unreachable, backing off" {
		h.n.Add(1)
	}
	return h.Handler.Handle(ctx, r)
}

func (h backoffLog) WithAttrs(a []slog.Attr) slog.Handler {
	return backoffLog{h.Handler.WithAttrs(a), h.n}
}

func (h backoffLog) WithGroup(g string) slog.Handler {
	return backoffLog{h.Handler.WithGroup(g), h.n}
}

// TestRateLimitBackoff has the agent fail prompts with a 429 a few times:
// the session keeps its claim and host, backs off without restarting, and
// the retried turn closes the ticket. Run for jcode's text and for towa's
// typed overload stop (JOB-215).
func TestRateLimitBackoff(t *testing.T) {
	t.Parallel()
	for name, content := range map[string]string{"jcode": "3", "towa": "3 towa"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			testProviderBackoff(t, "ratelimit", content, 3)
		})
	}
}

// TestProviderUnreachableBackoff (JOB-66): provider transport errors back
// off on the same host like a 429, with no restart or quarantine, and the
// ticket stays claimed until the retried turn closes it. Run for jcode's
// text and for towa's typed network stop (JOB-215).
func TestProviderUnreachableBackoff(t *testing.T) {
	t.Parallel()
	for name, content := range map[string]string{"jcode": "4", "towa": "4 towa"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			testProviderBackoff(t, "netfail", content, 4)
		})
	}
}

func testProviderBackoff(t *testing.T, marker, failures string, want int32) {
	t.Helper()
	backoffs := new(atomic.Int32)
	root := newConfig().fakePool("dev", "").root(t)
	testutil.WriteText(t, filepath.Join(root.Dir, marker), failures)
	c := startPoolReal(t, root, control.Options{Log: slog.New(backoffLog{testLog(t).Handler(), backoffs})})
	admin := c.Admin

	task := createTicket(t, admin, rpc.CreateParams{Title: "t", Pool: "dev"})

	hostPid := 0
	c.PassEventually(func() bool {
		for _, s := range listSessions(t, admin, rpc.SessionListParams{}) {
			// The retry may close the ticket between reading backoff and
			// reading the claim; otherwise the claim must still be held.
			if s.BackoffUntil != nil && s.Current != task.ID {
				assert.Equal(t, domain.StatusClosed, ticketOf(t, admin, task.ID).Status, "claim kept while backing off")
			}
			if s.HostPid == 0 {
				continue
			}
			if hostPid == 0 {
				hostPid = s.HostPid
			}
			assert.Equal(t, hostPid, s.HostPid, "no restart")
		}
		return ticketOf(t, admin, task.ID).Status == domain.StatusClosed
	}, "task closed after backoff")
	assert.Equal(t, want, backoffs.Load(), "one backoff per failure")
	assert.Equal(t, "done", ticketOf(t, admin, task.ID).Resolution)

	sessions := sessionTickets(t, admin)
	require.Len(t, sessions, 1, "no extra sessions started")
	assert.Equal(t, domain.StatusOpen, sessions[0].Status, "not crashed or quarantined")
	assert.Equal(t, hostPid, hostPidOf(t, root.SessionDir(sessions[0].ID)), "same host")
	b, err := os.ReadFile(filepath.Join(root.Dir, marker))
	require.NoError(t, err)
	assert.Equal(t, "0", strings.Fields(string(b))[0], "every failure was used")
}
