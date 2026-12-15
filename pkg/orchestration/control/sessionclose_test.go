package control_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control/controltest"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSessionClose closes a working session (JOB-111): the dry run lists
// its claim, a session socket without the grant is refused, and the close
// ends the session at once, hands the ticket back to its pool without a
// failure, keeps the journal readable and lets a new session take the work.
func TestSessionClose(t *testing.T) {
	root, start := poolRoot(t, "1m")
	writeMarker(t, root, "block")
	stop := start()
	defer stop()
	admin := dial(t, root.AdminSocket())
	show := func(id string) rpc.ShowResult { return getTicket(t, admin, id) }

	task := createTicket(t, admin, rpc.CreateParams{Title: "work", Pool: "dev"})
	waitTurnStarted(t, root)
	sessID := show(task.ID).Ticket.Holder
	require.NotEmpty(t, sessID)

	var dry rpc.SessionCloseResult
	require.NoError(t, admin.Call(t.Context(), rpc.MethodSessionClose, rpc.SessionCloseParams{ID: sessID, DryRun: true}, &dry))
	assert.True(t, dry.DryRun)
	require.Len(t, dry.Held, 1)
	assert.Equal(t, rpc.HeldTicket{ID: task.ID, Title: "work", Kind: domain.KindTask, Status: domain.StatusInProgress, Pool: "dev"}, dry.Held[0])
	assert.Equal(t, domain.StatusOpen, show(sessID).Ticket.Status, "dry run leaves the session open")

	sess := dial(t, filepath.Join(root.SessionDir(sessID), "cli.sock"))
	assert.ErrorIs(t, sess.Call(t.Context(), rpc.MethodSessionClose, rpc.SessionCloseParams{ID: sessID}, nil), rpc.ErrForbidden)
	err := admin.Call(t.Context(), rpc.MethodSessionClose, rpc.SessionCloseParams{ID: sessID, Handoff: "nope"}, nil)
	assert.ErrorIs(t, err, domain.ErrInvalid)

	var res rpc.SessionCloseResult
	require.NoError(t, admin.Call(t.Context(), rpc.MethodSessionClose, rpc.SessionCloseParams{ID: sessID, Reason: "answered"}, &res))
	require.NotNil(t, res.Session)
	assert.Equal(t, domain.StatusClosed, res.Session.Status)
	assert.Equal(t, "closed", res.Session.Resolution)
	require.Len(t, res.Held, 1)

	got := show(task.ID)
	assert.Equal(t, domain.StatusOpen, got.Ticket.Status)
	assert.Empty(t, got.Ticket.Holder)
	assert.Equal(t, "dev", got.Ticket.Pool)
	require.NotEmpty(t, got.Comments)
	assert.Contains(t, got.Comments[len(got.Comments)-1].Body, "handed back to pool dev")
	sc := show(sessID)
	assert.True(t, strings.HasPrefix(sc.Comments[len(sc.Comments)-1].Body, "Session closed by admin: answered"), sc.Comments[len(sc.Comments)-1].Body)

	var j rpc.SessionJournalResult
	require.NoError(t, admin.Call(t.Context(), rpc.MethodSessionJournal, rpc.SessionJournalParams{ID: sessID}, &j))
	assert.NotEmpty(t, j.Frames, "journal of a closed session stays readable")
	assert.ErrorIs(t, admin.Call(t.Context(), rpc.MethodSessionClose, rpc.SessionCloseParams{ID: sessID}, nil), domain.ErrClosed)

	// The slot is free: a new session takes the handed-back ticket.
	writeMarker(t, root, "go")
	passEventually(t, root.Dir, func() bool { return show(task.ID).Ticket.Status == domain.StatusClosed }, "a new session finishes the ticket")
	assert.NotEqual(t, sessID, show(task.ID).Ticket.Holder)
}

// setPoolConfig rewrites the dev pool's model lines and reloads if asked.
func setPoolConfig(t *testing.T, root config.Root, lines string) {
	t.Helper()
	path := root.Config()
	b, err := os.ReadFile(path)
	require.NoError(t, err)
	s := string(b)
	if i := strings.Index(s, "    # model\n"); i >= 0 {
		s = s[:i]
	}
	s += "    # model\n" + lines
	testutil.WriteText(t, path, s)
}

func configSets(t *testing.T, root config.Root) string {
	t.Helper()
	b, _ := os.ReadFile(filepath.Join(root.Dir, "configsets"))
	return string(b)
}

// TestSessionConfig (#304): options are set before the first turn, an
// unadvertised id is skipped, a reload applies between turns and never
// during one, and `session config` overrides and resets one session.
func TestSessionConfig(t *testing.T) {
	root, start := poolRootReal(t, "1m")
	writeMarker(t, root, "configopts")
	setPoolConfig(t, root, "    model: m1\n    config_options: {other_id: x}\n")
	stop := start()
	defer stop()
	admin := dial(t, root.AdminSocket())
	show := func(id string) domain.Ticket { return getTicket(t, admin, id).Ticket }
	info := func() rpc.SessionInfo {
		infos := listSessions(t, admin, rpc.SessionListParams{})
		require.Len(t, infos, 1)
		return infos[0]
	}

	task := createTicket(t, admin, rpc.CreateParams{Title: "t", Pool: "dev"})
	passEventually(t, root.Dir, func() bool { return show(task.ID).Status == domain.StatusClosed }, "condition not met after supervisor passes")
	assert.Equal(t, "model=m1 busy=false\n", configSets(t, root), "set once before the turn; other_id skipped")
	in := info()
	assert.Equal(t, "m1", in.Model)
	assert.Equal(t, "medium", in.Effort)
	sess, pid := in.ID, in.HostPid

	// A reload during a turn waits for it to end.
	writeMarker(t, root, "block")
	busy := createTicket(t, admin, rpc.CreateParams{Title: "busy", Pool: "dev"})
	waitTurnStarted(t, root)
	setPoolConfig(t, root, "    model: m2\n    effort: high\n")
	require.NoError(t, admin.Call(t.Context(), rpc.MethodReload, struct{}{}, nil))
	pass(t, root.Dir, 3)
	assert.NotContains(t, configSets(t, root), "m2", "not applied mid-turn")
	writeMarker(t, root, "go")
	passEventually(t, root.Dir, func() bool { return show(busy.ID).Status == domain.StatusClosed }, "condition not met after supervisor passes")
	// Model and effort are applied one after the other; wait for both.
	passEventually(t, root.Dir, func() bool { in := info(); return in.Model == "m2" && in.Effort == "high" }, "condition not met after supervisor passes")
	sets := configSets(t, root)
	assert.Contains(t, sets, "model=m2 busy=false")
	assert.Contains(t, sets, "reasoning_effort=high busy=false")
	assert.NotContains(t, sets, "busy=true")
	in = info()
	assert.Equal(t, "high", in.Effort)
	assert.Equal(t, pid, in.HostPid, "no respawn")

	// Override one session, then reset back to the pool's value.
	require.NoError(t, admin.Call(t.Context(), rpc.MethodSessionConfig, rpc.SessionConfigParams{ID: sess, Options: map[string]string{"model": "openai-oauth:m3"}}, nil))
	passEventually(t, root.Dir, func() bool { return info().Model == "openai-oauth:m3" }, "condition not met after supervisor passes")
	assert.Equal(t, map[string]string{"model": "openai-oauth:m3"}, info().Override)
	require.NoError(t, admin.Call(t.Context(), rpc.MethodSessionConfig, rpc.SessionConfigParams{ID: sess, Reset: true}, nil))
	passEventually(t, root.Dir, func() bool { return info().Model == "m2" }, "condition not met after supervisor passes")
	assert.Empty(t, info().Override)
	assert.Equal(t, domain.StatusOpen, show(sess).Status)

	assert.Error(t, admin.Call(t.Context(), rpc.MethodSessionConfig, rpc.SessionConfigParams{ID: sess}, nil), "options or reset required")
	sc := dial(t, filepath.Join(root.SessionDir(sess), "cli.sock"))
	assert.ErrorIs(t, sc.Call(t.Context(), rpc.MethodSessionConfig, rpc.SessionConfigParams{ID: sess, Reset: true}, nil), rpc.ErrForbidden)
}

// TestSessionConfigRejected: an option the agent refuses ends the session
// config_failed before any turn runs.
func TestSessionConfigRejected(t *testing.T) {
	root, start := poolRoot(t, "1m")
	writeMarker(t, root, "configopts")
	testutil.WriteText(t, filepath.Join(root.Dir, "configreject"), "bad-route")
	setPoolConfig(t, root, "    model: bad-route\n")
	stop := start()
	defer stop()
	admin := dial(t, root.AdminSocket())
	// Finish the start-up tick before the ticket exists: under load it
	// could otherwise spawn the session, and the pass below a second one
	// once the first ended.
	pass(t, root.Dir, 1)

	createTicket(t, admin, rpc.CreateParams{Title: "t", Pool: "dev"})
	// One pass spawns the session; the hourly tick never comes (#550).
	// No more passes: one would spawn another session after this one ends.
	pass(t, root.Dir, 1)
	var sess domain.Ticket
	require.Eventually(t, func() bool {
		all := listTickets(t, admin, rpc.ListParams{Kind: domain.KindSession, Status: domain.StatusClosed})
		if len(all) == 0 {
			return false
		}
		sess = all[0]
		return true
	}, dialWait, 50*time.Millisecond)
	assert.Equal(t, "config_failed", sess.Resolution)
	// Count this session's sets only: under load another session may
	// spawn after it ends and try again (JOB-45).
	b, _ := os.ReadFile(filepath.Join(root.Dir, "configsets-"+sess.ID))
	assert.Equal(t, 2, strings.Count(string(b), "model=bad-route"), "one retry")
	_, err := os.Stat(filepath.Join(root.Dir, "prompts"))
	assert.ErrorIs(t, err, os.ErrNotExist, "no turn on the wrong model")
}

func TestSessionNamesAndHistory(t *testing.T) {
	t.Parallel()
	root := controltest.NewRoot(t, "projects:\n  js: {}\n")
	admin := startAdmin(t, root)
	ctx := t.Context()
	var a, b rpc.SessionNewResult
	require.NoError(t, admin.Call(ctx, rpc.MethodSessionNew, rpc.SessionNewParams{Agent: "jcode", Pool: "dev", DisplayName: "fix ci"}, &a))
	require.NoError(t, admin.Call(ctx, rpc.MethodSessionNew, rpc.SessionNewParams{Agent: "jcode", Pool: "dev", Title: "dev jcode"}, &b))

	t.Run("rename", func(t *testing.T) {
		list := func() map[string]string {
			infos := listSessions(t, admin, rpc.SessionListParams{})
			out := map[string]string{}
			for _, in := range infos {
				out[in.ID] = in.DisplayName
			}
			return out
		}
		assert.Equal(t, map[string]string{a.Ticket.ID: "fix ci", b.Ticket.ID: "dev jcode"}, list(), "set at spawn; default is the session title")

		sb := dial(t, b.Socket)
		var info rpc.SessionInfo
		require.NoError(t, sb.Call(ctx, rpc.MethodSessionRename, rpc.SessionRenameParams{Name: "  fix   ci "}, &info))
		assert.Equal(t, "fix ci", info.DisplayName, "whitespace collapsed")
		assert.Equal(t, map[string]string{a.Ticket.ID: "fix ci", b.Ticket.ID: "fix ci"}, list(), "not unique")

		assert.ErrorIs(t, sb.Call(ctx, rpc.MethodSessionRename, rpc.SessionRenameParams{ID: a.Ticket.ID, Name: "x"}, nil), rpc.ErrForbidden)
		require.NoError(t, admin.Call(ctx, rpc.MethodSessionRename, rpc.SessionRenameParams{ID: a.Ticket.ID, Name: "other"}, nil))
		require.NoError(t, sb.Call(ctx, rpc.MethodSessionRename, rpc.SessionRenameParams{Name: ""}, nil))
		assert.Equal(t, map[string]string{a.Ticket.ID: "other", b.Ticket.ID: "dev jcode"}, list())
		assert.Error(t, admin.Call(ctx, rpc.MethodSessionRename, rpc.SessionRenameParams{Name: "x"}, nil), "admin needs an id")
	})
	t.Run("ended sessions", func(t *testing.T) {
		crashed := a.Ticket.ID
		require.NoError(t, admin.Call(ctx, rpc.MethodTicketClose, rpc.CloseParams{ID: crashed, Resolution: "crashed"}, nil))
		require.NoError(t, admin.Call(ctx, rpc.MethodTicketClose, rpc.CloseParams{ID: b.Ticket.ID, Resolution: "done"}, nil))
		newSession(t, admin, rpc.SessionNewParams{Agent: "jcode", Pool: "dev"})
		ids := func(p rpc.SessionListParams) []string {
			infos := listSessions(t, admin, p)
			out := []string{}
			for _, i := range infos {
				out = append(out, i.ID)
			}
			return out
		}
		assert.Equal(t, []string{crashed}, ids(rpc.SessionListParams{State: "crashed"}))
		assert.Equal(t, []string{crashed}, ids(rpc.SessionListParams{State: "crashed", Since: time.Hour}))
		assert.Len(t, ids(rpc.SessionListParams{Since: time.Hour}), 2, "closed sessions only")
		assert.Empty(t, ids(rpc.SessionListParams{State: "crashed", Since: time.Nanosecond}))
		assert.Len(t, ids(rpc.SessionListParams{All: true}), 3)

		err := admin.Call(ctx, rpc.MethodSessionList, rpc.SessionListParams{Since: -time.Hour}, nil)
		assert.ErrorIs(t, err, domain.ErrInvalid)
	})
}

// TestTurnRows (JOB-184): a session that claims a ticket and runs two turns
// (the prompt, then the unclosed reminder) leaves a turn_start and turn_end
// pair for each on the ticket. The rows do not move the ticket's revision,
// and ticket.timeline lists the two turns on the working span.
func TestTurnRows(t *testing.T) {
	root, start := poolRoot(t, "1m")
	// The first turn blocks until "go", so the fake clock can move inside the
	// claim: a claim with no length is not drawn.
	writeMarker(t, root, "noclose")
	writeMarker(t, root, "block")
	stop := start()
	defer stop()
	admin := dial(t, root.AdminSocket())

	task := createTicket(t, admin, rpc.CreateParams{Title: "work", Pool: "dev"})
	waitTurnStarted(t, root)
	advance(t, root.Dir, time.Minute)
	writeMarker(t, root, "go")
	var got rpc.ShowResult
	ends := func() int {
		n := 0
		require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketShow, rpc.IDParams{ID: task.ID}, &got))
		for _, h := range got.History {
			if h.Op == domain.OpTurnEnd {
				n++
			}
		}
		return n
	}
	passEventually(t, root.Dir, func() bool { return ends() >= 2 }, "two turns recorded")

	var ops []string
	var claimRev int64
	for _, h := range got.History {
		switch h.Op {
		case "claim":
			claimRev = h.Revision
		case domain.OpTurnStart, domain.OpTurnEnd:
			ops = append(ops, h.Op)
			assert.Equal(t, claimRev, h.Revision, "a turn row does not bump the ticket's revision")
			assert.NotEmpty(t, h.Actor)
			if h.Op == domain.OpTurnEnd {
				assert.JSONEq(t, `{"stop":"end_turn"}`, string(h.Diff))
			}
		}
	}
	assert.Equal(t, []string{domain.OpTurnStart, domain.OpTurnEnd, domain.OpTurnStart, domain.OpTurnEnd}, ops)

	var tl rpc.TimelineResult
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketTimeline, rpc.GraphParams{ID: task.ID}, &tl))
	require.NotEmpty(t, tl.Rows)
	var turns []rpc.TimelineTurn
	for _, s := range tl.Rows[0].Segments {
		if s.State == rpc.TimelineWorking || s.State == rpc.TimelineRetry {
			turns = append(turns, s.Turns...)
		}
	}
	require.Len(t, turns, 2)
	for _, turn := range turns {
		assert.Equal(t, "end_turn", turn.Stop)
		assert.False(t, turn.End.IsZero())
		assert.False(t, turn.End.Before(turn.Start))
	}
	assert.False(t, turns[1].Start.Before(turns[0].End), "turns are in order")
}
