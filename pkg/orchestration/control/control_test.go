package control_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control/controltest"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSessionScope drives a real controller over its sockets: a session can
// only act as itself, and closing the session frees its claims.
func TestSessionScope(t *testing.T) {
	t.Parallel()
	// Short path: unix socket paths are limited to 108 bytes.
	dir, err := os.MkdirTemp("", "js")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	require.NoError(t, os.WriteFile(filepath.Join(dir, config.FileName), []byte("projects:\n  js: {}\n"), 0o600))
	root := config.Root{Dir: dir}

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- control.Run(ctx, root, control.Options{Tick: time.Hour}) }()
	t.Cleanup(func() { cancel(); require.NoError(t, <-done) })

	admin := dial(t, root.AdminSocket())
	var task domain.Ticket
	require.NoError(t, admin.Call(ctx, rpc.MethodTicketCreate, rpc.CreateParams{Title: "t", Pool: "dev"}, &task))
	var sess rpc.SessionNewResult
	require.NoError(t, admin.Call(ctx, rpc.MethodSessionNew, rpc.SessionNewParams{Agent: "jcode", Pool: "dev"}, &sess))

	s := dial(t, sess.Socket)
	err = s.Call(ctx, rpc.MethodClaim, rpc.ClaimParams{Holder: "someone-else"}, nil)
	assert.ErrorIs(t, err, rpc.ErrForbidden)
	err = s.Call(ctx, rpc.MethodTicketCreate, rpc.CreateParams{Title: "x", Holder: sess.Ticket.ID}, nil)
	assert.ErrorIs(t, err, rpc.ErrForbidden, "sessions cannot assign")

	var cl rpc.ClaimResult
	require.NoError(t, s.Call(ctx, rpc.MethodClaim, rpc.ClaimParams{}, &cl))
	assert.Equal(t, task.ID, cl.Ticket.ID)
	assert.Equal(t, sess.Ticket.ID, cl.Claim.Holder)
	err = s.Call(ctx, rpc.MethodClaim, rpc.ClaimParams{}, &cl)
	require.NoError(t, err, "claim --next resumes held work")

	var follow domain.Ticket
	require.NoError(t, s.Call(ctx, rpc.MethodTicketCreate, rpc.CreateParams{Title: "follow-up"}, &follow))
	assert.Equal(t, "dev", follow.Pool, "a session's task with no pool goes to its own pool")

	require.NoError(t, admin.Call(ctx, rpc.MethodTicketClose, rpc.CloseParams{ID: sess.Ticket.ID}, nil))
	var got domain.Ticket
	require.NoError(t, admin.Call(ctx, rpc.MethodTicketShow, rpc.IDParams{ID: task.ID}, &struct {
		Ticket *domain.Ticket `json:"ticket"`
	}{&got}))
	assert.Equal(t, domain.StatusOpen, got.Status, "closing a session releases its claims")
	_, err = os.Stat(sess.Socket)
	assert.ErrorIs(t, err, os.ErrNotExist, "session socket is removed")
}

// dialWait bounds dial and the other Eventually waits in these tests only
// on failure: they return as soon as the condition holds. With ~40 parallel
// controllers under -race -count=5, startup (migrate, config and pack load)
// and trigger passes took over 5s (#365).
const dialWait = 2 * time.Minute

func dial(t *testing.T, path string) *rpc.Client {
	t.Helper()
	var c *rpc.Client
	require.Eventually(t, func() bool {
		var err error
		c, err = rpc.Dial(t.Context(), path)
		return err == nil
	}, dialWait, 10*time.Millisecond)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// TestSessionListEnded filters closed sessions by resolution and close time,
// the one-command evidence the gasserver runbook uses.
func TestSessionListEnded(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "js")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	require.NoError(t, os.WriteFile(filepath.Join(dir, config.FileName), []byte("projects:\n  js: {}\n"), 0o600))
	root := config.Root{Dir: dir}

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- control.Run(ctx, root, control.Options{Tick: time.Hour}) }()
	t.Cleanup(func() { cancel(); require.NoError(t, <-done) })

	admin := dial(t, root.AdminSocket())
	newSess := func(resolution string) string {
		var s rpc.SessionNewResult
		require.NoError(t, admin.Call(ctx, rpc.MethodSessionNew, rpc.SessionNewParams{Agent: "jcode", Pool: "dev"}, &s))
		if resolution != "" {
			require.NoError(t, admin.Call(ctx, rpc.MethodTicketClose, rpc.CloseParams{ID: s.Ticket.ID, Resolution: resolution}, nil))
		}
		return s.Ticket.ID
	}
	crashed := newSess("crashed")
	newSess("done")
	newSess("")

	ids := func(p rpc.SessionListParams) []string {
		var infos []rpc.SessionInfo
		require.NoError(t, admin.Call(ctx, rpc.MethodSessionList, p, &infos))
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

	err = admin.Call(ctx, rpc.MethodSessionList, rpc.SessionListParams{Since: -time.Hour}, nil)
	assert.ErrorIs(t, err, domain.ErrInvalid)
}

// Session lists have no cursor, so old history must not hide newer chats.
func TestSessionListBeyondDefaultPage(t *testing.T) {
	t.Parallel()
	root := controltest.NewRoot(t, "projects:\n  js: {}\n")
	// A page of closed sessions, written in one transaction: one
	// session.new and close per session took 11s under -race (JOB-117).
	// Their ended state is saved, as for a session that closed normally,
	// so startup has none to backfill.
	seedStore(t, root, func(st store.Store) {
		g := store.Graph{Close: map[string]string{}}
		for i := range store.DefaultLimit {
			g.Tickets = append(g.Tickets, store.NewTicket{ID: fmt.Sprintf("js-s-old%d", i), Project: "js", Kind: domain.KindSession, Title: "dev jcode session", Pool: "dev", Fields: []byte(`{"agent":"jcode","ended":{}}`)})
			g.Close[g.Tickets[i].ID] = "done"
		}
		_, err := st.Apply(t.Context(), "test", g)
		require.NoError(t, err)
	})
	c := controltest.Start(t, root, control.Options{})
	var newest rpc.SessionNewResult
	c.Call(rpc.MethodSessionNew, rpc.SessionNewParams{Agent: "jcode", Pool: "dev"}, &newest)
	var sessions []rpc.SessionInfo
	c.Call(rpc.MethodSessionList, rpc.SessionListParams{All: true}, &sessions)
	require.Len(t, sessions, store.DefaultLimit+1)
	ids := make([]string, 0, len(sessions))
	for _, session := range sessions {
		ids = append(ids, session.ID)
	}
	assert.Contains(t, ids, newest.Ticket.ID)
}

// TestMetaPacks checks that meta keys must be built-in or listed packs.
func TestMetaPacks(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "js")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	require.NoError(t, os.WriteFile(filepath.Join(dir, config.FileName), []byte("projects:\n  js: {}\nmeta_packs: [gx]\n"), 0o600))
	root := config.Root{Dir: dir}

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- control.Run(ctx, root, control.Options{Tick: time.Hour}) }()
	t.Cleanup(func() { cancel(); require.NoError(t, <-done) })

	admin := dial(t, root.AdminSocket())
	var tk domain.Ticket
	require.NoError(t, admin.Call(ctx, rpc.MethodTicketCreate, rpc.CreateParams{Title: "a", Meta: []byte(`{"github":{"n":1},"gx":{}}`)}, &tk))
	err = admin.Call(ctx, rpc.MethodTicketCreate, rpc.CreateParams{Title: "b", Meta: []byte(`{"gihtub":{}}`)}, nil)
	require.ErrorContains(t, err, "unknown pack")
	err = admin.Call(ctx, rpc.MethodTicketUpdate, rpc.UpdateParams{ID: tk.ID, Meta: []byte(`{"nope":{}}`)}, nil)
	require.ErrorContains(t, err, "unknown pack")
}

// TestMetaActor: an admin call may name its actor (Desk's proxy user, #515)
// and history records it; a session socket cannot.
func TestMetaActor(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "js")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	require.NoError(t, os.WriteFile(filepath.Join(dir, config.FileName), []byte("projects:\n  js: {}\n"), 0o600))
	root := config.Root{Dir: dir}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- control.Run(ctx, root, control.Options{Tick: time.Hour}) }()
	t.Cleanup(func() { cancel(); require.NoError(t, <-done) })

	admin := dial(t, root.AdminSocket())
	actx := rpc.WithActor(ctx, "desk:alice")
	var task domain.Ticket
	require.NoError(t, admin.Call(actx, rpc.MethodTicketCreate, rpc.CreateParams{Title: "t", Pool: "dev"}, &task))
	assert.Equal(t, "desk:alice", task.CreatedBy)
	require.NoError(t, admin.Call(actx, rpc.MethodCommentAdd, rpc.CommentParams{ID: task.ID, Body: "hi"}, nil))
	var plain domain.Ticket
	require.NoError(t, admin.Call(ctx, rpc.MethodTicketCreate, rpc.CreateParams{Title: "u", Pool: "dev"}, &plain))
	assert.Equal(t, "admin", plain.CreatedBy, "no actor: unchanged")

	var show rpc.ShowResult
	require.NoError(t, admin.Call(ctx, rpc.MethodTicketShow, rpc.IDParams{ID: task.ID}, &show))
	require.NotEmpty(t, show.History)
	assert.Equal(t, "desk:alice", show.History[0].Actor)
	require.Len(t, show.Comments, 1)
	assert.Equal(t, "desk:alice", show.Comments[0].Author)

	err = admin.Call(rpc.WithActor(ctx, "bad\x00name"), rpc.MethodWhoami, struct{}{}, nil)
	require.ErrorIs(t, err, domain.ErrInvalid)

	var sess rpc.SessionNewResult
	require.NoError(t, admin.Call(ctx, rpc.MethodSessionNew, rpc.SessionNewParams{Agent: "jcode", Pool: "dev"}, &sess))
	s := dial(t, sess.Socket)
	err = s.Call(rpc.WithActor(ctx, "desk:alice"), rpc.MethodWhoami, struct{}{}, nil)
	require.ErrorIs(t, err, rpc.ErrForbidden, "a session socket cannot set the actor")
	var who rpc.Whoami
	require.NoError(t, s.Call(ctx, rpc.MethodWhoami, struct{}{}, &who))
	assert.Equal(t, sess.Ticket.ID, who.Actor)
}

// ticket.list's filters for plugins and custom workflows (#541).
func TestTicketListFilters(t *testing.T) {
	admin := runRoot(t)
	ctx := t.Context()
	r1 := startRun(t, admin, rpc.RunStartParams{Workflow: "pr", Vars: map[string]string{"issue": "1"}})
	r2 := startRun(t, admin, rpc.RunStartParams{Workflow: "pr", Vars: map[string]string{"issue": "2"}})

	list := func(p rpc.ListParams) []string {
		t.Helper()
		var ts []domain.Ticket
		require.NoError(t, admin.Call(ctx, rpc.MethodTicketList, p, &ts))
		out := make([]string, len(ts))
		for i, tk := range ts {
			out[i] = tk.ID
		}
		return out
	}
	// Only string meta values are indexed; github.issue is a number.
	assert.Equal(t, []string{r1.Run.ID, r2.Run.ID}, list(rpc.ListParams{Kind: domain.KindRun, Meta: map[string]string{"github.repo": "acme/widget"}}))
	assert.Empty(t, list(rpc.ListParams{Kind: domain.KindRun, Meta: map[string]string{"github.repo": "other/repo"}}))
	assert.Equal(t, []string{r1.Run.ID, r2.Run.ID}, list(rpc.ListParams{Kind: domain.KindRun, Workflow: "pr", State: domain.RunRunning}))
	assert.Equal(t, []string{r2.Run.ID, r1.Run.ID}, list(rpc.ListParams{Kind: domain.KindRun, Order: "newest"}))
	assert.Equal(t, []string{r2.Run.ID}, list(rpc.ListParams{Kind: domain.KindRun, After: r1.Run.ID}))
	assert.Len(t, list(rpc.ListParams{Run: r1.Run.ID}), len(r1.Steps))

	var ts []domain.Ticket
	require.ErrorIs(t, admin.Call(ctx, rpc.MethodTicketList, rpc.ListParams{Order: "random"}, &ts), domain.ErrInvalid)
	require.ErrorIs(t, admin.Call(ctx, rpc.MethodTicketList, rpc.ListParams{Meta: map[string]string{"nodot": "x"}}, &ts), domain.ErrInvalid)
}

// TestTicketUpsert: one open ticket per key, updated in place, listed in
// attention while labeled needs-human, and closed when the problem
// clears (#577). A later report opens a new one.
func TestTicketUpsert(t *testing.T) {
	t.Parallel()
	dir, err := os.MkdirTemp("", "js")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	require.NoError(t, os.WriteFile(filepath.Join(dir, config.FileName), []byte("projects:\n  js: {}\n"), 0o600))
	root := config.Root{Dir: dir}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- control.Run(ctx, root, control.Options{Tick: time.Hour}) }()
	t.Cleanup(func() { cancel(); require.NoError(t, <-done) })
	admin := dial(t, root.AdminSocket())

	up := func(p rpc.UpsertParams) rpc.UpsertResult {
		t.Helper()
		var r rpc.UpsertResult
		require.NoError(t, admin.Call(ctx, rpc.MethodTicketUpsert, p, &r))
		return r
	}
	report := rpc.UpsertParams{Key: "deploy:rollback", Title: "self-deploy rolled back abc", Body: "health check failed", Labels: []string{"needs-human"}}

	assert.Equal(t, "none", up(rpc.UpsertParams{Key: "deploy:rollback", Close: true}).Op)
	first := up(report)
	require.Equal(t, "created", first.Op)
	assert.Equal(t, []string{"needs-human"}, first.Ticket.Labels)
	assert.Equal(t, "unchanged", up(report).Op, "a repeated failure makes no second ticket")
	report.Title = "self-deploy rolled back def"
	again := up(report)
	assert.Equal(t, "updated", again.Op)
	assert.Equal(t, first.Ticket.ID, again.Ticket.ID)

	var att rpc.AttentionResult
	require.NoError(t, admin.Call(ctx, rpc.MethodAttention, struct{}{}, &att))
	require.Len(t, att.Items, 1)
	assert.Equal(t, first.Ticket.ID, att.Items[0].ID)
	assert.Equal(t, "self-deploy rolled back def", att.Items[0].Title)

	closed := up(rpc.UpsertParams{Key: "deploy:rollback", Close: true, Body: "deployed ghi"})
	assert.Equal(t, "closed", closed.Op)
	assert.Equal(t, domain.StatusClosed, closed.Ticket.Status)
	require.NoError(t, admin.Call(ctx, rpc.MethodAttention, struct{}{}, &att))
	assert.Empty(t, att.Items)

	next := up(report)
	assert.Equal(t, "created", next.Op)
	assert.NotEqual(t, first.Ticket.ID, next.Ticket.ID)

	err = admin.Call(ctx, rpc.MethodTicketUpsert, rpc.UpsertParams{Key: "k"}, nil)
	require.ErrorContains(t, err, "needs a title")
}

func TestTicketGraph(t *testing.T) {
	t.Parallel()
	root := controltest.NewRoot(t, "projects:\n  js: {}\n")
	// The parent has more children than List's default page, the last
	// one closed. They are written in one transaction: one ticket.create
	// each took 3-12s under -race (JOB-117).
	const parentID = "js-plan"
	last := domain.Ticket{ID: fmt.Sprintf("js-sibling%d", store.DefaultLimit)}
	seedStore(t, root, func(st store.Store) {
		g := store.Graph{Tickets: []store.NewTicket{{ID: parentID, Project: "js", Kind: domain.KindTask, Title: "Plan"}}, Close: map[string]string{last.ID: "done"}}
		for i := 0; i <= store.DefaultLimit; i++ {
			g.Tickets = append(g.Tickets, store.NewTicket{ID: fmt.Sprintf("js-sibling%d", i), Project: "js", Kind: domain.KindTask, Title: fmt.Sprintf("Sibling %d", i), ParentID: parentID})
		}
		_, err := st.Apply(t.Context(), "test", g)
		require.NoError(t, err)
	})
	c := controltest.Start(t, root, control.Options{})
	ctx := t.Context()
	create := func(p rpc.CreateParams) domain.Ticket {
		t.Helper()
		var ticket domain.Ticket
		require.NoError(t, c.Admin.Call(ctx, rpc.MethodTicketCreate, p, &ticket))
		return ticket
	}
	parent := domain.Ticket{ID: parentID}
	child := create(rpc.CreateParams{Title: "Implement", ParentID: parent.ID})
	leaf := child
	for i := range 6 {
		leaf = create(rpc.CreateParams{Title: fmt.Sprintf("Step %d", i), ParentID: leaf.ID})
	}
	dependency := create(rpc.CreateParams{Title: "Prerequisite", Body: "https://linear.app/acme/issue/ENG-2", Meta: json.RawMessage(`{"github":{"repo":"acme/widget","pr":"42"},"linear":{"workspace":"acme","issue":"ENG-2"}}`)})
	require.NoError(t, c.Admin.Call(ctx, rpc.MethodTicketClose, rpc.CloseParams{ID: dependency.ID}, nil))
	dependent := create(rpc.CreateParams{Title: "Downstream"})
	for _, edge := range []rpc.EdgeParams{
		{From: child.ID, To: dependency.ID, Kind: domain.EdgeBlocks},
		{From: dependent.ID, To: child.ID, Kind: domain.EdgeWaitsFor},
		{From: dependency.ID, To: parent.ID, Kind: domain.EdgeTracks},
	} {
		require.NoError(t, c.Admin.Call(ctx, rpc.MethodEdgeAdd, edge, nil))
	}
	require.NoError(t, c.Admin.Call(ctx, rpc.MethodCommentAdd, rpc.CommentParams{ID: dependency.ID, Body: "See https://github.com/acme/widget/issues/9"}, nil))
	var graph rpc.GraphResult
	require.NoError(t, c.Admin.Call(ctx, rpc.MethodTicketGraph, rpc.GraphParams{ID: leaf.ID, Limit: 2000}, &graph))
	assert.Equal(t, parent.ID, graph.Root, "the top ticket, not the one asked for (JOB-190)")
	assert.Equal(t, leaf.ID, graph.Requested)
	assert.False(t, graph.Truncated)
	nodes := map[string]rpc.GraphNode{}
	for _, node := range graph.Nodes {
		require.NotContains(t, nodes, node.ID, "shared dependencies and cycles appear once")
		nodes[node.ID] = node
	}
	assert.Len(t, nodes, store.DefaultLimit+11)
	assert.Equal(t, domain.StatusClosed, nodes[last.ID].Status)
	assert.Equal(t, domain.StatusClosed, nodes[dependency.ID].Status)
	assert.Contains(t, graph.Relations, rpc.GraphRelation{From: dependent.ID, To: child.ID, Kind: "waits_for"})
	assert.Contains(t, graph.Relations, rpc.GraphRelation{From: parent.ID, To: child.ID, Kind: "parent"})
	assert.ElementsMatch(t, []string{"https://github.com/acme/widget/pull/42", "https://linear.app/acme/issue/ENG-2", "https://github.com/acme/widget/issues/9"}, nodes[dependency.ID].Links)
	var bounded rpc.GraphResult
	require.NoError(t, c.Admin.Call(ctx, rpc.MethodTicketGraph, rpc.GraphParams{ID: child.ID, Limit: 2}, &bounded))
	assert.Len(t, bounded.Nodes, 2)
	assert.True(t, bounded.Truncated)
	for _, edge := range bounded.Relations {
		assert.Condition(t, func() bool {
			return (edge.From == bounded.Nodes[0].ID || edge.From == bounded.Nodes[1].ID) && (edge.To == bounded.Nodes[0].ID || edge.To == bounded.Nodes[1].ID)
		})
	}
}

func TestTicketGraphWorkflowReference(t *testing.T) {
	t.Parallel()
	root := controltest.NewRoot(t, `projects:
  js: {}
workflows:
  review:
    vars: [subject, repo, pr, issue]
    repo: oku-trade/trade
    steps:
      - id: route
        type: command
        run: 'true'
        title: 'Route review of oku-trade/trade#{{.subject}}'
`)
	c := controltest.Start(t, root, control.Options{})
	ctx := t.Context()
	var run rpc.RunResult
	require.NoError(t, c.Admin.Call(ctx, rpc.MethodRunStart, rpc.RunStartParams{
		Workflow: "review", Vars: map[string]string{"subject": "4520@252b4e7f", "repo": "oku-trade/trade", "pr": "4520", "issue": "OKU-219"}, Key: "first",
	}, &run))
	require.NoError(t, c.Admin.Call(ctx, rpc.MethodRunShow, rpc.IDParams{ID: run.Run.ID}, &run))
	assert.Contains(t, run.Links, "https://github.com/oku-trade/trade/pull/4520")
	assert.Len(t, run.Links, 1, "an issue key cannot determine a Linear workspace")
	require.NoError(t, c.Admin.Call(ctx, rpc.MethodTicketUpdate, rpc.UpdateParams{ID: run.Run.ID, Meta: json.RawMessage(`{"linear":{"workspace":"acme"}}`)}, nil))
	require.NoError(t, c.Admin.Call(ctx, rpc.MethodRunShow, rpc.IDParams{ID: run.Run.ID}, &run))
	assert.Contains(t, run.Links, "https://linear.app/acme/issue/OKU-219")
	var wrong domain.Ticket
	require.NoError(t, c.Admin.Call(ctx, rpc.MethodTicketCreate, rpc.CreateParams{Title: "Other oku-trade/trade#45200@abc"}, &wrong))
	var graph rpc.GraphResult
	require.NoError(t, c.Admin.Call(ctx, rpc.MethodTicketGraph, rpc.GraphParams{ID: "oku-trade/trade#4520"}, &graph))
	assert.Equal(t, run.Run.ID, graph.Root)
	require.NoError(t, c.Admin.Call(ctx, rpc.MethodRunStart, rpc.RunStartParams{
		Workflow: "review", Vars: map[string]string{"subject": "4520@newhead", "repo": "oku-trade/trade", "pr": "4520", "issue": "OKU-219"}, Key: "second",
	}, &run))
	err := c.Admin.Call(ctx, rpc.MethodTicketGraph, rpc.GraphParams{ID: "oku-trade/trade#4520"}, &graph)
	require.ErrorContains(t, err, "multiple roots")
}

// TestTicketGraphWhole (JOB-190): every member of a graph returns the same
// tickets, relations and root, whichever one is asked for. A session that
// holds a step of run A and creates run B connects B to that step, and a
// ticket made while two were held hangs from both.
func TestTicketGraphWhole(t *testing.T) {
	t.Parallel()
	root := controltest.NewRoot(t, "default_project: js\nprojects:\n  js: {}\n  ox: {}\n")
	c := controltest.Start(t, root, control.Options{})
	ctx := t.Context()
	create := func(by string, p rpc.CreateParams) domain.Ticket {
		t.Helper()
		var ticket domain.Ticket
		require.NoError(t, c.Admin.Call(rpc.WithActor(ctx, by), rpc.MethodTicketCreate, p, &ticket))
		// The fake clock only moves when told: ticket order is explicit.
		c.Clock.Advance(time.Second)
		return ticket
	}
	graph := func(cl *rpc.Client, id string) rpc.GraphResult {
		t.Helper()
		var g rpc.GraphResult
		require.NoError(t, cl.Call(ctx, rpc.MethodTicketGraph, rpc.GraphParams{ID: id, Limit: 2000}, &g))
		return g
	}
	ids := func(g rpc.GraphResult) []string {
		var out []string
		for _, n := range g.Nodes {
			out = append(out, n.ID)
		}
		return out
	}

	var sess rpc.SessionNewResult
	require.NoError(t, c.Admin.Call(ctx, rpc.MethodSessionNew, rpc.SessionNewParams{Agent: "jcode"}, &sess))
	s := sess.Ticket.ID
	sock := c.Dial(sess.Socket)

	runA := create("admin", rpc.CreateParams{Title: "Run A"})
	a1 := create("admin", rpc.CreateParams{Title: "A step 1", ParentID: runA.ID})
	a2 := create("admin", rpc.CreateParams{Title: "A step 2", ParentID: runA.ID})
	// The session holds a step of A and starts B and a step of B.
	claimAs(t, c.Admin, a1.ID, s)
	runB := create(s, rpc.CreateParams{Title: "Run B"})
	b1 := create("admin", rpc.CreateParams{Title: "B step 1", ParentID: runB.ID})
	// Holding two, it makes a third.
	claimAs(t, c.Admin, a2.ID, s)
	both := create(s, rpc.CreateParams{Title: "Made while holding two"})
	// A ticket from another project made in the same window.
	foreign := create(s, rpc.CreateParams{Title: "Other project", Project: "ox"})
	// Both holds end: later tickets of the same session are not pulled in.
	for _, id := range []string{a1.ID, a2.ID} {
		require.NoError(t, c.Admin.Call(ctx, rpc.MethodTicketClose, rpc.CloseParams{ID: id}, nil))
		c.Clock.Advance(time.Second)
	}
	outside := create(s, rpc.CreateParams{Title: "Made after the holds"})

	want := graph(c.Admin, runA.ID)
	assert.Equal(t, runA.ID, want.Root)
	assert.Equal(t, runA.ID, want.Requested)
	assert.ElementsMatch(t, []string{runA.ID, a1.ID, a2.ID, runB.ID, b1.ID, both.ID, foreign.ID}, ids(want))
	assert.NotContains(t, ids(want), outside.ID, "outside any hold window")
	assert.Contains(t, want.Relations, rpc.GraphRelation{From: a1.ID, To: runB.ID, Kind: "created"})
	for _, held := range []string{a1.ID, a2.ID} {
		assert.Contains(t, want.Relations, rpc.GraphRelation{From: held, To: both.ID, Kind: "created"})
	}

	for _, ask := range []domain.Ticket{runB, b1, a1, a2, both, foreign} {
		got := graph(c.Admin, ask.ID)
		assert.Equal(t, runA.ID, got.Root, "root from %s", ask.Title)
		assert.Equal(t, ask.ID, got.Requested)
		assert.ElementsMatch(t, ids(want), ids(got), "tickets from %s", ask.Title)
		assert.ElementsMatch(t, want.Relations, got.Relations, "relations from %s", ask.Title)
	}
	// Nothing above the outside ticket: it is its own graph.
	alone := graph(c.Admin, outside.ID)
	assert.Equal(t, outside.ID, alone.Root)
	assert.Equal(t, []string{outside.ID}, ids(alone))

	// The timeline lists the same rows from B as from A.
	timeline := func(id string) rpc.TimelineResult {
		t.Helper()
		var tl rpc.TimelineResult
		require.NoError(t, c.Admin.Call(ctx, rpc.MethodTicketTimeline, rpc.GraphParams{ID: id, Limit: 2000}, &tl))
		return tl
	}
	rowIDs := func(tl rpc.TimelineResult) []string {
		var out []string
		for _, r := range tl.Rows {
			out = append(out, r.ID)
		}
		return out
	}
	fromA, fromB := timeline(runA.ID), timeline(runB.ID)
	assert.Equal(t, runA.ID, fromB.Root)
	assert.Equal(t, runB.ID, fromB.Requested)
	assert.Equal(t, rowIDs(fromA), rowIDs(fromB))
	assert.Len(t, fromA.Rows, 7)

	// A caller scoped to a project gets nothing from another.
	scoped := graph(sock, runB.ID)
	assert.NotContains(t, ids(scoped), foreign.ID)
	assert.Equal(t, runA.ID, scoped.Root)
	err := sock.Call(ctx, rpc.MethodTicketGraph, rpc.GraphParams{ID: foreign.ID}, &rpc.GraphResult{})
	require.ErrorIs(t, err, rpc.ErrForbidden)
}
