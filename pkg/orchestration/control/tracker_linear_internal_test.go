package control

import (
	"bytes"
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/question"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
	"github.com/gfx-labs/jobshop/pkg/orchestration/linearsvc"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func TestLinearIntakeRPC(t *testing.T) {
	t.Parallel()
	cfg := &config.Config{
		Triggers: map[string]config.Trigger{
			"scan": {When: config.TriggerWhen{Scan: []config.ScanSignal{
				{Signal: config.SignalLinearIssueNoRun, Team: "ENG", States: "Todo, Backlog"},
			}}},
		},
	}
	c := fixtureController(t, config.Root{Dir: t.TempDir()}, cfg, nil, nil)

	res, err := c.linearIntakeRPC(t.Context(), scope{}, rpc.LinearIntakeParams{Team: "eng"})
	require.NoError(t, err)
	assert.Equal(t, rpc.LinearIntakeResult{Watched: true, States: []string{"Todo", "Backlog"}}, res)

	res, err = c.linearIntakeRPC(t.Context(), scope{}, rpc.LinearIntakeParams{Team: "OPS"})
	require.NoError(t, err)
	assert.Equal(t, rpc.LinearIntakeResult{}, res)

	_, err = c.linearIntakeRPC(t.Context(), scope{}, rpc.LinearIntakeParams{})
	require.ErrorIs(t, err, domain.ErrInvalid)

	cfg2 := *cfg
	cfg2.Triggers = map[string]config.Trigger{
		"scan": {When: config.TriggerWhen{Scan: []config.ScanSignal{
			{Signal: config.SignalLinearIssueNoRun, Team: "ENG"},
		}}},
	}
	installConfig(t, c, &cfg2)
	res, err = c.linearIntakeRPC(t.Context(), scope{}, rpc.LinearIntakeParams{Team: "ENG"})
	require.NoError(t, err)
	assert.Equal(t, rpc.LinearIntakeResult{Watched: true}, res)
}

const linearScanStartYAML = baseDevPlanYAML + `identities:
  lin:
    kind: linear
    token_file: %[1]s/token
    workspace: acme
    teams: [JOB]
workflows:
  triage:
    vars: [signal, subject, detail]
    escalate_pool: plan
    steps:
      - {id: diagnose, pool: plan, retries: 1, title: "Finding {{.signal}} {{.subject}}", prompt: x}
  pr-work-linear:
    vars: [issue]
    issue: issue
    repo: acme/app
    tracker: linear
    linear_workspace: acme
    steps:
      - {id: implement, pool: dev, title: "Implement {{.issue}}", prompt: x}
triggers:
  scan:
    when:
      scan:
        - {signal: linear_issue_no_run, team: JOB, states: Todo, skip_labels: Blocked, poll: 1m, start: pr-work-linear}
    run:
      workflow: triage
      vars: {signal: "{{.signal}}", subject: "{{.subject}}", detail: "{{.detail}}"}
`

// TestLinearScanStart (JOB-211): an eligible Todo issue gets a
// pr-work-linear run keyed linear-<KEY> from signalLinearIssues + Triggers.Run
// + fireFinding, with no triage run. Skip-labeled and already-running issues
// get none, and a second pass starts nothing new.
func TestLinearScanStart(t *testing.T) {
	t.Parallel()
	c, clk, dir := scanControllerYAML(t, linearScanStartYAML)
	testutil.WriteText(t, filepath.Join(dir, "token"), "lin_api_x\n")
	ctx := t.Context()

	fl := newFakeLinear(t,
		fakeLinearIssue{Identifier: "JOB-1", Title: "Issue JOB-1"},
		fakeLinearIssue{Identifier: "JOB-2", Title: "Issue JOB-2", Labels: []string{"Blocked"}},
		fakeLinearIssue{Identifier: "JOB-3", Title: "Issue JOB-3"},
	)
	fl.attach(c)

	// The planner already started JOB-3 under the shared key.
	admin := scope{admin: true, actor: "admin"}
	preRes, err := c.runStart(ctx, admin, rpc.RunStartParams{Workflow: "pr-work-linear", Vars: map[string]string{"issue": "JOB-3"}, Key: "linear-JOB-3"})
	require.NoError(t, err)
	pre := preRes.(rpc.RunResult)
	require.False(t, pre.Existing)

	runs := func() []domain.Ticket {
		return mustList(t, c, store.Filter{Kind: domain.KindRun})
	}
	c.runTriggers(ctx, c.config())
	rs := runs()
	require.Len(t, rs, 2, "JOB-3's planner run and JOB-1's; JOB-2 is skipped")
	var got domain.Ticket
	for _, r := range rs {
		f, err := domain.DecodeFields[domain.RunFields](r)
		require.NoError(t, err)
		assert.Equal(t, "pr-work-linear", f.Workflow, "no triage run")
		if r.ID != pre.Run.ID {
			got = r
		}
	}
	f, err := domain.DecodeFields[domain.RunFields](got)
	require.NoError(t, err)
	assert.Equal(t, "linear-JOB-1", f.Key)
	assert.Equal(t, "JOB-1", domain.MetaString(got.Meta, "linear", "issue"))
	assert.Equal(t, "linear_issue_no_run:JOB-1", domain.MetaString(got.Meta, triggers.Pack, triggers.FindingMetaKey))

	// Idempotent: the open runs hide both issues, so nothing starts again.
	c.runTriggers(ctx, c.config())
	clk.advance(2 * time.Minute)
	c.runTriggers(ctx, c.config())
	assert.Len(t, runs(), 2)

	// The same key started again returns the same run.
	againRes, err := c.runStart(ctx, admin, rpc.RunStartParams{Workflow: "pr-work-linear", Vars: map[string]string{"issue": "JOB-1"}, Key: "linear-JOB-1"})
	require.NoError(t, err)
	again := againRes.(rpc.RunResult)
	assert.True(t, again.Existing)
	assert.Equal(t, got.ID, again.Run.ID)
}

// TestHookLinearClient verifies linearFor caching, per-request token
// reads through TokenFile rotation, and replacement on APIURL change.
func TestHookLinearClient(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	engFile := filepath.Join(dir, "eng")
	opsFile := filepath.Join(dir, "ops")
	testutil.WriteText(t, engFile, "lin_api_eng\n")
	testutil.WriteText(t, opsFile, "lin_api_ops\n")
	cfg := &config.Config{
		DefaultProject: "js",
		Projects:       map[string]config.Project{"js": {}},
		Identities: map[string]config.Identity{
			"eng": {Kind: config.IdentityLinear, TokenFile: config.SecretPath(engFile), Workspace: "acme", Teams: []string{"ENG"}},
			"ops": {Kind: config.IdentityLinear, TokenFile: config.SecretPath(opsFile), Workspace: "acme", Teams: []string{"OPS"}},
		},
	}
	c := fixtureController(t, config.Root{Dir: dir}, cfg, nil, nil)
	ctx := t.Context()

	fl := newFakeLinear(t)
	fl.attach(c)

	ops, err := c.linearForTeam(c.config(), "OPS")
	require.NoError(t, err)
	_, err = ops.Viewer(ctx)
	require.NoError(t, err)

	eng, err := c.linearForTeam(c.config(), "ENG")
	require.NoError(t, err)
	assert.NotSame(t, ops, eng)
	assert.Same(t, eng, c.linearFor(c.config(), "eng"), "one cached client per identity")

	testutil.WriteText(t, engFile, "lin_api_rotated\n")
	_, err = eng.Viewer(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{"lin_api_ops", "lin_api_rotated"}, fl.auths(), "key read per request")

	// An identity's api_url selects its endpoint over the default URL.
	own := newFakeLinear(t)
	updated := *c.config()
	updated.Identities = maps.Clone(c.config().Identities)
	id := updated.Identities["ops"]
	id.APIURL = own.URL
	updated.Identities["ops"] = id
	installConfig(t, c, &updated)

	moved := c.linearFor(c.config(), "ops")
	assert.NotSame(t, ops, moved, "a changed endpoint replaces the cached client")
	_, err = moved.Viewer(ctx)
	require.NoError(t, err)
	assert.Len(t, own.auths(), 1)
	assert.Len(t, fl.auths(), 2, "the default endpoint saw no further call")
}

func createQuestion(t *testing.T, c *Controller, tk, sess domain.Ticket, body string) domain.Ticket {
	t.Helper()
	var meta map[string]any
	require.NoError(t, json.Unmarshal(tk.Meta, &meta))
	meta[domain.MetaQuestion] = question.Meta{Ticket: tk.ID, Session: sess.ID}
	rawMeta, err := json.Marshal(meta)
	require.NoError(t, err)
	fields, err := json.Marshal(domain.MessageFields{To: question.To, From: sess.ID})
	require.NoError(t, err)
	return mkTicket(t, c, store.NewTicket{
		Kind:   domain.KindMessage,
		Title:  "Question on " + tk.ID,
		Body:   body,
		Labels: []string{triggers.NeedsHumanLabel},
		Fields: fields,
		Meta:   rawMeta,
	})
}

// TestLinearWebhookComment (#300): a signed reply under a question's ask
// comment is spooled, drained through queue.Service, dispatched by
// Linear.Delivered/Event, and answers the question via pollSubscriptions +
// deliverThread.
func TestLinearWebhookComment(t *testing.T) {
	t.Parallel()
	c, clk, f, sp := webhookController(t)
	ctx := t.Context()
	c.threadSrcOverride = threads.Mux{GH: &fakeThreads{}, Linear: c.threadEngine().LinearSource()}

	sess := mkSession(t, c)
	tk := mkTicket(t, c, store.NewTicket{
		Title: "work", Pool: "dev",
		Meta: json.RawMessage(`{"linear":{"workspace":"acme","issue":"ENG-5"},"github":{"repo":"acme/app"}}`),
	})
	mustClaim(t, c, tk.ID, sess.ID)
	qTicket := createQuestion(t, c, tk, sess, "Keep it?")

	c.sweepLinearAsks(ctx, c.config())
	askID := f.comments("ENG-5")[0].ID

	// Register the thread, then deliver the reply by signed webhook.
	c.pollSubscriptions(ctx, c.threadSrc())
	clk.advance(time.Minute)
	f.reply("ENG-5", askID, "yes", "Wile", clk.now())

	body, err := json.Marshal(map[string]any{
		"action": "create", "type": "Comment", "organizationId": "org-1",
		"webhookTimestamp": clk.now().UnixMilli(),
		"actor":            map[string]any{"id": "u-wile", "type": "user"},
		"data":             map[string]any{"id": "c1", "userId": "u-wile", "issue": map[string]any{"identifier": "ENG-5"}},
	})
	require.NoError(t, err)
	req := httptest.NewRequest(http.MethodPost, config.LinearWebhookPath, bytes.NewReader(body))
	req.Header.Set("Linear-Signature", sign(webhookSecret, body))
	rec := httptest.NewRecorder()
	c.linearSvc().Handler(sp).Mux().ServeHTTP(rec, req)
	require.Equal(t, http.StatusAccepted, rec.Code)

	_, err = c.queue().DrainOnce(ctx)
	require.NoError(t, err)
	c.wg.Wait()

	its, err := ingest.InboxList(ctx, c.store, store.InboxFilter{Source: ingest.SourceLinear})
	require.NoError(t, err)
	var eps []string
	for _, it := range its {
		eps = append(eps, it.Endpoint)
	}
	assert.Contains(t, eps, "linear-lapp", "drained into the inbox from the implicit identity endpoint")

	got := mustGet(t, c, qTicket.ID)
	assert.Equal(t, domain.StatusClosed, got.Status)
	assert.Equal(t, question.Resolution, got.Resolution)
}

// TestLinearQuestion: a worker question on a Linear issue is posted once
// with its mention and Blocked label; a reply under it answers the question,
// reaches the session and removes Blocked while unrelated replies are
// delivered separately as ordinary thread news.
func TestLinearQuestion(t *testing.T) {
	t.Parallel()
	c, clk, gh := subController(t)
	ctx := t.Context()
	f := newFakeLinear(t, fakeLinearIssue{ID: "iss-5", Identifier: "ENG-5", Title: "Fix login"})
	f.setClock(clk.now)
	f.attachIdentity(t, c, "ENG")
	cfg := *c.config()
	cfg.Linear = config.Linear{AskOnIssue: true}
	installConfig(t, c, &cfg)
	src := threads.Mux{GH: gh, Linear: c.threadEngine().LinearSource()}

	sess := mkSession(t, c)
	tk := mkTicket(t, c, store.NewTicket{
		Title: "work", Pool: "dev",
		Meta: json.RawMessage(`{"linear":{"workspace":"acme","issue":"ENG-5","human":"wile"},"github":{"repo":"acme/app"}}`),
	})
	mustClaim(t, c, tk.ID, sess.ID)
	qTicket := createQuestion(t, c, tk, sess, "Keep the old login page?")

	c.sweepLinearAsks(ctx, c.config())
	c.sweepLinearAsks(ctx, c.config())
	_, _, _, creates := f.counts()
	assert.Equal(t, 1, creates, "posted once")
	assert.Equal(t, []string{linearsvc.BlockedLabel}, f.labels("ENG-5"))

	cs := f.comments("ENG-5")
	require.Len(t, cs, 1)
	body, askID := cs[0].Body, cs[0].ID
	assert.True(t, strings.HasPrefix(body, "https://linear.app/acme/profiles/wile "), body)
	assert.Contains(t, body, "Keep the old login page?")

	got := mustGet(t, c, qTicket.ID)
	a, ok := linearsvc.AskOf(got)
	require.True(t, ok)
	assert.Equal(t, askID, a.Comment)

	// The session's ticket follows ENG-5; the reply comes through subscriptions.
	c.pollSubscriptions(ctx, src)
	clk.advance(time.Minute)
	f.reply("ENG-5", "other", "unrelated note", "Ann", clk.now())
	f.reply("ENG-5", askID, "yes, keep it", "Wile", clk.now())
	c.pollSubscriptions(ctx, src)

	got = mustGet(t, c, qTicket.ID)
	assert.Equal(t, domain.StatusClosed, got.Status)
	assert.Equal(t, question.Resolution, got.Resolution)

	msgs := messagesTo(t, c, sess.ID)
	var answer, news bool
	for _, m := range msgs {
		answer = answer || (strings.Contains(m.Title, question.AnswerTitlePrefix) && m.Body == "yes, keep it")
		news = news || (strings.Contains(m.Body, "unrelated note") && !strings.Contains(m.Body, "yes, keep it"))
	}
	assert.True(t, answer, "the reply is the answer")
	assert.True(t, news, "other comments are delivered as usual, without the answer")
	assert.Empty(t, f.labels("ENG-5"), "Blocked removed on answer")
}
