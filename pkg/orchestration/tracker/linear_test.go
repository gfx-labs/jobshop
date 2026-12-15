package tracker_test

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/question"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest/queue"
	"github.com/gfx-labs/jobshop/pkg/orchestration/linearsvc"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

const linearScanStartYAML = `projects:
  js: {}
agents:
  fake: {command: /bin/false}
identities:
  lin:
    kind: linear
    token_file: %[1]s/token
    workspace: acme
    teams: [JOB]
pools:
  dev: {agent: fake, dir: %[1]q}
  plan: {agent: fake, dir: %[1]q}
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
// pr-work-linear run keyed linear-<KEY> from SignalLinearIssues + Triggers.Run
// + FireFinding, with no triage run. Skip-labeled and already-running issues
// get none, and a second pass starts nothing new.
func TestLinearScanStart(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	testutil.WriteText(t, filepath.Join(dir, "token"), "lin_api_x\n")
	cfg, err := config.Parse(fmt.Appendf(nil, linearScanStartYAML, dir))
	require.NoError(t, err)
	h := newTrackerHarness(t, cfg)
	ctx := t.Context()

	issue := func(key string, labels ...any) map[string]any {
		return map[string]any{
			"identifier": key, "title": "Issue " + key, "url": "u", "updatedAt": "2026-11-01T00:00:00Z",
			"state": map[string]any{"id": "s", "name": "Todo", "type": "unstarted"}, "assignee": nil,
			"labels": map[string]any{"nodes": labels},
		}
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		var q struct {
			Query string `json:"query"`
		}
		require.NoError(t, json.Unmarshal(b, &q))
		if strings.Contains(q.Query, "issues(") {
			_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"issues": map[string]any{
				"nodes": []any{
					issue("JOB-1"),
					issue("JOB-2", map[string]any{"name": "Blocked"}),
					issue("JOB-3"),
				},
				"pageInfo": map[string]any{"hasNextPage": false, "endCursor": nil},
			}}})
			return
		}
		_, _ = io.WriteString(w, `{"data":{}}`)
	}))
	t.Cleanup(srv.Close)
	h.linearURL = srv.URL

	startRun := func(ctx context.Context, cfg *config.Config, p rpc.RunStartParams, trigMeta map[string]string) (domain.Ticket, bool, error) {
		if existing, err := store.OpenRun(ctx, h.st, p.Workflow, p.Key); err == nil {
			return existing, true, nil
		}
		meta := map[string]any{}
		if w := cfg.Workflows[p.Workflow]; w.Tracker == config.TrackerLinear && w.Issue != "" {
			if iss := strings.ToUpper(p.Vars[w.Issue]); iss != "" {
				meta["linear"] = map[string]string{"workspace": w.LinearWorkspace, "issue": iss}
			}
		}
		if len(trigMeta) > 0 {
			meta[triggers.Pack] = trigMeta
		}
		rawMeta, err := json.Marshal(meta)
		if err != nil {
			return domain.Ticket{}, false, err
		}
		fields, err := json.Marshal(domain.RunFields{Workflow: p.Workflow, Key: p.Key, Vars: p.Vars, State: domain.RunRunning})
		if err != nil {
			return domain.Ticket{}, false, err
		}
		r, err := store.Create(ctx, h.st, "controller", store.NewTicket{
			Project: "js", Kind: domain.KindRun, Title: "Run " + p.Workflow + " " + p.Key, Fields: fields, Meta: rawMeta,
		})
		return r, false, err
	}
	h.startRunFn = startRun

	// The planner already started JOB-3 under the shared key.
	pre, existing, err := startRun(ctx, h.cfg, rpc.RunStartParams{Workflow: "pr-work-linear", Vars: map[string]string{"issue": "JOB-3"}, Key: "linear-JOB-3"}, nil)
	require.NoError(t, err)
	require.False(t, existing)

	runs := func() []domain.Ticket {
		rs, err := h.st.List(ctx, store.Filter{Kind: domain.KindRun})
		require.NoError(t, err)
		return rs
	}
	h.svc.Triggers.Run(ctx, h.cfg)
	rs := runs()
	require.Len(t, rs, 2, "JOB-3's planner run and JOB-1's; JOB-2 is skipped")
	var got domain.Ticket
	for _, r := range rs {
		f, err := domain.DecodeFields[domain.RunFields](r)
		require.NoError(t, err)
		assert.Equal(t, "pr-work-linear", f.Workflow, "no triage run")
		if r.ID != pre.ID {
			got = r
		}
	}
	f, err := domain.DecodeFields[domain.RunFields](got)
	require.NoError(t, err)
	assert.Equal(t, "linear-JOB-1", f.Key)
	assert.Equal(t, "JOB-1", domain.MetaString(got.Meta, "linear", "issue"))
	assert.Equal(t, "linear_issue_no_run:JOB-1", domain.MetaString(got.Meta, triggers.Pack, triggers.FindingMetaKey))

	// Idempotent: the open runs hide both issues, so nothing starts again.
	h.svc.Triggers.Run(ctx, h.cfg)
	h.clk.Advance(2 * time.Minute)
	h.svc.Triggers.Run(ctx, h.cfg)
	assert.Len(t, runs(), 2)

	// The same key started again returns the same run.
	again, existing, err := startRun(ctx, h.cfg, rpc.RunStartParams{Workflow: "pr-work-linear", Vars: map[string]string{"issue": "JOB-1"}, Key: "linear-JOB-1"}, nil)
	require.NoError(t, err)
	assert.True(t, existing)
	assert.Equal(t, got.ID, again.ID)
}

// TestHookLinearClient verifies Service.LinearFor caching, per-request token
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
	h := newTrackerHarness(t, cfg)
	ctx := t.Context()

	var auth []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth = append(auth, r.Header.Get("Authorization"))
		_, _ = io.WriteString(w, `{"data":{"viewer":{"id":"u","name":"bot"}}}`)
	}))
	t.Cleanup(srv.Close)
	h.linearURL = srv.URL

	ops, err := h.svc.LinearForTeam(h.cfg, "OPS")
	require.NoError(t, err)
	_, err = ops.Viewer(ctx)
	require.NoError(t, err)

	eng, err := h.svc.LinearForTeam(h.cfg, "ENG")
	require.NoError(t, err)
	assert.NotSame(t, ops, eng)
	assert.Same(t, eng, h.svc.LinearFor(h.cfg, "eng"), "one cached client per identity")

	testutil.WriteText(t, engFile, "lin_api_rotated\n")
	_, err = eng.Viewer(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{"lin_api_ops", "lin_api_rotated"}, auth, "key read per request")

	// An identity's api_url selects its endpoint over the default URL.
	var own int
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		own++
		_, _ = io.WriteString(w, `{"data":{"viewer":{"id":"u","name":"bot"}}}`)
	}))
	t.Cleanup(fake.Close)
	updated := *h.cfg
	updated.Identities = maps.Clone(h.cfg.Identities)
	id := updated.Identities["ops"]
	id.APIURL = fake.URL
	updated.Identities["ops"] = id
	h.cfg = &updated

	moved := h.svc.LinearFor(h.cfg, "ops")
	assert.NotSame(t, ops, moved, "a changed endpoint replaces the cached client")
	_, err = moved.Viewer(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, own)
	assert.Len(t, auth, 2, "the default endpoint saw no further call")
}

// askLinear is a fake Linear for ENG-5: comments are stored, labels kept by
// name, team members resolvable for mentions, and viewer reports org-1.
type askLinear struct {
	mu       sync.Mutex
	now      func() time.Time
	comments []map[string]any // oldest first
	labels   []string
	creates  int
}

func (f *askLinear) serve(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(f.handler(t))
	t.Cleanup(srv.Close)
	return srv
}

func (f *askLinear) handler(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		var q struct {
			Query     string         `json:"query"`
			Variables map[string]any `json:"variables"`
		}
		require.NoError(t, json.Unmarshal(b, &q))
		f.mu.Lock()
		defer f.mu.Unlock()
		out := func(v any) { _ = json.NewEncoder(w).Encode(map[string]any{"data": v}) }
		switch {
		case strings.Contains(q.Query, "viewer"):
			out(map[string]any{"viewer": map[string]any{"id": "app-user", "organization": map[string]any{"id": "org-1"}}})
		case strings.Contains(q.Query, "commentCreate"):
			in, _ := q.Variables["input"].(map[string]any)
			f.creates++
			id, _ := in["id"].(string)
			f.comments = append(f.comments, map[string]any{
				"id": id, "body": in["body"], "url": "https://linear.app/c/" + id,
				"createdAt": f.now().Format(time.RFC3339Nano),
				"user":      map[string]any{"name": "jobshop", "isMe": true},
			})
			out(map[string]any{"commentCreate": map[string]any{"success": true, "comment": map[string]any{"id": id, "url": "https://linear.app/c/" + id}}})
		case strings.Contains(q.Query, "team(id"):
			out(map[string]any{"team": map[string]any{
				"id": "t", "key": "ENG", "states": map[string]any{"nodes": []any{}}, "labels": map[string]any{"nodes": []any{}},
				"members": map[string]any{"nodes": []any{map[string]any{
					"id": "u1", "name": "Wile", "displayName": "wile", "email": "w@acme",
					"url": "https://linear.app/acme/profiles/wile",
				}}},
			}})
		case strings.Contains(q.Query, "issueLabels("):
			out(map[string]any{"issueLabels": map[string]any{"nodes": []any{map[string]any{"id": "lab-blocked", "team": nil}}}})
		case strings.Contains(q.Query, "issueAddLabel"):
			if !slices.Contains(f.labels, linearsvc.BlockedLabel) {
				f.labels = append(f.labels, linearsvc.BlockedLabel)
			}
			out(map[string]any{"issueAddLabel": map[string]any{"success": true}})
		case strings.Contains(q.Query, "issueRemoveLabel"):
			f.labels = slices.DeleteFunc(f.labels, func(s string) bool { return s == linearsvc.BlockedLabel })
			out(map[string]any{"issueRemoveLabel": map[string]any{"success": true}})
		case strings.Contains(q.Query, "labels { nodes { id name } }"):
			var ns []any
			for _, l := range f.labels {
				ns = append(ns, map[string]any{"id": "lab-blocked", "name": l})
			}
			out(map[string]any{"issue": map[string]any{"id": "iss-5", "labels": map[string]any{"nodes": ns}}})
		default:
			rev := slices.Clone(f.comments)
			slices.Reverse(rev)
			out(map[string]any{"issue": map[string]any{
				"id": "iss-5", "identifier": "ENG-5", "title": "Fix login",
				"url":      "https://linear.app/acme/issue/ENG-5",
				"team":     map[string]any{"id": "t", "key": "ENG"},
				"comments": map[string]any{"nodes": rev},
			}})
		}
	}
}

func (f *askLinear) reply(parent, body, user string, at time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.comments = append(f.comments, map[string]any{
		"id": fmt.Sprintf("r%d", len(f.comments)), "body": body, "url": "",
		"createdAt": at.Format(time.RFC3339Nano),
		"parent":    map[string]any{"id": parent},
		"user":      map[string]any{"name": user, "isMe": false},
	})
}

func (f *askLinear) state() (int, []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.creates, slices.Clone(f.labels)
}

type fakeGHThreads struct{}

func (fakeGHThreads) Comments(context.Context, threads.Thread, time.Time) ([]threads.Comment, error) {
	return nil, nil
}

// wireThreadDelivery connects PollSubscriptions' InboxComment + Ingest into
// DeliverThread and wires Answer to close the question, notify the asking
// session and call Linear.Unblock.
func wireThreadDelivery(h *trackerHarness) {
	type pending struct {
		th threads.Thread
		cm threads.Comment
	}
	var mu sync.Mutex
	var batch []pending

	h.threadSrc = threads.Mux{GH: fakeGHThreads{}, Linear: h.svc.Threads.LinearSource()}
	h.inboxComment = func(_ context.Context, th threads.Thread, cm threads.Comment) error {
		mu.Lock()
		batch = append(batch, pending{th: th, cm: cm})
		mu.Unlock()
		return nil
	}
	h.ingestFn = func(ctx context.Context) {
		mu.Lock()
		items := batch
		batch = nil
		mu.Unlock()
		if len(items) == 0 {
			return
		}
		window := config.Duration(h.cfg.Subscriptions.ResumeWindow, threads.DefaultResume)
		now := h.clk.Now()
		_, byThread, _, err := h.svc.Threads.Followers(ctx, window, now)
		if err != nil {
			return
		}
		type group struct {
			th threads.Thread
			cs []threads.Comment
		}
		byKey := map[string]*group{}
		var order []string
		for _, it := range items {
			k := it.th.Key()
			g := byKey[k]
			if g == nil {
				g = &group{th: it.th}
				byKey[k] = g
				order = append(order, k)
			}
			g.cs = append(g.cs, it.cm)
		}
		for _, k := range order {
			if fs := byThread[k]; len(fs) > 0 {
				g := byKey[k]
				_ = h.svc.DeliverThread(ctx, g.th, g.cs, fs, now, window)
			}
		}
	}
	h.answerFn = func(ctx context.Context, p rpc.AnswerParams) error {
		qt, err := h.st.Get(ctx, p.ID)
		if err != nil {
			return err
		}
		qm, text, err := question.Answer(qt, p.Option, p.Text)
		if err != nil {
			return err
		}
		if _, err := store.Close(ctx, h.st, "controller", qt.ID, nil, question.Resolution); err != nil {
			return err
		}
		if qm.Session != "" {
			fields, err := json.Marshal(domain.MessageFields{To: qm.Session, From: p.From, Interrupt: true})
			if err != nil {
				return err
			}
			_, err = store.Create(ctx, h.st, "controller", store.NewTicket{
				Project: qt.Project, Kind: domain.KindMessage,
				Title:  question.AnswerTitlePrefix + qt.ID,
				Body:   text,
				Fields: fields,
			})
			if err != nil {
				return err
			}
		}
		h.svc.Linear.Unblock(ctx, qt)
		return nil
	}
}

func createQuestion(t *testing.T, st store.Store, tk, sess domain.Ticket, body string) domain.Ticket {
	t.Helper()
	var meta map[string]any
	require.NoError(t, json.Unmarshal(tk.Meta, &meta))
	meta[domain.MetaQuestion] = question.Meta{Ticket: tk.ID, Session: sess.ID}
	rawMeta, err := json.Marshal(meta)
	require.NoError(t, err)
	fields, err := json.Marshal(domain.MessageFields{To: question.To, From: sess.ID})
	require.NoError(t, err)
	return storetest.CreateTicket(t, st, store.NewTicket{
		Kind:   domain.KindMessage,
		Title:  "Question on " + tk.ID,
		Body:   body,
		Labels: []string{triggers.NeedsHumanLabel},
		Fields: fields,
		Meta:   rawMeta,
	})
}

func messagesTo(t *testing.T, st store.Store, sessionID string) []domain.Ticket {
	t.Helper()
	ts, err := st.List(t.Context(), store.Filter{Kind: domain.KindMessage})
	require.NoError(t, err)
	var out []domain.Ticket
	for _, m := range ts {
		if f, err := domain.DecodeFields[domain.MessageFields](m); err == nil && f.To == sessionID {
			out = append(out, m)
		}
	}
	return out
}

type linearQueueHost struct {
	clk       clock.Clock
	st        ingest.InboxStore
	spoolPath string
	drained   func([]domain.InboxItem)
}

func (h linearQueueHost) Clock() clock.Clock             { return h.clk }
func (h linearQueueHost) Store() ingest.InboxStore       { return h.st }
func (h linearQueueHost) SpoolPath() string              { return h.spoolPath }
func (h linearQueueHost) WakeWaits([]domain.InboxItem)   {}
func (h linearQueueHost) Drained(its []domain.InboxItem) { h.drained(its) }

func signLinearWebhook(secret string, b []byte) string {
	m := hmac.New(sha256.New, []byte(secret))
	m.Write(b)
	return hex.EncodeToString(m.Sum(nil))
}

// TestLinearWebhookComment (#300): a signed reply under a question's ask
// comment is spooled, drained through queue.Service, dispatched by
// Linear.Delivered/Event, and answers the question via PollSubscriptions +
// DeliverThread.
func TestLinearWebhookComment(t *testing.T) {
	t.Parallel()
	const secret = "whsec"
	dir := t.TempDir()
	for name, s := range map[string]string{"cid": "cid", "csecret": "cs", "whsecret": secret + "\n"} {
		testutil.WriteText(t, filepath.Join(dir, name), s)
	}
	cfg := &config.Config{
		DefaultProject: "js",
		Projects:       map[string]config.Project{"js": {}},
		Pools:          map[string]config.Pool{"dev": {Project: "js"}},
		Identities: map[string]config.Identity{
			"lapp": {
				Kind:              config.IdentityLinearApp,
				ClientIDFile:      config.SecretPath(filepath.Join(dir, "cid")),
				ClientSecretFile:  config.SecretPath(filepath.Join(dir, "csecret")),
				WebhookSecretFile: config.SecretPath(filepath.Join(dir, "whsecret")),
				Workspace:         "acme",
				Teams:             []string{"ENG"},
			},
		},
		Linear:        config.Linear{AskOnIssue: true},
		Subscriptions: &config.Subscriptions{ResumeWindow: "24h"},
	}
	h := newTrackerHarness(t, cfg)
	ctx := t.Context()
	h.creds.tokenFn = func(context.Context, string, config.Identity, string) (rpc.IdentityTokenResult, error) {
		return rpc.IdentityTokenResult{Token: "oauth-tok"}, nil
	}
	f := &askLinear{now: h.clk.Now}
	h.linearURL = f.serve(t).URL
	wireThreadDelivery(h)

	q := queue.New(linearQueueHost{
		clk:       h.clk,
		st:        h.st,
		spoolPath: filepath.Join(h.dir, "spool.db"),
		drained:   func(its []domain.InboxItem) { h.svc.Linear.Delivered(its) },
	}, testutil.DiscardLog())
	t.Cleanup(q.CloseSpool)
	h.q = q

	sess := storetest.CreateSession(t, h.st, "dev")
	tk := storetest.CreateTicket(t, h.st, store.NewTicket{
		Title: "work", Pool: "dev",
		Meta: json.RawMessage(`{"linear":{"workspace":"acme","issue":"ENG-5"},"github":{"repo":"acme/app"}}`),
	})
	storetest.Claim(t, h.st, tk.ID, sess.ID)
	qTicket := createQuestion(t, h.st, tk, sess, "Keep it?")

	h.svc.Linear.SweepAsks(ctx, h.cfg)
	f.mu.Lock()
	askID, _ := f.comments[0]["id"].(string)
	f.mu.Unlock()

	// Register the thread, then deliver the reply by signed webhook.
	h.svc.PollSubscriptions(ctx, h.threadSrc)
	h.clk.Advance(time.Minute)
	f.reply(askID, "yes", "Wile", h.clk.Now())

	body, err := json.Marshal(map[string]any{
		"action": "create", "type": "Comment", "organizationId": "org-1",
		"webhookTimestamp": h.clk.Now().UnixMilli(),
		"actor":            map[string]any{"id": "u-wile", "type": "user"},
		"data":             map[string]any{"id": "c1", "userId": "u-wile", "issue": map[string]any{"identifier": "ENG-5"}},
	})
	require.NoError(t, err)
	sp, err := q.Spool(ctx)
	require.NoError(t, err)
	req := httptest.NewRequest(http.MethodPost, config.LinearWebhookPath, bytes.NewReader(body))
	req.Header.Set("Linear-Signature", signLinearWebhook(secret, body))
	rec := httptest.NewRecorder()
	h.svc.Linear.Handler(sp).Mux().ServeHTTP(rec, req)
	require.Equal(t, http.StatusAccepted, rec.Code)

	_, err = q.DrainOnce(ctx)
	require.NoError(t, err)
	h.wg.Wait()

	its, err := ingest.InboxList(ctx, h.st, store.InboxFilter{Source: ingest.SourceLinear})
	require.NoError(t, err)
	var eps []string
	for _, it := range its {
		eps = append(eps, it.Endpoint)
	}
	assert.Contains(t, eps, "linear-lapp", "drained into the inbox from the implicit identity endpoint")

	got := storetest.Get(t, h.st, qTicket.ID)
	assert.Equal(t, domain.StatusClosed, got.Status)
	assert.Equal(t, question.Resolution, got.Resolution)
}

// TestLinearQuestion: a worker question on a Linear issue is posted once
// with its mention and Blocked label; a reply under it answers the question,
// reaches the session and removes Blocked while unrelated replies are
// delivered separately as ordinary thread news.
func TestLinearQuestion(t *testing.T) {
	t.Parallel()
	tokFile := filepath.Join(t.TempDir(), "tok")
	testutil.WriteText(t, tokFile, "lin_api_x\n")
	cfg := &config.Config{
		DefaultProject: "js",
		Projects:       map[string]config.Project{"js": {}},
		Pools:          map[string]config.Pool{"dev": {Project: "js"}},
		Identities: map[string]config.Identity{
			"lin": {Kind: config.IdentityLinear, TokenFile: config.SecretPath(tokFile), Workspace: "acme", Teams: []string{"ENG"}},
		},
		Linear:        config.Linear{AskOnIssue: true},
		Subscriptions: &config.Subscriptions{ResumeWindow: "24h"},
	}
	h := newTrackerHarness(t, cfg)
	ctx := t.Context()
	f := &askLinear{now: h.clk.Now}
	h.linearURL = f.serve(t).URL
	wireThreadDelivery(h)

	sess := storetest.CreateSession(t, h.st, "dev")
	tk := storetest.CreateTicket(t, h.st, store.NewTicket{
		Title: "work", Pool: "dev",
		Meta: json.RawMessage(`{"linear":{"workspace":"acme","issue":"ENG-5","human":"wile"},"github":{"repo":"acme/app"}}`),
	})
	storetest.Claim(t, h.st, tk.ID, sess.ID)
	qTicket := createQuestion(t, h.st, tk, sess, "Keep the old login page?")

	h.svc.Linear.SweepAsks(ctx, h.cfg)
	h.svc.Linear.SweepAsks(ctx, h.cfg)
	n, labels := f.state()
	assert.Equal(t, 1, n, "posted once")
	assert.Equal(t, []string{linearsvc.BlockedLabel}, labels)

	f.mu.Lock()
	body, _ := f.comments[0]["body"].(string)
	askID, _ := f.comments[0]["id"].(string)
	f.mu.Unlock()
	assert.True(t, strings.HasPrefix(body, "https://linear.app/acme/profiles/wile "), body)
	assert.Contains(t, body, "Keep the old login page?")

	got := storetest.Get(t, h.st, qTicket.ID)
	a, ok := linearsvc.AskOf(got)
	require.True(t, ok)
	assert.Equal(t, askID, a.Comment)

	// The session's ticket follows ENG-5; the reply comes through subscriptions.
	h.svc.PollSubscriptions(ctx, h.threadSrc)
	h.clk.Advance(time.Minute)
	f.reply("other", "unrelated note", "Ann", h.clk.Now())
	f.reply(askID, "yes, keep it", "Wile", h.clk.Now())
	h.svc.PollSubscriptions(ctx, h.threadSrc)

	got = storetest.Get(t, h.st, qTicket.ID)
	assert.Equal(t, domain.StatusClosed, got.Status)
	assert.Equal(t, question.Resolution, got.Resolution)

	msgs := messagesTo(t, h.st, sess.ID)
	var answer, news bool
	for _, m := range msgs {
		answer = answer || (strings.Contains(m.Title, question.AnswerTitlePrefix) && m.Body == "yes, keep it")
		news = news || (strings.Contains(m.Body, "unrelated note") && !strings.Contains(m.Body, "yes, keep it"))
	}
	assert.True(t, answer, "the reply is the answer")
	assert.True(t, news, "other comments are delivered as usual, without the answer")
	_, labels = f.state()
	assert.Empty(t, labels, "Blocked removed on answer")
}
