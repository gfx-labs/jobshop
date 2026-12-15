package control

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/identity"
	"github.com/gfx-labs/jobshop/pkg/orchestration/linearsvc"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestRunMetaLinear: a linear workflow stores meta.linear with the key
// and only the code repo in meta.github, so GitHub readers ignore it.
func TestRunMetaLinear(t *testing.T) {
	t.Parallel()
	w := config.Workflow{Issue: "issue", Repo: "acme/app", Tracker: config.TrackerLinear, LinearWorkspace: "acme"}
	mb, err := runMeta(w, map[string]any{"issue": "eng-42"})
	require.NoError(t, err)
	var m map[string]map[string]any
	require.NoError(t, json.Unmarshal(mb, &m))
	assert.Equal(t, map[string]any{"workspace": "acme", "issue": "ENG-42"}, m["linear"])
	assert.Equal(t, map[string]any{"repo": "acme/app"}, m["github"])
	assert.Equal(t, []threads.Thread{{Linear: "ENG-42"}}, threads.Implicit(domain.Ticket{Meta: mb}, nil), "the Linear issue, no GitHub thread for its key")

	_, err = runMeta(w, map[string]any{"issue": "42"})
	require.ErrorContains(t, err, "not a Linear issue key")
}

// TestLinearCommentContext (#595) reads testdata/linear_comments.json: two
// users named "Ann Lee", a reply, an edit of an older comment and a bot.
// The allowlist matches by id and displayName, so the other Ann is not
// delivered; the mixed batch is authored "linear:several"; the reply
// quotes its parent; the header has title and state; the edit arrives
// once.
func TestLinearCommentContext(t *testing.T) {
	t.Parallel()
	c, clk, _ := subController(t)
	ctx := t.Context()
	data, err := os.ReadFile(filepath.Join("testdata", "linear_comments.json"))
	require.NoError(t, err)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(data) }))
	t.Cleanup(srv.Close)
	tokFile := filepath.Join(t.TempDir(), "tok")
	require.NoError(t, os.WriteFile(tokFile, []byte("lin_api_x\n"), 0o600))
	cfg := *c.config()
	cfg.Identities = map[string]config.Identity{"lin": {Kind: config.IdentityLinear, TokenFile: config.SecretPath(tokFile), Workspace: "acme", Teams: []string{"ENG"}}}
	subs := *cfg.Subscriptions
	subs.Authors = []string{"u-ann", "bob"}
	subs.Bots = []string{"b-ci"}
	cfg.Subscriptions = &subs
	lc, err := newLiveConfig(&cfg)
	require.NoError(t, err)
	c.live.Store(lc)
	c.minter, c.linearURL = identity.NewMinter(), srv.URL

	sess := mkSession(t, c)
	tk := mkTicket(t, c, store.NewTicket{Title: "work", Pool: "dev", Meta: json.RawMessage(`{"linear":{"issue":"ENG-5"}}`)})
	_, _, err = c.store.Claim(ctx, tk.ID, sess.ID, time.Hour)
	require.NoError(t, err)

	src := threads.Mux{GH: &fakeThreads{}, Linear: c.threadEngine().LinearSource()}
	c.pollSubscriptions(ctx, src) // follows ENG-5 at 08:00
	clk.advance(10 * time.Minute)
	c.pollSubscriptions(ctx, src)
	c.pollSubscriptions(ctx, src) // nothing new: the edit is not sent again

	cs, err := store.Comments(ctx, c.store, tk.ID)
	require.NoError(t, err)
	var got []domain.Comment
	for _, cm := range cs {
		if strings.HasPrefix(cm.Author, threads.LinearAuthorPrefix) {
			got = append(got, cm)
		}
	}
	require.Len(t, got, 1, "one delivery")
	assert.Equal(t, "linear:several", got[0].Author)
	body := got[0].Body
	assert.True(t, strings.HasPrefix(body, `New on Linear issue ENG-5 "Fix login" (In Progress):`), body)
	assert.Contains(t, body, "ann (Ann Lee) comment https://linear.app/acme/issue/ENG-5/fix-login#comment-c4\n"+`in reply to bob (Bob Ray): "Should the old login page stay?"`+"\nYes, keep")
	assert.Contains(t, body, "bob (Bob Ray) comment ")
	assert.Contains(t, body, "Deploy Bot comment ")
	assert.NotContains(t, body, "same name", "the other Ann Lee is not on authors")
	assert.Equal(t, 1, strings.Count(body, "ann (Ann Lee) comment (edited) "), body)
	assert.Contains(t, body, "also Firefox")
	assert.Len(t, messagesTo(t, c, sess.ID), 1)
}

// TestLinearOutageWaits (JOB-118): while Linear hangs, a wait pass still
// clears the non-Linear waits, sends one request for the identity (the
// rest back off), and logs one WARN for the outage and no per-wait
// error. When Linear answers again after the backoff, the Linear waits
// resolve and the recovery is logged once.
func TestLinearOutageWaits(t *testing.T) {
	t.Parallel()
	var hang atomic.Bool
	var reqs atomic.Int32
	hang.Store(true)
	gql := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqs.Add(1)
		// Read the body first: only then does the server see the client
		// give up and cancel r.Context().
		b, _ := io.ReadAll(r.Body)
		if hang.Load() {
			<-r.Context().Done() // until the client's request timeout
			return
		}
		var q struct {
			Variables struct {
				ID string `json:"id"`
			} `json:"variables"`
		}
		_ = json.Unmarshal(b, &q)
		_, _ = w.Write([]byte(`{"data":{"issue":{"id":"i","identifier":"` + q.Variables.ID + `","title":"t","description":"",` +
			`"state":{"name":"Done","type":"completed"},"team":{"key":"ENG"},"labels":{"nodes":[]},"children":{"nodes":[]},` +
			`"relations":{"nodes":[]},"inverseRelations":{"nodes":[]},"comments":{"nodes":[]}}}}`))
	}))
	t.Cleanup(gql.Close)

	c, clk, dir := scanControllerYAML(t, linearIntakeYAML)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "token"), []byte("lin_api_test\n"), 0o600))
	var logs lockedBuf
	c.log = slog.New(slog.NewTextHandler(&logs, nil))
	c.minter, c.linearURL = identity.NewMinter(), gql.URL
	c.linearSvc().SetRequestTimeout(100 * time.Millisecond)
	ctx := t.Context()
	admin := scope{admin: true, actor: "admin"}
	park := func(title string, cd domain.WaitCond) domain.Ticket {
		tk := mkTicket(t, c, store.NewTicket{Title: title, Pool: "dev"})
		_, err := c.waitAdd(ctx, admin, rpc.WaitAddParams{ID: tk.ID, Reason: title, Conds: []domain.WaitCond{cd}})
		require.NoError(t, err)
		return tk
	}
	run := mkTicket(t, c, store.NewTicket{Kind: domain.KindRun, Title: "dep", Fields: json.RawMessage(`{"workflow":"w","state":"done"}`)})
	st := park("state", domain.WaitCond{Type: domain.WaitLinearState, Thread: "ENG-1", State: "done"})
	lb := park("label", domain.WaitCond{Type: domain.WaitLinearLabel, Thread: "ENG-2", Label: "blocked", Absent: true})
	rn := park("run", domain.WaitCond{Type: domain.WaitRun, Run: run.ID, State: "done"})
	prs := &fakePRs{pr: map[string]string{}, reviews: map[string]string{}, checks: map[string]string{}, issues: map[string]string{}, runs: map[string]string{}}
	threads := &fakeThreads{}
	warns := func() int { return strings.Count(logs.String(), `msg="linear unavailable"`) }

	c.pollWaits(ctx, prs, threads)
	assert.Equal(t, []string{rn.ID}, readyIDs(t, c), "the run wait clears in the same pass")
	assert.Equal(t, int32(1), reqs.Load(), "the second Linear wait backs off instead of waiting out a timeout")
	assert.Equal(t, 1, warns())
	assert.NotContains(t, logs.String(), "waits: evaluate")

	c.pollWaits(ctx, prs, threads)
	assert.Equal(t, int32(1), reqs.Load(), "still backing off")
	assert.Equal(t, 1, warns(), "one WARN per outage, not per pass")

	hang.Store(false)
	clk.advance(linearsvc.BackoffFirst)
	c.pollWaits(ctx, prs, threads)
	assert.ElementsMatch(t, []string{rn.ID, st.ID, lb.ID}, readyIDs(t, c))
	assert.Equal(t, 1, warns())
	assert.Equal(t, 1, strings.Count(logs.String(), `msg="linear recovered"`))
}

// revokingLinear is a Linear app that keeps one active token: every mint,
// the controller's or "someone else's", revokes the one before it. Its
// GraphQL side answers 401 to a revoked token.
type revokingLinear struct {
	mu     sync.Mutex
	active string
	mints  int
}

func (l *revokingLinear) mint() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.mints++
	l.active = "lin_oauth_" + strconv.Itoa(l.mints)
	return l.active
}

func (l *revokingLinear) count() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.mints
}

func (l *revokingLinear) valid(auth string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return auth == "Bearer "+l.active
}

func (l *revokingLinear) serve(t *testing.T) (oauthURL, gqlURL string) {
	t.Helper()
	oauth := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"` + l.mint() + `","expires_in":2592000}`))
	}))
	t.Cleanup(oauth.Close)
	gql := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if !l.valid(r.Header.Get("Authorization")) {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"errors":[{"message":"Authentication required, not authenticated","extensions":{"code":"AUTHENTICATION_ERROR"}}]}`))
			return
		}
		_, _ = w.Write([]byte(`{"data":{"viewer":{"id":"u1","name":"elee-agent"}}}`))
	}))
	t.Cleanup(gql.Close)
	return oauth.URL, gql.URL
}

// linearAppController is a controller with one linear-app identity for
// team ENG.
func linearAppController(t *testing.T, oauthURL, gqlURL string) *Controller {
	t.Helper()
	dir := t.TempDir()
	write := func(name, s string) string {
		p := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(p, []byte(s+"\n"), 0o600))
		return p
	}
	cfg, err := config.Parse([]byte("projects: {js: {identities: [lapp]}}\nidentities:\n  lapp:\n    kind: linear-app\n    client_id_file: " +
		write("cid", "cid") + "\n    client_secret_file: " + write("secret", "good") + "\n    token_url: " + oauthURL +
		"\n    workspace: acme\n    teams: [ENG]\n"))
	require.NoError(t, err)
	lc, err := newLiveConfig(cfg)
	require.NoError(t, err)
	c := &Controller{
		live: new(atomic.Pointer[liveConfig]), log: slog.New(slog.DiscardHandler),
		minter: identity.NewMinter(), linearURL: gqlURL,
	}
	c.live.Store(lc)
	return c
}

// TestSessionTokenRevokedByAnotherMinter (#866): another process mints a
// token for the same Linear app, which revokes the one the controller
// cached and handed to a session, weeks before its expires_in. A session
// that asks again naming the refused token gets one that works, and
// sessions holding the same refused token share one mint.
func TestSessionTokenRevokedByAnotherMinter(t *testing.T) {
	t.Parallel()
	lin := &revokingLinear{}
	oauth, gql := lin.serve(t)
	c := linearAppController(t, oauth, gql)
	ctx := t.Context()
	session := func(id string) scope { return scope{actor: id, project: "js"} }

	r, err := c.identityToken(ctx, session("js-s-1"), rpc.IdentityParams{Target: "ENG"})
	require.NoError(t, err)
	held := r.(rpc.IdentityTokenResult).Token
	assert.Equal(t, "lin_oauth_1", held)

	// Without Stale the cache answers, revoked or not: that is the bug.
	assert.Equal(t, "lin_oauth_2", lin.mint(), "the other minter")
	r, err = c.identityToken(ctx, session("js-s-1"), rpc.IdentityParams{Target: "ENG"})
	require.NoError(t, err)
	assert.Equal(t, held, r.(rpc.IdentityTokenResult).Token)
	require.False(t, lin.valid("Bearer "+held))

	// With Stale the controller renews once, and a second session with the
	// same refused token gets the renewed token, not another mint.
	r, err = c.identityToken(ctx, session("js-s-1"), rpc.IdentityParams{Target: "ENG", Stale: held})
	require.NoError(t, err)
	fresh := r.(rpc.IdentityTokenResult).Token
	assert.Equal(t, "lin_oauth_3", fresh)
	assert.True(t, lin.valid("Bearer "+fresh))
	r, err = c.identityToken(ctx, session("js-s-2"), rpc.IdentityParams{Target: "ENG", Stale: held})
	require.NoError(t, err)
	assert.Equal(t, fresh, r.(rpc.IdentityTokenResult).Token)
	assert.Equal(t, 3, lin.count())

	// A stale token the cache has moved past is not renewed again.
	r, err = c.identityToken(ctx, session("js-s-3"), rpc.IdentityParams{Target: "ENG", Stale: "lin_oauth_2"})
	require.NoError(t, err)
	assert.Equal(t, fresh, r.(rpc.IdentityTokenResult).Token)
	assert.Equal(t, 3, lin.count())
}

// TestStaleIgnoredForOtherKinds: a static Linear key does not change by
// asking again, and a stale token never reaches a GitHub identity.
func TestStaleIgnoredForOtherKinds(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	key := filepath.Join(dir, "key")
	require.NoError(t, os.WriteFile(key, []byte("lin_api_static\n"), 0o600))
	cfg, err := config.Parse([]byte("projects: {js: {identities: [lin]}}\nidentities:\n  lin:\n    kind: linear\n    token_file: " + key +
		"\n    workspace: acme\n    teams: [ENG]\n"))
	require.NoError(t, err)
	lc, err := newLiveConfig(cfg)
	require.NoError(t, err)
	c := &Controller{live: new(atomic.Pointer[liveConfig]), log: slog.New(slog.DiscardHandler), minter: identity.NewMinter()}
	c.live.Store(lc)
	r, err := c.identityToken(t.Context(), scope{actor: "js-s-1", project: "js"}, rpc.IdentityParams{Target: "ENG", Stale: "lin_api_static"})
	require.NoError(t, err)
	assert.Equal(t, "lin_api_static", r.(rpc.IdentityTokenResult).Token)
}

// askLinear is a fake Linear for ENG-5: comments are stored, labels kept
// by name, and team members resolvable for mentions.
type askLinear struct {
	mu       sync.Mutex
	now      func() time.Time
	comments []map[string]any // nodes as GetIssue returns them, oldest first
	labels   []string
	creates  int
}

func (f *askLinear) serve(t *testing.T) *httptest.Server {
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
		case strings.Contains(q.Query, "commentCreate"):
			in, _ := q.Variables["input"].(map[string]any)
			f.creates++
			id, _ := in["id"].(string)
			f.comments = append(f.comments, map[string]any{"id": id, "body": in["body"], "url": "https://linear.app/c/" + id, "createdAt": f.now().Format(time.RFC3339Nano), "user": map[string]any{"name": "jobshop", "isMe": true}})
			out(map[string]any{"commentCreate": map[string]any{"success": true, "comment": map[string]any{"id": id, "url": "https://linear.app/c/" + id}}})
		case strings.Contains(q.Query, "team(id"):
			out(map[string]any{"team": map[string]any{
				"id": "t", "key": "ENG", "states": map[string]any{"nodes": []any{}}, "labels": map[string]any{"nodes": []any{}},
				"members": map[string]any{"nodes": []any{map[string]any{"id": "u1", "name": "Wile", "displayName": "wile", "email": "w@acme", "url": "https://linear.app/acme/profiles/wile"}}},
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
			out(map[string]any{"issue": map[string]any{"id": "iss-5", "identifier": "ENG-5", "title": "Fix login", "url": "https://linear.app/acme/issue/ENG-5", "team": map[string]any{"id": "t", "key": "ENG"}, "comments": map[string]any{"nodes": rev}}})
		}
	}
}

func (f *askLinear) reply(parent, body, user string, at time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.comments = append(f.comments, map[string]any{"id": fmt.Sprintf("r%d", len(f.comments)), "body": body, "url": "", "createdAt": at.Format(time.RFC3339Nano), "parent": map[string]any{"id": parent}, "user": map[string]any{"name": user, "isMe": false}})
}

func (f *askLinear) state() (int, []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.creates, slices.Clone(f.labels)
}

func askController(t *testing.T) (*Controller, *scanClock, *askLinear) {
	t.Helper()
	c, clk, _ := subController(t)
	tokFile := filepath.Join(t.TempDir(), "tok")
	require.NoError(t, os.WriteFile(tokFile, []byte("lin_api_x\n"), 0o600))
	cfg := *c.config()
	cfg.Identities = map[string]config.Identity{"lin": {Kind: config.IdentityLinear, TokenFile: config.SecretPath(tokFile), Workspace: "acme", Teams: []string{"ENG"}}}
	cfg.Linear.AskOnIssue = true // opt-in since JOB-114
	lc, err := newLiveConfig(&cfg)
	require.NoError(t, err)
	c.live.Store(lc)
	c.minter = identity.NewMinter()
	f := &askLinear{now: clk.now}
	c.linearURL = f.serve(t).URL
	return c, clk, f
}

// TestLinearQuestion: a worker question on a Linear run is posted once
// with the mention and Blocked; a reply under it answers the question,
// reaches the session and removes Blocked.
func TestLinearQuestion(t *testing.T) {
	t.Parallel()
	c, clk, f := askController(t)
	ctx := t.Context()
	sess := mkSession(t, c)
	tk := mkTicket(t, c, store.NewTicket{Title: "work", Pool: "dev", Meta: json.RawMessage(`{"linear":{"workspace":"acme","issue":"ENG-5","human":"wile"},"github":{"repo":"acme/app"}}`)})
	_, _, err := c.store.Claim(ctx, tk.ID, sess.ID, time.Hour)
	require.NoError(t, err)
	sc := scope{actor: sess.ID, session: sess.ID, project: tk.Project, pool: "dev"}
	out, err := c.report(ctx, sc, rpc.ReportParams{State: rpc.ReportWaiting, Question: "Keep the old login page?"})
	require.NoError(t, err)
	q := out.(rpc.ReportResult).Question

	c.sweepLinearAsks(ctx, c.config())
	c.sweepLinearAsks(ctx, c.config())
	n, labels := f.state()
	assert.Equal(t, 1, n, "posted once")
	assert.Equal(t, []string{linearsvc.BlockedLabel}, labels)
	f.mu.Lock()
	body, _ := f.comments[0]["body"].(string)
	askID, _ := f.comments[0]["id"].(string)
	f.mu.Unlock()
	assert.True(t, strings.HasPrefix(body, "https://linear.app/acme/profiles/wile "), body)
	assert.Contains(t, body, "Keep the old login page?")
	got, err := c.store.Get(ctx, q.ID)
	require.NoError(t, err)
	a, ok := linearsvc.AskOf(got)
	require.True(t, ok)
	assert.Equal(t, askID, a.Comment)

	// The session's ticket follows ENG-5; the reply comes through
	// subscriptions.
	src := threads.Mux{GH: &fakeThreads{}, Linear: c.threadEngine().LinearSource()}
	c.pollSubscriptions(ctx, src)
	clk.advance(time.Minute)
	f.reply("other", "unrelated note", "Ann", clk.now())
	f.reply(askID, "yes, keep it", "Wile", clk.now())
	c.pollSubscriptions(ctx, src)

	got, err = c.store.Get(ctx, q.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.StatusClosed, got.Status)
	assert.Equal(t, resolutionAnswered, got.Resolution)
	msgs := messagesTo(t, c, sess.ID)
	var answer, news bool
	for _, m := range msgs {
		answer = answer || (strings.Contains(m.Title, "Answer to your question") && m.Body == "yes, keep it")
		news = news || (strings.Contains(m.Body, "unrelated note") && !strings.Contains(m.Body, "yes, keep it"))
	}
	assert.True(t, answer, "the reply is the answer")
	assert.True(t, news, "other comments are delivered as usual, without the answer")
	_, labels = f.state()
	assert.Empty(t, labels, "Blocked removed on answer")
}

// TestLinearEscalation: an escalation ticket for a Linear run is posted
// on the issue without Blocked; a GitHub-only one is not posted.
func TestLinearEscalation(t *testing.T) {
	t.Parallel()
	c, _, f := askController(t)
	ctx := t.Context()
	esc := mkTicket(t, c, store.NewTicket{
		Kind: domain.KindTask, Title: "Escalate run r1", Body: "Run r1 needs a human.\n\n## Step 0 implement: failed\n- long", Labels: []string{needsHumanLabel},
		Meta: json.RawMessage(`{"linear":{"issue":"ENG-5"},"run":{"id":"r1","escalation":"r1/1"}}`),
	})
	gh := mkTicket(t, c, store.NewTicket{
		Kind: domain.KindTask, Title: "Escalate run r2", Body: "Run r2", Labels: []string{needsHumanLabel},
		Meta: json.RawMessage(`{"github":{"repo":"acme/app","issue":3},"run":{"id":"r2","escalation":"r2/1"}}`),
	})
	c.sweepLinearAsks(ctx, c.config())
	c.sweepLinearAsks(ctx, c.config())
	n, labels := f.state()
	assert.Equal(t, 1, n)
	assert.Empty(t, labels, "escalations do not block intake")
	f.mu.Lock()
	body, _ := f.comments[0]["body"].(string)
	f.mu.Unlock()
	assert.Contains(t, body, "Run r1 needs a human.")
	assert.NotContains(t, body, "## Step", "summary only")
	assert.Contains(t, body, esc.ID)
	got, err := c.store.Get(ctx, gh.ID)
	require.NoError(t, err)
	_, ok := linearsvc.AskOf(got)
	assert.False(t, ok, "non-Linear runs unchanged")
}

// TestLinearAskRetry: a crash after the post but before meta.linear_ask
// was saved replays the stored write instead of posting again.
func TestLinearAskRetry(t *testing.T) {
	t.Parallel()
	c, _, f := askController(t)
	ctx := t.Context()
	esc := mkTicket(t, c, store.NewTicket{
		Kind: domain.KindTask, Title: "Escalate run r1", Body: "Run r1", Labels: []string{needsHumanLabel},
		Meta: json.RawMessage(`{"linear":{"issue":"ENG-5"},"run":{"id":"r1","escalation":"r1/1"}}`),
	})
	c.sweepLinearAsks(ctx, c.config())
	// The crash: meta.linear_ask never saved.
	got, err := c.store.Get(ctx, esc.ID)
	require.NoError(t, err)
	_, err = c.store.Update(ctx, "admin", esc.ID, store.Update{Meta: json.RawMessage(`{"linear":{"issue":"ENG-5"},"run":{"id":"r1","escalation":"r1/1"}}`), IfRevision: got.Revision})
	require.NoError(t, err)
	n, _ := f.state()
	require.Equal(t, 1, n)
	c.sweepLinearAsks(ctx, c.config())
	n, _ = f.state()
	assert.Equal(t, 1, n, "key done: stored result replayed")
	got, err = c.store.Get(ctx, esc.ID)
	require.NoError(t, err)
	_, ok := linearsvc.AskOf(got)
	assert.True(t, ok, "meta.linear_ask restored from the stored result")
}

// TestLinearAskOff: with linear.ask_on_issue off nothing new is posted
// or labelled, and a reply under an earlier ask comment is delivered as
// an ordinary comment instead of answering the question (JOB-114).
func TestLinearAskOff(t *testing.T) {
	t.Parallel()
	c, clk, f := askController(t)
	ctx := t.Context()
	sess := mkSession(t, c)
	tk := mkTicket(t, c, store.NewTicket{Title: "work", Pool: "dev", Meta: json.RawMessage(`{"linear":{"workspace":"acme","issue":"ENG-5","human":"wile"},"github":{"repo":"acme/app"}}`)})
	_, _, err := c.store.Claim(ctx, tk.ID, sess.ID, time.Hour)
	require.NoError(t, err)
	sc := scope{actor: sess.ID, session: sess.ID, project: tk.Project, pool: "dev"}
	out, err := c.report(ctx, sc, rpc.ReportParams{State: rpc.ReportWaiting, Question: "Keep the old login page?"})
	require.NoError(t, err)
	q := out.(rpc.ReportResult).Question
	// Posted while the switch was on.
	c.sweepLinearAsks(ctx, c.config())
	f.mu.Lock()
	askID, _ := f.comments[0]["id"].(string)
	f.mu.Unlock()

	cfg := *c.config()
	cfg.Linear.AskOnIssue = false // the default
	lc, err := newLiveConfig(&cfg)
	require.NoError(t, err)
	c.live.Store(lc)

	esc := mkTicket(t, c, store.NewTicket{
		Kind: domain.KindTask, Title: "Escalate run r1", Body: "Run r1 needs a human.", Labels: []string{needsHumanLabel},
		Meta: json.RawMessage(`{"linear":{"issue":"ENG-5"},"run":{"id":"r1","escalation":"r1/1"}}`),
	})
	c.sweepLinearAsks(ctx, c.config())
	n, _ := f.state()
	assert.Equal(t, 1, n, "nothing new posted")
	got, err := c.store.Get(ctx, esc.ID)
	require.NoError(t, err)
	_, ok := linearsvc.AskOf(got)
	assert.False(t, ok, "escalation stays on Desk")

	src := threads.Mux{GH: &fakeThreads{}, Linear: c.threadEngine().LinearSource()}
	c.pollSubscriptions(ctx, src)
	clk.advance(time.Minute)
	f.reply(askID, "yes, keep it", "Wile", clk.now())
	c.pollSubscriptions(ctx, src)

	got, err = c.store.Get(ctx, q.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.StatusOpen, got.Status, "a Linear reply is not an answer")
	var news bool
	for _, m := range messagesTo(t, c, sess.ID) {
		assert.NotContains(t, m.Title, "Answer to your question")
		news = news || strings.Contains(m.Body, "yes, keep it")
	}
	assert.True(t, news, "the reply is delivered as a comment")
}
