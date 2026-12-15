package control

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/orchestration/eventstream"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/integrations/identity"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

const subYAML = `projects:
  js: {}
agents:
  fake: {command: /bin/false}
pools:
  dev: {agent: fake, dir: %q}
subscriptions:
  resume_window: 24h
  ignore: [ci-person]
`

// fakeThreads serves canned comments per thread key and records what
// each fetch asked for.
type fakeThreads struct {
	mu    sync.Mutex
	cs    map[string][]threads.Comment
	since map[string]time.Time
	pr    map[string]bool
}

func newFakeThreads() *fakeThreads {
	return &fakeThreads{cs: map[string][]threads.Comment{}, since: map[string]time.Time{}, pr: map[string]bool{}}
}

func (f *fakeThreads) add(key string, cm github.Comment) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cs[key] = append(f.cs[key], threads.Comment{Comment: cm})
}

func (f *fakeThreads) Comments(_ context.Context, th threads.Thread, since time.Time) ([]threads.Comment, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.since[th.Key()] = since
	f.pr[th.Key()] = th.PR
	var out []threads.Comment
	for _, c := range f.cs[th.Key()] {
		if c.At.After(since) {
			out = append(out, c)
		}
	}
	return out, nil
}

func subController(t *testing.T) (*Controller, *scanClock, *fakeThreads) {
	t.Helper()
	dir := t.TempDir()
	testutil.WriteFile(t, filepath.Join(dir, config.FileName), fmt.Appendf(nil, subYAML, dir), 0o600)
	root := config.Root{Dir: dir}
	clk := newScanClock(time.Date(2026, 11, 3, 8, 0, 0, 0, time.UTC))
	// Commits kick the hub as in production; no pumpEvents runs, so a
	// test can wait on events.wake for the next write (JOB-84).
	c := fixtureController(t, root, loadConfig(t, root), clk, eventstream.New(0))
	// Cleanups run last in, first out: wait for goroutines the controller
	// started (t.Context is already done) before the store closes and
	// TempDir is removed, or one still writing makes RemoveAll fail with
	// "directory not empty" (#1131).
	t.Cleanup(c.wg.Wait)
	return c, clk, newFakeThreads()
}

func threadsOf(t *testing.T, c *Controller, id string) []threads.Thread {
	t.Helper()
	tk := mustGet(t, c, id)
	sm, _ := threads.DecodeMeta(tk.Meta)
	return sm.Threads
}

func messagesTo(t *testing.T, c *Controller, to string) []domain.Ticket {
	t.Helper()
	msgs := mustList(t, c, store.Filter{Kind: domain.KindMessage})
	var out []domain.Ticket
	for _, m := range msgs {
		f, err := domain.DecodeFields[domain.MessageFields](m)
		require.NoError(t, err)
		if f.To == to {
			out = append(out, m)
		}
	}
	return out
}

func mkSession(t *testing.T, c *Controller) domain.Ticket {
	t.Helper()
	return mkTicket(t, c, store.NewTicket{Kind: domain.KindSession, Title: "s", Pool: "dev", Fields: json.RawMessage(`{"agent":"fake"}`)})
}

// TestSubscriptionsWorkingSession: the issue and a PR linked in a comment
// are followed; a human comment reaches the holding session as an
// interrupt message and a ticket comment; bots and ignored logins do not;
// the read position is stored and used on the next pass.
func TestSubscriptionsWorkingSession(t *testing.T) {
	t.Parallel()
	c, clk, src := subController(t)
	c.config().Subscriptions.Authors = []string{"Alice"}
	ctx := t.Context()
	sess := mkSession(t, c)
	tk := mkTicket(t, c, store.NewTicket{Title: "work", Pool: "dev", Meta: json.RawMessage(`{"github":{"repo":"acme/widget","issue":7}}`)})
	mustClaim(t, c, tk.ID, sess.ID)
	_, err := store.AddComment(ctx, c.store, sess.ID, tk.ID, "PR https://github.com/other/lib/pull/12 head abc")
	require.NoError(t, err)

	c.pollSubscriptions(ctx, src)
	ths := threadsOf(t, c, tk.ID)
	require.Len(t, ths, 2)
	assert.Equal(t, threads.Thread{Repo: "acme/widget", Number: 7, Seen: clk.now()}, ths[0])
	assert.Equal(t, threads.Thread{Repo: "other/lib", Number: 12, PR: true, Seen: clk.now()}, ths[1])
	assert.True(t, src.pr["other/lib#12"])

	at := clk.now().Add(time.Minute)
	src.add("other/lib#12", github.Comment{Author: "github-actions[bot]", Body: "CI", At: at})
	src.add("other/lib#12", github.Comment{Author: "ci-person", Body: "noise", At: at})
	src.add("other/lib#12", github.Comment{Author: "renovate", Bot: true, Body: "bump", At: at})
	src.add("other/lib#12", github.Comment{Author: "mallory", Body: "not on authors", At: at})
	c.pollSubscriptions(ctx, src)
	assert.Empty(t, messagesTo(t, c, sess.ID), "bots, ignored logins and non-authors are filtered")
	assert.Equal(t, at, threadsOf(t, c, tk.ID)[1].Seen, "read position advances past filtered comments")

	at2 := at.Add(time.Minute)
	src.add("other/lib#12", github.Comment{Author: "alice", Kind: "review", State: "CHANGES_REQUESTED", Body: "rename foo", URL: "u", At: at2})
	c.pollSubscriptions(ctx, src)
	msgs := messagesTo(t, c, sess.ID)
	require.Len(t, msgs, 1)
	assert.Contains(t, msgs[0].Body, "rename foo")
	assert.Contains(t, msgs[0].Body, "review (changes_requested)")
	f, err := domain.DecodeFields[domain.MessageFields](msgs[0])
	require.NoError(t, err)
	assert.True(t, f.Interrupt)
	cs := mustComments(t, c, tk.ID)
	assert.Equal(t, "github:alice", cs[len(cs)-1].Author)

	c.pollSubscriptions(ctx, src)
	assert.Len(t, messagesTo(t, c, sess.ID), 1, "delivered once")
	assert.Equal(t, at2, src.since["other/lib#12"])
}

// TestSubscriptionsResume: a human comment on a closed ticket's thread
// reopens it and assigns it to the session that last held it; once the
// ticket is closed longer than the resume window it is not followed.
func TestSubscriptionsResume(t *testing.T) {
	t.Parallel()
	c, clk, src := subController(t)
	ctx := t.Context()
	sess := mkSession(t, c)
	tk := mkTicket(t, c, store.NewTicket{Title: "work", Pool: "dev", Meta: json.RawMessage(`{"github":{"repo":"acme/widget","pr":3}}`)})
	_, cl, err := c.store.Claim(ctx, tk.ID, sess.ID, time.Hour)
	require.NoError(t, err)
	c.pollSubscriptions(ctx, src)
	_, err = store.Close(ctx, c.store, sess.ID, tk.ID, &cl, "done")
	require.NoError(t, err)

	clk.advance(time.Hour)
	src.add("acme/widget#3", github.Comment{Author: "bob", Body: "one more thing", At: clk.now()})
	c.pollSubscriptions(ctx, src)
	got := mustGet(t, c, tk.ID)
	assert.Equal(t, domain.StatusOpen, got.Status)
	assert.Equal(t, sess.ID, got.Holder, "same session resumes it")

	_, cl, err = c.store.Claim(ctx, tk.ID, sess.ID, time.Hour)
	require.NoError(t, err)
	_, err = store.Close(ctx, c.store, sess.ID, tk.ID, &cl, "done")
	require.NoError(t, err)
	clk.advance(25 * time.Hour)
	src.add("acme/widget#3", github.Comment{Author: "bob", Body: "late", At: clk.now()})
	c.pollSubscriptions(ctx, src)
	got = mustGet(t, c, tk.ID)
	assert.Equal(t, domain.StatusClosed, got.Status, "outside the window")
}

// TestSubscribeMethod: a session adds a thread to its current ticket.
func TestSubscribeMethod(t *testing.T) {
	t.Parallel()
	c, clk, src := subController(t)
	ctx := t.Context()
	sess := mkSession(t, c)
	tk := devTask(t, c, "work")
	mustClaim(t, c, tk.ID, sess.ID)
	sc := scope{actor: sess.ID, session: sess.ID, project: "js", pool: "dev"}
	_, err := c.subscribe(ctx, sc, rpc.SubscribeParams{Repo: "bad", Number: 1})
	require.ErrorIs(t, err, domain.ErrInvalid)
	_, err = c.subscribe(ctx, sc, rpc.SubscribeParams{Repo: "x/y", Number: 9})
	require.NoError(t, err)
	_, err = c.subscribe(ctx, sc, rpc.SubscribeParams{Repo: "x/y", Number: 9})
	require.NoError(t, err, "idempotent")
	assert.Equal(t, []threads.Thread{{Repo: "x/y", Number: 9, Seen: clk.now()}}, threadsOf(t, c, tk.ID))

	src.add("x/y#9", github.Comment{Author: "carol", Body: "hi", At: clk.now().Add(time.Second)})
	c.pollSubscriptions(ctx, src)
	assert.Len(t, messagesTo(t, c, sess.ID), 1)
}

func TestParseGHComments(t *testing.T) {
	t.Parallel()
	out, err := github.ParseReviewComments([]byte(`[[
{"id":1,"state":"COMMENTED","body":"","submitted_at":"2026-11-03T00:00:00Z","user":{"login":"a"}},
{"id":2,"state":"APPROVED","body":"","submitted_at":"2026-11-03T00:00:01Z","user":{"login":"a"}},
{"id":3,"state":"PENDING","body":"x","user":{"login":"a"}}]]`))
	require.NoError(t, err)
	require.Len(t, out, 1, "empty COMMENTED and unsubmitted reviews dropped")
	assert.Equal(t, "APPROVED", out[0].State)

	out, err = github.ParseIssueComments([]byte(`[[{"id":4,"body":"x","updated_at":"2026-11-03T00:00:02Z","user":{"login":"b","type":"Bot"}}]]`))
	require.NoError(t, err)
	require.Len(t, out, 1)
	assert.True(t, out[0].Bot)
}

// TestSubscriptionsLinear: a ticket with meta.linear follows the Linear
// issue through the team's identity. Comments by the identity's own user
// (isMe) and bots advance the read position; a human comment reaches the
// working session.
func TestSubscriptionsLinear(t *testing.T) {
	t.Parallel()
	c, clk, gh := subController(t)
	ctx := t.Context()
	tokFile := filepath.Join(t.TempDir(), "tok")
	testutil.WriteText(t, tokFile, "lin_api_x\n")
	cfg := *c.config()
	cfg.Identities = map[string]config.Identity{"lin": {Kind: config.IdentityLinear, TokenFile: config.SecretPath(tokFile), Workspace: "acme", Teams: []string{"ENG"}}}
	installConfig(t, c, &cfg)
	c.minter = identity.NewMinter()

	var mu sync.Mutex
	var nodes []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "lin_api_x", r.Header.Get("Authorization"))
		mu.Lock()
		defer mu.Unlock()
		// Linear lists newest first.
		rev := slices.Clone(nodes)
		slices.Reverse(rev)
		_, _ = fmt.Fprintf(w, `{"data":{"issue":{"id":"iss-1","identifier":"ENG-5","url":"https://linear.app/acme/issue/ENG-5","team":{"id":"t","key":"ENG"},"comments":{"nodes":[%s]}}}}`, strings.Join(rev, ","))
	}))
	t.Cleanup(srv.Close)
	addNode := func(body, user string, me bool, at time.Time) {
		mu.Lock()
		defer mu.Unlock()
		u := "null"
		if user != "" {
			u = fmt.Sprintf(`{"name":%q,"isMe":%t}`, user, me)
		}
		nodes = append(nodes, fmt.Sprintf(`{"id":"c%d","body":%q,"url":"","createdAt":%q,"user":%s}`, len(nodes), body, at.Format(time.RFC3339Nano), u))
	}
	c.linearURL = srv.URL
	src := threads.Mux{GH: gh, Linear: c.threadEngine().LinearSource()}

	sess := mkSession(t, c)
	tk := mkTicket(t, c, store.NewTicket{Title: "work", Pool: "dev", Meta: json.RawMessage(`{"linear":{"workspace":"acme","issue":"ENG-5"},"github":{"repo":"acme/app"}}`)})
	mustClaim(t, c, tk.ID, sess.ID)
	addNode("old", "Ann", false, clk.now().Add(-time.Hour))

	c.pollSubscriptions(ctx, src)
	assert.Equal(t, []threads.Thread{{Linear: "ENG-5", Seen: clk.now()}}, threadsOf(t, c, tk.ID))
	assert.Empty(t, messagesTo(t, c, sess.ID), "older comments are not news")

	clk.advance(time.Minute)
	addNode("PR https://github.com/acme/app/pull/9", "jobshop", true, clk.now())
	addNode("synced", "", false, clk.now())
	c.pollSubscriptions(ctx, src)
	assert.Empty(t, messagesTo(t, c, sess.ID), "own and bot comments dropped")
	assert.Equal(t, clk.now(), threadsOf(t, c, tk.ID)[0].Seen)

	clk.advance(time.Minute)
	addNode("please also fix logout", "Ann", false, clk.now())
	c.pollSubscriptions(ctx, src)
	msgs := messagesTo(t, c, sess.ID)
	require.Len(t, msgs, 1)
	assert.Contains(t, msgs[0].Body, "New on Linear issue ENG-5")
	assert.Contains(t, msgs[0].Body, "please also fix logout")
	assert.Contains(t, msgs[0].Body, "https://linear.app/acme/issue/ENG-5")
	cs := mustComments(t, c, tk.ID)
	assert.Equal(t, "linear:Ann", cs[len(cs)-1].Author)

	c.pollSubscriptions(ctx, src)
	assert.Len(t, messagesTo(t, c, sess.ID), 1, "delivered once")
}

// TestSubscriptionsGitHubTokenSelf: with a github-token identity covering
// the repo, comments by the token's own login (GET /user) are filtered
// like an App bot's; other humans still arrive (#340).
func TestSubscriptionsGitHubTokenSelf(t *testing.T) {
	t.Parallel()
	c, clk, src := subController(t)
	ctx := t.Context()
	pat := filepath.Join(t.TempDir(), "pat")
	testutil.WriteText(t, pat, "ghp_x\n")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "Bearer ghp_x", r.Header.Get("Authorization"))
		_, _ = w.Write([]byte(`{"login":"Alice"}`))
	}))
	t.Cleanup(srv.Close)
	cfg := *c.config()
	cfg.Identities = map[string]config.Identity{"me": {Kind: config.IdentityGitHubToken, TokenFile: config.SecretPath(pat), Repos: []string{"acme/*"}, APIURL: srv.URL}}
	installConfig(t, c, &cfg)
	c.minter = identity.NewMinter()

	sess := mkSession(t, c)
	tk := mkTicket(t, c, store.NewTicket{Title: "work", Pool: "dev", Meta: json.RawMessage(`{"github":{"repo":"acme/widget","issue":7}}`)})
	mustClaim(t, c, tk.ID, sess.ID)
	c.pollSubscriptions(ctx, src)

	at := clk.now().Add(time.Minute)
	src.add("acme/widget#7", github.Comment{Author: "alice", Body: "my own PR note", At: at})
	c.pollSubscriptions(ctx, src)
	assert.Empty(t, messagesTo(t, c, sess.ID), "own comments are filtered")

	src.add("acme/widget#7", github.Comment{Author: "bob", Body: "please rename", At: at.Add(time.Minute)})
	c.pollSubscriptions(ctx, src)
	msgs := messagesTo(t, c, sess.ID)
	require.Len(t, msgs, 1)
	assert.Contains(t, msgs[0].Body, "please rename")
}

// TestSubscriptionsWriteInbox: a polled comment becomes an inbox row
// whose natural key matches the drained webhook copy, so the second
// copy dedupes (#335).
func TestSubscriptionsWriteInbox(t *testing.T) {
	t.Parallel()
	c, clk, src := subController(t)
	ctx := t.Context()
	mkTicket(t, c, store.NewTicket{Title: "work", Pool: "dev", Meta: json.RawMessage(`{"github":{"repo":"acme/widget","issue":7}}`)})
	c.pollSubscriptions(ctx, src)

	at := clk.now().Add(time.Minute).Truncate(time.Second)
	src.add("acme/widget#7", github.Comment{ID: "c99", Author: "bob", Kind: "comment", Body: "hi", At: at})
	c.pollSubscriptions(ctx, src)
	its, err := ingest.InboxList(ctx, c.store, store.InboxFilter{})
	require.NoError(t, err)
	require.Len(t, its, 1)
	assert.Equal(t, ingest.GitHubKey("acme/widget", "comment", "99", at), its[0].NaturalKey)
	assert.Equal(t, "99", its[0].CommentID)

	sp, err := ingest.OpenSpool(ctx, filepath.Join(t.TempDir(), "spool.db"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = sp.Close() })
	payload := fmt.Sprintf(`{"repository":{"full_name":"acme/widget"},"issue":{"number":7},"comment":{"id":99,"updated_at":%q}}`, at.Format(time.RFC3339))
	_, err = sp.Write(ctx, ingest.Delivery{Endpoint: "gh", Source: "github", DeliveryID: "w1", Kind: "issue_comment", Payload: []byte(payload)})
	require.NoError(t, err)
	res, err := ingest.Drain(ctx, sp, c.store, clk.now, c.log)
	require.NoError(t, err)
	assert.Equal(t, ingest.DrainResult{Moved: 1}, res, "webhook copy dedupes")
}

// TestSubscriptionsBots: a review from a bot on subscriptions.bots reaches
// the working session and the ticket; unlisted bots are still dropped and
// advance the read position; the host's own App login is dropped even
// when listed; a listed bot reopens a closed ticket (#402).
func TestSubscriptionsBots(t *testing.T) {
	t.Parallel()
	c, clk, src := subController(t)
	ctx := t.Context()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/app", r.URL.Path)
		_, _ = w.Write([]byte(`{"slug":"jobshop-host"}`))
	}))
	t.Cleanup(srv.Close)
	cfg := *c.config()
	subs := *cfg.Subscriptions
	subs.Bots = []string{"kody[bot]", "jobshop-host[bot]"}
	cfg.Subscriptions = &subs
	cfg.Identities = map[string]config.Identity{"app": {
		Kind: config.IdentityGitHubApp, AppID: 1, PrivateKeyFile: config.SecretPath(writeRSAKey(t)), Repos: []string{"acme/*"},
		Installations: map[string]int64{"acme": 2}, APIURL: srv.URL,
	}}
	installConfig(t, c, &cfg)
	c.minter = identity.NewMinter()

	sess := mkSession(t, c)
	tk := mkTicket(t, c, store.NewTicket{Title: "work", Pool: "dev", Meta: json.RawMessage(`{"github":{"repo":"acme/widget","pr":4}}`)})
	_, cl, err := c.store.Claim(ctx, tk.ID, sess.ID, time.Hour)
	require.NoError(t, err)
	c.pollSubscriptions(ctx, src)

	at := clk.now().Add(time.Minute)
	src.add("acme/widget#4", github.Comment{Author: "github-actions[bot]", Bot: true, Body: "CI", At: at})
	src.add("acme/widget#4", github.Comment{Author: "jobshop-host[bot]", Bot: true, Body: "PR head abc", At: at})
	c.pollSubscriptions(ctx, src)
	assert.Empty(t, messagesTo(t, c, sess.ID), "unlisted and own bots dropped")
	assert.Equal(t, at, threadsOf(t, c, tk.ID)[0].Seen)

	at2 := at.Add(time.Minute)
	src.add("acme/widget#4", github.Comment{Author: "kody[bot]", Bot: true, Kind: "review", State: "CHANGES_REQUESTED", Body: "null check", URL: "u", At: at2})
	c.pollSubscriptions(ctx, src)
	msgs := messagesTo(t, c, sess.ID)
	require.Len(t, msgs, 1)
	assert.Contains(t, msgs[0].Body, "null check")
	f, err := domain.DecodeFields[domain.MessageFields](msgs[0])
	require.NoError(t, err)
	assert.True(t, f.Interrupt)
	cs := mustComments(t, c, tk.ID)
	assert.Equal(t, "github:kody[bot]", cs[len(cs)-1].Author)

	_, err = store.Close(ctx, c.store, sess.ID, tk.ID, &cl, "done")
	require.NoError(t, err)
	clk.advance(time.Hour)
	src.add("acme/widget#4", github.Comment{Author: "kody[bot]", Bot: true, Kind: "review comment", Body: "one more", At: clk.now()})
	c.pollSubscriptions(ctx, src)
	got := mustGet(t, c, tk.ID)
	assert.Equal(t, domain.StatusOpen, got.Status, "a listed bot resumes the ticket")
}

func writeRSAKey(t *testing.T) string {
	t.Helper()
	k, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	p := filepath.Join(t.TempDir(), "key.pem")
	testutil.WriteFile(t, p, pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(k)}), 0o600)
	return p
}

func (c *Controller) pollSubscriptions(ctx context.Context, src threads.Source) {
	c.tracker().PollSubscriptions(ctx, src)
}
