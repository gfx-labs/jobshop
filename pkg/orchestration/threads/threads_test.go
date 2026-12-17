package threads

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/apicall"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/integrations/issuetracker"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite/sqlitetest"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/testutil"
)

func lc(id, handle string) Comment {
	return Comment{Comment: github.Comment{Author: "ann (Ann Lee)"}, Linear: true, AuthorID: id, Handle: handle}
}

// TestLinearDeliveryAuthor: one author gets their displayName, a reply to
// a comment outside the fetched set links its URL.
func TestLinearDeliveryAuthor(t *testing.T) {
	t.Parallel()
	th := Thread{Linear: "ENG-5"}
	one := []Comment{lc("u1", "ann"), lc("u1", "ann")}
	assert.Equal(t, "linear:ann", DeliveryAuthor(th, one))
	two := append(slices.Clone(one), lc("u2", "ann"))
	assert.Equal(t, "linear:several", DeliveryAuthor(th, two), "same handle, different id")

	byID := map[string]linear.Comment{}
	assert.Equal(t, "in reply to https://linear.app/c/c0", replyLine(linear.Comment{ParentID: "c0", ParentURL: "https://linear.app/c/c0"}, byID))
	byID["c0"] = linear.Comment{Author: "Bob", Body: strings.Repeat("x", 130) + "\nmore"}
	assert.Equal(t, `in reply to Bob: "`+strings.Repeat("x", 120)+`..."`, replyLine(linear.Comment{ParentID: "c0"}, byID))
}

func TestKeyAndName(t *testing.T) {
	t.Parallel()
	gh := Thread{Repo: "acme/widget", Number: 7}
	lin := Thread{Linear: "ENG-5"}
	jira := Thread{Provider: "jira", Ref: "PROJ-9"}
	azdo := Thread{Provider: "azdo", Scope: "myorg/proj", Ref: "99"}

	assert.Equal(t, "github", gh.ProviderName())
	assert.Equal(t, "linear", lin.ProviderName())
	assert.Equal(t, "jira", jira.ProviderName())
	assert.Equal(t, "azdo", azdo.ProviderName())

	assert.Equal(t, "acme/widget#7", gh.Key())
	assert.Equal(t, "linear:ENG-5", lin.Key())
	assert.Equal(t, "jira:PROJ-9", jira.Key())
	assert.Equal(t, "azdo:myorg/proj#99", azdo.Key())

	assert.Equal(t, "GitHub acme/widget#7", gh.Name())
	assert.Equal(t, "Linear ENG-5", lin.Name())
	assert.Equal(t, "jira PROJ-9", jira.Name())
	assert.Equal(t, "azdo myorg/proj#99", azdo.Name())

	assert.Equal(t, GitHubAuthorPrefix, gh.AuthorPrefix())
	assert.Equal(t, LinearAuthorPrefix, lin.AuthorPrefix())
	assert.Equal(t, "jira:", jira.AuthorPrefix())
	assert.Equal(t, "azdo:", azdo.AuthorPrefix())

	ref, ok := gh.IssueRef()
	require.True(t, ok)
	assert.Equal(t, domain.IssueRef{Provider: "github", Scope: "acme/widget", Key: "7"}, ref)
	ref, ok = lin.IssueRef()
	require.True(t, ok)
	assert.Equal(t, domain.IssueRef{Provider: "linear", Key: "ENG-5"}, ref)
	ref, ok = azdo.IssueRef()
	require.True(t, ok)
	assert.Equal(t, domain.IssueRef{Provider: "azdo", Scope: "myorg/proj", Key: "99"}, ref)

	// Legacy JSON rows stay compact (no empty provider/scope/ref fields).
	raw, err := json.Marshal(lin)
	require.NoError(t, err)
	assert.NotContains(t, string(raw), `"provider"`)
	assert.NotContains(t, string(raw), `"scope"`)
	assert.NotContains(t, string(raw), `"ref"`)
}

func TestText(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 11, 8, 10, 0, 0, 0, time.UTC)
	cs := []Comment{{Comment: github.Comment{Author: "alice", Kind: "review", State: "CHANGES_REQUESTED", URL: "u", At: at, Body: "rename foo"}}}
	assert.Equal(t, "New on GitHub PR acme/widget#7:\n\n[2026-11-08T10:00:00Z] alice review (changes_requested) u\nrename foo\n",
		Text(Thread{Repo: "acme/widget", Number: 7, PR: true}, cs))
	long := []Comment{{Comment: github.Comment{Author: "a", Body: strings.Repeat("x", commentBodyMax+1)}}}
	assert.Contains(t, Text(Thread{Repo: "a/b", Number: 1}, long), " [truncated]")
}

func TestOwner(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 11, 8, 10, 0, 0, 0, time.UTC)
	closedOld := &Follower{T: domain.Ticket{ID: "a", Status: domain.StatusClosed, ClosedAt: now.Add(-2 * time.Hour)}}
	closedNew := &Follower{T: domain.Ticket{ID: "b", Status: domain.StatusClosed, ClosedAt: now.Add(-time.Hour)}}
	open := &Follower{T: domain.Ticket{ID: "c", Status: domain.StatusOpen}}
	work := &Follower{T: domain.Ticket{ID: "d", Status: domain.StatusInProgress}}
	assert.Equal(t, "b", Owner([]*Follower{closedOld, closedNew}).T.ID)
	assert.Equal(t, "c", Owner([]*Follower{closedNew, open}).T.ID)
	assert.Equal(t, "d", Owner([]*Follower{open, closedNew, work}).T.ID)
}

// The subscription lookup keeps old open work and the inclusive resume
// boundary, but does not materialize unrelated or expired tickets.
func TestFollowersResumeWindow(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	now := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)
	clock := now.Add(-48 * time.Hour)
	st, err := sqlite.Open(ctx, filepath.Join(t.TempDir(), "j.db"), sqlite.Options{Now: func() time.Time { return clock }})
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	create := func(n string, kind domain.Kind, fields json.RawMessage) domain.Ticket {
		t.Helper()
		meta := json.RawMessage(`{"subscribe":{"threads":[{"linear":"APP-` + n + `"}]}}`)
		ticket, err := store.Create(ctx, st, "admin", store.NewTicket{Project: "js", Kind: kind, Title: n, Meta: meta, Fields: fields})
		require.NoError(t, err)
		clock = clock.Add(time.Second)
		return ticket
	}
	open := create("1", domain.KindTask, nil)
	old := create("2", domain.KindTask, nil)
	boundary := create("3", domain.KindTask, nil)
	create("4", domain.KindMessage, json.RawMessage(`{"to":"admin","from":"controller"}`))
	clock = now.Add(-24*time.Hour - time.Nanosecond)
	_, err = store.Close(ctx, st, "admin", old.ID, nil, "done")
	require.NoError(t, err)
	clock = now.Add(-24 * time.Hour)
	_, err = store.Close(ctx, st, "admin", boundary.ID, nil, "done")
	require.NoError(t, err)
	e := New(followerStore{st: st})
	followers, _, order, err := e.Followers(ctx, 24*time.Hour, now)
	require.NoError(t, err)
	require.Len(t, followers, 2)
	assert.Equal(t, []string{open.ID, boundary.ID}, []string{followers[0].T.ID, followers[1].T.ID})
	assert.Equal(t, []string{"linear:APP-1", "linear:APP-3"}, order)
}

type followerStore struct {
	Host
	st store.Store
}

func (h followerStore) Store() store.Store { return h.st }

type linearThreadHost struct {
	Host
	cfg    *config.Config
	clk    *clock.Fake
	st     store.Store
	client *linear.Client
}

func (h *linearThreadHost) Config() *config.Config { return h.cfg }
func (h *linearThreadHost) Now() time.Time         { return h.clk.Now() }
func (h *linearThreadHost) Log() *slog.Logger      { return testutil.DiscardLog() }
func (h *linearThreadHost) Store() store.Store     { return h.st }
func (h *linearThreadHost) LinearDo(ctx context.Context, _ string, fn func(context.Context, *linear.Client) error) error {
	return fn(ctx, h.client)
}

// TestLinearCommentContext (#595) reads testdata/linear_comments.json: two
// users named "Ann Lee", a reply, an edit of an older comment and a bot.
// The allowlist matches by id and displayName, so the other Ann is not
// delivered; the mixed batch is authored "linear:several"; the reply
// quotes its parent; the header has title and state; the edit arrives
// once.
func TestLinearCommentContext(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	data, err := os.ReadFile(filepath.Join("testdata", "linear_comments.json"))
	require.NoError(t, err)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(data) }))
	t.Cleanup(srv.Close)

	st, clk := sqlitetest.Open(t)
	clk.Set(time.Date(2026, 11, 3, 8, 0, 0, 0, time.UTC))
	storetest.CreateTicket(t, st, store.NewTicket{
		Title: "work", Pool: "dev", Meta: json.RawMessage(`{"linear":{"issue":"ENG-5"}}`),
	})
	cfg := &config.Config{
		Identities: map[string]config.Identity{
			"lin": {Kind: config.IdentityLinear, Workspace: "acme", Teams: []string{"ENG"}},
		},
		Subscriptions: &config.Subscriptions{
			Authors: []string{"u-ann", "bob"},
			Bots:    []string{"b-ci"},
		},
	}
	e := New(&linearThreadHost{cfg: cfg, clk: clk, st: st, client: linear.New(srv.URL, apicall.Static("lin_api_x"))})
	src := e.LinearSource()

	var (
		gotTh  Thread
		polled []Comment
	)
	put := func(_ context.Context, th Thread, cm Comment) error {
		gotTh = th
		polled = append(polled, cm)
		return nil
	}
	assert.True(t, e.Poll(ctx, src, "", put))
	require.Len(t, polled, 5)

	clk.Advance(10 * time.Minute)
	assert.False(t, e.Poll(ctx, src, "", put), "nothing new: the edit is not sent again")
	assert.Len(t, polled, 5)

	var kept []Comment
	var bot Comment
	for _, cm := range polled {
		if !e.Ignored(cm) {
			kept = append(kept, cm)
			if cm.Bot {
				bot = cm
			}
		}
	}
	require.Len(t, kept, 4)
	assert.Equal(t, "linear:several", DeliveryAuthor(gotTh, kept))
	body := Text(gotTh, kept)
	assert.True(t, strings.HasPrefix(body, `New on Linear issue ENG-5 "Fix login" (In Progress):`), body)
	assert.Contains(t, body, "ann (Ann Lee) comment https://linear.app/acme/issue/ENG-5/fix-login#comment-c4\n"+`in reply to bob (Bob Ray): "Should the old login page stay?"`+"\nYes, keep")
	assert.Contains(t, body, "bob (Bob Ray) comment ")
	assert.Contains(t, body, "Deploy Bot comment ")
	assert.NotContains(t, body, "same name", "the other Ann Lee is not on authors")
	assert.Equal(t, 1, strings.Count(body, "ann (Ann Lee) comment (edited) "), body)
	assert.Contains(t, body, "also Firefox")

	// Without b-ci on subscriptions.bots, Deploy Bot is filtered out.
	require.True(t, bot.Bot)
	cfg.Subscriptions.Bots = nil
	assert.True(t, e.Ignored(bot), "unlisted bot is ignored")
}

type ghThreadHost struct {
	Host
	cl *github.Client
}

func (h ghThreadHost) GitHub(string) *github.Client { return h.cl }

func TestGHSourceUsesClient(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/repos/acme/widget/issues/7/comments", r.URL.Path)
		_, _ = w.Write([]byte(`[{"id":1,"user":{"login":"alice"},"body":"hello","html_url":"u/1","updated_at":"2026-11-03T08:01:00Z"}]`))
	}))
	t.Cleanup(srv.Close)
	e := New(ghThreadHost{cl: github.New(srv.URL, apicall.Static("tok"))})
	cs, err := e.DefaultSource().Comments(t.Context(), Thread{Repo: "acme/widget", Number: 7}, time.Date(2026, 11, 3, 8, 0, 0, 0, time.UTC))
	require.NoError(t, err)
	require.Len(t, cs, 1)
	assert.Equal(t, "alice", cs[0].Author)
	assert.Equal(t, "hello", cs[0].Body)
}

type fakeIssueTracker struct {
	name     string
	comments []issuetracker.Comment
	gotRefs  []domain.IssueRef
}

func (f *fakeIssueTracker) Name() string { return f.name }

func (f *fakeIssueTracker) GetIssue(context.Context, domain.IssueRef) (issuetracker.Issue, error) {
	return issuetracker.Issue{}, nil
}

func (f *fakeIssueTracker) ListIssues(context.Context, issuetracker.Query) ([]issuetracker.Issue, error) {
	return nil, nil
}

func (f *fakeIssueTracker) Comments(_ context.Context, ref domain.IssueRef, _ time.Time) ([]issuetracker.Comment, error) {
	f.gotRefs = append(f.gotRefs, ref)
	return f.comments, nil
}

// TestRegistryAndTrackerSource proves a custom issuetracker.Tracker
// plugged into threads.Registry via TrackerSource polls comments,
// detects edits, quotes replies, answers Replies.Reply, and formats
// Text and DeliveryAuthor without any Linear or GitHub code.
func TestRegistryAndTrackerSource(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	base := time.Date(2026, 12, 16, 9, 0, 0, 0, time.UTC)
	editedAt := base.Add(2 * time.Minute)
	botEditAt := base.Add(3 * time.Minute)

	tracker := &fakeIssueTracker{
		name: "jira",
		comments: []issuetracker.Comment{
			// Older comment edited after since: delivered once as "comment (edited)".
			{
				ID: "c1", Author: "Jane Doe", AuthorID: "u-jane", Handle: "jdoe", Name: "Jane Doe", Email: "jane@acme.test",
				Body: "Updated repro steps\nsecond line", URL: "https://jira.test/PROJ-9#c1",
				At: base.Add(-time.Hour), EditedAt: &editedAt,
				IssueTitle: "Fix checkout", IssueState: "In Review",
			},
			// Older bot comment edited after since: suppressed.
			{
				ID: "c-bot", Author: "CI Bot", AuthorID: "b-ci", Bot: true,
				Body: "status updated", URL: "https://jira.test/PROJ-9#c-bot",
				At: base.Add(-30 * time.Minute), EditedAt: &botEditAt,
				IssueTitle: "Fix checkout", IssueState: "In Review",
			},
			// New reply referencing c1 (present in batch -> quotes first line).
			{
				ID: "c2", ParentID: "c1", Author: "Sam Ray", AuthorID: "u-sam", Handle: "sray", Name: "Sam Ray",
				Body: "Confirmed locally.", URL: "https://jira.test/PROJ-9#c2",
				At:         base.Add(4 * time.Minute),
				IssueTitle: "Fix checkout", IssueState: "In Review",
			},
			// New reply referencing missing parent -> falls back to ParentURL.
			{
				ID: "c3", ParentID: "c0", ParentURL: "https://jira.test/PROJ-9#c0",
				Author: "Jane Doe", AuthorID: "u-jane", Handle: "jdoe", Name: "Jane Doe",
				Body: "Also check Safari.", URL: "https://jira.test/PROJ-9#c3",
				At:         base.Add(5 * time.Minute),
				IssueTitle: "Fix checkout", IssueState: "In Review",
			},
		},
	}

	reg := Registry{
		"jira": TrackerSource{Tracker: tracker},
	}

	// Unregistered provider returns a clear error.
	_, err := reg.Comments(ctx, Thread{Provider: "azdo", Ref: "42"}, base)
	require.ErrorContains(t, err, `no source registered for provider "azdo"`)

	st, clk := sqlitetest.Open(t)
	clk.Set(base)
	storetest.CreateTicket(t, st, store.NewTicket{
		Title: "checkout fix", Pool: "dev",
		Meta: json.RawMessage(`{"issue":{"provider":"jira","scope":"acme","key":"PROJ-9"}}`),
	})
	cfg := &config.Config{
		Subscriptions: &config.Subscriptions{
			Authors: []string{"u-jane", "sray"},
		},
	}
	e := New(&linearThreadHost{cfg: cfg, clk: clk, st: st})

	var (
		gotTh  Thread
		polled []Comment
	)
	put := func(_ context.Context, th Thread, cm Comment) error {
		gotTh = th
		polled = append(polled, cm)
		return nil
	}

	assert.True(t, e.Poll(ctx, reg, "", put))
	require.Len(t, polled, 3, "edited human comment plus two new replies; edited bot comment dropped")
	require.Equal(t, []domain.IssueRef{{Provider: "jira", Scope: "acme", Key: "PROJ-9"}}, tracker.gotRefs)
	assert.Equal(t, "jira:acme#PROJ-9", gotTh.Key())
	assert.Equal(t, "jira", gotTh.ProviderName())

	// Second poll after advancing clock sees nothing new (edit is not redelivered).
	clk.Advance(10 * time.Minute)
	assert.False(t, e.Poll(ctx, reg, "", put))
	assert.Len(t, polled, 3)

	// Filtering uses rich identity (AuthorID/Handle) on custom trackers too.
	for _, cm := range polled {
		assert.False(t, e.Ignored(cm), "allowed author %s should not be ignored", cm.Author)
		assert.Equal(t, "jira", cm.Provider)
		assert.False(t, cm.Linear)
	}

	// Single-author vs mixed-author DeliveryAuthor.
	assert.Equal(t, "jira:jdoe", DeliveryAuthor(gotTh, []Comment{polled[0], polled[2]}))
	assert.Equal(t, "jira:several", DeliveryAuthor(gotTh, polled))

	body := Text(gotTh, polled)
	assert.True(t, strings.HasPrefix(body, `New on jira issue acme#PROJ-9 "Fix checkout" (In Review):`), body)
	assert.Contains(t, body, "jdoe (Jane Doe) comment (edited) https://jira.test/PROJ-9#c1\nUpdated repro steps")
	assert.Contains(t, body, "sray (Sam Ray) comment https://jira.test/PROJ-9#c2\n"+`in reply to jdoe (Jane Doe): "Updated repro steps"`+"\nConfirmed locally.")
	assert.Contains(t, body, "jdoe (Jane Doe) comment https://jira.test/PROJ-9#c3\nin reply to https://jira.test/PROJ-9#c0\nAlso check Safari.")

	// thread.reply wait resolves through Registry + TrackerSource.
	ok, note, err := (Replies{E: e, Src: reg}).Reply(ctx, domain.WaitCond{
		Type: domain.WaitReply, Thread: "jira:acme#PROJ-9", From: "sray",
	}, base)
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Contains(t, note, "sray (Sam Ray) replied on jira:acme#PROJ-9")
}
