package github_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/integrations/apicall"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// renewing is a source whose token is refused until renewed.
type renewing struct {
	tok   string
	stale []string
}

func (r *renewing) Token(context.Context) (string, error) { return r.tok, nil }

func (r *renewing) Renew(_ context.Context, stale string) (string, error) {
	r.stale = append(r.stale, stale)
	r.tok = "fresh"
	return r.tok, nil
}

// One client renews a refused token once, follows Link pages on the API
// host, returns a 304 for an ETag, refuses a URL off the API and reports
// each token it sends to the caller's observer.
func TestClient(t *testing.T) {
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer fresh" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, `{"message":"Bad credentials"}`)
			return
		}
		switch {
		case r.Header.Get("If-None-Match") == `W/"1"`:
			w.WriteHeader(http.StatusNotModified)
		case r.URL.Query().Get("page") == "2":
			_, _ = io.WriteString(w, `[3]`)
		case r.URL.Path == "/repos/o/r/issues":
			w.Header().Set("ETag", `W/"1"`)
			w.Header().Set("Link", "<"+srv.URL+"/repos/o/r/issues?page=2>; rel=\"next\"")
			_, _ = io.WriteString(w, `[1,2]`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	src := &renewing{tok: "revoked"}
	cl := github.New(srv.URL, src)
	var sent []string
	ctx := apicall.WithObserver(t.Context(), apicall.Observer{Token: func(tok string) { sent = append(sent, tok) }})

	items, resp, err := cl.List(ctx, github.Request{Path: "/repos/o/r/issues"}, 5)
	require.NoError(t, err)
	assert.Len(t, items, 3)
	assert.Equal(t, `W/"1"`, resp.Header.Get("ETag"))
	assert.Equal(t, []string{"revoked"}, src.stale, "renewed once, naming the refused token")
	assert.Equal(t, []string{"revoked", "fresh", "fresh"}, sent)

	resp, err = cl.Do(ctx, github.Request{Path: "/repos/o/r/issues", ETag: `W/"1"`})
	require.NoError(t, err)
	assert.True(t, resp.NotModified())

	_, err = cl.Do(ctx, github.Request{Path: "/repos/o/r/missing"})
	assert.True(t, github.IsNotFound(err))

	_, err = cl.Do(ctx, github.Request{Path: "https://elsewhere.example/repos/o/r"})
	require.ErrorContains(t, err, "leaves the API")
}

// GraphQL turns a rate limit into a *StatusError that says when to retry,
// and tells it from a 403 for a permission.
func TestGraphQLStatusError(t *testing.T) {
	for name, tc := range map[string]struct {
		status  int
		header  map[string]string
		body    string
		limited bool
		retry   bool
	}{
		"429 with retry-after":    {429, map[string]string{"Retry-After": "60"}, `{"message":"slow down"}`, true, true},
		"403 primary limit":       {403, map[string]string{"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "4102444800"}, `{"message":"API rate limit exceeded"}`, true, true},
		"403 secondary limit":     {403, nil, `{"message":"You have exceeded a secondary rate limit"}`, true, false},
		"403 permission":          {403, nil, `{"message":"Resource not accessible by integration"}`, false, false},
		"200 graphql rate limit":  {200, nil, `{"errors":[{"type":"RATE_LIMITED","message":"API rate limit exceeded"}]}`, true, false},
		"502 without a json body": {502, nil, `<html>`, false, false},
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				for k, v := range tc.header {
					w.Header().Set(k, v)
				}
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer srv.Close()
			err := github.New(srv.URL, apicall.Static("t")).GraphQL(t.Context(), `query{viewer{login}}`, nil, &struct{}{})
			var se *github.StatusError
			require.ErrorAs(t, err, &se)
			assert.Equal(t, tc.limited, se.RateLimited())
			assert.Equal(t, tc.retry, !se.RetryAt.IsZero())
		})
	}
}

func TestNewestRun(t *testing.T) {
	t.Parallel()
	rs := []github.WorkflowRun{
		{ID: 1, Name: "CI", Path: ".github/workflows/ci.yml"},
		{ID: 3, Name: "CI", Path: ".github/workflows/ci.yml"},
		{ID: 9, Name: "release", Path: ".github/workflows/release.yml"},
	}
	for _, want := range []string{"ci", "CI", "ci.yml", ".github/workflows/ci.yml"} {
		r, ok := github.NewestRun(rs, want)
		assert.True(t, ok, want)
		assert.Equal(t, int64(3), r.ID, want)
	}
	_, ok := github.NewestRun(rs, "lint")
	assert.False(t, ok)
}

func TestNeedsRebase(t *testing.T) {
	t.Parallel()
	for state, want := range map[string][2]bool{
		"dirty": {true, true}, "BEHIND": {true, true}, "clean": {false, true},
		"blocked": {false, true}, "unknown": {false, false}, "": {false, false},
	} {
		needs, known := github.NeedsRebase(state)
		assert.Equal(t, want, [2]bool{needs, known}, state)
	}
}

func TestPRRefs(t *testing.T) {
	t.Parallel()
	got := github.PRRefs("PR https://github.com/a/b/pull/12 head x, again https://github.com/c/d.e/pull/3")
	assert.Equal(t, []github.Thread{{Repo: "a/b", Number: 12, PR: true}, {Repo: "c/d.e", Number: 3, PR: true}}, got)
	assert.Empty(t, github.PRRefs("https://github.com/a/b/issues/12"))
}

func TestRefNumber(t *testing.T) {
	t.Parallel()
	assert.Equal(t, 7, github.RefNumber(float64(7)))
	assert.Equal(t, 7, github.RefNumber("7"))
	assert.Equal(t, 7, github.RefNumber("#7"))
	assert.Equal(t, 0, github.RefNumber(nil))
	assert.Equal(t, 0, github.RefNumber("x"))
}

func TestCheckBucket(t *testing.T) {
	t.Parallel()
	for _, c := range [][3]string{
		{"queued", "", "pending"},
		{"completed", "success", "pass"},
		{"completed", "neutral", "pass"},
		{"completed", "skipped", "skipping"},
		{"completed", "cancelled", "cancel"},
		{"completed", "failure", "fail"},
	} {
		assert.Equal(t, c[2], github.CheckBucket(c[0], c[1]), c[:2])
	}
}

type fakePulls struct {
	prs     map[int]github.Pull
	commits map[string][]int
}

func (f fakePulls) PullRequest(_ context.Context, _ string, n int) (github.Pull, error) {
	pr, ok := f.prs[n]
	if !ok {
		return github.Pull{}, fmt.Errorf("no PR %d", n)
	}
	return pr, nil
}

func (f fakePulls) CommitPulls(_ context.Context, _, sha string) ([]int, error) {
	return f.commits[sha], nil
}

func TestPullReads(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/o/r/pulls/7":
			_, _ = io.WriteString(w, `{"number":7,"title":"t","merged":true,"merge_commit_sha":"abc","mergeable_state":"dirty","html_url":"u"}`)
		case "/repos/o/r/commits/abc/pulls":
			_, _ = io.WriteString(w, `[{"number":7},{"number":9}]`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	cl := github.New(srv.URL, apicall.Static("tok"))

	pr, err := cl.PullRequest(t.Context(), "o/r", 7)
	require.NoError(t, err)
	assert.Equal(t, github.Pull{Number: 7, Title: "t", Merged: true, MergeCommitSHA: "abc", MergeableState: "dirty", HTMLURL: "u"}, pr)

	nums, err := cl.CommitPulls(t.Context(), "o/r", "abc")
	require.NoError(t, err)
	assert.Equal(t, []int{7, 9}, nums)

	_, err = cl.PullRequest(t.Context(), "o/r", 8)
	assert.True(t, github.IsNotFound(err))
}

func TestIsRevert(t *testing.T) {
	t.Parallel()
	assert.True(t, github.IsRevert(github.Pull{Title: `Revert "x"`}))
	assert.True(t, github.IsRevert(github.Pull{Body: "This reverts commit abcdef1."}))
	assert.True(t, github.IsRevert(github.Pull{Body: "Reverts o/r#4"}))
	assert.False(t, github.IsRevert(github.Pull{Title: "fix", Body: "plain"}))
}

func TestRevertedPRByNumber(t *testing.T) {
	t.Parallel()
	const repo = "gfx-labs/jobshop"
	src := fakePulls{prs: map[int]github.Pull{
		5: {Number: 5, Merged: true, MergeCommitSHA: "x"},
		6: {Number: 6, Merged: false},
	}}
	got, err := github.RevertedPR(t.Context(), src, repo, github.Pull{Number: 9, Body: "Reverts gfx-labs/jobshop#5"})
	require.NoError(t, err)
	assert.Equal(t, 5, got.Number)
	got, err = github.RevertedPR(t.Context(), src, repo, github.Pull{Number: 9, Body: "Reverts #6"})
	require.NoError(t, err)
	assert.Zero(t, got.Number, "an unmerged PR was not reverted")
	got, err = github.RevertedPR(t.Context(), src, repo, github.Pull{Number: 9, Body: "Reverts other/repo#5"})
	require.NoError(t, err)
	assert.Zero(t, got.Number, "another repo's PR")
}

func TestRevertedPRByCommit(t *testing.T) {
	t.Parallel()
	src := fakePulls{
		prs: map[int]github.Pull{
			3: {Number: 3, Merged: true, MergeCommitSHA: "AAAA1111bbbb"},
			9: {Number: 9, Merged: true, MergeCommitSHA: "other"},
		},
		commits: map[string][]int{"aaaa111": {9, 3}},
	}
	got, err := github.RevertedPR(t.Context(), src, "o/r", github.Pull{Number: 9, Body: "This reverts commit AAAA111."})
	require.NoError(t, err)
	assert.Equal(t, 3, got.Number, "skips the reverting PR and matches the merge commit prefix")
}

func TestNamesIssue(t *testing.T) {
	t.Parallel()
	gh := github.IssueRef{Repo: "gfx-labs/jobshop", Number: 1251}
	lin := github.IssueRef{Key: "JOB-219"}
	for _, tc := range []struct {
		name string
		p    github.PullSummary
		ref  github.IssueRef
		want bool
	}{
		{"title suffix", github.PullSummary{Number: 5, Title: "fix: x (#1251)"}, gh, true},
		{"branch", github.PullSummary{Number: 5, Head: "issue-1251"}, gh, true},
		{"branch slug", github.PullSummary{Number: 5, Head: "issue-1251-recall"}, gh, true},
		{"branch of a longer number", github.PullSummary{Number: 5, Head: "issue-12510"}, gh, false},
		{"closes", github.PullSummary{Number: 5, Body: "Closes #1251. More."}, gh, true},
		{"fixes qualified", github.PullSummary{Number: 5, Body: "fixes gfx-labs/jobshop#1251"}, gh, true},
		{"part of", github.PullSummary{Number: 5, Body: "Part of #1251"}, gh, true},
		{"longer number", github.PullSummary{Number: 5, Body: "Closes #12510"}, gh, false},
		{"plain mention", github.PullSummary{Number: 5, Body: "see #1251"}, gh, false},
		{"other repo", github.PullSummary{Number: 5, Body: "Closes other/repo#1251"}, gh, false},
		{"linear title", github.PullSummary{Number: 5, Title: "feat: x (JOB-219)"}, lin, true},
		{"linear branch lower case", github.PullSummary{Number: 5, Head: "issue-job-219"}, lin, true},
		{"linear longer key", github.PullSummary{Number: 5, Title: "x (JOB-2190)", Head: "issue-JOB-2191"}, lin, false},
		{"linear body only", github.PullSummary{Number: 5, Body: "Fixes JOB-219"}, lin, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if got := github.NamesIssue(tc.p, tc.ref); got != tc.want {
				t.Fatalf("NamesIssue = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestListPulls(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/repos/o/r/pulls" || r.URL.Query().Get("state") != "all" {
			http.NotFound(w, r)
			return
		}
		_, _ = io.WriteString(w, `[
			{"number":3,"title":"a (#1)","body":"Closes #1","html_url":"u3","state":"open","merged_at":null,"head":{"ref":"issue-1"},"user":{"login":"bot"}},
			{"number":2,"title":"b","html_url":"u2","state":"closed","merged_at":"2026-11-01T00:00:00Z","head":{"ref":"x"},"user":{"login":"me"}}]`)
	}))
	defer srv.Close()
	cl := github.New(srv.URL, apicall.Static("tok"))

	got, err := cl.ListPulls(t.Context(), "o/r")
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.True(t, got[0].Open)
	assert.False(t, got[0].Merged)
	assert.Equal(t, "issue-1", got[0].Head)
	assert.False(t, got[1].Open)
	assert.True(t, got[1].Merged)
}

func TestParseRecordedResponses(t *testing.T) {
	t.Parallel()
	const (
		recPR      = `{"number":5,"state":"open","merged":false,"head":{"sha":"aaaa1111bbbb","ref":"issue-5"}}`
		recReviews = `[[{"id":1,"user":{"login":"bob"},"state":"APPROVED","commit_id":"0000old","submitted_at":"2026-11-03T08:01:00Z"},
{"id":2,"user":{"login":"bob"},"state":"APPROVED","commit_id":"aaaa1111bbbb","submitted_at":"2026-11-03T08:05:00Z"}]]`
		recChecks       = `[{"name":"build","bucket":"pass"},{"name":"lint","bucket":"pending"}]`
		recCheckRuns    = `{"total_count":2,"check_runs":[{"name":"build","status":"completed","conclusion":"success"},{"name":"nix","status":"completed","conclusion":"failure"}]}`
		recWorkflowRuns = `{"total_count":2,"workflow_runs":[{"id":42172458357,"name":"ci","path":".github/workflows/ci.yml","status":"queued","conclusion":null,"event":"push"},{"id":42172458351,"name":"release","path":".github/workflows/release.yml","status":"completed","conclusion":"success","event":"push"}]}`
	)
	pr, err := github.ParsePR([]byte(recPR))
	require.NoError(t, err)
	assert.Equal(t, github.PRInfo{Head: "aaaa1111bbbb", State: "open"}, pr)
	rs, err := github.ParseReviews([]byte(recReviews))
	require.NoError(t, err)
	require.Len(t, rs, 2)
	assert.Equal(t, github.Review{Login: "bob", State: "APPROVED", Commit: "aaaa1111bbbb", At: time.Date(2026, 11, 3, 8, 5, 0, 0, time.UTC)}, rs[1])
	cs, err := github.ParsePRChecks([]byte(recChecks))
	require.NoError(t, err)
	assert.Equal(t, []github.Check{{Name: "build", Bucket: "pass"}, {Name: "lint", Bucket: "pending"}}, cs)
	cs, err = github.ParseCheckRuns([]byte(recCheckRuns))
	require.NoError(t, err)
	assert.Equal(t, []github.Check{{Name: "build", Bucket: "pass"}, {Name: "nix", Bucket: "fail"}}, cs)
	runs, err := github.ParseRunList([]byte(recWorkflowRuns))
	require.NoError(t, err)
	assert.Equal(t, []github.WorkflowRun{
		{ID: 42172458357, Name: "ci", Path: ".github/workflows/ci.yml", Status: "queued"},
		{ID: 42172458351, Name: "release", Path: ".github/workflows/release.yml", Status: "completed", Conclusion: "success"},
	}, runs)
}
