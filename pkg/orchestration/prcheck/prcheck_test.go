package prcheck_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/knowledge"
	"github.com/gfx-labs/jobshop/pkg/orchestration/prcheck"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite/sqlitetest"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakePullSource struct {
	prs     map[int]github.Pull
	commits map[string][]int
	pulls   []github.PullSummary
	err     error
}

func (f *fakePullSource) PullRequest(_ context.Context, _ string, n int) (github.Pull, error) {
	if f.err != nil {
		return github.Pull{}, f.err
	}
	pr, ok := f.prs[n]
	if !ok {
		return github.Pull{}, fmt.Errorf("no PR %d", n)
	}
	return pr, nil
}

func (f *fakePullSource) CommitPulls(_ context.Context, _, sha string) ([]int, error) {
	return f.commits[sha], nil
}

func (f *fakePullSource) ListPulls(context.Context, string) ([]github.PullSummary, error) {
	return f.pulls, f.err
}

func TestRepoBackfill(t *testing.T) {
	t.Parallel()
	st, _ := sqlitetest.Open(t)
	ctx := t.Context()

	run := storetest.CreateTicket(t, st, store.NewTicket{
		Kind: domain.KindRun, Title: "r",
		Fields: json.RawMessage(`{"workflow":"work","state":"running"}`), Meta: json.RawMessage(`{"github":{"issue":7}}`),
	})
	step := storetest.CreateTicket(t, st, store.NewTicket{
		Kind: domain.KindStep, Title: "s", Pool: "dev", ParentID: run.ID,
		Fields: json.RawMessage(`{"run":"` + run.ID + `","step":"a","index":0}`), Meta: json.RawMessage(`{"github":{"issue":7}}`),
	})
	esc := storetest.CreateTicket(t, st, store.NewTicket{
		Title: "e",
		Meta:  json.RawMessage(`{"github":{"issue":7},"run":{"id":"` + run.ID + `","workflow":"work","escalation":"x"}}`),
	})
	gone := storetest.CreateTicket(t, st, store.NewTicket{
		Kind: domain.KindRun, Title: "g",
		Fields: json.RawMessage(`{"workflow":"removed","state":"running"}`), Meta: json.RawMessage(`{"github":{"issue":8}}`),
	})
	cfg := &config.Config{Workflows: map[string]config.Workflow{"work": {Repo: "acme/widget"}}}

	updates, err := prcheck.RepoBackfill(ctx, st, cfg, run)
	require.NoError(t, err)
	require.Len(t, updates, 3)
	for _, u := range updates {
		_, err = st.Update(ctx, "controller", u.ID, store.Update{Meta: u.Meta, IfRevision: u.Revision})
		require.NoError(t, err)
	}

	// Second pass finds nothing to update; unknown workflow is ignored.
	updatedRun := storetest.Get(t, st, run.ID)
	again, err := prcheck.RepoBackfill(ctx, st, cfg, updatedRun)
	require.NoError(t, err)
	assert.Empty(t, again)
	none, err := prcheck.RepoBackfill(ctx, st, cfg, gone)
	require.NoError(t, err)
	assert.Empty(t, none)

	assert.JSONEq(t, `{"github":{"repo":"acme/widget","issue":7}}`, string(updatedRun.Meta))
	assert.JSONEq(t, `{"github":{"repo":"acme/widget","issue":7}}`, string(storetest.Get(t, st, step.ID).Meta))
	assert.JSONEq(t, `{"github":{"repo":"acme/widget","issue":7},"run":{"id":"`+run.ID+`","workflow":"work","escalation":"x"}}`, string(storetest.Get(t, st, esc.ID).Meta))
}

func TestRebaseResolution(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		src     github.PullSource
		wantRes string
		wantWhy bool
	}{
		{"dirty", &fakePullSource{prs: map[int]github.Pull{300: {Number: 300, MergeableState: "dirty"}}}, domain.ResolutionRebase, false},
		{"behind", &fakePullSource{prs: map[int]github.Pull{300: {Number: 300, MergeableState: "behind"}}}, domain.ResolutionRebase, false},
		{"clean", &fakePullSource{prs: map[int]github.Pull{300: {Number: 300, MergeableState: "clean"}}}, "failed", true},
		{"read error", &fakePullSource{}, domain.ResolutionRebase, false},
		{"unknown", &fakePullSource{prs: map[int]github.Pull{300: {Number: 300, MergeableState: "unknown"}}}, domain.ResolutionRebase, false},
		{"nil source", nil, domain.ResolutionRebase, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st, _ := sqlitetest.Open(t)
			run := storetest.CreateRun(t, st, "pr-work", domain.RunRunning, nil)
			impl := storetest.CreateStep(t, st, run.ID, "implement", "dev", 0)
			review := storetest.CreateStep(t, st, run.ID, "review-merge", "dev", 1)
			storetest.AddComment(t, st, "s1", impl.ID, "PR https://github.com/gfx-labs/jobshop/pull/300 head abc")

			res, why := prcheck.RebaseResolution(t.Context(), st, tc.src, testutil.DiscardLog(), review)
			assert.Equal(t, tc.wantRes, res)
			assert.Equal(t, tc.wantWhy, strings.HasPrefix(why, "close -r rebase counted as failed"))
		})
	}
}

func TestRevert(t *testing.T) {
	t.Parallel()
	st, _ := sqlitetest.Open(t)
	ctx := t.Context()
	const repo = "gfx-labs/jobshop"

	run := storetest.CreateTicket(t, st, store.NewTicket{
		Kind: domain.KindRun, Title: "run", Fields: json.RawMessage(`{"workflow":"pr-work","state":"done"}`),
		Meta: json.RawMessage(`{"github":{"repo":"gfx-labs/jobshop","issue":265}}`),
	})
	step := storetest.CreateStep(t, st, run.ID, "implement", "dev", 0)
	storetest.AddComment(t, st, "s1", step.ID, "PR https://github.com/gfx-labs/jobshop/pull/268 head abc")

	src := &fakePullSource{
		prs: map[int]github.Pull{
			268: {Number: 268, Title: "recall (#265)", Merged: true, MergeCommitSHA: "aaaa1111bbbb"},
			270: {Number: 270, Title: "other fix", Body: "plain change", Merged: true, MergeCommitSHA: "cccc"},
			271: {Number: 271, Title: `Revert "recall (#265)"`, Body: "This reverts commit aaaa1111bbbb.\n\nbroke deploy", Merged: true, HTMLURL: "https://github.com/gfx-labs/jobshop/pull/271"},
			280: {Number: 280, Title: "manual", Merged: true, MergeCommitSHA: "dddd"},
			281: {Number: 281, Title: `Revert "manual"`, Body: "Reverts gfx-labs/jobshop#280", Merged: true},
		},
		commits: map[string][]int{"aaaa1111bbbb": {268}},
	}

	// Non-revert and revert of a non-jobshop PR produce nothing.
	for _, n := range []int{270, 281} {
		cor, err := prcheck.Revert(ctx, st, src, repo, n)
		require.NoError(t, err)
		assert.Nil(t, cor)
	}

	cor, err := prcheck.Revert(ctx, st, src, repo, 271)
	require.NoError(t, err)
	require.NotNil(t, cor)
	assert.Equal(t, run.ID, cor.Run.ID)
	assert.Contains(t, cor.Summary, "PR #268 for issue #265")
	assert.Contains(t, cor.Summary, "reverted by PR #271")
	assert.Contains(t, cor.Fix, "broke deploy")

	// Once recorded, seeing the same revert PR again returns nil.
	_, err = knowledge.AddLearning(ctx, st, domain.Learning{
		Kind: domain.LearningCorrection, Source: domain.LearningSourceController, Ticket: run.ID, Summary: cor.Summary, Fix: cor.Fix,
	}, "controller")
	require.NoError(t, err)
	dup, err := prcheck.Revert(ctx, st, src, repo, 271)
	require.NoError(t, err)
	assert.Nil(t, dup)
}

func TestImplementIssueAndExisting(t *testing.T) {
	t.Parallel()
	const ghMeta = `{"github":{"repo":"gfx-labs/jobshop","issue":1251}}`
	other := github.PullSummary{Number: 1252, Title: "fix: the thing (#1251)", URL: "https://github.com/gfx-labs/jobshop/pull/1252", Head: "issue-1251", Open: true}

	for _, tc := range []struct {
		name     string
		pulls    []github.PullSummary
		meta     string
		workflow string
		first    string
		contains []string
	}{
		{
			name: "open PR from another session", pulls: []github.PullSummary{other}, meta: ghMeta, workflow: "pr-work",
			first:    "Open PR from another session already names #1251",
			contains: []string{"- open #1252: fix: the thing (#1251) https://github.com/gfx-labs/jobshop/pull/1252"},
		},
		{
			name: "none", pulls: []github.PullSummary{{Number: 9, Title: "unrelated (#12)", Open: true}}, meta: ghMeta, workflow: "pr-work",
			first: "Existing PR check: no open or merged PR in gfx-labs/jobshop names #1251.",
		},
		{
			name: "merged only", meta: ghMeta, workflow: "pr-work",
			pulls: []github.PullSummary{{Number: 1250, Title: "x", Body: "Fixes #1251.", Merged: true}},
			first: "Existing PRs name #1251 (none open from another session).", contains: []string{"- merged #1250: x"},
		},
		{
			name: "closed unmerged skipped", meta: ghMeta, workflow: "pr-work",
			pulls: []github.PullSummary{{Number: 1249, Title: "x (#1251)"}},
			first: "Existing PR check: no open or merged PR",
		},
		{
			name: "linear key in branch", workflow: "pr-work-linear",
			meta:  `{"github":{"repo":"gfx-labs/jobshop"},"linear":{"workspace":"gfx-labs","issue":"JOB-219"}}`,
			pulls: []github.PullSummary{{Number: 1300, Title: "other", Head: "issue-JOB-219", Open: true}, {Number: 1301, Title: "fix (JOB-2190)", Open: true}},
			first: "Open PR from another session already names JOB-219", contains: []string{"#1300"},
		},
		{
			name: "prefixed workflow", pulls: []github.PullSummary{other}, meta: ghMeta, workflow: "gfx-pr-work",
			first: "Open PR from another session already names #1251",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			st, _ := sqlitetest.Open(t)
			run := storetest.CreateTicket(t, st, store.NewTicket{
				Kind: domain.KindRun, Title: "run", Fields: json.RawMessage(`{"workflow":"` + tc.workflow + `","state":"running"}`),
				Meta: json.RawMessage(tc.meta),
			})
			step := storetest.CreateStep(t, st, run.ID, "implement", "dev", 0)

			gotRun, ref, ok := prcheck.ImplementIssue(t.Context(), st, step)
			require.True(t, ok)
			assert.Equal(t, run.ID, gotRun.ID)

			text, err := prcheck.Existing(t.Context(), st, &fakePullSource{pulls: tc.pulls}, gotRun, ref, true)
			require.NoError(t, err)
			assert.True(t, strings.HasPrefix(text, tc.first), text)
			for _, s := range tc.contains {
				assert.Contains(t, text, s)
			}
		})
	}

	t.Run("non-implement or non-pr-work ignored and own PR filtered at record time", func(t *testing.T) {
		t.Parallel()
		st, _ := sqlitetest.Open(t)
		run := storetest.CreateTicket(t, st, store.NewTicket{
			Kind: domain.KindRun, Title: "run", Fields: json.RawMessage(`{"workflow":"pr-work","state":"running"}`), Meta: json.RawMessage(ghMeta),
		})
		route := storetest.CreateStep(t, st, run.ID, "route", "dev", 0)
		_, _, ok := prcheck.ImplementIssue(t.Context(), st, route)
		assert.False(t, ok)

		otherRun := storetest.CreateTicket(t, st, store.NewTicket{
			Kind: domain.KindRun, Title: "run", Fields: json.RawMessage(`{"workflow":"ci-repair","state":"running"}`), Meta: json.RawMessage(ghMeta),
		})
		otherImpl := storetest.CreateStep(t, st, otherRun.ID, "implement", "dev", 0)
		_, _, ok = prcheck.ImplementIssue(t.Context(), st, otherImpl)
		assert.False(t, ok)

		impl := storetest.CreateStep(t, st, run.ID, "implement", "dev", 1)
		storetest.AddComment(t, st, "s1", impl.ID, "PR https://github.com/gfx-labs/jobshop/pull/1260")
		mine := github.PullSummary{Number: 1260, Title: "mine (#1251)", Open: true}
		gotRun, ref, ok := prcheck.ImplementIssue(t.Context(), st, impl)
		require.True(t, ok)

		text, err := prcheck.Existing(t.Context(), st, &fakePullSource{pulls: []github.PullSummary{mine}}, gotRun, ref, false)
		require.NoError(t, err)
		assert.Empty(t, text, "own PR only produces no notice at PR record time")

		_, err = prcheck.Existing(t.Context(), st, &fakePullSource{err: errors.New("rate limited")}, gotRun, ref, true)
		require.ErrorContains(t, err, "rate limited")
	})
}
