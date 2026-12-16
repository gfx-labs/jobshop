package tracker_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/orchestration/activity"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
)

type fakePulls struct {
	*fakeActivity
	prs     map[int]github.Pull
	commits map[string][]int
	pulls   []github.PullSummary
	err     error
	calls   int
}

func (f *fakePulls) ListPulls(context.Context, string) ([]github.PullSummary, error) {
	f.calls++
	return f.pulls, f.err
}

func (f *fakePulls) PullRequest(_ context.Context, _ string, n int) (github.Pull, error) {
	if f.err != nil {
		return github.Pull{}, f.err
	}
	pr, ok := f.prs[n]
	if !ok {
		return github.Pull{}, fmt.Errorf("no PR %d", n)
	}
	return pr, nil
}

func (f *fakePulls) CommitPulls(_ context.Context, _, sha string) ([]int, error) {
	return f.commits[sha], nil
}

var (
	_ activity.Source   = (*fakePulls)(nil)
	_ github.PullSource = (*fakePulls)(nil)
	_ github.PullLister = (*fakePulls)(nil)
)

func controllerComments(t *testing.T, st store.Store, id string) []string {
	t.Helper()
	var out []string
	for _, cm := range storetest.Comments(t, st, id) {
		if cm.Author == "controller" {
			out = append(out, cm.Body)
		}
	}
	return out
}

func TestRebaseResolution(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		noSource bool
		prs      map[int]github.Pull
		wantRes  string
		wantWhy  bool
	}{
		{"dirty", false, map[int]github.Pull{300: {Number: 300, MergeableState: "dirty"}}, domain.ResolutionRebase, false},
		{"behind", false, map[int]github.Pull{300: {Number: 300, MergeableState: "behind"}}, domain.ResolutionRebase, false},
		{"clean", false, map[int]github.Pull{300: {Number: 300, MergeableState: "clean"}}, "failed", true},
		{"read error", false, nil, domain.ResolutionRebase, false},
		{"unknown", false, map[int]github.Pull{300: {Number: 300, MergeableState: "unknown"}}, domain.ResolutionRebase, false},
		{"nil source", true, nil, domain.ResolutionRebase, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			h, fa := newActivityHarness(t)
			if tc.noSource {
				h.activitySrc = fa
			} else {
				h.activitySrc = &fakePulls{fakeActivity: fa, prs: tc.prs}
			}
			run := storetest.CreateRun(t, h.st, "pr-work", domain.RunRunning, nil)
			impl := storetest.CreateStep(t, h.st, run.ID, "implement", "dev", 0)
			review := storetest.CreateStep(t, h.st, run.ID, "review-merge", "dev", 1)
			storetest.AddComment(t, h.st, "s1", impl.ID, "PR https://github.com/gfx-labs/jobshop/pull/300 head abc")

			res, why := h.svc.RebaseResolution(t.Context(), review)
			assert.Equal(t, tc.wantRes, res)
			assert.Equal(t, tc.wantWhy, strings.HasPrefix(why, "close -r rebase counted as failed"))
		})
	}
}

func TestExistingPRs(t *testing.T) {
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
			h, fa := newActivityHarness(t)
			h.activitySrc = &fakePulls{fakeActivity: fa, pulls: tc.pulls}
			run := storetest.CreateTicket(t, h.st, store.NewTicket{
				Kind: domain.KindRun, Title: "run", Fields: json.RawMessage(`{"workflow":"` + tc.workflow + `","state":"running"}`),
				Meta: json.RawMessage(tc.meta),
			})
			step := storetest.CreateStep(t, h.st, run.ID, "implement", "dev", 0)

			h.svc.NoteExistingPRs(t.Context(), step, true)
			got := controllerComments(t, h.st, step.ID)
			require.Len(t, got, 1)
			assert.True(t, strings.HasPrefix(got[0], tc.first), got[0])
			for _, s := range tc.contains {
				assert.Contains(t, got[0], s)
			}
		})
	}

	t.Run("non-implement, non-pr-work, own PR and read error ignored", func(t *testing.T) {
		t.Parallel()
		h, fa := newActivityHarness(t)
		src := &fakePulls{fakeActivity: fa}
		h.activitySrc = src
		run := storetest.CreateTicket(t, h.st, store.NewTicket{
			Kind: domain.KindRun, Title: "run", Fields: json.RawMessage(`{"workflow":"pr-work","state":"running"}`), Meta: json.RawMessage(ghMeta),
		})
		route := storetest.CreateStep(t, h.st, run.ID, "route", "dev", 0)
		h.svc.NoteExistingPRs(t.Context(), route, true)
		assert.Empty(t, controllerComments(t, h.st, route.ID))
		assert.Zero(t, src.calls)

		otherRun := storetest.CreateTicket(t, h.st, store.NewTicket{
			Kind: domain.KindRun, Title: "run", Fields: json.RawMessage(`{"workflow":"ci-repair","state":"running"}`), Meta: json.RawMessage(ghMeta),
		})
		otherImpl := storetest.CreateStep(t, h.st, otherRun.ID, "implement", "dev", 0)
		h.svc.NoteExistingPRs(t.Context(), otherImpl, true)
		assert.Empty(t, controllerComments(t, h.st, otherImpl.ID))
		assert.Zero(t, src.calls)

		impl := storetest.CreateStep(t, h.st, run.ID, "implement", "dev", 1)
		storetest.AddComment(t, h.st, "s1", impl.ID, "PR https://github.com/gfx-labs/jobshop/pull/1260")
		src.pulls = []github.PullSummary{{Number: 1260, Title: "mine (#1251)", Open: true}}
		h.svc.NoteExistingPRs(t.Context(), impl, false)
		assert.Equal(t, 1, src.calls)
		assert.Empty(t, controllerComments(t, h.st, impl.ID), "own PR only produces no notice at PR record time")

		src.err = errors.New("rate limited")
		h.svc.NoteExistingPRs(t.Context(), impl, true)
		assert.Equal(t, 2, src.calls)
		assert.Empty(t, controllerComments(t, h.st, impl.ID), "GitHub error is logged and skipped")
	})
}

func TestExistingPRsAtPRRecord(t *testing.T) {
	t.Parallel()
	h, fa := newActivityHarness(t)
	ctx := t.Context()
	mine := github.PullSummary{Number: 1260, Title: "mine (#1251)", URL: "https://github.com/gfx-labs/jobshop/pull/1260", Open: true}
	src := &fakePulls{fakeActivity: fa, pulls: []github.PullSummary{mine}}
	h.activitySrc = src

	run := storetest.CreateTicket(t, h.st, store.NewTicket{
		Kind: domain.KindRun, Title: "run",
		Fields: json.RawMessage(`{"workflow":"pr-work","state":"running"}`),
		Meta:   json.RawMessage(`{"github":{"repo":"gfx-labs/jobshop","issue":1251}}`),
	})
	step := storetest.CreateTicket(t, h.st, store.NewTicket{
		Kind: domain.KindStep, Title: "implement", ParentID: run.ID, Pool: "dev",
		Fields: json.RawMessage(`{"step":"implement","run":"` + run.ID + `"}`),
	})

	h.svc.NoteExistingPRs(ctx, step, true)
	got := controllerComments(t, h.st, step.ID)
	require.Len(t, got, 1, "the claim found a PR already: it is another session's")
	assert.True(t, strings.HasPrefix(got[0], "Open PR from another session"))

	// The step records its own PR; the only PR that names the issue is now its own.
	const prBody = "PR https://github.com/gfx-labs/jobshop/pull/1260"
	storetest.AddComment(t, h.st, "s1", step.ID, prBody)
	h.svc.NotePRRecorded(ctx, step, prBody)
	assert.Len(t, controllerComments(t, h.st, step.ID), 1, "own PR only: nothing new at the PR record")

	// Another session's PR appears before the push is recorded.
	rival := github.PullSummary{Number: 1261, Title: "rival (#1251)", URL: "https://github.com/gfx-labs/jobshop/pull/1261", Head: "issue-1251-b", Open: true}
	src.pulls = []github.PullSummary{mine, rival}
	calls := src.calls
	storetest.AddComment(t, h.st, "s1", step.ID, "no PR link here")
	h.svc.NotePRRecorded(ctx, step, "no PR link here")
	assert.Equal(t, calls, src.calls, "a comment without a PR link does not read GitHub")
	assert.Len(t, controllerComments(t, h.st, step.ID), 1)

	const headBody = "PR https://github.com/gfx-labs/jobshop/pull/1260 head abc"
	storetest.AddComment(t, h.st, "s1", step.ID, headBody)
	h.svc.NotePRRecorded(ctx, step, headBody)
	assert.Equal(t, calls+1, src.calls)
	got = controllerComments(t, h.st, step.ID)
	require.Len(t, got, 2)
	assert.True(t, strings.HasPrefix(got[1], "Open PR from another session already names #1251"), got[1])
	assert.Contains(t, got[1], "- open #1260 (this run)")
	assert.Contains(t, got[1], "- open #1261:")

	// A follow-up check with an unchanged answer adds nothing (commentOnce dedup).
	h.svc.NoteExistingPRs(ctx, step, false)
	assert.Len(t, controllerComments(t, h.st, step.ID), 2)
}
