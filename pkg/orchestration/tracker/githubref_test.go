package tracker_test

import (
	"context"
	"encoding/json"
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
	pulls []github.PullSummary
	err   error
	calls int
}

func (f *fakePulls) ListPulls(context.Context, string) ([]github.PullSummary, error) {
	f.calls++
	return f.pulls, f.err
}

var _ activity.Source = (*fakePulls)(nil)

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
