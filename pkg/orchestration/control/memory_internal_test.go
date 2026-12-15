package control

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/knowledge"
	"github.com/gfx-labs/jobshop/pkg/knowledge/memory"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestMemoryWrite: memory.write writes under <root>/memory, records the
// edit with the previous text, marks the cited learnings applied, and
// refuses a file over the cap without touching it (#592).
func TestMemoryWrite(t *testing.T) {
	t.Parallel()
	c, _, dir := scanController(t)
	ctx := t.Context()
	admin := scope{admin: true, actor: "admin"}
	l, err := c.learnAdd(ctx, admin, rpc.LearnParams{Kind: domain.LearningWorkaround, Summary: "retry gh on 502", Scope: "pool:dev"})
	require.NoError(t, err)
	id := l.(domain.Learning).ID

	out, err := c.memoryWrite(ctx, admin, rpc.MemoryWriteParams{Scope: "global", Text: "Retry gh on 502.\n", Learnings: []int64{id}})
	require.NoError(t, err)
	e := out.(domain.MemoryEdit)
	assert.Equal(t, filepath.Join("memory", "global.md"), e.Path)
	assert.False(t, e.Existed)
	assert.Empty(t, e.PR)
	assert.Equal(t, []string{"dev"}, e.Pools)
	assert.Equal(t, domain.EditPending, e.State)
	b, err := os.ReadFile(filepath.Join(dir, "memory", "memory", "global.md"))
	require.NoError(t, err)
	assert.Equal(t, "Retry gh on 502.\n", string(b))
	got, err := knowledge.GetLearning(ctx, c.store, id)
	require.NoError(t, err)
	assert.Equal(t, domain.LearningApplied, got.Status)
	assert.Equal(t, knowledge.MemoryRef(e.ID), got.PR)

	// A second write records the first text as before.
	out, err = c.memoryWrite(ctx, admin, rpc.MemoryWriteParams{Scope: "global", Text: "Retry gh twice on 502.\n"})
	require.NoError(t, err)
	e2 := out.(domain.MemoryEdit)
	assert.True(t, e2.Existed)
	assert.Equal(t, "Retry gh on 502.\n", e2.Before)

	// Over the cap: refused, file unchanged, nothing recorded.
	_, err = c.memoryWrite(ctx, admin, rpc.MemoryWriteParams{Scope: "global", Text: strings.Repeat("x", memory.DefaultCap+1)})
	require.ErrorIs(t, err, domain.ErrInvalid)
	assert.Contains(t, err.Error(), "cap")
	b, err = os.ReadFile(filepath.Join(dir, "memory", "memory", "global.md"))
	require.NoError(t, err)
	assert.Equal(t, "Retry gh twice on 502.\n", string(b))
	edits, err := knowledge.ListEdits(ctx, c.store, "", 0)
	require.NoError(t, err)
	assert.Len(t, edits, 2)

	// Bad scopes and sessions without the grant are refused.
	for _, s := range []string{"../x", "repo/../../etc", "pool/", "other"} {
		_, err = c.memoryWrite(ctx, admin, rpc.MemoryWriteParams{Scope: s, Text: "x"})
		require.ErrorIs(t, err, domain.ErrInvalid, s)
	}
	_, err = c.memoryWrite(ctx, scope{pool: "dev", session: "s1"}, rpc.MemoryWriteParams{Scope: "global", Text: "x"})
	require.ErrorIs(t, err, rpc.ErrForbidden)

	res, err := c.memoryShow(ctx, admin, rpc.MemoryShowParams{Scope: "global"})
	require.NoError(t, err)
	sh := res.(rpc.MemoryShowResult)
	assert.Equal(t, filepath.Join(dir, "memory"), sh.Dir)
	require.Len(t, sh.Files, 1)
	assert.Equal(t, "Retry gh twice on 502.\n", sh.Files[0].Text)
}

// TestMemoryWriteRestore: the gate restores the previous text of a write
// that did not help, and removes a file the write created (#592).
func TestMemoryWriteRestore(t *testing.T) {
	t.Parallel()
	c, clk, dir := scanController(t)
	ctx := t.Context()
	admin := scope{admin: true, actor: "admin"}
	repoFile := filepath.Join(dir, "memory", "memory", "repo", "o__r.md")
	poolFile := filepath.Join(dir, "memory", "memory", "pool", "dev.md")
	require.NoError(t, os.MkdirAll(filepath.Dir(repoFile), 0o755))
	require.NoError(t, os.WriteFile(repoFile, []byte("old line\n"), 0o644))

	// The cited problem recurs after each write, so both are not_helped.
	step := mkTicket(t, c, store.NewTicket{Kind: domain.KindTask, Title: "x", Pool: "dev"})
	l, err := c.learnAdd(ctx, admin, rpc.LearnParams{Kind: domain.LearningFailure, Summary: "go vet failed on shadowed err variable", Ticket: step.ID})
	require.NoError(t, err)
	id := l.(domain.Learning).ID
	clk.advance(time.Hour)
	_, err = c.memoryWrite(ctx, admin, rpc.MemoryWriteParams{Scope: "repo/o__r", Text: "new line\n", Learnings: []int64{id}})
	require.NoError(t, err)
	_, err = c.memoryWrite(ctx, admin, rpc.MemoryWriteParams{Scope: "pool/dev", Text: "pool line\n", Learnings: []int64{id}})
	require.NoError(t, err)
	clk.advance(time.Hour)
	for i := range 2 {
		res, err := c.startRun(ctx, c.config(), admin, rpc.RunStartParams{Workflow: "work", Vars: map[string]string{"n": fmt.Sprint(i)}, Key: fmt.Sprint("m", i)}, nil)
		require.NoError(t, err)
		if i == 0 {
			s := res.(rpc.RunResult).Steps[0]
			_, err = c.learnAdd(ctx, admin, rpc.LearnParams{Kind: domain.LearningFailure, Summary: "go vet failed again on shadowed err variable", Ticket: s.ID})
			require.NoError(t, err)
		}
	}
	clk.advance(time.Minute)

	out, err := c.learnEvaluate(ctx, admin, rpc.LearnEvaluateParams{Runs: 2, Age: 72 * time.Hour})
	require.NoError(t, err)
	res := out.([]domain.MemoryEdit)
	require.Len(t, res, 2)
	for _, e := range res {
		assert.Equal(t, domain.EditNotHelped, e.State, e.Path)
	}
	b, err := os.ReadFile(repoFile)
	require.NoError(t, err)
	assert.Equal(t, "old line\n", string(b), "previous text restored")
	_, err = os.Stat(poolFile)
	assert.ErrorIs(t, err, os.ErrNotExist, "a file the write created is removed")
	got, err := knowledge.GetLearning(ctx, c.store, id)
	require.NoError(t, err)
	assert.Equal(t, domain.LearningRejected, got.Status)
	assert.Contains(t, got.Gate, "not_helped: ")
}

// TestLearnDuplicate (JOB-199): duplicates link to the learning kept open,
// the list gives it a count, and the count rules (trigger, gate window)
// still see every occurrence.
func TestLearnDuplicate(t *testing.T) {
	t.Parallel()
	c, clk, _ := scanController(t)
	ctx := t.Context()
	admin := scope{admin: true, actor: "admin"}
	add := func(summary string) int64 {
		t.Helper()
		out, err := c.learnAdd(ctx, admin, rpc.LearnParams{Kind: domain.LearningFailure, Summary: summary, Scope: "global"})
		require.NoError(t, err)
		clk.advance(time.Minute)
		return out.(domain.Learning).ID
	}
	update := func(p rpc.LearnUpdateParams) ([]domain.Learning, error) {
		t.Helper()
		out, err := c.learnUpdate(ctx, admin, p)
		if err != nil {
			return nil, err
		}
		return out.([]domain.Learning), nil
	}
	list := func(p rpc.LearnListParams) map[int64]domain.Learning {
		t.Helper()
		out, err := c.learnList(ctx, admin, p)
		require.NoError(t, err)
		m := map[int64]domain.Learning{}
		for _, l := range out.([]domain.Learning) {
			m[l.ID] = l
		}
		return m
	}

	start := clk.Now()
	kept := add("step review-merge closed failed")
	d1 := add("step review-merge closed failed")
	d2 := add("step review-merge closed failed")
	other := add("something else")
	applied := add("already handled")
	_, err := update(rpc.LearnUpdateParams{IDs: []int64{applied}, Status: domain.LearningApplied})
	require.NoError(t, err)
	// A window over every learning, measured before and after marking.
	pools := []string{"dev"}
	before, err := knowledge.Measure(ctx, c.store, nil, pools, start.Add(-time.Hour), clk.Now(), false)
	require.NoError(t, err)
	countBefore, err := knowledge.CountLearnings(ctx, c.store, time.Time{}, domain.LearningCount{})
	require.NoError(t, err)

	// The checks: no target, itself, unknown, an applied one, status mix.
	for name, p := range map[string]rpc.LearnUpdateParams{
		"itself":         {IDs: []int64{kept, d1}, DuplicateOf: kept},
		"applied target": {IDs: []int64{d1}, DuplicateOf: applied},
		"applied id":     {IDs: []int64{applied}, DuplicateOf: kept},
		"with status":    {IDs: []int64{d1}, DuplicateOf: kept, Status: domain.LearningRejected},
		"with pr":        {IDs: []int64{d1}, DuplicateOf: kept, PR: "https://github.com/a/b/pull/1"},
		"status flag":    {IDs: []int64{d1}, Status: domain.LearningDuplicate},
	} {
		_, err := update(p)
		require.ErrorIs(t, err, domain.ErrInvalid, name)
	}
	_, err = update(rpc.LearnUpdateParams{IDs: []int64{d1}, DuplicateOf: 9999})
	require.ErrorIs(t, err, domain.ErrNotFound, "unknown target")
	assert.Empty(t, list(rpc.LearnListParams{Status: domain.LearningDuplicate}), "failed calls change nothing")

	// Two duplicates of a third.
	got, err := update(rpc.LearnUpdateParams{IDs: []int64{d1, d2}, DuplicateOf: kept})
	require.NoError(t, err)
	require.Len(t, got, 2)
	for _, l := range got {
		assert.Equal(t, domain.LearningDuplicate, l.Status)
		assert.Equal(t, kept, l.DuplicateOf)
	}
	open := list(rpc.LearnListParams{Status: domain.LearningOpen})
	assert.ElementsMatch(t, []int64{kept, other}, keys(open), "duplicates are not open")
	assert.Equal(t, 2, open[kept].Duplicates)
	assert.Zero(t, open[other].Duplicates)
	dups := list(rpc.LearnListParams{DuplicateOf: kept})
	assert.ElementsMatch(t, []int64{d1, d2}, keys(dups))
	assert.ElementsMatch(t, []int64{d1, d2}, keys(list(rpc.LearnListParams{Status: domain.LearningDuplicate})))

	// No chains: a duplicate cannot be kept, and a kept one cannot become one.
	_, err = update(rpc.LearnUpdateParams{IDs: []int64{other}, DuplicateOf: d1})
	require.ErrorIs(t, err, domain.ErrInvalid, "duplicate of a duplicate")
	_, err = update(rpc.LearnUpdateParams{IDs: []int64{kept}, DuplicateOf: other})
	require.ErrorIs(t, err, domain.ErrInvalid, "a learning others repeat")
	// A duplicate can move to another kept learning.
	_, err = update(rpc.LearnUpdateParams{IDs: []int64{d2}, DuplicateOf: other})
	require.NoError(t, err)
	assert.Equal(t, 1, list(rpc.LearnListParams{Status: domain.LearningOpen})[kept].Duplicates)
	assert.Equal(t, 1, list(rpc.LearnListParams{Status: domain.LearningOpen})[other].Duplicates)
	_, err = update(rpc.LearnUpdateParams{IDs: []int64{d2}, DuplicateOf: kept})
	require.NoError(t, err)

	// A duplicate takes no outcome of its own.
	_, err = update(rpc.LearnUpdateParams{IDs: []int64{d1}, Status: domain.LearningApplied})
	require.ErrorIs(t, err, domain.ErrInvalid)
	_, err = update(rpc.LearnUpdateParams{IDs: []int64{d1}, PR: "https://github.com/a/b/pull/1"})
	require.ErrorIs(t, err, domain.ErrInvalid)

	// Counts that must see every occurrence: the trigger count (open only)
	// leaves duplicates out, the date-window reads do not.
	n, err := knowledge.CountLearnings(ctx, c.store, time.Time{}, domain.LearningCount{Status: domain.LearningOpen})
	require.NoError(t, err)
	assert.Equal(t, 2, n, "kept and other; duplicates and applied are not open")
	countAfter, err := knowledge.CountLearnings(ctx, c.store, time.Time{}, domain.LearningCount{})
	require.NoError(t, err)
	assert.Equal(t, countBefore, countAfter)
	after, err := knowledge.Measure(ctx, c.store, nil, pools, start.Add(-time.Hour), clk.Now(), false)
	require.NoError(t, err)
	assert.Equal(t, before, after, "EditMetrics sees the same window")

	// Applying the kept learning leaves its duplicates and the count.
	_, err = update(rpc.LearnUpdateParams{IDs: []int64{kept}, Status: domain.LearningApplied, PR: "memory:1"})
	require.NoError(t, err)
	appliedList := list(rpc.LearnListParams{Status: domain.LearningApplied})
	assert.Equal(t, 2, appliedList[kept].Duplicates)
	assert.ElementsMatch(t, []int64{d1, d2}, keys(list(rpc.LearnListParams{DuplicateOf: kept})))
	assert.Equal(t, domain.LearningDuplicate, list(rpc.LearnListParams{DuplicateOf: kept})[d1].Status)
	_, err = update(rpc.LearnUpdateParams{IDs: []int64{other}, DuplicateOf: kept})
	require.ErrorIs(t, err, domain.ErrInvalid, "an applied learning is not kept open")

	// A memory edit cannot cite a duplicate: it would detach from its group.
	_, err = c.memoryWrite(ctx, admin, rpc.MemoryWriteParams{Scope: "global", Text: "x", Learnings: []int64{d1}})
	require.ErrorIs(t, err, domain.ErrInvalid)

	// Reopening a duplicate clears the link and drops the count.
	got, err = update(rpc.LearnUpdateParams{IDs: []int64{d2}, Status: domain.LearningOpen})
	require.NoError(t, err)
	assert.Equal(t, domain.LearningOpen, got[0].Status)
	assert.Zero(t, got[0].DuplicateOf)
	assert.Equal(t, 1, list(rpc.LearnListParams{Status: domain.LearningApplied})[kept].Duplicates)
	assert.ElementsMatch(t, []int64{d1}, keys(list(rpc.LearnListParams{DuplicateOf: kept})))
	assert.Contains(t, keys(list(rpc.LearnListParams{Status: domain.LearningOpen})), d2)

	stored, err := knowledge.GetLearning(ctx, c.store, d2)
	require.NoError(t, err)
	assert.Zero(t, stored.DuplicateOf)
}

func keys(m map[int64]domain.Learning) []int64 {
	out := make([]int64, 0, len(m))
	for id := range m {
		out = append(out, id)
	}
	return out
}
