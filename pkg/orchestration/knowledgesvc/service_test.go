package knowledgesvc_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
	"github.com/gfx-labs/jobshop/pkg/knowledge"
	"github.com/gfx-labs/jobshop/pkg/knowledge/memory"
	"github.com/gfx-labs/jobshop/pkg/orchestration/knowledgesvc"
	"github.com/gfx-labs/jobshop/pkg/orchestration/runservice"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite/sqlitetest"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

type knowledgeHarness struct {
	t             *testing.T
	dir           string
	st            store.Store
	clk           *clock.Fake
	cfg           *config.Config
	lastLearnings time.Time
	svc           *knowledgesvc.Service
	gate          *runservice.Gate
	current       map[string]string
}

type gateStore struct{ store.Store }

func (s gateStore) Children(ctx context.Context, id string) ([]domain.Ticket, error) {
	return store.Children(ctx, s.Store, id)
}

func newHarness(t *testing.T) *knowledgeHarness {
	t.Helper()
	dir := t.TempDir()
	st, clk := sqlitetest.OpenDir(t, dir)
	cfg := &config.Config{
		DefaultProject: "js",
		Projects:       map[string]config.Project{"js": {}},
		Pools:          map[string]config.Pool{"dev": {Project: "js"}, "plan": {Project: "js"}},
		Workflows:      map[string]config.Workflow{"work": {Repo: "acme/widget"}},
	}
	h := &knowledgeHarness{t: t, dir: dir, st: st, clk: clk, cfg: cfg, current: map[string]string{}}
	h.gate = &runservice.Gate{
		Store: gateStore{st},
		Now:   clk.Now,
		RestoreEdit: func(ctx context.Context, e domain.MemoryEdit) error {
			return h.svc.RestoreEdit(ctx, e)
		},
	}
	h.svc = &knowledgesvc.Service{
		Store:  st,
		Root:   config.Root{Dir: dir},
		Log:    testutil.DiscardLog(),
		Config: func() *config.Config { return h.cfg },
		Now:    clk.Now,
		RequireAdmin: func(sc rpc.Whoami, _ string) error {
			if sc.Admin {
				return nil
			}
			return rpc.ErrForbidden
		},
		RequireGrant: func(sc rpc.Whoami, grant, _ string) error {
			if sc.Admin || slices.Contains(h.cfg.Pools[sc.Pool].Admin, grant) {
				return nil
			}
			return rpc.ErrForbidden
		},
		Current: func(_ context.Context, sc rpc.Whoami, id string) (string, error) {
			if id != "" {
				return id, nil
			}
			if cur, ok := h.current[sc.Session]; ok {
				return cur, nil
			}
			return "", domain.ErrNotFound
		},
		EditPools:  h.gate.EditPools,
		RecordEdit: h.gate.RecordEdit,
		LearningsDue: func(now time.Time) bool {
			if now.Sub(h.lastLearnings) < time.Hour {
				return false
			}
			h.lastLearnings = now
			return true
		},
		GateBaseline: runservice.GateBaseline,
	}
	return h
}

func (h *knowledgeHarness) learnings(f store.LearningFilter) []domain.Learning {
	h.t.Helper()
	ls, err := knowledge.ListLearnings(h.t.Context(), h.st, f)
	require.NoError(h.t, err)
	return ls
}

func mapKeys(m map[int64]domain.Learning) []int64 {
	out := make([]int64, 0, len(m))
	for id := range m {
		out = append(out, id)
	}
	return out
}

func TestLearnRPC(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	ctx := t.Context()
	run := storetest.CreateRun(t, h.st, "work", "l1", json.RawMessage(`{"github":{"repo":"acme/widget","issue":1}}`))
	step := storetest.CreateStep(t, h.st, run.ID, "a", "dev", 0)
	sess := storetest.CreateSession(t, h.st, "dev")
	h.current[sess.ID] = step.ID
	sc := rpc.Whoami{Actor: sess.ID, Session: sess.ID, Project: "js", Pool: "dev"}

	_, err := h.svc.Add(ctx, sc, rpc.LearnParams{Kind: "oops", Summary: "x"})
	require.ErrorIs(t, err, domain.ErrInvalid)
	_, err = h.svc.Add(ctx, sc, rpc.LearnParams{Kind: domain.LearningCorrection, Summary: "  "})
	require.ErrorIs(t, err, domain.ErrInvalid)
	for _, k := range []string{domain.LearningCorrection, domain.LearningFailure, domain.LearningWorkaround} {
		_, err = h.svc.Add(ctx, sc, rpc.LearnParams{Kind: k, Summary: " None "})
		require.ErrorIs(t, err, domain.ErrInvalid)
		require.EqualError(t, err, `store: invalid input: learning summary "None" is a placeholder: skip the call when there is nothing to record`)
	}
	_, err = h.svc.Add(ctx, sc, rpc.LearnParams{Kind: domain.LearningCorrection, Summary: "x", Scope: "team:eng"})
	require.ErrorIs(t, err, domain.ErrInvalid)
	_, err = h.svc.Add(ctx, sc, rpc.LearnParams{Kind: domain.LearningCorrection, Summary: "x", Ticket: "js-nope"})
	require.ErrorIs(t, err, domain.ErrNotFound)

	// Defaults: the held ticket, its run's repo, the session, source agent.
	out, err := h.svc.Add(ctx, sc, rpc.LearnParams{Kind: domain.LearningCorrection, Summary: "use main as base", Fix: "git switch main"})
	require.NoError(t, err)
	l := out.(domain.Learning)
	assert.Equal(t, step.ID, l.Ticket)
	assert.Equal(t, sess.ID, l.Session)
	assert.Equal(t, "repo:acme/widget", l.Scope)
	assert.Equal(t, domain.LearningSourceAgent, l.Source)
	assert.Equal(t, domain.LearningOpen, l.Status)

	// An explicit scope wins; admin with no ticket is global.
	_, err = h.svc.Add(ctx, sc, rpc.LearnParams{Kind: domain.LearningWorkaround, Summary: "retry go mod download", Scope: "pool:dev"})
	require.NoError(t, err)
	out, err = h.svc.Add(ctx, rpc.Whoami{Admin: true, Actor: "admin"}, rpc.LearnParams{Kind: domain.LearningFailure, Summary: "host disk full"})
	require.NoError(t, err)
	assert.Equal(t, domain.ScopeGlobal, out.(domain.Learning).Scope)

	res, err := h.svc.List(ctx, rpc.LearnListParams{})
	require.NoError(t, err)
	assert.Len(t, res.([]domain.Learning), 3)
	res, err = h.svc.List(ctx, rpc.LearnListParams{Scope: "pool:dev"})
	require.NoError(t, err)
	require.Len(t, res.([]domain.Learning), 1)
	assert.Equal(t, "retry go mod download", res.([]domain.Learning)[0].Summary)
	res, err = h.svc.List(ctx, rpc.LearnListParams{Kind: domain.LearningFailure})
	require.NoError(t, err)
	assert.Len(t, res.([]domain.Learning), 1)
	_, err = h.svc.List(ctx, rpc.LearnListParams{Scope: "repo:bad"})
	require.ErrorIs(t, err, domain.ErrInvalid)
}

func TestLearnSince(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	ctx := t.Context()
	admin := rpc.Whoami{Admin: true, Actor: "admin"}
	_, err := h.svc.Add(ctx, admin, rpc.LearnParams{Kind: domain.LearningFailure, Summary: "old"})
	require.NoError(t, err)
	h.clk.Advance(48 * time.Hour)
	_, err = h.svc.Add(ctx, admin, rpc.LearnParams{Kind: domain.LearningFailure, Summary: "new"})
	require.NoError(t, err)
	res, err := h.svc.List(ctx, rpc.LearnListParams{Since: 24 * time.Hour})
	require.NoError(t, err)
	require.Len(t, res.([]domain.Learning), 1)
	assert.Equal(t, "new", res.([]domain.Learning)[0].Summary)
}

func TestLearnUpdate(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	ctx := t.Context()
	admin := rpc.Whoami{Admin: true, Actor: "admin"}
	add := func() int64 {
		out, err := h.svc.Add(ctx, admin, rpc.LearnParams{Kind: domain.LearningFailure, Summary: "x"})
		require.NoError(t, err)
		return out.(domain.Learning).ID
	}
	a, b := add(), add()
	pr := "https://github.com/gfx-labs/jobshop/pull/9"

	_, err := h.svc.Update(ctx, rpc.LearnUpdateParams{})
	require.ErrorIs(t, err, domain.ErrInvalid)
	_, err = h.svc.Update(ctx, rpc.LearnUpdateParams{IDs: []int64{a}})
	require.ErrorIs(t, err, domain.ErrInvalid, "needs status or pr")
	_, err = h.svc.Update(ctx, rpc.LearnUpdateParams{IDs: []int64{a}, Status: domain.LearningRejected})
	require.ErrorIs(t, err, domain.ErrInvalid, "rejected needs a pr")
	_, err = h.svc.Update(ctx, rpc.LearnUpdateParams{IDs: []int64{a}, Status: "done"})
	require.ErrorIs(t, err, domain.ErrInvalid)
	_, err = h.svc.Update(ctx, rpc.LearnUpdateParams{IDs: []int64{999}, PR: pr})
	require.ErrorIs(t, err, domain.ErrNotFound)

	out, err := h.svc.Update(ctx, rpc.LearnUpdateParams{IDs: []int64{a, b}, PR: pr})
	require.NoError(t, err)
	for _, l := range out.([]domain.Learning) {
		assert.Equal(t, domain.LearningOpen, l.Status, "pr pending keeps it open")
		assert.Equal(t, pr, l.PR)
	}
	out, err = h.svc.Update(ctx, rpc.LearnUpdateParams{IDs: []int64{a}, Status: domain.LearningApplied})
	require.NoError(t, err)
	assert.Equal(t, pr, out.([]domain.Learning)[0].PR, "pr kept")
	_, err = h.svc.Update(ctx, rpc.LearnUpdateParams{IDs: []int64{b}, Status: domain.LearningRejected})
	require.NoError(t, err, "pr already set")

	rej := h.learnings(store.LearningFilter{Status: domain.LearningRejected})
	require.Len(t, rej, 1)
	assert.Equal(t, b, rej[0].ID)
	assert.Equal(t, pr, rej[0].PR)
	n, err := knowledge.CountLearnings(ctx, h.st, time.Time{}, domain.LearningCount{Status: domain.LearningOpen})
	require.NoError(t, err)
	assert.Zero(t, n)
}

func TestLearnExpire(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	ctx := t.Context()
	admin := rpc.Whoami{Admin: true, Actor: "admin"}
	add := func(kind, scopeName string) int64 {
		out, err := h.svc.Add(ctx, admin, rpc.LearnParams{Kind: kind, Summary: kind + " " + scopeName, Scope: scopeName})
		require.NoError(t, err)
		return out.(domain.Learning).ID
	}
	day := 24 * time.Hour
	start := h.clk.Now()
	oldPlain := add(domain.LearningFailure, "global")
	oldPR := add(domain.LearningFailure, "global")
	oldApplied := add(domain.LearningFailure, "global")
	oldPool := add(domain.LearningWorkaround, "pool:dev")
	_, err := h.svc.Update(ctx, rpc.LearnUpdateParams{IDs: []int64{oldPR}, PR: "https://github.com/acme/widget/pull/9"})
	require.NoError(t, err)
	_, err = h.svc.Update(ctx, rpc.LearnUpdateParams{IDs: []int64{oldApplied}, Status: domain.LearningApplied})
	require.NoError(t, err)
	h.clk.Advance(6 * day)
	fresh := add(domain.LearningFailure, "global")
	h.clk.Advance(day)

	pools := []string{"dev"}
	before, err := knowledge.Measure(ctx, h.st, nil, pools, start.Add(-day), h.clk.Now(), false)
	require.NoError(t, err)
	n, err := knowledge.CountLearnings(ctx, h.st, time.Time{}, domain.LearningCount{Status: domain.LearningOpen})
	require.NoError(t, err)
	assert.Equal(t, 4, n)

	_, err = h.svc.Expire(ctx, admin, rpc.LearnExpireParams{})
	require.ErrorIs(t, err, domain.ErrInvalid, "needs a duration")
	_, err = h.svc.Expire(ctx, admin, rpc.LearnExpireParams{OlderThan: 5 * day, Kind: "["})
	require.ErrorIs(t, err, domain.ErrInvalid, "bad glob")

	out, err := h.svc.Expire(ctx, admin, rpc.LearnExpireParams{OlderThan: 5 * day, Kind: "work*"})
	require.NoError(t, err)
	assert.Equal(t, 1, out.(rpc.LearnExpireResult).Expired)
	assert.Equal(t, domain.LearningExpired, h.learnings(store.LearningFilter{Status: domain.LearningExpired})[0].Status)
	out, err = h.svc.Expire(ctx, admin, rpc.LearnExpireParams{OlderThan: 5 * day, Scope: "pool:dev"})
	require.NoError(t, err)
	assert.Zero(t, out.(rpc.LearnExpireResult).Expired)

	out, err = h.svc.Expire(ctx, admin, rpc.LearnExpireParams{OlderThan: 5 * day})
	require.NoError(t, err)
	assert.Equal(t, 1, out.(rpc.LearnExpireResult).Expired)

	ids := func(st string) []int64 {
		var r []int64
		for _, l := range h.learnings(store.LearningFilter{Status: st}) {
			r = append(r, l.ID)
		}
		return r
	}
	assert.ElementsMatch(t, []int64{oldPR, fresh}, ids(domain.LearningOpen))
	assert.ElementsMatch(t, []int64{oldPlain, oldPool}, ids(domain.LearningExpired))
	assert.Equal(t, []int64{oldApplied}, ids(domain.LearningApplied))

	n, err = knowledge.CountLearnings(ctx, h.st, time.Time{}, domain.LearningCount{Status: domain.LearningOpen})
	require.NoError(t, err)
	assert.Equal(t, 2, n)

	after, err := knowledge.Measure(ctx, h.st, nil, pools, start.Add(-day), h.clk.Now(), false)
	require.NoError(t, err)
	assert.Equal(t, before, after)

	hits, err := knowledge.RecallLearnings(ctx, h.st, "workaround", "", "", 10)
	require.NoError(t, err)
	assert.NotEmpty(t, hits)

	_, err = h.svc.Update(ctx, rpc.LearnUpdateParams{IDs: []int64{fresh}, Status: domain.LearningExpired})
	require.NoError(t, err)
	_, err = h.svc.Update(ctx, rpc.LearnUpdateParams{IDs: []int64{oldPlain}, Status: domain.LearningRejected})
	require.ErrorIs(t, err, domain.ErrInvalid)
	_, err = h.svc.Update(ctx, rpc.LearnUpdateParams{IDs: []int64{oldPlain}, Status: domain.LearningOpen})
	require.NoError(t, err)
	assert.Contains(t, ids(domain.LearningOpen), oldPlain)

	_, err = h.svc.Expire(ctx, rpc.Whoami{Actor: "s1", Session: "s1", Pool: "dev"}, rpc.LearnExpireParams{OlderThan: time.Hour})
	require.ErrorIs(t, err, rpc.ErrForbidden)
	assert.Contains(t, ids(domain.LearningOpen), oldPR)
}

func TestLearnExpireAuto(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	ctx := t.Context()
	admin := rpc.Whoami{Admin: true, Actor: "admin"}
	add := func(s string) int64 {
		out, err := h.svc.Add(ctx, admin, rpc.LearnParams{Kind: domain.LearningFailure, Summary: s})
		require.NoError(t, err)
		return out.(domain.Learning).ID
	}
	old, cited, withPR := add("old"), add("cited"), add("with pr")
	_, err := h.svc.Update(ctx, rpc.LearnUpdateParams{IDs: []int64{withPR}, PR: "https://github.com/acme/widget/pull/1"})
	require.NoError(t, err)
	h.clk.Advance(10 * 24 * time.Hour)
	fresh := add("fresh")
	var asked []string
	h.svc.LearnRefs = func(_ context.Context, _ *config.Config, repos []string) ([]string, error) {
		asked = repos
		return []string{fmt.Sprintf("Curate: x\nlearnings %d", cited)}, nil
	}
	status := func(id int64) string {
		l, err := knowledge.GetLearning(ctx, h.st, id)
		require.NoError(t, err)
		return l.Status
	}

	h.svc.ExpireDue(ctx, h.cfg)
	assert.Nil(t, asked)
	for _, id := range []int64{old, cited, withPR, fresh} {
		assert.NotEqual(t, domain.LearningExpired, status(id))
	}

	h.clk.Advance(5 * 24 * time.Hour)
	h.svc.ExpireDue(ctx, h.cfg)
	assert.Equal(t, domain.LearningExpired, status(old))
	assert.Equal(t, domain.LearningOpen, status(cited))
	assert.Equal(t, domain.LearningOpen, status(withPR))
	assert.Equal(t, domain.LearningOpen, status(fresh))

	h.svc.LearnRefs = func(context.Context, *config.Config, []string) ([]string, error) { return nil, nil }
	h.svc.ExpireDue(ctx, h.cfg)
	assert.Equal(t, domain.LearningOpen, status(cited))
	h.clk.Advance(2 * time.Hour)
	h.svc.ExpireDue(ctx, h.cfg)
	assert.Equal(t, domain.LearningExpired, status(cited))
	assert.Equal(t, domain.LearningOpen, status(fresh))
}

func TestLearnExpireAutoOff(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	ctx := t.Context()
	out, err := h.svc.Add(ctx, rpc.Whoami{Admin: true, Actor: "admin"}, rpc.LearnParams{Kind: domain.LearningFailure, Summary: "old"})
	require.NoError(t, err)
	id := out.(domain.Learning).ID
	h.clk.Advance(365 * 24 * time.Hour)
	h.svc.LearnRefs = func(context.Context, *config.Config, []string) ([]string, error) {
		return nil, errors.New("looked up")
	}
	cfg := *h.cfg
	cfg.Learnings.ExpireAfter = "0"
	h.svc.ExpireDue(ctx, &cfg)
	l, err := knowledge.GetLearning(ctx, h.st, id)
	require.NoError(t, err)
	assert.Equal(t, domain.LearningOpen, l.Status)

	cfg.Learnings.ExpireAfter = ""
	h.svc.ExpireDue(ctx, &cfg)
	l, err = knowledge.GetLearning(ctx, h.st, id)
	require.NoError(t, err)
	assert.Equal(t, domain.LearningOpen, l.Status)

	h.svc.LearnRefs = func(context.Context, *config.Config, []string) ([]string, error) { return nil, nil }
	h.clk.Advance(2 * time.Hour)
	h.svc.ExpireDue(ctx, &cfg)
	l, err = knowledge.GetLearning(ctx, h.st, id)
	require.NoError(t, err)
	assert.Equal(t, domain.LearningExpired, l.Status)
}

func TestMemoryWrite(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	ctx := t.Context()
	admin := rpc.Whoami{Admin: true, Actor: "admin"}
	l, err := h.svc.Add(ctx, admin, rpc.LearnParams{Kind: domain.LearningWorkaround, Summary: "retry gh on 502", Scope: "pool:dev"})
	require.NoError(t, err)
	id := l.(domain.Learning).ID

	out, err := h.svc.MemoryWrite(ctx, admin, rpc.MemoryWriteParams{Scope: "global", Text: "Retry gh on 502.\n", Learnings: []int64{id}})
	require.NoError(t, err)
	e := out.(domain.MemoryEdit)
	assert.Equal(t, filepath.Join("memory", "global.md"), e.Path)
	assert.False(t, e.Existed)
	assert.Empty(t, e.PR)
	assert.Equal(t, []string{"dev"}, e.Pools)
	assert.Equal(t, domain.EditPending, e.State)
	b, err := os.ReadFile(filepath.Join(h.dir, "memory", "memory", "global.md"))
	require.NoError(t, err)
	assert.Equal(t, "Retry gh on 502.\n", string(b))
	got, err := knowledge.GetLearning(ctx, h.st, id)
	require.NoError(t, err)
	assert.Equal(t, domain.LearningApplied, got.Status)
	assert.Equal(t, knowledge.MemoryRef(e.ID), got.PR)

	out, err = h.svc.MemoryWrite(ctx, admin, rpc.MemoryWriteParams{Scope: "global", Text: "Retry gh twice on 502.\n"})
	require.NoError(t, err)
	e2 := out.(domain.MemoryEdit)
	assert.True(t, e2.Existed)
	assert.Equal(t, "Retry gh on 502.\n", e2.Before)

	_, err = h.svc.MemoryWrite(ctx, admin, rpc.MemoryWriteParams{Scope: "global", Text: strings.Repeat("x", memory.DefaultCap+1)})
	require.ErrorIs(t, err, domain.ErrInvalid)
	assert.Contains(t, err.Error(), "cap")
	b, err = os.ReadFile(filepath.Join(h.dir, "memory", "memory", "global.md"))
	require.NoError(t, err)
	assert.Equal(t, "Retry gh twice on 502.\n", string(b))
	edits, err := knowledge.ListEdits(ctx, h.st, "", 0)
	require.NoError(t, err)
	assert.Len(t, edits, 2)

	for _, s := range []string{"../x", "repo/../../etc", "pool/", "other"} {
		_, err = h.svc.MemoryWrite(ctx, admin, rpc.MemoryWriteParams{Scope: s, Text: "x"})
		require.ErrorIs(t, err, domain.ErrInvalid, s)
	}
	_, err = h.svc.MemoryWrite(ctx, rpc.Whoami{Pool: "dev", Session: "s1"}, rpc.MemoryWriteParams{Scope: "global", Text: "x"})
	require.ErrorIs(t, err, rpc.ErrForbidden)

	res, err := h.svc.MemoryShow(rpc.MemoryShowParams{Scope: "global"})
	require.NoError(t, err)
	sh := res.(rpc.MemoryShowResult)
	assert.Equal(t, filepath.Join(h.dir, "memory"), sh.Dir)
	require.Len(t, sh.Files, 1)
	assert.Equal(t, "Retry gh twice on 502.\n", sh.Files[0].Text)
}

func TestMemoryWriteRestore(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	ctx := t.Context()
	admin := rpc.Whoami{Admin: true, Actor: "admin"}
	repoFile := filepath.Join(h.dir, "memory", "memory", "repo", "o__r.md")
	poolFile := filepath.Join(h.dir, "memory", "memory", "pool", "dev.md")
	require.NoError(t, os.MkdirAll(filepath.Dir(repoFile), 0o755))
	testutil.WriteFile(t, repoFile, []byte("old line\n"), 0o644)

	step := storetest.CreateTicket(t, h.st, store.NewTicket{Title: "x", Pool: "dev"})
	l, err := h.svc.Add(ctx, admin, rpc.LearnParams{Kind: domain.LearningFailure, Summary: "go vet failed on shadowed err variable", Ticket: step.ID})
	require.NoError(t, err)
	id := l.(domain.Learning).ID
	h.clk.Advance(time.Hour)
	_, err = h.svc.MemoryWrite(ctx, admin, rpc.MemoryWriteParams{Scope: "repo/o__r", Text: "new line\n", Learnings: []int64{id}})
	require.NoError(t, err)
	_, err = h.svc.MemoryWrite(ctx, admin, rpc.MemoryWriteParams{Scope: "pool/dev", Text: "pool line\n", Learnings: []int64{id}})
	require.NoError(t, err)
	h.clk.Advance(time.Hour)
	for i := range 2 {
		r := storetest.CreateRun(t, h.st, "work", fmt.Sprintf("m%d", i), nil)
		s := storetest.CreateStep(t, h.st, r.ID, "a", "dev", 0)
		if i == 0 {
			_, err = h.svc.Add(ctx, admin, rpc.LearnParams{Kind: domain.LearningFailure, Summary: "go vet failed again on shadowed err variable", Ticket: s.ID})
			require.NoError(t, err)
		}
	}
	h.clk.Advance(time.Minute)

	out, err := h.gate.Evaluate(ctx, rpc.LearnEvaluateParams{Runs: 2, Age: 72 * time.Hour})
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
	got, err := knowledge.GetLearning(ctx, h.st, id)
	require.NoError(t, err)
	assert.Equal(t, domain.LearningRejected, got.Status)
	assert.Contains(t, got.Gate, "not_helped: ")
}

func TestLearnDuplicate(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	ctx := t.Context()
	admin := rpc.Whoami{Admin: true, Actor: "admin"}
	add := func(summary string) int64 {
		t.Helper()
		out, err := h.svc.Add(ctx, admin, rpc.LearnParams{Kind: domain.LearningFailure, Summary: summary, Scope: "global"})
		require.NoError(t, err)
		h.clk.Advance(time.Minute)
		return out.(domain.Learning).ID
	}
	update := func(p rpc.LearnUpdateParams) ([]domain.Learning, error) {
		t.Helper()
		out, err := h.svc.Update(ctx, p)
		if err != nil {
			return nil, err
		}
		return out.([]domain.Learning), nil
	}
	list := func(p rpc.LearnListParams) map[int64]domain.Learning {
		t.Helper()
		out, err := h.svc.List(ctx, p)
		require.NoError(t, err)
		m := map[int64]domain.Learning{}
		for _, l := range out.([]domain.Learning) {
			m[l.ID] = l
		}
		return m
	}

	start := h.clk.Now()
	kept := add("step review-merge closed failed")
	d1 := add("step review-merge closed failed")
	d2 := add("step review-merge closed failed")
	other := add("something else")
	applied := add("already handled")
	_, err := update(rpc.LearnUpdateParams{IDs: []int64{applied}, Status: domain.LearningApplied})
	require.NoError(t, err)
	pools := []string{"dev"}
	before, err := knowledge.Measure(ctx, h.st, nil, pools, start.Add(-time.Hour), h.clk.Now(), false)
	require.NoError(t, err)
	countBefore, err := knowledge.CountLearnings(ctx, h.st, time.Time{}, domain.LearningCount{})
	require.NoError(t, err)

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
	assert.Empty(t, list(rpc.LearnListParams{Status: domain.LearningDuplicate}))

	got, err := update(rpc.LearnUpdateParams{IDs: []int64{d1, d2}, DuplicateOf: kept})
	require.NoError(t, err)
	require.Len(t, got, 2)
	for _, l := range got {
		assert.Equal(t, domain.LearningDuplicate, l.Status)
		assert.Equal(t, kept, l.DuplicateOf)
	}
	open := list(rpc.LearnListParams{Status: domain.LearningOpen})
	assert.ElementsMatch(t, []int64{kept, other}, mapKeys(open))
	assert.Equal(t, 2, open[kept].Duplicates)
	assert.Zero(t, open[other].Duplicates)
	assert.ElementsMatch(t, []int64{d1, d2}, mapKeys(list(rpc.LearnListParams{DuplicateOf: kept})))
	assert.ElementsMatch(t, []int64{d1, d2}, mapKeys(list(rpc.LearnListParams{Status: domain.LearningDuplicate})))

	_, err = update(rpc.LearnUpdateParams{IDs: []int64{other}, DuplicateOf: d1})
	require.ErrorIs(t, err, domain.ErrInvalid)
	_, err = update(rpc.LearnUpdateParams{IDs: []int64{kept}, DuplicateOf: other})
	require.ErrorIs(t, err, domain.ErrInvalid)
	_, err = update(rpc.LearnUpdateParams{IDs: []int64{d2}, DuplicateOf: other})
	require.NoError(t, err)
	assert.Equal(t, 1, list(rpc.LearnListParams{Status: domain.LearningOpen})[kept].Duplicates)
	assert.Equal(t, 1, list(rpc.LearnListParams{Status: domain.LearningOpen})[other].Duplicates)
	_, err = update(rpc.LearnUpdateParams{IDs: []int64{d2}, DuplicateOf: kept})
	require.NoError(t, err)

	_, err = update(rpc.LearnUpdateParams{IDs: []int64{d1}, Status: domain.LearningApplied})
	require.ErrorIs(t, err, domain.ErrInvalid)
	_, err = update(rpc.LearnUpdateParams{IDs: []int64{d1}, PR: "https://github.com/a/b/pull/1"})
	require.ErrorIs(t, err, domain.ErrInvalid)

	n, err := knowledge.CountLearnings(ctx, h.st, time.Time{}, domain.LearningCount{Status: domain.LearningOpen})
	require.NoError(t, err)
	assert.Equal(t, 2, n)
	countAfter, err := knowledge.CountLearnings(ctx, h.st, time.Time{}, domain.LearningCount{})
	require.NoError(t, err)
	assert.Equal(t, countBefore, countAfter)
	after, err := knowledge.Measure(ctx, h.st, nil, pools, start.Add(-time.Hour), h.clk.Now(), false)
	require.NoError(t, err)
	assert.Equal(t, before, after)

	_, err = update(rpc.LearnUpdateParams{IDs: []int64{kept}, Status: domain.LearningApplied, PR: "memory:1"})
	require.NoError(t, err)
	appliedList := list(rpc.LearnListParams{Status: domain.LearningApplied})
	assert.Equal(t, 2, appliedList[kept].Duplicates)
	assert.ElementsMatch(t, []int64{d1, d2}, mapKeys(list(rpc.LearnListParams{DuplicateOf: kept})))
	assert.Equal(t, domain.LearningDuplicate, list(rpc.LearnListParams{DuplicateOf: kept})[d1].Status)
	_, err = update(rpc.LearnUpdateParams{IDs: []int64{other}, DuplicateOf: kept})
	require.ErrorIs(t, err, domain.ErrInvalid)

	_, err = h.svc.MemoryWrite(ctx, admin, rpc.MemoryWriteParams{Scope: "global", Text: "x", Learnings: []int64{d1}})
	require.ErrorIs(t, err, domain.ErrInvalid)

	got, err = update(rpc.LearnUpdateParams{IDs: []int64{d2}, Status: domain.LearningOpen})
	require.NoError(t, err)
	assert.Equal(t, domain.LearningOpen, got[0].Status)
	assert.Zero(t, got[0].DuplicateOf)
	assert.Equal(t, 1, list(rpc.LearnListParams{Status: domain.LearningApplied})[kept].Duplicates)
	assert.ElementsMatch(t, []int64{d1}, mapKeys(list(rpc.LearnListParams{DuplicateOf: kept})))
	assert.Contains(t, mapKeys(list(rpc.LearnListParams{Status: domain.LearningOpen})), d2)

	stored, err := knowledge.GetLearning(ctx, h.st, d2)
	require.NoError(t, err)
	assert.Zero(t, stored.DuplicateOf)
}

func TestCuratorGate(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	ctx := t.Context()
	admin := rpc.Whoami{Admin: true, Actor: "admin"}
	w := config.EditsWhen{Runs: 2, Age: "72h"}

	why, err := h.gate.EditsHold(ctx, w, h.clk.Now())
	require.NoError(t, err)
	assert.Equal(t, "no pending memory edits", why)

	step := storetest.CreateTicket(t, h.st, store.NewTicket{Title: "x", Pool: "dev"})
	l1, err := h.svc.Add(ctx, admin, rpc.LearnParams{Kind: domain.LearningFailure, Summary: "go vet failed on shadowed err variable", Ticket: step.ID})
	require.NoError(t, err)
	id1 := l1.(domain.Learning).ID
	h.clk.Advance(time.Hour)

	const pr = "https://github.com/gfx-labs/jobshop/pull/900"
	_, err = h.svc.Update(ctx, rpc.LearnUpdateParams{IDs: []int64{id1}, PR: pr})
	require.NoError(t, err)
	edits, err := knowledge.ListEdits(ctx, h.st, "", 0)
	require.NoError(t, err)
	assert.Empty(t, edits, "a pending PR is not an edit yet")

	merged := h.clk.Now()
	_, err = h.svc.Update(ctx, rpc.LearnUpdateParams{IDs: []int64{id1}, Status: domain.LearningApplied, MergedAt: merged})
	require.NoError(t, err)
	edits, err = knowledge.ListEdits(ctx, h.st, domain.EditPending, 0)
	require.NoError(t, err)
	require.Len(t, edits, 1)
	e := edits[0]
	assert.Equal(t, pr, e.PR)
	assert.Equal(t, []int64{id1}, e.Learnings)
	assert.Equal(t, []string{"dev"}, e.Pools)
	assert.Equal(t, 1, e.Baseline.Recurrence)
	assert.True(t, e.MergedAt.Equal(merged))

	// Applying again does not record a second edit.
	_, err = h.svc.Update(ctx, rpc.LearnUpdateParams{IDs: []int64{id1}, Status: domain.LearningApplied})
	require.NoError(t, err)
	edits, err = knowledge.ListEdits(ctx, h.st, "", 0)
	require.NoError(t, err)
	assert.Len(t, edits, 1)

	h.clk.Advance(time.Hour)
	why, err = h.gate.EditsHold(ctx, w, h.clk.Now())
	require.NoError(t, err)
	assert.Equal(t, "1 pending memory edits, none due", why)
	out, err := h.gate.Evaluate(ctx, rpc.LearnEvaluateParams{Runs: 2, Age: 72 * time.Hour})
	require.NoError(t, err)
	assert.Empty(t, out, "not due")

	// Two dev runs since the merge, and the same failure recurs.
	for i := range 2 {
		r := storetest.CreateRun(t, h.st, "work", fmt.Sprintf("g%d", i), nil)
		s := storetest.CreateStep(t, h.st, r.ID, "a", "dev", 0)
		if i == 0 {
			_, err = h.svc.Add(ctx, admin, rpc.LearnParams{Kind: domain.LearningFailure, Summary: "go vet failed again on shadowed err variable", Ticket: s.ID})
			require.NoError(t, err)
		}
	}
	h.clk.Advance(time.Minute)
	why, err = h.gate.EditsHold(ctx, w, h.clk.Now())
	require.NoError(t, err)
	assert.Empty(t, why, "due after 2 runs")

	out, err = h.gate.Evaluate(ctx, rpc.LearnEvaluateParams{Runs: 2, Age: 72 * time.Hour})
	require.NoError(t, err)
	res := out.([]domain.MemoryEdit)
	require.Len(t, res, 1)
	assert.Equal(t, domain.EditNotHelped, res[0].State)
	assert.Equal(t, 2, res[0].After.Runs)
	assert.Equal(t, 1, res[0].After.Recurrence)
	assert.Contains(t, res[0].Reason, "still recurs")

	l, err := knowledge.GetLearning(ctx, h.st, id1)
	require.NoError(t, err)
	assert.Contains(t, l.Gate, "not_helped: ")
	assert.Contains(t, l.Gate, pr)

	why, err = h.gate.EditsHold(ctx, w, h.clk.Now())
	require.NoError(t, err)
	assert.Equal(t, "no pending memory edits", why, "evaluated edits leave the trigger")
	_, err = h.gate.Evaluate(ctx, rpc.LearnEvaluateParams{ID: e.ID})
	require.ErrorIs(t, err, domain.ErrNotFound)
}

func TestCuratorGateAge(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	ctx := t.Context()
	admin := rpc.Whoami{Admin: true, Actor: "admin"}
	l, err := h.svc.Add(ctx, admin, rpc.LearnParams{Kind: domain.LearningWorkaround, Summary: "retry gh on 502", Scope: "pool:dev"})
	require.NoError(t, err)
	id := l.(domain.Learning).ID
	_, err = h.svc.Update(ctx, rpc.LearnUpdateParams{IDs: []int64{id}, Status: domain.LearningApplied, PR: "https://github.com/gfx-labs/jobshop/pull/901"})
	require.NoError(t, err)

	w := config.EditsWhen{Age: "72h"}
	h.clk.Advance(71 * time.Hour)
	why, err := h.gate.EditsHold(ctx, w, h.clk.Now())
	require.NoError(t, err)
	assert.NotEmpty(t, why)
	h.clk.Advance(time.Hour)
	why, err = h.gate.EditsHold(ctx, w, h.clk.Now())
	require.NoError(t, err)
	assert.Empty(t, why)

	out, err := h.gate.Evaluate(ctx, rpc.LearnEvaluateParams{})
	require.NoError(t, err)
	res := out.([]domain.MemoryEdit)
	require.Len(t, res, 1)
	assert.Equal(t, domain.EditHelped, res[0].State)
	got, err := knowledge.GetLearning(ctx, h.st, id)
	require.NoError(t, err)
	assert.Contains(t, got.Gate, "helped: no steps")
}
