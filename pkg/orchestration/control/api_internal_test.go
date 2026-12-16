package control

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/activity"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/redact"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// rpc.Methods is what Desk's generic RPC endpoint accepts (#517); it must
// list exactly the methods the controller serves.
func TestRPCMethodsMatchHandlers(t *testing.T) {
	want := slices.Sorted(maps.Keys(methods))
	assert.Equal(t, want, rpc.Methods())
}

// rpc.Specs feeds the client schemas and rpc.d.ts (#542); each
// entry's params must be the type the handler decodes.
func TestRPCSpecsMatchHandlerParams(t *testing.T) {
	for name, m := range methods {
		spec, ok := rpc.Specs[name]
		if !assert.True(t, ok, name) {
			continue
		}
		got := reflect.TypeOf(spec.Params)
		if m.Params.Kind() == reflect.Struct && m.Params.NumField() == 0 {
			assert.Equal(t, 0, got.NumField(), "%s: handler takes no params", name)
			continue
		}
		assert.Equal(t, m.Params, got, name)
	}
}

func attentionKinds(t *testing.T, c *Controller) []string {
	t.Helper()
	items, err := c.conversations().AttentionItems(t.Context(), c.config())
	require.NoError(t, err)
	out := []string{}
	for _, it := range items {
		out = append(out, it.Kind+" "+it.ID)
	}
	return out
}

// TestAttention: empty when healthy; lists needs-human tickets,
// questions, unescalated needs_human runs and quarantined pools, oldest
// first, with each escalated run or pool once (#185).
func TestAttention(t *testing.T) {
	t.Parallel()
	c, clk, _ := scanController(t)
	// Healthy: a running run and an ordinary ticket are not listed.
	mkTicket(t, c, store.NewTicket{Kind: domain.KindRun, Title: "ok", Fields: json.RawMessage(`{"workflow":"work","state":"running"}`)})
	mkTicket(t, c, store.NewTicket{Title: "task"})
	assert.Empty(t, attentionKinds(t, c))

	run := mkTicket(t, c, store.NewTicket{
		Kind: domain.KindRun, Title: "stuck", Project: "js",
		Fields: json.RawMessage(`{"workflow":"work","state":"needs_human"}`), Meta: json.RawMessage(`{"github":{"repo":"acme/widget","issue":7}}`),
	})
	clk.advance(time.Minute)
	bare := mkTicket(t, c, store.NewTicket{Kind: domain.KindRun, Title: "bare", Fields: json.RawMessage(`{"workflow":"work","state":"needs_human"}`)})
	clk.advance(time.Minute)
	esc := mkTicket(t, c, store.NewTicket{
		Title: "Escalate run " + run.ID, Labels: []string{needsHumanLabel},
		Meta: json.RawMessage(`{"github":{"repo":"acme/widget","issue":7},"run":{"id":"` + run.ID + `","workflow":"work","escalation":"x"}}`),
	})
	clk.advance(time.Minute)
	q := mkTicket(t, c, store.NewTicket{
		Title: "which db?", Labels: []string{questionLabel},
		Meta: json.RawMessage(`{"linear":{"workspace":"acme","issue":"ENG-5"},"github":{"repo":"acme/widget"}}`),
	})
	clk.advance(time.Minute)
	prop := mkTicket(t, c, store.NewTicket{Title: "Proposed target: x (#9)", Labels: []string{proposedLabel}})
	clk.advance(time.Minute)
	c.sched.Quarantine("dev", "spawn: no such dir")
	c.sched.Quarantine("plan", "spawn: bad agent")
	poolEsc := mkTicket(t, c, store.NewTicket{
		Title: "Pool dev quarantined", Labels: []string{needsHumanLabel},
		Meta: json.RawMessage(`{"pool":{"name":"dev","quarantine":"spawn: no such dir"}}`),
	})

	got := attentionKinds(t, c)
	// Pool dev has an escalation ticket, so it is listed once, as the
	// ticket; the escalated run likewise. plan (no escalation) is listed
	// as a pool, since the controller started (clock start).
	assert.Equal(t, []string{"pool plan", "run " + bare.ID, "ticket " + esc.ID, "question " + q.ID, "decision " + prop.ID, "ticket " + poolEsc.ID}, got)

	items, err := c.conversations().AttentionItems(t.Context(), c.config())
	require.NoError(t, err)
	assert.Equal(t, "acme/widget", items[2].Repo)
	assert.Equal(t, "#7", items[2].Ref)
	assert.Equal(t, "https://github.com/acme/widget/issues/7", items[2].URL)
	assert.Equal(t, "ENG-5", items[3].Ref)
	assert.Equal(t, "https://linear.app/acme/issue/ENG-5", items[3].URL)
}

// TestOperatorGrant (#248): an operator-pool session can call each admin
// method the host-level operator needs across instances; a dev-pool
// session cannot call the granted ones.
func TestOperatorGrant(t *testing.T) {
	t.Parallel()
	// A prefixed repo instance and an operator chat pool with admin grants.
	packs := t.TempDir()
	packFile := filepath.Join(packs, "pack.cue")
	testutil.WriteText(t, packFile, `packs: {
  gh: {
    path: "."
    prefix: "acphost-"
    let V = vars
    vars: {repo: "gfx-labs/acphost", agent: "a"}
    pools: dev: {agent: V.agent, dir: "/tmp"}
    workflows: "pr-work": {
      repo: V.repo
      steps: [{id: "s", pool: "dev", title: "t", prompt: "p"}]
    }
  }
  op: {
    path: "."
    prefix: ""
    vars: agent: "a"
    pools: operator: {
      type: "chat"
      agent: "a"
      dir: "/tmp"
      admin: ["config-reload", "config-show", "session-list", "pool-list", "trigger-list", "attention"]
    }
  }
}
`)
	c, _ := rulesController(t, fmt.Sprintf(`projects:
  js: {}
agents:
  a: {command: x}
pack: %s
`, packFile))
	ctx := t.Context()
	type call func(context.Context, scope) (any, error)
	granted := map[string]call{
		// The gate only: a full reload needs a running controller.
		"config-reload": func(_ context.Context, sc scope) (any, error) {
			return nil, c.requireGrant(sc, "config-reload", "config reload")
		},
		"config-show": func(ctx context.Context, sc scope) (any, error) { return c.configShow(ctx, sc, struct{}{}) },
		"session-list": func(ctx context.Context, sc scope) (any, error) {
			return c.sessionList(ctx, sc, rpc.SessionListParams{})
		},
		"pool-list":    func(ctx context.Context, sc scope) (any, error) { return c.poolList(ctx, sc, rpc.PoolListParams{}) },
		"trigger-list": func(ctx context.Context, sc scope) (any, error) { return c.triggerList(ctx, sc, struct{}{}) },
		"attention":    func(ctx context.Context, sc scope) (any, error) { return c.attention(ctx, sc, struct{}{}) },
	}
	opSc := scope{actor: "js-op", session: "js-op", project: "js", pool: "operator"}
	devSc := scope{actor: "js-dev", session: "js-dev", project: "js", pool: "acphost-dev"}
	for name, f := range granted {
		_, err := f(ctx, opSc)
		require.NoError(t, err, "operator calls %s", name)
		_, err = f(ctx, devSc)
		require.ErrorIs(t, err, rpc.ErrForbidden, "dev cannot call %s", name)
	}
	// Runs need no grant: any session reads them.
	_, err := c.runList(ctx, opSc, rpc.RunListParams{})
	require.NoError(t, err)

	res, err := c.configShow(ctx, opSc, struct{}{})
	require.NoError(t, err)
	inst := res.(rpc.ConfigShowResult).Instances
	require.Len(t, inst, 2)
	assert.Equal(t, "acphost-", inst[0].Prefix)
	assert.Contains(t, inst[0].Workflows, "acphost-pr-work")
	assert.Equal(t, "gfx-labs/acphost", inst[0].Vars["repo"])
}

const activityYAML = `projects:
  js: {}
agents:
  fake: {command: /bin/false}
pools:
  dev: {agent: fake, dir: %q}
  plan: {agent: fake, dir: %q, admin: [activity]}
workflows:
  pr-work:
    vars: [issue]
    issue: issue
    repo: gfx-labs/jobshop
    steps:
      - {id: implement, pool: dev, title: "Implement #{{.issue}}", prompt: "do it"}
activity:
  window: 24h
  max_items: 3
  repos: [gfx-labs/acphost]
`

type fakeActivity struct {
	mu    sync.Mutex
	gh    map[string][]rpc.ActivityItem
	calls map[string]int
	err   error
}

func (f *fakeActivity) GitHub(_ context.Context, repo string, st *activity.RepoPoll) ([]rpc.ActivityItem, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls[repo]++
	if f.err != nil {
		return nil, f.err
	}
	st.EventsETag = "etag-" + repo
	return f.gh[repo], nil
}

func (f *fakeActivity) Linear(context.Context, string, time.Time) ([]rpc.ActivityItem, error) {
	return nil, nil
}

func activityController(t *testing.T) (*Controller, *scanClock, *fakeActivity) {
	t.Helper()
	c, clk, _ := subController(t)
	setConfig(t, c, fmt.Sprintf(activityYAML, c.root.Dir, c.root.Dir))
	c.activitySvc().Load()
	return c, clk, &fakeActivity{gh: map[string][]rpc.ActivityItem{}, calls: map[string]int{}}
}

func listActivity(t *testing.T, c *Controller, p rpc.ActivityListParams) rpc.ActivityListResult {
	t.Helper()
	v, err := c.activityList(t.Context(), scope{admin: true}, p)
	require.NoError(t, err)
	return v.(rpc.ActivityListResult)
}

func TestActivityGrant(t *testing.T) {
	t.Parallel()
	c, _, _ := activityController(t)
	_, err := c.activityList(t.Context(), scope{pool: "dev"}, rpc.ActivityListParams{})
	require.ErrorContains(t, err, "activity")
	_, err = c.activityList(t.Context(), scope{pool: "plan"}, rpc.ActivityListParams{})
	require.NoError(t, err)
}

// A GitHub token shape the default gitleaks rules detect, split so the
// literal is not a token in this file.
const fakeGHToken = "ghp_" + "Zx9Qw3Er5Ty7Ui9Op1As3Df5Gh7Jk9Lz1Xc3V"

// TestRedactOnWrite (#574): comments, reports and learnings holding a
// token are stored masked.
func TestRedactOnWrite(t *testing.T) {
	t.Parallel()
	c, _, _ := scanController(t)
	ctx := t.Context()
	step, _, sc := startWork(t, c, "r1")

	_, err := c.comment(ctx, sc, rpc.CommentParams{Body: "token " + fakeGHToken})
	require.NoError(t, err)
	cms := mustComments(t, c, step.ID)
	last := cms[len(cms)-1].Body
	assert.NotContains(t, last, fakeGHToken)
	assert.Contains(t, last, redact.Mask)

	_, err = c.report(ctx, sc, rpc.ReportParams{State: rpc.ReportProgress, Note: "used " + fakeGHToken})
	require.NoError(t, err)
	got := mustGet(t, c, step.ID)
	assert.NotContains(t, string(got.Meta), fakeGHToken)

	out, err := c.learnAdd(ctx, sc, rpc.LearnParams{Kind: domain.LearningWorkaround, Summary: "set " + fakeGHToken, Fix: "unset " + fakeGHToken})
	require.NoError(t, err)
	l := out.(domain.Learning)
	assert.NotContains(t, l.Summary+l.Fix, fakeGHToken)
	ls := learnings(t, c, store.LearningFilter{})
	for _, x := range ls {
		assert.NotContains(t, x.Summary+x.Fix, fakeGHToken)
	}
}

// TestRedactActivity: a masked write is recorded as redacted, without the
// secret.
func TestRedactActivity(t *testing.T) {
	t.Parallel()
	c, _, _ := activityController(t)
	c.redactWrite(scope{session: "js-s1"}, "comment on", "js-1", new("plain"))
	assert.Empty(t, listActivity(t, c, rpc.ActivityListParams{Kind: "redact"}).Items, "clean text records nothing")
	s := "x " + fakeGHToken
	c.redactWrite(scope{session: "js-s1"}, "comment on", "js-1", &s)
	res := listActivity(t, c, rpc.ActivityListParams{Kind: "redact"})
	require.Len(t, res.Items, 1)
	assert.True(t, res.Items[0].Redacted)
	b, _ := json.Marshal(res.Items[0])
	assert.NotContains(t, string(b), fakeGHToken)
}
