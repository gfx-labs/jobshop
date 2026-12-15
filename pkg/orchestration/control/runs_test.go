package control_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control/controltest"
	packpkg "github.com/gfx-labs/jobshop/pkg/pack"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// runRoot starts a controller whose pools never spawn sessions, with a
// pack declaring a three-step workflow.
func runRoot(t *testing.T) *rpc.Client {
	t.Helper()
	return runRootLease(t, "", nil)
}

// runRootLease is runRoot with a lease (Go duration, "" for the default)
// and clock (nil for the real one).
func runRootLease(t *testing.T, lease string, clk clock.Clock) *rpc.Client {
	t.Helper()
	t.Parallel()
	dir := controltest.ShortDir(t)
	root := config.Root{Dir: dir}
	pack := filepath.Join(dir, "pk")
	require.NoError(t, os.MkdirAll(filepath.Join(pack, "prompts"), 0o750))
	testutil.WriteText(t, filepath.Join(pack, "prompts", "impl.md"), "Implement #{{.issue}} in {{.repo}}.\n")
	testutil.WriteText(t, filepath.Join(dir, packpkg.CUEFileName), `packs: pk: {
	path:   "pk"
	prefix: ""
	vars: {repo: "/src", review_pool: "refinery", dev_pool: "refinery"}
	workflows: {
		pr: {
			vars: ["issue"]
			issue:         "issue"
			repo:          "acme/widget"
			escalate_pool: "dev"
			steps: [
				{
					id:          "implement"
					pool:        "dev"
					retries:     3
					prompt_file: "prompts/impl.md"
					title:       "Implement #{{.issue}}"
				},
				{
					id:     "review"
					pool:   "refinery"
					prompt: "Review #{{.issue}}"
					title:  "Review #{{.issue}}"
				},
				{
					id:     "deploy"
					pool:   "refinery"
					prompt: "Deploy"
					title:  "Deploy #{{.issue}}"
				},
			]
		}
		routed: {
			vars: ["review_pool"]
			steps: [
				{
					id:     "review"
					pool:   "{{.review_pool}}"
					prompt: "Review"
					title:  "Review"
				},
			]
		}
		tiered: {
			vars: ["dev_pool"]
			steps: [
				{
					id:         "implement"
					pool:       "{{.dev_pool}}"
					retry_pool: "refinery"
					retries:    3
					prompt:     "Do"
					title:      "Do"
				},
				{
					id:     "review"
					pool:   "refinery"
					prompt: "Review"
					title:  "Review"
				},
			]
		}
		locked: {
			vars: ["pr"]
			steps: [
				{
					id:     "work"
					pool:   "dev"
					prompt: "Work"
					title:  "Work {{.pr}}"
					needs_resources: ["pr:acme#{{.pr}}", "emu"]
				},
			]
		}
		placed: {
			vars: ["pr", "risk"]
			steps: [
				{
					id:     "review"
					prompt: "Review"
					title:  "Review {{.pr}}"
					placement: {
						required: ["pr:acme#{{.pr}}"]
						prefer_for: "10m"
						options: [
							{
								pool: "refinery"
								resources: ["flagship"]
								weight: 100
							},
							{
								pool: "dev"
								resources: ["workhorse"]
								weight: 10
								when:   "{{.risk}} != 'high'"
							},
						]
					}
				},
			]
		}
		graph: {
			vars: ["issue"]
			steps: [
				{
					id:     "build"
					pool:   "dev"
					prompt: "b"
					title:  "Build #{{.issue}}"
				},
				{
					id:     "review"
					pool:   "refinery"
					prompt: "r"
					title:  "Review #{{.issue}}"
					needs: ["build"]
				},
				{
					id:     "device"
					pool:   "refinery"
					prompt: "d"
					title:  "Device #{{.issue}}"
					needs: ["build"]
				},
				{
					id:     "rollout"
					pool:   "dev"
					prompt: "o"
					title:  "Rollout #{{.issue}}"
					needs: ["review", "device"]
					when: {
						step:    "review"
						outcome: "approve"
					}
				},
				{
					id:     "accept"
					pool:   "dev"
					prompt: "a"
					title:  "Accept #{{.issue}}"
					when: {
						step:    "review"
						outcome: "approve"
					}
				},
			]
		}
	}
}
`)
	// A second pack instance's pool: a run var naming it fails the start (#880).
	other := filepath.Join(dir, "ox")
	require.NoError(t, os.MkdirAll(other, 0o750))
	testutil.WriteFile(t, filepath.Join(dir, "ox.cue"), fmt.Appendf(nil, `packs: ox: {path: "ox", prefix: "", pools: "ox-dev": {project: "js", agent: "fake", max_sessions: 0, dir: %q}}`, dir), 0o600)
	cfg := fmt.Sprintf(`pack: pack.cue
lease: %q
resources:
  pr: {keyed: true}
  emu: {max: 2}
  flagship: {max: 1}
  workhorse: {max: 4}
projects:
  js: {}
agents:
  fake:
    command: %q
pools:
  dev: {project: js, agent: fake, max_sessions: 0, dir: %q}
  refinery: {project: js, agent: fake, max_sessions: 0, dir: %q}
`, lease, os.Args[0], dir, dir)
	controltest.WriteConfig(t, root, cfg)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- control.Run(ctx, root, withPass(dir, control.Options{Tick: time.Hour, Clock: clk}))
	}()
	t.Cleanup(func() {
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			require.NoError(t, err)
		}
	})
	admin := dial(t, root.AdminSocket())
	if ch, ok := passChans.Load(dir); ok {
		passChans.Store(admin, ch)
	}
	return admin
}

func startRun(t *testing.T, admin *rpc.Client, p rpc.RunStartParams) rpc.RunResult {
	t.Helper()
	var r rpc.RunResult
	require.NoError(t, admin.Call(t.Context(), rpc.MethodRunStart, p, &r))
	return r
}

// readyIDs lists ready step tickets (escalation tasks are left out).
func readyIDs(t *testing.T, admin *rpc.Client) []string {
	t.Helper()
	var ts []domain.Ticket
	require.NoError(t, admin.Call(t.Context(), rpc.MethodReady, rpc.ReadyParams{Project: "js"}, &ts))
	out := []string{}
	for _, x := range ts {
		if x.Kind == domain.KindStep {
			out = append(out, x.ID)
		}
	}
	return out
}

func showRun(t *testing.T, admin *rpc.Client, id string) rpc.RunResult {
	t.Helper()
	var r rpc.RunResult
	require.NoError(t, admin.Call(t.Context(), rpc.MethodRunShow, rpc.IDParams{ID: id}, &r))
	return r
}

func closeStep(t *testing.T, admin *rpc.Client, id, res string) {
	t.Helper()
	require.NoError(t, admin.Call(t.Context(), rpc.MethodTicketClose, rpc.CloseParams{ID: id, Resolution: res}, nil))
}

func runState(t *testing.T, r rpc.RunResult) string {
	t.Helper()
	f, err := domain.DecodeFields[domain.RunFields](r.Run)
	require.NoError(t, err)
	return f.State
}

// TestRunStart creates the run and its steps in one graph: only step 1 is
// ready, templates are filled, meta carries the issue.
func TestDeskWork(t *testing.T) {
	admin := runRoot(t)
	r := startRun(t, admin, rpc.RunStartParams{Workflow: "pr", Vars: map[string]string{"issue": "42"}})
	for _, body := range []string{"first", "latest"} {
		require.NoError(t, admin.Call(t.Context(), rpc.MethodCommentAdd, rpc.CommentParams{ID: r.Run.ID, Body: body}, nil))
	}
	var w rpc.Work
	require.NoError(t, admin.Call(t.Context(), rpc.MethodDeskWork, rpc.DeskWorkParams{State: "running", Detail: true}, &w))
	require.Len(t, w.Runs, 1)
	d := w.Detail[r.Run.ID]
	require.Len(t, d.Steps, len(r.Steps))
	require.NotNil(t, d.Comment)
	assert.Equal(t, "latest", d.Comment.Body)
	var plain rpc.Work
	require.NoError(t, admin.Call(t.Context(), rpc.MethodDeskWork, rpc.DeskWorkParams{}, &plain))
	assert.Empty(t, plain.Detail)
}

func TestRunStart(t *testing.T) {
	admin := runRoot(t)
	r := startRun(t, admin, rpc.RunStartParams{Workflow: "pr", Vars: map[string]string{"issue": "42"}})

	assert.Equal(t, domain.KindRun, r.Run.Kind)
	assert.Empty(t, r.Run.Pool, "runs are never claimed")
	assert.Equal(t, domain.RunRunning, runState(t, r))
	require.Len(t, r.Steps, 3)
	s0 := r.Steps[0]
	assert.Equal(t, domain.KindStep, s0.Kind)
	assert.Equal(t, "dev", s0.Pool)
	assert.Equal(t, r.Run.ID, s0.ParentID)
	assert.Equal(t, "Implement #42", s0.Title)
	assert.Equal(t, "Implement #42 in /src.\n", s0.Body, "run vars and pack vars filled")
	assert.JSONEq(t, `{"github":{"repo":"acme/widget","issue":42}}`, string(s0.Meta))
	assert.JSONEq(t, `{"github":{"repo":"acme/widget","issue":42}}`, string(r.Run.Meta))
	sf, err := domain.DecodeFields[domain.StepFields](s0)
	require.NoError(t, err)
	assert.Equal(t, domain.StepFields{Run: r.Run.ID, Step: "implement", Index: 0, Retries: 3}, sf)
	sf, err = domain.DecodeFields[domain.StepFields](r.Steps[1])
	require.NoError(t, err)
	assert.Equal(t, config.DefaultStepRetries, sf.Retries)

	assert.Equal(t, []string{s0.ID}, readyIDs(t, admin), "only the first step is ready")
	closeStep(t, admin, s0.ID, "done")
	assert.Equal(t, []string{r.Steps[1].ID}, readyIDs(t, admin))

	var runs []domain.Ticket
	require.NoError(t, admin.Call(t.Context(), rpc.MethodRunList, rpc.RunListParams{State: domain.RunRunning}, &runs))
	require.Len(t, runs, 1)
	assert.Equal(t, r.Run.ID, runs[0].ID)
}

// TestRunStepPoolVar routes one workflow's step to two pools by a run
// var, defaults it from pack vars and rejects an unknown pool (#384).
func TestRunStepPoolVar(t *testing.T) {
	admin := runRoot(t)
	r := startRun(t, admin, rpc.RunStartParams{Workflow: "routed", Vars: map[string]string{"review_pool": "dev"}})
	assert.Equal(t, "dev", r.Steps[0].Pool)
	assert.Equal(t, "dev", showRun(t, admin, r.Run.ID).Steps[0].Pool)
	r = startRun(t, admin, rpc.RunStartParams{Workflow: "routed"})
	assert.Equal(t, "refinery", r.Steps[0].Pool, "pack var default")

	err := admin.Call(t.Context(), rpc.MethodRunStart, rpc.RunStartParams{Workflow: "routed", Vars: map[string]string{"review_pool": "nope"}}, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), `unknown pool "nope"`)
	var runs []domain.Ticket
	require.NoError(t, admin.Call(t.Context(), rpc.MethodRunList, rpc.RunListParams{}, &runs))
	assert.Len(t, runs, 2, "a bad pool creates no ticket")
}

// TestRunRetryPool: a step routed to a cheaper pool moves to its
// retry_pool after a failed attempt or a review resume, and never back
// (JOB-59). A step already on its retry pool stays put.
func TestRunRetryPool(t *testing.T) {
	admin := runRoot(t)
	r := startRun(t, admin, rpc.RunStartParams{Workflow: "tiered", Vars: map[string]string{"dev_pool": "dev"}})
	require.Equal(t, "dev", r.Steps[0].Pool)
	sf, err := domain.DecodeFields[domain.StepFields](r.Steps[0])
	require.NoError(t, err)
	assert.Equal(t, "refinery", sf.RetryPool)

	closeStep(t, admin, r.Steps[0].ID, "failed")
	got := showRun(t, admin, r.Run.ID)
	assert.Equal(t, domain.StatusOpen, got.Steps[0].Status)
	assert.Equal(t, "refinery", got.Steps[0].Pool, "failed attempt escalates")
	closeStep(t, admin, r.Steps[0].ID, "failed")
	assert.Equal(t, "refinery", showRun(t, admin, r.Run.ID).Steps[0].Pool, "never back down")

	// A review resume of a finished step on the cheap pool escalates it.
	r = startRun(t, admin, rpc.RunStartParams{Workflow: "tiered", Vars: map[string]string{"dev_pool": "dev"}})
	closeStep(t, admin, r.Steps[0].ID, "done")
	require.NoError(t, admin.Call(t.Context(), rpc.MethodRunResume, rpc.RunResumeParams{ID: r.Run.ID, Step: "implement"}, &got))
	assert.Equal(t, domain.StatusOpen, got.Steps[0].Status)
	assert.Equal(t, "refinery", got.Steps[0].Pool)

	// Started on the retry pool (the pack default): nothing to move.
	r = startRun(t, admin, rpc.RunStartParams{Workflow: "tiered"})
	assert.Equal(t, "refinery", r.Steps[0].Pool)
	sf, err = domain.DecodeFields[domain.StepFields](r.Steps[0])
	require.NoError(t, err)
	assert.Empty(t, sf.RetryPool)

	err = admin.Call(t.Context(), rpc.MethodRunStart, rpc.RunStartParams{Workflow: "tiered", Vars: map[string]string{"dev_pool": "nope"}}, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), `unknown pool "nope"`)
}

// TestRunStepResources: needs_resources is filled from run vars, and a
// keyed pr resource lets one step per PR be ready at a time (#400).
func TestRunStepResources(t *testing.T) {
	admin := runRoot(t)
	a := startRun(t, admin, rpc.RunStartParams{Workflow: "locked", Vars: map[string]string{"pr": "1"}})
	b := startRun(t, admin, rpc.RunStartParams{Workflow: "locked", Vars: map[string]string{"pr": "1"}})
	c := startRun(t, admin, rpc.RunStartParams{Workflow: "locked", Vars: map[string]string{"pr": "2"}})
	sf, err := domain.DecodeFields[domain.StepFields](a.Steps[0])
	require.NoError(t, err)
	assert.Equal(t, []string{"pr:acme#1", "emu"}, sf.Resources)

	require.NoError(t, admin.Call(t.Context(), rpc.MethodClaim, rpc.ClaimParams{ID: a.Steps[0].ID, Holder: "s1"}, nil))
	assert.ElementsMatch(t, []string{c.Steps[0].ID}, readyIDs(t, admin), "pr 1 is held; pr 2 is free")
	require.NoError(t, admin.Call(t.Context(), rpc.MethodClaim, rpc.ClaimParams{ID: c.Steps[0].ID, Holder: "s2"}, nil))
	assert.Empty(t, readyIDs(t, admin), "emu (max 2) is full too")
	// run show says what b waits on (#408).
	assert.Equal(t, []domain.ResourceWait{{Ticket: b.Steps[0].ID, Key: "emu", Held: 2, Capacity: 2}}, showRun(t, admin, b.Run.ID).Waits)
	assert.Empty(t, showRun(t, admin, a.Run.ID).Waits, "a holds its slots")

	closeStep(t, admin, a.Steps[0].ID, "done")
	assert.Equal(t, []string{b.Steps[0].ID}, readyIDs(t, admin), "closing frees pr 1 and an emu slot")
}

// TestRunPlacement: a low-risk step falls back to its lower option only
// after prefer_for, and back up when the top option frees; a high-risk
// step never falls back (#409).
func TestRunPlacement(t *testing.T) {
	clk := clock.NewFake(time.Date(2026, 11, 4, 12, 0, 0, 0, time.UTC))
	admin := runRootLease(t, "", clk)
	hog := startRun(t, admin, rpc.RunStartParams{Workflow: "placed", Vars: map[string]string{"pr": "1", "risk": "low"}})
	low := startRun(t, admin, rpc.RunStartParams{Workflow: "placed", Vars: map[string]string{"pr": "2", "risk": "low"}})
	high := startRun(t, admin, rpc.RunStartParams{Workflow: "placed", Vars: map[string]string{"pr": "3", "risk": "high"}})
	placement := func(id string) (string, *domain.StepPlacement) {
		r := showRun(t, admin, id)
		sf, err := domain.DecodeFields[domain.StepFields](r.Steps[0])
		require.NoError(t, err)
		return r.Steps[0].Pool, sf.Placement
	}
	pool, p := placement(high.Run.ID)
	assert.Equal(t, "refinery", pool)
	require.Len(t, p.Options, 1, "high risk drops the workhorse option")
	pool, p = placement(low.Run.ID)
	assert.Equal(t, "refinery", pool, "starts on the top option")
	assert.Equal(t, []string{"pr:acme#2", "flagship"}, p.Options[0].Resources)

	// hog takes the only flagship slot.
	require.NoError(t, admin.Call(t.Context(), rpc.MethodClaim, rpc.ClaimParams{ID: hog.Steps[0].ID, Holder: "s1"}, nil))
	pass(t, admin, 2)
	pool, _ = placement(low.Run.ID)
	assert.Equal(t, "refinery", pool, "holds out for flagship during prefer_for")

	clk.Advance(11 * time.Minute)
	passUntil(t, admin, func() bool { pool, _ = placement(low.Run.ID); return pool == "dev" }, "falls back after prefer_for")
	_, p = placement(low.Run.ID)
	assert.True(t, p.Fallback())
	assert.Equal(t, []string{"pr:acme#2", "workhorse"}, p.Options[p.Chosen].Resources)
	assert.Contains(t, readyIDs(t, admin), low.Steps[0].ID, "workhorse is free")
	pool, _ = placement(high.Run.ID)
	assert.Equal(t, "refinery", pool, "high risk never falls back")
	assert.NotContains(t, readyIDs(t, admin), high.Steps[0].ID)

	// Flagship frees before low is claimed: it moves back up.
	closeStep(t, admin, hog.Steps[0].ID, "done")
	passUntil(t, admin, func() bool { pool, _ = placement(low.Run.ID); return pool == "refinery" }, "back on flagship once free")
}

func TestRunStartErrors(t *testing.T) {
	admin := runRoot(t)
	for _, tt := range []struct {
		name string
		p    rpc.RunStartParams
		want string
	}{
		{"unknown workflow", rpc.RunStartParams{Workflow: "nope"}, `unknown workflow "nope"`},
		{"missing var", rpc.RunStartParams{Workflow: "pr"}, "needs var issue"},
		{"empty var", rpc.RunStartParams{Workflow: "pr", Vars: map[string]string{"issue": " "}, Key: "issue-"}, "var issue is empty"},
		{"unknown var", rpc.RunStartParams{Workflow: "pr", Vars: map[string]string{"issue": "1", "x": "2"}}, `no var "x"`},
		{"other project", rpc.RunStartParams{Workflow: "pr", Vars: map[string]string{"issue": "1"}, Project: "zz"}, "runs in project js"},
		{"other instance pool", rpc.RunStartParams{Workflow: "tiered", Vars: map[string]string{"dev_pool": "ox-dev"}}, `pool "ox-dev" belongs to pack instance`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := admin.Call(t.Context(), rpc.MethodRunStart, tt.p, nil)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.want)
		})
	}
	err := admin.Call(t.Context(), rpc.MethodTicketCreate, rpc.CreateParams{Title: "x", Kind: domain.KindStep}, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "run start")
}

// TestRunStartAfter creates the outside blocker with the run, so the
// second run's first step is never ready before the first run is done
// (#149).
func TestRunStartAfter(t *testing.T) {
	admin := runRoot(t)
	a := startRun(t, admin, rpc.RunStartParams{Workflow: "pr", Vars: map[string]string{"issue": "1"}})
	b := startRun(t, admin, rpc.RunStartParams{Workflow: "pr", Vars: map[string]string{"issue": "2"}, After: []string{a.Run.ID}})
	assert.Equal(t, []string{a.Steps[0].ID}, readyIDs(t, admin), "b waits on run a")
	for _, s := range a.Steps {
		closeStep(t, admin, s.ID, "done")
	}
	assert.Equal(t, []string{b.Steps[0].ID}, readyIDs(t, admin))

	err := admin.Call(t.Context(), rpc.MethodRunStart, rpc.RunStartParams{Workflow: "pr", Vars: map[string]string{"issue": "3"}, After: []string{"js-nope"}}, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "after js-nope")
}

// TestRunKeyDedup returns the open run for a repeated key, and starts a
// new one once that run is closed.
func TestRunKeyDedup(t *testing.T) {
	admin := runRoot(t)
	p := rpc.RunStartParams{Workflow: "pr", Vars: map[string]string{"issue": "7"}, Key: "sha1"}
	a := startRun(t, admin, p)
	b := startRun(t, admin, p)
	assert.Equal(t, a.Run.ID, b.Run.ID)
	assert.True(t, b.Existing)
	assert.False(t, a.Existing)
	other := startRun(t, admin, rpc.RunStartParams{Workflow: "pr", Vars: map[string]string{"issue": "7"}, Key: "sha2"})
	assert.NotEqual(t, a.Run.ID, other.Run.ID)

	require.NoError(t, admin.Call(t.Context(), rpc.MethodRunCancel, rpc.IDParams{ID: a.Run.ID}, nil))
	c := startRun(t, admin, p)
	assert.NotEqual(t, a.Run.ID, c.Run.ID)
	assert.False(t, c.Existing)
}

// TestRunCompletes closes the run done when its last step closes done.
func TestRunCompletes(t *testing.T) {
	admin := runRoot(t)
	r := startRun(t, admin, rpc.RunStartParams{Workflow: "pr", Vars: map[string]string{"issue": "1"}})
	for i, s := range r.Steps {
		closeStep(t, admin, s.ID, "done")
		if i < len(r.Steps)-1 {
			got := showRun(t, admin, r.Run.ID)
			assert.Equal(t, domain.StatusOpen, got.Run.Status)
		}
	}
	got := showRun(t, admin, r.Run.ID)
	assert.Equal(t, domain.StatusClosed, got.Run.Status)
	assert.Equal(t, "done", got.Run.Resolution)
	assert.Equal(t, domain.RunDone, runState(t, got))
}

// TestRunCancel closes open steps and the run as cancelled.
func TestRunCancel(t *testing.T) {
	admin := runRoot(t)
	r := startRun(t, admin, rpc.RunStartParams{Workflow: "pr", Vars: map[string]string{"issue": "1"}})
	closeStep(t, admin, r.Steps[0].ID, "done")
	var got rpc.RunResult
	require.NoError(t, admin.Call(t.Context(), rpc.MethodRunCancel, rpc.IDParams{ID: r.Run.ID}, &got))
	assert.Equal(t, domain.StatusClosed, got.Run.Status)
	assert.Equal(t, domain.RunCancelled, got.Run.Resolution)
	assert.Equal(t, domain.RunCancelled, runState(t, got))
	assert.Equal(t, "done", got.Steps[0].Resolution, "finished steps keep their resolution")
	for _, s := range got.Steps[1:] {
		assert.Equal(t, domain.StatusClosed, s.Status)
		assert.Equal(t, domain.RunCancelled, s.Resolution)
	}
	assert.Empty(t, readyIDs(t, admin))
	err := admin.Call(t.Context(), rpc.MethodRunCancel, rpc.IDParams{ID: r.Run.ID}, nil)
	assert.Error(t, err, "cancel twice")
}

// TestRunResume escalates at the limit, then resume reopens the failed
// step with failures reset and the run back to running.
func TestRunResume(t *testing.T) {
	admin := runRoot(t)
	r := startRun(t, admin, rpc.RunStartParams{Workflow: "pr", Vars: map[string]string{"issue": "1"}})
	closeStep(t, admin, r.Steps[0].ID, "done")
	// review has the default 2 retries.
	closeStep(t, admin, r.Steps[1].ID, "failed")
	closeStep(t, admin, r.Steps[1].ID, "failed")
	got := showRun(t, admin, r.Run.ID)
	require.Equal(t, domain.RunNeedsHuman, runState(t, got))
	assert.Empty(t, readyIDs(t, admin), "later steps stay blocked")

	require.NoError(t, admin.Call(t.Context(), rpc.MethodRunResume, rpc.RunResumeParams{ID: r.Run.ID}, &got))
	assert.Equal(t, domain.RunRunning, runState(t, got))
	assert.Equal(t, domain.StatusOpen, got.Steps[1].Status)
	f, err := domain.DecodeFields[domain.StepFields](got.Steps[1])
	require.NoError(t, err)
	assert.Equal(t, 0, f.Failures)
	assert.Equal(t, []string{r.Steps[1].ID}, readyIDs(t, admin))

	// A resumed step gets its full retries again: one failure only reopens.
	closeStep(t, admin, r.Steps[1].ID, "failed")
	assert.Equal(t, domain.RunRunning, runState(t, showRun(t, admin, r.Run.ID)))

	// --step reopens a finished step; the step after it is blocked again.
	require.NoError(t, admin.Call(t.Context(), rpc.MethodRunResume, rpc.RunResumeParams{ID: r.Run.ID, Step: "implement"}, &got))
	assert.Equal(t, domain.StatusOpen, got.Steps[0].Status)
	assert.Equal(t, []string{r.Steps[0].ID}, readyIDs(t, admin))

	err = admin.Call(t.Context(), rpc.MethodRunResume, rpc.RunResumeParams{ID: r.Run.ID, Step: "nope"}, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), `no step "nope"`)
}

// TestSelfdevPRWork starts a pr-work shaped like packs/selfdev's as the
// planner does: three steps in dev, refinery, deploy-check, only
// implement ready, and a repeated start with the same key returns the
// same run.
func TestSelfdevPRWork(t *testing.T) {
	admin := selfdevRoot(t)
	p := rpc.RunStartParams{Workflow: "pr-work", Vars: map[string]string{"issue": "93"}, Key: "issue-93"}
	r := startRun(t, admin, p)
	require.Len(t, r.Steps, 3)
	var pools, titles []string
	for _, s := range r.Steps {
		pools = append(pools, s.Pool)
		titles = append(titles, s.Title)
		assert.JSONEq(t, `{"github":{"repo":"gfx-labs/jobshop","issue":93}}`, string(s.Meta))
	}
	assert.Equal(t, []string{"dev", "refinery", "deploy-check"}, pools)
	assert.Equal(t, "Implement #93", titles[0])
	assert.Contains(t, r.Steps[0].Body, "gh issue view 93 --comments")
	assert.Equal(t, []string{r.Steps[0].ID}, readyIDs(t, admin), "only implement is ready")

	again := startRun(t, admin, p)
	assert.True(t, again.Existing)
	assert.Equal(t, r.Run.ID, again.Run.ID)
}

// TestPostMergeOwnPool (#167): while one run's post-merge step is held
// waiting on a deploy, another run's review-merge is still claimable in
// the refinery pool.
func TestPostMergeOwnPool(t *testing.T) {
	admin := selfdevRoot(t)
	a := startRun(t, admin, rpc.RunStartParams{Workflow: "pr-work", Vars: map[string]string{"issue": "146"}, Key: "issue-146"})
	b := startRun(t, admin, rpc.RunStartParams{Workflow: "pr-work", Vars: map[string]string{"issue": "147"}, Key: "issue-147"})
	closeStep(t, admin, a.Steps[0].ID, "done")
	closeStep(t, admin, a.Steps[1].ID, "done")
	var held rpc.ClaimResult
	require.NoError(t, admin.Call(t.Context(), rpc.MethodClaim, rpc.ClaimParams{Project: "js", Pool: "deploy-check", Holder: "js-deploy"}, &held))
	require.Equal(t, a.Steps[2].ID, held.Ticket.ID, "post-merge is claimed in deploy-check")

	closeStep(t, admin, b.Steps[0].ID, "done")
	var cl rpc.ClaimResult
	require.NoError(t, admin.Call(t.Context(), rpc.MethodClaim, rpc.ClaimParams{Project: "js", Pool: "refinery", Holder: "js-refinery"}, &cl))
	assert.Equal(t, b.Steps[1].ID, cl.Ticket.ID, "review-merge is not queued behind the deploy wait")
}

// TestSelfdevDrill runs the escalation drill (#114): one failed close of
// its only step puts the run in needs_human and files the escalation.
func TestSelfdevDrill(t *testing.T) {
	admin := selfdevRoot(t)
	r := startRun(t, admin, rpc.RunStartParams{Workflow: "drill", Vars: map[string]string{"issue": "114"}, Key: "drill-test"})
	require.Len(t, r.Steps, 1)
	assert.Equal(t, "dev", r.Steps[0].Pool)
	assert.Contains(t, r.Steps[0].Body, "jobshop close -r failed")
	closeStep(t, admin, r.Steps[0].ID, "failed")

	assert.Equal(t, domain.RunNeedsHuman, runState(t, showRun(t, admin, r.Run.ID)))
	esc := escalations(t, admin, r.Run.ID)
	require.Len(t, esc, 1)
	assert.Equal(t, "plan", esc[0].Pool)
	assert.Contains(t, esc[0].Body, "Retry limit 1 reached")
}

// selfdevRoot starts a controller on a fixture pack shaped like
// packs/selfdev's pr-work and drill (JOB-2: not packs/, so pack edits do
// not break it) that starts no agents.
func selfdevRoot(t *testing.T) *rpc.Client {
	t.Helper()
	t.Parallel()
	dir := controltest.ShortDir(t)
	root := config.Root{Dir: dir}
	pack := filepath.Join(dir, "pack")
	require.NoError(t, os.MkdirAll(pack, 0o700))
	testutil.WriteText(t, filepath.Join(dir, packpkg.CUEFileName), `packs: pack: {
	path:   "pack"
	prefix: ""
	let V = vars
	vars: {checkout: "`+dir+`", agent: "fake"}
	pools: {
		dev: {
			agent:        V.agent
			repo:         V.checkout
			max_sessions: 0
		}
		plan: {
			agent:        V.agent
			repo:         V.checkout
			max_sessions: 0
		}
		refinery: {
			agent:        V.agent
			repo:         V.checkout
			max_sessions: 0
		}
		"deploy-check": {
			agent:        V.agent
			repo:         V.checkout
			max_sessions: 0
		}
	}
	workflows: {
		"pr-work": {
			vars: ["issue"]
			issue:         "issue"
			repo:          "gfx-labs/jobshop"
			escalate_pool: "plan"
			steps: [
				{
					id:      "implement"
					pool:    "dev"
					retries: 3
					title:   "Implement #{{.issue}}"
					prompt:  "gh issue view {{.issue}} --comments"
				},
				{
					id:      "review-merge"
					pool:    "refinery"
					retries: 2
					title:   "Merge #{{.issue}}"
					prompt:  "merge"
				},
				{
					id:      "post-merge"
					pool:    "deploy-check"
					retries: 2
					title:   "Deploy #{{.issue}}"
					prompt:  "deploy"
				},
			]
		}
		drill: {
			vars: ["issue"]
			issue:         "issue"
			repo:          "gfx-labs/jobshop"
			escalate_pool: "plan"
			steps: [
				{
					id:      "fail"
					pool:    "dev"
					retries: 1
					title:   "Drill #{{.issue}}"
					prompt:  "jobshop close -r failed"
				},
			]
		}
	}
}
`)
	cfg := fmt.Sprintf("pack: pack.cue\nprojects: {js: {}}\nagents: {fake: {command: %q}}\n", os.Args[0])
	controltest.WriteConfig(t, root, cfg)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- control.Run(ctx, root, control.Options{Tick: time.Hour}) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			require.NoError(t, err)
		}
	})
	return dial(t, root.AdminSocket())
}

// TestRunShowStepPRLinks: a PR opened after the run started is a run link
// once a step records it, by a wait on it or a "PR <url>" comment. An issue
// number or a casual mention is not (JOB-131).
func TestRunShowStepPRLinks(t *testing.T) {
	admin := runRoot(t)
	r := startRun(t, admin, rpc.RunStartParams{Workflow: "pr", Vars: map[string]string{"issue": "42"}})
	step := r.Steps[0].ID
	links := func() []string { return showRun(t, admin, r.Run.ID).Links }
	state := func() string { return showRun(t, admin, r.Run.ID).PRState }
	assert.NotContains(t, strings.Join(links(), " "), "/pull/", "no PR yet, none invented")
	assert.Equal(t, rpc.PRNone, state(), "the lookup worked and found no PR")

	comment := func(body string) {
		t.Helper()
		require.NoError(t, admin.Call(t.Context(), rpc.MethodCommentAdd, rpc.CommentParams{ID: step, Body: body}, nil))
	}
	comment("see also https://github.com/acme/widget/pull/99 for context")
	assert.NotContains(t, strings.Join(links(), " "), "/pull/99", "a mention is not the run's PR")
	assert.Equal(t, rpc.PRNone, state(), "a mention is not a link")

	comment("PR https://github.com/acme/widget/pull/7 head abc123")
	assert.Contains(t, links(), "https://github.com/acme/widget/pull/7")
	assert.Equal(t, rpc.PRLinked, state())

	require.NoError(t, admin.Call(t.Context(), rpc.MethodWaitAdd, rpc.WaitAddParams{
		ID:     step,
		Conds:  []domain.WaitCond{{Type: domain.WaitChecks, Repo: "acme/widget", PR: 8, State: "success"}},
		Reason: "CI",
	}, nil))
	got := links()
	assert.Contains(t, got, "https://github.com/acme/widget/pull/7")
	assert.Contains(t, got, "https://github.com/acme/widget/pull/8", "several PRs, each linked")
	assert.NotContains(t, got, "https://github.com/acme/widget/pull/99")
}

// TestRunListWorkflowKey: workflow and key are exact filters that combine
// with each other and with state, and closed runs are listed.
func TestRunListWorkflowKey(t *testing.T) {
	admin := runRoot(t)
	pr1 := startRun(t, admin, rpc.RunStartParams{Workflow: "pr", Vars: map[string]string{"issue": "1"}, Key: "shared"})
	pr2 := startRun(t, admin, rpc.RunStartParams{Workflow: "pr", Vars: map[string]string{"issue": "2"}, Key: "issue-2"})
	tiered := startRun(t, admin, rpc.RunStartParams{Workflow: "tiered", Vars: map[string]string{"dev_pool": "dev"}, Key: "shared"})
	require.NoError(t, admin.Call(t.Context(), rpc.MethodRunCancel, rpc.IDParams{ID: pr2.Run.ID}, nil))

	ids := func(p rpc.RunListParams) []string {
		var runs []domain.Ticket
		require.NoError(t, admin.Call(t.Context(), rpc.MethodRunList, p, &runs))
		out := []string{}
		for _, r := range runs {
			out = append(out, r.ID)
		}
		return out
	}
	assert.Equal(t, []string{pr2.Run.ID, pr1.Run.ID}, ids(rpc.RunListParams{Workflow: "pr"}), "newest first, closed included")
	assert.Equal(t, []string{tiered.Run.ID}, ids(rpc.RunListParams{Workflow: "tiered"}))
	assert.Equal(t, []string{tiered.Run.ID, pr1.Run.ID}, ids(rpc.RunListParams{Key: "shared"}))
	assert.Equal(t, []string{pr2.Run.ID}, ids(rpc.RunListParams{Key: "issue-2"}), "closed run found by key")
	assert.Equal(t, []string{pr1.Run.ID}, ids(rpc.RunListParams{Workflow: "pr", Key: "shared"}))
	assert.Empty(t, ids(rpc.RunListParams{Workflow: "tiered", Key: "issue-2"}))
	assert.Equal(t, []string{pr1.Run.ID}, ids(rpc.RunListParams{Workflow: "pr", State: domain.RunRunning}))
	assert.Empty(t, ids(rpc.RunListParams{Key: "shared", State: domain.RunDone}))
	assert.Empty(t, ids(rpc.RunListParams{Workflow: "nope"}))
}

// TestRunListOpen: state open lists running and needs_human runs, not
// done or cancelled ones (#1353).
func TestRunListOpen(t *testing.T) {
	admin := runRoot(t)
	running := startRun(t, admin, rpc.RunStartParams{Workflow: "pr", Vars: map[string]string{"issue": "1"}})
	stuck := startRun(t, admin, rpc.RunStartParams{Workflow: "pr", Vars: map[string]string{"issue": "2"}})
	cancelled := startRun(t, admin, rpc.RunStartParams{Workflow: "pr", Vars: map[string]string{"issue": "3"}})
	finished := startRun(t, admin, rpc.RunStartParams{Workflow: "pr", Vars: map[string]string{"issue": "4"}})
	closeStep(t, admin, stuck.Steps[0].ID, "done")
	closeStep(t, admin, stuck.Steps[1].ID, "failed")
	closeStep(t, admin, stuck.Steps[1].ID, "failed")
	require.Equal(t, domain.RunNeedsHuman, runState(t, showRun(t, admin, stuck.Run.ID)))
	require.NoError(t, admin.Call(t.Context(), rpc.MethodRunCancel, rpc.IDParams{ID: cancelled.Run.ID}, nil))
	for _, s := range finished.Steps {
		closeStep(t, admin, s.ID, "done")
	}
	require.Equal(t, domain.RunDone, runState(t, showRun(t, admin, finished.Run.ID)))

	var runs []domain.Ticket
	require.NoError(t, admin.Call(t.Context(), rpc.MethodRunList, rpc.RunListParams{State: "open"}, &runs))
	got := []string{}
	for _, r := range runs {
		got = append(got, r.ID)
	}
	assert.Equal(t, []string{stuck.Run.ID, running.Run.ID}, got)
}
