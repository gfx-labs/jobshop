package hooksvc_test

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooksvc"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite/sqlitetest"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func hookSignature(secret, body []byte) string {
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

func TestHookURLConfiguration(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	secret := []byte("topsecret")
	testutil.WriteFile(t, filepath.Join(dir, "sec"), secret, 0o600)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if !hmac.Equal([]byte(r.Header.Get("X-Jobshop-Signature-256")), []byte(hookSignature(secret, body))) {
			http.Error(w, "bad signature", http.StatusUnauthorized)
			return
		}
		_, _ = io.WriteString(w, `{"decision":"deny","reason":"remote says no"}`)
	}))
	t.Cleanup(srv.Close)

	svc := hooksvc.New(nil, hooksvc.Deps{Dir: dir, Log: testutil.DiscardLog()})
	cfg := &config.Config{
		Hooks: []config.Hook{{On: config.HookAction, URL: srv.URL, SecretFile: config.SecretPath("sec")}},
	}
	got := svc.Run(t.Context(), cfg, hooks.GuardEvent{On: config.HookAction, Action: "push"})
	assert.Equal(t, hooks.Answer{Decision: domain.GuardDeny, Reason: "remote says no"}, got)
}

// TestHookSandboxed (#810): a hook for an event of a sandboxed pool runs in
// that pool's bubblewrap sandbox so it cannot read a file outside its mounts.
func TestHookSandboxed(t *testing.T) {
	if err := exec.Command("bwrap", "--ro-bind", "/", "/", "--unshare-pid", "--dev", "/dev", "--proc", "/proc", "--", "true").Run(); err != nil {
		t.Skipf("bwrap does not work here: %v", err)
	}
	t.Parallel()
	dir := t.TempDir()
	secret := filepath.Join(t.TempDir(), "secret")
	testutil.WriteText(t, secret, "s3cret")
	cfgYAML := fmt.Sprintf(`projects:
  js: {}
agents:
  fake: {command: /bin/false}
pools:
  dev: {agent: fake, dir: %q, sandbox: {backend: bubblewrap, ro: %s}}
hooks:
  - on: action
    command: 'if cat %s >/dev/null 2>&1; then r=read; else r=hidden; fi; echo "{\"decision\":\"deny\",\"reason\":\"$r\"}"'
`, dir, "[/nix/store, /etc, /run/current-system, /bin, /usr/bin, /lib, /lib64, /usr/lib, /usr/lib64]", secret)
	testutil.WriteText(t, filepath.Join(dir, config.FileName), cfgYAML)
	cfg, err := config.Load(config.Root{Dir: dir})
	require.NoError(t, err)
	svc := hooksvc.New(nil, hooksvc.Deps{Dir: dir, Log: testutil.DiscardLog(), Exe: os.Executable})

	run := func(pool string) hooks.Answer {
		return svc.Run(context.Background(), cfg, hooks.GuardEvent{On: config.HookAction, Action: "push", Pool: pool})
	}
	assert.Equal(t, "hidden", run("dev").Reason, "sandboxed hook cannot read the secret")
	assert.Equal(t, "read", run("").Reason, "no pool: unsandboxed, reads it")
}

type storeTickets struct{ store.Store }

func (t storeTickets) Comments(ctx context.Context, id string) ([]domain.Comment, error) {
	return store.Comments(ctx, t.Store, id)
}

func (t storeTickets) OpenRun(ctx context.Context, wf, key string) (domain.Ticket, error) {
	return store.OpenRun(ctx, t.Store, wf, key)
}

func (t storeTickets) ReadSetCurrent(ctx context.Context, set map[string]int64) bool {
	return hooks.ReadSetCurrent(ctx, t.Store, set)
}

func (t storeTickets) Plan(ctx context.Context, rt *hooks.Runtime, key string, in hooks.Invocation, runs map[int]hooks.PreparedRun) (store.Graph, error) {
	return (hooks.Planner{Store: t.Store, Runs: runs}).Plan(ctx, rt, key, in)
}

func (t storeTickets) CheckPlan(ctx context.Context, rt *hooks.Runtime, in hooks.Invocation, a *domain.RunAutomation) error {
	return rt.CheckPlan(ctx, t.Store, in, a)
}

func (t storeTickets) CreateApproval(ctx context.Context, nt store.NewTicket) (domain.Ticket, error) {
	return store.Create(ctx, t.Store, "controller", nt)
}

func (t storeTickets) Comment(ctx context.Context, actor, id, body string) {
	_, _ = store.AddComment(ctx, t.Store, actor, id, body)
}

type hookChildReads struct {
	store.Store
	batches      []int
	points       []string
	pointFailure string
	batchFails   bool
}

var errHookChildRead = errors.New("child read failed")

func (s *hookChildReads) List(ctx context.Context, f store.Filter) ([]domain.Ticket, error) {
	if len(f.ParentIDs) > 0 {
		s.batches = append(s.batches, len(f.ParentIDs))
		if s.batchFails {
			return nil, errHookChildRead
		}
	}
	if f.ParentID != "" {
		s.points = append(s.points, f.ParentID)
		if f.ParentID == s.pointFailure {
			return nil, errHookChildRead
		}
	}
	return s.Store.List(ctx, f)
}

func hookFixtureTicket(t *testing.T, s store.Store, kind domain.Kind, parent string, fields any) domain.Ticket {
	t.Helper()
	b, err := json.Marshal(fields)
	require.NoError(t, err)
	ticket, err := store.Create(t.Context(), s, "controller", store.NewTicket{Project: "js", Title: "fixture", Kind: kind, ParentID: parent, Fields: b})
	require.NoError(t, err)
	return ticket
}

func pendingHookInvocations(t *testing.T, s store.Store) []hooks.Invocation {
	t.Helper()
	col, err := s.Collection(t.Context(), store.CollectionSpec{
		Name:  "hook_invocations",
		Index: []store.Field{{Name: "run", Path: "run"}, {Name: "trigger", Path: "trigger"}, {Name: "event", Path: "event.delivery"}},
	})
	require.NoError(t, err)
	rs, err := col.List(t.Context(), store.RecordFilter{States: []string{"pending"}, Limit: store.NoLimit})
	require.NoError(t, err)
	out := make([]hooks.Invocation, 0, len(rs))
	for _, r := range rs {
		var h hooks.Invocation
		require.NoError(t, json.Unmarshal(r.Value, &h))
		out = append(out, h)
	}
	return out
}

func TestEnqueueRunHookSnapshotsBatched(t *testing.T) {
	t.Parallel()
	st, clk := sqlitetest.Open(t)
	ctx := t.Context()
	s := &hookChildReads{Store: st}
	svc := hooksvc.New(storeTickets{s}, hooksvc.Deps{Log: testutil.DiscardLog(), Now: clk.Now})

	var runs []domain.Ticket
	var expectedFirst, expectedSecond, note domain.Ticket
	for i := range 34 {
		clk.Advance(time.Second)
		run := hookFixtureTicket(t, s, domain.KindRun, "", domain.RunFields{
			State: domain.RunRunning, Workflow: "w", Key: fmt.Sprint(i),
			Automation: &domain.RunAutomation{Digest: "digest", Version: 1, OnStepCompleted: "complete"},
		})
		runs = append(runs, run)
		if i != 0 && i != 33 {
			continue
		}
		// Create later before earlier and include a non-step child in the read set.
		later := hookFixtureTicket(t, s, domain.KindStep, run.ID, domain.StepFields{Run: run.ID, Step: "later", Index: 2})
		earlier := hookFixtureTicket(t, s, domain.KindStep, run.ID, domain.StepFields{Run: run.ID, Step: "earlier", Index: 1})
		later, err := store.Close(ctx, s, "controller", later.ID, nil, "done")
		require.NoError(t, err)
		earlier, err = store.Close(ctx, s, "controller", earlier.ID, nil, "done")
		require.NoError(t, err)
		if i == 0 {
			expectedFirst, expectedSecond = earlier, later
			note = hookFixtureTicket(t, s, domain.KindTask, run.ID, nil)
		}
	}
	require.NoError(t, svc.EnqueueRuns(ctx))
	assert.Equal(t, []int{32, 2}, s.batches)
	assert.Empty(t, s.points)
	hs := pendingHookInvocations(t, s)
	require.Len(t, hs, 2)
	first := hs[0]
	if first.Run != runs[0].ID {
		first = hs[1]
	}
	require.Equal(t, runs[0].ID, first.Run)
	assert.Equal(t, expectedFirst.ID, first.Step)
	assert.Equal(t, map[string]int64{runs[0].ID: runs[0].Revision, expectedFirst.ID: expectedFirst.Revision, expectedSecond.ID: expectedSecond.Revision, note.ID: note.Revision}, first.ReadSet)
	require.Len(t, first.RunInput.Steps, 2)
	assert.Equal(t, expectedFirst.ID, first.RunInput.Steps[0].TicketID)
	assert.Equal(t, expectedSecond.ID, first.RunInput.Steps[1].TicketID)
	require.NoError(t, svc.EnqueueRuns(ctx))
	assert.Len(t, pendingHookInvocations(t, s), 2, "repeat offers retain the same keys")

	title := "changed after snapshot"
	_, err := s.Update(ctx, "controller", note.ID, store.Update{Title: &title})
	require.NoError(t, err)
	state, err := svc.AdmitHook(ctx, nil, first)
	require.NoError(t, err)
	assert.Equal(t, "superseded", state, "a changed non-step child also invalidates the snapshot")
}

func TestEnqueueRunHookBatchFailurePreservesOffers(t *testing.T) {
	t.Parallel()
	st, clk := sqlitetest.Open(t)
	s := &hookChildReads{Store: st, batchFails: true}
	svc := hooksvc.New(storeTickets{s}, hooksvc.Deps{Log: testutil.DiscardLog(), Now: clk.Now})
	var runs []domain.Ticket
	for i := range 3 {
		clk.Advance(time.Second)
		runs = append(runs, hookFixtureTicket(t, s, domain.KindRun, "", domain.RunFields{
			State: domain.RunRunning, Workflow: "w", Key: fmt.Sprint(i),
			Automation: &domain.RunAutomation{Digest: "digest", OnStart: "start"},
		}))
	}
	s.pointFailure = runs[1].ID
	require.ErrorIs(t, svc.EnqueueRuns(t.Context()), errHookChildRead)
	assert.Equal(t, []int{3}, s.batches)
	assert.Equal(t, []string{runs[0].ID, runs[1].ID}, s.points)
	hs := pendingHookInvocations(t, s)
	require.Len(t, hs, 1)
	assert.Equal(t, runs[0].ID, hs[0].Run)
}
