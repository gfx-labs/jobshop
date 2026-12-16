package control

import (
	"context"
	"crypto/hmac"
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

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/orchestration/stepexec"
	"github.com/gfx-labs/jobshop/pkg/orchestration/workflow"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/testutil"
)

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

	cfg := &config.Config{
		Hooks: []config.Hook{{On: config.HookAction, URL: srv.URL, SecretFile: config.SecretPath("sec")}},
	}
	c := fixtureController(t, config.Root{Dir: dir}, cfg, nil, nil)
	got := c.runHooks(t.Context(), cfg, hooks.GuardEvent{On: config.HookAction, Action: "push"})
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
	root := config.Root{Dir: dir}
	cfg := loadConfig(t, root)
	c := fixtureController(t, root, cfg, nil, nil)

	run := func(pool string) hooks.Answer {
		return c.runHooks(context.Background(), cfg, hooks.GuardEvent{On: config.HookAction, Action: "push", Pool: pool})
	}
	assert.Equal(t, "hidden", run("dev").Reason, "sandboxed hook cannot read the secret")
	assert.Equal(t, "read", run("").Reason, "no pool: unsandboxed, reads it")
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
	clk := newScanClock(time.Date(2026, 11, 2, 8, 0, 0, 0, time.UTC))
	c := fixtureController(t, config.Root{Dir: t.TempDir()}, &config.Config{}, clk, nil)
	s := &hookChildReads{Store: c.store}
	c.store = s
	ctx := t.Context()

	var runs []domain.Ticket
	var expectedFirst, expectedSecond, note domain.Ticket
	for i := range 34 {
		clk.advance(time.Second)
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
	require.NoError(t, c.enqueueHookRuns(ctx))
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
	require.NoError(t, c.enqueueHookRuns(ctx))
	assert.Len(t, pendingHookInvocations(t, s), 2, "repeat offers retain the same keys")

	title := "changed after snapshot"
	_, err := s.Update(ctx, "controller", note.ID, store.Update{Title: &title})
	require.NoError(t, err)
	state, err := hookHost{c}.AdmitHook(ctx, nil, first)
	require.NoError(t, err)
	assert.Equal(t, "superseded", state, "a changed non-step child also invalidates the snapshot")
}

func TestEnqueueRunHookBatchFailurePreservesOffers(t *testing.T) {
	t.Parallel()
	clk := newScanClock(time.Date(2026, 11, 2, 8, 0, 0, 0, time.UTC))
	c := fixtureController(t, config.Root{Dir: t.TempDir()}, &config.Config{}, clk, nil)
	s := &hookChildReads{Store: c.store, batchFails: true}
	c.store = s
	var runs []domain.Ticket
	for i := range 3 {
		clk.advance(time.Second)
		runs = append(runs, hookFixtureTicket(t, s, domain.KindRun, "", domain.RunFields{
			State: domain.RunRunning, Workflow: "w", Key: fmt.Sprint(i),
			Automation: &domain.RunAutomation{Digest: "digest", OnStart: "start"},
		}))
	}
	s.pointFailure = runs[1].ID
	require.ErrorIs(t, c.enqueueHookRuns(t.Context()), errHookChildRead)
	assert.Equal(t, []int{3}, s.batches)
	assert.Equal(t, []string{runs[0].ID, runs[1].ID}, s.points)
	hs := pendingHookInvocations(t, s)
	require.Len(t, hs, 1)
	assert.Equal(t, runs[0].ID, hs[0].Run)
}

func TestHookAppliedWakesPassOnlyForNewSteps(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	c := fixtureController(t, config.Root{Dir: dir}, &config.Config{}, nil, nil)
	c.offWake = make(chan struct{}, 1)
	ctx := t.Context()

	openRun := mkTicket(t, c, store.NewTicket{Kind: domain.KindRun, Title: "open", Fields: json.RawMessage(`{"workflow":"w","state":"running"}`)})
	closedRun := mkTicket(t, c, store.NewTicket{Kind: domain.KindRun, Title: "closed", Fields: json.RawMessage(`{"workflow":"w","state":"done"}`)})
	mustClose(t, c, "controller", closedRun.ID, "done")

	openDir := stepexec.RunDir(dir, openRun.ID)
	closedDir := stepexec.RunDir(dir, closedRun.ID)
	require.NoError(t, os.MkdirAll(openDir, 0o700))
	require.NoError(t, os.MkdirAll(closedDir, 0o700))

	hookHost{c}.HookApplied(ctx, hooks.Invocation{})
	hookHost{c}.HookApplied(ctx, hooks.Invocation{Run: openRun.ID, Plan: &store.Graph{}})
	assert.Empty(t, c.offWake, "no new tickets asks for no pass")
	assert.DirExists(t, openDir, "open run keeps run dir")
	pending := c.waits.Take()
	assert.False(t, pending.All)
	assert.True(t, pending.Subjects[workflow.RunSubject(openRun.ID)])

	hookHost{c}.HookApplied(ctx, hooks.Invocation{Run: closedRun.ID, Plan: &store.Graph{Tickets: []store.NewTicket{{ID: "a"}}}})
	assert.Len(t, c.offWake, 1, "new tickets ask for a pass")
	assert.NoDirExists(t, closedDir, "closed run removes run dir")
	pending = c.waits.Take()
	assert.True(t, pending.Subjects[workflow.RunSubject(closedRun.ID)])
}

func TestLinearClientSelection(t *testing.T) {
	t.Parallel()
	c := fixtureController(t, config.Root{Dir: t.TempDir()}, &config.Config{}, nil, nil)
	ctx := t.Context()

	_, err := hookHost{c}.LinearClient(ctx, "")
	require.ErrorContains(t, err, "no Linear identity configured")
	_, err = hookHost{c}.LinearClient(ctx, "ENG")
	require.ErrorContains(t, err, "no Linear identity covers team ENG")

	// A single Linear identity answers both an empty team and its own team.
	installConfig(t, c, &config.Config{Identities: map[string]config.Identity{
		"eng": {Kind: config.IdentityLinear, Workspace: "acme", APIURL: "https://eng.example", Teams: []string{"ENG"}},
	}})
	got, err := hookHost{c}.LinearClient(ctx, "")
	require.NoError(t, err)
	assert.Equal(t, "https://eng.example", got.URL)
	same, err := hookHost{c}.LinearClient(ctx, "ENG")
	require.NoError(t, err)
	assert.Same(t, got, same)
	_, err = hookHost{c}.LinearClient(ctx, "OPS")
	require.ErrorContains(t, err, "no Linear identity covers team OPS")

	// Multiple Linear identities require team= when unspecified.
	installConfig(t, c, &config.Config{Identities: map[string]config.Identity{
		"eng": {Kind: config.IdentityLinear, Workspace: "acme", APIURL: "https://eng.example", Teams: []string{"ENG"}},
		"ops": {Kind: config.IdentityLinear, Workspace: "acme", APIURL: "https://ops.example", Teams: []string{"OPS"}},
	}})
	ops, err := hookHost{c}.LinearClient(ctx, "OPS")
	require.NoError(t, err)
	assert.Equal(t, "https://ops.example", ops.URL)
	eng, err := hookHost{c}.LinearClient(ctx, "ENG")
	require.NoError(t, err)
	assert.Same(t, got, eng)
	assert.NotSame(t, ops, eng)

	_, err = hookHost{c}.LinearClient(ctx, "")
	require.ErrorContains(t, err, "pass team=")
	_, err = hookHost{c}.LinearClient(ctx, "SALES")
	require.ErrorContains(t, err, "no Linear identity covers team SALES")
}
