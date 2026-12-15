package control

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/identity"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const linearIntakeYAML = `projects:
  js: {}
agents:
  fake: {command: /bin/false}
identities:
  lin:
    kind: linear
    token_file: %[1]s/token
    workspace: acme
    teams: [ENG]
pools:
  dev: {agent: fake, dir: %[1]q}
  plan: {agent: fake, dir: %[1]q}
workflows:
  triage:
    vars: [signal, subject, detail]
    escalate_pool: plan
    steps:
      - {id: diagnose, pool: plan, retries: 1, title: "Finding {{.signal}} {{.subject}}", prompt: "x"}
  pr-work:
    vars: [issue]
    issue: issue
    repo: acme/app
    tracker: linear
    linear_workspace: acme
    steps:
      - {id: implement, pool: dev, title: "Implement {{.issue}}", prompt: x}
triggers:
  scan:
    when:
      scan:
        - {signal: linear_issue_no_run, team: ENG, states: "Todo, Backlog", labels: agent, skip_labels: "needs-human", poll: 5m}
    run:
      workflow: triage
      vars: {signal: "{{.signal}}", subject: "{{.subject}}", detail: "{{.detail}}"}
`

// TestLinearIntake (#287): a matching Linear issue with no run fires one
// triage run; skip-labeled, wrong-state, closed, unlabeled and
// already-running issues do not, and Linear is read once per poll.
func TestLinearIntake(t *testing.T) {
	t.Parallel()
	var reads atomic.Int32
	gql := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "lin_api_test" {
			_, _ = w.Write([]byte(`{"errors":[{"message":"Authentication required"}]}`))
			return
		}
		b, _ := io.ReadAll(r.Body)
		if strings.Contains(string(b), "issue(id:") {
			_, _ = w.Write([]byte(linearContextReply(b)))
			return
		}
		reads.Add(1)
		issue := func(id, state, typ, label string) string {
			return `{"identifier":"` + id + `","title":"t ` + id + `","url":"u","updatedAt":"2026-11-01T00:00:00Z","state":{"id":"s","name":"` + state + `","type":"` + typ + `"},"assignee":null,"labels":{"nodes":[{"name":"` + label + `"}]}}`
		}
		_, _ = w.Write([]byte(`{"data":{"issues":{"nodes":[` +
			issue("ENG-1", "Todo", "unstarted", "agent") + `,` +
			issue("ENG-2", "Todo", "unstarted", "Needs-Human") + `,` +
			issue("ENG-3", "In Review", "started", "agent") + `,` +
			issue("ENG-4", "Backlog", "backlog", "agent") + `,` +
			issue("ENG-5", "Todo", "unstarted", "other") + `,` +
			issue("ENG-6", "Todo", "completed", "agent") +
			`],"pageInfo":{"hasNextPage":false,"endCursor":null}}}}`))
	}))
	t.Cleanup(gql.Close)

	c, clk, dir := scanControllerYAML(t, linearIntakeYAML)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "token"), []byte("lin_api_test\n"), 0o600))
	c.minter, c.linearURL = identity.NewMinter(), gql.URL

	// ENG-4 already has an open run.
	_, err := c.startRun(t.Context(), c.config(), scope{admin: true, actor: "admin"}, rpc.RunStartParams{Workflow: "pr-work", Vars: map[string]string{"issue": "eng-4"}, Key: "linear-ENG-4"}, nil)
	require.NoError(t, err)

	assert.Equal(t, []string{"scan:linear_issue_no_run:ENG-1"}, findingKeys(t, c))
	assert.Equal(t, int32(1), reads.Load())

	c.runTriggers(t.Context(), c.config())
	scanRuns := func() []domain.Ticket {
		rs, err := c.store.List(t.Context(), store.Filter{Kind: domain.KindRun, Order: store.OrderNewest})
		require.NoError(t, err)
		var out []domain.Ticket
		for _, r := range rs {
			if f, _ := domain.DecodeFields[domain.RunFields](r); f.Workflow == "triage" {
				out = append(out, r)
			}
		}
		return out
	}
	rs := scanRuns()
	require.Len(t, rs, 1)
	f, err := domain.DecodeFields[domain.RunFields](rs[0])
	require.NoError(t, err)
	assert.Equal(t, "scan:linear_issue_no_run:ENG-1", f.Key)
	assert.Equal(t, "ENG-1", f.Vars["subject"])
	assert.Equal(t, int32(1), reads.Load(), "within the poll interval the cached read is used")

	c.runTriggers(t.Context(), c.config())
	assert.Len(t, scanRuns(), 1, "fires once: the open run holds the key")

	// triage starts pr-work with key linear-ENG-1; the issue then
	// has an open run and is no longer a finding, and the start repeats safely.
	for range 2 {
		_, err = c.startRun(t.Context(), c.config(), scope{admin: true, actor: "admin"}, rpc.RunStartParams{Workflow: "pr-work", Vars: map[string]string{"issue": "ENG-1"}, Key: "linear-ENG-1"}, nil)
		require.NoError(t, err)
	}
	clk.advance(6 * time.Minute)
	assert.Empty(t, findingKeys(t, c))
	assert.Equal(t, int32(2), reads.Load(), "re-read after the poll interval")
}

// linearContextReply answers a context read (JOB-68): ENG-7 is blocked in
// Linear, ENG-8 depends on an open GitHub issue (acme/lib#155), ENG-9 on
// a closed one; any other issue has neither.
func linearContextReply(body []byte) string {
	var q struct {
		Variables struct {
			ID string `json:"id"`
		} `json:"variables"`
	}
	_ = json.Unmarshal(body, &q)
	desc, inv := "", ""
	switch q.Variables.ID {
	case "ENG-7":
		inv = `{"type":"blocks","issue":{"identifier":"OPS-1","title":"x","state":{"name":"Todo","type":"unstarted"}}}`
	case "ENG-8":
		desc = "Depends on lib#155 (https://github.com/acme/lib/issues/155): x"
	case "ENG-9":
		desc = "Depends on acme/lib#154"
	}
	db, _ := json.Marshal(desc)
	return `{"data":{"issue":{"id":"i","identifier":"` + q.Variables.ID + `","title":"t","description":` + string(db) +
		`,"state":{"name":"Todo","type":"unstarted"},"team":{"key":"ENG"},"labels":{"nodes":[]},"children":{"nodes":[]},"relations":{"nodes":[]},"inverseRelations":{"nodes":[` + inv + `]},"comments":{"nodes":[]}}}}`
}

// TestLinearIntakeBlocked (JOB-68): an issue with an open Linear blocker
// or an open stated GitHub dependency is no finding; a closed dependency
// does not block.
func TestLinearIntakeBlocked(t *testing.T) {
	t.Parallel()
	gql := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if strings.Contains(string(b), "issue(id:") {
			_, _ = w.Write([]byte(linearContextReply(b)))
			return
		}
		issue := func(id string) string {
			return `{"identifier":"` + id + `","title":"t","url":"u","updatedAt":"2026-11-01T00:00:00Z","state":{"id":"s","name":"Todo","type":"unstarted"},"assignee":null,"labels":{"nodes":[{"name":"agent"}]}}`
		}
		_, _ = w.Write([]byte(`{"data":{"issues":{"nodes":[` + issue("ENG-7") + `,` + issue("ENG-8") + `,` + issue("ENG-9") +
			`],"pageInfo":{"hasNextPage":false,"endCursor":null}}}}`))
	}))
	t.Cleanup(gql.Close)
	c, _, dir := scanControllerYAML(t, linearIntakeYAML)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "token"), []byte("lin_api_test\n"), 0o600))
	c.minter, c.linearURL = identity.NewMinter(), gql.URL
	var asked []string
	c.ghIssueOpen = func(_ context.Context, d linear.GitHubDep) (bool, error) {
		asked = append(asked, d.String())
		return d.String() == "acme/lib#155", nil
	}
	assert.Equal(t, []string{"scan:linear_issue_no_run:ENG-9"}, findingKeys(t, c))
	assert.Equal(t, []string{"acme/lib#155", "acme/lib#154"}, asked, "bare repo takes the pr-work repo owner")
}

// TestLinearIntakeOff: no team, no Linear read; an unreachable Linear
// finds nothing instead of failing the trigger.
func TestLinearIntakeOff(t *testing.T) {
	t.Parallel()
	c, _, _ := scanControllerYAML(t, linearIntakeYAML)
	c.minter, c.linearURL = identity.NewMinter(), "http://127.0.0.1:1"
	found, err := c.signalLinearIssues(t.Context(), c.config(), config.ScanSignal{Signal: config.SignalLinearIssueNoRun})
	require.NoError(t, err)
	assert.Empty(t, found)
	found, err = c.signalLinearIssues(t.Context(), c.config(), config.ScanSignal{Signal: config.SignalLinearIssueNoRun, Team: "ENG"})
	require.NoError(t, err, "token file missing: logged, no finding")
	assert.Empty(t, found)
}

// TestLinearPlannerIntakeKey (#292): the planner and the intake
// triage both start pr-work with key linear-<KEY>, so whichever is
// second gets the first run, and the finding clears.
func TestLinearPlannerIntakeKey(t *testing.T) {
	t.Parallel()
	gql := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"data":{"issues":{"nodes":[{"identifier":"ENG-1","title":"t","url":"u","updatedAt":"2026-11-01T00:00:00Z","state":{"id":"s","name":"Todo","type":"unstarted"},"assignee":null,"labels":{"nodes":[{"name":"agent"}]}}],"pageInfo":{"hasNextPage":false,"endCursor":null}}}}`))
	}))
	t.Cleanup(gql.Close)
	c, clk, dir := scanControllerYAML(t, linearIntakeYAML)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "token"), []byte("lin_api_test\n"), 0o600))
	c.minter, c.linearURL = identity.NewMinter(), gql.URL
	require.Equal(t, []string{"scan:linear_issue_no_run:ENG-1"}, findingKeys(t, c))

	admin := scope{admin: true, actor: "admin"}
	start := func() domain.Ticket {
		res, err := c.startRun(t.Context(), c.config(), admin, rpc.RunStartParams{Workflow: "pr-work", Vars: map[string]string{"issue": "ENG-1"}, Key: "linear-ENG-1"}, nil)
		require.NoError(t, err)
		return res.(rpc.RunResult).Run
	}
	planner, intake := start(), start()
	assert.Equal(t, planner.ID, intake.ID, "one run for both starters")
	clk.advance(6 * time.Minute)
	assert.Empty(t, findingKeys(t, c), "the planner's run hides the issue from intake")
}

// TestLinearIntakeRunDuringScan (JOB-26): a Todo issue whose run the
// planner starts while Linear is being read creates no triage run,
// and with grace set an issue updated within it is skipped until it passes.
func TestLinearIntakeRunDuringScan(t *testing.T) {
	t.Parallel()
	var c *Controller
	var started atomic.Bool
	gql := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if started.CompareAndSwap(false, true) {
			_, err := c.startRun(r.Context(), c.config(), scope{admin: true, actor: "admin"}, rpc.RunStartParams{Workflow: "pr-work", Vars: map[string]string{"issue": "ENG-1"}, Key: "linear-ENG-1"}, nil)
			assert.NoError(t, err)
		}
		issue := func(id, updated string) string {
			return `{"identifier":"` + id + `","title":"t","url":"u","updatedAt":"` + updated + `","state":{"id":"s","name":"Todo","type":"unstarted"},"assignee":null,"labels":{"nodes":[{"name":"agent"}]}}`
		}
		_, _ = w.Write([]byte(`{"data":{"issues":{"nodes":[` +
			issue("ENG-1", "2026-11-01T00:00:00Z") + `,` +
			issue("ENG-2", "2026-11-02T07:58:00Z") +
			`],"pageInfo":{"hasNextPage":false,"endCursor":null}}}}`))
	}))
	t.Cleanup(gql.Close)

	c2, clk, dir := scanControllerYAML(t, strings.Replace(linearIntakeYAML, "poll: 5m}", "poll: 5m, grace: 5m}", 1))
	c = c2
	require.NoError(t, os.WriteFile(filepath.Join(dir, "token"), []byte("lin_api_test\n"), 0o600))
	c.minter, c.linearURL = identity.NewMinter(), gql.URL

	scanRuns := func() []string {
		rs, err := c.store.List(t.Context(), store.Filter{Kind: domain.KindRun})
		require.NoError(t, err)
		var out []string
		for _, r := range rs {
			if f, _ := domain.DecodeFields[domain.RunFields](r); f.Workflow == "triage" {
				out = append(out, f.Key)
			}
		}
		return out
	}
	c.runTriggers(t.Context(), c.config())
	assert.Empty(t, scanRuns(), "ENG-1 got a run during the scan, ENG-2 is inside the grace window")

	clk.advance(6 * time.Minute)
	c.runTriggers(t.Context(), c.config())
	assert.Equal(t, []string{"scan:linear_issue_no_run:ENG-2"}, scanRuns(), "past the grace window")
}

// TestLinearIssueRecheck (JOB-26): the fire-time recheck sees a run
// started after detection.
func TestLinearIssueRecheck(t *testing.T) {
	t.Parallel()
	c, _, _ := scanControllerYAML(t, linearIntakeYAML)
	busy, err := c.linearSvc().HasOpenRun(t.Context(), "eng-7")
	require.NoError(t, err)
	assert.False(t, busy)
	_, err = c.startRun(t.Context(), c.config(), scope{admin: true, actor: "admin"}, rpc.RunStartParams{Workflow: "pr-work", Vars: map[string]string{"issue": "ENG-7"}, Key: "linear-ENG-7"}, nil)
	require.NoError(t, err)
	busy, err = c.linearSvc().HasOpenRun(t.Context(), "eng-7")
	require.NoError(t, err)
	assert.True(t, busy)
}

// TestLinearIntakeRPC (JOB-121): linear.intake reports the states the
// team's linear_issue_no_run signals take, any state when one has none,
// and not watched for another team.
func TestLinearIntakeRPC(t *testing.T) {
	t.Parallel()
	sess := scope{session: "s1", actor: "s1"}
	c, _, _ := scanControllerYAML(t, linearIntakeYAML)
	res, err := c.linearIntakeRPC(t.Context(), sess, rpc.LinearIntakeParams{Team: "eng"})
	require.NoError(t, err)
	assert.Equal(t, rpc.LinearIntakeResult{Watched: true, States: []string{"Todo", "Backlog"}}, res)

	res, err = c.linearIntakeRPC(t.Context(), sess, rpc.LinearIntakeParams{Team: "OPS"})
	require.NoError(t, err)
	assert.Equal(t, rpc.LinearIntakeResult{}, res)

	_, err = c.linearIntakeRPC(t.Context(), sess, rpc.LinearIntakeParams{})
	require.ErrorIs(t, err, domain.ErrInvalid)

	c, _, _ = scanControllerYAML(t, strings.Replace(linearIntakeYAML, `states: "Todo, Backlog", `, "", 1))
	res, err = c.linearIntakeRPC(t.Context(), sess, rpc.LinearIntakeParams{Team: "ENG"})
	require.NoError(t, err)
	assert.Equal(t, rpc.LinearIntakeResult{Watched: true}, res)
}

// linearStartYAML is twoTrackersYAML with start on the signal and a skip
// label: the scan starts pr-work-linear itself (JOB-211).
var linearStartYAML = strings.Replace(twoTrackersYAML,
	"{signal: linear_issue_no_run, team: JOB, states: Todo, poll: 1m}",
	"{signal: linear_issue_no_run, team: JOB, states: Todo, skip_labels: Blocked, poll: 1m, start: pr-work-linear}", 1)

// TestLinearScanStart (JOB-211): an eligible Todo issue gets a
// pr-work-linear run keyed linear-<KEY> from the scan, with no triage run.
// Skip-labeled and already-running issues get none, and a second pass
// starts nothing new.
func TestLinearScanStart(t *testing.T) {
	t.Parallel()
	c, clk, dir := scanControllerYAML(t, linearStartYAML)
	ctx := t.Context()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "token"), []byte("lin_api_x\n"), 0o600))
	issue := func(key string, labels ...any) map[string]any {
		return map[string]any{"identifier": key, "title": "Issue " + key, "url": "u", "updatedAt": "2026-11-01T00:00:00Z", "state": map[string]any{"id": "s", "name": "Todo", "type": "unstarted"}, "assignee": nil, "labels": map[string]any{"nodes": labels}}
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		var q struct {
			Query string `json:"query"`
		}
		require.NoError(t, json.Unmarshal(b, &q))
		if strings.Contains(q.Query, "issues(") {
			_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"issues": map[string]any{
				"nodes": []any{
					issue("JOB-1"),
					issue("JOB-2", map[string]any{"name": "Blocked"}),
					issue("JOB-3"),
				},
				"pageInfo": map[string]any{"hasNextPage": false, "endCursor": nil},
			}}})
			return
		}
		_, _ = io.WriteString(w, `{"data":{}}`)
	}))
	t.Cleanup(srv.Close)
	c.minter, c.linearURL = identity.NewMinter(), srv.URL

	// The planner already started JOB-3 under the shared key.
	admin := scope{admin: true, actor: "admin"}
	pre, err := c.runStart(ctx, admin, rpc.RunStartParams{Workflow: "pr-work-linear", Vars: map[string]string{"issue": "JOB-3"}, Key: "linear-JOB-3", Force: true})
	require.NoError(t, err)

	runs := func() []domain.Ticket {
		rs, err := c.store.List(ctx, store.Filter{Kind: domain.KindRun})
		require.NoError(t, err)
		return rs
	}
	c.runTriggers(ctx, c.config())
	rs := runs()
	require.Len(t, rs, 2, "JOB-3's planner run and JOB-1's; JOB-2 is skipped")
	var got domain.Ticket
	for _, r := range rs {
		f, err := domain.DecodeFields[domain.RunFields](r)
		require.NoError(t, err)
		assert.Equal(t, "pr-work-linear", f.Workflow, "no triage run")
		if r.ID != pre.(rpc.RunResult).Run.ID {
			got = r
		}
	}
	f, err := domain.DecodeFields[domain.RunFields](got)
	require.NoError(t, err)
	assert.Equal(t, "linear-JOB-1", f.Key)
	assert.Equal(t, "JOB-1", metaString(got.Meta, "linear", "issue"))
	assert.Equal(t, "linear_issue_no_run:JOB-1", metaString(got.Meta, "trigger", "finding"))

	// Idempotent: the open runs hide both issues, so nothing starts again.
	c.runTriggers(ctx, c.config())
	clk.advance(2 * time.Minute)
	c.runTriggers(ctx, c.config())
	assert.Len(t, runs(), 2)

	// The same key started again returns the same run.
	again, err := c.runStart(ctx, admin, rpc.RunStartParams{Workflow: "pr-work-linear", Vars: map[string]string{"issue": "JOB-1"}, Key: "linear-JOB-1", Force: true})
	require.NoError(t, err)
	assert.Equal(t, got.ID, again.(rpc.RunResult).Run.ID)
}

// LinearClient picks the Linear identity covering the team, shares one
// client per identity, reads its key per request, and needs team= when
// more than one Linear identity exists.
func TestHookLinearClient(t *testing.T) {
	t.Parallel()
	c, _, dir := scanControllerYAML(t, `projects: {js: {}}
agents: {fake: {command: /bin/false}}
identities:
  eng: {kind: linear, token_file: %[1]s/eng, workspace: acme, teams: [ENG]}
  ops: {kind: linear, token_file: %[1]s/ops, workspace: acme, teams: [OPS]}
`)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "eng"), []byte("lin_api_eng\n"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "ops"), []byte("lin_api_ops\n"), 0o600))
	var auth []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth = append(auth, r.Header.Get("Authorization"))
		_, _ = w.Write([]byte(`{"data":{"viewer":{"id":"u","name":"bot"}}}`))
	}))
	t.Cleanup(srv.Close)
	c.minter, c.linearURL = identity.NewMinter(), srv.URL
	host := hookHost{c}

	ops, err := host.LinearClient(t.Context(), "OPS")
	require.NoError(t, err)
	_, err = ops.Viewer(t.Context())
	require.NoError(t, err)
	eng, err := host.LinearClient(t.Context(), "ENG")
	require.NoError(t, err)
	assert.NotSame(t, ops, eng)
	again, err := host.LinearClient(t.Context(), "ENG")
	require.NoError(t, err)
	assert.Same(t, eng, again, "one client per identity")
	assert.Same(t, eng, c.linearFor(c.config(), "eng"), "the controller's own callers share it")

	require.NoError(t, os.WriteFile(filepath.Join(dir, "eng"), []byte("lin_api_rotated\n"), 0o600))
	_, err = eng.Viewer(t.Context())
	require.NoError(t, err)
	assert.Equal(t, []string{"lin_api_ops", "lin_api_rotated"}, auth, "key read per request")

	_, err = host.LinearClient(t.Context(), "")
	require.ErrorContains(t, err, "pass team=")
	_, err = host.LinearClient(t.Context(), "SALES")
	require.ErrorContains(t, err, "no Linear identity covers team SALES")

	// An identity's api_url selects its endpoint over the controller default.
	var own int
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		own++
		_, _ = w.Write([]byte(`{"data":{"viewer":{"id":"u","name":"bot"}}}`))
	}))
	t.Cleanup(fake.Close)
	cfg := *c.config()
	cfg.Identities = maps.Clone(cfg.Identities)
	id := cfg.Identities["ops"]
	id.APIURL = fake.URL
	cfg.Identities["ops"] = id
	lc := *c.live.Load()
	lc.cfg = &cfg
	c.live.Store(&lc)
	moved, err := host.LinearClient(t.Context(), "OPS")
	require.NoError(t, err)
	assert.NotSame(t, ops, moved, "a changed endpoint replaces the cached client")
	_, err = moved.Viewer(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 1, own)
	assert.Len(t, auth, 2, "the default endpoint saw no further call")
}

const webhookSecret = "whsec"

const linearWebhookYAML = `projects:
  js: {}
agents:
  fake: {command: /bin/false}
identities:
  lapp:
    kind: linear-app
    client_id_file: %[1]s/cid
    client_secret_file: %[1]s/csecret
    webhook_secret_file: %[1]s/whsecret
    token_url: %[1]s/TOKENURL
    workspace: acme
    teams: [ENG]
linear:
  webhook_listen: 127.0.0.1:0
  ask_on_issue: true
pools:
  dev: {agent: fake, dir: %[1]q}
  plan: {agent: fake, dir: %[1]q}
subscriptions:
  resume_window: 24h
workflows:
  triage:
    vars: [signal, subject, detail]
    escalate_pool: plan
    steps:
      - {id: diagnose, pool: plan, retries: 1, title: "Finding {{.signal}} {{.subject}}", prompt: x}
  pr-work:
    vars: [issue]
    issue: issue
    repo: acme/app
    tracker: linear
    linear_workspace: acme
    steps:
      - {id: implement, pool: dev, title: "Implement {{.issue}}", prompt: x}
triggers:
  scan:
    when:
      scan:
        - {signal: linear_issue_no_run, team: ENG, states: Todo, poll: 1h}
    run:
      workflow: triage
      vars: {signal: "{{.signal}}", subject: "{{.subject}}", detail: "{{.detail}}"}
`

// webhookLinear is a fake Linear for the webhook tests: an OAuth token
// endpoint, viewer (the App, org-1), a team list that is empty until
// listed is set, and askLinear for the rest.
type webhookLinear struct {
	mu     sync.Mutex
	listed bool
	ask    *askLinear
	// sessions are agent session id -> status; answered records replies.
	sessions map[string]string
	answered []string
}

func (f *webhookLinear) serve(t *testing.T) *httptest.Server {
	inner := f.ask.handler(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/token" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"access_token":"oauth-tok","expires_in":3600}`)
			return
		}
		b, _ := io.ReadAll(r.Body)
		switch {
		case bytes.Contains(b, []byte("agentSessions(")):
			f.mu.Lock()
			var nodes []any
			for id, st := range f.sessions {
				nodes = append(nodes, map[string]any{
					"id": id, "status": st, "appUser": map[string]any{"id": "app-user"},
					"issue": map[string]any{"identifier": "ENG-5", "team": map[string]any{"id": "t", "key": "ENG"}},
				})
			}
			f.mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"viewer": map[string]any{"id": "app-user"}, "agentSessions": map[string]any{"nodes": nodes}}})
			return
		case bytes.Contains(b, []byte("agentActivityCreate")):
			var req struct {
				Variables struct {
					S string `json:"s"`
				} `json:"variables"`
			}
			_ = json.Unmarshal(b, &req)
			f.mu.Lock()
			f.sessions[req.Variables.S] = "complete"
			f.answered = append(f.answered, req.Variables.S)
			f.mu.Unlock()
			_, _ = io.WriteString(w, `{"data":{"agentActivityCreate":{"success":true}}}`)
			return
		case bytes.Contains(b, []byte("viewer")):
			_, _ = io.WriteString(w, `{"data":{"viewer":{"id":"app-user","organization":{"id":"org-1"}}}}`)
			return
		case bytes.Contains(b, []byte("issues(")):
			f.mu.Lock()
			var nodes []any
			if f.listed {
				nodes = []any{map[string]any{"identifier": "ENG-5", "title": "Fix login", "url": "u", "updatedAt": "2026-11-01T00:00:00Z", "state": map[string]any{"id": "s", "name": "Todo", "type": "unstarted"}, "assignee": nil, "labels": map[string]any{"nodes": []any{}}}}
			}
			f.mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"issues": map[string]any{
				"nodes": nodes, "pageInfo": map[string]any{"hasNextPage": false, "endCursor": nil},
			}}})
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(b))
		inner(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func webhookController(t *testing.T) (*Controller, *scanClock, *webhookLinear) {
	t.Helper()
	f := &webhookLinear{}
	c, clk, dir := scanControllerYAML(t, linearWebhookYAML)
	f.ask = &askLinear{now: clk.now}
	srv := f.serve(t)
	for name, s := range map[string]string{"cid": "cid", "csecret": "cs", "whsecret": webhookSecret + "\n"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(s), 0o600))
	}
	cfg := *c.config()
	id := cfg.Identities["lapp"]
	id.TokenURL = srv.URL + "/token"
	cfg.Identities = map[string]config.Identity{"lapp": id}
	lc, err := newLiveConfig(&cfg)
	require.NoError(t, err)
	c.live.Store(lc)
	c.minter, c.linearURL = identity.NewMinter(), srv.URL
	sp, err := ingest.OpenSpool(t.Context(), c.config().Ingest.SpoolPath(c.root))
	require.NoError(t, err)
	testSpools.Store(c, sp)
	t.Cleanup(func() { testSpools.Delete(c); _ = sp.Close(); c.queue().CloseSpool() })
	return c, clk, f
}

func webhookBody(t *testing.T, at time.Time, typ, actorType, actorID, org string) []byte {
	t.Helper()
	data := map[string]any{"identifier": "ENG-5", "number": 5, "team": map[string]any{"key": "ENG"}}
	if typ == "Comment" {
		data = map[string]any{"id": "c1", "userId": actorID, "issue": map[string]any{"identifier": "ENG-5"}}
	}
	b, err := json.Marshal(map[string]any{
		"action": "create", "type": typ, "organizationId": org, "webhookTimestamp": at.UnixMilli(),
		"actor": map[string]any{"id": actorID, "type": actorType}, "data": data,
	})
	require.NoError(t, err)
	return b
}

func sign(secret string, b []byte) string {
	m := hmac.New(sha256.New, []byte(secret))
	m.Write(b)
	return hex.EncodeToString(m.Sum(nil))
}

// testSpools holds one open spool per controller under test; closed by
// webhookController's cleanup.
var testSpools sync.Map

func testSpool(c *Controller) *ingest.Spool {
	v, _ := testSpools.Load(c)
	return v.(*ingest.Spool)
}

// postWebhook sends b, drains the spool as the woken drain pump would
// (#679), and waits for the async work.
func postWebhook(c *Controller, b []byte, sig string) int {
	req := httptest.NewRequest(http.MethodPost, config.LinearWebhookPath, bytes.NewReader(b))
	req.Header.Set("Linear-Signature", sig)
	rec := httptest.NewRecorder()
	c.linearSvc().Handler(testSpool(c)).Mux().ServeHTTP(rec, req)
	if _, err := c.queue().DrainOnce(c.ctx); err != nil {
		panic(err)
	}
	c.wg.Wait()
	return rec.Code
}

// TestLinearWebhookIssue (#300): a signed issue event from a human
// starts the intake run without waiting for the poll interval; bad
// signatures, stale timestamps, other orgs, bots and the App itself do
// nothing.
func TestLinearWebhookIssue(t *testing.T) {
	t.Parallel()
	c, clk, f := webhookController(t)
	// First read is cached for the 1h poll: ENG-5 does not exist yet.
	c.runTriggers(t.Context(), c.config())
	require.Equal(t, 0, runCount(t, c))
	f.mu.Lock()
	f.listed = true
	f.mu.Unlock()
	c.runTriggers(t.Context(), c.config())
	require.Equal(t, 0, runCount(t, c), "cached read: polling alone waits for the interval")

	now := clk.now()
	good := webhookBody(t, now, "Issue", "user", "u-ann", "org-1")
	assert.Equal(t, http.StatusUnauthorized, postWebhook(c, good, sign("wrong", good)), "bad signature")
	assert.Equal(t, http.StatusUnauthorized, postWebhook(c, good, ""), "no signature")
	stale := webhookBody(t, now.Add(-2*time.Minute), "Issue", "user", "u-ann", "org-1")
	assert.Equal(t, http.StatusUnauthorized, postWebhook(c, stale, sign(webhookSecret, stale)), "stale")
	bot := webhookBody(t, now, "Issue", "app", "a-bot", "org-1")
	assert.Equal(t, http.StatusNoContent, postWebhook(c, bot, sign(webhookSecret, bot)), "bot filtered")
	for name, b := range map[string][]byte{
		"other org": webhookBody(t, now, "Issue", "user", "u-ann", "org-2"),
		"self":      webhookBody(t, now, "Issue", "user", "app-user", "org-1"),
	} {
		assert.Equal(t, http.StatusAccepted, postWebhook(c, b, sign(webhookSecret, b)), name)
		assert.Equal(t, 0, runCount(t, c), "%s ignored", name)
	}

	assert.Equal(t, http.StatusAccepted, postWebhook(c, good, sign(webhookSecret, good)))
	runs, err := c.store.List(t.Context(), store.Filter{Kind: domain.KindRun})
	require.NoError(t, err)
	require.Len(t, runs, 1, "the webhook started the intake run")
	assert.Contains(t, string(runs[0].Meta), "ENG-5")
}

// TestLinearWebhookComment (#300): a signed reply under a question's ask
// comment answers it right away, through the subscription path.
func TestLinearWebhookComment(t *testing.T) {
	t.Parallel()
	c, clk, f := webhookController(t)
	ctx := t.Context()
	sess := mkSession(t, c)
	tk := mkTicket(t, c, store.NewTicket{Title: "work", Pool: "dev", Meta: json.RawMessage(`{"linear":{"workspace":"acme","issue":"ENG-5"},"github":{"repo":"acme/app"}}`)})
	_, _, err := c.store.Claim(ctx, tk.ID, sess.ID, time.Hour)
	require.NoError(t, err)
	out, err := c.report(ctx, scope{actor: sess.ID, session: sess.ID, project: tk.Project, pool: "dev"}, rpc.ReportParams{State: rpc.ReportWaiting, Question: "Keep it?"})
	require.NoError(t, err)
	q := out.(rpc.ReportResult).Question
	c.sweepLinearAsks(ctx, c.config())
	f.ask.mu.Lock()
	askID, _ := f.ask.comments[0]["id"].(string)
	f.ask.mu.Unlock()
	// The pump registers the thread; then the reply arrives by webhook.
	c.subSource = threads.Mux{GH: &fakeThreads{}, Linear: c.threadEngine().LinearSource()}
	c.pollSubscriptions(ctx, c.subSource)
	clk.advance(time.Minute)
	f.ask.reply(askID, "yes", "Wile", clk.now())

	b := webhookBody(t, clk.now(), "Comment", "user", "u-wile", "org-1")
	require.Equal(t, http.StatusAccepted, postWebhook(c, b, sign(webhookSecret, b)))
	// Spooled, then drained into the inbox like any delivery (#679).
	its, err := ingest.InboxList(ctx, c.store, store.InboxFilter{Source: ingest.SourceLinear})
	require.NoError(t, err)
	eps := []string{}
	for _, it := range its {
		eps = append(eps, it.Endpoint)
	}
	assert.Contains(t, eps, "linear-lapp", "drained into the inbox from the implicit identity endpoint")
	got, err := c.store.Get(ctx, q.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.StatusClosed, got.Status)
	assert.Equal(t, resolutionAnswered, got.Resolution)
}

// TestLinearWebhookOff: no listen address, no server.
func TestLinearWebhookOff(t *testing.T) {
	t.Parallel()
	c, _, _ := scanControllerYAML(t, strings.Replace(linearWebhookYAML, "webhook_listen: 127.0.0.1:0", `webhook_listen: ""`, 1))
	require.NoError(t, c.linearSvc().Serve())
	c.wg.Wait()
	assert.Empty(t, fmt.Sprint(c.config().Linear.WebhookListen))
}

// TestLinearAgentSessionEnded: a delegation opens a Linear agent session.
// Its webhook gets the session answered (which completes it) at once,
// without waiting for the poll; a finished session is left alone.
func TestLinearAgentSessionEnded(t *testing.T) {
	t.Parallel()
	c, clk, f := webhookController(t)
	f.sessions = map[string]string{"s-old": "complete", "s-new": "pending"}
	c.sweepLinearAgentSessions(t.Context(), c.config(), false) // takes the poll slot
	f.mu.Lock()
	f.answered, f.sessions["s-new2"] = nil, "pending"
	f.mu.Unlock()
	c.sweepLinearAgentSessions(t.Context(), c.config(), false)
	assert.Empty(t, f.answered, "polling waits for the interval")

	b, err := json.Marshal(map[string]any{
		"action": "created", "type": ingest.AgentSessionEvent, "organizationId": "org-1",
		"webhookTimestamp": clk.now().UnixMilli(), "data": map[string]any{"id": "s-new2"},
	})
	require.NoError(t, err)
	assert.Equal(t, http.StatusAccepted, postWebhook(c, b, sign(webhookSecret, b)))
	assert.Equal(t, []string{"s-new2"}, f.answered)
	assert.Equal(t, map[string]string{"s-old": "complete", "s-new": "complete", "s-new2": "complete"}, f.sessions)
}

// A github-tracker instance (pr-work on GitHub issues) that also takes
// Linear team JOB, as packs/github renders it with linear_team set (#652).
const twoTrackersYAML = `projects:
  js: {}
agents:
  fake: {command: /bin/false}
identities:
  lin:
    kind: linear
    token_file: %[1]s/token
    workspace: acme
    teams: [JOB]
pools:
  dev: {agent: fake, dir: %[1]q}
  plan: {agent: fake, dir: %[1]q}
workflows:
  triage:
    vars: [signal, subject, detail]
    escalate_pool: plan
    steps:
      - {id: diagnose, pool: plan, retries: 1, title: "Finding {{.signal}} {{.subject}}", prompt: x}
  pr-work:
    vars: [issue]
    issue: issue
    repo: acme/app
    tracker: github
    steps:
      - {id: implement, pool: dev, title: "Implement #{{.issue}}", prompt: x}
  pr-work-linear:
    vars: [issue]
    issue: issue
    repo: acme/app
    tracker: linear
    linear_workspace: acme
    steps:
      - {id: implement, pool: dev, title: "Implement {{.issue}}", prompt: x}
triggers:
  scan:
    when:
      scan:
        - {signal: linear_issue_no_run, team: JOB, states: Todo, poll: 1m}
    run:
      workflow: triage
      vars: {signal: "{{.signal}}", subject: "{{.subject}}", detail: "{{.detail}}"}
`

// TestTwoTrackersLinearIntake (#652): on a github-tracker instance, a
// Linear intake issue fires linear_issue_no_run; the triage's start
// of pr-work-linear with key linear-JOB-1 makes a run carrying
// meta.linear, which then hides the issue from intake. GitHub pr-work
// still takes GitHub issue numbers.
func TestTwoTrackersLinearIntake(t *testing.T) {
	t.Parallel()
	c, clk, dir := scanControllerYAML(t, twoTrackersYAML)
	ctx := t.Context()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "token"), []byte("lin_api_x\n"), 0o600))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		var q struct {
			Query string `json:"query"`
		}
		require.NoError(t, json.Unmarshal(b, &q))
		if strings.Contains(q.Query, "issues(") {
			_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"issues": map[string]any{
				"nodes":    []any{map[string]any{"identifier": "JOB-1", "title": "Moved #631", "url": "u", "updatedAt": "2026-11-01T00:00:00Z", "state": map[string]any{"id": "s", "name": "Todo", "type": "unstarted"}, "assignee": nil, "labels": map[string]any{"nodes": []any{}}}},
				"pageInfo": map[string]any{"hasNextPage": false, "endCursor": nil},
			}}})
			return
		}
		_, _ = io.WriteString(w, `{"data":{}}`)
	}))
	t.Cleanup(srv.Close)
	c.minter, c.linearURL = identity.NewMinter(), srv.URL

	assert.Equal(t, []string{"scan:linear_issue_no_run:JOB-1"}, findingKeys(t, c))
	c.runTriggers(t.Context(), c.config())
	runs, err := c.store.List(ctx, store.Filter{Kind: domain.KindRun})
	require.NoError(t, err)
	require.Len(t, runs, 1, "one triage run")

	admin := scope{admin: true, actor: "admin"}
	// Force: this fake serves no issue context for the intake gate (JOB-69).
	res, err := c.runStart(ctx, admin, rpc.RunStartParams{Workflow: "pr-work-linear", Vars: map[string]string{"issue": "JOB-1"}, Key: "linear-JOB-1", Force: true})
	require.NoError(t, err)
	run := res.(rpc.RunResult).Run
	var meta struct {
		Linear struct{ Workspace, Issue string }
		GitHub struct{ Repo string } `json:"github"`
	}
	require.NoError(t, json.Unmarshal(run.Meta, &meta))
	assert.Equal(t, "acme", meta.Linear.Workspace)
	assert.Equal(t, "JOB-1", meta.Linear.Issue)
	assert.Equal(t, "acme/app", meta.GitHub.Repo, "PRs stay on GitHub")
	again, err := c.runStart(ctx, admin, rpc.RunStartParams{Workflow: "pr-work-linear", Vars: map[string]string{"issue": "JOB-1"}, Key: "linear-JOB-1"})
	require.NoError(t, err)
	assert.Equal(t, run.ID, again.(rpc.RunResult).Run.ID, "same key, same run")
	clk.advance(2 * time.Minute)
	assert.Empty(t, findingKeys(t, c), "the open run hides JOB-1 from intake")

	gh, err := c.runStart(ctx, admin, rpc.RunStartParams{Workflow: "pr-work", Vars: map[string]string{"issue": "12"}, Key: "issue-12"})
	require.NoError(t, err)
	assert.JSONEq(t, `{"github":{"repo":"acme/app","issue":12}}`, string(gh.(rpc.RunResult).Run.Meta))
}
