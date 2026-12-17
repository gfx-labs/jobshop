package control

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/testutil"
)

const linearWorkflowsYAML = `workflows:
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
`

const linearIntakeYAML = baseDevPlanYAML + `identities:
  lin:
    kind: linear
    token_file: %[1]s/token
    workspace: acme
    teams: [ENG]
` + linearWorkflowsYAML + `triggers:
  scan:
    when:
      scan:
        - {signal: linear_issue_no_run, team: ENG, states: "Todo, Backlog", labels: agent, skip_labels: "needs-human", poll: 5m}
    run:
      workflow: triage
      vars: {signal: "{{.signal}}", subject: "{{.subject}}", detail: "{{.detail}}"}
`

const webhookSecret = "whsec"

const linearWebhookYAML = baseDevPlanYAML + `identities:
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
subscriptions:
  resume_window: 24h
` + linearWorkflowsYAML + `triggers:
  scan:
    when:
      scan:
        - {signal: linear_issue_no_run, team: ENG, states: Todo, poll: 1h}
    run:
      workflow: triage
      vars: {signal: "{{.signal}}", subject: "{{.subject}}", detail: "{{.detail}}"}
`

func webhookController(t *testing.T) (*Controller, *scanClock, *fakeLinear, *ingest.Spool) {
	t.Helper()
	c, clk, dir := scanControllerYAML(t, linearWebhookYAML)
	f := newFakeLinear(t, fakeLinearIssue{ID: "iss-5", Identifier: "ENG-5", Title: "Fix login"})
	f.setClock(clk.now)
	f.setListed(false)
	for name, s := range map[string]string{"cid": "cid", "csecret": "cs", "whsecret": webhookSecret + "\n"} {
		testutil.WriteText(t, filepath.Join(dir, name), s)
	}
	cfg := *c.config()
	id := cfg.Identities["lapp"]
	id.TokenURL = f.URL + "/token"
	cfg.Identities = map[string]config.Identity{"lapp": id}
	installConfig(t, c, &cfg)
	f.attach(c)
	sp, err := ingest.OpenSpool(t.Context(), c.config().Ingest.SpoolPath(c.root))
	require.NoError(t, err)
	t.Cleanup(func() { _ = sp.Close(); c.queue().CloseSpool() })
	return c, clk, f, sp
}

// TestLinearWebhookIssue (#300): a signed issue event from a human
// starts the intake run without waiting for the poll interval; other orgs
// and self events are ignored after OAuth viewer verification.
func TestLinearWebhookIssue(t *testing.T) {
	t.Parallel()
	c, clk, f, sp := webhookController(t)
	runCount := func() int { return len(mustList(t, c, store.Filter{Kind: domain.KindRun})) }
	post := func(body []byte, sig string) int {
		req := httptest.NewRequest(http.MethodPost, config.LinearWebhookPath, bytes.NewReader(body))
		req.Header.Set("Linear-Signature", sig)
		rec := httptest.NewRecorder()
		c.linearSvc().Handler(sp).Mux().ServeHTTP(rec, req)
		_, err := c.queue().DrainOnce(c.ctx)
		require.NoError(t, err)
		c.wg.Wait()
		return rec.Code
	}
	webhookBody := func(at time.Time, actorType, actorID, org string) []byte {
		b, err := json.Marshal(map[string]any{
			"action": "create", "type": "Issue", "organizationId": org, "webhookTimestamp": at.UnixMilli(),
			"actor": map[string]any{"id": actorID, "type": actorType},
			"data":  map[string]any{"identifier": "ENG-5", "number": 5, "team": map[string]any{"key": "ENG"}},
		})
		require.NoError(t, err)
		return b
	}

	// First read is cached for the 1h poll: ENG-5 does not exist yet.
	c.runTriggers(t.Context(), c.config())
	require.Equal(t, 0, runCount())
	f.setListed(true)
	c.runTriggers(t.Context(), c.config())
	require.Equal(t, 0, runCount(), "cached read: polling alone waits for the interval")

	now := clk.now()
	good := webhookBody(now, "user", "u-ann", "org-1")
	assert.Equal(t, http.StatusUnauthorized, post(good, sign("wrong", good)), "bad signature")
	for name, b := range map[string][]byte{
		"other org": webhookBody(now, "user", "u-ann", "org-2"),
		"self":      webhookBody(now, "user", "app-user", "org-1"),
	} {
		assert.Equal(t, http.StatusAccepted, post(b, sign(webhookSecret, b)), name)
		assert.Equal(t, 0, runCount(), "%s ignored", name)
	}

	assert.Equal(t, http.StatusAccepted, post(good, sign(webhookSecret, good)))
	runs := mustList(t, c, store.Filter{Kind: domain.KindRun})
	require.Len(t, runs, 1, "the webhook started the intake run")
	assert.Contains(t, string(runs[0].Meta), "ENG-5")
}

// TestLinearIntakeOffTick (JOB-103): the linear_issue_no_run read runs
// outside the tick. With Linear blocked, the trigger pass returns and a
// reload can take place; once Linear answers, the replay fires the run
// once.
func TestLinearIntakeOffTick(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	gql := newFakeLinear(t, fakeLinearIssue{ID: "i", Identifier: "ENG-1", Title: "t", Labels: []string{"agent"}})
	gql.setOnRequest(func(_ http.ResponseWriter, _ *http.Request, q linearGQLRequest) bool {
		if strings.Contains(q.Query, "issues(") {
			<-release
		}
		return false
	})
	c, _, dir := offTickController(t, linearIntakeYAML, io.Discard)
	testutil.WriteText(t, filepath.Join(dir, "token"), "lin_api_test\n")
	gql.attach(c)
	runs := func() int {
		return len(mustList(t, c, store.Filter{Kind: domain.KindRun}))
	}

	c.testTriggerPass(t)
	assert.Equal(t, 0, runs())
	c.testTriggerPass(t)
	require.NoError(t, c.reload(), "reload while the read runs")

	close(release)
	c.wg.Wait() // the check job: read, replay, fire
	assert.Equal(t, 1, runs(), "the replay fires once the read is back")
	_, _, reads, _ := gql.counts()
	assert.Equal(t, 1, reads, "one read in flight, then the cache")
	c.testTriggerPass(t)
	assert.Equal(t, 1, runs())
	_, _, reads, _ = gql.counts()
	assert.Equal(t, 1, reads)
}
