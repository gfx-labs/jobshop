package control

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/identity"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
	"github.com/gfx-labs/jobshop/pkg/orchestration/linearsvc"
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
` + linearWorkflowsYAML + `triggers:
  scan:
    when:
      scan:
        - {signal: linear_issue_no_run, team: ENG, states: Todo, poll: 1h}
    run:
      workflow: triage
      vars: {signal: "{{.signal}}", subject: "{{.subject}}", detail: "{{.detail}}"}
`

type askLinear struct {
	mu       sync.Mutex
	now      func() time.Time
	comments []map[string]any // nodes as GetIssue returns them, oldest first
	labels   []string
	creates  int
}

func (f *askLinear) handler(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		var q struct {
			Query     string         `json:"query"`
			Variables map[string]any `json:"variables"`
		}
		require.NoError(t, json.Unmarshal(b, &q))
		f.mu.Lock()
		defer f.mu.Unlock()
		out := func(v any) { _ = json.NewEncoder(w).Encode(map[string]any{"data": v}) }
		switch {
		case strings.Contains(q.Query, "commentCreate"):
			in, _ := q.Variables["input"].(map[string]any)
			f.creates++
			id, _ := in["id"].(string)
			f.comments = append(f.comments, map[string]any{"id": id, "body": in["body"], "url": "https://linear.app/c/" + id, "createdAt": f.now().Format(time.RFC3339Nano), "user": map[string]any{"name": "jobshop", "isMe": true}})
			out(map[string]any{"commentCreate": map[string]any{"success": true, "comment": map[string]any{"id": id, "url": "https://linear.app/c/" + id}}})
		case strings.Contains(q.Query, "team(id"):
			out(map[string]any{"team": map[string]any{
				"id": "t", "key": "ENG", "states": map[string]any{"nodes": []any{}}, "labels": map[string]any{"nodes": []any{}},
				"members": map[string]any{"nodes": []any{map[string]any{"id": "u1", "name": "Wile", "displayName": "wile", "email": "w@acme", "url": "https://linear.app/acme/profiles/wile"}}},
			}})
		case strings.Contains(q.Query, "issueLabels("):
			out(map[string]any{"issueLabels": map[string]any{"nodes": []any{map[string]any{"id": "lab-blocked", "team": nil}}}})
		case strings.Contains(q.Query, "issueAddLabel"):
			if !slices.Contains(f.labels, linearsvc.BlockedLabel) {
				f.labels = append(f.labels, linearsvc.BlockedLabel)
			}
			out(map[string]any{"issueAddLabel": map[string]any{"success": true}})
		case strings.Contains(q.Query, "issueRemoveLabel"):
			f.labels = slices.DeleteFunc(f.labels, func(s string) bool { return s == linearsvc.BlockedLabel })
			out(map[string]any{"issueRemoveLabel": map[string]any{"success": true}})
		case strings.Contains(q.Query, "labels { nodes { id name } }"):
			var ns []any
			for _, l := range f.labels {
				ns = append(ns, map[string]any{"id": "lab-blocked", "name": l})
			}
			out(map[string]any{"issue": map[string]any{"id": "iss-5", "labels": map[string]any{"nodes": ns}}})
		default:
			rev := slices.Clone(f.comments)
			slices.Reverse(rev)
			out(map[string]any{"issue": map[string]any{"id": "iss-5", "identifier": "ENG-5", "title": "Fix login", "url": "https://linear.app/acme/issue/ENG-5", "team": map[string]any{"id": "t", "key": "ENG"}, "comments": map[string]any{"nodes": rev}}})
		}
	}
}

func (f *askLinear) reply(parent, body, user string, at time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.comments = append(f.comments, map[string]any{"id": fmt.Sprintf("r%d", len(f.comments)), "body": body, "url": "", "createdAt": at.Format(time.RFC3339Nano), "parent": map[string]any{"id": parent}, "user": map[string]any{"name": user, "isMe": false}})
}

func (f *askLinear) state() (int, []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.creates, slices.Clone(f.labels)
}

// webhookLinear is a fake Linear for the webhook test: an OAuth token
// endpoint, viewer (the App, org-1), a team list that is empty until
// listed is set, and askLinear for the rest.
type webhookLinear struct {
	mu     sync.Mutex
	listed bool
	ask    *askLinear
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

func webhookController(t *testing.T) (*Controller, *scanClock, *webhookLinear, *ingest.Spool) {
	t.Helper()
	f := &webhookLinear{}
	c, clk, dir := scanControllerYAML(t, linearWebhookYAML)
	f.ask = &askLinear{now: clk.now}
	srv := f.serve(t)
	for name, s := range map[string]string{"cid": "cid", "csecret": "cs", "whsecret": webhookSecret + "\n"} {
		testutil.WriteText(t, filepath.Join(dir, name), s)
	}
	cfg := *c.config()
	id := cfg.Identities["lapp"]
	id.TokenURL = srv.URL + "/token"
	cfg.Identities = map[string]config.Identity{"lapp": id}
	installConfig(t, c, &cfg)
	c.minter, c.linearURL = identity.NewMinter(), srv.URL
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
	f.mu.Lock()
	f.listed = true
	f.mu.Unlock()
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
	var reads atomic.Int32
	gql := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		if strings.Contains(string(b), "issue(id:") {
			_, _ = w.Write([]byte(`{"data":{"issue":{"id":"i","identifier":"ENG-1","title":"t","description":"","state":{"name":"Todo","type":"unstarted"},"team":{"key":"ENG"},"labels":{"nodes":[]},"children":{"nodes":[]},"relations":{"nodes":[]},"inverseRelations":{"nodes":[]},"comments":{"nodes":[]}}}}`))
			return
		}
		reads.Add(1)
		<-release
		_, _ = w.Write([]byte(`{"data":{"issues":{"nodes":[{"identifier":"ENG-1","title":"t","url":"u","updatedAt":"2026-11-01T00:00:00Z","state":{"id":"s","name":"Todo","type":"unstarted"},"assignee":null,"labels":{"nodes":[{"name":"agent"}]}}],"pageInfo":{"hasNextPage":false,"endCursor":null}}}}`))
	}))
	t.Cleanup(gql.Close)
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	c, _, dir := offTickController(t, linearIntakeYAML, io.Discard)
	testutil.WriteText(t, filepath.Join(dir, "token"), "lin_api_test\n")
	c.minter, c.linearURL = identity.NewMinter(), gql.URL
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
	assert.Equal(t, int32(1), reads.Load(), "one read in flight, then the cache")
	c.testTriggerPass(t)
	assert.Equal(t, 1, runs())
	assert.Equal(t, int32(1), reads.Load())
}
