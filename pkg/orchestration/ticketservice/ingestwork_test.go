package ticketservice_test

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest/queue"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ticketservice"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite/sqlitetest"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type stubQueueHost struct {
	clk clock.Clock
	st  ingest.InboxStore
	dir string
}

func (h stubQueueHost) Clock() clock.Clock           { return h.clk }
func (h stubQueueHost) Store() ingest.InboxStore     { return h.st }
func (h stubQueueHost) SpoolPath() string            { return filepath.Join(h.dir, "spool") }
func (h stubQueueHost) WakeWaits([]domain.InboxItem) {}
func (h stubQueueHost) Drained([]domain.InboxItem)   {}

type ingestHarness struct {
	t   *testing.T
	dir string
	st  store.Store
	clk *clock.Fake
	cfg *config.Config
	svc *ticketservice.Service
	q   *queue.Service
}

func newIngestHarness(t *testing.T, hooks []config.AdmissionHook, intake ...string) *ingestHarness {
	t.Helper()
	dir := t.TempDir()
	st, clk := sqlitetest.OpenDir(t, dir)
	cfg := &config.Config{
		DefaultProject: "js",
		Projects:       map[string]config.Project{"js": {}},
		Ingest:         config.Ingest{Admission: hooks},
	}
	for _, cmd := range intake {
		cfg.Hooks = append(cfg.Hooks, config.Hook{On: config.HookIntake, Command: cmd})
	}
	q := queue.New(stubQueueHost{clk: clk, st: st, dir: dir}, testutil.DiscardLog())
	h := &ingestHarness{t: t, dir: dir, st: st, clk: clk, cfg: cfg, q: q}
	h.svc = &ticketservice.Service{
		Store:   ticketStore{st},
		Config:  func() *config.Config { return h.cfg },
		Root:    config.Root{Dir: dir},
		Clock:   clk,
		Started: clk.Now(),
		Log:     testutil.DiscardLog(),
		Queue:   q,
		AskedHuman: func(ctx context.Context, key string) (rpc.GuardResult, bool) {
			ts, err := st.List(ctx, store.Filter{MetaPack: ticketservice.HookMetaPack, MetaKey: "key", MetaValue: key, Order: store.OrderNewest, Limit: 1})
			if err != nil || len(ts) == 0 {
				return rpc.GuardResult{}, false
			}
			tk := ts[0]
			r := rpc.GuardResult{Ticket: tk.ID}
			switch {
			case tk.Status != domain.StatusClosed:
				r.Decision = domain.GuardAskHuman
			case tk.Resolution == "done":
				r.Decision = domain.GuardAllow
			default:
				r.Decision = domain.GuardDeny
			}
			return r, true
		},
	}
	return h
}

func newExternalHarness(t *testing.T, hooks []config.AdmissionHook, edit func(*config.Ingest)) *ingestHarness {
	t.Helper()
	h := newIngestHarness(t, hooks)
	h.cfg.Ingest.Workers = config.IngestWorkersExternal
	if edit != nil {
		edit(&h.cfg.Ingest)
	}
	return h
}

func (h *ingestHarness) call(ctx context.Context, method string, params, out any) error {
	raw, err := json.Marshal(params)
	if err != nil {
		return err
	}
	var res any
	switch method {
	case rpc.MethodIngestClaim:
		var p rpc.IngestClaimParams
		if err := json.Unmarshal(raw, &p); err != nil {
			return err
		}
		res, err = h.svc.IngestClaim(ctx, p)
	case rpc.MethodIngestAdmit:
		var p rpc.IngestAdmitParams
		if err := json.Unmarshal(raw, &p); err != nil {
			return err
		}
		res, err = h.svc.IngestAdmit(ctx, p)
	case rpc.MethodIngestDispatch:
		var p rpc.IngestClaimParams
		if err := json.Unmarshal(raw, &p); err != nil {
			return err
		}
		res, err = h.svc.IngestDispatch(ctx, p)
	default:
		h.t.Fatalf("unexpected method %s", method)
	}
	if err != nil {
		return err
	}
	b, err := json.Marshal(res)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, out)
}

func (h *ingestHarness) worker(id string) queue.Worker {
	return queue.Worker{Call: h.call, Dir: h.dir, Worker: id, Host: "h"}
}

func (h *ingestHarness) put(it domain.InboxItem) domain.InboxItem {
	h.t.Helper()
	if it.Source == "" {
		it.Source = "github"
	}
	if it.DeliveryID == "" {
		it.DeliveryID = "d1"
	}
	if it.Payload == nil {
		it.Payload = json.RawMessage(`{"body":"hello","token":"s3cret"}`)
	}
	it.ReceivedAt = h.clk.Now()
	out, _, err := ingest.InboxPut(h.t.Context(), h.st, it)
	require.NoError(h.t, err)
	return out
}

func (h *ingestHarness) admitOne(id int64) (domain.InboxItem, []queue.Result) {
	h.t.Helper()
	ok, err := h.svc.AdmitNext(h.t.Context())
	require.NoError(h.t, err)
	require.True(h.t, ok)
	it, err := ingest.InboxGet(h.t.Context(), h.st, id)
	require.NoError(h.t, err)
	var rs []queue.Result
	require.NoError(h.t, json.Unmarshal(it.HookResults, &rs))
	return it, rs
}

func (h *ingestHarness) attentionIDs() []string {
	h.t.Helper()
	items, err := h.svc.IngestAttention(h.t.Context(), h.cfg)
	require.NoError(h.t, err)
	var ids []string
	for _, it := range items {
		ids = append(ids, it.ID)
	}
	return ids
}

func mutHook(name, cmd string) config.AdmissionHook {
	return config.AdmissionHook{Name: name, Type: config.AdmissionMutating, Command: cmd}
}

func valHook(name, cmd string) config.AdmissionHook {
	return config.AdmissionHook{Name: name, Type: config.AdmissionValidating, Command: cmd}
}

func hookSignature(secret, body []byte) string {
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

func TestIngestWorkerAdmitsControllerDoesNot(t *testing.T) {
	t.Parallel()
	h := newExternalHarness(t, []config.AdmissionHook{
		mutHook("upper", `echo '{"patch":[{"op":"replace","path":"/payload/body","value":"HELLO"}]}'`),
		valHook("deny-bad", `grep -q '"actor":"bad"' && echo '{"decision":"deny","reason":"bad actor"}' || true`),
	}, nil)
	ok1 := h.put(domain.InboxItem{DeliveryID: "a"})
	bad := h.put(domain.InboxItem{DeliveryID: "b", Actor: "bad"})

	h.svc.IngestPass(t.Context())
	got, err := ingest.InboxGet(t.Context(), h.st, ok1.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.InboxPending, got.State, "the controller does not admit in external mode")

	n, err := h.worker("w1").Once(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 2, n)
	got, err = ingest.InboxGet(t.Context(), h.st, ok1.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.InboxAdmitted, got.State)
	assert.JSONEq(t, `{"body":"HELLO","token":"s3cret"}`, string(got.Admitted))
	got, err = ingest.InboxGet(t.Context(), h.st, bad.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.InboxDenied, got.State)

	ws := h.q.Workers()
	require.Len(t, ws, 1)
	assert.Equal(t, "w1", ws[0].ID)
	assert.EqualValues(t, 2, ws[0].Admitted)
	assert.False(t, ws[0].LastClaim.IsZero())
}

func TestIngestWorkerClaimRefusedInternal(t *testing.T) {
	t.Parallel()
	h := newIngestHarness(t, nil)
	h.put(domain.InboxItem{})
	_, err := h.worker("w1").Once(t.Context())
	require.ErrorIs(t, err, domain.ErrConflict)
}

func TestIngestWorkerDeadLeaseExpires(t *testing.T) {
	t.Parallel()
	h := newExternalHarness(t, nil, nil)
	it := h.put(domain.InboxItem{})
	var cl rpc.IngestClaimResult
	require.NoError(t, h.call(t.Context(), rpc.MethodIngestClaim, rpc.IngestClaimParams{Worker: "dead"}, &cl))
	require.NotNil(t, cl.Item)

	n, err := h.worker("w2").Once(t.Context())
	require.NoError(t, err)
	assert.Zero(t, n, "leased by the dead worker")

	h.clk.Advance(queue.Lease(nil) + time.Second)
	n, err = h.worker("w2").Once(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	got, err := ingest.InboxGet(t.Context(), h.st, it.ID)
	require.NoError(t, err)
	assert.Equal(t, domain.InboxAdmitted, got.State)
	assert.EqualValues(t, 2, got.Attempts)

	run, _ := json.Marshal(queue.Run{})
	err = h.call(t.Context(), rpc.MethodIngestAdmit, rpc.IngestAdmitParams{Worker: "dead", ID: it.ID, Run: run}, &json.RawMessage{})
	require.ErrorIs(t, err, domain.ErrConflict)
}

func TestIngestMissingWorkerAttention(t *testing.T) {
	t.Parallel()
	h := newExternalHarness(t, nil, func(i *config.Ingest) { i.WorkerMissing = "5m" })
	assert.Empty(t, h.attentionIDs())
	h.clk.Advance(6 * time.Minute)
	assert.Equal(t, []string{"ingest-worker"}, h.attentionIDs(), "no worker since start")
	s, err := h.svc.SignalIngest(t.Context(), h.cfg, config.SignalIngestWorker)
	require.NoError(t, err)
	require.Len(t, s, 1)

	_, err = h.worker("w1").Once(t.Context())
	require.NoError(t, err)
	assert.Empty(t, h.attentionIDs(), "a heartbeat clears it")
	h.clk.Advance(6 * time.Minute)
	assert.Equal(t, []string{"ingest-worker"}, h.attentionIDs(), "the worker went silent")

	// Internal mode never lists a missing worker.
	h2 := newIngestHarness(t, nil)
	h2.clk.Advance(time.Hour)
	assert.Empty(t, h2.attentionIDs())
}

func TestIngestBacklogAttention(t *testing.T) {
	t.Parallel()
	h := newExternalHarness(t, nil, func(i *config.Ingest) {
		i.BacklogAfter, i.BacklogMax, i.WorkerMissing = "10m", 1, "1h"
	})
	h.put(domain.InboxItem{DeliveryID: "a"})
	h.put(domain.InboxItem{DeliveryID: "b"})
	h.clk.Advance(5 * time.Minute)
	assert.Empty(t, h.attentionIDs(), "not old enough")
	h.clk.Advance(6 * time.Minute)
	assert.Equal(t, []string{"ingest-backlog"}, h.attentionIDs())
	s, err := h.svc.SignalIngest(t.Context(), h.cfg, config.SignalIngestBacklog)
	require.NoError(t, err)
	require.Len(t, s, 1)
	assert.Contains(t, s[0].Detail, "2 pending")

	_, err = h.worker("w1").Once(t.Context())
	require.NoError(t, err)
	assert.Empty(t, h.attentionIDs(), "admitted")
	counts, err := ingest.InboxCounts(t.Context(), h.st)
	require.NoError(t, err)
	assert.EqualValues(t, 2, counts[domain.InboxAdmitted])
	assert.Zero(t, counts[domain.InboxPending])
}

func TestAdmissionNoHooksAdmits(t *testing.T) {
	t.Parallel()
	h := newIngestHarness(t, nil)
	it := h.put(domain.InboxItem{})
	got, rs := h.admitOne(it.ID)
	assert.Equal(t, domain.InboxAdmitted, got.State)
	assert.JSONEq(t, string(it.Payload), string(got.Admitted))
	assert.Empty(t, rs)
	ok, err := h.svc.AdmitNext(t.Context())
	require.NoError(t, err)
	assert.False(t, ok, "nothing pending")
}

func TestAdmissionOrderAndMutation(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	log := filepath.Join(dir, "log")
	h := newIngestHarness(t, []config.AdmissionHook{
		valHook("check", "cat > "+filepath.Join(dir, "seen.json")+"; echo check >> "+log),
		mutHook("redact", `echo redact >> `+log+`; echo '{"patch":[{"op":"replace","path":"/payload/token","value":"[redacted]"}],"reason":"secret"}'`),
		mutHook("full", `echo full >> `+log+`; echo '{"event":{"kind":"issue_comment","payload":{"body":"HELLO","token":"[redacted]"}}}'`),
	})
	it := h.put(domain.InboxItem{})
	got, rs := h.admitOne(it.ID)
	b, err := os.ReadFile(log)
	require.NoError(t, err)
	assert.Equal(t, "redact\nfull\ncheck\n", string(b))
	assert.Equal(t, domain.InboxAdmitted, got.State)
	assert.JSONEq(t, `{"body":"HELLO","token":"[redacted]"}`, string(got.Admitted))
	assert.JSONEq(t, string(it.Payload), string(got.Payload), "the raw payload stays")
	require.Len(t, rs, 3)
	assert.Equal(t, []string{"redact", "full", "check"}, []string{rs[0].Name, rs[1].Name, rs[2].Name})
	assert.Equal(t, queue.Mutated, rs[0].Decision)
	assert.Equal(t, "secret", rs[0].Reason)
	assert.Contains(t, string(rs[0].Diff), "[redacted]")
	assert.Equal(t, queue.Mutated, rs[1].Decision)
	assert.Contains(t, string(rs[1].Diff), "HELLO")
	assert.Equal(t, "allow", rs[2].Decision)
	seen, err := os.ReadFile(filepath.Join(dir, "seen.json"))
	require.NoError(t, err)
	var ev queue.Event
	require.NoError(t, json.Unmarshal(seen, &ev))
	assert.Equal(t, "d1", ev.DeliveryID)
	assert.JSONEq(t, `{"body":"HELLO","token":"[redacted]"}`, string(ev.Payload))
}

func TestAdmissionDeny(t *testing.T) {
	t.Parallel()
	h := newIngestHarness(t, []config.AdmissionHook{
		valHook("ok", `echo '{"decision":"allow"}'`),
		valHook("no", `echo '{"decision":"deny","reason":"spam"}'`),
	})
	it := h.put(domain.InboxItem{})
	got, rs := h.admitOne(it.ID)
	assert.Equal(t, domain.InboxDenied, got.State)
	assert.Nil(t, got.Admitted)
	assert.Equal(t, "spam", rs[1].Reason)
}

func TestAdmissionAskHumanHolds(t *testing.T) {
	t.Parallel()
	h := newIngestHarness(t, []config.AdmissionHook{valHook("ask", `echo '{"decision":"ask_human","reason":"unsure"}'`)})
	it := h.put(domain.InboxItem{RepoOrTeam: "acme/app", Number: 7, Actor: "mallory"})
	got, _ := h.admitOne(it.ID)
	assert.Equal(t, domain.InboxHeld, got.State)
	ts, err := h.st.List(t.Context(), store.Filter{MetaPack: ticketservice.HookMetaPack, MetaKey: "key", MetaValue: "admission/d1"})
	require.NoError(t, err)
	require.Len(t, ts, 1)
	assert.Contains(t, ts[0].Labels, attention.NeedsHumanLabel)
	assert.Contains(t, ts[0].Body, "unsure")
	assert.Contains(t, ts[0].Body, "acme/app#7")
}

func TestAdmissionHeldReleased(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		resolution, want string
	}{{"done", domain.InboxAdmitted}, {"wontfix", domain.InboxDenied}} {
		t.Run(tc.resolution, func(t *testing.T) {
			t.Parallel()
			h := newIngestHarness(t, []config.AdmissionHook{valHook("ask", `echo '{"decision":"ask_human","reason":"unsure"}'`)})
			it := h.put(domain.InboxItem{})
			got, _ := h.admitOne(it.ID)
			require.Equal(t, domain.InboxHeld, got.State)

			require.NoError(t, h.svc.ReleaseAnswered(t.Context()))
			got, err := ingest.InboxGet(t.Context(), h.st, it.ID)
			require.NoError(t, err)
			assert.Equal(t, domain.InboxHeld, got.State)

			ts, err := h.st.List(t.Context(), store.Filter{MetaPack: ticketservice.HookMetaPack, MetaKey: "key", MetaValue: "admission/d1"})
			require.NoError(t, err)
			require.Len(t, ts, 1)
			storetest.Close(t, h.st, ts[0].ID, tc.resolution)

			require.NoError(t, h.svc.ReleaseAnswered(t.Context()))
			got, err = ingest.InboxGet(t.Context(), h.st, it.ID)
			require.NoError(t, err)
			assert.Equal(t, domain.InboxPending, got.State)

			got, rs := h.admitOne(it.ID)
			assert.Equal(t, tc.want, got.State)
			require.Len(t, rs, 1, "the human's answer, not the hook again")
			assert.Equal(t, "human", rs[0].Name)
		})
	}
}

func TestAdmissionTimeout(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		policy, typ, state, decision string
	}{
		{"", config.AdmissionValidating, domain.InboxDenied, "deny"},
		{"ignore", config.AdmissionValidating, domain.InboxAdmitted, queue.Ignored},
		{"", config.AdmissionMutating, domain.InboxAdmitted, queue.Failed},
		{"ignore", config.AdmissionMutating, domain.InboxAdmitted, queue.Ignored},
	} {
		t.Run(tc.typ+"/"+tc.policy, func(t *testing.T) {
			t.Parallel()
			hk := config.AdmissionHook{Name: "slow", Type: tc.typ, Command: "sleep 5", Timeout: "100ms", FailurePolicy: tc.policy}
			h := newIngestHarness(t, []config.AdmissionHook{hk})
			it := h.put(domain.InboxItem{})
			got, rs := h.admitOne(it.ID)
			assert.Equal(t, tc.state, got.State)
			require.Len(t, rs, 1)
			assert.Equal(t, tc.decision, rs[0].Decision)
			assert.Contains(t, rs[0].Error, "timed out")
			if tc.state == domain.InboxAdmitted {
				assert.JSONEq(t, string(it.Payload), string(got.Admitted), "a failed mutation leaves the event unchanged")
			}
		})
	}
}

func TestAdmissionBadJSONDenies(t *testing.T) {
	t.Parallel()
	h := newIngestHarness(t, []config.AdmissionHook{valHook("bad", "echo nope")})
	it := h.put(domain.InboxItem{})
	got, rs := h.admitOne(it.ID)
	assert.Equal(t, domain.InboxDenied, got.State)
	assert.Contains(t, rs[0].Error, "not JSON")
}

func TestAdmissionMatch(t *testing.T) {
	t.Parallel()
	yes, no := true, false
	base := domain.InboxItem{Source: "github", Kind: "issue_comment", RepoOrTeam: "acme/app", Actor: "bob"}
	for name, tc := range map[string]struct {
		m    config.AdmissionMatch
		it   domain.InboxItem
		runs bool
	}{
		"empty":         {config.AdmissionMatch{}, base, true},
		"source":        {config.AdmissionMatch{Sources: []string{"linear"}}, base, false},
		"kind":          {config.AdmissionMatch{Kinds: []string{"issue_comment"}}, base, true},
		"kind miss":     {config.AdmissionMatch{Kinds: []string{"issues"}}, base, false},
		"repo glob":     {config.AdmissionMatch{Repos: []string{"acme/*"}}, base, true},
		"repo miss":     {config.AdmissionMatch{Repos: []string{"other/*"}}, base, false},
		"team glob":     {config.AdmissionMatch{Teams: []string{"EN*"}}, domain.InboxItem{Source: "linear", RepoOrTeam: "ENG"}, true},
		"team miss":     {config.AdmissionMatch{Teams: []string{"OPS"}}, domain.InboxItem{Source: "linear", RepoOrTeam: "ENG"}, false},
		"actor":         {config.AdmissionMatch{Actors: []string{"alice"}}, base, false},
		"bots only":     {config.AdmissionMatch{Bots: &yes}, base, false},
		"humans only":   {config.AdmissionMatch{Bots: &no}, base, true},
		"bot actor":     {config.AdmissionMatch{Bots: &yes}, domain.InboxItem{Source: "github", Actor: "dep[bot]"}, true},
		"project":       {config.AdmissionMatch{Projects: []string{"nope"}}, base, false},
		"project match": {config.AdmissionMatch{Projects: []string{"js"}}, base, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			hk := valHook("v", `echo '{"decision":"deny"}'`)
			hk.Match = tc.m
			h := newIngestHarness(t, []config.AdmissionHook{hk})
			it := h.put(tc.it)
			got, rs := h.admitOne(it.ID)
			assert.Equal(t, tc.runs, len(rs) == 1)
			assert.Equal(t, tc.runs, got.State == domain.InboxDenied)
		})
	}
}

func TestAdmissionIntakeHooksCoverLinear(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	h := newIngestHarness(t, nil, "cat > "+filepath.Join(dir, "ev.json")+`; echo '{"decision":"deny","reason":"inj"}'`)
	gh := h.put(domain.InboxItem{Source: "github", DeliveryID: "g"})
	got, _ := h.admitOne(gh.ID)
	assert.Equal(t, domain.InboxAdmitted, got.State, "intake hooks match linear only")
	ln := h.put(domain.InboxItem{Source: "linear", DeliveryID: "l"})
	got, _ = h.admitOne(ln.ID)
	assert.Equal(t, domain.InboxDenied, got.State)
	b, err := os.ReadFile(filepath.Join(dir, "ev.json"))
	require.NoError(t, err)
	assert.Contains(t, string(b), `"on":"intake"`)
}

func TestAdmissionURLSignature(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	secret := []byte("topsecret")
	testutil.WriteFile(t, filepath.Join(dir, "sec"), append(secret, '\n'), 0o600)
	var deliveries []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if !hmac.Equal([]byte(r.Header.Get("X-Jobshop-Signature-256")), []byte(hookSignature(secret, body))) {
			http.Error(w, "bad signature", http.StatusUnauthorized)
			return
		}
		if r.Header.Get("X-Jobshop-Request-Id") == "" {
			http.Error(w, "no request id", http.StatusBadRequest)
			return
		}
		deliveries = append(deliveries, r.Header.Get("X-Jobshop-Delivery"))
		_, _ = io.WriteString(w, `{"decision":"allow"}`)
	}))
	t.Cleanup(srv.Close)

	resp, err := http.Post(srv.URL, "application/json", strings.NewReader(`{}`))
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, http.StatusUnauthorized, resp.StatusCode)
	req, err := http.NewRequest(http.MethodPost, srv.URL, strings.NewReader(`{}`))
	require.NoError(t, err)
	req.Header.Set("X-Jobshop-Signature-256", hookSignature([]byte("wrong"), []byte(`{}`)))
	resp, err = http.DefaultClient.Do(req)
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, http.StatusUnauthorized, resp.StatusCode)

	hk := config.AdmissionHook{Name: "remote", Type: config.AdmissionValidating, URL: srv.URL, SecretFile: config.SecretPath(filepath.Join(dir, "sec"))}
	h := newIngestHarness(t, []config.AdmissionHook{hk})
	it := h.put(domain.InboxItem{})
	got, _ := h.admitOne(it.ID)
	assert.Equal(t, domain.InboxAdmitted, got.State)
	assert.Equal(t, []string{"d1"}, deliveries)

	testutil.WriteText(t, filepath.Join(dir, "sec"), "other")
	it2 := h.put(domain.InboxItem{DeliveryID: "d2"})
	got, rs := h.admitOne(it2.ID)
	assert.Equal(t, domain.InboxDenied, got.State)
	assert.Contains(t, rs[0].Error, "HTTP 401")
}

func TestAdmissionReclaimAfterLeaseExpiry(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	log := filepath.Join(dir, "log")
	h := newIngestHarness(t, []config.AdmissionHook{valHook("v", `grep -o '"delivery_id":"[^"]*"' >> `+log)})
	it := h.put(domain.InboxItem{DeliveryID: "dx"})
	claimed, err := ingest.InboxClaim(t.Context(), h.st, []string{domain.InboxPending}, queue.Holder, time.Minute)
	require.NoError(t, err)
	h.svc.AdmissionRunner().Run(t.Context(), "", queue.Hooks(h.cfg), claimed, false)
	ok, err := h.svc.AdmitNext(t.Context())
	require.NoError(t, err)
	assert.False(t, ok, "leased item is not claimable")
	h.clk.Advance(2 * time.Minute)
	got, _ := h.admitOne(it.ID)
	assert.Equal(t, domain.InboxAdmitted, got.State)
	assert.EqualValues(t, 2, got.Attempts)
	b, err := os.ReadFile(log)
	require.NoError(t, err)
	assert.Equal(t, strings.Repeat(`"delivery_id":"dx"`+"\n", 2), string(b))
}
