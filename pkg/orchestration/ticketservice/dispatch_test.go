package ticketservice_test

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest/queue"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type stubThreadHost struct {
	cfg func() *config.Config
	clk *clock.Fake
	st  store.Store
}

func (h stubThreadHost) Config() *config.Config { return h.cfg() }
func (h stubThreadHost) Now() time.Time         { return h.clk.Now() }
func (h stubThreadHost) Log() *slog.Logger      { return testutil.DiscardLog() }
func (h stubThreadHost) Store() store.Store     { return h.st }

func (h stubThreadHost) GitHub(string) *github.Client { return nil }

func (h stubThreadHost) LinearDo(context.Context, string, func(context.Context, *linear.Client) error) error {
	return nil
}

func (h stubThreadHost) Login(context.Context, string, config.Identity) (string, error) {
	return "", nil
}

type dispatchHarness struct {
	*ingestHarness
	th      threads.Thread
	mu      sync.Mutex
	batches [][]threads.Comment
}

func newDispatchHarness(t *testing.T, hooks ...config.AdmissionHook) *dispatchHarness {
	t.Helper()
	h := newIngestHarness(t, hooks)
	h.cfg.Subscriptions = &config.Subscriptions{}
	engine := threads.New(stubThreadHost{
		cfg: func() *config.Config { return h.cfg },
		clk: h.clk,
		st:  h.st,
	})
	d := &dispatchHarness{
		ingestHarness: h,
		th:            threads.Thread{Repo: "acme/widget", Number: 7},
	}
	h.svc.EnqueueHooks = func(context.Context, []domain.InboxItem) error { return nil }
	h.svc.Events = func([]domain.InboxItem) {}
	h.svc.Threads = func() *threads.Engine { return engine }
	h.svc.DeliverThread = func(_ context.Context, _ threads.Thread, cs []threads.Comment, _ []*threads.Follower, _ time.Time, _ time.Duration) error {
		d.mu.Lock()
		d.batches = append(d.batches, slices.Clone(cs))
		d.mu.Unlock()
		return nil
	}

	sess := storetest.CreateSession(t, h.st, "dev")
	tk := storetest.CreateTicket(t, h.st, store.NewTicket{
		Title: "work", Pool: "dev",
		Meta: json.RawMessage(`{"github":{"repo":"acme/widget","issue":7}}`),
	})
	storetest.Claim(t, h.st, tk.ID, sess.ID)
	_, _, _, err := engine.Followers(t.Context(), threads.DefaultResume, h.clk.Now())
	require.NoError(t, err)
	return d
}

func (d *dispatchHarness) comment(id, body string) threads.Comment {
	return threads.Comment{
		Comment: github.Comment{
			ID: id, Author: "bob", Kind: "comment", Body: body,
			At: d.clk.Now().Add(time.Minute).Truncate(time.Second),
		},
	}
}

func (d *dispatchHarness) admitComments(n int) []string {
	d.t.Helper()
	ctx := d.t.Context()
	bodies := make([]string, 0, n)
	for i := range n {
		body := fmt.Sprintf("note-%03d", i)
		require.NoError(d.t, d.svc.InboxComment(ctx, d.th, d.comment(fmt.Sprintf("c%d", i), body)))
		bodies = append(bodies, body)
	}
	for {
		ok, err := d.svc.AdmitNext(ctx)
		require.NoError(d.t, err)
		if !ok {
			return bodies
		}
	}
}

func (d *dispatchHarness) inboxStates() []string {
	d.t.Helper()
	its, err := ingest.InboxList(d.t.Context(), d.st, store.InboxFilter{})
	require.NoError(d.t, err)
	out := make([]string, 0, len(its))
	for _, it := range its {
		out = append(out, it.State)
	}
	return out
}

func (d *dispatchHarness) deliveredBatches() [][]threads.Comment {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.batches)
}

func (d *dispatchHarness) deliveredCounts() map[string]int {
	d.mu.Lock()
	defer d.mu.Unlock()
	got := map[string]int{}
	for _, batch := range d.batches {
		for _, cm := range batch {
			got[cm.Body]++
		}
	}
	return got
}

// TestDispatchHeldThenReleased: a held row is not delivered; once the
// human answers it is delivered, once.
func TestDispatchHeldThenReleased(t *testing.T) {
	t.Parallel()
	d := newDispatchHarness(t, valHook("ask", `echo '{"decision":"ask_human","reason":"check"}'`))
	ctx := t.Context()

	require.NoError(t, d.svc.InboxComment(ctx, d.th, d.comment("c1", "hello")))
	d.svc.IngestPass(ctx)
	assert.Empty(t, d.deliveredBatches())
	assert.Equal(t, []string{domain.InboxHeld}, d.inboxStates())

	asks, err := d.st.List(ctx, store.Filter{Label: attention.NeedsHumanLabel})
	require.NoError(t, err)
	require.Len(t, asks, 1)
	storetest.Close(t, d.st, asks[0].ID, "done")

	d.svc.IngestPass(ctx)
	d.svc.IngestPass(ctx)
	batches := d.deliveredBatches()
	require.Len(t, batches, 1)
	require.Len(t, batches[0], 1)
	assert.Equal(t, "hello", batches[0][0].Body)
	assert.Equal(t, []string{domain.InboxDispatched}, d.inboxStates())
}

// TestDispatchCrashAfterAdmit: a dispatcher that dies holding admitted
// rows, or after delivering but before marking them, leaves them to be
// claimed again; the write key makes the second pass deliver nothing new.
func TestDispatchCrashAfterAdmit(t *testing.T) {
	t.Parallel()
	d := newDispatchHarness(t)
	ctx := t.Context()

	require.NoError(t, d.svc.InboxComment(ctx, d.th, d.comment("c1", "hello")))
	ok, err := d.svc.AdmitNext(ctx)
	require.NoError(t, err)
	require.True(t, ok)

	it, err := ingest.InboxClaim(ctx, d.st, []string{domain.InboxAdmitted}, "dispatch", time.Minute)
	require.NoError(t, err)
	d.svc.IngestPass(ctx)
	assert.Empty(t, d.deliveredBatches(), "leased by the dead dispatcher")

	d.clk.Advance(it.LeaseUntil.Sub(d.clk.Now()) + time.Second)
	d.svc.IngestPass(ctx)
	require.Len(t, d.deliveredBatches(), 1, "redelivered after the lease expires")

	// The same row admitted again (a lost dispatched write): no repeat.
	_, err = ingest.InboxRequeue(ctx, d.st, it.ID, domain.InboxDispatched, domain.InboxAdmitted)
	require.NoError(t, err)
	d.svc.IngestPass(ctx)
	assert.Len(t, d.deliveredBatches(), 1, "the write key stops a second delivery")
	assert.Equal(t, []string{domain.InboxDispatched}, d.inboxStates())
}

// TestDispatchRacingDispatchers: the controller and two workers dispatch
// the same admitted rows at once; every row is delivered exactly once.
func TestDispatchRacingDispatchers(t *testing.T) {
	t.Parallel()
	d := newDispatchHarness(t)
	ctx := t.Context()
	bodies := d.admitComments(30)

	var wg sync.WaitGroup
	errs := make([]error, 3)
	wg.Go(func() { _, errs[0] = d.svc.DispatchAll(ctx, "dispatch") })
	wg.Go(func() { _, errs[1] = d.worker("w1").DispatchOnce(ctx) })
	wg.Go(func() { _, errs[2] = d.worker("w2").DispatchOnce(ctx) })
	wg.Wait()
	for _, err := range errs {
		require.NoError(t, err)
	}
	assert.Len(t, d.deliveredBatches(), 1, "racing dispatchers must not split a thread's batch")
	counts := d.deliveredCounts()
	for _, b := range bodies {
		assert.Equal(t, 1, counts[b], b)
	}
	for _, st := range d.inboxStates() {
		assert.Equal(t, domain.InboxDispatched, st)
	}
}

// TestDispatchWorkerOnlyWhenExternal: with ingest.dispatch external the
// controller's pass leaves admitted rows to `ingest work --dispatch`.
func TestDispatchWorkerOnlyWhenExternal(t *testing.T) {
	t.Parallel()
	d := newDispatchHarness(t)
	ctx := t.Context()
	d.cfg.Ingest.Dispatch = config.IngestWorkersExternal
	bodies := d.admitComments(2)

	d.svc.IngestPass(ctx)
	assert.Empty(t, d.deliveredBatches())
	assert.Equal(t, []string{domain.InboxAdmitted, domain.InboxAdmitted}, d.inboxStates())

	w := d.worker("w1")
	w.Dispatch, w.NoAdmit = true, true
	_, n, err := w.Pass(ctx)
	require.NoError(t, err)
	assert.Equal(t, 2, n)
	counts := d.deliveredCounts()
	for _, b := range bodies {
		assert.Equal(t, 1, counts[b], b)
	}
	require.Len(t, d.q.Workers(), 1, "a dispatch call is a heartbeat")
}

// TestDispatchWorkerDiesMidLease: a worker that claims admitted rows and
// dies leaves them leased; after the lease another worker delivers them,
// once, and the dead worker cannot mark them.
func TestDispatchWorkerDiesMidLease(t *testing.T) {
	t.Parallel()
	d := newDispatchHarness(t)
	ctx := t.Context()
	d.cfg.Ingest.Dispatch = config.IngestWorkersExternal
	bodies := d.admitComments(1)

	dead, err := ingest.InboxClaim(ctx, d.st, []string{domain.InboxAdmitted}, queue.WorkerPrefix+"dead", time.Minute)
	require.NoError(t, err)

	n, err := d.worker("w2").DispatchOnce(ctx)
	require.NoError(t, err)
	assert.Zero(t, n, "leased by the dead worker")
	assert.Empty(t, d.deliveredBatches())

	d.clk.Advance(dead.LeaseUntil.Sub(d.clk.Now()) + time.Second)
	n, err = d.worker("w2").DispatchOnce(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	assert.Equal(t, 1, d.deliveredCounts()[bodies[0]])
	assert.Equal(t, []string{domain.InboxDispatched}, d.inboxStates())

	_, err = ingest.InboxSetState(ctx, d.st, dead.ID, queue.WorkerPrefix+"dead", store.InboxUpdate{State: domain.InboxDispatched})
	require.ErrorIs(t, err, domain.ErrConflict)
}
