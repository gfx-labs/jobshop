package control

import (
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest/queue"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// dispatchController is a subController with admission hooks, a working
// session holding a ticket that follows acme/widget#7, and the thread
// registered.
func dispatchController(t *testing.T, hooks ...config.AdmissionHook) (*Controller, *scanClock, *fakeThreads, domain.Ticket) {
	t.Helper()
	c, clk, src := subController(t)
	cfg := *c.config()
	cfg.Ingest.Admission = hooks
	lc, err := newLiveConfig(&cfg)
	require.NoError(t, err)
	c.live.Store(lc)
	sess := mkSession(t, c)
	tk := mkTicket(t, c, store.NewTicket{Title: "work", Pool: "dev", Meta: json.RawMessage(`{"github":{"repo":"acme/widget","issue":7}}`)})
	_, _, err = c.store.Claim(t.Context(), tk.ID, sess.ID, time.Hour)
	require.NoError(t, err)
	c.pollSubscriptions(t.Context(), src)
	return c, clk, src, sess
}

func comment(clk *scanClock, id, body string) threads.Comment {
	return threads.Comment{Comment: github.Comment{ID: id, Author: "bob", Kind: "comment", Body: body, At: clk.now().Add(time.Minute).Truncate(time.Second)}}
}

func inboxStates(t *testing.T, c *Controller) []string {
	t.Helper()
	its, err := ingest.InboxList(t.Context(), c.store, store.InboxFilter{})
	require.NoError(t, err)
	var out []string
	for _, it := range its {
		out = append(out, it.State)
	}
	return out
}

// TestDispatchMutatedPayload: what the session receives is the mutating
// hook's rewrite, not the raw poll.
func TestDispatchMutatedPayload(t *testing.T) {
	t.Parallel()
	c, clk, src, sess := dispatchController(t,
		mut("redact", `printf '{"patch":[{"op":"replace","path":"/payload/comment/body","value":"[redacted]"}]}'`))
	src.add("acme/widget#7", comment(clk, "c1", "the password is hunter2").Comment)
	c.pollSubscriptions(t.Context(), src)
	msgs := messagesTo(t, c, sess.ID)
	require.Len(t, msgs, 1)
	assert.Contains(t, msgs[0].Body, "[redacted]")
	assert.NotContains(t, msgs[0].Body, "hunter2")
	assert.Equal(t, []string{domain.InboxDispatched}, inboxStates(t, c))
}

// TestDispatchDenied: a validating deny means no delivery, and the read
// position still moves on.
func TestDispatchDenied(t *testing.T) {
	t.Parallel()
	c, clk, src, sess := dispatchController(t, val("nope", `echo '{"decision":"deny","reason":"spam"}'`))
	src.add("acme/widget#7", comment(clk, "c1", "buy now").Comment)
	c.pollSubscriptions(t.Context(), src)
	c.pollSubscriptions(t.Context(), src)
	assert.Empty(t, messagesTo(t, c, sess.ID))
	assert.Equal(t, []string{domain.InboxDenied}, inboxStates(t, c))
}

// TestDispatchHeldThenReleased: a held row is not delivered; once the
// human answers it is delivered, once.
func TestDispatchHeldThenReleased(t *testing.T) {
	t.Parallel()
	c, clk, src, sess := dispatchController(t, val("ask", `echo '{"decision":"ask_human","reason":"check"}'`))
	src.add("acme/widget#7", comment(clk, "c1", "hello").Comment)
	c.pollSubscriptions(t.Context(), src)
	assert.Empty(t, messagesTo(t, c, sess.ID))
	assert.Equal(t, []string{domain.InboxHeld}, inboxStates(t, c))

	asks, err := c.store.List(t.Context(), store.Filter{Label: needsHumanLabel})
	require.NoError(t, err)
	require.Len(t, asks, 1)
	_, err = store.Close(t.Context(), c.store, "admin", asks[0].ID, nil, "done")
	require.NoError(t, err)
	c.ingestPass(t.Context())
	c.ingestPass(t.Context())
	require.Len(t, messagesTo(t, c, sess.ID), 1)
	assert.Equal(t, []string{domain.InboxDispatched}, inboxStates(t, c))
}

// TestDispatchCrashAfterAdmit: a dispatcher that dies holding admitted
// rows, or after delivering but before marking them, leaves them to be
// claimed again; the write key makes the second pass deliver nothing new.
func TestDispatchCrashAfterAdmit(t *testing.T) {
	t.Parallel()
	c, clk, src, sess := dispatchController(t)
	src.add("acme/widget#7", comment(clk, "c1", "hello").Comment)
	// Write and admit only: the crash happens before dispatch.
	th := threads.Thread{Repo: "acme/widget", Number: 7}
	require.NoError(t, c.inboxComment(t.Context(), th, src.cs["acme/widget#7"][0]))
	ok, err := c.admitNext(t.Context())
	require.NoError(t, err)
	require.True(t, ok)
	// A dispatcher claims it and dies.
	it, err := ingest.InboxClaim(t.Context(), c.store, []string{domain.InboxAdmitted}, dispatchHolder, dispatchLease)
	require.NoError(t, err)
	c.ingestPass(t.Context())
	assert.Empty(t, messagesTo(t, c, sess.ID), "leased by the dead dispatcher")

	clk.advance(dispatchLease + time.Second)
	c.ingestPass(t.Context())
	require.Len(t, messagesTo(t, c, sess.ID), 1, "redelivered after the lease expires")

	// The same row admitted again (a lost dispatched write): no repeat.
	_, err = ingest.InboxRequeue(t.Context(), c.store, it.ID, domain.InboxDispatched, domain.InboxAdmitted)
	require.NoError(t, err)
	c.ingestPass(t.Context())
	assert.Len(t, messagesTo(t, c, sess.ID), 1, "the write key stops a second delivery")
}

// TestDispatchWebhookFirst: when a webhook copy of a comment is in the
// inbox first, the poller still gets its own row delivered.
func TestDispatchWebhookFirst(t *testing.T) {
	t.Parallel()
	c, clk, src, sess := dispatchController(t)
	cm := comment(clk, "c42", "hi")
	putInbox(t, c, domain.InboxItem{DeliveryID: "github:w1", NaturalKey: "github:comment:acme/widget:42:" + cm.At.UTC().Format(time.RFC3339)})
	src.add("acme/widget#7", cm.Comment)
	c.pollSubscriptions(t.Context(), src)
	require.Len(t, messagesTo(t, c, sess.ID), 1)
	assert.True(t, strings.Contains(messagesTo(t, c, sess.ID)[0].Body, "hi"))
}

// admitComments writes n comments on the followed thread to the inbox
// and admits them, without dispatching.
func admitComments(t *testing.T, c *Controller, clk *scanClock, src *fakeThreads, n int) []string {
	t.Helper()
	th := threads.Thread{Repo: "acme/widget", Number: 7}
	var bodies []string
	for i := range n {
		body := fmt.Sprintf("note-%03d", i)
		cm := comment(clk, fmt.Sprintf("c%d", i), body)
		src.add("acme/widget#7", cm.Comment)
		require.NoError(t, c.inboxComment(t.Context(), th, cm))
		bodies = append(bodies, body)
	}
	for {
		ok, err := c.admitNext(t.Context())
		require.NoError(t, err)
		if !ok {
			return bodies
		}
	}
}

// deliveredCounts counts how often each body reached the session.
func deliveredCounts(t *testing.T, c *Controller, to string, bodies []string) map[string]int {
	t.Helper()
	got := map[string]int{}
	for _, m := range messagesTo(t, c, to) {
		for _, b := range bodies {
			got[b] += strings.Count(m.Body, b)
		}
	}
	return got
}

func setDispatch(t *testing.T, c *Controller, mode string) {
	t.Helper()
	cfg := *c.config()
	cfg.Ingest.Dispatch = mode
	lc, err := newLiveConfig(&cfg)
	require.NoError(t, err)
	c.live.Store(lc)
}

// TestDispatchRacingDispatchers: the controller and two workers dispatch
// the same admitted rows at once; every row is delivered exactly once.
func TestDispatchRacingDispatchers(t *testing.T) {
	t.Parallel()
	c, clk, src, sess := dispatchController(t)
	bodies := admitComments(t, c, clk, src, 30)

	var wg sync.WaitGroup
	errs := make([]error, 3)
	wg.Go(func() { _, errs[0] = c.dispatchAll(t.Context(), dispatchHolder) })
	wg.Go(func() { _, errs[1] = worker(c, "w1").DispatchOnce(t.Context()) })
	wg.Go(func() { _, errs[2] = worker(c, "w2").DispatchOnce(t.Context()) })
	wg.Wait()
	for _, err := range errs {
		require.NoError(t, err)
	}
	for _, b := range bodies {
		assert.Equal(t, 1, deliveredCounts(t, c, sess.ID, bodies)[b], b)
	}
	for _, st := range inboxStates(t, c) {
		assert.Equal(t, domain.InboxDispatched, st)
	}
}

// TestDispatchWorkerOnlyWhenExternal: with ingest.dispatch external the
// controller's pass leaves admitted rows to `ingest work --dispatch`.
func TestDispatchWorkerOnlyWhenExternal(t *testing.T) {
	t.Parallel()
	c, clk, src, sess := dispatchController(t)
	setDispatch(t, c, config.IngestWorkersExternal)
	bodies := admitComments(t, c, clk, src, 2)
	c.ingestPass(t.Context())
	assert.Empty(t, messagesTo(t, c, sess.ID))
	assert.Equal(t, []string{domain.InboxAdmitted, domain.InboxAdmitted}, inboxStates(t, c))

	w := worker(c, "w1")
	w.Dispatch, w.NoAdmit = true, true
	_, d, err := w.Pass(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 2, d)
	for _, b := range bodies {
		assert.Equal(t, 1, deliveredCounts(t, c, sess.ID, bodies)[b], b)
	}
	require.Len(t, c.queue().Workers(), 1, "a dispatch call is a heartbeat")
}

// TestDispatchWorkerDiesMidLease: a worker that claims admitted rows and
// dies leaves them leased; after the lease another worker delivers them,
// once, and the dead worker cannot mark them.
func TestDispatchWorkerDiesMidLease(t *testing.T) {
	t.Parallel()
	c, clk, src, sess := dispatchController(t)
	setDispatch(t, c, config.IngestWorkersExternal)
	bodies := admitComments(t, c, clk, src, 1)
	dead, err := ingest.InboxClaim(t.Context(), c.store, []string{domain.InboxAdmitted}, queue.WorkerPrefix+"dead", dispatchLease)
	require.NoError(t, err)

	n, err := worker(c, "w2").DispatchOnce(t.Context())
	require.NoError(t, err)
	assert.Zero(t, n, "leased by the dead worker")
	assert.Empty(t, messagesTo(t, c, sess.ID))

	clk.advance(dispatchLease + time.Second)
	n, err = worker(c, "w2").DispatchOnce(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	assert.Equal(t, 1, deliveredCounts(t, c, sess.ID, bodies)[bodies[0]])
	assert.Equal(t, []string{domain.InboxDispatched}, inboxStates(t, c))

	_, err = ingest.InboxSetState(t.Context(), c.store, dead.ID, queue.WorkerPrefix+"dead", store.InboxUpdate{State: domain.InboxDispatched})
	require.ErrorIs(t, err, domain.ErrConflict)
}
