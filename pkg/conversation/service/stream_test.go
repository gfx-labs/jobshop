package service_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	host "github.com/gfx-labs/acphost/pkg/acphost"
	"github.com/gfx-labs/jobshop/pkg/conversation/service"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func journalLine(seq int64, text string) string {
	return fmt.Sprintf(`{"seq":%d,"t":%d,"from":"agent","msg":{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"agent_message_chunk","content":{"text":%q}}}}}`+"\n", seq, 1000+seq, text)
}

func TestSubscriptionReplayTailAndRedact(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	// Frame 1 opens a tool call before the tail window so decoding earlier frames
	// preserves its title for frame 5; frame 5 carries a secret in rawOutput.
	var b strings.Builder
	b.WriteString(`{"seq":1,"t":1001,"from":"agent","msg":{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"tool_call","toolCallId":"tc1","title":"bash"}}}}` + "\n")
	for i := int64(2); i <= 4; i++ {
		b.WriteString(journalLine(i, fmt.Sprintf("msg-%d", i)))
	}
	b.WriteString(`{"seq":5,"t":1005,"from":"agent","msg":{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"tool_call_update","toolCallId":"tc1","status":"completed","rawOutput":"out SECRET"}}}}` + "\n")
	testutil.WriteText(t, filepath.Join(dir, host.JournalFile), b.String())

	var got []rpc.SessionEvent
	sub := service.Subscription{
		Dir:    dir,
		Clock:  clock.NewFake(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)),
		Redact: func(s string) string { return strings.ReplaceAll(s, "SECRET", "[redacted]") },
		Send: func(ev rpc.SessionEvent) error {
			got = append(got, ev)
			return nil
		},
	}
	closed := domain.Ticket{ID: "s1", Status: domain.StatusClosed, Resolution: "done"}
	res, err := sub.Run(t.Context(), closed, rpc.SessionSubscribeParams{ID: "s1", Tail: 2})
	require.NoError(t, err)
	assert.True(t, res.Closed)
	assert.Equal(t, "done", res.Resolution)
	assert.Equal(t, int64(5), res.Seq)

	require.Len(t, got, 3)
	assert.Equal(t, rpc.EventState, got[0].Type)
	assert.Equal(t, int64(4), got[0].First)
	assert.Equal(t, int64(4), got[1].Seq)
	assert.Equal(t, "msg-4", got[1].Text)
	assert.Equal(t, int64(5), got[2].Seq)
	require.NotNil(t, got[2].Tool)
	assert.Equal(t, "bash", got[2].Tool.Title, "earlier frames keep tool titles across Tail")
	assert.Equal(t, "out [redacted]", got[2].Tool.Output)
}

func TestSubscriptionFollowsAppendsAndClose(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, host.JournalFile)
	testutil.WriteText(t, path, journalLine(1, "first"))

	var mu sync.Mutex
	cur := domain.Ticket{ID: "s1", Status: domain.StatusOpen}
	changes := make(chan rpc.Event, 4)
	sent := make(chan rpc.SessionEvent, 8)
	sub := service.Subscription{
		Dir:     dir,
		Clock:   clock.NewFake(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)),
		Changes: changes,
		Get: func(context.Context, string) (domain.Ticket, error) {
			mu.Lock()
			defer mu.Unlock()
			return cur, nil
		},
		Send: func(ev rpc.SessionEvent) error {
			sent <- ev
			return nil
		},
	}

	type outcome struct {
		res rpc.SessionSubscribeResult
		err error
	}
	done := make(chan outcome, 1)
	go func() {
		res, err := sub.Run(t.Context(), cur, rpc.SessionSubscribeParams{ID: "s1"})
		done <- outcome{res, err}
	}()

	// Initial state + frame 1.
	assert.Equal(t, rpc.EventState, (<-sent).Type)
	ev := <-sent
	assert.Equal(t, int64(1), ev.Seq)
	assert.Equal(t, "first", ev.Text)

	// Append frame 2 while open: watcher wakes Run.
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	require.NoError(t, err)
	_, err = f.WriteString(journalLine(2, "second"))
	require.NoError(t, err)
	require.NoError(t, f.Close())

	ev = <-sent
	assert.Equal(t, int64(2), ev.Seq)
	assert.Equal(t, "second", ev.Text)

	// Close the ticket and signal Changes: Run sends closed state and returns.
	mu.Lock()
	cur.Status, cur.Resolution = domain.StatusClosed, "done"
	mu.Unlock()
	changes <- rpc.Event{ID: "s1"}

	st := <-sent
	assert.Equal(t, rpc.EventState, st.Type)
	assert.Equal(t, domain.StatusClosed, st.Status)
	assert.Equal(t, "done", st.Resolution)

	out := <-done
	require.NoError(t, out.err)
	assert.True(t, out.res.Closed)
	assert.Equal(t, int64(2), out.res.Seq)
}

func TestSubscriptionLaggedReturnsError(t *testing.T) {
	t.Parallel()
	lagged := make(chan struct{})
	close(lagged)
	sub := service.Subscription{
		Dir:     t.TempDir(),
		Clock:   clock.NewFake(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)),
		Changes: make(chan rpc.Event),
		Lagged:  lagged,
		Send:    func(rpc.SessionEvent) error { return nil },
	}
	_, err := sub.Run(t.Context(), domain.Ticket{ID: "s1", Status: domain.StatusOpen}, rpc.SessionSubscribeParams{ID: "s1"})
	require.ErrorContains(t, err, "lagged")
}
