package triggers

import (
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
)

// backoffHost is a Host with a store and a clock, which is all cooldownFor
// reads.
type backoffHost struct {
	Host
	now time.Time
	st  store.Store
}

func (h *backoffHost) Now() time.Time     { return h.now }
func (h *backoffHost) Store() store.Store { return h.st }

// TestCooldownForOwnSession: a pass that starts and closes a plan session
// and changes nothing else backs off to the cap, and a run that starts
// resets it (JOB-235).
func TestCooldownForOwnSession(t *testing.T) {
	t.Parallel()
	h := &backoffHost{now: time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)}
	st, err := sqlite.Open(t.Context(), filepath.Join(t.TempDir(), "j.db"), sqlite.Options{Now: func() time.Time { return h.now }})
	require.NoError(t, err)
	t.Cleanup(func() { _ = st.Close() })
	h.st = st
	e := New(h)
	const name = "replan"
	tr := config.Trigger{Cooldown: "10m", CooldownMax: "2h"}

	create := func(nt store.NewTicket) domain.Ticket {
		t.Helper()
		nt.Project = "js"
		out, err := store.Create(t.Context(), st, "test", nt)
		require.NoError(t, err)
		return out
	}
	closeTicket := func(id string) domain.Ticket {
		t.Helper()
		out, err := store.Close(t.Context(), st, "test", id, nil, "done")
		require.NoError(t, err)
		return out
	}
	// pass files the trigger's ticket, starts a plan session for it, then
	// closes both a minute later, and returns when the newest one closed.
	pass := func() time.Time {
		t.Helper()
		task := create(store.NewTicket{
			Kind: domain.KindTask, Title: "Plan next step",
			Meta: json.RawMessage(`{"trigger":{"name":"` + name + `"}}`),
		})
		h.now = h.now.Add(time.Second)
		sess := create(store.NewTicket{
			Kind: domain.KindSession, Title: "plan session",
			Fields: json.RawMessage(`{"agent":"fake"}`),
		})
		h.now = h.now.Add(time.Minute)
		closeTicket(sess.ID)
		return closeTicket(task.ID).ClosedAt
	}
	// wait returns the cooldown once the plain one has passed, where the
	// backoff is read.
	wait := func(base time.Time) time.Duration {
		t.Helper()
		h.now = base.Add(10*time.Minute + time.Second)
		d, err := e.cooldownFor(t.Context(), name, tr, base)
		require.NoError(t, err)
		return d
	}

	var base time.Time
	for i, want := range []time.Duration{20 * time.Minute, 40 * time.Minute, 80 * time.Minute, 2 * time.Hour, 2 * time.Hour} {
		base = pass()
		assert.Equal(t, want, wait(base), "after idle pass %d", i+1)
		h.now = base.Add(want)
	}

	// A run starts: the next pass is not idle, so the wait is plain again.
	h.now = base.Add(time.Hour)
	create(store.NewTicket{Kind: domain.KindRun, Title: "run", Fields: json.RawMessage(`{"workflow":"w","state":"running"}`)})
	h.now = base.Add(2*time.Hour - time.Second)
	d, err := e.cooldownFor(t.Context(), name, tr, base)
	require.NoError(t, err)
	assert.Equal(t, 10*time.Minute, d, "a run started since the last pass")
}
