package storetest

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// DefaultTime is a fixed UTC timestamp for deterministic test clocks.
var DefaultTime = time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)

// CreateTicket creates a ticket with defaults Project="js", Kind=KindTask and actor "admin".
func CreateTicket(t testing.TB, st store.Store, nt store.NewTicket) domain.Ticket {
	t.Helper()
	if nt.Project == "" {
		nt.Project = proj
	}
	if nt.Kind == "" {
		nt.Kind = domain.KindTask
	}
	tk, err := store.Create(t.Context(), st, "admin", nt)
	require.NoError(t, err)
	return tk
}

// CreateSession creates a session ticket in pool with agent "fake".
func CreateSession(t testing.TB, st store.Store, pool string) domain.Ticket {
	t.Helper()
	if pool == "" {
		pool = "dev"
	}
	return CreateTicket(t, st, store.NewTicket{
		Kind: domain.KindSession, Title: "s", Pool: pool,
		Fields: json.RawMessage(`{"agent":"fake"}`),
	})
}

// CreateRun creates an open running workflow run ticket.
func CreateRun(t testing.TB, st store.Store, workflow, key string, meta json.RawMessage) domain.Ticket {
	t.Helper()
	f, err := json.Marshal(domain.RunFields{Workflow: workflow, Key: key, State: domain.RunRunning})
	require.NoError(t, err)
	title := workflow
	if key != "" {
		title = key
	}
	return CreateTicket(t, st, store.NewTicket{
		Kind: domain.KindRun, Title: title, Fields: f, Meta: meta,
	})
}

// CreateStep creates a workflow step ticket under runID.
func CreateStep(t testing.TB, st store.Store, runID, name, pool string, index int) domain.Ticket {
	t.Helper()
	f, err := json.Marshal(domain.StepFields{Run: runID, Step: name, Index: index, Retries: 3})
	require.NoError(t, err)
	return CreateTicket(t, st, store.NewTicket{
		Kind: domain.KindStep, Title: name, Pool: pool, ParentID: runID, Fields: f,
	})
}

// Claim claims id for holder with a 1h lease and returns the ticket and claim.
func Claim(t testing.TB, st store.Store, id, holder string) (domain.Ticket, store.Claim) {
	t.Helper()
	tk, cl, err := st.Claim(t.Context(), id, holder, time.Hour)
	require.NoError(t, err)
	return tk, cl
}

// Close closes id as "admin" with resolution.
func Close(t testing.TB, st store.Store, id, resolution string) domain.Ticket {
	t.Helper()
	tk, err := store.Close(t.Context(), st, "admin", id, nil, resolution)
	require.NoError(t, err)
	return tk
}

// Get fetches id or fails t.
func Get(t testing.TB, st store.Store, id string) domain.Ticket {
	t.Helper()
	tk, err := st.Get(t.Context(), id)
	require.NoError(t, err)
	return tk
}

// Comments lists comments on id or fails t.
func Comments(t testing.TB, st store.Store, id string) []domain.Comment {
	t.Helper()
	cs, err := store.Comments(t.Context(), st, id)
	require.NoError(t, err)
	return cs
}

// AddComment appends a comment to id or fails t.
func AddComment(t testing.TB, st store.Store, actor, id, body string) domain.Comment {
	t.Helper()
	cm, err := store.AddComment(t.Context(), st, actor, id, body)
	require.NoError(t, err)
	return cm
}

// AddEdge adds edge e as "admin" or fails t.
func AddEdge(t testing.TB, st store.Store, e domain.Edge) {
	t.Helper()
	require.NoError(t, store.AddEdge(t.Context(), st, "admin", e))
}

// SetPackMeta updates one pack metadata entry on ticket id.
func SetPackMeta(ctx context.Context, st store.Store, actor, id, pack string, v any) (domain.Ticket, error) {
	tk, err := st.Get(ctx, id)
	if err != nil {
		return tk, err
	}
	m := map[string]json.RawMessage{}
	if len(tk.Meta) > 0 {
		_ = json.Unmarshal(tk.Meta, &m)
	}
	b, err := json.Marshal(v)
	if err != nil {
		return tk, err
	}
	m[pack] = b
	raw, err := json.Marshal(m)
	if err != nil {
		return tk, err
	}
	return st.Update(ctx, actor, id, store.Update{Meta: raw})
}

// CallCounter wraps a store.Store and counts read operations for query-bound tests.
type CallCounter struct {
	store.Store
	mu       sync.Mutex
	Lists    int
	Children int
	Gets     int
	Comments int
	Threads  int
}

// Reset zeroes all counters.
func (c *CallCounter) Reset() {
	c.mu.Lock()
	c.Lists, c.Children, c.Gets, c.Comments, c.Threads = 0, 0, 0, 0, 0
	c.mu.Unlock()
}

// Total returns the sum of all counted read calls.
func (c *CallCounter) Total() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.Lists + c.Children + c.Gets + c.Comments + c.Threads
}

// List counts child vs non-child List calls and delegates.
func (c *CallCounter) List(ctx context.Context, f store.Filter) ([]domain.Ticket, error) {
	c.mu.Lock()
	if f.ParentID != "" || len(f.ParentIDs) != 0 {
		c.Children++
	} else {
		c.Lists++
	}
	c.mu.Unlock()
	return c.Store.List(ctx, f)
}

// Get counts Get calls and delegates.
func (c *CallCounter) Get(ctx context.Context, id string) (domain.Ticket, error) {
	c.mu.Lock()
	c.Gets++
	c.mu.Unlock()
	return c.Store.Get(ctx, id)
}

// CommentsFor counts CommentsFor calls and delegates.
func (c *CallCounter) CommentsFor(ctx context.Context, ids []string) (map[string][]domain.Comment, error) {
	c.mu.Lock()
	c.Comments++
	c.mu.Unlock()
	return c.Store.CommentsFor(ctx, ids)
}

// Thread counts Thread calls and delegates.
func (c *CallCounter) Thread(ctx context.Context, id string, p store.Parts) (store.Thread, error) {
	c.mu.Lock()
	c.Threads++
	c.mu.Unlock()
	return c.Store.Thread(ctx, id, p)
}
