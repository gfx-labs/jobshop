package sqlite_test

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
)

func TestEditFields(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := openTest(t, sqlite.Options{})
	rf, err := json.Marshal(domain.RunFields{Workflow: "work", Key: "k1", State: domain.RunRunning})
	require.NoError(t, err)
	run, err := store.Create(ctx, s, "test", store.NewTicket{
		Project: "p", Kind: domain.KindRun, Title: "r", Fields: rf,
	})
	require.NoError(t, err)

	// Unchanged returns current ticket without bumping revision.
	got, err := store.EditFields(ctx, s, "test", run.ID, func(_ domain.Ticket, _ *domain.RunFields) (bool, error) {
		return false, nil
	})
	require.NoError(t, err)
	assert.Equal(t, run.Revision, got.Revision)

	// Conflict on first attempt triggers retry and sees fresh state.
	attempts := 0
	got, err = store.EditFields(ctx, s, "test", run.ID, func(tk domain.Ticket, f *domain.RunFields) (bool, error) {
		attempts++
		if attempts == 1 {
			title := "r2"
			_, uerr := s.Update(ctx, "other", tk.ID, store.Update{Title: &title})
			require.NoError(t, uerr)
		}
		f.State = domain.RunDone
		return true, nil
	})
	require.NoError(t, err)
	assert.Equal(t, 2, attempts)
	assert.Equal(t, "r2", got.Title)
	dec, err := domain.DecodeFields[domain.RunFields](got)
	require.NoError(t, err)
	assert.Equal(t, domain.RunDone, dec.State)

	// Error from callback aborts immediately without retry.
	sentinel := errors.New("stop")
	_, err = store.EditFields(ctx, s, "test", run.ID, func(_ domain.Ticket, _ *domain.RunFields) (bool, error) {
		return true, sentinel
	})
	assert.ErrorIs(t, err, sentinel)

	// Persistent conflicts exhaust retries and return ErrConflict.
	_, err = store.EditFields(ctx, s, "test", run.ID, func(tk domain.Ticket, f *domain.RunFields) (bool, error) {
		title := tk.Title + "x"
		_, uerr := s.Update(ctx, "other", tk.ID, store.Update{Title: &title})
		require.NoError(t, uerr)
		f.Key = "next"
		return true, nil
	})
	assert.ErrorIs(t, err, domain.ErrConflict)
}

func TestEditMeta(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	s := openTest(t, sqlite.Options{})
	tk, err := store.Create(ctx, s, "test", store.NewTicket{
		Project: "p", Kind: domain.KindTask, Title: "t",
		Meta: json.RawMessage(`{"a":{"x":"1"}}`),
	})
	require.NoError(t, err)

	// Unchanged skips write.
	got, err := store.EditMeta(ctx, s, "test", tk.ID, func(_ domain.Ticket, _ map[string]json.RawMessage) (bool, error) {
		return false, nil
	})
	require.NoError(t, err)
	assert.Equal(t, tk.Revision, got.Revision)

	// Conflict on first attempt replays on fresh meta, preserving concurrent pack updates.
	attempts := 0
	got, err = store.EditMeta(ctx, s, "test", tk.ID, func(cur domain.Ticket, m map[string]json.RawMessage) (bool, error) {
		attempts++
		if attempts == 1 {
			_, uerr := s.Update(ctx, "other", cur.ID, store.Update{Meta: json.RawMessage(`{"a":{"x":"1"},"b":{"y":"2"}}`)})
			require.NoError(t, uerr)
		}
		m["c"] = json.RawMessage(`{"z":"3"}`)
		return true, nil
	})
	require.NoError(t, err)
	assert.Equal(t, 2, attempts)
	m := domain.MetaMap(got.Meta)
	assert.Contains(t, m, "a")
	assert.Contains(t, m, "b")
	assert.Contains(t, m, "c")

	// Persistent conflicts return ErrConflict.
	_, err = store.EditMeta(ctx, s, "test", tk.ID, func(cur domain.Ticket, m map[string]json.RawMessage) (bool, error) {
		title := cur.Title + "x"
		_, uerr := s.Update(ctx, "other", cur.ID, store.Update{Title: &title})
		require.NoError(t, uerr)
		m["d"] = json.RawMessage(`{"k":"v"}`)
		return true, nil
	})
	assert.ErrorIs(t, err, domain.ErrConflict)
}
