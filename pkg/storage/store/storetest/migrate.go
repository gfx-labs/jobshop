package storetest

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/knowledge"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// CheckMigratedInbox asserts the migrated inbox row 40, dedup against
// naturalKey, and that a new insert receives wantNewID. It returns row 40
// for backend-specific assertions.
func CheckMigratedInbox(t *testing.T, s store.Store, naturalKey string, wantNewID int64) domain.InboxItem {
	t.Helper()
	ctx := t.Context()
	it, err := ingest.InboxGet(ctx, s, 40)
	require.NoError(t, err)
	assert.Equal(t, "d40", it.DeliveryID)
	assert.Equal(t, "issue_comment", it.Kind)
	assert.Equal(t, naturalKey, it.NaturalKey)
	assert.Equal(t, domain.InboxAdmitted, it.State)
	assert.JSONEq(t, `{"x":1}`, string(it.Payload))
	assert.JSONEq(t, `{"ok":true}`, string(it.Admitted))
	assert.JSONEq(t, `[{"name":"h"}]`, string(it.HookResults))
	assert.Equal(t, "w", it.Holder)
	assert.Equal(t, time.UnixMilli(9000).UTC(), it.LeaseUntil)
	assert.EqualValues(t, 2, it.Attempts)
	assert.Equal(t, time.UnixMilli(5000).UTC(), it.ReceivedAt)

	_, dup, err := ingest.InboxPut(ctx, s, domain.InboxItem{Source: "github", DeliveryID: "poll:x", NaturalKey: naturalKey})
	require.NoError(t, err)
	assert.True(t, dup, "natural key of a migrated row")
	n, dup, err := ingest.InboxPut(ctx, s, domain.InboxItem{
		Source: "github", DeliveryID: fmt.Sprintf("new%d", wantNewID), Payload: json.RawMessage(`{}`),
	})
	require.NoError(t, err)
	assert.False(t, dup)
	assert.Equal(t, wantNewID, n.ID, "past the highest id")
	return it
}

// CheckMigratedLearning asserts the migrated learning row 7. When wantTicket
// is non-empty it also checks Ticket and Session.
func CheckMigratedLearning(t *testing.T, s store.Store, wantTicket string) {
	t.Helper()
	l, err := knowledge.GetLearning(t.Context(), s, 7)
	require.NoError(t, err)
	assert.Equal(t, "workaround", l.Kind)
	assert.Equal(t, "paste got", l.Fix)
	assert.Equal(t, "repo:a/b", l.Scope)
	if wantTicket != "" {
		assert.Equal(t, wantTicket, l.Ticket)
		assert.Equal(t, "sess", l.Session)
	}
	assert.Equal(t, domain.LearningApplied, l.Status)
	assert.Equal(t, "https://x/pull/1", l.PR)
	assert.Equal(t, "helped: x", l.Gate)
	assert.Equal(t, time.UnixMilli(1000).UTC(), l.CreatedAt)
}

// CheckMigratedMemoryEdits asserts the two migrated memory_edits rows (5 and 3).
func CheckMigratedMemoryEdits(t *testing.T, s store.Store) {
	t.Helper()
	all, err := knowledge.ListEdits(t.Context(), s, "", 0)
	require.NoError(t, err)
	require.Len(t, all, 2)
	w, e := all[0], all[1]
	assert.Equal(t, int64(3), e.ID)
	assert.Equal(t, "https://x/pull/1", e.PR)
	assert.Equal(t, []int64{7, 8}, e.Learnings)
	assert.Equal(t, []string{"dev"}, e.Pools)
	assert.Equal(t, time.UnixMilli(1000).UTC(), e.MergedAt)
	assert.Equal(t, 4, e.Baseline.Runs)
	assert.Equal(t, 5, e.After.Runs)
	assert.Equal(t, domain.EditHelped, e.State)
	assert.Equal(t, "fewer retries", e.Reason)
	assert.Equal(t, time.UnixMilli(5000).UTC(), e.EvaluatedAt)
	assert.Equal(t, time.UnixMilli(900).UTC(), e.CreatedAt)

	assert.Equal(t, int64(5), w.ID)
	assert.Equal(t, "memory/global.md", w.Path)
	assert.Equal(t, "old text", w.Before)
	assert.True(t, w.Existed)
	assert.Equal(t, domain.EditPending, w.State)
}

// CheckMigratedMemoryEditsNext verifies that the migrated PR stays unique and,
// when checkWriteNext is true, that new write edits continue past id 5.
func CheckMigratedMemoryEditsNext(t *testing.T, s store.Store, checkWriteNext bool) {
	t.Helper()
	ctx := t.Context()
	again, err := knowledge.AddPREdit(ctx, s, domain.MemoryEdit{PR: "https://x/pull/1", MergedAt: time.UnixMilli(3000)})
	require.NoError(t, err)
	assert.Equal(t, int64(3), again.ID)
	if checkWriteNext {
		n, err := knowledge.AddWriteEdit(ctx, s, domain.MemoryEdit{Path: "memory/global.md", MergedAt: time.UnixMilli(3000)})
		require.NoError(t, err)
		assert.Equal(t, int64(6), n.ID)
	}
}
