package control

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// TestSweepAttentionChatsReadsDoNotGrow (#1514): one sweep pass reads the
// store a bounded number of times however many attention items already
// have their chat. It used to Get, List and route every item each tick.
func TestSweepAttentionChatsReadsDoNotGrow(t *testing.T) {
	t.Parallel()
	reads := func(t *testing.T, items int) int64 {
		t.Helper()
		cfg := &config.Config{
			Projects:  map[string]config.Project{"js": {}},
			Agents:    map[string]config.Agent{"fake": {Command: "/bin/false"}},
			Pools:     map[string]config.Pool{"operator": {Type: config.PoolChat, Agent: "fake", Dir: t.TempDir(), MaxSessions: 1000}},
			Attention: config.Attention{PrestartMax: 1000},
		}
		c := fixtureController(t, config.Root{Dir: t.TempDir()}, cfg, defaultClock(), nil)
		rc := &readCounter{Store: c.store}
		c.store = rc
		for range items {
			q := mkTicket(t, c, store.NewTicket{Title: "which branch?", Labels: []string{attention.QuestionLabel}})
			key := attention.Key("question", q.ID)
			mkTicket(t, c, store.NewTicket{
				Kind: domain.KindSession, Pool: "operator",
				Fields: json.RawMessage(`{"agent":"fake","key":"` + key + `"}`),
			})
		}
		before := rc.gets.Load() + rc.lists.Load()
		c.sweepAttentionChats(t.Context(), c.config())
		return rc.gets.Load() + rc.lists.Load() - before
	}
	small, large := reads(t, 3), reads(t, 30)
	assert.Equal(t, small, large, "reads in one sweep pass do not depend on the item count")
	require.Positive(t, small)
}
