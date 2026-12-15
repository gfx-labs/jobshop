package control

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/gfx-labs/acphost/pkg/userns"
	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/sandbox"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestResourceWaitSignalAndAttention: a ticket held back by a full
// resource is a resource_wait finding and an attention item once it has
// waited long enough (#408).
func TestResourceWaitSignalAndAttention(t *testing.T) {
	t.Parallel()
	c, clk, _ := subController(t)
	ctx := t.Context()
	require.NoError(t, c.store.SetResources(ctx, domain.ResourceConfig{Caps: map[string]int{"emu": 1}}))
	run := mkTicket(t, c, store.NewTicket{Kind: domain.KindRun, Title: "r", Fields: json.RawMessage(`{"workflow":"w","state":"running"}`)})
	step := func(title string) domain.Ticket {
		return mkTicket(t, c, store.NewTicket{
			Kind: domain.KindStep, Title: title, Pool: "dev", ParentID: run.ID,
			Fields: json.RawMessage(`{"run":"` + run.ID + `","step":"` + title + `","retries":3,"resources":["emu"]}`),
		})
	}
	a := step("a")
	b := step("b")
	_, _, err := c.store.Claim(ctx, a.ID, "s1", time.Hour)
	require.NoError(t, err)

	found, err := c.signalResourceWait(ctx, clk.now(), 30*time.Minute)
	require.NoError(t, err)
	assert.Empty(t, found, "not waited long enough")
	c.config().Attention.ResourceWait = "30m"
	items, err := c.attentionItems(ctx, c.config())
	require.NoError(t, err)
	assert.Empty(t, items)

	clk.advance(time.Hour)
	found, err = c.signalResourceWait(ctx, clk.now(), 30*time.Minute)
	require.NoError(t, err)
	require.Len(t, found, 1)
	assert.Equal(t, triggers.Finding{Signal: config.SignalResourceWait, Subject: b.ID, Detail: "waiting on emu, 0 ahead (1/1 held) for 1h0m0s"}, found[0])
	items, err = c.attentionItems(ctx, c.config())
	require.NoError(t, err)
	require.Len(t, items, 1)
	assert.Equal(t, rpc.AttentionResource, items[0].Kind)
	assert.Equal(t, b.ID, items[0].ID)
	assert.Contains(t, items[0].Title, "waiting on emu")
}

const slotYAML = `projects:
  js: {}
agents:
  fake: {command: /bin/false}
pools:
  dev:
    agent: fake
    dir: %[1]q
    isolation:
      user: {uid: 1000, map_uid: 100000, map_gid: 100000, groups: ["100"], per_session: {range: 2}}
  plain: {agent: fake, dir: %[1]q}
`

// createSlotSession does what newSession does for the slot (pick under
// slotMu, store it on the row) without starting a runner.
func createSlotSession(t *testing.T, c *Controller, pool string) (domain.Ticket, error) {
	t.Helper()
	c.slotMu.Lock()
	defer c.slotMu.Unlock()
	slot, err := c.sessionSlot(t.Context(), c.config(), pool)
	if err != nil {
		return domain.Ticket{}, err
	}
	fields, err := json.Marshal(domain.SessionFields{Agent: "fake", Slot: slot})
	require.NoError(t, err)
	return store.Create(t.Context(), c.store, "test", store.NewTicket{Project: "js", Kind: domain.KindSession, Title: "s", Pool: pool, Fields: fields})
}

func slotOf(t *testing.T, tk domain.Ticket) int {
	t.Helper()
	f, err := domain.DecodeFields[domain.SessionFields](tk)
	require.NoError(t, err)
	require.NotNil(t, f.Slot)
	return *f.Slot
}

// TestSlotAllocation (#540): lowest free slot, reuse after a session
// ends, a full range blocks both create and scale up, and pools without
// per_session get no slot and no limit.
func TestSlotAllocation(t *testing.T) {
	c, _, _ := scanControllerYAML(t, slotYAML)
	ctx := t.Context()

	assert.Equal(t, 2, c.slotCapacity(ctx, c.config(), "dev"))
	assert.Equal(t, -1, c.slotCapacity(ctx, c.config(), "plain"), "no per_session: no limit")
	s, err := c.sessionSlot(ctx, c.config(), "plain")
	require.NoError(t, err)
	assert.Nil(t, s)

	a, err := createSlotSession(t, c, "dev")
	require.NoError(t, err)
	b, err := createSlotSession(t, c, "dev")
	require.NoError(t, err)
	assert.Equal(t, 0, slotOf(t, a))
	assert.Equal(t, 1, slotOf(t, b))
	assert.Equal(t, 0, c.slotCapacity(ctx, c.config(), "dev"), "full range: scale up gets no starts")

	_, err = createSlotSession(t, c, "dev")
	require.ErrorIs(t, err, errSlotsFull)

	// Ending the slot-0 session frees slot 0, the lowest free.
	_, err = store.Close(ctx, c.store, "test", a.ID, nil, "done")
	require.NoError(t, err)
	assert.Equal(t, 1, c.slotCapacity(ctx, c.config(), "dev"))
	d, err := createSlotSession(t, c, "dev")
	require.NoError(t, err)
	assert.Equal(t, 0, slotOf(t, d))
}

// TestRemoveSlotHome (JOB-28): closing a per_session session deletes its
// slot's home and leaves the other slot's; an open session keeps its own.
func TestRemoveSlotHome(t *testing.T) {
	c, _, _ := scanControllerYAML(t, slotYAML)
	ctx := t.Context()
	a, err := createSlotSession(t, c, "dev")
	require.NoError(t, err)
	b, err := createSlotSession(t, c, "dev")
	require.NoError(t, err)
	ha, hb := c.mappedHomeDir("dev", new(slotOf(t, a))), c.mappedHomeDir("dev", new(slotOf(t, b)))
	for _, h := range []string{ha, hb} {
		require.NoError(t, os.MkdirAll(filepath.Join(h, ".cache"), 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(h, ".cache", "f"), []byte("x"), 0o600))
	}

	c.removeSlotHome(c.config(), a)
	assert.DirExists(t, ha, "open session keeps its home")

	closed, err := store.Close(ctx, c.store, "test", a.ID, nil, "done")
	require.NoError(t, err)
	c.removeSlotHome(c.config(), closed)
	assert.NoDirExists(t, ha)
	assert.DirExists(t, hb)
}

// TestSlotRestart: a new controller over the same store sees the
// persisted slots, so it neither reuses a live session's slot nor moves
// a session to another one.
func TestSlotRestart(t *testing.T) {
	c, _, _ := scanControllerYAML(t, slotYAML)
	a, err := createSlotSession(t, c, "dev")
	require.NoError(t, err)

	c2 := &Controller{root: c.root, live: c.live, store: c.store, opt: c.opt, log: c.log}
	got, err := c2.store.Get(t.Context(), a.ID)
	require.NoError(t, err)
	assert.Equal(t, 0, slotOf(t, got), "slot read back from the row")
	b, err := createSlotSession(t, c2, "dev")
	require.NoError(t, err)
	assert.Equal(t, 1, slotOf(t, b), "slot 0 is still taken after restart")
}

// TestApplySlotMapCount: the session reserves the ids from its slot to
// the end of the pool's block, so acphost rejects a range that runs past
// the subuid entry at slot 0, not only at the last slot (#722).
func TestApplySlotMapCount(t *testing.T) {
	u := config.IsolationUser{MapUID: 100000, MapGID: 200000, Groups: []string{"100"}, PerSession: &config.PerSession{Range: 4}}
	for slot, want := range []int{4, 3, 2, 1} {
		user := &userns.User{MapUID: 100000, MapGID: 200000}
		require.NoError(t, sandbox.ApplySlot(user, u, &slot))
		assert.Equal(t, want, user.MapCount, "slot %d", slot)
		assert.Equal(t, 100000+user.MapCount+slot, 100004, "block end")
	}
}

// TestPoolHasLabels (JOB-81): every wanted label must be on the pool, and
// k=v matches the label k:v.
func TestPoolHasLabels(t *testing.T) {
	t.Parallel()
	p := config.Pool{Labels: []string{"instance:sap", "pack:github", "review"}}
	for _, tc := range []struct {
		want []string
		ok   bool
	}{
		{[]string{"review"}, true},
		{[]string{"instance=sap"}, true},
		{[]string{"instance:sap"}, true},
		{[]string{"instance=sap", "review"}, true},
		{[]string{"instance=other"}, false},
		{[]string{"review", "sonnet"}, false},
		{[]string{"inst"}, false},
	} {
		assert.Equal(t, tc.ok, p.HasLabels(tc.want), "%v", tc.want)
	}
	assert.False(t, config.Pool{}.HasLabels([]string{"review"}))
}
