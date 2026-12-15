package control

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

func attentionKinds(t *testing.T, c *Controller) []string {
	t.Helper()
	items, err := c.attentionItems(t.Context(), c.config())
	require.NoError(t, err)
	out := []string{}
	for _, it := range items {
		out = append(out, it.Kind+" "+it.ID)
	}
	return out
}

// TestAttention: empty when healthy; lists needs-human tickets,
// questions, unescalated needs_human runs and quarantined pools, oldest
// first, with each escalated run or pool once (#185).
func TestAttention(t *testing.T) {
	t.Parallel()
	c, clk, _ := scanController(t)
	// Healthy: a running run and an ordinary ticket are not listed.
	mkTicket(t, c, store.NewTicket{Kind: domain.KindRun, Title: "ok", Fields: json.RawMessage(`{"workflow":"work","state":"running"}`)})
	mkTicket(t, c, store.NewTicket{Title: "task"})
	assert.Empty(t, attentionKinds(t, c))

	run := mkTicket(t, c, store.NewTicket{
		Kind: domain.KindRun, Title: "stuck", Project: "js",
		Fields: json.RawMessage(`{"workflow":"work","state":"needs_human"}`), Meta: json.RawMessage(`{"github":{"repo":"acme/widget","issue":7}}`),
	})
	clk.advance(time.Minute)
	bare := mkTicket(t, c, store.NewTicket{Kind: domain.KindRun, Title: "bare", Fields: json.RawMessage(`{"workflow":"work","state":"needs_human"}`)})
	clk.advance(time.Minute)
	esc := mkTicket(t, c, store.NewTicket{
		Title: "Escalate run " + run.ID, Labels: []string{needsHumanLabel},
		Meta: json.RawMessage(`{"github":{"repo":"acme/widget","issue":7},"run":{"id":"` + run.ID + `","workflow":"work","escalation":"x"}}`),
	})
	clk.advance(time.Minute)
	q := mkTicket(t, c, store.NewTicket{
		Title: "which db?", Labels: []string{questionLabel},
		Meta: json.RawMessage(`{"linear":{"workspace":"acme","issue":"ENG-5"},"github":{"repo":"acme/widget"}}`),
	})
	clk.advance(time.Minute)
	prop := mkTicket(t, c, store.NewTicket{Title: "Proposed target: x (#9)", Labels: []string{proposedLabel}})
	clk.advance(time.Minute)
	c.sched.Quarantine("dev", "spawn: no such dir")
	c.sched.Quarantine("plan", "spawn: bad agent")
	poolEsc := mkTicket(t, c, store.NewTicket{
		Title: "Pool dev quarantined", Labels: []string{needsHumanLabel},
		Meta: json.RawMessage(`{"pool":{"name":"dev","quarantine":"spawn: no such dir"}}`),
	})

	got := attentionKinds(t, c)
	// Pool dev has an escalation ticket, so it is listed once, as the
	// ticket; the escalated run likewise. plan (no escalation) is listed
	// as a pool, since the controller started (clock start).
	assert.Equal(t, []string{"pool plan", "run " + bare.ID, "ticket " + esc.ID, "question " + q.ID, "decision " + prop.ID, "ticket " + poolEsc.ID}, got)

	items, err := c.attentionItems(t.Context(), c.config())
	require.NoError(t, err)
	assert.Equal(t, "acme/widget", items[2].Repo)
	assert.Equal(t, "#7", items[2].Ref)
	assert.Equal(t, "https://github.com/acme/widget/issues/7", items[2].URL)
	assert.Equal(t, "ENG-5", items[3].Ref)
	assert.Equal(t, "https://linear.app/acme/issue/ENG-5", items[3].URL)
}
