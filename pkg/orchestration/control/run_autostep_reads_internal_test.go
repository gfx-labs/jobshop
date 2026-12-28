package control

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
)

// autoReads makes n runs, each with one ready command step that cannot
// start because its concurrency slot is taken, and returns how many store
// reads one runAutoSteps pass makes.
func autoReads(t *testing.T, n int) int {
	t.Helper()
	cfg := &config.Config{
		Projects: map[string]config.Project{"js": {}},
		Workflows: map[string]config.Workflow{"w": {Steps: []config.Step{
			{ID: "s", Type: config.StepCommand, Run: []any{"/bin/true"}, Concurrency: 1},
		}}},
	}
	c := fixtureController(t, config.Root{Dir: t.TempDir()}, cfg, defaultClock(), nil)
	counter := &storetest.CallCounter{Store: c.store}
	c.store = counter
	for i := range n {
		run := mkTicket(t, c, store.NewTicket{Kind: domain.KindRun, Title: fmt.Sprint("run ", i), Fields: json.RawMessage(`{"workflow":"w","state":"running"}`)})
		mkTicket(t, c, store.NewTicket{
			Kind: domain.KindStep, Title: "s", ParentID: run.ID,
			Fields: json.RawMessage(`{"run":"` + run.ID + `","step":"s","type":"command"}`),
		})
	}
	// One attempt is running: the step's slot is full for every ready step.
	done := c.auto.Reserve(domain.Ticket{ID: "running", Project: "js"}, cfg.Workflows["w"].Steps[0])
	require.NotNil(t, done)
	t.Cleanup(done)
	counter.Reset()
	c.runAutoSteps(t.Context(), c.config())
	return counter.Total()
}

// TestRunAutoStepsReadsDoNotGrow (#1523): ready command steps that wait
// for a free slot cost no read each. A pass reads the same number of
// times for 3 runs as for 30.
func TestRunAutoStepsReadsDoNotGrow(t *testing.T) {
	t.Parallel()
	few, many := autoReads(t, 3), autoReads(t, 30)
	assert.Equal(t, few, many, "reads in one runAutoSteps pass, 3 runs vs 30")
	assert.Positive(t, few)
}
