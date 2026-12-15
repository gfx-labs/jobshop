package runtime

import (
	"context"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/orchestration/tickprobe"
)

// Step receives the config captured for its pass, not a live reader.
type Step func(context.Context, *config.Config)

// Pass schedules supervisor work. Load is called once under Lock, so a
// concurrent reload cannot change the lease or pools partway through.
type Pass struct {
	Tracing
	Lock                     *tickprobe.PassLock
	Load                     func() (*config.Config, time.Duration)
	Finish                   func(time.Time)
	Draining                 func() bool
	Expire                   func(context.Context) ([]string, error)
	StepEvents               func(context.Context, *config.Config, []string)
	ProviderPass             Step
	ProbeOutages             Step
	RunTriggers              Step
	PlaceSteps               Step
	Supervise                func(context.Context, *config.Config, time.Duration)
	RunAutoSteps             Step
	ReportOrphans            Step
	SweepRuns                Step
	KickHooks                func()
	SweepDerived             Step
	SweepEscalationChats     Step
	SweepAttentionChats      Step
	SweepBatches             func(context.Context)
	SweepLinearAsks          Step
	SweepLinearAgentSessions func(context.Context, *config.Config, bool)
}

// Tick runs one supervisor pass under a span, with one child span and one
// jobshop.tick.step.duration sample per step, so a slow pass names its
// slow step (JOB-105). Steps get the step span's ctx: the store, HTTP and
// exec spans below nest under it.
func (c *Pass) Tick(ctx context.Context) {
	ctx, span := c.Tracer.Start(ctx, "supervisor tick")
	defer span.End()
	defer c.Lock.Acquire(ctx, c.Metrics, "tick", "")()
	start := time.Now()
	before := c.beginTick()
	c.Ticks.Begin()
	defer c.Finish(start)
	// Deferred after Finish so it runs first, with the step times.
	defer func() { c.EndTick(ctx, span, before, time.Since(start)) }()
	// One config for the whole pass (JOB-104): a reload swaps the pointer
	// without waiting, and applies from the next pass. Pass code takes
	// cfg, never a live config reader (TestPassReadsConfigOnce).
	cfg, lease := c.Load()
	c.PassStep(ctx, cfg, "sweep", c.sweep)
	// Right after the sweep, so slots of expired claims reset this pass.
	c.PassStep(ctx, cfg, "provider_pass", c.ProviderPass)
	// Before supervise, so a recovered host starts sessions this pass.
	c.PassStep(ctx, cfg, "probe_outages", c.ProbeOutages)
	// Before supervise, so a created ticket can get a session this tick.
	if !c.Draining() {
		c.PassStep(ctx, cfg, "run_triggers", c.RunTriggers)
	}
	// Placement moves steps between pools before sessions are sized (#409).
	c.PassStep(ctx, cfg, "place_steps", c.PlaceSteps)
	c.step(ctx, "supervise", func(ctx context.Context) { c.Supervise(ctx, cfg, lease) })
	c.PassStep(ctx, cfg, "run_auto_steps", c.RunAutoSteps)
	c.PassStep(ctx, cfg, "report_orphans", c.ReportOrphans)
	c.PassStep(ctx, cfg, "sweep_runs", c.SweepRuns)
	c.KickHooks()
	c.PassStep(ctx, cfg, "sweep_derived", c.SweepDerived)
	c.PassStep(ctx, cfg, "sweep_escalation_chats", c.SweepEscalationChats)
	c.PassStep(ctx, cfg, "sweep_attention_chats", c.SweepAttentionChats)
	c.step(ctx, "sweep_batches", c.SweepBatches)
	c.PassStep(ctx, cfg, "sweep_linear_asks", c.SweepLinearAsks)
	c.step(ctx, "sweep_linear_agent_sessions", func(ctx context.Context) { c.SweepLinearAgentSessions(ctx, cfg, false) })
}

func (c *Pass) sweep(ctx context.Context, cfg *config.Config) {
	ids, err := c.Expire(ctx)
	if err != nil {
		if ctx.Err() == nil {
			c.Log.ErrorContext(ctx, "lease sweep", "err", err)
		}
		return
	}
	for _, id := range ids {
		c.Log.InfoContext(ctx, "lease expired", "ticket", id)
	}
	c.StepEvents(ctx, cfg, ids)
	if len(ids) > 0 {
		c.Metrics.LeaseExpiries.Add(ctx, int64(len(ids)))
	}
}
