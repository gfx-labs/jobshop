package runservice

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"go.opentelemetry.io/otel/metric"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/stepexec"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
)

// AutoSteps uses the controller lifetime, not the tick context, for attempts.
type AutoSteps struct {
	*Service
	Context      context.Context
	Draining     func() bool
	Go           func(func())
	WakePass     func()
	Reservations *stepexec.Reservations
	Execute      func(context.Context, stepexec.Attempt) stepexec.Result
	Metrics      *telemetry.Metrics
}

// Command and http steps (#396): the controller claims a ready step that
// has fields.type command or http as holder autoHolder, runs it in a
// goroutine and closes it. No session, no turn. This file keeps the
// claim, lease, record and close; the attempt itself is in stepexec
// (JOB-157).

// autoHolder holds command and http steps while the controller runs them.
const autoHolder = "controller"

// RunAutoSteps starts ready command and http steps, and picks up ones it
// held when it stopped. Called every tick.
func (c *AutoSteps) RunAutoSteps(ctx context.Context, cfg *config.Config) {
	// Held by the controller but not running here: a restart cut the
	// attempt short.
	held, err := c.Store.List(ctx, store.Filter{Kind: domain.KindStep, Holder: autoHolder, Status: domain.StatusInProgress})
	if err != nil {
		return
	}
	for _, t := range held {
		c.startAutoStep(ctx, cfg, t, true)
	}
	if c.Draining() {
		return
	}
	for proj := range cfg.Projects {
		ready, err := c.Store.List(ctx, store.Filter{Project: proj, Ready: true})
		if err != nil {
			continue
		}
		for _, t := range ready {
			if t.Kind != domain.KindStep || t.Pool != "" || t.Holder != "" {
				continue
			}
			c.startAutoStep(ctx, cfg, t, false)
		}
	}
}

// autoStepConfig finds the step's config: in its fields for a script or
// callback command step, else through its run's workflow.
func (c *AutoSteps) autoStepConfig(cfg *config.Config, t domain.Ticket) (config.Step, domain.StepFields, bool) {
	sf, err := domain.DecodeFields[domain.StepFields](t)
	if err != nil || !sf.Auto() {
		return config.Step{}, sf, false
	}
	if sf.Type == domain.StepScript {
		return stepexec.ScriptConfig(sf), sf, true
	}
	if s, ok := stepexec.CommandConfig(sf); ok {
		return s, sf, true
	}
	_, rf, err := c.LoadRun(c.Context, sf.Run)
	if err != nil {
		return config.Step{}, sf, false
	}
	for _, s := range cfg.Workflows[rf.Workflow].Steps {
		if s.ID == sf.Step && s.Type == sf.Type {
			return s, sf, true
		}
	}
	return config.Step{}, sf, false
}

// startAutoStep claims t (unless held already) and runs one attempt.
func (c *AutoSteps) startAutoStep(ctx context.Context, cfg *config.Config, t domain.Ticket, held bool) {
	if held && c.Reservations.Active(t.ID) {
		return
	}
	s, sf, ok := c.autoStepConfig(cfg, t)
	if !ok {
		return
	}
	// A retry after restart keeps its claim and attempt key. A lost
	// attempt with on_restart: fail is released before applying limits.
	cl := store.Claim{TicketID: t.ID, Holder: autoHolder, Fence: t.Fence}
	if held && s.OnRestart == config.OnRestartFail {
		if t2, err := c.Store.Release(ctx, "", t.ID, &cl, store.Outcome{Reason: "controller restarted during the attempt (on_restart: fail)"}); err == nil {
			c.Log.WarnContext(ctx, "step attempt lost on restart", "ticket", t.ID, "step", s.ID)
			c.StepEvent(ctx, cfg, t2)
		}
		return
	}
	done := c.Reservations.Reserve(t, s)
	if done == nil {
		return
	}
	// The lease covers the attempt plus a margin; the controller renews
	// nothing, so an attempt that outlives it is a lost attempt.
	lease := s.Timeout.Or(config.DefaultStepTimeout) + time.Minute
	var err error
	if held {
		cl, err = c.Store.Heartbeat(ctx, cl, lease)
	} else {
		t, cl, err = c.Store.Claim(ctx, t.ID, autoHolder, lease)
	}
	if err != nil {
		done()
		return
	}
	attemptKey := fmt.Sprintf("%s/%s/%d", sf.Run, s.ID, cl.Fence)
	c.Go(func() {
		defer done()
		// The attempt keeps the config of the pass that started it.
		c.runAutoAttempt(cfg, t, cl, s, sf, attemptKey)
	})
}

// runAutoAttempt runs one attempt and records it.
func (c *AutoSteps) runAutoAttempt(cfg *config.Config, t domain.Ticket, cl store.Claim, s config.Step, sf domain.StepFields, attemptKey string) {
	ctx := c.Context
	start := c.Clock.Now()
	a := stepexec.Attempt{Cfg: cfg, Ticket: t, Step: s, Fields: sf, Key: attemptKey}
	res := c.Execute(ctx, a)
	if ctx.Err() != nil {
		// Shutdown cut the attempt: leave the claim for on_restart.
		return
	}
	if res.Result == stepexec.ResultNotYet && res.RetryAfter <= 0 {
		res.RetryAfter = s.RetryAfter.Or(config.DefaultStepRetryAfter)
	}
	attrs := metric.WithAttributes(telemetry.AttrStep.String(s.ID), telemetry.AttrStepType.String(s.Type),
		telemetry.AttrResult.String(res.Result))
	c.Metrics.StepDuration.Record(ctx, c.Clock.Now().Sub(start).Seconds(), attrs)
	c.Metrics.StepResults.Add(ctx, 1, attrs)
	c.finishAutoStep(ctx, cfg, t, cl, sf, res)
}

// finishAutoStep writes the attempt's record on the step and closes,
// defers or fails it.
func (c *AutoSteps) finishAutoStep(ctx context.Context, cfg *config.Config, t domain.Ticket, cl store.Claim, sf domain.StepFields, res stepexec.Result) {
	sf.Command, sf.Output, sf.Outcome, sf.Result = res.Command, res.Output, res.Outcome, res.Result
	sf = stepexec.ApplyScript(sf, res)
	b, err := json.Marshal(sf)
	if err == nil {
		_, err = c.Store.Update(ctx, autoHolder, t.ID, store.Update{Fields: b})
	}
	if err != nil {
		c.Log.ErrorContext(ctx, "step record", "ticket", t.ID, "err", err)
	}
	note := fmt.Sprintf("%s %s: %s", sf.Type, res.Command, res.Result)
	if res.Err != "" {
		note += " (" + res.Err + ")"
	}
	_, _ = store.AddComment(ctx, c.Store, autoHolder, t.ID, note)
	switch res.Result {
	case stepexec.ResultOK:
		t, err = c.closeTicket(ctx, autoHolder, t.ID, &cl, "done")
	case stepexec.ResultNotYet:
		t, err = c.Store.Release(ctx, "", cl.TicketID, &cl, store.Outcome{Reason: "not yet", Until: c.Clock.Now().Add(res.RetryAfter)})
	default:
		t, err = c.closeTicket(ctx, autoHolder, t.ID, &cl, "failed")
	}
	if err != nil {
		c.Log.ErrorContext(ctx, "step finish", "ticket", t.ID, "result", res.Result, "err", err)
		return
	}
	c.Log.InfoContext(ctx, "step attempt", "ticket", t.ID, "step", sf.Step, "type", sf.Type, "result", res.Result)
	c.StepEvent(ctx, cfg, t)
	// The steps after this one may be ready now (JOB-193).
	if domain.StepFinished(t) {
		c.WakePass()
	}
}
