package control

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	host "github.com/gfx-labs/acphost/pkg/acphost"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/resource"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/sandbox"
	idgen "github.com/gfx-labs/jobshop/pkg/ids"
	"github.com/gfx-labs/jobshop/pkg/integrations/identity"
	"github.com/gfx-labs/jobshop/pkg/orchestration/eventstream"
	"github.com/gfx-labs/jobshop/pkg/orchestration/tickprobe"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/support/logctx"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
)

// DefaultLease is the claim lease when the config sets none.
const DefaultLease = 30 * time.Minute

// HostRunner runs session hosts for Options.Hosts. Start begins a host
// for a session directory whose spec is written; it must not wait for the
// host to listen. Stop stops the host for dir and waits for it, reporting
// false for a dir it does not run so the controller signals the pid in
// the dir as usual.
type HostRunner interface {
	Start(dir string) error
	Stop(dir string) bool
}

// Options tune a controller. Zero values use defaults.
type Options struct {
	Tick time.Duration // lease sweep interval, default 30s
	// Clock is the time source for every controller timer and timestamp.
	// Default the wall clock; tests pass a clock.Fake (#362).
	Clock clock.Clock
	Log   *slog.Logger
	// HostExe is the jobshop binary sessions and command steps see: first
	// on their PATH, JOBSHOP_BIN, bound into sandboxes, and left out of
	// background jobs. Default /proc/self/exe. Session hosts always run
	// this binary (acphost.StartDetached re-execs it, #904).
	HostExe string
	// Hosts, if set, starts and stops session hosts instead of a detached
	// process per session. Tests run hosts in-process with it so a test of
	// controller logic does not pay a process spawn per host (#361).
	Hosts HostRunner
	// Preflight checks an isolated pool's host prerequisites at start and
	// reload (#728). Default acphost.Preflight; tests set a fake.
	Preflight func(host.Spec, ...host.PreflightOption) (host.PreflightReport, error)
	// Backoff is the first wait after a provider rate limit, doubling to
	// 15x. Default 1m; tests shorten it.
	Backoff time.Duration
	// RestartDelay is the pause before restarting an interrupted session.
	// Default 2s.
	RestartDelay time.Duration
	// MessagePoll is how often a running turn checks for interrupt
	// messages. Default 2s.
	MessagePoll time.Duration
	// Poll is the fallback for a missed wake: an idle session looks for
	// ready work this often. A ticket that becomes ready wakes the pool's
	// idle sessions at once (JOB-197), so this only covers what sends no
	// wake, like a deferral running out. Default 30s.
	Poll time.Duration
	// MetricsReady, if set, receives the /metrics listen address once it
	// is bound (tests use ":0" in the config).
	MetricsReady func(addr string)
	// Tracer makes the controller's spans. The serve command passes the
	// process tracer from telemetry.Start, with Log from the same call.
	// Default: spans with no exporter, so trace context still propagates.
	Tracer trace.Tracer
	// Resource is the process resource from telemetry.Start; /metrics
	// serves it as target_info (JOB-106). Nil: service.name=jobshop only.
	Resource *resource.Resource
	// Reload, if set, triggers a config reload per receive. The serve
	// command sends on SIGHUP; tests send directly.
	Reload <-chan struct{}
	// Pass, if set, runs one supervisor pass per receive and closes the
	// received channel when it is done. Tests use it instead of sleeping
	// through ticks (#359).
	Pass <-chan chan struct{}
	// Version and Commit identify the running binary for the version
	// method (#180).
	Version, Commit string
	// ShellProbe lists the commands an agent's tool shell must find on
	// its PATH before a host is spawned (JOB-67); a miss quarantines the
	// pool. The serve command passes session.DefaultShellProbe; nil skips it, as
	// test hosts are not named jobshop.
	ShellProbe []string
}

func (opt *Options) defaults() {
	defaultInterval := func(d *time.Duration, fallback time.Duration) {
		if *d <= 0 {
			*d = fallback
		}
	}
	defaultInterval(&opt.Tick, 30*time.Second)
	defaultInterval(&opt.Backoff, time.Minute)
	defaultInterval(&opt.RestartDelay, 2*time.Second)
	defaultInterval(&opt.MessagePoll, 2*time.Second)
	defaultInterval(&opt.Poll, 30*time.Second)
	if opt.Log == nil {
		// Libraries never log to the process default (JOB-49).
		opt.Log = slog.New(slog.DiscardHandler)
	}
	if opt.Clock == nil {
		opt.Clock = clock.Real{}
	}
}

// Run opens the root, serves until ctx ends or a shutdown request, and
// cleans up. It holds an exclusive lock so one root has one controller.
func Run(ctx context.Context, root config.Root, opt Options) error {
	// A live pack that needs a newer binary must not crash-loop the
	// controller: serve the last good config and report it (#227).
	cfg, loadErr := config.LoadOrLastGood(root)
	if cfg == nil {
		return loadErr
	}
	lc, err := prepareConfig(cfg, root)
	if err != nil {
		return err
	}
	opt.defaults()
	unlock, err := lockFile(root.Lock())
	if err != nil {
		return err
	}
	defer unlock()

	c := &Controller{
		root:   root,
		opt:    opt,
		live:   new(atomic.Pointer[liveConfig]),
		events: eventstream.New(eventstream.DefaultEventBuffer),
	}
	c.live.Store(lc)

	st, err := openStore(ctx, c.root, cfg.Store, storeOptions{
		Now:      opt.Clock.Now,
		OnCommit: c.events.Kick,
		Log:      opt.Log,
		Prefix: func(p string) string {
			// Follows reloads, so a project added later gets its prefix.
			return c.config().Prefix(p)
		},
		IDs: func(p string) idgen.Spec {
			return c.config().IDSpec(p)
		},
	})
	if err != nil {
		return err
	}
	defer func() { _ = st.Close() }()

	var dbPath string
	if ss, ok := st.(*sqlite.Store); ok {
		dbPath = c.root.DB()
		c.probe = tickprobe.New(tickprobe.DefaultThreshold, dbPath, ss)
	} else {
		c.probe = tickprobe.New(tickprobe.DefaultThreshold, dbPath, nil)
	}
	c.store = st
	// Resource caps gate claims (#400); reload re-syncs them.
	if err := c.store.SetResources(ctx, domain.ResourceConfig{Caps: cfg.ResourceCaps(), Providers: cfg.ResourceProviders()}); err != nil {
		return err
	}

	m, err := telemetry.NewMetricsFor(opt.Resource)
	if err != nil {
		return err
	}
	defer func() { _ = m.Shutdown(context.WithoutCancel(ctx)) }()

	if opt.Tracer == nil {
		tr, err := telemetry.NewTracing(ctx, telemetry.Export{})
		if err != nil {
			return err
		}
		defer func() { _ = tr.Shutdown(context.WithoutCancel(ctx)) }()
		opt.Tracer = tr.Tracer()
	}
	incidents := &incidentLog{}
	// logctx outermost: the caller's handler (with the OTel bridge, see
	// telemetry.Start) and the incident log get the ids in ctx (JOB-49).
	log := slog.New(logctx.NewHandler(incidentHandler{Handler: logctx.Unwrap(opt.Log.Handler()), log: incidents}))

	runCtx, cancel := context.WithCancel(telemetry.WithMetrics(ctx, m))
	defer cancel()

	c.ctx, c.cancel = runCtx, cancel
	c.log, c.incidents, c.metrics = log, incidents, m
	c.tracer, c.opt.Tracer = opt.Tracer, opt.Tracer
	c.cgroups = sandbox.Cgroups{Setup: sandbox.Setup, Log: c.log}
	c.minter = identity.NewMinter()
	c.backgroundChecks, c.offWake = true, make(chan struct{}, 1)
	c.hookEngine().Remember(lc.runtime)
	// The stream starts at the current end of history. Older rows are replay only.
	last, err := store.LastSeq(ctx, c.store)
	if err != nil {
		return err
	}
	c.events.StartAt(last)
	c.started = c.now()

	if loadErr != nil {
		c.configWatch.ServingLastGood(loadErr, c.started)
		log.ErrorContext(ctx, "config load failed in a pack, serving the last good config", "err", loadErr, "last_good", root.LastGood())
	} else {
		saveLastGood(root, log, lc.cfg)
	}
	c.loadScale()
	c.cgroups.Start(cfg)
	return c.serve()
}

func (c *Controller) serve() error {
	admin, err := listenSocket(c.root.AdminSocket())
	if err != nil {
		return err
	}
	c.wg.Go(func() {
		watcher := c.configWatch.Watch(c.log, c.opt.Clock, c.config)
		for files := range watcher.Changes(c.ctx) {
			_ = c.reloadWith(c.ctx, "watch", files)
			watcher.Sync()
		}
	})
	for _, run := range []func(){
		func() { c.events.Pump(store.WithCaller(c.ctx, "events_pump"), c.store, c.log, c.noteChange) },
		c.pumpSubscriptions,
		func() { c.waits.Run(store.WithCaller(c.ctx, "waits"), c.waitHost(liveGitHubWait{c}, c.threadSrc())) },
		func() { c.activitySvc().Run(store.WithCaller(c.ctx, "activity"), c.activitySource()) },
		c.pumpDrain,
		func() { c.pumpReconcile(store.WithCaller(c.ctx, "reconcile")) },
		c.pumpPollers,
		func() { c.queue().RunPass(store.WithCaller(c.ctx, "ingest"), c.ingestPass) },
		func() { c.shipper().Run(store.WithCaller(c.ctx, "shipper")) },
		func() { c.probe.Monitor(c.ctx) },
	} {
		c.wg.Go(run)
	}
	// A requested pass runs housekeeping synchronously instead (JOB-197).
	if c.opt.Pass == nil {
		c.wg.Go(func() { pumpHousekeeping(c.ctx, c.opt.Clock, c.housekeeping) })
	}
	// Reconcile declarative rooms and config bindings before accepting admin RPCs
	// so gateways and Desk see them immediately on connect.
	c.reconcileRooms(c.ctx, c.config())
	c.start(admin, scope{admin: true, actor: "admin"})
	if err = c.serveMetrics(); err == nil {
		err = c.linearSvc().Serve()
	}
	if err != nil {
		c.cancel()
		c.wg.Wait()
		return err
	}
	defer c.stop()

	open, err := c.store.List(c.ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen})
	if err != nil {
		// Canceled during startup is a clean stop, not a failure (#61).
		// Checked before stop, which cancels c.ctx itself.
		if c.ctx.Err() != nil {
			return nil
		}
		return err
	}
	startCfg := c.config()
	for _, t := range open {
		f, decodeErr := domain.DecodeFields[domain.SessionFields](t)
		if decodeErr == nil && f.ReadOnly {
			c.super.setReadOnly(t.ID, true)
		}
		if err := c.openSession(t); err != nil {
			c.log.Warn("session socket", "session", t.ID, "err", err)
		}
		// Adopts a live host, or restarts the agent and resumes it.
		if decodeErr == nil {
			c.startRunner(startCfg, t, f)
		}
	}
	c.reapOrphans(c.ctx, open)
	// After adoption, before the first pass spawns anything (#728).
	c.preflightPools(c.ctx)
	c.log.Info("controller serving", "root", c.root.Dir, "sessions", len(open))

	tick := c.opt.Clock.NewTicker(c.opt.Tick)
	defer tick.Stop()
	var passDone chan struct{}
	for {
		c.tick()
		if passDone != nil {
			// A requested pass also runs the housekeeping the tick does
			// not, so tests that drive passes see it (JOB-197). Without
			// Options.Pass the housekeeping goroutine runs it.
			c.housekeeping()
			close(passDone)
			passDone = nil
		}
		select {
		case <-c.ctx.Done():
			return nil
		case <-tick.C():
		case <-c.opt.Reload:
			// Errors are logged and the old config stays active. The
			// tick below applies new pool limits right away.
			_ = c.reloadWith(c.ctx, "", nil)
		case passDone = <-c.opt.Pass:
		case <-c.offWake:
		}
	}
}

// stop cancels the controller, waits for its goroutines and removes the
// admin socket.
func (c *Controller) stop() {
	c.cancel()
	c.wg.Wait()
	c.queue().CloseSpool()
	_ = os.Remove(c.root.AdminSocket())
	c.log.Info("controller stopped")
}

// serveMetrics serves Prometheus /metrics on telemetry.metrics_listen
// until the controller stops. Empty listen address: off.
func (c *Controller) serveMetrics() error {
	addr := c.config().Telemetry.MetricsListen
	if addr == "" {
		return nil
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("metrics listen: %w", err)
	}
	c.metricsServing = true
	mux := http.NewServeMux()
	mux.Handle("/metrics", c.metrics.Handler())
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	c.wg.Go(func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			c.log.Error("metrics server", "err", err)
		}
	})
	c.wg.Go(func() {
		<-c.ctx.Done()
		_ = srv.Close()
	})
	c.log.Info("serving metrics", "addr", ln.Addr().String())
	if c.opt.MetricsReady != nil {
		c.opt.MetricsReady(ln.Addr().String())
	}
	return nil
}

// passStepFn receives the config captured for its pass, not a live reader.
type passStepFn func(context.Context, *config.Config)

// tick runs one supervisor pass under a span, with one child span and one
// jobshop.tick.step.duration sample per step, so a slow pass names its
// slow step (JOB-105). Steps get the step span's ctx: the store, HTTP and
// exec spans below nest under it.
func (c *Controller) tick() {
	ctx, span := c.tracer.Start(c.ctx, "supervisor tick")
	// Reads between steps count under the tick (#1529).
	ctx = store.WithCaller(ctx, "tick")
	defer span.End()
	defer c.tickMu.Acquire(ctx, c.metrics, "tick", "")()
	start := time.Now()
	before := c.beginTick()
	c.ticks.Begin()
	defer c.finishTick(start)
	// Deferred after finishTick so it runs first, with the step times.
	defer func() { c.endTick(ctx, span, before, time.Since(start)) }()
	// One config for the whole pass (JOB-104): a reload swaps the pointer
	// without waiting, and applies from the next pass. Pass code takes
	// cfg, never a live config reader (TestPassReadsConfigOnce).
	lc := c.live.Load()
	cfg, lease := lc.cfg, lc.lease
	c.passStep(ctx, cfg, "sweep", c.sweep)
	// Right after the sweep, so slots of expired claims reset this pass.
	c.passStep(ctx, cfg, "provider_pass", c.providerPass)
	// Before supervise, so a recovered host starts sessions this pass.
	c.passStep(ctx, cfg, "probe_outages", c.probeOutages)
	// Before supervise, so a created ticket can get a session this tick.
	if !c.draining.Load() {
		c.passStep(ctx, cfg, "run_triggers", c.runTriggers)
	}
	// Placement moves steps between pools before sessions are sized (#409).
	c.passStep(ctx, cfg, "place_steps", c.placeSteps)
	c.step(ctx, "supervise", func(ctx context.Context) { c.supervise(ctx, cfg, lease) })
	c.passStep(ctx, cfg, "run_auto_steps", c.runAutoSteps)
	c.passStep(ctx, cfg, "report_orphans", c.reportOrphans)
	c.passStep(ctx, cfg, "sweep_runs", c.sweepRuns)
	c.kickHooks()
	c.passStep(ctx, cfg, "sweep_derived", c.sweepDerived)
	c.passStep(ctx, cfg, "sweep_escalation_chats", c.sweepEscalationChats)
	c.passStep(ctx, cfg, "sweep_attention_chats", c.sweepAttentionChats)
	c.step(ctx, "sweep_batches", c.sweepBatches)
	c.passStep(ctx, cfg, "sweep_linear_asks", c.sweepLinearAsks)
	c.step(ctx, "sweep_linear_agent_sessions", func(ctx context.Context) { c.sweepLinearAgentSessions(ctx, cfg, false) })
}

func (c *Controller) sweep(ctx context.Context, cfg *config.Config) {
	ids, err := c.store.Expire(ctx, "controller", "", "")
	if err != nil {
		if ctx.Err() == nil {
			c.log.ErrorContext(ctx, "lease sweep", "err", err)
		}
		return
	}
	for _, id := range ids {
		c.log.InfoContext(ctx, "lease expired", "ticket", id)
	}
	c.stepEvents(ctx, cfg, ids)
	if len(ids) > 0 {
		c.metrics.LeaseExpiries.Add(ctx, int64(len(ids)))
	}
}

// rootSpan starts a root span (a new trace) for work that runs in its own
// goroutine, so what it does is not an orphan: an event job or a trigger
// check replay. The controller's tracer is nil in tests that build one by
// hand, which get a non-recording span.
func (c *Controller) rootSpan(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	tr := c.tracer
	if tr == nil {
		tr = noop.NewTracerProvider().Tracer(telemetry.Scope)
	}
	return tr.Start(ctx, name, trace.WithNewRoot(), trace.WithAttributes(attrs...))
}

// step runs one named part of a pass under a child span of ctx's span and
// records its duration (jobshop.tick.step.duration{step}), so a slow tick
// names its slow part. fn gets the step's ctx: the store, HTTP and exec
// spans below it nest under the step.
func (c *Controller) step(ctx context.Context, name string, fn func(ctx context.Context)) {
	ctx, span := telemetry.StartSpan(ctx, "tick "+name, attribute.String("jobshop.tick.step", name))
	// The store names the step in its writer log (#1273).
	ctx = store.WithStep(ctx, name)
	start := time.Now()
	defer func() {
		c.metrics.SinceStep(ctx, name, start)
		c.ticks.Step(name, time.Since(start))
		span.End()
	}()
	fn(ctx)
}

// passStep is step for a pass function that takes the config the pass
// loaded once (JOB-104).
func (c *Controller) passStep(ctx context.Context, cfg *config.Config, name string, fn passStepFn) {
	c.step(ctx, name, func(ctx context.Context) { fn(ctx, cfg) })
}

// beginTick snapshots before a tick; the result goes to endTick.
func (c *Controller) beginTick() tickprobe.Snapshot {
	if c.probe == nil {
		return tickprobe.Snapshot{}
	}
	return c.probe.Snap()
}

// endTick logs the slow tick report when the tick took the probe's
// threshold or more. It runs before finishTick, still under tickMu.
func (c *Controller) endTick(ctx context.Context, span trace.Span, a tickprobe.Snapshot, took time.Duration) {
	if c.probe == nil || took < c.probe.Threshold {
		return
	}
	steps, trig := c.ticks.Current()
	r := c.probe.Report(a, c.probe.Snap(), steps)
	if r.SlowestStep == "run_triggers" && trig.Name != "" {
		r.SlowestTrigger, r.TriggerSeconds = trig.Name, trig.Took.Seconds()
	}
	attrs := r.Attrs()
	span.SetAttributes(append(attrs, attribute.Bool("jobshop.tick.slow", true))...)
	args := []any{"seconds", fmt.Sprintf("%.3f", took.Seconds())}
	for _, kv := range attrs {
		args = append(args, strings.TrimPrefix(string(kv.Key), "jobshop.tick."), kv.Value.String())
	}
	c.log.WarnContext(ctx, "slow tick", args...)
}
