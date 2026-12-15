// Package runtime runs the controller lifecycle and schedules work. The
// controller supplies the operations that can change the store or a session.
package runtime

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	"go.opentelemetry.io/otel/trace"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/bootstrap"
	"github.com/gfx-labs/jobshop/pkg/orchestration/configwatch"
	"github.com/gfx-labs/jobshop/pkg/orchestration/housekeeping"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/logctx"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
)

// Host opens the controller's store under the root lock and binds services
// to the resulting controller. Only the close operation crosses back.
type Host interface {
	Open(context.Context, Options, *config.Config, Snapshot) (io.Closer, error)
	Bind(context.Context, Environment) (Server, error)
}

// Environment is shared by the controller, its sockets and background jobs.
type Environment struct {
	Context   context.Context
	Cancel    context.CancelFunc
	Log       *slog.Logger
	Metrics   *telemetry.Metrics
	Incidents *IncidentLog
	Tracer    trace.Tracer
	Wake      chan struct{}
}

// Server binds the controller operations run at startup, per pass and at stop.
type Server struct {
	Started            time.Time
	Group              *sync.WaitGroup
	Watch              *configwatch.State
	Config             func() *config.Config
	LoadScale          func()
	StartGroups        func(*config.Config)
	Background         []func()
	StartAdmin         func(net.Listener)
	MetricsServing     func()
	ServeLinear        func() error
	List               func(context.Context, store.Filter) ([]domain.Ticket, error)
	SetReadOnly        func(string, bool)
	OpenSession        func(domain.Ticket) error
	StartRunner        func(*config.Config, domain.Ticket, domain.SessionFields)
	ReapOrphans        func(context.Context, []domain.Ticket)
	PreflightPools     func(context.Context)
	BackfillGitHubRepo func(context.Context) error
	Tick, Housekeeping func()
	Reload             func(context.Context, string, []string) error
	CloseSpool         func()
}

type service struct {
	Environment
	Server
	root config.Root
	opt  Options
}

// Run opens the root, serves until ctx ends or a shutdown request, and
// cleans up. It holds an exclusive lock so one root has one controller.
func Run(ctx context.Context, root config.Root, opt Options, host Host) error {
	// A live pack that needs a newer binary must not crash-loop the
	// controller: serve the last good config and report it (#227).
	cfg, loadErr := config.LoadOrLastGood(root)
	if cfg == nil {
		return loadErr
	}
	snapshot, err := Prepare(cfg, root)
	if err != nil {
		return err
	}
	opt.defaults()
	unlock, err := bootstrap.Lock(root.Lock())
	if err != nil {
		return err
	}
	defer unlock()

	db, err := host.Open(ctx, opt, cfg, snapshot)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()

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
	incidents := &IncidentLog{}
	// logctx outermost: the caller's handler (with the OTel bridge, see
	// telemetry.Start) and the incident log get the ids in ctx (JOB-49).
	log := slog.New(logctx.NewHandler(incidentHandler{Handler: logctx.Unwrap(opt.Log.Handler()), log: incidents}))

	runCtx, cancel := context.WithCancel(telemetry.WithMetrics(ctx, m))
	defer cancel()
	env := Environment{
		Context: runCtx, Cancel: cancel, Wake: make(chan struct{}, 1),
		Log: log, Metrics: m, Incidents: incidents, Tracer: opt.Tracer,
	}
	server, err := host.Bind(ctx, env)
	if err != nil {
		return err
	}
	c := &service{Environment: env, Server: server, root: root, opt: opt}
	if loadErr != nil {
		c.Watch.ServingLastGood(loadErr, c.Started)
		log.ErrorContext(ctx, "config load failed in a pack, serving the last good config", "err", loadErr, "last_good", root.LastGood())
	} else {
		saveLastGood(root, log, snapshot.Config)
	}
	c.LoadScale()
	c.StartGroups(cfg)
	return c.serve()
}

func (c *service) serve() error {
	admin, err := bootstrap.Listen(c.root.AdminSocket())
	if err != nil {
		return err
	}
	c.Group.Go(func() {
		watcher := c.Watch.Watch(c.Log, c.opt.Clock, c.Config)
		for files := range watcher.Changes(c.Context) {
			_ = c.Reload(c.Context, "watch", files)
			watcher.Sync()
		}
	})
	for _, run := range c.Background {
		c.Group.Go(run)
	}
	// A requested pass runs housekeeping synchronously instead (JOB-197).
	if c.opt.Pass == nil {
		c.Group.Go(func() { housekeeping.Pump(c.Context, c.opt.Clock, c.Housekeeping) })
	}
	c.StartAdmin(admin)
	if err = c.serveMetrics(); err == nil {
		err = c.ServeLinear()
	}
	if err != nil {
		c.Cancel()
		c.Group.Wait()
		return err
	}
	defer c.stop()

	open, err := c.List(c.Context, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen})
	if err != nil {
		// Canceled during startup is a clean stop, not a failure (#61).
		// Checked before stop, which cancels c.Context itself.
		if c.Context.Err() != nil {
			return nil
		}
		return err
	}
	startCfg := c.Config()
	for _, t := range open {
		f, decodeErr := domain.DecodeFields[domain.SessionFields](t)
		if decodeErr == nil && f.ReadOnly {
			c.SetReadOnly(t.ID, true)
		}
		if err := c.OpenSession(t); err != nil {
			c.Log.Warn("session socket", "session", t.ID, "err", err)
		}
		// Adopts a live host, or restarts the agent and resumes it.
		if decodeErr == nil {
			c.StartRunner(startCfg, t, f)
		}
	}
	c.ReapOrphans(c.Context, open)
	// After adoption, before the first pass spawns anything (#728).
	c.PreflightPools(c.Context)
	if err := c.BackfillGitHubRepo(c.Context); err != nil {
		c.Log.Warn("backfill github repo", "err", err)
	}
	c.Log.Info("controller serving", "root", c.root.Dir, "sessions", len(open))

	tick := c.opt.Clock.NewTicker(c.opt.Tick)
	defer tick.Stop()
	var passDone chan struct{}
	for {
		c.Tick()
		if passDone != nil {
			// A requested pass also runs the housekeeping the tick does
			// not, so tests that drive passes see it (JOB-197). Without
			// Options.Pass the housekeeping goroutine runs it.
			c.Housekeeping()
			close(passDone)
			passDone = nil
		}
		select {
		case <-c.Context.Done():
			return nil
		case <-tick.C():
		case <-c.opt.Reload:
			// Errors are logged and the old config stays active. The
			// tick below applies new pool limits right away.
			_ = c.Reload(c.Context, "", nil)
		case passDone = <-c.opt.Pass:
		case <-c.Wake:
		}
	}
}

// stop cancels the controller, waits for its goroutines and removes the
// admin socket.
func (c *service) stop() {
	c.Cancel()
	c.Group.Wait()
	c.CloseSpool()
	_ = os.Remove(c.root.AdminSocket())
	c.Log.Info("controller stopped")
}

// serveMetrics serves Prometheus /metrics on telemetry.metrics_listen
// until the controller stops. Empty listen address: off.
func (c *service) serveMetrics() error {
	addr := c.Config().Telemetry.MetricsListen
	if addr == "" {
		return nil
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("metrics listen: %w", err)
	}
	c.MetricsServing()
	mux := http.NewServeMux()
	mux.Handle("/metrics", c.Metrics.Handler())
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	c.Group.Go(func() {
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			c.Log.Error("metrics server", "err", err)
		}
	})
	c.Group.Go(func() {
		<-c.Context.Done()
		_ = srv.Close()
	})
	c.Log.Info("serving metrics", "addr", ln.Addr().String())
	if c.opt.MetricsReady != nil {
		c.opt.MetricsReady(ln.Addr().String())
	}
	return nil
}
