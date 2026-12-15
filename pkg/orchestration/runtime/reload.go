package runtime

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"time"

	"github.com/goccy/go-yaml"
	"go.opentelemetry.io/otel/attribute"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/configwatch"
	"github.com/gfx-labs/jobshop/pkg/orchestration/eventstream"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/orchestration/scaleplan"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Snapshot is one immutable configuration, including its validated lease and
// pinned hook programs. Publish them together so readers cannot mix versions.
type Snapshot struct {
	*hooks.Runtime
	Lease time.Duration
}

// Prepare validates the lease and verifies accepted hook manifests before
// the controller opens a store or changes its resource caps.
func Prepare(cfg *config.Config, root config.Root) (Snapshot, error) {
	lease := DefaultLease
	if cfg.Lease != "" {
		var err error
		if lease, err = time.ParseDuration(cfg.Lease); err != nil || lease <= 0 {
			return Snapshot{}, fmt.Errorf("%s: lease %q: must be a positive duration", config.FileName, cfg.Lease)
		}
	}
	programs, err := hooks.LoadPrograms(context.Background(), cfg, root)
	if err != nil {
		return Snapshot{}, err
	}
	snapshot := *cfg
	snapshot.HookDigests = map[string]string{}
	for entry, program := range programs {
		snapshot.HookDigests[entry] = program.Digest()
	}
	if cfg.HookDigests != nil && !maps.Equal(cfg.HookDigests, snapshot.HookDigests) {
		return Snapshot{}, fmt.Errorf("accepted hook manifest changed: restore the accepted callback selectors, source, roots, instance scope and grants before using last-good configuration")
	}
	snapshot.HookRunPins = map[string]string{}
	for name, w := range cfg.Workflows {
		if w.OnStart != "" {
			snapshot.HookRunPins[name] = hooks.RunPin(programs, cfg, name)
		}
	}
	return Snapshot{Runtime: &hooks.Runtime{Config: &snapshot, Programs: programs}, Lease: lease}, nil
}

// Reloader coordinates the config watcher, scheduler and controller writes.
type Reloader struct {
	Root          config.Root
	Log           *slog.Logger
	Now           func() time.Time
	Watch         *configwatch.State
	Scheduler     *scaleplan.Scheduler
	Events        *eventstream.Hub
	SetResources  func(context.Context, domain.ResourceConfig) error
	Preflight     func(context.Context, *config.Config) map[string]string
	Swap          func(Snapshot) *config.Config
	ForgetTokens  func()
	Escalate      func(context.Context, string, string)
	Tune          func(config.Limits)
	ReportOrphans Step
	Trace         Tracing
}

// Reload re-reads jobshop.yaml and its packs and swaps them in. On any
// error the old config stays active. Pool limits apply to every
// supervisor pass that starts after reload returns; a pass in flight
// finishes on the config it started with (JOB-104). Prompts and turn
// timeouts apply from the next turn, agent command, args and env from the
// next spawned host (adopted hosts go through the env refresh path).
// Running sessions are not stopped. Telemetry settings need a restart.
//
// by tags the cause: "watch" for the config
// watcher (#533), which also names the changed files. A failed watch
// reload raises a config-invalid attention item; any good reload clears
// it. ctx carries the caller's span (the config.reload RPC, the watcher):
// lock waits, the config load, the resource write and each pool's
// preflight are its children, so a slow reload names its slow part
// (JOB-105).
//
// It does not wait for a pass in flight: each pass reads the config once
// at its start (JOB-104). What a pass reads outside the config, pool
// quarantines, changes under the scheduler lock, conservatively: a pool the new
// config's preflight fails is quarantined before the swap, and old
// quarantines are cleared after it.
func (c *Reloader) Reload(ctx context.Context, by string, files []string) (err error) {
	// A client that gives up (the CLI deadline) must not cancel a reload
	// half done: keep the span and the metrics, drop the cancellation.
	ctx, span := telemetry.StartSpan(context.WithoutCancel(ctx), "config reload", attribute.String("jobshop.reload.by", by))
	defer func() { telemetry.End(span, err) }()
	start := time.Now()
	return c.Watch.Reload(by, c.Now, func() error {
		return c.applyReload(ctx, by, files, start)
	})
}

func (c *Reloader) applyReload(ctx context.Context, by string, files []string, start time.Time) error {
	telemetry.RecordSlow(ctx, "wait reloadMu", start, telemetry.LockSpanThreshold, nil, telemetry.AttrLock.String("reloadMu"))
	// Where a slow reload spent its time (JOB-102).
	locked := time.Now()
	_, loadSpan := telemetry.StartSpan(ctx, "config load")
	cfg, err := config.Load(c.Root)
	telemetry.End(loadSpan, err)
	loaded := time.Now()
	if err == nil {
		var lc Snapshot
		if lc, err = Prepare(cfg, c.Root); err == nil {
			// Caps first: a failed write keeps the old config and caps.
			resCtx, resSpan := telemetry.StartSpan(ctx, "set resources")
			err = c.SetResources(resCtx, domain.ResourceConfig{Caps: cfg.ResourceCaps(), Providers: cfg.ResourceProviders()})
			telemetry.End(resSpan, err)
		}
		if err == nil {
			// A host still missing a prerequisite quarantines the pool
			// again now, not at its next spawn (#728). Checked on the new
			// config before the swap, so no pass sees the pool open.
			preflight := time.Now()
			failed := c.Preflight(ctx, cfg)
			preflightTook := time.Since(preflight)
			already := map[string]bool{}
			for pool, reason := range failed {
				already[pool] = c.Scheduler.Quarantine(pool, reason)
			}
			old := c.Swap(lc)
			if !reflect.DeepEqual(old.Telemetry, cfg.Telemetry) {
				c.Log.WarnContext(ctx, "config reload: telemetry changes need a controller restart")
			}
			if !reflect.DeepEqual(old.Identities, cfg.Identities) {
				// A rotated key or moved installation must not serve old tokens.
				c.ForgetTokens()
			}
			// The fix for a permanent spawn error is a config change.
			if cleared := c.Scheduler.ClearExcept(failed); len(cleared) > 0 {
				c.Log.InfoContext(ctx, "config reload: pools unquarantined", "pools", cleared)
			}
			for _, pool := range slices.Sorted(maps.Keys(failed)) {
				if !already[pool] {
					c.Log.WarnContext(ctx, "pool quarantined: permanent spawn error", "pool", pool, "err", failed[pool])
				}
				c.Escalate(ctx, pool, failed[pool])
			}
			// New weights and cap take effect now; hosts moved on first use.
			c.Tune(cfg.Limits)
			msg := "config reloaded"
			if by != "" {
				msg += " (" + by + ")"
			}
			c.Log.InfoContext(ctx, msg, "files", files, "pools", len(cfg.Pools), "agents", len(cfg.Agents), "triggers", len(cfg.Triggers), "workflows", len(cfg.Workflows),
				"took", time.Since(start), "lock_wait", locked.Sub(start), "load", loaded.Sub(locked), "preflight", preflightTook)
			saveLastGood(c.Root, c.Log, lc.Config)
			c.Watch.Accepted()
			// Desk reads desk.embeds from the config: tell its live streams.
			if c.Events != nil {
				c.Events.Publish([]rpc.Event{{Kind: rpc.EventKindState}})
			}
			// A removed pool orphans its queue; say so now, not next tick.
			c.Trace.PassStep(ctx, cfg, "report_orphans", c.ReportOrphans)
			return nil
		}
	}
	c.Log.ErrorContext(ctx, "config reload failed, keeping old config", "err", err, "by", by, "files", files)
	return err
}

// saveLastGood records cfg for a later start whose live packs fail (#227).
// It runs after every good load, so it also logs the load's warnings.
func saveLastGood(root config.Root, log *slog.Logger, cfg *config.Config) {
	for _, w := range cfg.Warnings {
		log.Warn("config: " + w)
	}
	if err := config.SaveLastGood(root.LastGood(), cfg); err != nil {
		log.Warn("config: save last good", "err", err)
	}
}

// Show returns the resolved configuration with the public YAML keys.
func Show(cfg *config.Config) (any, error) {
	// Round trip through YAML so keys match jobshop.yaml, not Go names.
	b, err := yaml.Marshal(cfg)
	if err != nil {
		return nil, err
	}
	out := rpc.ConfigShowResult{Config: map[string]any{}, Sources: cfg.Sources, Disabled: cfg.Disabled}
	for _, in := range cfg.Instances {
		out.Instances = append(out.Instances, rpc.PackInstance(in))
	}
	if cfg.Reload.Watch {
		out.Watch = &rpc.ConfigWatch{On: true, Files: len(cfg.Watch.Files), Dirs: len(cfg.Watch.Dirs) + len(cfg.Watch.CUEDirs)}
	}
	if err := yaml.Unmarshal(b, &out.Config); err != nil {
		return nil, err
	}
	// The resolved kind patterns, defaults included (#524).
	out.Config["learnings"] = map[string]any{"kinds": cfg.LearningKinds()}
	if out.Sources == nil {
		out.Sources = map[string][]string{}
	}
	return out, nil
}
