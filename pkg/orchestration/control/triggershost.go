package control

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"time"

	host "github.com/gfx-labs/acphost/pkg/acphost"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooksvc"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// triggerPack is the meta pack on tickets a trigger created.
const triggerPack = triggers.Pack

// findingMetaKey is meta.trigger.finding on the runs a scan trigger starts.
const findingMetaKey = triggers.FindingMetaKey

const (
	// needsHumanLabel marks tickets waiting on the operator.
	needsHumanLabel = triggers.NeedsHumanLabel
	// blockedLabel marks tickets that claim a blocker.
	blockedLabel = triggers.BlockedLabel
)

// runTriggers fires every trigger whose conditions hold. Called each tick.
func (c *Controller) runTriggers(ctx context.Context, cfg *config.Config) {
	c.ticks.Trigger(c.triggerEngine().Run(ctx, cfg))
}

type triggerHost struct{ c *Controller }

func (h triggerHost) Config() *config.Config { return h.c.config() }
func (h triggerHost) Now() time.Time         { return h.c.now() }
func (h triggerHost) Log() *slog.Logger      { return h.c.log }

func (h triggerHost) Started() time.Time       { return h.c.started }
func (h triggerHost) Store() store.Store       { return h.c.store }
func (h triggerHost) Background() bool         { return h.c.backgroundChecks }
func (h triggerHost) Context() context.Context { return h.c.ctx }
func (h triggerHost) Go(fn func())             { h.c.wg.Go(fn) }
func (h triggerHost) Draining() bool           { return h.c.super.drain.Load() }
func (h triggerHost) KickHooks()               { h.c.kickHooks() }

func (h triggerHost) TriggerTook(ctx context.Context, name string, took time.Duration) {
	h.c.metrics.RecordTrigger(ctx, name, took)
}

func (h triggerHost) Hooks() triggers.Callbacks { return h.c.hooks() }

func (h triggerHost) LockTick(ctx context.Context, who, trigger string) func() {
	return h.c.tickMu.Acquire(ctx, h.c.metrics, who, trigger)
}

func (h triggerHost) RootSpan(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	return h.c.rootSpan(ctx, name, attrs...)
}

// TimedOut logs and counts an off-pass call that ran out its timeout
// (JOB-103).
func (h triggerHost) TimedOut(poller string, timeout time.Duration, args ...any) {
	h.c.offCalls().TimedOut(poller, timeout, args...)
}

// RunCheck runs a trigger check with sh in the root dir. Triggers have no
// pool: unisolated, through proc.Start for the process-group kill (#810).
func (h triggerHost) RunCheck(ctx context.Context, command string) (triggers.CommandRun, error) {
	var stdout bytes.Buffer
	var stderr strings.Builder
	ex, err := h.c.hooks().RunIsolated(ctx, hooksvc.Command{Argv: hooksvc.ShArgv(command), Dir: h.c.root.Dir, Stdout: &stdout, Stderr: &stderr, Name: "trigger-check"})
	run := triggers.CommandRun{Stdout: stdout.String(), Stderr: stderr.String()}
	if err == nil && (ex.ExitCode != 0 || ex.Signal != "") {
		run.Exit = hooksvc.ExitText(ex)
	}
	return run, err
}

func (h triggerHost) EditsHold(ctx context.Context, w config.EditsWhen, now time.Time) (string, error) {
	return h.c.editsHold(ctx, w, now)
}

func (h triggerHost) Fire(ctx context.Context, cfg *config.Config, name string, tr config.Trigger, key string, ev triggers.Event) (domain.Ticket, error) {
	return h.c.fireTriggerEvent(ctx, cfg, name, tr, key, ev)
}

func (h triggerHost) FireFinding(ctx context.Context, cfg *config.Config, name string, tr config.Trigger, s triggers.Finding) (domain.Ticket, bool, error) {
	return h.c.fireFinding(ctx, cfg, name, tr, s)
}

func (h triggerHost) QuarantinedPools(cfg *config.Config) []triggers.Finding {
	return h.c.signalPoolQuarantined(cfg)
}

func (h triggerHost) JournalAt(session string) time.Time {
	_, at := host.JournalTail(h.c.root.SessionDir(session))
	return at
}

func (h triggerHost) WaitsOnQuestion(ctx context.Context, t domain.Ticket) bool {
	return h.c.waitsOnQuestion(ctx, t)
}

func (h triggerHost) ResourceWaits(ctx context.Context, now time.Time, after time.Duration) ([]triggers.Finding, error) {
	return h.c.signalResourceWait(ctx, now, after)
}

func (h triggerHost) Ingest(ctx context.Context, cfg *config.Config, signal string) ([]triggers.Finding, error) {
	return h.c.signalIngest(ctx, cfg, signal)
}

func (h triggerHost) LinearIssues(ctx context.Context, cfg *config.Config, sig config.ScanSignal) ([]triggers.Finding, error) {
	return h.c.signalLinearIssues(ctx, cfg, sig)
}

func (h triggerHost) LinearIssueBusy(ctx context.Context, key string) (bool, error) {
	return h.c.linearSvc().HasOpenRun(ctx, key)
}

func (h triggerHost) Script(ctx context.Context, cfg *config.Config, name, entry string, timeout time.Duration, args map[string]any) (map[string]any, error) {
	res, err := h.c.hooks().CallSync(ctx, cfg, name, entry, timeout, args)
	return res.Output, err
}

// signalPoolQuarantined: pools paused for crash-looping sessions. The
// subject carries the pause end, so each quarantine is its own finding and
// max_runs does not carry over from the last one.
func (c *Controller) signalPoolQuarantined(cfg *config.Config) []triggers.Finding {
	var out []triggers.Finding
	health := c.sched.Health(c.now())
	for _, p := range slices.Sorted(maps.Keys(cfg.Pools)) {
		if pause, ok := health.Paused[p]; ok {
			if _, permanent := health.Quarantined[p]; permanent {
				continue // already escalated as "Pool <p> quarantined" (#146)
			}
			out = append(out, triggers.Finding{Signal: config.SignalPoolQuarantined, Subject: p + "@" + pause.Until.UTC().Format("20060102T150405Z"), Detail: "pool " + p + ": sessions crash-looping, paused until " + pause.Until.UTC().Format(time.RFC3339) + ": " + pause.Why})
		}
	}
	return out
}

// waitsOnQuestion: the ticket's last report is waiting on a question that
// is still open. The question itself is a needs-human ticket, so the
// needs_human signal covers it and the step or session is not idle.
func (c *Controller) waitsOnQuestion(ctx context.Context, t domain.Ticket) bool {
	rm, ok := reportOf(t)
	if !ok || rm.State != rpc.ReportWaiting || rm.Question == "" {
		return false
	}
	q, err := c.store.Get(ctx, rm.Question)
	return err == nil && q.Status != domain.StatusClosed
}

// metaString is meta[pack][key] when it is a string.
func metaString(raw json.RawMessage, pack, key string) string {
	return domain.MetaString(raw, pack, key)
}

func (c *Controller) fireTriggerEvent(ctx context.Context, cfg *config.Config, name string, tr config.Trigger, key string, ev triggers.Event) (domain.Ticket, error) {
	return c.tracker().FireTriggerEvent(ctx, cfg, name, tr, key, ev)
}

// A pre-existing run only holds this trigger if it already carries its meta.
func (c *Controller) startTriggerRun(ctx context.Context, cfg *config.Config, p rpc.RunStartParams, m map[string]string) (domain.Ticket, bool, error) {
	res, err := c.startRun(ctx, cfg, scope{admin: true, actor: "controller"}, p, map[string]any{triggerPack: m})
	if err != nil {
		return domain.Ticket{}, false, err
	}
	rr := res.(rpc.RunResult)
	return rr.Run, rr.Existing, nil
}

func (c *Controller) fireFinding(ctx context.Context, cfg *config.Config, name string, tr config.Trigger, s triggers.Finding) (domain.Ticket, bool, error) {
	return c.tracker().FireFinding(ctx, cfg, name, tr, s)
}

func (c *Controller) triggerList(ctx context.Context, sc scope, _ struct{}) (any, error) {
	if err := c.requireGrant(sc, "trigger-list", "trigger list"); err != nil {
		return nil, err
	}
	return c.triggerEngine().List(ctx, c.config())
}
