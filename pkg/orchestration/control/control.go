// Package control is the controller: it owns the store, serves the admin
// socket and per-session CLI sockets, and runs the tick (lease sweep).
// Every write in a deployment goes through it.
package control

import (
	"context"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	acp "github.com/coder/acp-go-sdk"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/sandbox"
	idgen "github.com/gfx-labs/jobshop/pkg/ids"
	"github.com/gfx-labs/jobshop/pkg/integrations/identity"
	"github.com/gfx-labs/jobshop/pkg/orchestration/activity"
	"github.com/gfx-labs/jobshop/pkg/orchestration/eventstream"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
	"github.com/gfx-labs/jobshop/pkg/orchestration/outage"
	"github.com/gfx-labs/jobshop/pkg/orchestration/runtime"
	"github.com/gfx-labs/jobshop/pkg/orchestration/scaleplan"
	"github.com/gfx-labs/jobshop/pkg/orchestration/sessionmanager"
	"github.com/gfx-labs/jobshop/pkg/orchestration/stepexec"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/orchestration/tickprobe"
	"github.com/gfx-labs/jobshop/pkg/orchestration/workflow"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
	"github.com/gfx-labs/jobshop/pkg/storage/store/writekey"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Options tune a controller. Zero values use defaults.
type Options runtime.Options

// Controller serves one Jobshop root.
type Controller struct {
	services services
	root     config.Root
	live     *atomic.Pointer[liveConfig] // swapped by reload
	store    store.Store
	opt      Options
	log      *slog.Logger
	// incidents keeps recent WARN/ERROR lines for report.incidents.
	incidents *runtime.IncidentLog

	metrics *telemetry.Metrics
	// metricsServing is set before the first tick, only when /metrics is listening.
	metricsServing bool
	tracer         trace.Tracer
	started        time.Time // base for cron triggers that never fired
	ctx            context.Context
	cancel         context.CancelFunc
	configWatch    runtime.WatchState
	super          *sessionmanager.Supervisor
	sessionSocksMu sync.Mutex
	sessionSocks   map[string]context.CancelFunc
	draining       atomic.Bool
	sched          scaleplan.Scheduler
	// outages are identities that cannot get credentials (JOB-194), by
	// identity name; see outage.go. Memory only: a restart probes again.
	outages outage.Tracker
	cleanup runtime.Schedule
	// commentMu makes commentOnce's check and add one step: the resume
	// hook and the sweep can settle the same escalation at once.
	commentMu sync.Mutex

	// dnsChecks holds the pool and DNS settings whose sandbox DNS check
	// passed (JOB-20); it has its own lock.
	dnsChecks sandbox.DNSChecks
	// scanHook, if set, runs at the end of each scan_sessions substep
	// with its name (tests move a fake clock there, JOB-221).
	scanHook func(substep string)
	// gitMu serializes git commands on pool repos: concurrent fetches in
	// one repo fail on the remote-ref lock.
	gitMu sync.Mutex
	ticks tickprobe.History
	// probe gathers the evidence for a slow tick (JOB-212); nil in tests
	// that build a Controller by hand.
	probe   *tickprobe.Probe
	cgroups sandbox.Cgroups
	// minter caches identity tokens (#200).
	minter  *identity.Minter
	clients apiClients
	// linearURL is the Linear GraphQL endpoint for identity check; "" is
	// linear.DefaultAPIURL (tests set a fake).
	linearURL string
	// activitySrc and threadSrcOverride let internal tests inject fake sources.
	activitySrc       activity.Source
	threadSrcOverride threads.Source
	upsertMu          sync.Mutex
	orphanMu          sync.Mutex
	orphanWarned      map[string]string
	reconcileAt       time.Time
	// tickMu serializes supervisor passes: the tick and the event paths
	// that run part of one (trigger events, a Linear issue webhook). A
	// pass reads the config once at its start (JOB-104), so reload does
	// not take it.
	tickMu tickprobe.PassLock
	// runMu serializes run start (key dedup) and run state changes.
	runMu sync.Mutex
	auto  stepexec.Reservations
	// events fans store changes out to events.subscribe.
	events *eventstream.Hub
	waits  workflow.WaitPump
	wg     sync.WaitGroup
	// Run enables background trigger checks and off-pass calls (JOB-103).
	backgroundChecks bool
	// offWake asks the serve loop for a pass before the next tick.
	offWake chan struct{}
}

// Run opens the root, serves until ctx ends or a shutdown request, and
// cleans up. It holds an exclusive lock so one root has one controller.
func Run(ctx context.Context, root config.Root, opt Options) error {
	return runtime.Run(ctx, root, runtime.Options(opt), runtimeHost{&Controller{root: root}})
}

type runtimeHost struct{ c *Controller }

func (h runtimeHost) Open(ctx context.Context, opt runtime.Options, cfg *config.Config, snapshot runtime.Snapshot) (io.Closer, error) {
	c := h.c
	c.opt = Options(opt)
	c.live = new(atomic.Pointer[liveConfig])
	c.live.Store(liveSnapshot(snapshot))
	c.events = eventstream.New(eventstream.DefaultEventBuffer)
	st, err := runtime.OpenStore(ctx, c.root, cfg.Store, runtime.StoreOptions{Now: opt.Clock.Now, OnCommit: c.events.Kick, Prefix: func(p string) string {
		// Follows reloads, so a project added later gets its prefix.
		return c.config().Prefix(p)
	}, IDs: func(p string) idgen.Spec {
		return c.config().IDSpec(p)
	}})
	if err != nil {
		return nil, err
	}
	var dbPath string
	ss, ok := st.(*sqlite.Store)
	if ok {
		dbPath = c.root.DB()
	}
	c.probe = tickprobe.New(tickprobe.DefaultThreshold, dbPath, ss)
	c.store = st
	// Resource caps gate claims (#400); reload re-syncs them.
	if err := c.store.SetResources(ctx, domain.ResourceConfig{Caps: cfg.ResourceCaps(), Providers: cfg.ResourceProviders()}); err != nil {
		_ = c.store.Close()
		return nil, err
	}

	return c.store, nil
}

func (h runtimeHost) Bind(ctx context.Context, env runtime.Environment) (runtime.Server, error) {
	c := h.c
	c.ctx, c.cancel = env.Context, env.Cancel
	c.log, c.incidents, c.metrics = env.Log, env.Incidents, env.Metrics
	c.tracer, c.opt.Tracer = env.Tracer, env.Tracer
	c.cgroups = sandbox.Cgroups{Setup: sandbox.Setup, Log: c.log}
	c.super, c.minter = sessionmanager.NewSupervisor(), identity.NewMinter()
	c.backgroundChecks, c.offWake = true, env.Wake
	c.hookEngine().Remember(c.live.Load().runtime)
	// The stream starts at the current end of history. Older rows are replay only.
	last, err := store.LastSeq(ctx, c.store)
	if err != nil {
		return runtime.Server{}, err
	}
	c.events.StartAt(last)
	c.started = c.now()
	return runtime.Server{
		Started: c.started, Group: &c.wg, Watch: &c.configWatch, Config: c.config,
		LoadScale: c.loadScale, StartGroups: c.cgroups.Start,
		Background: []func(){
			func() { c.events.Pump(c.ctx, c.store, c.log, c.noteChange) }, c.pumpSubscriptions,
			func() { c.waits.Run(c.ctx, c.waitHost(liveGitHubWait{c}, c.threadSrc())) },
			func() { c.activitySvc().Run(c.ctx, c.activitySource()) },
			c.pumpDrain, func() { c.pumpReconcile(c.ctx) }, c.pumpPollers,
			func() { c.queue().RunPass(c.ctx, c.ingestPass) }, func() { c.shipper().Run(c.ctx) },
			func() { c.probe.Monitor(c.ctx) },
		},
		StartAdmin:     func(ln net.Listener) { c.start(ln, scope{admin: true, actor: "admin"}) },
		MetricsServing: func() { c.metricsServing = true }, ServeLinear: func() error { return c.linearSvc().Serve() },
		List: c.store.List, SetReadOnly: c.super.SetReadOnly, OpenSession: c.openSession, StartRunner: c.startRunner,
		ReapOrphans: c.reapOrphans, PreflightPools: c.preflightPools,
		Tick: c.tick, Housekeeping: c.housekeeping, Reload: c.reloadWith, CloseSpool: func() { c.queue().CloseSpool() },
	}, nil
}

func (c *Controller) tick() {
	pass := runtime.Pass{
		Tracing: c.tracing(), Lock: &c.tickMu, Finish: c.finishTick, Draining: c.draining.Load,
		Load:       func() (*config.Config, time.Duration) { lc := c.live.Load(); return lc.cfg, lc.lease },
		Expire:     func(ctx context.Context) ([]string, error) { return c.store.Expire(ctx, "controller", "", "") },
		StepEvents: c.stepEvents, ProviderPass: c.providerPass, ProbeOutages: c.probeOutages, RunTriggers: c.runTriggers,
		PlaceSteps: c.placeSteps, Supervise: c.supervise, RunAutoSteps: c.runAutoSteps, ReportOrphans: c.reportOrphans,
		SweepRuns: c.sweepRuns, KickHooks: c.kickHooks, SweepDerived: c.sweepDerived,
		SweepEscalationChats: c.sweepEscalationChats, SweepAttentionChats: c.sweepAttentionChats,
		SweepBatches: c.sweepBatches, SweepLinearAsks: c.sweepLinearAsks, SweepLinearAgentSessions: c.sweepLinearAgentSessions,
	}
	pass.Tick(c.ctx)
}

// start serves ln until the controller stops or the returned func is called.
func (c *Controller) start(ln net.Listener, sc scope) context.CancelFunc {
	return runtime.StartSocket(c.ctx, &c.wg, c.log, ln, func(ctx context.Context, nc net.Conn, gate *rpc.Gate) *acp.Connection {
		caller := sc
		caller.peer = &peer{}
		caller.peer.conn = acp.NewConnection(c.handler(ctx, caller), nc, gate)
		return caller.peer.conn
	})
}

func (c *Controller) socketPath(session string) string {
	return filepath.Join(c.root.SessionDir(session), "cli.sock")
}

// openSession binds a session's cli.sock once. The admin socket serves
// before startup reopens the open sessions, so a session created in that
// window reaches here twice; binding under the supervisor lock and skipping an open
// session keeps the second call from removing or rebinding the live
// socket (#479).
func (c *Controller) openSession(t domain.Ticket) error {
	c.sessionSocksMu.Lock()
	defer c.sessionSocksMu.Unlock()
	if _, ok := c.sessionSocks[t.ID]; ok {
		return nil
	}
	ln, err := runtime.Listen(c.socketPath(t.ID))
	if err != nil {
		return err
	}
	if c.sessionSocks == nil {
		c.sessionSocks = map[string]context.CancelFunc{}
	}
	sc := scope{actor: t.ID, session: t.ID, project: t.Project, pool: t.Pool}
	c.sessionSocks[t.ID] = c.start(ln, sc)
	return nil
}

func (c *Controller) closeSession(id string) {
	c.sessionSocksMu.Lock()
	stop := c.sessionSocks[id]
	delete(c.sessionSocks, id)
	c.sessionSocksMu.Unlock()
	if stop != nil {
		stop()
		_ = os.Remove(c.socketPath(id))
	}
}

// scope is who is calling. Session scopes are fixed by the socket the call
// arrived on; they cannot name another holder.
type scope struct {
	admin   bool
	actor   string
	session string
	project string
	pool    string
	peer    *peer
}

// peer is the connection a request arrived on.
type peer struct{ conn *acp.Connection }

func (c *Controller) handler(ctx context.Context, sc scope) acp.MethodHandler {
	d := rpc.Dispatcher[*Controller, scope]{Methods: methods, Authorize: c.authorize, Metrics: c.metrics, Tracer: c.tracer, Log: c.log}
	return d.Handler(ctx, c, sc)
}

func (c *Controller) authorize(sc *scope, name, actor string) (rpc.Whoami, error) {
	if err := c.checkReadOnly(*sc, name); err != nil {
		return rpc.Whoami{}, err
	}
	if actor != "" {
		if !sc.admin {
			return rpc.Whoami{}, forbidden("only the admin socket can set _meta.actor")
		}
		if err := rpc.ValidActor(actor); err != nil {
			return rpc.Whoami{}, err
		}
		sc.actor = actor
	}
	return sc.identity(), nil
}

var methods map[string]rpc.Method[*Controller, scope]

func init() {
	methods = map[string]rpc.Method[*Controller, scope]{
		rpc.MethodWhoami:            rpc.Bind((*Controller).whoami),
		rpc.MethodVersion:           rpc.Bind((*Controller).version),
		rpc.MethodTicketCreate:      rpc.Bind((*Controller).ticketCreate),
		rpc.MethodTicketShow:        rpc.Bind((*Controller).ticketShow),
		rpc.MethodTicketTrace:       rpc.Bind((*Controller).ticketTrace),
		rpc.MethodTicketGraph:       rpc.Bind((*Controller).ticketGraph),
		rpc.MethodTicketTimeline:    rpc.Bind((*Controller).ticketTimeline),
		rpc.MethodTicketList:        rpc.Bind((*Controller).ticketList),
		rpc.MethodTicketUpdate:      rpc.Bind((*Controller).ticketUpdate),
		rpc.MethodTicketClose:       rpc.Bind((*Controller).closeTicket),
		rpc.MethodTicketReopen:      rpc.Bind((*Controller).ticketReopen),
		rpc.MethodReady:             rpc.Bind((*Controller).ready),
		rpc.MethodCommentAdd:        rpc.Bind((*Controller).comment),
		rpc.MethodEdgeAdd:           rpc.Bind((*Controller).edgeAdd),
		rpc.MethodEdgeRemove:        rpc.Bind((*Controller).edgeRemove),
		rpc.MethodLabelAdd:          rpc.Bind((*Controller).labelAdd),
		rpc.MethodLabelRemove:       rpc.Bind((*Controller).labelRemove),
		rpc.MethodClaim:             rpc.Bind((*Controller).claim),
		rpc.MethodHeartbeat:         rpc.Bind((*Controller).heartbeat),
		rpc.MethodRelease:           rpc.Bind((*Controller).release),
		rpc.MethodHandoff:           rpc.Bind((*Controller).handoff),
		rpc.MethodSessionNew:        rpc.Bind((*Controller).sessionNew),
		rpc.MethodSessionList:       rpc.Bind((*Controller).sessionList),
		rpc.MethodSessionReap:       rpc.Bind((*Controller).sessionReap),
		rpc.MethodSessionRestart:    rpc.Bind((*Controller).sessionRestart),
		rpc.MethodSessionCancel:     rpc.Bind((*Controller).sessionCancel),
		rpc.MethodShutdown:          rpc.Bind((*Controller).shutdown),
		rpc.MethodDeskConfig:        rpc.Bind((*Controller).deskConfig),
		rpc.MethodStatusSummary:     rpc.Bind((*Controller).statusSummary),
		rpc.MethodSystemStatus:      rpc.Bind((*Controller).systemStatus),
		rpc.MethodIdentityList:      rpc.Bind((*Controller).identityList),
		rpc.MethodIdentityCheck:     rpc.Bind((*Controller).identityCheck),
		rpc.MethodIdentityToken:     rpc.Bind((*Controller).identityToken),
		rpc.MethodIngestDrain:       rpc.Bind((*Controller).ingestDrainMethod),
		rpc.MethodIngestClaim:       rpc.Bind((*Controller).ingestClaim),
		rpc.MethodIngestAdmit:       rpc.Bind((*Controller).ingestAdmit),
		rpc.MethodIngestWorkers:     rpc.Bind((*Controller).ingestWorkersMethod),
		rpc.MethodIngestDispatch:    rpc.Bind((*Controller).ingestDispatchMethod),
		rpc.MethodIngestNext:        rpc.Bind((*Controller).ingestNext),
		rpc.MethodIngestNotify:      rpc.Bind((*Controller).ingestNotify),
		rpc.MethodRecall:            rpc.Bind((*Controller).recall),
		rpc.MethodLinearIntake:      rpc.Bind((*Controller).linearIntakeRPC),
		rpc.MethodLinearTeams:       rpc.Bind((*Controller).linearTeamsRPC),
		rpc.MethodTicketUpsert:      rpc.Bind((*Controller).upsert),
		rpc.MethodSessionPrompt:     rpc.Bind((*Controller).sessionPrompt),
		rpc.MethodSessionSandbox:    rpc.Bind((*Controller).sessionSandbox),
		rpc.MethodSessionSend:       rpc.Bind((*Controller).sessionSend),
		rpc.MethodSessionSubscribe:  rpc.Bind((*Controller).sessionSubscribe),
		rpc.MethodSessionJournal:    rpc.Bind((*Controller).sessionJournal),
		rpc.MethodJournalSearch:     rpc.Bind((*Controller).journalSearch),
		rpc.MethodJournalBackfill:   rpc.Bind((*Controller).journalBackfill),
		rpc.MethodEventsSubscribe:   rpc.Bind((*Controller).eventsSubscribe),
		rpc.MethodDrain:             rpc.Bind((*Controller).drainPools),
		rpc.MethodTriggerList:       rpc.Bind((*Controller).triggerList),
		rpc.MethodReload:            rpc.Bind((*Controller).reloadConfig),
		rpc.MethodConfigShow:        rpc.Bind((*Controller).configShow),
		rpc.MethodRunStart:          rpc.Bind((*Controller).runStart),
		rpc.MethodAutomationList:    rpc.Bind((*Controller).automationList),
		rpc.MethodAutomationShow:    rpc.Bind((*Controller).automationShow),
		rpc.MethodRunShow:           rpc.Bind((*Controller).runShow),
		rpc.MethodRunList:           rpc.Bind((*Controller).runList),
		rpc.MethodRunCancel:         rpc.Bind((*Controller).runCancel),
		rpc.MethodRunResume:         rpc.Bind((*Controller).runResume),
		rpc.MethodBatchStart:        rpc.Bind((*Controller).batchStart),
		rpc.MethodBatchShow:         rpc.Bind((*Controller).batchShow),
		rpc.MethodBatchList:         rpc.Bind((*Controller).batchList),
		rpc.MethodPoolList:          rpc.Bind((*Controller).poolList),
		rpc.MethodPoolScale:         rpc.Bind((*Controller).poolScaleRPC),
		rpc.MethodPoolShow:          rpc.Bind((*Controller).poolShow),
		rpc.MethodSessionCordon:     rpc.Bind((*Controller).sessionCordonRPC),
		rpc.MethodSessionConfig:     rpc.Bind((*Controller).sessionConfigRPC),
		rpc.MethodSessionRename:     rpc.Bind((*Controller).sessionRenameRPC),
		rpc.MethodSessionClose:      rpc.Bind((*Controller).sessionCloseRPC),
		rpc.MethodAttention:         rpc.Bind((*Controller).attention),
		rpc.MethodAttentionChat:     rpc.Bind((*Controller).attentionChat),
		rpc.MethodAttentionAnswer:   rpc.Bind((*Controller).attentionAnswer),
		rpc.MethodChatManage:        rpc.Bind((*Controller).chatManage),
		rpc.MethodDeskCommand:       rpc.Bind((*Controller).deskCommand),
		rpc.MethodPoolUnquarantine:  rpc.Bind((*Controller).poolUnquarantine),
		rpc.MethodReportIncidents:   rpc.Bind((*Controller).reportIncidents),
		rpc.MethodGuard:             rpc.Bind((*Controller).guard),
		rpc.MethodSecretScan:        rpc.Bind((*Controller).secretScan),
		rpc.MethodSubscribe:         rpc.Bind((*Controller).subscribe),
		rpc.MethodReport:            rpc.Bind((*Controller).report),
		rpc.MethodQuestionAnswer:    rpc.Bind((*Controller).answerQuestion),
		rpc.MethodArtifactDeliver:   rpc.Bind((*Controller).artifactDeliver),
		rpc.MethodArtifactList:      rpc.Bind((*Controller).artifactList),
		rpc.MethodArtifactShow:      rpc.Bind((*Controller).artifactShow),
		rpc.MethodArtifactAck:       rpc.Bind((*Controller).artifactAck),
		rpc.MethodActivityList:      rpc.Bind((*Controller).activityList),
		rpc.MethodActivityRecord:    rpc.Bind((*Controller).activityRecord),
		rpc.MethodLearnAdd:          rpc.Bind((*Controller).learnAdd),
		rpc.MethodLearnList:         rpc.Bind((*Controller).learnList),
		rpc.MethodLearnUpdate:       rpc.Bind((*Controller).learnUpdate),
		rpc.MethodLearnExpire:       rpc.Bind((*Controller).learnExpire),
		rpc.MethodLearnEvaluate:     rpc.Bind((*Controller).learnEvaluate),
		rpc.MethodLearnEdits:        rpc.Bind((*Controller).learnEdits),
		rpc.MethodMemoryWrite:       rpc.Bind((*Controller).memoryWrite),
		rpc.MethodMemoryShow:        rpc.Bind((*Controller).memoryShow),
		rpc.MethodResourceAdd:       rpc.Bind((*Controller).resourceAdd),
		rpc.MethodResourceRemove:    rpc.Bind((*Controller).resourceRemove),
		rpc.MethodResourceUnhealthy: rpc.Bind((*Controller).resourceUnhealthy),
		rpc.MethodResourceList:      rpc.Bind((*Controller).resourceList),
		rpc.MethodWriteKeyClaim:     rpc.Bind((*Controller).writeKeyClaim),
		rpc.MethodWriteKeyFinish:    rpc.Bind((*Controller).writeKeyFinish),
		rpc.MethodWaitAdd:           rpc.Bind((*Controller).waitAdd),
		rpc.MethodWaitList:          rpc.Bind((*Controller).waitList),
		rpc.MethodWaitClear:         rpc.Bind((*Controller).waitClear),
		rpc.MethodDecisionResolve:   rpc.Bind((*Controller).decisionResolve),
		rpc.MethodTicketUndefer:     rpc.Bind((*Controller).ticketUndefer),
	}
}

func (c *Controller) housekeeping() {
	work := runtime.Housekeeping{
		Tracing: c.tracing(), Schedule: &c.cleanup, Now: c.now, Config: c.config,
		ScanSessions: c.scanSessions, PruneSessions: c.pruneSessions, PruneSync: c.pruneSync,
		PruneArtifacts: c.pruneArtifacts, ExpireLearnings: c.expireLearnings, CompressJournals: c.maybeCompressJournals,
		PruneInbox: func(ctx context.Context, before time.Time) (int64, error) {
			return ingest.InboxPrune(ctx, c.store, before)
		},
		PruneWriteKeys: func(ctx context.Context, before time.Time) (int64, error) {
			return writekey.Prune(ctx, c.store, before)
		},
		Maintain: c.store.Maintain,
	}
	work.Run(c.ctx)
}

func (c *Controller) logPrune(ctx context.Context, failure, success, key string, n int64, err error) {
	runtime.LogPrune(ctx, c.log, failure, success, key, n, err)
}

// wakePass asks the serve loop for a supervisor pass now, not at the next
// tick (JOB-193). The channel holds one wake, so wakes that arrive before
// the loop takes one, or while a pass runs, cost one further pass in all.
// A controller built by hand in a test has no channel.
func (c *Controller) wakePass() { notify(c.offWake) }

// A pending notification already schedules a pass. A nil channel disables it.
func notify(ch chan<- struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (c *Controller) tracing() runtime.Tracing {
	return runtime.Tracing{Tracer: c.tracer, Metrics: c.metrics, Ticks: &c.ticks, Log: c.log, Probe: c.probe}
}

func (c *Controller) rootSpan(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	return c.tracing().RootSpan(ctx, name, attrs...)
}

func (c *Controller) passStep(ctx context.Context, cfg *config.Config, name string, fn runtime.Step) {
	c.tracing().PassStep(ctx, cfg, name, fn)
}

var stepHTTP = stepexec.StepHTTP()
