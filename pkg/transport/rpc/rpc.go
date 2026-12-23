// Package rpc defines the JSON-RPC protocol between the jobshop CLI and the
// controller: method names, parameter and result types, error mapping, and
// a client. Transport is NDJSON over a unix socket, using the JSON-RPC
// connection from github.com/coder/acp-go-sdk (the same one ACP uses).
package rpc

import (
	"encoding/json"
	"maps"
	"slices"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/pack"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// Method names.
var (
	MethodTicketCreate     = register("ticket.create", CreateParams{}, domain.Ticket{})
	MethodTicketShow       = register("ticket.show", IDParams{}, ShowResult{})
	MethodTicketTrace      = register("ticket.trace", TraceParams{}, TraceNode{})
	MethodTicketGraph      = register("ticket.graph", GraphParams{}, GraphResult{})
	MethodTicketTimeline   = register("ticket.timeline", GraphParams{}, TimelineResult{})
	MethodTicketList       = register("ticket.list", ListParams{}, []domain.Ticket{})
	MethodTicketUpdate     = register("ticket.update", UpdateParams{}, domain.Ticket{})
	MethodTicketClose      = register("ticket.close", CloseParams{}, domain.Ticket{})
	MethodTicketReopen     = register("ticket.reopen", IDParams{}, domain.Ticket{})
	MethodTicketUpsert     = register("ticket.upsert", UpsertParams{}, UpsertResult{})
	MethodReady            = register("ticket.ready", ReadyParams{}, []domain.Ticket{})
	MethodCommentAdd       = register("comment.add", CommentParams{}, domain.Comment{})
	MethodEdgeAdd          = register("edge.add", EdgeParams{}, nil)
	MethodEdgeRemove       = register("edge.remove", EdgeParams{}, nil)
	MethodLabelAdd         = register("label.add", LabelParams{}, nil)
	MethodLabelRemove      = register("label.remove", LabelParams{}, nil)
	MethodClaim            = register("claim", ClaimParams{}, ClaimResult{})
	MethodHeartbeat        = register("heartbeat", IDParams{}, store.Claim{})
	MethodRelease          = register("release", ReleaseParams{}, domain.Ticket{})
	MethodHandoff          = register("handoff", HandoffParams{}, domain.Ticket{})
	MethodSessionNew       = register("session.new", SessionNewParams{}, SessionNewResult{})
	MethodSessionList      = register("session.list", SessionListParams{}, []SessionInfo{})
	MethodSessionReap      = register("session.reap", SessionReapParams{}, SessionReapResult{})
	MethodSessionRestart   = register("session.restart", SessionRestartParams{}, SessionRestartResult{})
	MethodSessionPrompt    = register("session.prompt", SessionPromptParams{}, SessionPromptResult{})
	MethodSessionSandbox   = register("session.sandbox", SessionSandboxParams{}, SessionSandboxResult{})
	MethodSessionSend      = register("session.send", SessionSendParams{}, SessionSendResult{})
	MethodSessionSubscribe = register("session.subscribe", SessionSubscribeParams{}, SessionSubscribeResult{})
	MethodWhoami           = register("whoami", empty{}, Whoami{})
	MethodShutdown         = register("controller.shutdown", ShutdownParams{}, nil)
	MethodDrain            = register("controller.drain", DrainParams{}, DrainResult{})
	MethodReload           = register("config.reload", empty{}, ReloadResult{})
	MethodTriggerList      = register("trigger.list", empty{}, []TriggerInfo{})
	MethodConfigShow       = register("config.show", empty{}, ConfigShowResult{})
	MethodRunStart         = register("run.start", RunStartParams{}, RunResult{})
	MethodAutomationList   = register("automation.list", AutomationListParams{}, []store.Record{})
	MethodAutomationShow   = register("automation.show", IDParams{}, AutomationResult{})
	MethodRunShow          = register("run.show", IDParams{}, RunResult{})
	MethodRunList          = register("run.list", RunListParams{}, []domain.Ticket{})
	MethodRunCancel        = register("run.cancel", RunCancelParams{}, RunResult{})
	MethodRunResume        = register("run.resume", RunResumeParams{}, RunResult{})
	MethodBatchStart       = register("batch.start", BatchStartParams{}, BatchResult{})
	MethodBatchShow        = register("batch.show", IDParams{}, BatchResult{})
	MethodBatchList        = register("batch.list", BatchListParams{}, []domain.Ticket{})
	MethodPoolList         = register("pool.list", PoolListParams{}, PoolStatusResult{})
	MethodPoolScale        = register("pool.scale", PoolScaleParams{}, PoolStatusResult{})
	MethodPoolShow         = register("pool.show", PoolShowParams{}, PoolShowResult{})
	MethodSessionCordon    = register("session.cordon", SessionCordonParams{}, SessionInfo{})
	MethodSessionConfig    = register("session.config", SessionConfigParams{}, SessionInfo{})
	MethodSessionRename    = register("session.rename", SessionRenameParams{}, SessionInfo{})
	MethodSessionClose     = register("session.close", SessionCloseParams{}, SessionCloseResult{})
	MethodPoolUnquarantine = register("pool.unquarantine", PoolParams{}, PoolStatusResult{})
	MethodReportIncidents  = register("report.incidents", IncidentsParams{}, IncidentsResult{})
	MethodGuard            = register("guard", GuardParams{}, GuardResult{})
	MethodSecretScan       = register("secret.scan", SecretScanParams{}, SecretScanResult{})
	MethodVersion          = register("version", empty{}, VersionResult{})
	MethodRecall           = register("recall", RecallParams{}, []store.RecallHit{})
	MethodLinearIntake     = register("linear.intake", LinearIntakeParams{}, LinearIntakeResult{})
	MethodLinearTeams      = register("linear.teams", empty{}, LinearTeamsResult{})
	MethodAttention        = register("attention", empty{}, AttentionResult{})
	MethodIdentityList     = register("identity.list", empty{}, []IdentityInfo{})
	MethodIdentityCheck    = register("identity.check", IdentityParams{}, IdentityCheckResult{})
	MethodIdentityToken    = register("identity.token", IdentityParams{}, IdentityTokenResult{})
	MethodIngestDrain      = register("ingest.drain", IngestDrainParams{}, IngestDrainResult{})
	MethodSubscribe        = register("subscribe", SubscribeParams{}, domain.Ticket{})
	MethodReport           = register("report", ReportParams{}, ReportResult{})
	MethodQuestionAnswer   = register("question.answer", AnswerParams{}, AnswerResult{})
	MethodActivityList     = register("activity.list", ActivityListParams{}, ActivityListResult{})
	MethodActivityRecord   = register("activity.record", ActivityRecordParams{}, nil)
	MethodLearnAdd         = register("learn.add", LearnParams{}, domain.Learning{})
	MethodLearnList        = register("learn.list", LearnListParams{}, []domain.Learning{})
	MethodLearnUpdate      = register("learn.update", LearnUpdateParams{}, []domain.Learning{})
	MethodLearnExpire      = register("learn.expire", LearnExpireParams{}, LearnExpireResult{})
	MethodLearnEvaluate    = register("learn.evaluate", LearnEvaluateParams{}, []domain.MemoryEdit{})
	MethodLearnEdits       = register("learn.edits", LearnEditsParams{}, []domain.MemoryEdit{})
	MethodMemoryWrite      = register("memory.write", MemoryWriteParams{}, domain.MemoryEdit{})
	MethodMemoryShow       = register("memory.show", MemoryShowParams{}, MemoryShowResult{})
	MethodWriteKeyClaim    = register("writekey.claim", WriteKeyParams{}, store.WriteKey{})
	MethodWriteKeyFinish   = register("writekey.finish", WriteKeyParams{}, store.WriteKey{})
)

// VersionResult is the controller binary's version and commit. Sessions
// read it to see what is deployed: their own binary is fixed when they
// start (#180).
type VersionResult struct {
	Version string `json:"version"`
	Commit  string `json:"commit"`
}

// IdentityParams names a target: an owner/repo or a Linear team key.
type IdentityParams struct {
	Target string `json:"target" arg:"" help:"owner/repo or Linear team key."`
	// Stale is a token the API refused. For a Linear app the controller
	// then renews its token instead of handing back its cache (#866).
	Stale string `json:"stale,omitempty" kong:"-"`
}

// IdentityInfo describes one identity, without secrets.
type IdentityInfo struct {
	Name         string   `json:"name"`
	Kind         string   `json:"kind"`
	AppID        int64    `json:"app_id,omitempty"`
	Owners       []string `json:"owners,omitempty"`
	Repos        []string `json:"repos,omitempty"`
	Workspace    string   `json:"workspace,omitempty"`
	Teams        []string `json:"teams,omitempty"`
	Organization string   `json:"organization,omitempty"`
	AzDOProjects []string `json:"azdo_projects,omitempty"`
	// Projects and Pools that may act as the identity.
	Projects []string `json:"projects,omitempty"`
	Pools    []string `json:"pools,omitempty"`
}

// IdentityCheckResult says which identity covers a target; a check also
// obtains a credential, so a bad key or installation fails here.
type IdentityCheckResult struct {
	Target   string    `json:"target"`
	Identity string    `json:"identity"`
	Kind     string    `json:"kind"`
	Expires  time.Time `json:"expires,omitzero"`
	// Viewer is the user the token acts as (Linear kinds and github-token).
	Viewer string `json:"viewer,omitempty"`
}

// IdentityTokenResult is a credential for a target.
type IdentityTokenResult struct {
	Identity   string    `json:"identity"`
	Kind       string    `json:"kind"`
	Token      string    `json:"token"`
	APIURL     string    `json:"api_url,omitempty"`
	AuthScheme string    `json:"auth_scheme,omitempty"`
	Expires    time.Time `json:"expires,omitzero"`
}

// ShutdownParams stops the controller. All also ends every session; without
// it, sessions keep running and the next controller adopts them.
type ShutdownParams struct {
	All bool `json:"all,omitempty" help:"Also end every session (stops agents and hosts)."`
}

// Whoami describes the caller's scope.
type Whoami struct {
	Actor string `json:"actor"`
	// User is the canonical user name resolved from desk:<user> or
	// desk.access.identities, empty for non-user callers.
	User  string `json:"user,omitempty"`
	Admin bool   `json:"admin"`
	// Role is a Desk user's desk.access role, empty for other callers.
	Role    string `json:"role,omitempty"`
	Session string `json:"session,omitempty"`
	Project string `json:"project,omitempty"`
	Pool    string `json:"pool,omitempty"`
	// Projects limits a Desk user to these projects (desk.access.projects).
	// Empty: every project.
	Projects []string `json:"projects,omitempty"`
	// Tags are the Desk user's desk.access.tags.
	Tags []string `json:"tags,omitempty"`
	// ChatPools lists enabled type: chat pools the caller can access.
	ChatPools []string `json:"chat_pools,omitempty"`
}

// Sees reports whether the caller may read or act in project: a session
// only in its own, a project-limited Desk user only in its listed ones.
func (w Whoami) Sees(project string) bool {
	if !w.Admin {
		return project == w.Project
	}
	return len(w.Projects) == 0 || slices.Contains(w.Projects, project)
}

// ReloadResult counts what the reloaded config defines.
type ReloadResult struct {
	Pools     int `json:"pools"`
	Agents    int `json:"agents"`
	Triggers  int `json:"triggers"`
	Workflows int `json:"workflows"`
}

// PackInstance is one packs entry as `config show` reports it. It has the
// pack package's Instance fields and keeps this wire name, which the
// generated client declarations expose.
type PackInstance pack.Instance

// ConfigShowResult is the active merged config, keyed as in jobshop.yaml,
// and for each "agents.<name>", "pools.<name>" and "triggers.<name>" the
// files that set it in merge order (packs first, jobshop.yaml last).
type ConfigShowResult struct {
	Config  map[string]any      `json:"config"`
	Sources map[string][]string `json:"sources"`
	// Instances are the packs entries with their vars and the pools,
	// workflows and triggers each declares, prefix applied (#248).
	Instances []PackInstance `json:"instances"`
	// Disabled are the entries set enabled: false (JOB-24). They are not
	// in Config.
	Disabled config.Disabled `json:"disabled"`
	// Watch is set when reload.watch is on (#533).
	Watch *ConfigWatch `json:"watch,omitempty"`
}

// ConfigWatch is the config watcher's state: on, and how many files and
// pack dirs it follows.
type ConfigWatch struct {
	On    bool `json:"on"`
	Files int  `json:"files"`
	Dirs  int  `json:"dirs"`
}

// SecretScanParams are texts an outbound write would send (#574, #578).
// The controller scans them with the configured rules.
type SecretScanParams struct {
	Texts []SecretText `json:"texts"`
}

// SecretText is one text and where it came from.
type SecretText struct {
	From string `json:"from"`
	Text string `json:"text"`
}

// SecretScanResult lists findings, never the secrets.
type SecretScanResult struct {
	Findings []SecretFinding `json:"findings"`
}

// SecretFinding is a rule that matched a text, at a 1-based line.
type SecretFinding struct {
	From string `json:"from"`
	Rule string `json:"rule"`
	Line int    `json:"line"`
}

// GuardParams asks the guardrail hooks before an outside action such as
// push, pr-create, merge, comment or message.
type GuardParams struct {
	Action string          `json:"action" arg:"" help:"Action about to happen: push, pr-create, merge, comment, message, or any name a hook knows."`
	Target string          `json:"target,omitempty" help:"What it acts on, such as a PR url or branch."` // e.g. a PR url or branch
	Detail string          `json:"detail,omitempty" help:"Free text for the hook, such as the message body."`
	Extra  json.RawMessage `json:"extra,omitempty" kong:"-"`
}

// GuardResult is the hooks' answer. Ticket is the needs-human ticket an
// ask_human answer filed or read.
type GuardResult struct {
	Decision string `json:"decision"`
	Reason   string `json:"reason,omitempty"`
	Ticket   string `json:"ticket,omitempty"`
}

// Spec is one admin method's parameter and result types, as zero values.
// Desk's GET /api/rpc turns them into JSON schemas and cmd/deskgen into
// the JS client's rpc.d.ts (#542). Nil Result means the method answers {}.
type Spec struct {
	Params any
	Result any
}

type empty struct{}

// Specs indexes admin methods by wire name for Desk and client generation.
var Specs = make(map[string]Spec)

func register(name string, params, result any) string {
	if _, exists := Specs[name]; exists {
		panic("duplicate RPC method: " + name)
	}
	Specs[name] = Spec{Params: params, Result: result}
	return name
}

// Methods lists every admin method name, sorted. Desk's generic RPC
// endpoint checks against it (#517).
func Methods() []string {
	return slices.Sorted(maps.Keys(Specs))
}
