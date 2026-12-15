// Package cli implements the jobshop command line: the controller, the
// session host and every client subcommand. cmd/jobshop only calls Main.
package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"runtime/debug"
	"time"

	"github.com/alecthomas/kong"
	host "github.com/gfx-labs/acphost/pkg/acphost"
	"github.com/goccy/go-yaml"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Set at build time with -ldflags "-X github.com/gfx-labs/jobshop/pkg/transport/cli.version=...".
var (
	version = "dev"
	commit  = "unknown"
)

// Globals are flags shared by every subcommand.
type Globals struct {
	Root   string `help:"Jobshop root directory (holds jobshop.yaml, the database, sockets and sessions). Default: nearest ancestor of the cwd containing jobshop.yaml." env:"JOBSHOP_ROOT" type:"path"`
	Socket string `help:"Socket to talk to. Defaults to the session CLI socket, else the root's admin socket." env:"JOBSHOP_SOCKET"`

	// Controller runs the controller for `serve`. Main's caller supplies it, so
	// the CLI adapter does not import the controller (JOB-174).
	Controller RunController `kong:"-"`
}

// RunController runs the controller on a root until ctx ends. cmd/jobshop
// builds it from control.Run, the only place the two meet.
type RunController func(ctx context.Context, r config.Root, o ServeOptions) error

// ServeOptions is what the serve command knows: its flags, the process
// telemetry and the binary's version. The controller's own options are the
// caller's to fill in.
type ServeOptions struct {
	Tick      time.Duration
	Log       *slog.Logger
	Telemetry *telemetry.Process
	// Reload receives once per SIGHUP.
	Reload  <-chan struct{}
	Version string
	Commit  string
}

// root resolves the Jobshop root directory.
func (g *Globals) root() (config.Root, error) {
	wd, err := os.Getwd()
	if err != nil {
		return config.Root{}, err
	}
	return config.FindRoot(g.Root, wd)
}

// root is the kong command tree.
type root struct {
	Globals

	// Version is `jobshop --version`, the same line as `jobshop version`.
	VersionFlag versionFlag `name:"version" hidden:"" help:"Print version information and exit (same as the version command)."`

	Init     initCmd     `cmd:"" help:"Create a Jobshop root (jobshop.yaml and pack.cue) in a directory."`
	Serve    serveCmd    `cmd:"" help:"Run the controller for the root."`
	Shutdown shutdownCmd `cmd:"" help:"Stop the controller. Sessions keep running unless --all."`
	Drain    drainCmd    `cmd:"" help:"Start no new sessions or tickets; running turns finish (admin)."`
	Undrain  undrainCmd  `cmd:"" help:"Undo drain (admin)."`
	Reload   reloadCmd   `cmd:"" help:"Re-read jobshop.yaml and packs; keeps the old config if invalid (admin)."`
	Gateway  gatewayCmd  `cmd:"" help:"Run an A2A gateway from jobshop.yaml (admin socket client)."`
	Desk     deskCmd     `cmd:"" help:"Serve Jobshop Desk, the read-only dashboard (admin socket client)."`
	Ingest   ingestCmd   `cmd:"" help:"Receive GitHub and Linear webhooks into the ingest spool."`
	Admin    adminCmd    `cmd:"" help:"Offline maintenance with the controller stopped (store migrate)."`

	Ticket    ticketCmd    `cmd:"" help:"Create, show, list, update and close tickets."`
	Close     closeCmd     `cmd:"" help:"Close a ticket (default: the session's current one)."`
	Comment   commentCmd   `cmd:"" help:"Comment on a ticket."`
	Guard     guardCmd     `cmd:"" help:"Ask the guardrail hooks before an outside action; exits 1 unless allowed."`
	Subscribe subscribeCmd `cmd:"" help:"Follow a GitHub issue or PR thread from a ticket; new human comments come back to it."`
	Wait      waitCmd      `cmd:"" help:"Park a ticket until a PR review, checks, PR state, a reply or a time holds (#381)."`
	Decision  decisionCmd  `cmd:"" help:"Approve, reject or dismiss a planner proposal (#603)."`
	Send      sendCmd      `cmd:"" help:"Send a message to a session or pool."`
	Assign    assignCmd    `cmd:"" help:"Pre-assign a ticket to a session (admin)."`
	Claim     claimCmd     `cmd:"" help:"Claim a ticket, or the next one with --next."`
	Heartbeat heartbeatCmd `cmd:"" help:"Renew the lease on a held ticket."`
	Release   releaseCmd   `cmd:"" help:"Hand a held ticket back to the queue."`
	Handoff   handoffCmd   `cmd:"" help:"Move a held ticket to another pool, release it and leave a note."`
	Ready     readyCmd     `cmd:"" help:"List claimable tickets."`
	Edge      edgeCmd      `cmd:"" help:"Manage dependencies between tickets."`
	Label     labelCmd     `cmd:"" help:"Manage labels."`
	Session   sessionCmd   `cmd:"" help:"Manage sessions."`
	Run       runCmd       `cmd:"" help:"Start and inspect workflow runs."`
	Batch     batchCmd     `cmd:"" help:"Start ordered groups of runs."`
	Resource  resourceCmd  `cmd:"" help:"Provider-owned resource slots: add, remove, unhealthy, list."`
	Trigger   triggerCmd   `cmd:"" help:"Inspect ticket triggers (admin)."`
	Pool      poolCmd      `cmd:"" help:"Inspect and unquarantine pools (admin)."`
	Attention attentionCmd `cmd:"" help:"List what waits on a human, oldest first; empty when healthy (admin)."`
	Activity  activityCmd  `cmd:"" help:"Recent GitHub and Linear activity in the repos and teams jobshop works, newest first (admin or pool grant activity)."`
	Report    reportCmd    `cmd:"" help:"Report your ticket's state (progress, waiting, ready, blocked, failed, dropped), or reliability reports (admin)."`
	Answer    answerCmd    `cmd:"" help:"Answer a worker's question; the answer goes to the asking session (admin, or pool grant question-answer)."`
	Artifact  artifactCmd  `cmd:"" help:"Deliver reports for a human to read in Desk; list, show and ack them."`
	Runbook   runbookCmd   `cmd:"" help:"Run a docs/verify runbook's read-only steps (#635)."`
	Learn     learnCmd     `cmd:"" help:"Record a correction, failure or workaround for the learning loop, or list learnings."`
	Config    configCmd    `cmd:"" help:"Inspect the active config (admin)."`
	Memory    memoryCmd    `cmd:"" help:"Local memory files and skills under <root>/memory (#266, #592)."`
	Events    eventsCmd    `cmd:"" help:"Print the change stream as JSON lines (admin, for debugging)."`
	Identity  identityCmd  `cmd:"" help:"GitHub App and Linear identities: list, check, tokens and the git credential helper."`
	Linear    linearCmd    `cmd:"" help:"Read, comment on and move Linear issues as the identity for their team."`
	Recall    recallCmd    `cmd:"" help:"Search past comments, session journals and learnings. Run it on a failure and before asking a human."`
	Journal   journalCmd   `cmd:"" help:"Search every session's journal with LogsQL on VictoriaLogs (journal.victorialogs), and backfill it."`
	System    systemCmd    `cmd:"" help:"Controller status: supervisor pass timings (any session)."`
	Status    statusCmd    `cmd:"" help:"Work summary: targets, runs in flight, blocked tickets, PRs merged in the last 7 days, decisions waiting. Not jobshop system status, which prints supervisor pass timings (admin, or pool grant attention)."`
	Whoami    whoamiCmd    `cmd:"" help:"Show the caller's scope."`
	Version   versionCmd   `cmd:"" help:"Print version information."`
	Help      helpCmd      `cmd:"" help:"Show help for a command, from the same text as --help: jobshop help linear assign."`
	Docs      docsCmd      `cmd:"" help:"Print links to the docs for this binary (packs, readme, llm). Needs no root."`

	Automation automationCmd `cmd:"" help:"Inspect durable automation invocations and external-call traces (admin)."`
}

// Main parses args, runs the selected command and returns a process exit
// code. controller runs the controller for `jobshop serve`; nil makes that
// command fail, which suits callers that only use the client commands.
func Main(args []string, controller RunController) int {
	// acphost's isolation helpers re-exec this binary (acphost#157), and
	// so does the controller to start a detached session host (#904).
	host.MaybeChild(session.HostOptions("")...)
	if len(args) > 0 && args[0] == "gh" {
		// Before kong: gh's own flags must reach gh unparsed (#349).
		g := &Globals{Root: os.Getenv("JOBSHOP_ROOT"), Socket: os.Getenv("JOBSHOP_SOCKET")}
		return runGH(g, args[1:], os.Stdin, os.Stdout, os.Stderr)
	}
	var r root
	// kong calls Exit after --help; a no-op would fall through and run the
	// command, so record the code and stop before Run.
	exited := -1
	parser, err := newParser(&r, func(code int) { exited = code })
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	ctx, err := parser.Parse(args)
	if exited >= 0 {
		return exited
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 2
	}
	r.Controller = controller
	if err := ctx.Run(&r.Globals); err != nil {
		fmt.Fprintln(os.Stderr, "jobshop:", err)
		return exitCode(err)
	}
	return 0
}

// helpCmd prints the kong help of a command path, the same text as
// `<path> --help`, for agents that try `jobshop help <cmd>`.
type helpCmd struct {
	Command []string `arg:"" optional:"" help:"Command path, e.g. linear assign. Empty prints the command list."`
}

func (c helpCmd) Run() error {
	out, err := helpText(c.Command)
	if err != nil {
		return err
	}
	fmt.Print(out)
	return nil
}

type versionCmd struct {
	Server bool `help:"Print the running controller's version instead of this binary's. A session's own binary is fixed when it starts, so deploy checks use this (#180)."`
}

// versionFlag is --version (JOB-201). Like kong.VersionFlag it prints and
// exits before the rest is parsed, but prints what versionCmd does.
type versionFlag bool

func (versionFlag) BeforeReset(app *kong.Kong) error {
	if err := (versionCmd{}).Run(nil); err != nil {
		return err
	}
	app.Exit(0)
	return nil
}

func (c versionCmd) Run(g *Globals) error {
	if c.Server {
		var r rpc.VersionResult
		if err := g.call(rpc.MethodVersion, nil, &r); err != nil {
			return err
		}
		_, err := fmt.Fprintf(stdout, "jobshop %s (%s)\n", r.Version, r.Commit)
		return err
	}
	bi, _ := debug.ReadBuildInfo()
	v, cm := versionInfo(version, commit, bi)
	_, err := fmt.Fprintf(stdout, "jobshop %s (%s)\n", v, cm)
	return err
}

// versionInfo fills in version and commit from Go build info when -ldflags
// left the defaults, so plain `go build` / `go install` builds identify
// themselves. Values set with -ldflags (the Nix build) win.
func versionInfo(v, c string, bi *debug.BuildInfo) (string, string) {
	if bi == nil {
		return v, c
	}
	if v == "dev" && bi.Main.Version != "" && bi.Main.Version != "(devel)" {
		v = bi.Main.Version
	}
	if c == "unknown" {
		var rev string
		var dirty bool
		for _, s := range bi.Settings {
			switch s.Key {
			case "vcs.revision":
				rev = s.Value
			case "vcs.modified":
				dirty = s.Value == "true"
			}
		}
		if rev != "" {
			c = rev[:min(12, len(rev))]
			if dirty {
				c += "-dirty"
			}
		}
	}
	return v, c
}

type configResolveCmd struct {
	File    string   `help:"Config file. Default: the root's jobshop.yaml." type:"path"`
	Format  string   `help:"Output format." enum:"json,yaml" default:"json"`
	Replace []string `help:"OLD=NEW: read packs from a different checkout." placeholder:"OLD=NEW"`
}

func (c configResolveCmd) Run(g *Globals) error {
	file := c.File
	if file == "" {
		r, err := g.root()
		if err != nil {
			return err
		}
		file = r.Config()
	}
	rewrite, err := pathRewrite(c.Replace)
	if err != nil {
		return err
	}
	cfg, err := config.LoadFileWith(file, rewrite)
	if err != nil {
		return err
	}
	// Composition metadata is not part of runtime behavior.
	cfg.Pack = ""
	b, err := yaml.Marshal(cfg)
	if err != nil {
		return err
	}
	var resolved map[string]any
	if err := yaml.Unmarshal(b, &resolved); err != nil {
		return err
	}
	delete(resolved, "pack")
	if c.Format == "yaml" {
		b, err := yaml.Marshal(resolved)
		if err != nil {
			return err
		}
		_, err = stdout.Write(b)
		return err
	}
	if c.Format != "json" {
		return fmt.Errorf("unsupported config output format %q", c.Format)
	}
	encoder := json.NewEncoder(stdout)
	encoder.SetIndent("", "  ")
	return encoder.Encode(resolved)
}

type systemCmd struct {
	Status systemStatusCmd `cmd:"" help:"Print the controller's supervisor pass timings as JSON: last_tick, tick_seconds, steps (seconds per step), p95_seconds and samples over the last 60 passes. Any session or the admin socket may read it."`
}

type systemStatusCmd struct{}

func (systemStatusCmd) Run(g *Globals) error {
	return g.call(rpc.MethodSystemStatus, struct{}{}, nil)
}

// startTelemetry builds a long-running command's logger and tracer from
// the telemetry section of r's config. A missing config file exports
// nothing, so a command that does not otherwise need the config still runs.
// When only a pack fails, the last good config supplies the section.
func startTelemetry(ctx context.Context, r config.Root, name string, f LogFlags) (*telemetry.Process, error) {
	base, err := f.logger()
	if err != nil {
		return nil, err
	}
	var tc config.Telemetry
	if _, err := os.Stat(r.Config()); err == nil {
		// A failing pack does not change host settings such as telemetry, and
		// the controller serves the last good snapshot then (#227): do not
		// stop serve before it gets there (#1128). The pack error is dropped
		// here, the controller reports it.
		cfg, err := config.LoadOrLastGood(r)
		if cfg == nil {
			return nil, err
		}
		tc = cfg.Telemetry
	}
	bi, _ := debug.ReadBuildInfo()
	v, cm := versionInfo(version, commit, bi)
	// One resource for traces, logs and metrics (JOB-106).
	res, err := telemetry.NewResource(ctx, telemetry.Identity{
		Instance:   tc.Instance,
		Root:       r.Dir,
		Version:    v,
		Commit:     cm,
		Attributes: tc.ResourceAttrs(os.Getenv),
	})
	if err != nil {
		return nil, err
	}
	return telemetry.Start(ctx, name, telemetry.Export{
		TracesURL: tc.TracesURL(),
		LogsURL:   tc.LogsURL(),
		Headers:   tc.Headers(os.Getenv),
		Resource:  res,
	}, base.Handler())
}
