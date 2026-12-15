package cli

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	packpkg "github.com/gfx-labs/jobshop/pkg/pack"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/tooling/flaky"
	"github.com/gfx-labs/jobshop/pkg/tooling/notes"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// stdout is swapped by tests.
var stdout io.Writer = os.Stdout

// call connects to the right socket and runs one request, printing the
// result as JSON.
func (g *Globals) call(method string, params, out any) error {
	return g.callTimeout(30*time.Second, method, params, out)
}

// callTimeout is call with its own deadline, for slow methods such as
// journal.backfill.
func (g *Globals) callTimeout(timeout time.Duration, method string, params, out any) error {
	sock := g.Socket
	if sock == "" {
		r, err := g.root()
		if err != nil {
			return err
		}
		sock = r.AdminSocket()
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	// An agent's calls join its session's trace (set by the controller).
	ctx = telemetry.WithTraceParent(ctx, os.Getenv("JOBSHOP_TRACEPARENT"))
	c, err := rpc.Dial(ctx, sock)
	if err != nil {
		return err
	}
	defer func() { _ = c.Close() }()
	var res json.RawMessage
	if err := c.Call(ctx, method, params, &res); err != nil {
		return err
	}
	if out != nil {
		return json.Unmarshal(res, out)
	}
	return printJSON(res)
}

func printJSON(raw json.RawMessage) error {
	var body bytes.Buffer
	if err := json.Indent(&body, raw, "", "  "); err != nil {
		return err
	}
	body.WriteByte('\n')
	_, err := body.WriteTo(stdout)
	return err
}

// exitCode maps errors to stable exit codes so agents can branch on them.
func exitCode(err error) int {
	switch {
	case errors.Is(err, domain.ErrNoWork):
		return 3
	case errors.Is(err, domain.ErrNotHolder):
		return 4
	case errors.Is(err, domain.ErrNotFound):
		return 5
	case errors.Is(err, domain.ErrConflict):
		return 6
	}
	return 1
}

type initCmd struct {
	Dir     string `arg:"" optional:"" default:"." help:"Directory to make a Jobshop root." type:"path"`
	Project string `help:"First project name." default:"js"`
}

func (c initCmd) Run() error {
	if err := os.MkdirAll(c.Dir, 0o700); err != nil {
		return err
	}
	r := config.Root{Dir: c.Dir}
	body := fmt.Sprintf("default_project: %q\nprojects: {%q: {}}\n", c.Project, c.Project)
	if _, err := config.Parse([]byte(body)); err != nil {
		return err
	}
	f, err := os.OpenFile(r.Config(), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, writeErr := fmt.Fprintf(f, "pack: %s\n", packpkg.FileName)
	closeErr := f.Close()
	if err := errors.Join(writeErr, closeErr); err != nil {
		_ = os.Remove(r.Config())
		return err
	}
	pack := filepath.Join(c.Dir, packpkg.FileName)
	f, err = os.OpenFile(pack, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		_ = os.Remove(r.Config())
		return err
	}
	_, writeErr = f.WriteString("package jobshop\n\n" + body)
	closeErr = f.Close()
	if err := errors.Join(writeErr, closeErr); err != nil {
		_ = os.Remove(pack)
		_ = os.Remove(r.Config())
		return err
	}
	fmt.Fprintln(os.Stderr, "created", r.Config(), "and", pack)
	fmt.Fprint(os.Stderr, initHint(c.Dir))
	return nil
}

type serveCmd struct {
	LogFlags
	Tick time.Duration `help:"Lease sweep interval." default:"30s"`
}

func (c serveCmd) Run(g *Globals) error {
	r, err := g.root()
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	// Telemetry is read once: changing the export needs a restart.
	tel, err := startTelemetry(ctx, r, "serve", c.LogFlags)
	if err != nil {
		return err
	}
	defer func() { _ = tel.Shutdown(context.WithoutCancel(ctx)) }()
	log := tel.Log
	// SIGHUP reloads the config, like `jobshop reload`.
	hup := make(chan os.Signal, 1)
	signal.Notify(hup, syscall.SIGHUP)
	defer signal.Stop(hup)
	reload := make(chan struct{}, 1)
	go func() {
		for {
			select {
			case <-hup:
				select {
				case reload <- struct{}{}:
				default: // one already pending reads the latest file
				}
			case <-ctx.Done():
				return
			}
		}
	}()
	if g.Controller == nil {
		return errors.New("serve: this binary has no controller linked in")
	}
	bi, _ := debug.ReadBuildInfo()
	v, cm := versionInfo(version, commit, bi)
	return g.Controller(ctx, r, ServeOptions{Tick: c.Tick, Log: log, Telemetry: tel, Reload: reload, Version: v, Commit: cm})
}

type reloadCmd struct {
	// A reload waits for the running supervisor pass and preflights every
	// isolated pool; on a large config that passed 30s while the reload
	// still applied, failing the sync unit (JOB-102).
	Timeout time.Duration `default:"5m" help:"How long to wait for the reload to finish."`
}

func (c reloadCmd) Run(g *Globals) error {
	return g.callTimeout(c.Timeout, rpc.MethodReload, struct{}{}, nil)
}

type drainCmd struct {
	Pool string `help:"Drain only this pool (default: every pool and session)."`
}

func (c drainCmd) Run(g *Globals) error {
	return g.call(rpc.MethodDrain, rpc.DrainParams{Pool: c.Pool}, nil)
}

type undrainCmd struct {
	Pool string `help:"Undrain only this pool (default: clear every drain)."`
}

func (c undrainCmd) Run(g *Globals) error {
	return g.call(rpc.MethodDrain, rpc.DrainParams{Pool: c.Pool, Undrain: true}, nil)
}

type sendCmd struct {
	To        string `arg:"" help:"Session id, session key, or pool:<name>."`
	Text      string `arg:"" help:"Message text. Use - to read stdin."`
	Interrupt bool   `help:"Cancel the recipient's running turn and deliver now."`
	Project   string `help:"Project (admin only; sessions use their own)."`
	// Key with pool:<name> sends by pool and key (session.send), starting
	// the chat pool's session for the key, e.g. improve:<slug> (#249).
	Key string `help:"With pool:<chat pool>: the session key; starts the session if none is open (admin)."`
}

func (c sendCmd) Run(g *Globals) error {
	text, err := readBody(c.Text)
	if err != nil {
		return err
	}
	if c.Key != "" {
		pool, ok := strings.CutPrefix(c.To, "pool:")
		if !ok {
			return errors.New("--key needs pool:<name> as the recipient")
		}
		var res rpc.SessionSendResult
		if err := g.call(rpc.MethodSessionSend, rpc.SessionSendParams{Pool: pool, Key: c.Key, Text: text, Interrupt: c.Interrupt}, &res); err != nil {
			return err
		}
		fmt.Println(res.Session)
		return nil
	}
	fields, err := json.Marshal(domain.MessageFields{To: c.To, Interrupt: c.Interrupt})
	if err != nil {
		return err
	}
	title, body, _ := strings.Cut(text, "\n")
	return g.call(rpc.MethodTicketCreate, rpc.CreateParams{
		Project: c.Project, Kind: domain.KindMessage, Title: title, Body: body, Fields: fields,
	}, nil)
}

type shutdownCmd struct {
	All  bool          `help:"Also end every session (stops agents and hosts)."`
	Wait time.Duration `default:"2m" help:"How long to wait for the controller to exit."`
}

func (c shutdownCmd) Run(g *Globals) error {
	if err := g.call(rpc.MethodShutdown, rpc.ShutdownParams{All: c.All}, &struct{}{}); err != nil {
		return err
	}
	r, err := g.root()
	if err != nil {
		return nil // talked to an explicit socket; nothing to wait on
	}
	deadline := time.Now().Add(c.Wait)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(r.AdminSocket()); errors.Is(err, os.ErrNotExist) {
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("controller still running after %s", c.Wait)
}

type triggerCmd struct {
	List triggerListCmd `cmd:"" help:"Show each trigger: whether it holds now, last fired, open ticket, next cron time."`
}

type configCmd struct {
	Show    configShowCmd    `cmd:"" help:"Print the merged config the controller runs with, and which pack or file set each agent, pool and trigger."`
	Check   configCheckCmd   `cmd:"" help:"Load and validate a config file with its packs, without a controller. Exit 1 on error."`
	Resolve configResolveCmd `cmd:"" help:"Print normalized resolved configuration for migration comparison, without a controller."`
}

type configShowCmd struct{}

func (configShowCmd) Run(g *Globals) error { return g.call(rpc.MethodConfigShow, nil, nil) }

// configCheckCmd is what self-deploy runs from the new build before it
// switches (#261): a pack var the host config no longer satisfies fails
// here instead of after the switch.
type configCheckCmd struct {
	File    string   `help:"Config file. Default: the root's jobshop.yaml." type:"path"`
	Replace []string `help:"OLD=NEW: read packs whose path starts with OLD from NEW instead, e.g. the new commit's checkout." placeholder:"OLD=NEW"`
}

func (c configCheckCmd) Run(g *Globals) error {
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
	for _, w := range cfg.Warnings {
		fmt.Fprintln(os.Stderr, "warning:", w)
	}
	fmt.Printf("ok: %d pools, %d agents, %d triggers, %d workflows\n", len(cfg.Pools), len(cfg.Agents), len(cfg.Triggers), len(cfg.Workflows))
	return nil
}

// pathRewrite builds a prefix rewrite from OLD=NEW pairs.
func pathRewrite(pairs []string) (func(string) string, error) {
	type rep struct{ old, new string }
	reps := make([]rep, 0, len(pairs))
	for _, p := range pairs {
		o, n, ok := strings.Cut(p, "=")
		if !ok || o == "" || n == "" {
			return nil, fmt.Errorf("--replace %q: want OLD=NEW", p)
		}
		reps = append(reps, rep{filepath.Clean(o), filepath.Clean(n)})
	}
	return func(path string) string {
		c := filepath.Clean(path)
		for _, r := range reps {
			if c == r.old {
				return r.new
			}
			if rest, ok := strings.CutPrefix(c, r.old+string(filepath.Separator)); ok {
				return filepath.Join(r.new, rest)
			}
		}
		return path
	}, nil
}

type poolCmd struct {
	List         poolListCmd         `cmd:"" help:"Show each pool's labels, min, max, desired, open, working, idle and cordoned sessions, plus quarantined and paused pools. --label filters."`
	Show         poolShowCmd         `cmd:"" help:"Show a pool's labels and, with --sandbox, its merged sandbox and isolation with the level that set each entry: defaults, label rule, agent, pool or a profile."`
	Scale        poolScaleCmd        `cmd:"" help:"Set a pool's desired session count, or 'auto' to follow ready work again. Persisted (admin or pool-scale grant)."`
	Unquarantine poolUnquarantineCmd `cmd:"" help:"Let a quarantined or paused pool start sessions again."`
}

type poolShowCmd struct {
	Pool    string `arg:"" help:"Pool name."`
	Sandbox bool   `help:"Print the merged sandbox and isolation with the source of each entry."`
	JSON    bool   `name:"json" help:"Print the result as JSON."`
}

func (c poolShowCmd) Run(g *Globals) error {
	p := rpc.PoolShowParams{Pool: c.Pool}
	if c.JSON {
		return g.call(rpc.MethodPoolShow, p, nil)
	}
	var res rpc.PoolShowResult
	if err := g.call(rpc.MethodPoolShow, p, &res); err != nil {
		return err
	}
	fmt.Printf("pool %s: agent %s, project %s, labels %s\n", res.Pool, res.Agent, cmp.Or(res.Project, "-"), cmp.Or(strings.Join(res.Labels, " "), "-"))
	if !c.Sandbox {
		return nil
	}
	for _, sec := range []struct {
		name    string
		entries []config.MergedEntry
	}{{"sandbox", res.Sandbox}, {"isolation", res.Isolation}} {
		if len(sec.entries) == 0 {
			fmt.Printf("%s: none\n", sec.name)
			continue
		}
		fmt.Printf("%s:\n", sec.name)
		for _, e := range sec.entries {
			fmt.Printf("  %-22s %-40s %s\n", e.Field, e.Value, e.Source)
		}
	}
	return nil
}

type poolScaleCmd struct {
	Pool   string `arg:"" help:"Pool name."`
	Target string `arg:"" help:"Session count, or auto."`
}

func (c poolScaleCmd) Run(g *Globals) error {
	p := rpc.PoolScaleParams{Pool: c.Pool}
	if c.Target == "auto" {
		p.Auto = true
	} else {
		n, err := strconv.Atoi(c.Target)
		if err != nil || n < 0 {
			return fmt.Errorf("target %q: want a count >= 0 or auto", c.Target)
		}
		p.Target = &n
	}
	return g.call(rpc.MethodPoolScale, p, nil)
}

type poolListCmd struct {
	Label []string `short:"l" help:"Only pools with this label: a label, or k=v for k:v. Repeat to require several."`
}

func (c poolListCmd) Run(g *Globals) error {
	return g.call(rpc.MethodPoolList, rpc.PoolListParams(c), nil)
}

type poolUnquarantineCmd struct {
	Pool string `arg:"" help:"Pool name."`
}

func (c poolUnquarantineCmd) Run(g *Globals) error {
	return g.call(rpc.MethodPoolUnquarantine, rpc.PoolParams(c), nil)
}

type triggerListCmd struct{}

func (triggerListCmd) Run(g *Globals) error { return g.call(rpc.MethodTriggerList, nil, nil) }

type recallCmd struct {
	Query   []string `arg:"" help:"Words to search for."`
	Limit   int      `short:"n" help:"Most hits to return (default 10)."`
	Scope   string   `enum:",comment,journal,learning" default:"" help:"Only one source kind: comment, journal or learning."`
	Ticket  string   `short:"t" help:"Only hits on this ticket."`
	Project string   `help:"Project (admin only; sessions search their own)."`
}

func (c recallCmd) Run(g *Globals) error {
	return g.call(rpc.MethodRecall, rpc.RecallParams{
		Query: strings.Join(c.Query, " "), Limit: c.Limit, Kind: c.Scope, TicketID: c.Ticket, Project: c.Project,
	}, nil)
}

type whoamiCmd struct{}

func (whoamiCmd) Run(g *Globals) error { return g.call(rpc.MethodWhoami, nil, nil) }

type reportCmd struct {
	Incidents  reportIncidentsCmd  `cmd:"" help:"Group controller WARN/ERROR lines, crashed or stuck sessions and failed run steps."`
	CIFailures reportCIFailuresCmd `cmd:"" name:"ci-failures" help:"Group failing tests from the failed-tests artifact of recent failed CI runs, with flaky/broken counts, and list failed jobs and runs that passed on rerun, on master and PR branches (runs gh)."`
	Notes      reportNotesCmd      `cmd:"" help:"List 'Not done' and 'Not built' lines in docs/notes, marking those a later line of the note probably resolved (reads files only)."`

	// Worker reports on the held ticket (#186).
	Progress reportProgressCmd `cmd:"" help:"Report progress on your ticket."`
	Waiting  reportWaitingCmd  `cmd:"" help:"Report waiting (on a question, a time, another change)."`
	Ready    reportReadyCmd    `cmd:"" help:"Report the work ready for the next step."`
	Blocked  reportBlockedCmd  `cmd:"" help:"Report blocked; labels the ticket blocked for triage."`
	Failed   reportFailedCmd   `cmd:"" help:"Report failure and why (then close -r failed)."`
	Dropped  reportDroppedCmd  `cmd:"" help:"Report the work dropped and why (then close)."`
}

type reportIncidentsCmd struct {
	Since time.Duration `default:"24h" help:"How far back to look. Log lines go back to the controller start at most."`
}

func (c reportIncidentsCmd) Run(g *Globals) error {
	return g.call(rpc.MethodReportIncidents, rpc.IncidentsParams(c), nil)
}

type reportCIFailuresCmd struct {
	Repo     string `required:"" help:"GitHub repo, owner/name."`
	Branch   string `default:"master" help:"Branch whose runs to read."`
	Workflow string `default:"ci" help:"Workflow name or file; empty for all."`
	Limit    int    `default:"5" help:"How many recent failed runs to read."`
	// RerunLimit scans recent completed runs of every branch for attempt > 1.
	RerunLimit int `default:"5" help:"How many recent completed runs, any branch, to scan for reruns."`
}

// Run reads GitHub directly with gh, not through the controller: it is a
// read, and the session's gh already carries the repo token (JOB-13).
func (c reportCIFailuresCmd) Run() error {
	rep, err := flaky.GH{Repo: c.Repo, Branch: c.Branch, Workflow: c.Workflow, RerunLimit: c.RerunLimit}.Report(context.Background(), c.Limit)
	if err != nil {
		return err
	}
	return printOut(rep)
}

type attentionCmd struct{}

type reportNotesCmd struct {
	Dir  string `default:"docs/notes" help:"Notes directory."`
	JSON bool   `name:"json" help:"Print the report as JSON."`
}

// Run reads the notes directory directly: no controller, network or store.
func (c reportNotesCmd) Run() error {
	rep, err := notes.Scan(c.Dir)
	if err != nil {
		return err
	}
	if c.JSON {
		return printOut(rep)
	}
	return rep.Text(stdout)
}

func (attentionCmd) Run(g *Globals) error { return g.call(rpc.MethodAttention, nil, nil) }

type activityCmd struct {
	Since  time.Duration `help:"Only items newer than this, e.g. 1h."`
	Source string        `enum:",github,linear" default:"" help:"github or linear."`
	Repo   string        `help:"owner/name, or a Linear team key."`
	Kind   string        `help:"push, pr, merge, review, review_comment, comment, issue, branch, release, ci, state, assignee."`
	Actor  string        `help:"Login or Linear name."`
	Bots   string        `enum:",all,humans,bots" default:"" help:"humans, bots or all (default)."`
	Ticket string        `short:"t" help:"Only items linked to this run or ticket."`
	Limit  int           `default:"50" help:"Most items to print, newest first."`
}

func (c activityCmd) Run(g *Globals) error {
	return g.call(rpc.MethodActivityList, rpc.ActivityListParams(c), nil)
}

type guardCmd struct {
	Action string `arg:"" help:"Action about to happen: push, pr-create, merge, comment, message, or any name a hook knows."`
	Target string `help:"What it acts on, such as a PR url or branch."`
	Detail string `help:"Free text for the hook, such as the message body."`
}

// Run prints the answer and exits 0 only on allow, so an agent can write
// `jobshop guard push --target x && git push`.
func (c guardCmd) Run(g *Globals) error {
	var r rpc.GuardResult
	if err := g.call(rpc.MethodGuard, rpc.GuardParams{Action: c.Action, Target: c.Target, Detail: c.Detail}, &r); err != nil {
		return err
	}
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	if err := printJSON(b); err != nil {
		return err
	}
	if r.Decision != domain.GuardAllow {
		return fmt.Errorf("guard %s: %s: %s", c.Action, r.Decision, r.Reason)
	}
	return nil
}

type subscribeCmd struct {
	Thread string `arg:"" help:"owner/name#<n>, or an issue or pull request URL."`
	PR     bool   `help:"The thread is a pull request (also read reviews). Implied by a /pull/ URL."`
	ID     string `short:"t" name:"ticket" help:"Ticket id (default: the session's current ticket)."`
}

func (c subscribeCmd) Run(g *Globals) error {
	repo, n, pr, err := parseThread(c.Thread)
	if err != nil {
		return err
	}
	return g.call(rpc.MethodSubscribe, rpc.SubscribeParams{ID: c.ID, Repo: repo, Number: n, PR: pr || c.PR}, nil)
}

// parseThread reads owner/name#n or a github.com issue or pull URL.
func parseThread(s string) (repo string, n int, pr bool, err error) {
	s = strings.TrimSpace(s)
	if rest, ok := strings.CutPrefix(s, "https://github.com/"); ok {
		parts := strings.Split(strings.Trim(rest, "/"), "/")
		if len(parts) >= 4 && (parts[2] == "issues" || parts[2] == "pull") {
			n, err = strconv.Atoi(parts[3])
			if err == nil && n > 0 {
				return parts[0] + "/" + parts[1], n, parts[2] == "pull", nil
			}
		}
		return "", 0, false, fmt.Errorf("not an issue or pull request URL: %s", s)
	}
	repo, num, ok := strings.Cut(s, "#")
	if n, err = strconv.Atoi(num); !ok || err != nil || n <= 0 || !strings.Contains(repo, "/") {
		return "", 0, false, fmt.Errorf("thread must be owner/name#<n> or a URL: %s", s)
	}
	return repo, n, false, nil
}
