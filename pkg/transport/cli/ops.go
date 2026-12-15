package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/storage/store/postgres"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storemigrate"
	"github.com/gfx-labs/jobshop/pkg/tooling/runbook"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

type statusCmd struct {
	JSON bool `name:"json" help:"Print the status.summary result as JSON, the same body as Desk's GET /api/status."`
}

// Run prints the summary. It is not `jobshop system status`, which prints
// the controller's supervisor pass timings.
func (c statusCmd) Run(g *Globals) error {
	if c.JSON {
		return g.call(rpc.MethodStatusSummary, struct{}{}, nil)
	}
	var s rpc.StatusSummary
	if err := g.call(rpc.MethodStatusSummary, struct{}{}, &s); err != nil {
		return err
	}
	return writeStatus(stdout, s)
}

// writeStatus prints counts per section, then one line per item with its
// age at s.At. A section that could not be read says why, never 0.
func writeStatus(w io.Writer, s rpc.StatusSummary) error {
	var b strings.Builder
	p := func(format string, args ...any) { fmt.Fprintf(&b, format+"\n", args...) }
	age := func(t time.Time) string { return statusAge(s.At.Sub(t)) }

	p("status at %s", s.At.UTC().Format(time.RFC3339))

	switch {
	case !s.Targets.Available:
		p("targets: unavailable: %s", s.Targets.Reason)
	default:
		p("targets: %d", len(s.Targets.Items))
		for _, t := range s.Targets.Items {
			line := fmt.Sprintf("  %s %s", t.Ref, t.Title)
			if t.HasChecklist {
				line += fmt.Sprintf(" (%d/%d done)", t.Checked, t.Checked+t.Unchecked)
			}
			p("%s", line)
		}
	}

	switch {
	case !s.InFlight.Available:
		p("in flight: unavailable: %s", s.InFlight.Reason)
	default:
		p("in flight: %d runs", s.InFlight.Runs)
		for _, wf := range s.InFlight.Workflows {
			for _, r := range wf.Runs {
				line := fmt.Sprintf("  %s %s %s %s: %s (%s)", wf.Workflow, r.ID, r.State, orDash(r.Ref), r.Title, age(r.Since))
				for _, st := range r.Steps {
					line += fmt.Sprintf(" [%s %s", st.Name, st.Status)
					if st.Holder != "" {
						line += " " + st.Holder
					}
					if st.Wait != "" {
						line += " waiting: " + st.Wait
					}
					line += "]"
				}
				p("%s", line)
			}
		}
	}

	switch {
	case !s.Blocked.Available:
		p("blocked: unavailable: %s", s.Blocked.Reason)
	default:
		p("blocked: %d", len(s.Blocked.Items))
		for _, it := range s.Blocked.Items {
			line := fmt.Sprintf("  %s %s (%s)", it.ID, it.Title, age(it.Since))
			if it.Note != "" {
				line += ": " + it.Note
			}
			p("%s", line)
		}
	}

	switch {
	case !s.Merged.Available:
		p("merged: unavailable: %s", s.Merged.Reason)
	default:
		p("merged in the last %d days: %d PRs", rpc.StatusMergedDays, s.Merged.Count)
		for _, pr := range s.Merged.PRs {
			line := fmt.Sprintf("  %s#%d %s (%s)", pr.Repo, pr.Number, pr.URL, age(pr.At))
			if pr.Ref != "" {
				line += " for " + pr.Ref
			}
			p("%s", line)
		}
	}

	// Done runs with no merge evidence: finished is not merged.
	switch {
	case !s.CompletedRuns.Available:
		p("completed_runs: unavailable: %s", s.CompletedRuns.Reason)
	default:
		p("completed_runs (no merge evidence) in the last %d days: %d", rpc.StatusMergedDays, s.CompletedRuns.Count)
		for _, r := range s.CompletedRuns.Runs {
			p("  %s %s %s: %s (%s)", r.Workflow, r.ID, orDash(r.Ref), r.Title, age(r.At))
		}
	}

	switch {
	case !s.Decisions.Available:
		p("decisions: unavailable: %s", s.Decisions.Reason)
	default:
		p("decisions: %d", len(s.Decisions.Items))
		for _, d := range s.Decisions.Items {
			p("  %s %s: %s (%s)", d.Item.Kind, d.Item.ID, d.Item.Title, statusAge(time.Duration(d.AgeSeconds)*time.Second))
		}
	}

	_, err := io.WriteString(w, b.String())
	return err
}

// statusAge is a duration rounded to its largest unit: 5m, 3h, 2d.
func statusAge(d time.Duration) string {
	switch {
	case d < time.Minute:
		return "<1m"
	case d < time.Hour:
		return fmt.Sprintf("%dm", int(d/time.Minute))
	case d < 48*time.Hour:
		return fmt.Sprintf("%dh", int(d/time.Hour))
	default:
		return fmt.Sprintf("%dd", int(d/(24*time.Hour)))
	}
}

// resourceCmd is the provider side of resource slots (#407): a provider
// command or service calls these on the admin socket.
type resourceCmd struct {
	Add       resourceAddCmd       `cmd:"" help:"Add a ready slot to a provider resource, or update its env (admin or pool grant)."`
	Remove    resourceRemoveCmd    `cmd:"" help:"Remove a slot; a held slot goes when its claim ends (admin or pool grant)."`
	Unhealthy resourceUnhealthyCmd `cmd:"" help:"Mark a slot gone; its claim is requeued without counting a failure (admin or pool grant)."`
	List      resourceListCmd      `cmd:"" help:"List slots and resource occupancy (admin or pool grant)."`
}

type resourceAddCmd struct {
	Resource string            `arg:"" help:"Resource name."`
	ID       string            `arg:"" help:"Slot id."`
	Env      map[string]string `help:"Env the claim gets, k=v (repeatable)."`
}

func (c resourceAddCmd) Run(g *Globals) error {
	return g.call(rpc.MethodResourceAdd, rpc.SlotParams{Resource: c.Resource, Slot: c.ID, Env: c.Env}, nil)
}

type resourceRemoveCmd struct {
	Resource string `arg:"" help:"Resource name."`
	ID       string `arg:"" help:"Slot id."`
}

func (c resourceRemoveCmd) Run(g *Globals) error {
	return g.call(rpc.MethodResourceRemove, rpc.SlotParams{Resource: c.Resource, Slot: c.ID}, nil)
}

type resourceUnhealthyCmd struct {
	Resource string `arg:"" help:"Resource name."`
	ID       string `arg:"" help:"Slot id."`
	Reason   string `short:"r" help:"Why, for the requeued ticket's comment."`
}

func (c resourceUnhealthyCmd) Run(g *Globals) error {
	return g.call(rpc.MethodResourceUnhealthy, rpc.SlotParams{Resource: c.Resource, Slot: c.ID, Reason: c.Reason}, nil)
}

type resourceListCmd struct{}

func (resourceListCmd) Run(g *Globals) error {
	return g.call(rpc.MethodResourceList, nil, nil)
}

type automationCmd struct {
	List automationListCmd `cmd:"" help:"List durable hook invocations, newest first (admin)."`
	Show automationShowCmd `cmd:"" help:"Show a hook invocation, attempts and ordered external-call evidence (admin)."`
}

type automationListCmd struct {
	RunID   string `name:"run" help:"Filter by workflow run ticket ID."`
	Trigger string `help:"Filter by trigger name."`
	State   string `help:"Filter by invocation state."`
	Limit   int    `help:"Maximum invocations to return." default:"50"`
}

func (c automationListCmd) Run(g *Globals) error {
	return g.call(rpc.MethodAutomationList, rpc.AutomationListParams{
		Run: c.RunID, Trigger: c.Trigger, State: c.State, Limit: c.Limit,
	}, nil)
}

type automationShowCmd struct {
	ID string `arg:"" help:"Durable hook invocation ID."`
}

func (c automationShowCmd) Run(g *Globals) error {
	return g.call(rpc.MethodAutomationShow, rpc.IDParams(c), nil)
}

// unpushedCommits lists commits on the current branch of the git work
// tree at dir that no remote branch has (JOB-70). A session that
// releases its ticket can be ended and its worktree removed, so a commit
// only it has is easy to lose. Nil outside a work tree, on a detached
// HEAD, or when git is missing: the check is advice, not a gate on
// non-git work.
func unpushedCommits(dir string) []string {
	git := func(args ...string) (string, error) {
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		out, err := cmd.Output()
		return strings.TrimSpace(string(out)), err
	}
	if b, err := git("symbolic-ref", "-q", "--short", "HEAD"); err != nil || b == "" {
		return nil
	}
	out, err := git("log", "--format=%h %s", "HEAD", "--not", "--remotes")
	if err != nil || out == "" {
		return nil
	}
	return strings.Split(out, "\n")
}

// checkPushed refuses a release or handoff from a work tree with
// unpushed commits unless force is set.
func checkPushed(dir, verb string, force bool) error {
	if force {
		return nil
	}
	c := unpushedCommits(dir)
	if len(c) == 0 {
		return nil
	}
	if len(c) > 5 {
		c = append(c[:5], fmt.Sprintf("... and %d more", len(c)-5))
	}
	return fmt.Errorf("%s: the current branch has commits no remote has:\n  %s\npush them first (a released session may end and remove this worktree), or pass --force",
		verb, strings.Join(c, "\n  "))
}

// runbookCmd is `jobshop runbook` (#635). It runs locally: it reads a
// docs/verify file and never talks to the controller.
type runbookCmd struct {
	Run runbookRunCmd `cmd:"" help:"Run a runbook's read-only steps (fenced blocks tagged readonly) and print the results."`
}

type runbookRunCmd struct {
	File    string        `arg:"" help:"Runbook markdown file, e.g. docs/verify/desk.md."`
	Dir     string        `help:"Working directory for the steps (default: the cwd)."`
	Timeout time.Duration `default:"2m" help:"Timeout per step."`
	JSON    bool          `name:"json" help:"Print the report as JSON instead of markdown."`
}

func (c runbookRunCmd) Run(_ *Globals) error {
	src, err := os.ReadFile(c.File)
	if err != nil {
		return err
	}
	rep := runbook.Run(context.Background(), filepath.ToSlash(c.File), runbook.Parse(src),
		runbook.Options{Dir: c.Dir, Timeout: c.Timeout})
	if c.JSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(rep); err != nil {
			return err
		}
	} else {
		fmt.Print(rep.Markdown())
	}
	if !rep.OK() {
		return fmt.Errorf("runbook %s: a read-only step failed", c.File)
	}
	return nil
}

// adminCmd holds offline maintenance that runs without a controller.
type adminCmd struct {
	Store adminStoreCmd `cmd:"" help:"Ticket store maintenance."`
}

type adminStoreCmd struct {
	Migrate storeMigrateCmd `cmd:"" help:"Copy a SQLite store into Postgres (#632). The controller must be stopped."`
}

// storeMigrateCmd opens the databases itself: it runs while the
// controller is stopped, so there is no controller to go through. It
// takes the controller lock so a running controller makes it fail.
type storeMigrateCmd struct {
	From    string `help:"Source store, sqlite:<path>. Default: the root's jobshop.db." placeholder:"sqlite:PATH"`
	To      string `help:"Target driver." enum:"postgres" default:"postgres"`
	DSNFile string `name:"dsn-file" help:"File holding the Postgres DSN (URL or key=value). Default: the root config's store.dsn_file." type:"path"`
	Force   bool   `help:"Replace the target's rows instead of refusing a non-empty target."`
}

func (c storeMigrateCmd) Run(g *Globals) error {
	r, err := g.root()
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	src := r.DB()
	if c.From != "" {
		p, ok := strings.CutPrefix(c.From, "sqlite:")
		if !ok || p == "" {
			return fmt.Errorf("--from %q: want sqlite:<path>", c.From)
		}
		src = r.Path(p)
	}
	if _, err := os.Stat(src); err != nil {
		return fmt.Errorf("source: %w", err)
	}
	sc := config.Store{Driver: config.StorePostgres, DSNFile: config.SecretPath(c.DSNFile)}
	if c.DSNFile == "" {
		cfg, err := config.Load(r)
		if err != nil {
			return fmt.Errorf("no --dsn-file and the config does not load: %w", err)
		}
		if cfg.Store.DSNFile.IsZero() {
			return errors.New("no --dsn-file and the config has no store.dsn_file")
		}
		sc.DSNFile = cfg.Store.DSNFile
	}
	dsn, err := sc.DSN(ctx, r.Dir)
	if err != nil {
		return err
	}

	unlock, err := lockController(r.Lock())
	if err != nil {
		return err
	}
	defer unlock()

	from, err := sqlite.Open(ctx, src, sqlite.Options{})
	if err != nil {
		return fmt.Errorf("open %s: %w", src, err)
	}
	defer func() { _ = from.Close() }()
	to, err := postgres.Open(ctx, dsn, postgres.Options{})
	if err != nil {
		return err
	}
	defer func() { _ = to.Close() }()
	res, err := storemigrate.Copy(ctx, from.DB(), to.DB(), storemigrate.Options{Force: c.Force})
	if err != nil {
		return err
	}
	for _, t := range storemigrate.Tables {
		fmt.Printf("%-20s %d\n", t, res[t])
	}
	fmt.Println("ok: row counts match. Set store.driver: postgres and start the controller.")
	return nil
}

// lockController takes the controller lock without blocking, as the
// controller does at start, so a migrate and a controller never run at
// once.
func lockController(path string) (func(), error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, unix.EWOULDBLOCK) {
			return nil, fmt.Errorf("a controller holds %s: stop it first", path)
		}
		return nil, err
	}
	return func() {
		_ = unix.Flock(int(f.Fd()), unix.LOCK_UN)
		_ = f.Close()
	}, nil
}
