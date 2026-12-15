package cli

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// reportArgs are the flags of every `jobshop report <state>` (#186).
type reportArgs struct {
	Note     string `arg:"" optional:"" help:"Short note: what is done, what you wait for, why it is blocked or dropped."`
	Question string `short:"q" help:"Ask a human. Files a needs-human question; the answer is sent to this session. Needs --context; offer --option when there are concrete alternatives."`
	// Context and options make a question answerable without opening the
	// ticket (JOB-101).
	Context     string   `help:"Markdown context for -q, required with it (- reads stdin): what you were doing, what you found, why you cannot decide alone, and what happens under each answer. At least two lines. The controller adds links and recent comments."`
	Option      []string `sep:"none" placeholder:"TITLE|DESCRIPTION" help:"A suggested answer for -q, repeatable (at most 5): a short title, then | and what choosing it does. Desk shows each as a button; the human may still answer freely."`
	OptionsJSON string   `name:"options-json" placeholder:"JSON" help:"Options for -q as JSON (- reads stdin): [{\"title\":...,\"description\":...,\"recommended\":true}]. For long text; not with --option."`
	Recommend   int      `placeholder:"N" help:"Mark option N (1-based) as your recommendation."`
	ID          string   `short:"t" name:"ticket" help:"Ticket id (default: the session's current ticket)."`
}

// minContextLines is how many non-empty lines a question's context needs:
// one line is a restated question, not context.
const minContextLines = 2

func (a reportArgs) send(g *Globals, state, until string, wait bool) error {
	p := rpc.ReportParams{ID: a.ID, State: state, Note: a.Note, Question: a.Question, Wait: wait}
	if err := a.question(&p); err != nil {
		return err
	}
	if until != "" {
		t, err := parseUntil(until, time.Now())
		if err != nil {
			return err
		}
		p.Until = &t
	}
	return g.call(rpc.MethodReport, p, nil)
}

// question fills the context and options of p, checking them.
func (a reportArgs) question(p *rpc.ReportParams) error {
	if a.Context == "-" && a.OptionsJSON == "-" {
		return errors.New("--context and --options-json cannot both read stdin")
	}
	if strings.TrimSpace(a.Question) == "" {
		if a.Context != "" || len(a.Option) > 0 || a.OptionsJSON != "" || a.Recommend != 0 {
			return errors.New("--context, --option, --options-json and --recommend go with -q")
		}
		return nil
	}
	ctx, err := readBody(a.Context)
	if err != nil {
		return err
	}
	if n := contextLines(ctx); n < minContextLines {
		return fmt.Errorf("-q needs --context with at least %d lines (got %d): what you were doing, what you found, why you cannot decide alone, and what happens under each answer", minContextLines, n)
	}
	p.Context = ctx
	if p.Options, err = a.options(); err != nil {
		return err
	}
	if a.Recommend != 0 {
		if a.Recommend < 1 || a.Recommend > len(p.Options) {
			return fmt.Errorf("--recommend %d: there are %d options", a.Recommend, len(p.Options))
		}
		p.Options[a.Recommend-1].Recommended = true
	}
	return nil
}

func (a reportArgs) options() ([]domain.QuestionOption, error) {
	if a.OptionsJSON != "" && len(a.Option) > 0 {
		return nil, errors.New("use --option or --options-json, not both")
	}
	var out []domain.QuestionOption
	if a.OptionsJSON != "" {
		b, err := readBody(a.OptionsJSON)
		if err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(b), &out); err != nil {
			return nil, fmt.Errorf("--options-json: %w", err)
		}
	}
	for _, o := range a.Option {
		title, desc, _ := strings.Cut(o, "|")
		out = append(out, domain.QuestionOption{Title: strings.TrimSpace(title), Description: strings.TrimSpace(desc)})
	}
	if len(out) > domain.MaxQuestionOptions {
		return nil, fmt.Errorf("at most %d options, got %d", domain.MaxQuestionOptions, len(out))
	}
	for i, o := range out {
		if strings.TrimSpace(o.Title) == "" {
			return nil, fmt.Errorf("option %d has no title", i+1)
		}
	}
	return out, nil
}

func contextLines(s string) int {
	n := 0
	for l := range strings.Lines(s) {
		if strings.TrimSpace(l) != "" {
			n++
		}
	}
	return n
}

type reportProgressCmd struct{ reportArgs }

func (c reportProgressCmd) Run(g *Globals) error { return c.send(g, rpc.ReportProgress, "", false) }

type reportWaitingCmd struct {
	reportArgs
	Until string `help:"Release the ticket deferred until then: a duration (2h) or RFC3339 time."`
	Wait  bool   `help:"With -q: park the ticket on the new question (wait add question:id=<q> --resume), so it comes back to this session when the question is closed. End the turn after. To also resume on another event, run wait add --any yourself."`
}

func (c reportWaitingCmd) Run(g *Globals) error {
	return c.send(g, rpc.ReportWaiting, c.Until, c.Wait)
}

type reportReadyCmd struct{ reportArgs }

func (c reportReadyCmd) Run(g *Globals) error { return c.send(g, rpc.ReportReady, "", false) }

type reportBlockedCmd struct{ reportArgs }

func (c reportBlockedCmd) Run(g *Globals) error { return c.send(g, rpc.ReportBlocked, "", false) }

type reportFailedCmd struct{ reportArgs }

func (c reportFailedCmd) Run(g *Globals) error { return c.send(g, rpc.ReportFailed, "", false) }

type reportDroppedCmd struct{ reportArgs }

func (c reportDroppedCmd) Run(g *Globals) error { return c.send(g, rpc.ReportDropped, "", false) }

type answerCmd struct {
	Question string `arg:"" help:"Question ticket id."`
	Text     string `arg:"" optional:"" help:"Answer text, or with --option a note. Use - to read stdin."`
	Option   int    `placeholder:"N" help:"Pick the question's option N (1-based); the asking session gets the option's title and description, plus the note."`
}

func (c answerCmd) Run(g *Globals) error {
	text, err := readBody(c.Text)
	if err != nil {
		return err
	}
	if strings.TrimSpace(text) == "" && c.Option == 0 {
		return errors.New("give the answer text, or --option N")
	}
	return g.call(rpc.MethodQuestionAnswer, rpc.AnswerParams{ID: c.Question, Text: text, Option: c.Option}, nil)
}

// wait (#381): park a ticket until outside state holds.
type waitCmd struct {
	Add   waitAddCmd   `cmd:"" help:"Park a ticket until conditions hold; a held ticket is released (not a failed attempt). End the turn after."`
	List  waitListCmd  `cmd:"" help:"List waiting tickets."`
	Clear waitClearCmd `cmd:"" aliases:"rm" help:"Remove a ticket's wait; it becomes ready."`
}

type waitAddCmd struct {
	Conds   []string `arg:"" name:"cond" help:"TYPE:key=val,...  Types: github.review (pr, login, head, state), github.checks (pr or repo+sha, state=success|failure, required, workflow=<name or file>: follow that workflow's newest run on the commit instead of every check; a cancelled run ends the wait as invalidated; check=<name or glob>, alias name=: follow only the checks of that name (job names on a PR), a glob like 'go (*)' covers a matrix, one name per condition, does not combine with workflow=), github.pr (pr, state=merged|closed|head_changed), github.label (issue, label; met when the issue has the label or is closed), github.tag (repo, tag), deploy (repo, sha; met when the controller's build commit contains sha), run (id, state=done|closed), question (id=<question ticket>; met when that question is closed, answered or not), linear.state (issue=KEY, state name or type), linear.label (issue=KEY, label, present=false waits for removal), thread.reply (thread, from), time (at). pr is owner/name#n or a PR URL; at is a duration or RFC3339."`
	Reason  string   `short:"r" required:"" help:"Why the ticket waits."`
	Owner   string   `help:"Who must act (a login, team or person)."`
	Any     bool     `help:"Clear when any condition holds (default: all)."`
	Resume  bool     `help:"Give the ticket back to this session when the wait clears, if it is idle then; a busy session leaves it to its pool."`
	Timeout string   `help:"Duration or RFC3339 time; past it the wait is labeled needs-human and listed in attention."`
	ID      string   `short:"t" name:"ticket" help:"Ticket id (default: the session's current ticket)."`
}

func (c waitAddCmd) Run(g *Globals) error {
	now := time.Now()
	p := rpc.WaitAddParams{ID: c.ID, Reason: c.Reason, Owner: c.Owner, Any: c.Any, Resume: c.Resume}
	for _, s := range c.Conds {
		cd, err := parseWaitCond(s, now)
		if err != nil {
			return err
		}
		p.Conds = append(p.Conds, cd)
	}
	if c.Timeout != "" {
		t, err := parseUntil(c.Timeout, now)
		if err != nil {
			return err
		}
		p.Timeout = &t
	}
	return g.call(rpc.MethodWaitAdd, p, nil)
}

// linearKeyRe is a Linear issue key (ENG-12).
var linearKeyRe = regexp.MustCompile(`^[A-Z][A-Z0-9]*-\d+$`)

// parseWaitCond reads TYPE:key=val,key=val.
func parseWaitCond(s string, now time.Time) (domain.WaitCond, error) {
	typ, rest, _ := strings.Cut(s, ":")
	cd := domain.WaitCond{Type: typ}
	if rest == "" {
		return cd, fmt.Errorf("condition %q: want TYPE:key=val[,key=val]", s)
	}
	for kv := range strings.SplitSeq(rest, ",") {
		k, v, ok := strings.Cut(kv, "=")
		if !ok {
			return cd, fmt.Errorf("condition %q: %q is not key=val", s, kv)
		}
		var err error
		switch k {
		case "pr":
			var pr bool
			cd.Repo, cd.PR, pr, err = parseThread(v)
			if err == nil && strings.Contains(v, "/issues/") && !pr {
				err = fmt.Errorf("%s is an issue, not a pull request", v)
			}
		case "repo":
			cd.Repo = v
		case "issue":
			if linearKeyRe.MatchString(v) {
				cd.Thread = v // linear.state, linear.label
				break
			}
			cd.Repo, cd.Issue, _, err = parseThread(v)
		case "tag", "release":
			cd.Tag = v
		case "id":
			if typ == domain.WaitQuestion {
				cd.Question = v
				break
			}
			cd.Run = v
		case "present":
			var present bool
			present, err = strconv.ParseBool(v)
			cd.Absent = !present
		case "label":
			cd.Label = v
		case "head":
			cd.Head = v
		case "sha":
			cd.SHA = v
		case "login":
			cd.Login = v
		case "state":
			cd.State = v
		case "required":
			cd.Required, err = strconv.ParseBool(v)
		case "workflow":
			cd.Workflow = v
		case "check", "name":
			if cd.Check != "" {
				err = fmt.Errorf("check and name are the same key, give one")
				break
			}
			cd.Check = v
			if v == "" {
				err = fmt.Errorf("%s needs a check name", k)
			}
		case "thread":
			cd.Thread = v
			if repo, n, _, terr := parseThread(v); terr == nil {
				cd.Thread = fmt.Sprintf("%s#%d", repo, n)
			}
		case "from":
			cd.From = v
		case "at":
			cd.At, err = parseUntil(v, now)
		default:
			err = fmt.Errorf("unknown key %q", k)
		}
		if err != nil {
			return cd, fmt.Errorf("condition %q: %w", s, err)
		}
	}
	return cd, nil
}

type waitListCmd struct {
	Project string `short:"p" help:"Project (admin; default all)."`
}

func (c waitListCmd) Run(g *Globals) error {
	return g.call(rpc.MethodWaitList, rpc.WaitListParams(c), nil)
}

type waitClearCmd struct {
	ID     string `arg:"" help:"Ticket id."`
	Reason string `short:"r" help:"Why the wait is cleared."`
}

func (c waitClearCmd) Run(g *Globals) error {
	return g.call(rpc.MethodWaitClear, rpc.WaitClearParams(c), nil)
}

// artifactCmd delivers and reads artifacts (#508).
type artifactCmd struct {
	Deliver artifactDeliverCmd `cmd:"" help:"Deliver a report for a human to read in Desk, with optional attachments."`
	List    artifactListCmd    `cmd:"" help:"List artifacts, unread first."`
	Show    artifactShowCmd    `cmd:"" help:"Show an artifact with its comments and history."`
	Ack     artifactAckCmd     `cmd:"" help:"Acknowledge (close) an artifact as read (admin)."`
}

type artifactDeliverCmd struct {
	Title  string   `arg:"" help:"Artifact title."`
	File   string   `short:"f" help:"Markdown body file; - or empty reads stdin."`
	Attach []string `short:"a" help:"File to attach (repeatable); must be inside the session dir or worktree." type:"path"`
	Ticket string   `short:"t" help:"Source ticket (default: the session's current ticket)."`
}

func (c artifactDeliverCmd) Run(g *Globals) error {
	var body []byte
	var err error
	if c.File == "" || c.File == "-" {
		body, err = io.ReadAll(os.Stdin)
	} else {
		body, err = os.ReadFile(c.File)
	}
	if err != nil {
		return err
	}
	files := make([]string, 0, len(c.Attach))
	for _, a := range c.Attach {
		abs, err := filepath.Abs(a)
		if err != nil {
			return err
		}
		files = append(files, abs)
	}
	return g.call(rpc.MethodArtifactDeliver, rpc.ArtifactDeliverParams{Title: c.Title, Body: string(body), Files: files, Ticket: c.Ticket}, nil)
}

type artifactListCmd struct {
	Unread  bool   `help:"Only unread (open) artifacts."`
	Trigger string `help:"Only artifacts from this trigger."`
	Pool    string `help:"Only artifacts from this pool."`
	JSON    bool   `name:"json" help:"Print JSON."`
}

func (c artifactListCmd) Run(g *Globals) error {
	p := rpc.ArtifactListParams{Unread: c.Unread, Trigger: c.Trigger, Pool: c.Pool}
	if c.JSON {
		return g.call(rpc.MethodArtifactList, p, nil)
	}
	var res []rpc.Artifact
	if err := g.call(rpc.MethodArtifactList, p, &res); err != nil {
		return err
	}
	w := tabwriter.NewWriter(stdout, 0, 2, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, "ID\tSTATE\tSOURCE\tAGE\tFILES\tTITLE")
	for _, a := range res {
		state := "unread"
		if a.Read {
			state = "read"
		}
		src := a.Meta.Trigger
		if src == "" {
			src = a.Meta.Pool
		}
		age := time.Since(a.Ticket.CreatedAt).Round(time.Minute)
		_, _ = fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%d\t%s\n", a.Ticket.ID, state, orDash(src), age, len(a.Meta.Files), a.Ticket.Title)
	}
	return w.Flush()
}

func orDash(s string) string {
	if strings.TrimSpace(s) == "" {
		return "-"
	}
	return s
}

type artifactShowCmd struct {
	ID string `arg:"" help:"Artifact ticket id."`
}

func (c artifactShowCmd) Run(g *Globals) error {
	return g.call(rpc.MethodArtifactShow, rpc.IDParams(c), nil)
}

type artifactAckCmd struct {
	ID   string `arg:"" help:"Artifact ticket id."`
	Note string `short:"n" help:"Note, added as a comment."`
}

func (c artifactAckCmd) Run(g *Globals) error {
	return g.call(rpc.MethodArtifactAck, rpc.ArtifactAckParams(c), nil)
}
