package cli

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

type ticketCmd struct {
	Create  ticketCreateCmd  `cmd:"" help:"Create a ticket."`
	Show    ticketShowCmd    `cmd:"" help:"Show a ticket with edges, comments and history."`
	Trace   ticketTraceCmd   `cmd:"" help:"Show the chain from a ticket: its trigger, holders, GitHub links and the tickets it led to."`
	List    ticketListCmd    `cmd:"" help:"List tickets."`
	Update  ticketUpdateCmd  `cmd:"" help:"Change a ticket."`
	Close   closeCmd         `cmd:"" help:"Close a ticket."`
	Reopen  ticketReopenCmd  `cmd:"" help:"Reopen a closed ticket (admin)."`
	Undefer ticketUndeferCmd `cmd:"" help:"Clear a ticket's deferral so it is ready now (admin, or pool grant ticket-undefer in the session's project)."`
	Upsert  ticketUpsertCmd  `cmd:"" help:"Create or update the open ticket with a key, or close it (admin). For outside tools that report a problem and clear it."`
}

type ticketUpsertCmd struct {
	Key        string   `required:"" help:"Stable key, e.g. deploy:rollback. At most one open ticket per key and project."`
	Title      string   `arg:"" optional:"" help:"Title (required unless --close)."`
	Body       string   `short:"b" help:"Body. Use - to read stdin."`
	Project    string   `help:"Project (default: the config's default project)."`
	Pool       string   `help:"Pool to route a new ticket to."`
	Label      []string `short:"l" help:"Labels to add, e.g. needs-human."`
	Close      bool     `help:"Close the open ticket with the key, if any; title and body become a closing comment."`
	Resolution string   `short:"r" help:"Resolution with --close (default done)."`
}

func (c ticketUpsertCmd) Run(g *Globals) error {
	body, err := readBody(c.Body)
	if err != nil {
		return err
	}
	return g.call(rpc.MethodTicketUpsert, rpc.UpsertParams{
		Key: c.Key, Project: c.Project, Title: c.Title, Body: body, Pool: c.Pool,
		Labels: c.Label, Close: c.Close, Resolution: c.Resolution,
	}, nil)
}

type ticketCreateCmd struct {
	Title    string   `arg:"" help:"Title."`
	Body     string   `short:"b" help:"Body. Use - to read stdin."`
	Kind     string   `default:"task" enum:"task,message" help:"Kind."`
	Project  string   `help:"Project (admin only; sessions use their own)."`
	Priority *int     `short:"p" help:"Priority, lower runs first (default 2)."`
	Pool     string   `help:"Pool to route to."`
	Assign   string   `help:"Pre-assign to a session (admin)."`
	Parent   string   `help:"Parent ticket id."`
	Label    []string `short:"l" help:"Labels."`
	Fields   string   `help:"Kind fields as JSON, e.g. '{\"to\":\"pool:dev\"}' for a message."`
	Meta     string   `help:"Pack data as JSON."`
}

func readBody(s string) (string, error) {
	if s != "-" {
		return s, nil
	}
	b, err := io.ReadAll(os.Stdin)
	return strings.TrimRight(string(b), "\n"), err
}

func rawJSON(s string) json.RawMessage {
	if s == "" {
		return nil
	}
	return json.RawMessage(s)
}

func (c ticketCreateCmd) Run(g *Globals) error {
	body, err := readBody(c.Body)
	if err != nil {
		return err
	}
	return g.call(rpc.MethodTicketCreate, rpc.CreateParams{
		Project: c.Project, Kind: domain.Kind(c.Kind), Title: c.Title, Body: body,
		Priority: c.Priority, Pool: c.Pool, Holder: c.Assign, ParentID: c.Parent,
		Labels: c.Label, Fields: rawJSON(c.Fields), Meta: rawJSON(c.Meta),
	}, nil)
}

type ticketShowCmd struct {
	ID   string `arg:"" optional:"" help:"Ticket id (default: the session's current ticket)."`
	JSON bool   `help:"Accepted and ignored: the output is always JSON."`
}

func (c ticketShowCmd) Run(g *Globals) error {
	return g.call(rpc.MethodTicketShow, rpc.IDParams{ID: c.ID}, nil)
}

type ticketTraceCmd rpc.TraceParams

func (c ticketTraceCmd) Run(g *Globals) error {
	return g.call(rpc.MethodTicketTrace, rpc.TraceParams(c), nil)
}

type ticketListCmd struct {
	Project string `help:"Project."`
	Kind    string `help:"Kind."`
	Status  string `short:"s" enum:",open,in_progress,closed" default:"" help:"Status."`
	Pool    string `help:"Pool."`
	Holder  string `help:"Holder session id."`
	Parent  string `help:"Parent ticket id."`
	Label   string `short:"l" help:"Label."`
	Report  string `help:"Last worker report state (progress, waiting, ready, blocked, failed, dropped)."`
	Limit   int    `short:"n" help:"Max results (default 500)."`

	Orphaned bool `help:"Only open, unclaimed tickets with no pool or a pool not in the config."`
}

func (c ticketListCmd) params() rpc.ListParams {
	return rpc.ListParams{
		Project: c.Project, Kind: domain.Kind(c.Kind), Status: domain.Status(c.Status), Pool: c.Pool,
		Holder: c.Holder, ParentID: c.Parent, Label: c.Label, Report: c.Report, Limit: c.Limit, Orphaned: c.Orphaned,
	}
}

func (c ticketListCmd) Run(g *Globals) error {
	return g.call(rpc.MethodTicketList, c.params(), nil)
}

type ticketUpdateCmd struct {
	ID         string         `arg:"" help:"Ticket id."`
	Title      *string        `help:"New title."`
	Body       *string        `short:"b" help:"New body. Use - to read stdin."`
	Priority   *int           `short:"p" help:"New priority."`
	Pool       *string        `help:"New pool."`
	Defer      *time.Duration `name:"defer" help:"Hide from ready until now+duration (0 clears)."`
	Fields     string         `help:"Replace kind fields (JSON)."`
	Meta       string         `help:"Replace pack data (JSON)."`
	IfRevision int64          `help:"Fail unless the ticket is at this revision."`
}

func (c ticketUpdateCmd) Run(g *Globals) error {
	p := rpc.UpdateParams{
		ID: c.ID, Title: c.Title, Priority: c.Priority, Pool: c.Pool,
		Fields: rawJSON(c.Fields), Meta: rawJSON(c.Meta), IfRevision: c.IfRevision,
	}
	if c.Body != nil {
		b, err := readBody(*c.Body)
		if err != nil {
			return err
		}
		p.Body = &b
	}
	if c.Defer != nil {
		var t time.Time
		if *c.Defer > 0 {
			t = time.Now().Add(*c.Defer)
		}
		p.DeferUntil = &t
	}
	return g.call(rpc.MethodTicketUpdate, p, nil)
}

type closeCmd struct {
	ID         string `arg:"" optional:"" help:"Ticket id (default: the session's current ticket)."`
	Resolution string `short:"r" default:"done" help:"Resolution: done, failed, rebase (reopen a step without counting a failure), request_changes (a review step: reopen the step it reviews with --comment as findings), cancelled. A workflow step takes only these; put text in a comment."`
	Outcome    string `help:"Workflow step outcome word (approve, reject, ...); later steps' when: conditions read it. request_changes is the request_changes resolution."`
	OutputFile string `help:"Structured workflow step output as a JSON object, validated before closing. Use - to read stdin." type:"path"`
	Comment    string `short:"m" aliases:"message" help:"Comment added before closing; with request_changes, the findings for the reopened step (required). Use - to read stdin."`
}

func (c closeCmd) Run(g *Globals) error {
	if c.OutputFile == "-" && c.Comment == "-" {
		return errors.New("--output-file and --comment cannot both read stdin")
	}
	output, err := readStepOutput(c.OutputFile)
	if err != nil {
		return err
	}
	comment := c.Comment
	if comment != "" {
		var err error
		if comment, err = readBody(comment); err != nil {
			return err
		}
	}
	return g.call(rpc.MethodTicketClose, rpc.CloseParams{ID: c.ID, Resolution: c.Resolution, Outcome: c.Outcome, Comment: comment, Output: output}, nil)
}

type ticketReopenCmd struct {
	ID string `arg:"" help:"Ticket id."`
}

func (c ticketReopenCmd) Run(g *Globals) error {
	return g.call(rpc.MethodTicketReopen, rpc.IDParams(c), nil)
}

type ticketUndeferCmd struct {
	ID string `arg:"" help:"Ticket id."`
}

func (c ticketUndeferCmd) Run(g *Globals) error {
	return g.call(rpc.MethodTicketUndefer, rpc.IDParams(c), nil)
}

// decision (#603): resolve a planner proposal (a ticket labeled proposed).
type decisionCmd struct {
	Action string `arg:"" enum:"approve,reject,dismiss" help:"approve (relabel the issue proposed -> target), reject (close the issue as not planned) or dismiss (close only the ticket)."`
	ID     string `arg:"" help:"Decision ticket id."`
	Note   string `short:"n" help:"Note for the issue comment and the ticket."`
}

func (c decisionCmd) Run(g *Globals) error {
	return g.call(rpc.MethodDecisionResolve, rpc.DecisionResolveParams{ID: c.ID, Action: c.Action, Note: c.Note}, nil)
}

type commentCmd struct {
	Args []string `arg:"" name:"body" help:"Comment text, or a ticket id then the text. Use - as the text to read stdin."`
	ID   string   `short:"t" name:"ticket" help:"Ticket id (default: the session's current ticket). Same as giving the ticket first."`
}

// target splits the positionals: one is the body, two are the ticket and
// the body (agents write `comment <ticket> <body>`). Naming the ticket
// twice is an error.
func (c commentCmd) target() (id, body string, err error) {
	switch len(c.Args) {
	case 1:
		return c.ID, c.Args[0], nil
	case 2:
		if c.ID != "" {
			return "", "", errors.New("give the ticket with -t or as the first argument, not both")
		}
		return c.Args[0], c.Args[1], nil
	}
	return "", "", fmt.Errorf("want [ticket] body, got %d arguments: quote the comment text", len(c.Args))
}

// Validate makes a bad argument list a parse error.
func (c commentCmd) Validate() error {
	_, _, err := c.target()
	return err
}

func (c commentCmd) Run(g *Globals) error {
	id, body, err := c.target()
	if err != nil {
		return err
	}
	body, err = readBody(body)
	if err != nil {
		return err
	}
	return g.call(rpc.MethodCommentAdd, rpc.CommentParams{ID: id, Body: body}, nil)
}

type assignCmd struct {
	ID     string `arg:"" help:"Ticket id."`
	Holder string `arg:"" optional:"" help:"Session id to pre-assign; omit to unassign."`
	Pool   string `help:"Also route to this pool."`
	Force  bool   `help:"Assign even if the session is cordoned."`
}

func (c assignCmd) Run(g *Globals) error {
	p := rpc.UpdateParams{ID: c.ID, Holder: &c.Holder, Force: c.Force}
	if c.Pool != "" {
		p.Pool = &c.Pool
	}
	return g.call(rpc.MethodTicketUpdate, p, nil)
}

type claimCmd struct {
	Next            bool `help:"Claim the next ticket: own in-progress work, then assigned, then the pool queue."`
	rpc.ClaimParams `embed:""`
}

func (c claimCmd) Run(g *Globals) error {
	if (c.ID == "") == !c.Next {
		return errors.New("pass a ticket id or --next")
	}
	return g.call(rpc.MethodClaim, c.ClaimParams, nil)
}

type heartbeatCmd struct {
	ID string `arg:"" optional:"" help:"Ticket id (default: the session's current ticket)."`
}

func (c heartbeatCmd) Run(g *Globals) error {
	return g.call(rpc.MethodHeartbeat, rpc.IDParams(c), nil)
}

type releaseCmd struct {
	ID     string `arg:"" optional:"" help:"Ticket id (default: the session's current ticket)."`
	Reason string `short:"r" help:"Why the ticket is handed back."`
	Until  string `help:"Defer the ticket: a duration (2h) or RFC3339 time. Not counted as a step failure."`
	// TimeWait: a reason naming CI, a PR, deploy, tag or merge is refused
	// without it; those have wait kinds (JOB-11).
	TimeWait bool `name:"time-wait" help:"The deferral is a real timer (a window, a backoff). Without it, --until with a reason about CI, checks, a PR, deploy, tag or merge is refused: use jobshop wait add."`
	Force    bool `help:"Release even though the current git branch has commits no remote has."`
}

func (c releaseCmd) Run(g *Globals) error {
	if err := checkPushed(".", "release", c.Force); err != nil {
		return err
	}
	p := rpc.ReleaseParams{ID: c.ID, Reason: c.Reason, TimeWait: c.TimeWait}
	if c.Until != "" {
		t, err := parseUntil(c.Until, time.Now())
		if err != nil {
			return err
		}
		p.Until = &t
	}
	return g.call(rpc.MethodRelease, p, nil)
}

type handoffCmd struct {
	ID    string `arg:"" optional:"" help:"Ticket id (default: the session's current ticket)."`
	To    string `required:"" help:"Pool to move the ticket to."`
	Note  string `short:"r" aliases:"reason" help:"Comment to add for the next holder."`
	Force bool   `help:"Hand off even though the current git branch has commits no remote has."`
}

func (c handoffCmd) Run(g *Globals) error {
	if err := checkPushed(".", "handoff", c.Force); err != nil {
		return err
	}
	return g.call(rpc.MethodHandoff, rpc.HandoffParams{ID: c.ID, Pool: c.To, Note: c.Note}, nil)
}

// parseUntil reads a duration from now or an RFC3339 time.
func parseUntil(s string, now time.Time) (time.Time, error) {
	if d, err := time.ParseDuration(s); err == nil {
		return now.Add(d), nil
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return time.Time{}, fmt.Errorf("--until %q: want a duration or RFC3339 time", s)
	}
	return t, nil
}

type readyCmd rpc.ReadyParams

func (c readyCmd) Run(g *Globals) error {
	return g.call(rpc.MethodReady, rpc.ReadyParams(c), nil)
}

type edgeCmd struct {
	Add edgeArgs `cmd:"" help:"Add an edge: FROM is blocked by / waits for / tracks TO."`
	Rm  edgeRm   `cmd:"" help:"Remove an edge."`
}

type edgeArgs rpc.EdgeParams

func (c edgeArgs) Run(g *Globals) error {
	return g.call(rpc.MethodEdgeAdd, rpc.EdgeParams(c), nil)
}

type edgeRm edgeArgs

func (c edgeRm) Run(g *Globals) error {
	return g.call(rpc.MethodEdgeRemove, rpc.EdgeParams(c), nil)
}

type labelCmd struct {
	Add labelArgs `cmd:"" help:"Add a label."`
	Rm  labelRm   `cmd:"" help:"Remove a label."`
}

type labelArgs rpc.LabelParams

func (c labelArgs) Run(g *Globals) error {
	return g.call(rpc.MethodLabelAdd, rpc.LabelParams(c), nil)
}

type labelRm labelArgs

func (c labelRm) Run(g *Globals) error {
	return g.call(rpc.MethodLabelRemove, rpc.LabelParams(c), nil)
}
