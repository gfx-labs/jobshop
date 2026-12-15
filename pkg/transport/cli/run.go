package cli

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

type runCmd struct {
	Start  runStartCmd  `cmd:"" help:"Start a workflow run: a run ticket and one step ticket per workflow step."`
	Show   runShowCmd   `cmd:"" help:"Show a run's state, vars and steps."`
	List   runListCmd   `cmd:"" help:"List runs, newest first."`
	Cancel runCancelCmd `cmd:"" help:"Close a run and its open steps as cancelled."`
	Resume runResumeCmd `cmd:"" help:"Reopen a run's step (default: the first unfinished) with failures reset."`
}

type runStartCmd struct {
	Workflow string            `arg:"" help:"Workflow name from the config."`
	Var      map[string]string `short:"v" help:"Workflow var, k=v (repeatable)."`
	Key      string            `short:"k" help:"Dedup key: returns the open run with this workflow and key instead of starting another."`
	Project  string            `help:"Project (default: the first step's pool project)."`
	Title    string            `help:"Run title (default: the title of the run's issue or PR, else the workflow and key)."`
	After    []string          `help:"Ticket or run id the first step waits on (repeatable); the edge is created with the run."`
	Force    bool              `help:"Skip the intake gate: start a Linear issue's run even when linear eligible refuses it."`
	JSON     bool              `help:"Print JSON."`
}

func (c runStartCmd) params() rpc.RunStartParams {
	return rpc.RunStartParams{Workflow: c.Workflow, Vars: c.Var, Key: c.Key, Project: c.Project, Title: c.Title, After: c.After, Force: c.Force}
}

func (c runStartCmd) Run(g *Globals) error {
	return g.runCall(rpc.MethodRunStart, c.params(), c.JSON)
}

type runShowCmd struct {
	ID   string `arg:"" help:"Run id."`
	JSON bool   `help:"Print JSON."`
}

func (c runShowCmd) Run(g *Globals) error {
	return g.runCall(rpc.MethodRunShow, rpc.IDParams{ID: c.ID}, c.JSON)
}

type runListCmd struct {
	Project  string `help:"Project."`
	State    string `short:"s" enum:",open,running,needs_human,done,cancelled" default:"" help:"Run state; open is running and needs_human."`
	Workflow string `help:"Only runs of this workflow (exact name)."`
	Key      string `help:"Only runs with this key (exact), closed ones included."`
	Limit    int    `short:"n" help:"Max results (default 500)."`
	Brief    bool   `help:"Per run only id, state, workflow, key, title and resolution, not the full fields."`
	JSON     bool   `help:"Accepted and ignored: the output is always JSON."`
}

func (c runListCmd) params() rpc.RunListParams {
	return rpc.RunListParams{Project: c.Project, State: c.State, Workflow: c.Workflow, Key: c.Key, Limit: c.Limit}
}

func (c runListCmd) Run(g *Globals) error {
	if !c.Brief {
		return g.call(rpc.MethodRunList, c.params(), nil)
	}
	var runs []domain.Ticket
	if err := g.call(rpc.MethodRunList, c.params(), &runs); err != nil {
		return err
	}
	out, err := briefRuns(runs)
	if err != nil {
		return err
	}
	raw, err := json.Marshal(out)
	if err != nil {
		return err
	}
	return printJSON(raw)
}

// briefRun is one line of `run list --brief`: what a planner pass reads,
// without the run's inputs (about 7 KB each, #1353).
type briefRun struct {
	ID         string `json:"id"`
	State      string `json:"state"`
	Workflow   string `json:"workflow"`
	Key        string `json:"key"`
	Title      string `json:"title"`
	Resolution string `json:"resolution"`
}

func briefRuns(runs []domain.Ticket) ([]briefRun, error) {
	out := make([]briefRun, 0, len(runs))
	for _, t := range runs {
		f, err := domain.DecodeFields[domain.RunFields](t)
		if err != nil {
			return nil, err
		}
		out = append(out, briefRun{ID: t.ID, State: f.State, Workflow: f.Workflow, Key: f.Key, Title: t.Title, Resolution: t.Resolution})
	}
	return out, nil
}

type runCancelCmd struct {
	ID     string `arg:"" help:"Run id."`
	Reason string `short:"r" help:"Why the run is cancelled: added as a comment on the run before it is cancelled."`
	JSON   bool   `help:"Print JSON."`
}

func (c runCancelCmd) Run(g *Globals) error {
	return g.runCall(rpc.MethodRunCancel, rpc.RunCancelParams{ID: c.ID, Reason: c.Reason}, c.JSON)
}

type runResumeCmd struct {
	ID    string `arg:"" help:"Run id."`
	Step  string `help:"Step id to reopen (default: the first step not closed done)."`
	Repin bool   `help:"Move a callback workflow run to the live callback manifest first (admin socket): for 'hook manifest changed' after a deploy."`
	JSON  bool   `help:"Print JSON."`
}

func (c runResumeCmd) params() rpc.RunResumeParams {
	return rpc.RunResumeParams{ID: c.ID, Step: c.Step, Repin: c.Repin}
}

func (c runResumeCmd) Run(g *Globals) error {
	return g.runCall(rpc.MethodRunResume, c.params(), c.JSON)
}

// runCall calls a method returning rpc.RunResult and prints it as text,
// or as JSON with asJSON.
func (g *Globals) runCall(method string, params any, asJSON bool) error {
	if asJSON {
		return g.call(method, params, nil)
	}
	var r rpc.RunResult
	if err := g.call(method, params, &r); err != nil {
		return err
	}
	return printRun(os.Stdout, r)
}

// printRun writes the run line, its vars, then one line per step: index,
// id, pool, status, resolution, holder, failures/retries.
func printRun(w io.Writer, r rpc.RunResult) error {
	f, err := domain.DecodeFields[domain.RunFields](r.Run)
	if err != nil {
		return err
	}
	status := string(r.Run.Status)
	if r.Run.Resolution != "" {
		status += " " + r.Run.Resolution
	}
	line := fmt.Sprintf("run %s  workflow %s  state %s  (%s)", r.Run.ID, f.Workflow, f.State, status)
	if f.Key != "" {
		line += "  key " + f.Key
	}
	if r.Existing {
		line += "  [existing run for key]"
	}
	if _, err := fmt.Fprintln(w, line); err != nil {
		return err
	}
	if len(f.Vars) > 0 {
		keys := make([]string, 0, len(f.Vars))
		for k := range f.Vars {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		parts := make([]string, len(keys))
		for i, k := range keys {
			parts[i] = k + "=" + f.Vars[k]
		}
		if _, err := fmt.Fprintln(w, "vars", strings.Join(parts, " ")); err != nil {
			return err
		}
	}
	waits := map[string]domain.ResourceWait{}
	for _, wt := range r.Waits {
		waits[wt.Ticket] = wt
	}
	for _, s := range r.Steps {
		sf, err := domain.DecodeFields[domain.StepFields](s)
		if err != nil {
			return err
		}
		res, holder := s.Resolution, s.Holder
		if res == "" {
			res = "-"
		}
		if holder == "" {
			holder = "-"
		}
		line := fmt.Sprintf("%d  %-12s %s  pool %s  %s  %s  holder %s  failures %d/%d",
			sf.Index, sf.Step, s.ID, s.Pool, s.Status, res, holder, sf.Failures, sf.Retries)
		// The graph (#385): what the step waits on, its gate and outcome.
		if len(sf.Needs) > 0 {
			line += "  needs " + strings.Join(sf.Needs, ",")
		}
		if sf.When != nil {
			line += fmt.Sprintf("  when %s=%s", sf.When.Step, sf.When.Outcome)
		}
		if sf.Outcome != "" {
			line += "  outcome " + sf.Outcome
		}
		if sf.ReviewRounds > 0 {
			line += fmt.Sprintf("  review rounds %d/%d", sf.ReviewRounds, sf.ReviewRoundLimit())
		}
		if sf.Changes != nil {
			line += fmt.Sprintf("  changes requested by %s (round %d)", sf.Changes.Step, sf.Changes.Round)
		}
		if _, err := fmt.Fprintln(w, line); err != nil {
			return err
		}
		if len(sf.Resources) > 0 {
			res := "   resources " + strings.Join(sf.Resources, " ")
			if wt, ok := waits[s.ID]; ok {
				// Out of the ready frontier on a full resource (#408).
				res += fmt.Sprintf("  waiting on %s, %d ahead (%d/%d held)", wt.Key, wt.Ahead, wt.Held, wt.Capacity)
			}
			if _, err := fmt.Fprintln(w, res); err != nil {
				return err
			}
		}
		if p := sf.Placement; p != nil {
			// Placement (#409): which option the step is on.
			o := p.Options[p.Chosen]
			line := fmt.Sprintf("   placement option %d/%d pool %s weight %d", p.Chosen+1, len(p.Options), o.Pool, o.Weight)
			if p.Fallback() {
				line += " (fallback)"
			}
			if _, err := fmt.Fprintln(w, line); err != nil {
				return err
			}
		}
		if sf.RetryPool != "" {
			// JOB-59: where a failed attempt goes.
			if _, err := fmt.Fprintf(w, "   retry pool %s\n", sf.RetryPool); err != nil {
				return err
			}
		}
		if sf.Auto() && sf.Command != "" {
			// Command and http steps (#396): what ran and what it said.
			if _, err := fmt.Fprintf(w, "   %s %s -> %s\n", sf.Type, sf.Command, sf.Result); err != nil {
				return err
			}
			if out := strings.TrimSpace(sf.Output); out != "" {
				if len(out) > 400 {
					out = out[:400] + "..."
				}
				if _, err := fmt.Fprintf(w, "   output: %s\n", strings.ReplaceAll(out, "\n", "\n           ")); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

type batchCmd struct {
	Start batchStartCmd `cmd:"" help:"Start one run per issue under a batch, with ordered cross-run edges."`
	Show  batchShowCmd  `cmd:"" help:"Show a batch's state and one line per member run."`
	List  batchListCmd  `cmd:"" help:"List open batches."`
}

type batchShowCmd struct {
	ID   string `arg:"" help:"Batch id or key."`
	JSON bool   `help:"Print JSON."`
}

func (c batchShowCmd) Run(g *Globals) error {
	p := rpc.IDParams{ID: c.ID}
	if c.JSON {
		return g.call(rpc.MethodBatchShow, p, nil)
	}
	var r rpc.BatchResult
	if err := g.call(rpc.MethodBatchShow, p, &r); err != nil {
		return err
	}
	return printBatch(os.Stdout, r)
}

type batchListCmd struct {
	Project string `help:"Project."`
	Limit   int    `short:"n" help:"Max results (default 500)."`
}

func (c batchListCmd) Run(g *Globals) error {
	return g.call(rpc.MethodBatchList, rpc.BatchListParams(c), nil)
}

type batchStartCmd struct {
	Key      string   `short:"k" required:"" help:"Batch key: returns the open batch with this key instead of starting another."`
	Issues   []string `required:"" sep:"," help:"Issue numbers, comma separated (122,123,125)."`
	Order    []string `help:"Order chain a>b>c: b's first step waits on a's last (repeatable)."`
	Workflow string   `help:"Workflow each member runs (default pr-work)."`
	Project  string   `help:"Project (default: the workflow's)."`
	JSON     bool     `help:"Print JSON."`
}

func (c batchStartCmd) params() rpc.BatchStartParams {
	return rpc.BatchStartParams{Key: c.Key, Issues: c.Issues, Order: c.Order, Workflow: c.Workflow, Project: c.Project}
}

func (c batchStartCmd) Run(g *Globals) error {
	if c.JSON {
		return g.call(rpc.MethodBatchStart, c.params(), nil)
	}
	var r rpc.BatchResult
	if err := g.call(rpc.MethodBatchStart, c.params(), &r); err != nil {
		return err
	}
	return printBatch(os.Stdout, r)
}

// printBatch writes the batch line, its order, then one line per member
// run: issue, run id, run state, current step, blocking issues, adopted.
func printBatch(w io.Writer, r rpc.BatchResult) error {
	f, err := domain.DecodeFields[domain.BatchFields](r.Batch)
	if err != nil {
		return err
	}
	line := fmt.Sprintf("batch %s  key %s  state %s  (%s)", r.Batch.ID, f.Key, f.State, r.Batch.Status)
	if r.Existing {
		line += "  [existing batch for key]"
	}
	if _, err := fmt.Fprintln(w, line); err != nil {
		return err
	}
	if len(f.Order) > 0 {
		parts := make([]string, len(f.Order))
		for i, p := range f.Order {
			parts[i] = p[0] + ">" + p[1]
		}
		if _, err := fmt.Fprintln(w, "order", strings.Join(parts, " ")); err != nil {
			return err
		}
	}
	for _, run := range r.Runs {
		rf, err := domain.DecodeFields[domain.RunFields](run.Run)
		if err != nil {
			return err
		}
		extra := ""
		if s := currentStepName(run.Steps); s != "" {
			extra += "  step " + s
		}
		if bl := r.BlockedBy[run.Run.ID]; len(bl) > 0 {
			extra += "  blocked by " + strings.Join(bl, ",")
		}
		if slices.Contains(r.Adopted, run.Run.ID) {
			extra += "  [adopted]"
		}
		if _, err := fmt.Fprintf(w, "%s  run %s  state %s%s\n", rf.Key, run.Run.ID, rf.State, extra); err != nil {
			return err
		}
	}
	return nil
}

// currentStepName is the workflow step name of the first step not closed
// done, or "" when all are done.
func currentStepName(steps []domain.Ticket) string {
	for _, s := range steps {
		if domain.StepFinished(s) {
			continue
		}
		if sf, err := domain.DecodeFields[domain.StepFields](s); err == nil {
			return sf.Step
		}
		return s.ID
	}
	return ""
}

const maxStepOutputBytes = 1 << 20

func readStepOutput(path string) (map[string]any, error) {
	if path == "" {
		return nil, nil
	}
	reader := stdin
	if path != "-" {
		file, err := os.Open(path)
		if err != nil {
			return nil, fmt.Errorf("step output: %w", err)
		}
		defer func() { _ = file.Close() }()
		reader = file
	}
	body, err := io.ReadAll(io.LimitReader(reader, maxStepOutputBytes+1))
	if err != nil {
		return nil, fmt.Errorf("step output: %w", err)
	}
	if len(body) > maxStepOutputBytes {
		return nil, errors.New("step output exceeds 1 MiB")
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	var output map[string]any
	if err := decoder.Decode(&output); err != nil || output == nil {
		return nil, errors.New("step output must be a JSON object")
	}
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return nil, errors.New("step output must contain exactly one JSON object")
	}
	return output, nil
}
