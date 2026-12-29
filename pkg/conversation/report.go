package conversation

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/conversation/question"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// ReportPack holds the worker's last report on a ticket.
const ReportPack = "report"

// Report is meta.report on a reported ticket.
type Report struct {
	State    string    `json:"state"`
	Note     string    `json:"note,omitempty"`
	Question string    `json:"question,omitempty"` // open question ticket id
	Until    string    `json:"until,omitempty"`
	By       string    `json:"by"`
	At       time.Time `json:"at"`
}

// CheckReport validates the state before the controller looks up a claim.
func CheckReport(p rpc.ReportParams, now time.Time) error {
	if !slices.Contains(rpc.ReportStates, p.State) {
		return fmt.Errorf("%w: report state %q is not one of %s", domain.ErrInvalid, p.State, strings.Join(rpc.ReportStates, ", "))
	}
	if p.Until != nil && p.State != rpc.ReportWaiting {
		return fmt.Errorf("%w: --until is only for waiting", domain.ErrInvalid)
	}
	if p.Until != nil && !p.Until.After(now) {
		return fmt.Errorf("%w: until must be in the future", domain.ErrInvalid)
	}
	return nil
}

// PrepareReport checks the question and wait together, before either is
// filed. It numbers a private copy of the options and returns all text
// the controller must redact before building the report and question.
func PrepareReport(t domain.Ticket, p *rpc.ReportParams) ([]*string, error) {
	q := strings.TrimSpace(p.Question)
	if p.Wait {
		// Checked before the question is filed, so a refusal leaves nothing behind.
		switch {
		case p.State != rpc.ReportWaiting || q == "":
			return nil, fmt.Errorf("%w: --wait goes with report waiting -q", domain.ErrInvalid)
		case p.Until != nil:
			return nil, fmt.Errorf("%w: --wait and --until both release the ticket, give one", domain.ErrInvalid)
		case t.Kind != domain.KindTask && t.Kind != domain.KindStep:
			return nil, fmt.Errorf("%w: only tasks and steps wait (%s is a %s)", domain.ErrInvalid, t.ID, t.Kind)
		}
	}
	if q == "" && (strings.TrimSpace(p.Context) != "" || len(p.Options) > 0) {
		return nil, fmt.Errorf("%w: context and options go with a question", domain.ErrInvalid)
	}
	if len(p.Context) > question.MaxContext {
		return nil, fmt.Errorf("%w: context is over %d bytes", domain.ErrInvalid, question.MaxContext)
	}
	opts, err := question.Options(p.Options)
	if err != nil {
		return nil, err
	}
	p.Options = opts
	texts := []*string{&p.Note, &p.Question, &p.Context}
	for i := range opts {
		texts = append(texts, &opts[i].Title, &opts[i].Description)
	}
	return texts, nil
}

// NewReport builds the metadata before the question ticket gets its ID.
func NewReport(p rpc.ReportParams, actor string, now time.Time) Report {
	rm := Report{State: p.State, Note: strings.TrimSpace(p.Note), By: actor, At: now.UTC()}
	if p.Until != nil {
		rm.Until = p.Until.UTC().Format(time.RFC3339)
	}
	return rm
}

// Wait parks the reporting worker until its question closes.
func (rm Report) Wait(id string) rpc.WaitAddParams {
	return rpc.WaitAddParams{
		ID: id, Resume: true, Owner: "operator",
		Reason: "waiting for the answer to question " + rm.Question,
		Conds:  []domain.WaitCond{{Type: domain.WaitQuestion, Question: rm.Question}},
	}
}

// Comment renders the report for readers of the ticket thread.
func (rm Report) Comment(question string) string {
	s := "report " + rm.State
	if rm.Note != "" {
		s += ": " + rm.Note
	}
	if rm.Until != "" {
		s += " (until " + rm.Until + ")"
	}
	if rm.Question != "" {
		s += "\nquestion " + rm.Question + ": " + strings.TrimSpace(question)
	}
	return s
}

// ReportOf is the ticket's last report, if any.
func ReportOf(t domain.Ticket) (Report, bool) {
	rm, ok := domain.DecodeMeta[Report](t.Meta, ReportPack)
	return rm, ok && rm.State != ""
}

// trimQuestionLabel drops a leading "question:" label, in any case, and
// repeats of it.
func trimQuestionLabel(s string) string {
	const label = "question:"
	for {
		s = strings.TrimSpace(s)
		if len(s) < len(label) || !strings.EqualFold(s[:len(label)], label) {
			return s
		}
		s = s[len(label):]
	}
}

// NewQuestion builds a message addressed only to a human. Inherit issue
// links but not an earlier report, gateway thread or run escalation.
func NewQuestion(t domain.Ticket, by question.Asker, p rpc.ReportParams, comments []domain.Comment) (store.NewTicket, error) {
	q := strings.TrimSpace(p.Question)
	ctx := question.Context(p.Context, t, by, comments)
	meta := domain.MetaMap(t.Meta)
	delete(meta, ReportPack)
	delete(meta, "gateway")
	delete(meta, domain.MetaRun) // a step's run link would make it look like a run escalation
	meta[domain.MetaQuestion], _ = json.Marshal(question.Meta{Ticket: t.ID, Session: by.Session, Context: ctx, Options: p.Options})
	mb, err := json.Marshal(meta)
	if err != nil {
		return store.NewTicket{}, err
	}
	title, _, _ := strings.Cut(q, "\n")
	if rest := strings.TrimSpace(trimQuestionLabel(title)); rest != "" {
		title = rest // the title adds its own "Question: "
	}
	if len(title) > 120 {
		title = title[:120] + "..."
	}
	b := fmt.Sprintf("Question from %s on %s (%s):\n\n%s\n", by.Actor, t.ID, t.Title, q)
	if len(p.Options) > 0 {
		b += "\nOptions:\n\n" + question.OptionsText(p.Options)
	}
	if ctx != "" {
		b += "\n## Context\n\n" + ctx + "\n"
	}
	b += fmt.Sprintf("\nAnswer with `jobshop answer <this ticket> \"<text>\"` (or `--option N [note]`) or in its gateway thread; the answer is delivered to the asking session and commented on %s.\n", t.ID)
	fields, err := json.Marshal(domain.MessageFields{To: question.To, From: by.Actor})
	if err != nil {
		return store.NewTicket{}, err
	}
	prio := 1
	return store.NewTicket{
		Project: t.Project, Kind: domain.KindMessage, Title: "Question: " + title, Body: b,
		Priority: &prio, Labels: []string{attention.NeedsHumanLabel}, Meta: mb, Fields: fields,
	}, nil
}
