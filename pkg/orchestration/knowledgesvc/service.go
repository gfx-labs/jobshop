// Package knowledgesvc runs learning, local memory, and expiry mutations
// inside the controller. The durable rules and records live in pkg/knowledge
// and pkg/knowledge/memory.
package knowledgesvc

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/knowledge"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Service owns learning RPCs, controller-recorded learnings, local memory
// writes/restores, and housekeeping learning expiry for one controller.
type Service struct {
	Store        store.Store
	Root         config.Root
	Log          *slog.Logger
	Config       func() *config.Config
	Now          func() time.Time
	RequireAdmin func(rpc.Whoami, string) error
	RequireGrant func(rpc.Whoami, string, string) error
	Current      func(context.Context, rpc.Whoami, string) (string, error)
	RedactWrite  func(rpc.Whoami, string, string, ...*string)
	EditPools    func(context.Context, []domain.Learning) []string
	RecordEdit   func(context.Context, string, []int64, time.Time) (domain.MemoryEdit, error)
	GitHubOrHost func(*config.Config, string, string) *github.Client
	LearnRefs    func(context.Context, *config.Config, []string) ([]string, error)
	LearningsDue func(time.Time) bool
	GateBaseline time.Duration

	localMemory knowledge.LocalMemory
}

// Recorder writes controller-observed learnings without needing RPC or config
// dependencies.
type Recorder struct {
	Store store.Store
	Log   *slog.Logger
}

// Add records an agent or operator learning (#264).
func (s *Service) Add(ctx context.Context, sc rpc.Whoami, p rpc.LearnParams) (any, error) {
	if err := domain.CheckLearningKind(strings.TrimSpace(p.Kind), s.Config().LearningKinds()); err != nil {
		return nil, err
	}
	l := domain.Learning{
		Kind: p.Kind, Summary: p.Summary, Fix: p.Fix, Scope: p.Scope, Ticket: p.Ticket,
		Session: sc.Session, Source: domain.LearningSourceAgent,
	}
	if l.Ticket == "" && !sc.Admin && s.Current != nil {
		// Default to the held ticket; holding none is fine.
		if id, err := s.Current(ctx, sc, ""); err == nil {
			l.Ticket = id
		}
	}
	project := ""
	if l.Ticket != "" {
		t, err := s.Store.Get(ctx, l.Ticket)
		if err != nil {
			return nil, err
		}
		project = t.Project
		if strings.TrimSpace(l.Scope) == "" {
			l.Scope = knowledge.TicketScope(ctx, s.Store, t)
		}
	}
	if s.RedactWrite != nil {
		s.RedactWrite(sc, "learning for", l.Ticket, &l.Summary, &l.Fix)
	}
	return knowledge.AddLearning(ctx, s.Store, l, project)
}

// List queries learnings by filter.
func (s *Service) List(ctx context.Context, p rpc.LearnListParams) (any, error) {
	f := store.LearningFilter{Kind: p.Kind, Scope: p.Scope, Status: p.Status, Ticket: p.Ticket, DuplicateOf: p.DuplicateOf, Limit: p.Limit}
	if p.Since > 0 {
		f.Since = s.Now().Add(-p.Since)
	}
	return knowledge.QueryLearnings(ctx, s.Store, f)
}

// Update sets status and PR on learnings (#273), or marks them duplicates of
// an open one (JOB-199).
func (s *Service) Update(ctx context.Context, p rpc.LearnUpdateParams) (any, error) {
	update := knowledge.LearningUpdate{IDs: p.IDs, Status: p.Status, PR: p.PR, DuplicateOf: p.DuplicateOf}
	out, err := update.Plan(ctx, s.Store)
	if err != nil {
		return nil, err
	}
	if p.DuplicateOf != 0 {
		return knowledge.MarkDuplicates(ctx, s.Store, p.IDs, p.DuplicateOf)
	}
	for i, l := range out {
		u, err := knowledge.UpdateLearning(ctx, s.Store, l.ID, l.Status, l.PR)
		if err != nil {
			return nil, err
		}
		out[i] = u
	}
	if p.Status == domain.LearningApplied && s.RecordEdit != nil {
		for _, group := range knowledge.MergedPRs(out) {
			if _, err := s.RecordEdit(ctx, group.PR, group.IDs, p.MergedAt); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

// Expire sets expired on open learnings recorded before the cutoff that have
// no PR (JOB-198). Admin only.
func (s *Service) Expire(ctx context.Context, sc rpc.Whoami, p rpc.LearnExpireParams) (any, error) {
	if err := s.RequireAdmin(sc, "learn expire"); err != nil {
		return nil, err
	}
	if p.OlderThan <= 0 {
		return nil, fmt.Errorf("%w: learn expire needs --older-than, a positive duration", domain.ErrInvalid)
	}
	scopeName, _, err := knowledge.LearningFilters(p.Kind, p.Scope)
	if err != nil {
		return nil, err
	}
	ls, err := knowledge.ExpireLearnings(ctx, s.Store, s.Now().Add(-p.OlderThan), scopeName, p.Kind, nil)
	if err != nil {
		return nil, err
	}
	s.Log.InfoContext(ctx, "learnings expired", "count", len(ls), "older_than", p.OlderThan, "by", sc.Actor)
	return rpc.LearnExpireResult{Expired: len(ls)}, nil
}

// Record stores a controller learning about t. A failure only logs: a learning
// must never fail the action that caused it.
func (r Recorder) Record(ctx context.Context, kind string, t domain.Ticket, summary, fix string) {
	l := knowledge.ControllerLearning(ctx, r.Store, kind, t, summary, fix)
	if _, err := knowledge.AddLearning(ctx, r.Store, l, t.Project); err != nil {
		r.Log.ErrorContext(ctx, "record learning", "ticket", t.ID, "kind", kind, "err", err)
	}
}

// RecordStepFailure records a failed close or a release that counts as a step
// failure.
func (r Recorder) RecordStepFailure(ctx context.Context, t domain.Ticket, how, reason string) {
	if t.Kind != domain.KindStep {
		return
	}
	summary := knowledge.StepFailure(ctx, r.Store, t, how, reason)
	r.Record(ctx, domain.LearningFailure, t, summary, "")
}

// RecordReviewFinding records a resume of a finished step by a reviewer.
func (s *Service) RecordReviewFinding(ctx context.Context, sc rpc.Whoami, step domain.Ticket) {
	var id string
	if !sc.Admin && s.Current != nil {
		if current, err := s.Current(ctx, sc, ""); err == nil {
			id = current
		}
	}
	summary := knowledge.ReviewFinding(ctx, s.Store, step, id)
	Recorder{Store: s.Store, Log: s.Log}.Record(ctx, domain.LearningCorrection, step, summary, "")
}

// RecordAnswer records a human's answer to a question as a correction.
func (r Recorder) RecordAnswer(ctx context.Context, qt domain.Ticket, about, from, text string) {
	t, err := r.Store.Get(ctx, about)
	if err != nil {
		t = qt
	}
	q := strings.TrimPrefix(qt.Title, "Question: ")
	r.Record(ctx, domain.LearningCorrection, t, fmt.Sprintf("question %s on %s: %s", qt.ID, about, q), "answer from "+from+": "+text)
}

// meta.trigger keys a scan-fired run carries so its learning can be written
// when the run ends (JOB-224).
const (
	learnSignalKey  = "signal"
	learnSubjectKey = "subject"
	learnDetailKey  = "detail"
)

// RecordRunFinding records the learning of a run a scan trigger fired for a
// finding, when the run needs a human (JOB-224).
func (r Recorder) RecordRunFinding(ctx context.Context, run domain.Ticket, f domain.RunFields, failedReason func(domain.Ticket) string) {
	signal := metaString(run.Meta, triggers.Pack, learnSignalKey)
	if signal == "" {
		return
	}
	subject := metaString(run.Meta, triggers.Pack, learnSubjectKey)
	summary := fmt.Sprintf("finding %s on %s: %s (triage run %s needs a human", signal, subject, metaString(run.Meta, triggers.Pack, learnDetailKey), run.ID)
	if cause := knowledge.RunCause(ctx, r.Store, run.ID, f, failedReason); cause != "" {
		summary += ": " + cause
	}
	t := run
	if st, err := r.Store.Get(ctx, subject); err == nil {
		t = st
	}
	r.Record(ctx, domain.LearningFailure, t, summary+")", "")
}

func metaString(raw json.RawMessage, pack, key string) string {
	b, ok := domain.MetaMap(raw)[pack]
	if !ok {
		return ""
	}
	var m map[string]any
	if json.Unmarshal(b, &m) != nil {
		return ""
	}
	v, _ := m[key].(string)
	return v
}
