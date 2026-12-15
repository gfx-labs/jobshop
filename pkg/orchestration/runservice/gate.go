package runservice

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/knowledge"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Gate records and evaluates memory edits against run history.
type Gate struct {
	Store interface {
		knowledge.StepStore
		Get(context.Context, string) (domain.Ticket, error)
		Children(context.Context, string) ([]domain.Ticket, error)
	}
	Now         func() time.Time
	RestoreEdit func(context.Context, domain.MemoryEdit) error
}

// Curator gate (#274). A memory edit is recorded with a baseline: the
// metrics of the scoped pools over the window before it. Local writes
// (#592, memory.write) record it at write time; older curator PRs at
// `learn update --status applied`. After enough runs in those pools, or
// enough days, the evaluate workflow calls `learn evaluate`, which
// measures the same window after and decides helped or not_helped. A
// not_helped local write gets its previous text back here; a not_helped
// PR edit is reverted by the evaluate step.

// Gate defaults; the trigger and the CLI can override them.
const (
	gateRuns     = 20
	gateAge      = 72 * time.Hour
	GateBaseline = 7 * 24 * time.Hour
)

// The judgement (metrics over a window, helped or not) and the work of
// recording, measuring and settling an edit are in pkg/knowledge; this file
// supplies the thresholds, the pools and the clock.

// EditPools are the pools cited learnings point at: a pool scope, or the
// pool of the ticket (or its run's steps) they are about. Empty: all.
func (c *Gate) EditPools(ctx context.Context, ls []domain.Learning) []string {
	var out []string
	add := func(p string) {
		if p != "" && !slices.Contains(out, p) {
			out = append(out, p)
		}
	}
	for _, l := range ls {
		if p, ok := strings.CutPrefix(l.Scope, "pool:"); ok {
			add(p)
			continue
		}
		if l.Ticket == "" {
			continue
		}
		t, err := c.Store.Get(ctx, l.Ticket)
		if err != nil {
			continue
		}
		if t.Kind == domain.KindRun {
			if steps, err := c.Store.Children(ctx, t.ID); err == nil {
				for _, s := range steps {
					add(s.Pool)
				}
			}
			continue
		}
		add(t.Pool)
	}
	slices.Sort(out)
	return out
}

// RecordEdit records a merged curator PR with its baseline. ids empty:
// the learnings whose pr is pr.
func (c *Gate) RecordEdit(ctx context.Context, pr string, ids []int64, mergedAt time.Time) (domain.MemoryEdit, error) {
	cited, err := knowledge.CitedForPR(ctx, c.Store, pr, ids)
	if err != nil {
		return domain.MemoryEdit{}, err
	}
	if mergedAt.IsZero() {
		mergedAt = c.Now()
	}
	return knowledge.RecordPREdit(ctx, c.Store, pr, cited, c.EditPools(ctx, cited), mergedAt, GateBaseline)
}

// Evaluate decides every pending edit that is due (or the named one,
// due or not) and records the result on the edit and its learnings.
func (c *Gate) Evaluate(ctx context.Context, p rpc.LearnEvaluateParams) (any, error) {
	runs, age := p.Runs, p.Age
	if runs <= 0 {
		runs = gateRuns
	}
	if age <= 0 {
		age = gateAge
	}
	edits, err := knowledge.ListEdits(ctx, c.Store, domain.EditPending, 0)
	if err != nil {
		return nil, err
	}
	now := c.Now()
	out := []domain.MemoryEdit{}
	for _, e := range edits {
		if p.ID != 0 && e.ID != p.ID {
			continue
		}
		due, err := knowledge.EditDue(ctx, c.Store, e, runs, age, now)
		if err != nil {
			return nil, err
		}
		if !due && p.ID == 0 {
			continue
		}
		after, err := knowledge.MeasureEdit(ctx, c.Store, e, now)
		if err != nil {
			return nil, err
		}
		u, err := knowledge.SettleEdit(ctx, c.Store, e, after, now)
		if err != nil {
			return nil, err
		}
		// A local write that did not help is undone here (#592); a PR edit
		// is reverted by the evaluate step.
		if u.State == domain.EditNotHelped {
			if err := c.RestoreEdit(ctx, u); err != nil {
				return nil, err
			}
		}
		out = append(out, u)
	}
	if p.ID != 0 && len(out) == 0 {
		return nil, fmt.Errorf("%w: no pending memory edit %d", domain.ErrNotFound, p.ID)
	}
	return out, nil
}

// Edits lists memory edits matching the requested state.
func (c *Gate) Edits(ctx context.Context, p rpc.LearnEditsParams) (any, error) {
	return knowledge.ListEdits(ctx, c.Store, p.State, p.Limit)
}

// EditsHold returns "" when a pending memory edit is due for evaluation.
func (c *Gate) EditsHold(ctx context.Context, w config.EditsWhen, now time.Time) (string, error) {
	edits, err := knowledge.ListEdits(ctx, c.Store, domain.EditPending, 0)
	if err != nil {
		return "", err
	}
	if len(edits) == 0 {
		return "no pending memory edits", nil
	}
	runs := w.Runs
	if runs <= 0 {
		runs = gateRuns
	}
	age := config.Duration(w.Age, gateAge)
	for _, e := range edits {
		due, err := knowledge.EditDue(ctx, c.Store, e, runs, age, now)
		if err != nil || due {
			return "", err
		}
	}
	return fmt.Sprintf("%d pending memory edits, none due", len(edits)), nil
}
