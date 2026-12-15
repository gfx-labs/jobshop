package workflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
)

// BatchSource supplies fresh reads under the controller's run lock.
type BatchSource struct {
	Get      TicketSource
	OpenRun  func(context.Context, string, string) (domain.Ticket, error)
	Children func(context.Context, string) ([]domain.Ticket, error)
	NewID    func(string) (string, error)
}

// BatchGraph includes the guards that must hold when the caller atomically
// adopts existing runs and adds their blockers.
type BatchGraph struct {
	Graph
	Adopted             []string
	Fields              map[string]json.RawMessage
	Revisions, Children map[string]int64
	Unclaimed           []string
}

// batchMember is one issue's run while a start is being planned.
type batchMember struct {
	id, first, last string
	adopted         *domain.Ticket
	steps           []domain.Ticket // adopted steps
	index           int             // new run's position in the batch graph
}

// Build assembles a batch in issue order after deduplication. A run that
// already belongs to an open batch cannot be adopted a second time.
func (src BatchSource) Build(ctx context.Context, cfg *config.Config, fields domain.BatchFields, plans []RunPlan) (BatchGraph, error) {
	if len(plans) == 0 || len(plans) != len(fields.Issues) {
		return BatchGraph{}, fmt.Errorf("%w: expected one run per issue", domain.ErrInvalid)
	}
	proj := plans[0].Project
	dynamic := plans[0].Workflow.OnStart != ""
	batchID, err := src.NewID(proj)
	if err != nil {
		return BatchGraph{}, err
	}
	bf, err := json.Marshal(fields)
	if err != nil {
		return BatchGraph{}, err
	}
	g := BatchGraph{
		Fields: map[string]json.RawMessage{}, Revisions: map[string]int64{}, Children: map[string]int64{},
		Graph: Graph{Tickets: []domain.Ticket{{ID: batchID, Project: proj, Kind: domain.KindBatch, Title: "Batch " + fields.Key, Fields: bf}}},
	}
	members := map[string]*batchMember{}

	for i, n := range fields.Issues {
		m := &batchMember{}
		members[n] = m
		start := plans[i]
		run, err := src.OpenRun(ctx, start.Name, start.Key)
		switch {
		case err == nil:
			if run.ParentID != "" && run.ParentID != batchID {
				if parent, err := src.Get(ctx, run.ParentID); err == nil && parent.Kind == domain.KindBatch && parent.Status != domain.StatusClosed {
					return BatchGraph{}, fmt.Errorf("%w: issue %s: run %s is already in batch %s", domain.ErrInvalid, n, run.ID, parent.ID)
				}
			}
			steps, err := src.Children(ctx, run.ID)
			if err != nil {
				return BatchGraph{}, err
			}
			if len(steps) == 0 && !dynamic {
				return BatchGraph{}, fmt.Errorf("%w: issue %s: run %s has no steps", domain.ErrInvalid, n, run.ID)
			}
			m.id, m.steps, m.adopted = run.ID, steps, &run
			if !dynamic {
				m.first, m.last = steps[0].ID, steps[len(steps)-1].ID
			}
			g.Adopted = append(g.Adopted, run.ID)
		case errors.Is(err, domain.ErrNotFound):
			graph, err := start.Build(cfg, src.NewID, nil, batchID)
			if err != nil {
				return BatchGraph{}, fmt.Errorf("issue %s: %w", n, err)
			}
			m.id, m.index = graph.Tickets[0].ID, len(g.Tickets)
			if !dynamic {
				m.first, m.last = graph.Tickets[1].ID, graph.Tickets[len(graph.Tickets)-1].ID
			}
			g.Tickets = append(g.Tickets, graph.Tickets...)
			g.Edges = append(g.Edges, graph.Edges...)
		default:
			return BatchGraph{}, err
		}
	}
	for _, pr := range fields.Order {
		a, b := members[pr[0]], members[pr[1]]
		if dynamic {
			g.Edges = append(g.Edges, domain.Edge{From: b.id, To: a.id, Kind: domain.EdgeBlocks})
			var fields domain.RunFields
			var raw *json.RawMessage
			if b.adopted != nil {
				raw = &b.adopted.Fields
			} else {
				raw = &g.Tickets[b.index].Fields
			}
			if err := json.Unmarshal(*raw, &fields); err != nil {
				return BatchGraph{}, err
			}
			if fields.Automation == nil {
				return BatchGraph{}, fmt.Errorf("%w: cannot order an adopted static run as a hook workflow", domain.ErrInvalid)
			}
			if !slices.Contains(fields.Automation.After, a.id) {
				fields.Automation.After = append(fields.Automation.After, a.id)
			}
			data, err := json.Marshal(fields)
			if err != nil {
				return BatchGraph{}, err
			}
			*raw = data
			if b.adopted != nil {
				g.Fields[b.id] = data
				g.Revisions[b.id] = b.adopted.Revision
				g.Children[b.id] = int64(len(b.steps))
				for _, step := range b.steps {
					f, err := domain.DecodeFields[domain.StepFields](step)
					if err != nil {
						return BatchGraph{}, err
					}
					if len(f.Needs) > 0 {
						continue
					}
					if step.Status != domain.StatusOpen || step.Holder != "" {
						return BatchGraph{}, fmt.Errorf("%w: run %s has already started", domain.ErrNotHolder, b.id)
					}
					g.Unclaimed = append(g.Unclaimed, step.ID)
					g.Edges = append(g.Edges, domain.Edge{From: step.ID, To: a.id, Kind: domain.EdgeBlocks})
				}
			}
			continue
		}
		if b.adopted != nil {
			// An edge on a claimed step does not stop the session working
			// it, so refuse instead of reporting an order that will not hold.
			s := b.steps[0]
			if s.Status != domain.StatusOpen || s.Holder != "" {
				return BatchGraph{}, fmt.Errorf("%w: issue %s must wait for issue %s, but its run %s step %s is already %s (holder %q)",
					domain.ErrNotHolder, pr[1], pr[0], b.id, s.ID, s.Status, s.Holder)
			}
			if !slices.Contains(g.Unclaimed, b.first) {
				g.Unclaimed = append(g.Unclaimed, b.first)
			}
		}
		g.Edges = append(g.Edges, domain.Edge{From: b.first, To: a.last, Kind: domain.EdgeBlocks})
	}
	return g, nil
}
