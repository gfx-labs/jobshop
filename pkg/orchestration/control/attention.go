package control

import (
	"context"
	"math"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/scaleplan"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// The attention projection lives in pkg/conversation/attention (JOB-147).
// The controller supplies subsystem and health snapshots for a single config.

const (
	questionLabel = attention.QuestionLabel
	proposedLabel = attention.ProposedLabel
)

// attentionSource is the controller as attention.Source. cfg is the
// config the caller holds, so one pass reads one config.
type attentionSource struct {
	c   *Controller
	cfg *config.Config
}

func (s attentionSource) Now() time.Time { return s.c.now() }

func (s attentionSource) Ticket(ctx context.Context, id string) (domain.Ticket, error) {
	return s.c.store.Get(ctx, id)
}

func (s attentionSource) Steps(ctx context.Context, run string) ([]domain.Ticket, error) {
	return store.Children(ctx, s.c.store, run)
}

func (s attentionSource) LabeledOpen(ctx context.Context, label string) ([]domain.Ticket, error) {
	return triggers.LabeledOpen(ctx, s.c.store, label)
}

func (s attentionSource) NeedsHumanRuns(ctx context.Context) ([]domain.Ticket, error) {
	return s.c.store.List(ctx, store.Filter{Kind: domain.KindRun, State: domain.RunNeedsHuman, Order: store.OrderNewest, Limit: math.MaxInt32})
}

func (s attentionSource) TimedOut(ctx context.Context) ([]attention.Waiting, error) {
	ts, err := s.c.waiting(ctx, "")
	if err != nil {
		return nil, err
	}
	var out []attention.Waiting
	for _, t := range ts {
		if w := waitOf(t); !w.Timeout.IsZero() && !s.c.now().Before(w.Timeout) {
			out = append(out, attention.Waiting{Ticket: t, Wait: w})
		}
	}
	return out, nil
}

// Subsystems are the rows the resource, ingest and journal shipping
// subsystems own.
func (s attentionSource) Subsystems(ctx context.Context) ([]rpc.AttentionItem, error) {
	items, err := s.c.resourceAttention(ctx, s.cfg)
	if err != nil {
		return nil, err
	}
	ing, err := s.c.tickets().IngestAttention(ctx, s.cfg)
	if err != nil {
		return nil, err
	}
	items = append(items, ing...)
	return append(items, s.c.shipper().LagAttention(s.cfg)...), nil
}

func (s attentionSource) Stale(ctx context.Context) ([]rpc.AttentionItem, error) {
	return s.c.tickets().StaleAttention(ctx, s.cfg)
}

func (s attentionSource) Health() attention.Health {
	c := s.c
	health := c.sched.Health(c.now())
	configHealth := c.configWatch.Health()
	h := attention.Health{
		Started: c.started, ConfigErr: configHealth.ConfigErr, ConfigErrAt: configHealth.ConfigErrAt,
		WatchErr: configHealth.WatchErr, WatchErrAt: configHealth.WatchErrAt,
		Quarantined: health.Quarantined, PausedFor: scaleplan.PoolPause,
	}

	for pool, pause := range health.Paused {
		h.Paused = append(h.Paused, attention.Pause{Pool: pool, Until: pause.Until, Why: pause.Why})
	}
	h.Outages = c.outages.Health()
	return h
}

const maxSummary = attention.MaxSummary
