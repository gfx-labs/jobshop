package queue

import (
	"context"
	"errors"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
)

// Pass supplies the controller operations for the pump and pollers.
type Pass struct {
	Config          func() *config.Config
	ReleaseAnswered func(context.Context) error
	AdmitNext       func(context.Context) (bool, error)
	Dispatch        func(context.Context) (int, error)
}

// IngestPass releases answered holds even when workers admit externally.
// Check dispatch mode after admission, which can span a config reload.
func (s *Service) IngestPass(ctx context.Context, p Pass) {
	if err := p.ReleaseAnswered(ctx); err != nil && ctx.Err() == nil {
		s.log.ErrorContext(ctx, "admission release", "err", err)
	}
	if !p.Config().Ingest.External() {
		for range 1000 {
			ok, err := p.AdmitNext(ctx)
			if err != nil && ctx.Err() == nil {
				s.log.ErrorContext(ctx, "admission", "err", err)
			}
			if !ok || err != nil {
				break
			}
		}
	}
	if !p.Config().Ingest.ExternalDispatch() {
		if _, err := p.Dispatch(ctx); err != nil && ctx.Err() == nil {
			s.log.ErrorContext(ctx, "dispatch", "err", err)
		}
	}
}

// Dispatch supplies the controller's lease and delivery operations. Comments
// acknowledges its own rows because individual threads can fail independently.
type Dispatch struct {
	Claim        func(context.Context, string) (domain.InboxItem, error)
	EnqueueHooks func(context.Context, []domain.InboxItem) error
	Done         func(context.Context, string, []domain.InboxItem)
	Events       func([]domain.InboxItem)
	Activity     func(context.Context, []domain.InboxItem)
	Comments     func(context.Context, string, []domain.InboxItem)
}

// DispatchAll drains up to 100 batches, yielding to other dispatchers between them.
func (s *Service) DispatchAll(ctx context.Context, holder string, d Dispatch) (int, error) {
	total := 0
	for range 100 {
		n, err := s.dispatchNext(ctx, holder, d)
		total += n
		if n == 0 || err != nil {
			return total, err
		}
	}
	return total, nil
}

func (s *Service) dispatchNext(ctx context.Context, holder string, d Dispatch) (int, error) {
	// Serialize from the first claim through delivery to preserve thread order.
	s.dispatchMu.Lock()
	defer s.dispatchMu.Unlock()
	var batch Batch
	claimed := 0
	for range 100 {
		it, err := d.Claim(ctx, holder)
		if errors.Is(err, domain.ErrNotFound) {
			break
		}
		if err != nil {
			return claimed, err
		}
		claimed++
		batch.Add(it)
	}
	if claimed == 0 {
		return 0, nil
	}
	// Hook enqueue must succeed before any row in the batch is acknowledged.
	if err := d.EnqueueHooks(ctx, batch.Webhooks); err != nil {
		return 0, err
	}
	d.Done(ctx, holder, batch.Webhooks)
	d.Events(batch.Webhooks)
	if len(batch.Activity) > 0 {
		d.Activity(ctx, batch.Activity)
		d.Done(ctx, holder, batch.Activity)
	}
	if len(batch.Comments) > 0 {
		d.Comments(ctx, holder, batch.Comments)
	}
	return claimed, nil
}
