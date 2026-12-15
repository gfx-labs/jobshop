package sessionmanager

import (
	"context"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/sessionrun"
	"github.com/gfx-labs/jobshop/pkg/storage/journal"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// Tickets is the controller store surface used by session lifetimes and turns.
type Tickets interface {
	sessionrun.ScanReader
	journal.Store
	Update(context.Context, string, string, store.Update) (domain.Ticket, error)
	Claim(context.Context, string, string, time.Duration) (domain.Ticket, store.Claim, error)
	ClaimNext(context.Context, store.ClaimNext) (domain.Ticket, store.Claim, error)
	Heartbeat(context.Context, store.Claim, time.Duration) (store.Claim, error)
	Release(context.Context, string, string, *store.Claim, store.Outcome) (domain.Ticket, error)
	Expire(context.Context, string, string, string) ([]string, error)
	Record(context.Context, string, string, string, any) error
	Create(context.Context, string, store.NewTicket) (domain.Ticket, error)
	Close(context.Context, string, string, *store.Claim, string) (domain.Ticket, error)
	AddComment(context.Context, string, string, string) (domain.Comment, error)
	Comments(context.Context, string) ([]domain.Comment, error)
	History(context.Context, string) ([]store.HistoryEntry, error)
}

// BindStore binds store package helpers without handing runners the backend's
// lifecycle, resource configuration or other administration methods.
func BindStore(s store.Store) Tickets { return tickets{s} }

type tickets struct{ store.Store }

func (s tickets) Create(ctx context.Context, actor string, nt store.NewTicket) (domain.Ticket, error) {
	return store.Create(ctx, s.Store, actor, nt)
}

func (s tickets) Close(ctx context.Context, actor, id string, cl *store.Claim, resolution string) (domain.Ticket, error) {
	return store.Close(ctx, s.Store, actor, id, cl, resolution)
}

func (s tickets) AddComment(ctx context.Context, actor, id, body string) (domain.Comment, error) {
	return store.AddComment(ctx, s.Store, actor, id, body)
}

func (s tickets) Comments(ctx context.Context, id string) ([]domain.Comment, error) {
	return store.Comments(ctx, s.Store, id)
}

func (s tickets) History(ctx context.Context, id string) ([]store.HistoryEntry, error) {
	return store.History(ctx, s.Store, id)
}
