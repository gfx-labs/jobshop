package conversation

import (
	"context"
	"encoding/json"
	"fmt"
	"math"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// ChatPlan describes a validated management action. ResolveID is empty
// for an already closed escalation. Reopen is nil for an open session.
type ChatPlan struct {
	Session   domain.Ticket
	Name      string
	ResolveID string
	Reopen    *store.Update
}

// PlanChat reads the sessions while the controller holds the chat lock.
// Keep that lock through the write so two requests cannot take one name.
func PlanChat(ctx context.Context, s ChatSource, cfg *config.Config, p rpc.ChatManageParams) (ChatPlan, error) {
	var plan ChatPlan
	if NeedsName(p.Action) {
		name, err := NormalizeName(p.Name)
		if err != nil {
			return plan, err
		}
		list, err := s.List(ctx, store.Filter{Kind: domain.KindSession, Limit: math.MaxInt32})
		if err != nil {
			return plan, err
		}
		if err := CheckNameFree(list, p.ID, name); err != nil {
			return plan, err
		}
		plan.Name = name
	}
	if p.Action == ActionNew {
		if err := ValidateAttachments(p.Attachments); err != nil {
			return plan, err
		}
		return plan, CheckNew(p)
	}
	t, err := s.Get(ctx, p.ID)
	if err != nil {
		return plan, err
	}
	f, err := Target(t)
	if err != nil {
		return plan, err
	}
	plan.Session = t
	switch p.Action {
	case ActionRename, ActionArchive:
		return plan, nil
	case ActionConvert:
		return plan, CheckConvert(t, f)
	case ActionResolve:
		id, err := ResolveTarget(f)
		if err != nil {
			return plan, err
		}
		target, err := s.Get(ctx, id)
		if err != nil {
			return plan, err
		}
		if err := CheckCurrent(target, t.ID); err != nil {
			return plan, err
		}
		if target.Status != domain.StatusClosed {
			plan.ResolveID = id
		}
	case ActionRestore:
		if t.Status != domain.StatusClosed {
			return plan, nil
		}
		if pool, ok := cfg.Pools[t.Pool]; !ok || !pool.Chat() {
			return plan, fmt.Errorf("%w: chat pool %q is no longer configured", domain.ErrInvalid, t.Pool)
		}
		if _, ok, err := OpenKeyed(ctx, s, f.Key); err != nil {
			return plan, err
		} else if ok {
			return plan, fmt.Errorf("%w: another session already uses this chat key", domain.ErrConflict)
		}
		Restore(&f)
		fields, err := json.Marshal(f)
		if err != nil {
			return plan, err
		}
		plan.Reopen = &store.Update{Reopen: true, Fields: fields, IfRevision: t.Revision}
	default:
		return plan, fmt.Errorf("%w: unknown chat action %q", domain.ErrInvalid, p.Action)
	}
	return plan, nil
}
