package conversation

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// ChatPlan describes a validated management action. ResolveID is empty
// for an already closed escalation. Reopen is nil for an open session.
type ChatPlan struct {
	Session   domain.Ticket
	Parent    domain.Ticket
	Name      string
	ReplyMode string
	Prompt    string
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
		// Renaming a thread does not require global room-name uniqueness.
		checkUnique := true
		if p.Action == ActionRename && p.ID != "" {
			if existing, err := s.Get(ctx, p.ID); err == nil {
				if ef, err := domain.DecodeFields[domain.SessionFields](existing); err == nil && ef.ParentSession != "" {
					checkUnique = false
				}
			}
		}
		if checkUnique {
			list, err := s.List(ctx, store.Filter{Kind: domain.KindSession, Limit: math.MaxInt32})
			if err != nil {
				return plan, err
			}
			if err := CheckNameFree(list, p.ID, name); err != nil {
				return plan, err
			}
		}
		plan.Name = name
	}
	switch p.Action {
	case ActionNew:
		if err := ValidateAttachments(p.Attachments); err != nil {
			return plan, err
		}
		return plan, CheckNew(p)
	case ActionRoom:
		mode, err := CheckReplyMode(p.ReplyMode)
		if err != nil {
			return plan, err
		}
		if len(p.Prompt) > MaxText {
			return plan, fmt.Errorf("%w: room prompt must be at most %d bytes", domain.ErrInvalid, MaxText)
		}
		plan.ReplyMode = mode
		plan.Prompt = strings.TrimSpace(p.Prompt)
		if p.Text != "" || len(p.Attachments) > 0 {
			if err := ValidateAttachments(p.Attachments); err != nil {
				return plan, err
			}
			if err := CheckNew(p); err != nil {
				return plan, err
			}
		}
		return plan, nil
	case ActionThread:
		if p.ParentSession == "" {
			return plan, fmt.Errorf("%w: parent_session is required", domain.ErrInvalid)
		}
		parent, err := s.Get(ctx, p.ParentSession)
		if err != nil {
			return plan, err
		}
		if _, err := Target(parent); err != nil {
			return plan, err
		}
		if err := ValidateAttachments(p.Attachments); err != nil {
			return plan, err
		}
		if err := CheckNew(p); err != nil {
			return plan, err
		}
		plan.Parent = parent
		plan.Name = ThreadTitle(p.Name, p.Text)
		return plan, nil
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
	case ActionMode:
		mode, err := CheckReplyMode(p.ReplyMode)
		if err != nil {
			return plan, err
		}
		plan.ReplyMode = mode
		return plan, nil
	case ActionPrompt:
		if len(p.Prompt) > MaxText {
			return plan, fmt.Errorf("%w: room prompt must be at most %d bytes", domain.ErrInvalid, MaxText)
		}
		plan.Prompt = strings.TrimSpace(p.Prompt)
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
