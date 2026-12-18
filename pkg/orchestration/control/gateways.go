package control

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func (c *Controller) publishGatewayChange(sessionID string) {
	if c.events != nil {
		c.events.Publish([]rpc.Event{{Kind: rpc.EventKindState, ID: sessionID}})
	}
}

func (c *Controller) roomBindingList(ctx context.Context, sc scope, p rpc.RoomBindingListParams) (any, error) {
	if err := requireAdmin(sc, "room binding list"); err != nil {
		return nil, err
	}
	if p.Session != "" {
		t, err := c.store.Get(ctx, p.Session)
		if err != nil {
			return nil, err
		}
		if !sc.sees(t.Project) {
			return nil, sc.notIn(t.Project)
		}
	}
	list, err := conversation.ListBindings(ctx, c.store, p.Session, p.Gateway, p.Channel, "")
	if err != nil {
		return nil, err
	}
	if sc.projects == nil {
		return list, nil
	}
	// Filter to sessions visible in the caller's project scope.
	vis := map[string]bool{}
	out := make([]domain.RoomBinding, 0, len(list))
	for _, b := range list {
		ok, cached := vis[b.Session]
		if !cached {
			t, err := c.store.Get(ctx, b.Session)
			ok = err == nil && sc.sees(t.Project)
			vis[b.Session] = ok
		}
		if ok {
			out = append(out, b)
		}
	}
	return out, nil
}

func requireFullAdmin(sc scope, what string) error {
	if !sc.isAdmin() {
		return forbidden("%s requires admin role", what)
	}
	return nil
}

// isRoomConfigAction reports whether a chat.manage action configures a room
// (creating, changing mode/prompt, binding/unbinding gateways, or renaming,
// archiving, or restoring a room), all of which require the admin role.
func isRoomConfigAction(action string, targetIsRoom bool) bool {
	switch action {
	case conversation.ActionRoom, conversation.ActionMode, conversation.ActionPrompt,
		conversation.ActionBind, conversation.ActionUnbind:
		return true
	case conversation.ActionRename, conversation.ActionArchive, conversation.ActionRestore:
		return targetIsRoom
	default:
		return false
	}
}

func (c *Controller) roomBindingPut(ctx context.Context, sc scope, p rpc.RoomBindingPutParams) (any, error) {
	if err := requireFullAdmin(sc, "room binding put"); err != nil {
		return nil, err
	}
	t, err := c.openSessionTicket(ctx, p.Session)
	if err != nil {
		return nil, err
	}
	if !sc.sees(t.Project) {
		return nil, sc.notIn(t.Project)
	}
	if _, err := conversation.Target(t); err != nil {
		return nil, err
	}
	b := domain.RoomBinding{
		Gateway:     strings.TrimSpace(p.Gateway),
		Channel:     strings.TrimSpace(p.Channel),
		Session:     t.ID,
		Label:       strings.TrimSpace(p.Label),
		Direction:   strings.TrimSpace(p.Direction),
		RelayHumans: p.RelayHumans,
		Source:      domain.BindingSourceDynamic,
		Meta:        p.Meta,
		CreatedBy:   sc.actor,
	}
	saved, err := conversation.UpsertBinding(ctx, c.store, b, c.now(), false)
	if err != nil {
		return nil, err
	}
	_ = c.store.Record(ctx, sc.actor, t.ID, "room_bind", saved)
	c.publishGatewayChange(t.ID)
	return saved, nil
}

func (c *Controller) roomBindingDelete(ctx context.Context, sc scope, p rpc.RoomBindingDeleteParams) (any, error) {
	if err := requireFullAdmin(sc, "room binding delete"); err != nil {
		return nil, err
	}
	gw := strings.TrimSpace(p.Gateway)
	ch := strings.TrimSpace(p.Channel)
	if gw == "" || ch == "" {
		return nil, fmt.Errorf("%w: gateway and channel are required", domain.ErrInvalid)
	}
	existing, err := conversation.GetBinding(ctx, c.store, gw, ch)
	if errors.Is(err, domain.ErrNotFound) {
		return rpc.DeleteResult{Removed: false}, nil
	}
	if err != nil {
		return nil, err
	}
	if p.Session != "" && existing.Session != p.Session {
		return nil, fmt.Errorf("%w: binding %s belongs to session %s, not %s", domain.ErrConflict, existing.Key(), existing.Session, p.Session)
	}
	if t, err := c.store.Get(ctx, existing.Session); err == nil && !sc.sees(t.Project) {
		return nil, sc.notIn(t.Project)
	}
	removed, err := conversation.DeleteBinding(ctx, c.store, gw, ch, p.Session)
	if err != nil {
		return nil, err
	}
	if removed {
		_ = c.store.Record(ctx, sc.actor, existing.Session, "room_unbind", map[string]string{"gateway": gw, "channel": ch})
		c.publishGatewayChange(existing.Session)
	}
	return rpc.DeleteResult{Removed: removed}, nil
}

func (c *Controller) gatewayList(ctx context.Context, sc scope, p rpc.GatewayListParams) (any, error) {
	if err := requireFullAdmin(sc, "gateway list"); err != nil {
		return nil, err
	}
	return conversation.ListGateways(ctx, c.store, strings.TrimSpace(p.Kind))
}

func (c *Controller) gatewayPut(ctx context.Context, sc scope, p rpc.GatewayPutParams) (any, error) {
	if err := requireFullAdmin(sc, "gateway put"); err != nil {
		return nil, err
	}
	saved, err := conversation.UpsertGateway(ctx, c.store, p, sc.actor, c.now())
	if err != nil {
		return nil, err
	}
	c.publishGatewayChange("")
	return saved, nil
}

func (c *Controller) gatewayDelete(ctx context.Context, sc scope, p rpc.GatewayDeleteParams) (any, error) {
	if err := requireFullAdmin(sc, "gateway delete"); err != nil {
		return nil, err
	}
	removed, err := conversation.DeleteGateway(ctx, c.store, strings.TrimSpace(p.Name))
	if err != nil {
		return nil, err
	}
	if removed {
		c.publishGatewayChange("")
	}
	return rpc.DeleteResult{Removed: removed}, nil
}

func (c *Controller) gatewayStateGet(ctx context.Context, sc scope, p rpc.GatewayStateGetParams) (any, error) {
	if err := requireFullAdmin(sc, "gateway state get"); err != nil {
		return nil, err
	}
	return conversation.GetGatewayState(ctx, c.store, strings.TrimSpace(p.Gateway), strings.TrimSpace(p.Scope))
}

func (c *Controller) gatewayStateSet(ctx context.Context, sc scope, p rpc.GatewayStateSetParams) (any, error) {
	if err := requireFullAdmin(sc, "gateway state set"); err != nil {
		return nil, err
	}
	return conversation.SetGatewayState(ctx, c.store, p, c.now())
}

func (c *Controller) gatewayStateList(ctx context.Context, sc scope, p rpc.GatewayStateListParams) (any, error) {
	if err := requireFullAdmin(sc, "gateway state list"); err != nil {
		return nil, err
	}
	return conversation.ListGatewayStates(ctx, c.store, strings.TrimSpace(p.Gateway), strings.TrimSpace(p.Session), strings.TrimSpace(p.Channel))
}

func (c *Controller) gatewayStateDelete(ctx context.Context, sc scope, p rpc.GatewayStateGetParams) (any, error) {
	if err := requireFullAdmin(sc, "gateway state delete"); err != nil {
		return nil, err
	}
	removed, err := conversation.DeleteGatewayState(ctx, c.store, strings.TrimSpace(p.Gateway), strings.TrimSpace(p.Scope))
	if err != nil {
		return nil, err
	}
	return rpc.DeleteResult{Removed: removed}, nil
}

// reconcileRooms syncs declarative rooms: entries from jobshop.yaml into the
// database (session tickets + source=config room_bindings) without touching
// dynamically added rooms or source=dynamic bindings.
func (c *Controller) reconcileRooms(ctx context.Context, cfg *config.Config) {
	c.chatMu.Lock()
	defer c.chatMu.Unlock()

	wantedBindings := map[string]bool{}
	changed := false

	for _, id := range slices.Sorted(maps.Keys(cfg.Rooms)) {
		rc := cfg.Rooms[id]
		poolCfg, ok := cfg.Pools[rc.Pool]
		if !ok || !poolCfg.Chat() {
			continue
		}
		key := rc.EffectiveKey(id)
		name := rc.EffectiveName(id)
		mode, err := conversation.CheckReplyMode(rc.ReplyMode)
		if err != nil {
			c.log.WarnContext(ctx, "reconcile room: invalid reply_mode", "room", id, "err", err)
			continue
		}
		prompt := strings.TrimSpace(rc.Prompt)

		sess, exists, err := conversation.OpenKeyed(ctx, c.store, key)
		if err != nil {
			c.log.WarnContext(ctx, "reconcile room: lookup failed", "room", id, "key", key, "err", err)
			continue
		}
		if !exists {
			sess, err = c.newSuspendedRoom(ctx, cfg, "controller", poolCfg.Project, rc.Pool, poolCfg.Agent, key, name, mode, prompt)
			if err != nil {
				c.log.WarnContext(ctx, "reconcile room: create failed", "room", id, "key", key, "err", err)
				continue
			}
			changed = true
		} else {
			sf, _ := domain.DecodeFields[domain.SessionFields](sess)
			if !sf.Room || !sf.Named || sf.DisplayName != name || sf.ReplyMode != mode || sf.Prompt != prompt {
				if err := c.updateSessionFields(ctx, sess.ID, func(f *domain.SessionFields) {
					f.Room, f.Named, f.DisplayName, f.ReplyMode, f.Prompt = true, true, name, mode, prompt
				}); err != nil {
					c.log.WarnContext(ctx, "reconcile room: update failed", "room", id, "session", sess.ID, "err", err)
				} else {
					changed = true
				}
			}
		}

		for _, bc := range rc.Bindings {
			rb := domain.RoomBinding{
				Gateway:     strings.TrimSpace(bc.Gateway),
				Channel:     strings.TrimSpace(bc.Channel),
				Session:     sess.ID,
				Label:       strings.TrimSpace(bc.Label),
				Direction:   strings.TrimSpace(bc.Direction),
				RelayHumans: bc.RelayHumans,
				Source:      domain.BindingSourceConfig,
				Meta:        bc.Meta,
				CreatedBy:   "controller",
			}
			wantedBindings[rb.Key()] = true
			if _, err := conversation.UpsertBinding(ctx, c.store, rb, c.now(), true); err != nil {
				c.log.WarnContext(ctx, "reconcile room binding failed", "room", id, "binding", rb.Key(), "err", err)
			} else {
				changed = true
			}
		}
	}

	// Prune stale config-managed bindings that were removed from jobshop.yaml.
	existingConfig, err := conversation.ListBindings(ctx, c.store, "", "", "", domain.BindingSourceConfig)
	if err != nil {
		c.log.WarnContext(ctx, "reconcile room bindings: list failed", "err", err)
		return
	}
	for _, b := range existingConfig {
		if wantedBindings[b.Key()] {
			continue
		}
		if removed, err := conversation.DeleteBinding(ctx, c.store, b.Gateway, b.Channel, ""); err != nil {
			c.log.WarnContext(ctx, "reconcile room bindings: prune failed", "binding", b.Key(), "err", err)
		} else if removed {
			changed = true
		}
	}
	if changed {
		c.publishGatewayChange("")
	}
}
