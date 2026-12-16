// Package gateway is the A2A gateway (#547): it mirrors escalation
// tickets to another agent. The Matrix and Discord chat gateways were
// removed on 2026-11-06; Desk is the operator UI.
package gateway

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// EscalationLabel marks escalation tickets.
const EscalationLabel = "needs-human"

// MetaPack is the ticket meta pack the gateway writes.
const MetaPack = "gateway"

// Controller is the part of the admin API the gateway uses.
type Controller = rpc.Caller

// Escalation is meta.gateway on an escalation ticket.
type Escalation struct {
	// A2A is each A2A gateway's conversation on this ticket, by gateway
	// name (#547).
	A2A map[string]*A2AState `json:"a2a,omitempty"`
}

// chatMeta is meta.escalation, the controller's escalation chat (#379).
type chatMeta struct {
	Key     string `json:"key"`
	Pool    string `json:"pool"`
	Session string `json:"session"`
}

func metaChat(t domain.Ticket) (chatMeta, bool) {
	c, ok := domain.DecodeMeta[chatMeta](t.Meta, domain.MetaEscalation)
	return c, ok && c.Key != "" && c.Session != ""
}

// updateGatewayMeta reads the ticket, lets fn change its meta.gateway, and
// writes it conditional on the revision read, retrying on conflicts (the
// session claiming or commenting moves the revision). e holds what was
// read even when ok is false, so a writer keeps fields it does not own.
func updateGatewayMeta(ctx context.Context, ctl Controller, id string, fn func(t domain.Ticket, e *Escalation, ok bool) error) (domain.Ticket, error) {
	for attempt := 0; ; attempt++ {
		r, err := rpc.Call[rpc.ShowResult](ctx, ctl, rpc.MethodTicketShow, rpc.IDParams{ID: id})
		if err != nil {
			return domain.Ticket{}, err
		}
		t := r.Ticket
		e, ok := metaEscalationAny(t)
		if err := fn(t, &e, ok); err != nil {
			return t, err
		}
		m := domain.MetaMap(t.Meta)
		m[MetaPack], _ = json.Marshal(e)
		mb, err := json.Marshal(m)
		if err != nil {
			return t, err
		}
		t, err = rpc.Call[domain.Ticket](ctx, ctl, rpc.MethodTicketUpdate, rpc.UpdateParams{ID: id, Meta: mb, IfRevision: t.Revision})
		if errors.Is(err, domain.ErrConflict) && attempt < 5 {
			continue
		}
		return t, err
	}
}
