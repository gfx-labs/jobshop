package control

import (
	"context"
	"fmt"
	"maps"

	acp "github.com/coder/acp-go-sdk"
	"go.opentelemetry.io/otel/attribute"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func (r *runner) applyConfig(ctx context.Context, conn *acp.ClientSideConnection) error {
	_, f, err := r.c.loadSession(ctx, r.id)
	if err != nil {
		return err
	}
	want := r.c.config().SessionOptions(r.pool, f.Agent)
	return r.conversation.ApplyConfig(ctx, conn, r.acpID(), f, want, func(id, old, v string) {
		r.lifecycle("config", attribute.String("jobshop.config.option", id),
			attribute.String("jobshop.config.old", old), attribute.String("jobshop.config.new", v))
		r.c.events.Publish([]rpc.Event{{
			Kind: rpc.EventKindSession, Op: rpc.OpSessionConfig, ID: r.id, Pool: r.pool,
			Option: id, Old: old, New: v, Time: r.c.now(),
		}})
	})
}

// updateSessionFields applies fn to a session's fields with a revision
// check, retrying on a concurrent change.
func (c *Controller) updateSessionFields(ctx context.Context, id string, fn func(*domain.SessionFields)) error {
	return c.editSession(ctx, context.WithoutCancel(ctx), "controller", id, fn)
}

// sessionConfigRPC sets or resets a session's option override; the
// runner applies it between turns.
func (c *Controller) sessionConfigRPC(ctx context.Context, sc scope, p rpc.SessionConfigParams) (any, error) {
	if err := c.requireGrant(sc, "session-config", "session config"); err != nil {
		return nil, err
	}
	if _, err := c.openSessionTicket(ctx, p.ID); err != nil {
		return nil, err
	}
	if !p.Reset && len(p.Options) == 0 {
		return nil, fmt.Errorf("%w: give options (model=<value>) or reset", domain.ErrInvalid)
	}
	opts := map[string]string{}
	for k, v := range p.Options {
		if k == "" || v == "" {
			return nil, fmt.Errorf("%w: option %q=%q: id and value are required", domain.ErrInvalid, k, v)
		}
		if k == "effort" {
			k = config.OptionEffort
		}
		opts[k] = v
	}
	err := c.updateSessionFields(ctx, p.ID, func(f *domain.SessionFields) {
		if p.Reset {
			// Back to the pool's values: clear what was set so applyConfig
			// sets the pool's value again.
			for k := range f.Override {
				delete(f.Options, k)
			}
			f.Override = nil
		}
		if len(opts) > 0 {
			if f.Override == nil {
				f.Override = map[string]string{}
			}
			maps.Copy(f.Override, opts)
		}
	})
	if err != nil {
		return nil, err
	}
	c.log.InfoContext(ctx, "session config override", "session", p.ID, "options", opts, "reset", p.Reset, "by", sc.actor)
	c.super.wakeRunner(p.ID)
	return c.sessionInfo(ctx, p.ID)
}
