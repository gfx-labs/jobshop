package sessionrun

import (
	"context"
	"maps"
	"slices"

	acp "github.com/coder/acp-go-sdk"
	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
)

// ConfigFailed ends a session whose agent refused a configured
// option (#304): a turn on the wrong model must not run silently.
const ConfigFailed = "config_failed"

// noteAdvertised records what a session/new or session/load returned. The
// agent process is new, so every configured option is set again.
func noteAdvertised(f *domain.SessionFields, opts []acp.SessionConfigOption) {
	ids, cur := session.Advertised(opts)
	f.ConfigIDs = ids
	f.Options = nil
	f.Model, f.Effort = cur[config.OptionModel], cur[config.OptionEffort]
}

// ApplyConfig sets every option whose wanted value differs from what the
// controller last set on the conversation. It runs only where no turn is
// running: after session/new or load, and between turns in work. An id the
// agent did not advertise is logged once per session and skipped. A set
// that fails twice ends the session config_failed.
func (r *Conversation) ApplyConfig(ctx context.Context, conn *acp.ClientSideConnection, sid acp.SessionId, f domain.SessionFields, want map[string]string, changed func(id, old, value string)) error {
	maps.Copy(want, f.Override)
	for _, id := range slices.Sorted(maps.Keys(want)) {
		v := want[id]
		if f.Options[id] == v {
			continue
		}
		if !slices.Contains(f.ConfigIDs, id) {
			if !r.skipped[id] {
				if r.skipped == nil {
					r.skipped = map[string]bool{}
				}
				r.skipped[id] = true
				r.Log.WarnContext(ctx, "agent does not advertise config option, skipping", "option", id, "value", v, "advertised", f.ConfigIDs)
			}
			continue
		}
		res, err := session.SetOption(ctx, conn, sid, id, v, r.Log)
		if err != nil {
			if ctx.Err() != nil {
				return r.Dropped(conn)
			}
			return End{Resolution: ConfigFailed, Reason: err.Error()}
		}
		old := f.Options[id]
		ids, cur := session.Advertised(res.ConfigOptions)
		err = r.Edit(ctx, func(sf *domain.SessionFields) {
			if sf.Options == nil {
				sf.Options = map[string]string{}
			}
			sf.Options[id] = v
			if len(ids) > 0 {
				sf.ConfigIDs = ids
				sf.Model, sf.Effort = cur[config.OptionModel], cur[config.OptionEffort]
			}
			f = *sf
		})
		if err != nil {
			return err
		}
		r.Log.InfoContext(ctx, "session config option set", "option", id, "old", old, "new", v, "current", cur[id])
		changed(id, old, v)
	}
	r.Model, r.Effort = f.Model, f.Effort
	return nil
}
