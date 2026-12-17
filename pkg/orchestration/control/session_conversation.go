package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"slices"

	acp "github.com/coder/acp-go-sdk"
	host "github.com/gfx-labs/acphost/pkg/acphost"
	"go.opentelemetry.io/otel/attribute"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/storage/journal"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// openConversation initializes the connection, then starts or reopens the
// conversation. An adopted, initialized host already has the conversation
// in memory.
func (r *runner) openConversation(ctx context.Context, conn *acp.ClientSideConnection, cached json.RawMessage, fresh bool, fields domain.SessionFields, t domain.Ticket) error {
	init, err := session.Initialize(ctx, conn, cached)
	if err != nil {
		// An OOM before initialize answered is final, not a restart.
		if cached == nil {
			select {
			case <-conn.Done():
				if d := r.dropped(conn); errors.As(d, new(sessionEnd)) {
					return d
				}
			default:
			}
		}
		return err
	}

	if ai := init.AgentInfo; ai != nil && (ai.Name != fields.AgentName || ai.Version != fields.AgentVersion) {
		if err := r.c.updateSessionFields(ctx, r.id, func(f *domain.SessionFields) {
			f.AgentName, f.AgentVersion = ai.Name, ai.Version
		}); err != nil {
			return err
		}
	}
	cwd := r.c.sessionCwd(t)
	r.setACPID(fields.ACPSession)
	switch {
	case fields.ACPSession == "":
		ns, err := r.newConversation(ctx, conn, cwd)
		if err != nil {
			return err
		}
		return r.saveConversationFields(ctx, ns.SessionId, ns.ConfigOptions)
	case fresh:
		r.recoveryDue = true
		r.saveOwn("record recovery note due", func(f *domain.SessionFields) { f.RecoveryDue = true })
		// acphost.Reopen decides between session/load and a new
		// conversation (#1271).
		initRaw := cached
		if initRaw == nil {
			if initRaw, err = json.Marshal(init); err != nil {
				return err
			}
		}
		return r.reopenConversation(ctx, conn, initRaw, cwd, &fields)
	}
	return nil
}

// newConversation starts an empty ACP session, either the first or a replacement.
func (r *runner) newConversation(ctx context.Context, conn *acp.ClientSideConnection, cwd string) (acp.NewSessionResponse, error) {
	// The agent holds none of the old conversation: resend everything.
	r.resetInjected()
	ns, err := conn.NewSession(ctx, acp.NewSessionRequest{Cwd: cwd, McpServers: []acp.McpServer{}})
	if err != nil {
		return ns, fmt.Errorf("session/new: %w", err)
	}
	return ns, nil
}

// adoptConversation makes the new ACP session id the session's conversation
// and queues summary, the earlier conversation's, for its first prompt.
func (r *runner) adoptConversation(ctx context.Context, fields *domain.SessionFields, id acp.SessionId, opts []acp.SessionConfigOption, summary, source string) error {
	if summary == "" {
		r.log.WarnContext(ctx, "new conversation has no summary", "old", fields.ACPSession,
			"reason", "no journal frames and no indexed summary")
	}
	r.seed, r.seedDue = summary, true
	r.log.WarnContext(ctx, "started a new conversation", "old", fields.ACPSession, "new", id,
		"path", "new+summary", "summary_bytes", len(summary), "summary_source", source)
	return r.saveConversationFields(ctx, id, opts)
}

// summarizeConversation builds the summary of the earlier conversation from
// the host journal, or from the summary indexed for recall when the journal
// is gone (JOB-14). source names which.
func (r *runner) summarizeConversation(ctx context.Context) (summary, source string) {
	frames, _, err := host.ReadJournal(filepath.Join(r.dir, host.JournalFile), 0)
	if err != nil {
		r.log.WarnContext(ctx, "read journal for summary", "err", err)
	}
	summary = host.Summarize(frames, host.DefaultSummaryBytes)
	if summary != "" {
		return summary, "journal"
	}
	s, err := journal.Load(ctx, r.c.store, r.id)
	if err != nil {
		r.log.WarnContext(ctx, "load indexed journal summary", "err", err)
	}
	return clipSummary(s, host.DefaultSummaryBytes), "recall index"
}

// replaceConversation recovers when an agent forgets the session mid-turn
// by opening a new conversation seeded with the journal summary.
func (r *runner) replaceConversation(ctx context.Context, conn *acp.ClientSideConnection) error {
	t, fields, err := r.c.loadSession(ctx, r.id)
	if err != nil {
		return err
	}
	ns, err := r.newConversation(ctx, conn, r.c.sessionCwd(t))
	if err != nil {
		return err
	}
	summary, source := r.summarizeConversation(ctx)
	return r.adoptConversation(ctx, &fields, ns.SessionId, ns.ConfigOptions, summary, source)
}

// saveConversationFields edits only the conversation fields. The session
// snapshot from before session/new can predate a concurrent cordon, config
// override, journal shipment or other update. Persist the summary mark with
// the id.
func (r *runner) saveConversationFields(ctx context.Context, id acp.SessionId, opts []acp.SessionConfigOption) error {
	r.setACPID(string(id))
	return r.c.updateSessionFields(context.WithoutCancel(ctx), r.id, func(f *domain.SessionFields) {
		f.ACPSession = string(id)
		if r.seedDue {
			f.SeedDue = true
		}
		noteAdvertised(f, opts)
	})
}

// takeRecovery consumes the recovery note and summary for the next prompt.
func (r *runner) takeRecovery(ctx context.Context) (bool, string) {
	resumed := r.recoveryDue
	if resumed {
		r.recoveryDue = false
		r.saveOwn("clear recovery note due", func(f *domain.SessionFields) { f.RecoveryDue = false })
	}
	return resumed, r.takeSeed(ctx)
}

// takeSeed returns the journal summary the next prompt starts with, or "".
// After a controller restart only the stored mark is left: the summary is
// built again from the journal.
func (r *runner) takeSeed(ctx context.Context) string {
	s, due := r.seed, r.seedDue
	r.seed, r.seedDue = "", false
	if !due {
		return s
	}
	r.saveOwn("clear summary due", func(f *domain.SessionFields) { f.SeedDue = false })
	if s == "" {
		var source string
		s, source = r.summarizeConversation(ctx)
		r.log.InfoContext(ctx, "rebuilt the summary of the earlier conversation after a restart", "summary_bytes", len(s), "summary_source", source)
	}
	return s
}

// noteAdvertised records what a session/new or session/load returned. The
// agent process is new, so every configured option is set again.
func noteAdvertised(f *domain.SessionFields, opts []acp.SessionConfigOption) {
	ids, cur := session.Advertised(opts)
	f.ConfigIDs = ids
	f.Options = nil
	f.Model, f.Effort = cur[config.OptionModel], cur[config.OptionEffort]
}

// applyConfig sets every option whose wanted value differs from what the
// controller last set on the conversation. It runs only where no turn is
// running: after session/new or load, and between turns in work. An id the
// agent did not advertise is logged once per session and skipped. A set
// that fails twice ends the session config_failed.
func (r *runner) applyConfig(ctx context.Context, conn *acp.ClientSideConnection) error {
	_, f, err := r.c.loadSession(ctx, r.id)
	if err != nil {
		return err
	}
	want := r.c.config().SessionOptions(r.pool, f.Agent)
	maps.Copy(want, f.Override)
	sid := r.acpID()
	for _, id := range slices.Sorted(maps.Keys(want)) {
		v := want[id]
		if f.Options[id] == v {
			continue
		}
		if !slices.Contains(f.ConfigIDs, id) {
			if !r.skippedOpts[id] {
				if r.skippedOpts == nil {
					r.skippedOpts = map[string]bool{}
				}
				r.skippedOpts[id] = true
				r.log.WarnContext(ctx, "agent does not advertise config option, skipping", "option", id, "value", v, "advertised", f.ConfigIDs)
			}
			continue
		}
		res, err := session.SetOption(ctx, conn, sid, id, v, r.log)
		if err != nil {
			if ctx.Err() != nil {
				return r.dropped(conn)
			}
			return sessionEnd{resolution: resolutionConfigFailed, reason: err.Error()}
		}
		old := f.Options[id]
		ids, cur := session.Advertised(res.ConfigOptions)
		err = r.c.updateSessionFields(ctx, r.id, func(sf *domain.SessionFields) {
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
		r.log.InfoContext(ctx, "session config option set", "option", id, "old", old, "new", v, "current", cur[id])
		r.lifecycle("config", attribute.String("jobshop.config.option", id),
			attribute.String("jobshop.config.old", old), attribute.String("jobshop.config.new", v))
		if r.c.events != nil {
			r.c.events.Publish([]rpc.Event{{
				Kind: rpc.EventKindSession, Op: rpc.OpSessionConfig, ID: r.id, Pool: r.pool,
				Option: id, Old: old, New: v, Time: r.c.now(),
			}})
		}
	}
	r.model, r.effort = f.Model, f.Effort
	return nil
}

// reopenCaller lets acphost.Reopen (#1271) talk through the typed acp-go
// connection. It keeps the config options of whichever of session/load or
// session/new succeeded, which Reopen's result does not carry.
type reopenCaller struct {
	ctx  context.Context
	conn *acp.ClientSideConnection

	loadOpts, newOpts []acp.SessionConfigOption
	// failed is the method of the last call, the one that returned an
	// error when Reopen fails.
	failed string
}

// Call implements acphost.Caller for the two methods Reopen sends once it
// has the initialize result; initialize is never sent, the caller passes it
// in ReopenOptions.Initialize.
func (a *reopenCaller) Call(method string, params any) (json.RawMessage, error) {
	a.failed = method
	b, err := json.Marshal(params)
	if err != nil {
		return nil, err
	}
	switch method {
	case "session/load":
		var req acp.LoadSessionRequest
		if err := json.Unmarshal(b, &req); err != nil {
			return nil, err
		}
		resp, err := a.conn.LoadSession(a.ctx, req)
		if err != nil {
			return nil, a.fail(err)
		}
		a.loadOpts = resp.ConfigOptions
		return json.RawMessage(`{}`), nil
	case "session/new":
		var req acp.NewSessionRequest
		if err := json.Unmarshal(b, &req); err != nil {
			return nil, err
		}
		resp, err := a.conn.NewSession(a.ctx, req)
		if err != nil {
			return nil, a.fail(err)
		}
		a.newOpts = resp.ConfigOptions
		return json.Marshal(resp)
	}
	return nil, fmt.Errorf("reopen: unexpected call %s", method)
}

// fail maps an acp-go error to what Reopen reads: an agent's JSON-RPC
// error becomes an *acphost.RPCError, which Reopen treats as the agent
// refusing the call (and falls back on a refused session/load). Anything
// else, and every error once the context is done, stays as it is: a
// transport error that Reopen returns without a fallback.
func (a *reopenCaller) fail(err error) error {
	var re *acp.RequestError
	if a.ctx.Err() != nil || !errors.As(err, &re) {
		return err
	}
	data, _ := json.Marshal(re.Data)
	if re.Data == nil {
		data = nil
	}
	return agentRefusal{rpc: &host.RPCError{Code: re.Code, Message: re.Message, Data: data}, err: err}
}

// agentRefusal is an agent's JSON-RPC error. It reads as the acp-go error,
// so logs keep the code and data, and unwraps to both it and the
// *acphost.RPCError Reopen looks for.
type agentRefusal struct {
	rpc *host.RPCError
	err error
}

func (e agentRefusal) Error() string   { return e.err.Error() }
func (e agentRefusal) Unwrap() []error { return []error{e.rpc, e.err} }

// reopenConversation reconnects the session to its conversation on a freshly
// started agent: session/load when the agent can, else (or when it refuses)
// a new conversation seeded with a summary of the old one. init is the
// agent's initialize result, already fetched. A cancelled ctx during
// session/load returns r.dropped(conn).
func (r *runner) reopenConversation(ctx context.Context, conn *acp.ClientSideConnection, init json.RawMessage, cwd string, fields *domain.SessionFields) error {
	call := &reopenCaller{ctx: ctx, conn: conn}
	res, err := host.Reopen(call, host.ReopenOptions{
		Initialize:   init,
		SessionID:    fields.ACPSession,
		Cwd:          cwd,
		Journal:      filepath.Join(r.dir, host.JournalFile),
		SummaryBytes: host.DefaultSummaryBytes,
		OnRefused: func(err error) {
			// A failed load would fail again on every respawn and end the
			// session as crashed; a new conversation keeps going.
			r.log.WarnContext(ctx, "session/load failed; falling back to a new conversation", "acp_session", fields.ACPSession, "err", err)
		},
		OnFallback: func() {
			// The agent holds none of the old conversation: resend everything.
			r.resetInjected()
			fields.Injected = nil
		},
	})
	if err != nil {
		if ctx.Err() != nil && call.failed == "session/load" {
			return r.dropped(conn)
		}
		return fmt.Errorf("%s: %w", call.failed, err)
	}
	if res.Loaded {
		if err := r.c.updateSessionFields(ctx, r.id, func(f *domain.SessionFields) { noteAdvertised(f, call.loadOpts) }); err != nil {
			return err
		}
		r.log.InfoContext(ctx, "resumed conversation", "acp_session", fields.ACPSession, "path", "load")
		return nil
	}
	summary, source := res.Seed, "journal"
	if summary == "" {
		// No journal frames: the summary indexed for recall (JOB-14).
		summary, source = r.summarizeConversation(ctx)
	}
	return r.adoptConversation(ctx, fields, acp.SessionId(res.SessionID), call.newOpts, summary, source)
}
