package sessionrun

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"

	acp "github.com/coder/acp-go-sdk"
	host "github.com/gfx-labs/acphost/pkg/acphost"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
)

// End closes a session instead of retrying the host connection.
type End struct {
	Resolution, Reason string
	// Permanent marks a spawn error that will repeat (host.Permanent).
	Permanent bool
}

func (e End) Error() string { return "session ended: " + e.Resolution }

// Conversation drives ACP adoption, recovery and configuration across host
// connections. The controller owns shared state and revision-checked edits.
type Conversation struct {
	Dir           string
	Log           *slog.Logger
	SetID         func(string)
	ResetInjected func()
	Dropped       func(*acp.ClientSideConnection) error
	Edit          func(context.Context, func(*domain.SessionFields)) error
	Save          func(string, func(*domain.SessionFields))
	Recall        func(context.Context) (string, error)

	// Persist the marks, not the summary itself. After a restart the journal
	// or recall index supplies it again.
	RecoveryDue, SeedDue bool
	seed                 string
	Model, Effort        string
	skipped              map[string]bool
}

// Open initializes the connection, then starts or reopens the conversation.
// An adopted, initialized host already has the conversation in memory.
func (r *Conversation) Open(ctx context.Context, conn *acp.ClientSideConnection, cached json.RawMessage, fresh bool, fields domain.SessionFields, workingDir func() string) error {
	init, err := session.Initialize(ctx, conn, cached)
	if err != nil {
		// An OOM before initialize answered is final, not a restart.
		if cached == nil {
			select {
			case <-conn.Done():
				if d := r.Dropped(conn); errors.As(d, new(End)) {
					return d
				}
			default:
			}
		}
		return err
	}

	if ai := init.AgentInfo; ai != nil && (ai.Name != fields.AgentName || ai.Version != fields.AgentVersion) {
		if err := r.Edit(ctx, func(f *domain.SessionFields) {
			f.AgentName, f.AgentVersion = ai.Name, ai.Version
		}); err != nil {
			return err
		}
	}
	cwd := workingDir()
	r.SetID(fields.ACPSession)
	switch {
	case fields.ACPSession == "":
		ns, err := r.newConversation(ctx, conn, cwd)
		if err != nil {
			return err
		}
		return r.saveFields(ctx, ns.SessionId, ns.ConfigOptions)
	case fresh:
		r.RecoveryDue = true
		r.Save("record recovery note due", func(f *domain.SessionFields) { f.RecoveryDue = true })
		// acphost.Reopen decides between session/load and a new
		// conversation (#1271).
		initRaw := cached
		if initRaw == nil {
			if initRaw, err = json.Marshal(init); err != nil {
				return err
			}
		}
		return r.reopen(ctx, conn, initRaw, cwd, &fields)
	}

	return nil
}

// newConversation starts an empty ACP session, either the first or a replacement.
func (r *Conversation) newConversation(ctx context.Context, conn *acp.ClientSideConnection, cwd string) (acp.NewSessionResponse, error) {
	// The agent holds none of the old conversation: resend everything.
	r.ResetInjected()
	ns, err := conn.NewSession(ctx, acp.NewSessionRequest{Cwd: cwd, McpServers: []acp.McpServer{}})
	if err != nil {
		return ns, fmt.Errorf("session/new: %w", err)
	}
	return ns, nil
}

// adoptConversation makes the new ACP session id the session's conversation
// and queues summary, the earlier conversation's, for its first prompt.
func (r *Conversation) adoptConversation(ctx context.Context, fields *domain.SessionFields, id acp.SessionId, opts []acp.SessionConfigOption, summary, source string) error {
	if summary == "" {
		r.Log.WarnContext(ctx, "new conversation has no summary", "old", fields.ACPSession,
			"reason", "no journal frames and no indexed summary")
	}
	r.seed, r.SeedDue = summary, true
	r.Log.WarnContext(ctx, "started a new conversation", "old", fields.ACPSession, "new", id,
		"path", "new+summary", "summary_bytes", len(summary), "summary_source", source)
	return r.saveFields(ctx, id, opts)
}

// summarize builds the summary of the earlier conversation from the host
// journal, or from the summary indexed for recall when the journal is gone
// (JOB-14). source names which.
func (r *Conversation) summarize(ctx context.Context) (summary, source string) {
	frames, _, err := host.ReadJournal(filepath.Join(r.Dir, host.JournalFile), 0)
	if err != nil {
		r.Log.WarnContext(ctx, "read journal for summary", "err", err)
	}
	summary = host.Summarize(frames, host.DefaultSummaryBytes)
	if summary != "" {
		return summary, "journal"
	}
	s, err := r.Recall(ctx)
	if err != nil {
		r.Log.WarnContext(ctx, "load indexed journal summary", "err", err)
	}
	return ClipSummary(s, host.DefaultSummaryBytes), "recall index"
}

// Replace opens a new conversation, seeded with the journal
// summary, in place of one the agent rejected mid-session.
func (r *Conversation) Replace(ctx context.Context, conn *acp.ClientSideConnection, cwd string, fields domain.SessionFields) error {
	ns, err := r.newConversation(ctx, conn, cwd)
	if err != nil {
		return err
	}
	summary, source := r.summarize(ctx)
	return r.adoptConversation(ctx, &fields, ns.SessionId, ns.ConfigOptions, summary, source)
}

// saveFields edits only the conversation fields. The session snapshot
// from before session/new can predate a concurrent cordon, config override,
// journal shipment or other update. Persist the summary mark with the id.
func (r *Conversation) saveFields(ctx context.Context, id acp.SessionId, opts []acp.SessionConfigOption) error {
	r.SetID(string(id))
	return r.Edit(context.WithoutCancel(ctx), func(f *domain.SessionFields) {
		f.ACPSession = string(id)
		if r.SeedDue {
			f.SeedDue = true
		}
		noteAdvertised(f, opts)
	})
}

// TakeRecovery consumes the recovery note and summary for the next prompt.
func (r *Conversation) TakeRecovery(ctx context.Context) (bool, string) {
	resumed := r.RecoveryDue
	if resumed {
		r.RecoveryDue = false
		r.Save("clear recovery note due", func(f *domain.SessionFields) { f.RecoveryDue = false })
	}
	return resumed, r.TakeSeed(ctx)
}

// TakeSeed returns the journal summary the next prompt starts with, or "".
// After a controller restart only the stored mark is left: the summary is
// built again from the journal.
func (r *Conversation) TakeSeed(ctx context.Context) string {
	s, due := r.seed, r.SeedDue
	r.seed, r.SeedDue = "", false
	if !due {
		return s
	}
	r.Save("clear summary due", func(f *domain.SessionFields) { f.SeedDue = false })
	if s == "" {
		var source string
		s, source = r.summarize(ctx)
		r.Log.InfoContext(ctx, "rebuilt the summary of the earlier conversation after a restart", "summary_bytes", len(s), "summary_source", source)
	}
	return s
}
