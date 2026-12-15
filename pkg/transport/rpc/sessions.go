package rpc

import (
	"fmt"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
)

// Resolve normalizes the agent and repository to the pool's spelling.
// Otherwise a keyed session would claim nothing and use the default checkout.
func (p *SessionNewParams) Resolve(cfg *config.Config) error {
	if p.Pool != "" && p.Agent == "" {
		p.Agent = cfg.Pools[p.Pool].Agent
	}
	if p.Repo != "" {
		repo := cfg.Pools[p.Pool].RepoKey(p.Repo)
		if repo == "" {
			return fmt.Errorf("%w: pool %q has no repos entry %q", domain.ErrInvalid, p.Pool, p.Repo)
		}
		p.Repo = repo
	}
	return nil
}

// SessionSelection distinguishes a closed-session query from an all-session
// listing, which also checks for live hosts without an open ticket.
type SessionSelection struct {
	Statuses  []domain.Status
	EndedOnly bool
	state     string
	cutoff    time.Time
}

// Selection validates session filters and resolves relative times.
func (p SessionListParams) Selection(now time.Time) (SessionSelection, error) {
	if p.Since < 0 {
		return SessionSelection{}, fmt.Errorf("%w: since must not be negative", domain.ErrInvalid)
	}
	q := SessionSelection{state: p.State, EndedOnly: p.State != "" || p.Since > 0}
	switch {
	case q.EndedOnly:
		q.Statuses = []domain.Status{domain.StatusClosed}
	case p.All:
		q.Statuses = []domain.Status{""}
	default:
		q.Statuses = []domain.Status{domain.StatusOpen, domain.StatusInProgress}
	}
	if p.Since > 0 {
		q.cutoff = now.Add(-p.Since)
	}
	return q, nil
}

// Matches applies the resolved filters to a session ticket.
func (q SessionSelection) Matches(t domain.Ticket) bool {
	return (q.state == "" || q.state == t.Resolution) && (q.cutoff.IsZero() || !t.ClosedAt.Before(q.cutoff))
}

// LiveSessionInfo projects a session's ticket and held work. Control fills
// the process, journal and redacted tool details from the live host.
func LiveSessionInfo(id string, sess *domain.Ticket, held []domain.Ticket) SessionInfo {
	info := SessionInfo{ID: id}
	var sessTicket domain.Ticket
	if sess != nil {
		sessTicket = *sess
		info.Ticket = sess
		if f, err := domain.DecodeFields[domain.SessionFields](sessTicket); err == nil {
			info.DisplayName = f.DisplayName
			info.Suspended, info.Parked = f.Suspended, f.Parked
			if f.Cordoned != nil {
				info.Cordon = f.Cordoned.Reason
			}
			info.Model, info.Effort, info.Override = f.Model, f.Effort, f.Override
			if f.AgentName != "" {
				info.Agent = &AgentInfo{Name: f.AgentName, Version: f.AgentVersion}
			}
		}
	}
	if len(held) > 0 {
		info.Current = held[0].ID
	}
	if info.DisplayName == "" {
		info.DisplayName = defaultDisplayName(sessTicket, held)
	}
	return info
}

// defaultDisplayName labels a session with no name of its own (#626):
// its pool and the title of the ticket it works, else its ticket title.
func defaultDisplayName(sess domain.Ticket, held []domain.Ticket) string {
	if len(held) > 0 && held[0].Title != "" {
		if sess.Pool != "" {
			return sess.Pool + ": " + held[0].Title
		}
		return held[0].Title
	}
	return sess.Title
}

// ClosedSessionInfo is a closed session's list entry from its ticket
// alone: its host is stopped, so the saved Ended state is current.
func ClosedSessionInfo(t domain.Ticket) SessionInfo {
	info := SessionInfo{ID: t.ID, Ticket: &t}
	if f, err := domain.DecodeFields[domain.SessionFields](t); err == nil {
		info.DisplayName = f.DisplayName
		info.Model, info.Effort, info.Override = f.Model, f.Effort, f.Override
		if e := f.Ended; e != nil {
			info.HostPid, info.Seq, info.SeqTime, info.Exit = e.HostPid, e.Seq, e.SeqTime, e.Exit
		}
	}
	if info.DisplayName == "" {
		info.DisplayName = defaultDisplayName(t, nil)
	}
	return info
}
