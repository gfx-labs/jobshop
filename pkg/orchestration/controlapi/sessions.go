package controlapi

import (
	"context"
	"fmt"
	"maps"
	"math"
	"os"
	"slices"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func (c *Service) sessionNew(ctx context.Context, sc rpc.Whoami, p rpc.SessionNewParams) (any, error) {
	if err := RequireAdmin(sc, "session new"); err != nil {
		return nil, err
	}
	proj, err := c.Project(sc, p.Project)
	if err != nil {
		return nil, err
	}
	cfg := c.Config()
	if p.Pool != "" {
		if err := c.HumanSlot(ctx, cfg, p.Pool); err != nil {
			return nil, err
		}
	}
	if err := p.Resolve(cfg); err != nil {
		return nil, err
	}
	t, err := c.NewSession(ctx, cfg, sc.Actor, proj, p)
	if err != nil {
		return nil, err
	}
	return rpc.SessionNewResult{Ticket: t, Socket: c.SocketPath(t.ID)}, nil
}

// SessionList joins session tickets with the live state of their session
// directories, so store and processes can be compared (plan 8.4 item 5).
func (c *Service) SessionList(ctx context.Context, sc rpc.Whoami, p rpc.SessionListParams) (any, error) {
	return c.sessionListData(ctx, sc, p)
}

func (c *Service) sessionListData(ctx context.Context, sc rpc.Whoami, p rpc.SessionListParams) ([]rpc.SessionInfo, error) {
	if err := c.RequireGrant(sc, "session-list", "session list"); err != nil {
		return nil, err
	}
	q, err := p.Selection(c.Now())
	if err != nil {
		return nil, err
	}
	var tickets []domain.Ticket
	for _, s := range q.Statuses {
		ts, err := c.Store.List(ctx, store.Filter{Kind: domain.KindSession, Status: s, Limit: store.NoLimit})
		if err != nil {
			return nil, err
		}
		tickets = append(tickets, ts...)
	}

	// One query for what every session holds, not one per session.
	inProgress, err := c.Store.List(ctx, store.Filter{Status: domain.StatusInProgress, Limit: math.MaxInt32})
	if err != nil {
		return nil, err
	}
	held := map[string][]domain.Ticket{}
	for _, t := range inProgress {
		if t.Holder != "" {
			held[t.Holder] = append(held[t.Holder], t)
		}
	}

	var open []domain.Ticket
	if !q.EndedOnly {
		for _, t := range tickets {
			if t.Status != domain.StatusClosed {
				open = append(open, t)
			}
		}
	}
	// Housekeeping walks the session directories (JOB-32); a
	// request only rechecks the hosts it found.
	orphans := map[string]bool{}
	for _, id := range c.ScannedOrphans(ctx, open) {
		orphans[id] = true
	}

	out := []rpc.SessionInfo{}
	for _, t := range tickets {
		if !q.Matches(t) {
			continue
		}
		var info rpc.SessionInfo
		if t.Status == domain.StatusClosed && !orphans[t.ID] {
			// Its host is stopped: the state saved at the end is current.
			info = rpc.ClosedSessionInfo(t)
		} else {
			info = c.SessionInfoOf(t.ID, &t, held[t.ID])
		}
		// A closed ticket whose host still runs is a leak too.
		info.Orphan = t.Status == domain.StatusClosed && info.Alive
		delete(orphans, t.ID)
		out = append(out, info)
	}
	if q.EndedOnly {
		return out, nil
	}

	for _, id := range slices.Sorted(maps.Keys(orphans)) {
		if !c.HostAlive(c.Root.SessionDir(id)) {
			continue
		}
		info, err := c.SessionInfo(ctx, id)
		if err != nil {
			return nil, err
		}
		if t, err := c.Store.Get(ctx, id); err == nil {
			info.Ticket = &t
			if t.Kind == domain.KindSession && t.Status != domain.StatusClosed {
				continue // opened since the pass
			}
		}
		info.Orphan = true
		out = append(out, info)
	}
	return out, nil
}

// SessionInfo reads the live state of one session directory.
func (c *Service) SessionInfo(ctx context.Context, id string) (rpc.SessionInfo, error) {
	var sess *domain.Ticket
	if t, err := c.Store.Get(ctx, id); err == nil {
		sess = &t
	}
	held, err := c.Store.List(ctx, store.Filter{Holder: id, Status: domain.StatusInProgress})
	if err != nil {
		return rpc.SessionInfo{ID: id}, err
	}
	return c.SessionInfoOf(id, sess, held), nil
}

// sessionRestart stops a session's host so its driver respawns it with a
// freshly built spec and resumes the conversation (plan 8.4). The
// session's claims are kept and it is not counted as a crash.
func (c *Service) sessionRestart(ctx context.Context, sc rpc.Whoami, p rpc.SessionRestartParams) (any, error) {
	if err := c.RequireGrant(sc, "session-restart", "session restart"); err != nil {
		return nil, err
	}
	if p.ID == "" {
		return nil, fmt.Errorf("%w: session id is required", domain.ErrInvalid)
	}
	if _, err := c.OpenSessionTicket(ctx, p.ID); err != nil {
		return nil, err
	}
	restart, err := c.RestartRunner(p.ID)
	if err != nil {
		return nil, err
	}
	c.Log.InfoContext(ctx, "session restart requested", "session", p.ID, "now", p.Now)
	restart(p.Now)
	return rpc.SessionRestartResult{ID: p.ID, HostPid: c.HostPID(c.Root.SessionDir(p.ID)), Now: p.Now}, nil
}

// sessionCancel cancels the running turn of a controller-driven session
// (#535). Nothing is sent; messages already queued are delivered next.
func (c *Service) sessionCancel(ctx context.Context, sc rpc.Whoami, p rpc.IDParams) (any, error) {
	if err := RequireAdmin(sc, "session cancel"); err != nil {
		return nil, err
	}
	if p.ID == "" {
		return nil, fmt.Errorf("%w: session id is required", domain.ErrInvalid)
	}
	cancelled, err := c.CancelTurn(p.ID)
	if err != nil {
		return nil, err
	}
	if !cancelled {
		return rpc.SessionCancelResult{ID: p.ID}, nil
	}
	c.Log.InfoContext(ctx, "session cancel requested", "session", p.ID)
	return rpc.SessionCancelResult{ID: p.ID, Cancelled: true}, nil
}

// sessionReap stops orphaned hosts (the startup reapOrphans rule) and, with
// Closed, deletes old closed sessions' directories (plan 8.4 item 5). An
// open session is never touched: only closed tickets' directories are
// removed, and only after their host is dead.
func (c *Service) sessionReap(ctx context.Context, sc rpc.Whoami, p rpc.SessionReapParams) (any, error) {
	if err := RequireAdmin(sc, "session reap"); err != nil {
		return nil, err
	}
	if p.OlderThan <= 0 {
		p.OlderThan = 24 * time.Hour
	}
	res := rpc.SessionReapResult{Stopped: []string{}, Removed: []string{}, DryRun: p.DryRun}
	open, err := c.Store.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen})
	if err != nil {
		return nil, err
	}
	for _, id := range c.Orphans(ctx, open) {
		if !p.DryRun {
			c.Log.WarnContext(ctx, "stopping orphaned host", "session", id)
			c.StopHost(c.Root.SessionDir(id))
		}
		res.Stopped = append(res.Stopped, id)
	}
	if !p.Closed {
		return res, nil
	}
	closed, err := c.Store.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusClosed})
	if err != nil {
		return nil, err
	}
	cutoff := c.Now().Add(-p.OlderThan)
	for _, t := range closed {
		dir := c.Root.SessionDir(t.ID)
		if t.ClosedAt.IsZero() || t.ClosedAt.After(cutoff) {
			continue
		}
		if _, err := os.Stat(dir); err != nil {
			continue
		}
		// Still alive after the stop above means stopHost could not end it;
		// leave it for a later run rather than delete under a live host.
		if !p.DryRun && c.HostAlive(dir) {
			c.Log.WarnContext(ctx, "reap: host still alive, keeping dir", "session", t.ID)
			continue
		}
		if !p.DryRun {
			c.RemoveWorktree(c.Config(), t, "session reap")
			c.Log.WarnContext(ctx, "reap: removing session dir", "session", t.ID, "dir", dir)
			if err := os.RemoveAll(c.AttachmentDir(t.ID)); err != nil {
				return res, err
			}
			if err := os.RemoveAll(dir); err != nil {
				return res, fmt.Errorf("remove %s: %w", dir, err)
			}
		}
		res.Removed = append(res.Removed, t.ID)
	}
	return res, nil
}
