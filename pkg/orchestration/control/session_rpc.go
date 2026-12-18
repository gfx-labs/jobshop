package control

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"math"
	"os"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"go.opentelemetry.io/otel/metric"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

const (
	// grantSessionClose lets a pool close sessions in its project.
	grantSessionClose = "session-close"
	// maxDisplayName caps a session display name, in runes.
	maxDisplayName = 120
)

// sessionCloseRPC ends a session now and frees its slot (JOB-111). The
// runner and host stop first (a running turn is cancelled), so nothing is
// claimed after the held list is read. Claimed tickets are handed back to
// their pool, or to p.Handoff, which reopens them without counting a step
// failure; endSession then unassigns anything left. The session ticket,
// journal and worktree history stay as for any ended session.
func (c *Controller) sessionCloseRPC(ctx context.Context, sc scope, p rpc.SessionCloseParams) (any, error) {
	if err := c.requireGrant(sc, grantSessionClose, "session close"); err != nil {
		return nil, err
	}
	if p.ID == "" {
		return nil, fmt.Errorf("%w: session id is required", domain.ErrInvalid)
	}
	if p.ID == sc.session {
		// stopRunner would wait for the turn that is making this call.
		return nil, fmt.Errorf("%w: a session cannot close itself; close or release its ticket instead", domain.ErrInvalid)
	}
	t, err := c.store.Get(ctx, p.ID)
	if err != nil {
		return nil, err
	}
	if t.Kind != domain.KindSession {
		return nil, fmt.Errorf("%w: %s is a %s, not a session", domain.ErrInvalid, p.ID, t.Kind)
	}
	if !sc.sees(t.Project) {
		return nil, sc.notIn(t.Project)
	}
	if t.Status == domain.StatusClosed {
		return nil, fmt.Errorf("%w: session %s", domain.ErrClosed, p.ID)
	}
	cfg := c.config()
	if p.Handoff != "" {
		if _, ok := cfg.Pools[p.Handoff]; !ok {
			return nil, fmt.Errorf("%w: unknown pool %q", domain.ErrInvalid, p.Handoff)
		}
	}
	if p.DryRun {
		held, err := c.heldBy(ctx, p.ID, p.Handoff)
		if err != nil {
			return nil, err
		}
		return rpc.SessionCloseResult{ID: p.ID, DryRun: true, Held: held}, nil
	}

	c.log.InfoContext(ctx, "session close requested", "session", p.ID, "by", sc.actor)
	c.stopRunner(p.ID)
	held, err := c.heldBy(ctx, p.ID, p.Handoff)
	if err != nil {
		return nil, err
	}
	why := cmp.Or(strings.TrimSpace(p.Reason), "no reason given")
	for _, h := range held {
		// Pre-assigned tickets were never started: endSession unassigns
		// them. A claimed one with no pool to go back to is released there
		// too, which counts a failed attempt for a step.
		if h.Pool == "" || (h.Status != domain.StatusInProgress && p.Handoff == "") {
			continue
		}
		note := fmt.Sprintf("Session %s was closed by %s (%s); handed back to pool %s.", p.ID, sc.actor, why, h.Pool)
		rt, err := c.store.Release(ctx, sc.actor, h.ID, nil, store.Outcome{Pool: h.Pool, Note: note})
		if err != nil {
			c.log.WarnContext(ctx, "session close: hand back", "session", p.ID, "ticket", h.ID, "err", err)
			continue
		}
		c.stepEvent(ctx, cfg, rt)
	}
	closed, err := store.Close(ctx, c.store, sc.actor, p.ID, nil, resolutionClosed)
	if err != nil {
		return nil, err
	}
	c.countClose(ctx, closed)
	if c.metrics != nil {
		c.metrics.SessionsEnded.Add(ctx, 1, metric.WithAttributes(telemetry.AttrPool.String(closed.Pool),
			telemetry.AttrResolution.String(resolutionClosed)))
	}
	_, _ = store.AddComment(ctx, c.store, "controller", p.ID, fmt.Sprintf("Session closed by %s: %s", sc.actor, why))
	c.endSession(ctx, cfg, p.ID, "session closed by "+sc.actor)
	return rpc.SessionCloseResult{ID: p.ID, Held: held, Session: &closed}, nil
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

// sessionRenameRPC sets a session's display name (#626). A session may
// always rename itself; another session needs admin or the
// session-rename grant.
func (c *Controller) sessionRenameRPC(ctx context.Context, sc scope, p rpc.SessionRenameParams) (any, error) {
	if p.ID == "" {
		p.ID = sc.session
	}
	if p.ID == "" {
		return nil, fmt.Errorf("%w: session id is required", domain.ErrInvalid)
	}
	if p.ID != sc.session {
		if err := c.requireGrant(sc, "session-rename", "session rename of another session"); err != nil {
			return nil, err
		}
	}
	if err := c.checkTickets(ctx, sc, p.ID); err != nil {
		return nil, err
	}
	name := strings.Join(strings.Fields(p.Name), " ")
	if utf8.RuneCountInString(name) > maxDisplayName {
		return nil, fmt.Errorf("%w: name is longer than %d characters", domain.ErrInvalid, maxDisplayName)
	}
	if _, err := c.openSessionTicket(ctx, p.ID); err != nil {
		return nil, err
	}
	if err := c.setDisplayName(ctx, sc.actor, p.ID, name); err != nil {
		return nil, err
	}
	return c.sessionInfo(ctx, p.ID)
}

func (c *Controller) sessionNew(ctx context.Context, sc scope, p rpc.SessionNewParams) (any, error) {
	if err := requireAdmin(sc, "session new"); err != nil {
		return nil, err
	}
	proj, err := c.project(sc, p.Project)
	if err != nil {
		return nil, err
	}
	if err := c.checkPool(sc, p.Pool); err != nil {
		return nil, err
	}
	cfg := c.config()
	if p.Pool != "" {
		if err := c.humanSlot(ctx, cfg, p.Pool); err != nil {
			return nil, err
		}
	}
	if err := p.Resolve(cfg); err != nil {
		return nil, err
	}
	t, err := c.newSession(ctx, cfg, sc.actor, proj, p.Pool, p.Agent, p.Key, p.Title, p.DisplayName, p.Repo)
	if err != nil {
		return nil, err
	}
	return rpc.SessionNewResult{Ticket: t, Socket: c.socketPath(t.ID)}, nil
}

// sessionList joins session tickets with the live state of their session
// directories, so store and processes can be compared (plan 8.4 item 5).
func (c *Controller) sessionList(ctx context.Context, sc scope, p rpc.SessionListParams) (any, error) {
	if err := c.requireGrant(sc, "session-list", "session list"); err != nil {
		return nil, err
	}
	q, err := p.Selection(c.now())
	if err != nil {
		return nil, err
	}
	_, projects, err := sc.listProject("")
	if err != nil {
		return nil, err
	}
	var tickets []domain.Ticket
	for _, s := range q.Statuses {
		ts, err := c.store.List(ctx, store.Filter{Kind: domain.KindSession, Status: s, Projects: projects, Limit: store.NoLimit})
		if err != nil {
			return nil, err
		}
		tickets = append(tickets, ts...)
	}

	// One query for what every session holds, not one per session.
	inProgress, err := c.store.List(ctx, store.Filter{Status: domain.StatusInProgress, Limit: math.MaxInt32})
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
	for _, id := range c.scannedOrphans(ctx, open) {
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
			info = c.sessionInfoOf(t.ID, &t, held[t.ID])
		}
		// A closed ticket whose host still runs is a leak too.
		info.Orphan = t.Status == domain.StatusClosed && info.Alive
		delete(orphans, t.ID)
		out = append(out, info)
	}
	if q.EndedOnly || sc.limited() {
		// Orphan hosts have no ticket to place them in a project.
		return out, nil
	}

	for _, id := range slices.Sorted(maps.Keys(orphans)) {
		if !c.isHostAlive(c.root.SessionDir(id)) {
			continue
		}
		info, err := c.sessionInfo(ctx, id)
		if err != nil {
			return nil, err
		}
		if t, err := c.store.Get(ctx, id); err == nil {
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

// sessionInfo reads the live state of one session directory.
func (c *Controller) sessionInfo(ctx context.Context, id string) (rpc.SessionInfo, error) {
	var sess *domain.Ticket
	if t, err := c.store.Get(ctx, id); err == nil {
		sess = &t
	}
	held, err := c.store.List(ctx, store.Filter{Holder: id, Status: domain.StatusInProgress})
	if err != nil {
		return rpc.SessionInfo{ID: id}, err
	}
	return c.sessionInfoOf(id, sess, held), nil
}

// sessionRestart stops a session's host so its driver respawns it with a
// freshly built spec and resumes the conversation (plan 8.4). The
// session's claims are kept and it is not counted as a crash.
func (c *Controller) sessionRestart(ctx context.Context, sc scope, p rpc.SessionRestartParams) (any, error) {
	if err := c.requireGrant(sc, "session-restart", "session restart"); err != nil {
		return nil, err
	}
	if p.ID == "" {
		return nil, fmt.Errorf("%w: session id is required", domain.ErrInvalid)
	}
	if err := c.checkTickets(ctx, sc, p.ID); err != nil {
		return nil, err
	}
	if _, err := c.openSessionTicket(ctx, p.ID); err != nil {
		return nil, err
	}
	restart, err := c.super.restartRequest(p.ID)
	if err != nil {
		return nil, err
	}
	c.log.InfoContext(ctx, "session restart requested", "session", p.ID, "now", p.Now)
	restart(p.Now)
	return rpc.SessionRestartResult{ID: p.ID, HostPid: session.HostPid(c.root.SessionDir(p.ID)), Now: p.Now}, nil
}

// sessionCancel cancels the running turn of a controller-driven session
// (#535). Nothing is sent; messages already queued are delivered next.
func (c *Controller) sessionCancel(ctx context.Context, sc scope, p rpc.IDParams) (any, error) {
	if err := requireAdmin(sc, "session cancel"); err != nil {
		return nil, err
	}
	if p.ID == "" {
		return nil, fmt.Errorf("%w: session id is required", domain.ErrInvalid)
	}
	if err := c.checkTickets(ctx, sc, p.ID); err != nil {
		return nil, err
	}
	cancelled, err := c.super.cancel(p.ID)
	if err != nil {
		return nil, err
	}
	if !cancelled {
		return rpc.SessionCancelResult{ID: p.ID}, nil
	}
	c.log.InfoContext(ctx, "session cancel requested", "session", p.ID)
	return rpc.SessionCancelResult{ID: p.ID, Cancelled: true}, nil
}

// sessionReap stops orphaned hosts (the startup reapOrphans rule) and, with
// Closed, deletes old closed sessions' directories (plan 8.4 item 5). An
// open session is never touched: only closed tickets' directories are
// removed, and only after their host is dead.
func (c *Controller) sessionReap(ctx context.Context, sc scope, p rpc.SessionReapParams) (any, error) {
	if err := requireAdmin(sc, "session reap"); err != nil {
		return nil, err
	}
	if p.OlderThan <= 0 {
		p.OlderThan = 24 * time.Hour
	}
	res := rpc.SessionReapResult{Stopped: []string{}, Removed: []string{}, DryRun: p.DryRun}
	open, err := c.store.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen})
	if err != nil {
		return nil, err
	}
	for _, id := range c.orphans(ctx, open) {
		if !p.DryRun {
			c.log.WarnContext(ctx, "stopping orphaned host", "session", id)
			c.stopHost(c.root.SessionDir(id))
		}
		res.Stopped = append(res.Stopped, id)
	}
	if !p.Closed {
		return res, nil
	}
	closed, err := c.store.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusClosed})
	if err != nil {
		return nil, err
	}
	cutoff := c.now().Add(-p.OlderThan)
	for _, t := range closed {
		dir := c.root.SessionDir(t.ID)
		if t.ClosedAt.IsZero() || t.ClosedAt.After(cutoff) {
			continue
		}
		if _, err := os.Stat(dir); err != nil {
			continue
		}
		// Still alive after the stop above means stopHost could not end it;
		// leave it for a later run rather than delete under a live host.
		if !p.DryRun && c.isHostAlive(dir) {
			c.log.WarnContext(ctx, "reap: host still alive, keeping dir", "session", t.ID)
			continue
		}
		if !p.DryRun {
			c.removeWorktree(c.config(), t, "session reap")
			c.log.WarnContext(ctx, "reap: removing session dir", "session", t.ID, "dir", dir)
			if err := os.RemoveAll(c.attachmentDir(t.ID)); err != nil {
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

// sessionPrompt shows the prompt a session's next turn would get, each
// part labeled by source (#205). The turn is the ticket the session
// holds, else the next ready ticket in its pool, else a message turn.
// It runs rule commands but changes nothing: the ticket stays
// unclaimed and a pending system turn stays pending.
func (c *Controller) sessionPrompt(ctx context.Context, sc scope, p rpc.SessionPromptParams) (any, error) {
	if err := requireAdmin(sc, "session prompt"); err != nil {
		return nil, err
	}
	if p.ID == "" {
		return nil, fmt.Errorf("%w: session id is required", domain.ErrInvalid)
	}
	if err := c.checkTickets(ctx, sc, p.ID); err != nil {
		return nil, err
	}
	sess, err := c.openSessionTicket(ctx, p.ID)
	if err != nil {
		return nil, err
	}
	f, err := domain.DecodeFields[domain.SessionFields](sess)
	if err != nil {
		return nil, err
	}
	ts := promptTurn{session: sess.ID, pool: sess.Pool, agent: f.Agent, project: sess.Project, kind: turnMessage}
	r := c.super.lookup(sess.ID)
	delivered := time.Time{}
	if f.Delivered != nil {
		delivered = *f.Delivered
	}
	if r != nil {
		r.mu.Lock()
		ts.system = r.systemDue
		delivered = r.delivered
		r.mu.Unlock()
	}
	cfg := c.config()
	pool, havePool := cfg.Pools[sess.Pool]
	var t *domain.Ticket
	if held, err := c.store.List(ctx, store.Filter{Holder: sess.ID, Status: domain.StatusInProgress}); err == nil {
		for _, h := range held {
			if h.Kind != domain.KindMessage {
				t = &h
				break
			}
		}
	}
	if t == nil && havePool && !pool.Chat() {
		if ready, err := c.store.List(ctx, store.Filter{Project: sess.Project, Pool: sess.Pool, Ready: true, Limit: 1}); err == nil && len(ready) > 0 {
			t = &ready[0]
		}
	}
	var body rpc.PromptPart
	if t != nil {
		ts.kind, ts.ticket, ts.poolPrompt = turnTicket, t, true
		comments, err := store.Comments(ctx, c.store, t.ID)
		if err != nil {
			return nil, err
		}
		body = rpc.PromptPart{Source: "ticket", Text: ticketPromptText("", *t, comments)}
	} else {
		ts.poolPrompt = pool.Chat() && delivered.IsZero()
		if p.Sender != "" {
			ts.senders = []string{previewSenderActor(p.Sender)}
		} else {
			ts.senders = messageSenders(c.inbox(ctx, sess.ID, sess.Pool, false))
		}
		body = rpc.PromptPart{Source: "messages", Text: conversation.EnvelopePlaceholder}
	}
	parts := c.assemblePrompt(ctx, cfg, ts, body)
	// Without a runner (right after a restart, before the supervisor
	// respawns it) the record of what the conversation holds is the one
	// stored in the session's fields, which the runner loads on creation.
	sent := f.Injected
	if r != nil {
		r.mu.Lock()
		sent = r.injected
		r.mu.Unlock()
	}
	send, all, _ := dedupePrompt(cfg, sent, parts)
	res := rpc.SessionPromptResult{
		Session: sess.ID, Turn: ts.kind, Rules: ruleNames(send), Parts: all, Text: renderParts(all),
	}
	if res.Rules == nil {
		res.Rules = []string{}
	}
	if t != nil {
		res.Ticket = t.ID
	}
	return res, nil
}
