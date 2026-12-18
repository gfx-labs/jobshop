package control

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	host "github.com/gfx-labs/acphost/pkg/acphost"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ticketview"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func scopeOf(w rpc.Whoami) scope {
	return scope{admin: w.Admin, actor: w.Actor, user: w.User, role: w.Role, session: w.Session, project: w.Project, pool: w.Pool, projects: w.Projects, tags: w.Tags}
}

func (sc scope) identity() rpc.Whoami {
	return rpc.Whoami{Actor: sc.actor, User: sc.user, Admin: sc.admin, Role: sc.role, Session: sc.session, Project: sc.project, Pool: sc.pool, Projects: sc.projects, Tags: sc.tags}
}

// sees reports whether the caller may read or act in project (rpc.Whoami.Sees).
func (sc scope) sees(project string) bool { return sc.identity().Sees(project) }

// notIn refuses a project the caller does not see.
func (sc scope) notIn(project string) error {
	if !sc.admin {
		return forbidden("session is scoped to project %s", sc.project)
	}
	return forbidden("%s is limited to projects %s, not %s", sc.actor, strings.Join(sc.projects, ", "), project)
}

// limited reports a project-limited Desk user, the one admin caller whose
// reads are narrowed to some projects.
func (sc scope) limited() bool { return sc.admin && len(sc.projects) > 0 }

// listProject narrows a list to what the caller sees: the one project to
// filter by, or the set when a project-limited Desk user named none.
func (sc scope) listProject(asked string) (string, []string, error) {
	switch {
	case !sc.admin:
		return sc.project, nil, nil
	case asked != "" && !sc.sees(asked):
		return "", nil, sc.notIn(asked)
	case asked == "" && sc.limited():
		return "", sc.projects, nil
	}
	return asked, nil, nil
}

// checkTickets refuses a project-limited Desk user any ticket outside its
// projects. Sessions are scoped per method, so it passes every other caller.
func (c *Controller) checkTickets(ctx context.Context, sc scope, ids ...string) error {
	if !sc.limited() {
		return nil
	}
	for _, id := range ids {
		if id == "" {
			continue
		}
		t, err := c.store.Get(ctx, id)
		if err != nil {
			return err
		}
		if !sc.sees(t.Project) {
			return sc.notIn(t.Project)
		}
	}
	return nil
}

// checkPool refuses a project-limited Desk user a pool outside its projects.
func (c *Controller) checkPool(sc scope, pool string) error {
	if !sc.limited() || pool == "" {
		return nil
	}
	if p := c.config().Pools[pool].Project; !sc.sees(p) {
		return sc.notIn(p)
	}
	return nil
}

// isAdmin reports whether the caller has full admin authority, not only
// admin-socket transport (a Desk viewer or operator uses the admin socket
// with a narrower desk.access role).
func (sc scope) isAdmin() bool {
	return sc.admin && (sc.role == "" || sc.role == config.RoleAdmin)
}

func forbidden(format string, args ...any) error {
	return fmt.Errorf("%w: %s", rpc.ErrForbidden, fmt.Sprintf(format, args...))
}

func requireAdminWhoami(sc rpc.Whoami, what string) error {
	if !sc.Admin {
		return forbidden("%s needs the admin socket", what)
	}
	return nil
}

func requireAdmin(sc scope, what string) error {
	return requireAdminWhoami(sc.identity(), what)
}

// Read the live config per call so a reload can revoke a grant immediately.
func (c *Controller) hasGrant(sc scope, method string) bool {
	if sc.admin {
		return true
	}
	p, ok := c.config().Pools[sc.pool]
	return ok && p.Allows(method)
}

func (c *Controller) requireGrant(sc scope, method, what string) error {
	if c.hasGrant(sc, method) {
		return nil
	}
	return forbidden("%s needs the admin socket or pool admin grant %q", what, method)
}

func (c *Controller) requireGrantWhoami(w rpc.Whoami, method, what string) error {
	return c.requireGrant(scopeOf(w), method, what)
}

// project picks the request's project: a session is pinned to its own, a
// project-limited Desk user to its listed ones.
func (c *Controller) project(sc scope, asked string) (string, error) {
	if !sc.admin {
		if asked != "" && asked != sc.project {
			return "", sc.notIn(asked)
		}
		return sc.project, nil
	}
	if asked == "" {
		asked = c.config().DefaultProject
		if sc.limited() && !sc.sees(asked) {
			if len(sc.projects) > 1 {
				return "", fmt.Errorf("%w: %s works in several projects; name one", domain.ErrInvalid, sc.actor)
			}
			asked = sc.projects[0]
		}
	}
	if !sc.sees(asked) {
		return "", sc.notIn(asked)
	}
	if asked == "" {
		return "", fmt.Errorf("%w: no project given and no default_project configured", domain.ErrInvalid)
	}
	if _, ok := c.config().Projects[asked]; !ok {
		return "", fmt.Errorf("%w: unknown project %q", domain.ErrInvalid, asked)
	}
	return asked, nil
}

// clk is the controller's clock; the wall clock for a Controller built
// without Run (internal tests).
func (c *Controller) clk() clock.Clock {
	if c.opt.Clock != nil {
		return c.opt.Clock
	}
	return clock.Real{}
}

func (c *Controller) now() time.Time { return c.clk().Now() }

// after is time.After on the controller's clock.
func (c *Controller) after(d time.Duration) <-chan time.Time { return c.clk().After(d) }

// sessionInfoOf is sessionInfo given the session's ticket (nil if it has
// none) and the in-progress tickets it holds.
func (c *Controller) sessionInfoOf(id string, sess *domain.Ticket, held []domain.Ticket) rpc.SessionInfo {
	dir := c.root.SessionDir(id)
	info := rpc.LiveSessionInfo(id, sess, held)
	info.Alive, info.HostPid = session.HostAlive(dir), session.HostPid(dir)
	c.super.fillInfo(id, &info)
	if info.ToolTarget != "" || info.ToolIntent != "" {
		// A command line can carry a secret: redact as the journal is.
		red := c.redactor(sessionEnv(dir))
		info.ToolTarget, info.ToolIntent = red.Text(info.ToolTarget), red.Text(info.ToolIntent)
	}
	if !info.Alive {
		info.AgentPid = 0
		if ex, ok := host.ReadExit(dir); ok {
			info.Exit = ex.Reason
		}
	}
	if seq, at := host.JournalTail(dir); seq > 0 {
		info.Seq, info.SeqTime = seq, &at
	}
	return info
}

// sessionBusy reports whether the controller runs a turn on the session now.
func (c *Controller) sessionBusy(id string) bool {
	return c.super.busy(id)
}

func (c *Controller) whoami(_ context.Context, sc scope, _ struct{}) (any, error) {
	w := sc.identity()
	cfg := c.config()
	for _, name := range slices.Sorted(maps.Keys(cfg.Pools)) {
		p := cfg.Pools[name]
		if p.Chat() && sc.sees(p.Project) {
			w.ChatPools = append(w.ChatPools, name)
		}
	}
	return w, nil
}

// version is open to every caller: post-merge sessions check the deploy
// with it.
func (c *Controller) version(_ context.Context, _ scope, _ struct{}) (any, error) {
	return rpc.VersionResult{Version: c.opt.Version, Commit: c.opt.Commit}, nil
}

func (c *Controller) deskConfig(_ context.Context, sc scope, _ struct{}) (any, error) {
	if err := requireAdmin(sc, "desk config"); err != nil {
		return nil, err
	}
	return c.config().Desk, nil
}

func (c *Controller) shutdown(_ context.Context, sc scope, p rpc.ShutdownParams) (any, error) {
	if err := requireAdmin(sc, "shutdown"); err != nil {
		return nil, err
	}
	if p.All {
		// Ending sessions takes a while; the caller waits for the socket to
		// close rather than for this response.
		go c.stopAll()
		return struct{}{}, nil
	}
	// Let the response flush before sockets close.
	time.AfterFunc(50*time.Millisecond, c.cancel)
	return struct{}{}, nil
}

// finishTick publishes the last completed pass to system status subscribers.
func (c *Controller) finishTick(start time.Time) {
	status, first := c.ticks.Finish(c.now(), start)
	if first != nil {
		c.log.Info("first ticks", first...)
	}
	if c.events != nil {
		c.events.Publish([]rpc.Event{{Kind: rpc.EventKindSystem, System: &status, Time: status.LastTick}})
	}
}

// systemStatus answers any caller, admin socket or session of any project
// (#1292). rpc.SystemStatus holds only timings, counts and the names of
// the fixed tick steps: no paths, tickets or tokens. A field that carries
// anything else must be left out for a caller without the pool-list grant.
func (c *Controller) systemStatus(_ context.Context, _ scope, _ struct{}) (any, error) {
	return c.ticks.Snapshot(), nil
}

// eventsSubscribe streams change events as events.event notifications
// until the caller hangs up, the controller stops or the caller lags.
func (c *Controller) eventsSubscribe(ctx context.Context, sc scope, p rpc.EventsSubscribeParams) (any, error) {
	if err := requireAdmin(sc, "events subscribe"); err != nil {
		return nil, err
	}
	if sc.peer == nil || sc.peer.conn == nil {
		return nil, fmt.Errorf("%w: subscribe needs a socket connection", domain.ErrInvalid)
	}
	emit := func(ev rpc.Event) error { return sc.peer.conn.SendNotification(ctx, rpc.NotifyEvent, ev) }
	if sc.limited() {
		emit = c.projectEvents(ctx, sc, emit)
	}
	return c.events.Subscribe(ctx, c.store, p, emit)
}

// projectEvents drops events about tickets, sessions and pools outside a
// project-limited Desk user's projects. Events with none of those (system,
// state, activity, stream control) carry no project data and pass.
func (c *Controller) projectEvents(ctx context.Context, sc scope, emit func(rpc.Event) error) func(rpc.Event) error {
	projects := map[string]string{} // ticket id -> project; a ticket never changes project
	return func(ev rpc.Event) error {
		var project string
		switch id := cmp.Or(ev.ID, ev.Session); {
		case id != "":
			p, ok := projects[id]
			if !ok {
				t, err := c.store.Get(ctx, id)
				if err != nil {
					return nil // gone, or not readable: nothing to show
				}
				p, projects[id] = t.Project, t.Project
			}
			project = p
		case ev.Pool != "":
			project = c.config().Pools[ev.Pool].Project
		default:
			return emit(ev)
		}
		if !sc.sees(project) {
			return nil
		}
		return emit(ev)
	}
}

func (c *Controller) views() *ticketview.View {
	return &ticketview.View{Store: c.store, Config: c.config, Now: c.now, Busy: c.sessionBusy, Current: c.currentWhoami, Log: c.log}
}

func (c *Controller) ticketGraph(ctx context.Context, sc scope, p rpc.GraphParams) (any, error) {
	return c.views().Graph(ctx, sc.identity(), p)
}

func (c *Controller) ticketTimeline(ctx context.Context, sc scope, p rpc.GraphParams) (any, error) {
	return c.views().Timeline(ctx, sc.identity(), p)
}

func (c *Controller) ticketTrace(ctx context.Context, sc scope, p rpc.TraceParams) (any, error) {
	return c.views().Trace(ctx, sc.identity(), p)
}

func (c *Controller) runLinks(ctx context.Context, run domain.Ticket, steps []domain.Ticket) ([]string, string, error) {
	return c.views().RunLinks(ctx, run, steps)
}

func (c *Controller) reportIncidents(ctx context.Context, sc scope, p rpc.IncidentsParams) (any, error) {
	if err := c.requireGrant(sc, "report-incidents", "report incidents"); err != nil {
		return nil, err
	}
	return c.incidents.Report(ctx, c.store, c.now(), p.Since, resolutionCrashed, resolutionStuck)
}
