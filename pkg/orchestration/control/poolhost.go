package control

import (
	"context"
	"fmt"
	"time"

	host "github.com/gfx-labs/acphost/pkg/acphost"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/orchestration/poolservice"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

func newPoolService(c *Controller) *poolservice.Service {
	sessions := c.sessions()
	return poolservice.New(poolservice.Deps{
		Root: c.root, Config: c.config, Now: c.now, Log: c.log, Metrics: c.metrics, Publish: c.events.Publish,
		Store: poolStore{c.store}, Scheduler: &c.sched, Outages: &c.outages,
		Cgroups: &c.cgroups, DNSChecks: &c.dnsChecks, Preflight: c.opt.Preflight,
		Calls: c.offCalls, StepEvent: c.stepEvent, EscalationChat: c.ensureEscalationChat,
		Sessions: poolservice.Sessions{
			BackingOff: c.super.BackingOffPools, RunnerPool: c.super.Pool,
			HostCounted: sessions.HostCounted, SlotCapacity: sessions.SlotCapacity, ResumeReady: sessions.ResumeReady,
			OpenTicket: c.openSessionTicket, Cordon: sessions.SessionCordon, SetCordon: sessions.SetCordon, Info: c.sessionInfo,
			Scope: c.sessionScope, SandboxInputs: c.sandboxInputs,
			Start: func(ctx context.Context, cfg *config.Config, name, repo string) error {
				p := cfg.Pools[name]
				_, err := sessions.NewSession(ctx, cfg, "controller", p.Project, name, p.Agent, "", "", "", repo)
				return err
			},
			ExitReason: func(id string) (string, bool) {
				if ex, ok := host.ReadExit(c.root.SessionDir(id)); ok {
					return fmt.Sprintf("%s (code %d %s)", ex.Reason, ex.ExitCode, ex.Signal), true
				}
				return "", false
			},
		},
	}, slotHost{c})
}

func (c *Controller) sandboxInputs(t domain.Ticket, f domain.SessionFields) (host.Spec, string, string, error) {
	spec, exe, err := c.hostSpec(t, f)
	if err != nil {
		return host.Spec{}, "", "", err
	}
	home := ""
	if _, _, ok, _ := c.mappedUser(t.Pool, f.Slot); ok {
		home = c.mappedHomeDir(t.Pool, f.Slot)
	}
	return spec.Spec, exe, home, nil
}

// poolStore adapts store helpers without handing the service the whole store.
type poolStore struct{ store.Store }

func (s poolStore) Edges(ctx context.Context, id string) ([]domain.Edge, error) {
	return store.Edges(ctx, s.Store, id)
}

func (s poolStore) History(ctx context.Context, id string) ([]store.HistoryEntry, error) {
	return store.History(ctx, s.Store, id)
}

func (s poolStore) AddLabel(ctx context.Context, id, label string) error {
	return store.AddLabel(ctx, s.Store, "controller", id, label)
}

func (s poolStore) Comment(ctx context.Context, id, body string) {
	_, _ = store.AddComment(ctx, s.Store, "controller", id, body)
}

func (s poolStore) CreateEscalation(ctx context.Context, t store.NewTicket) (domain.Ticket, error) {
	return store.Create(ctx, s.Store, "controller", t)
}

func (s poolStore) LastActivity(ctx context.Context, t domain.Ticket) (time.Time, error) {
	return triggers.LastActivity(ctx, s.Store, t)
}

func (s poolStore) LastUnblocked(ctx context.Context, t domain.Ticket, last time.Time) (time.Time, error) {
	return triggers.LastUnblocked(ctx, s.Store, t, last)
}

// slotHost is the controller as slotprovider.Host.
type slotHost struct{ c *Controller }

func (h slotHost) Now() time.Time           { return h.c.now() }
func (h slotHost) Go(f func())              { h.c.wg.Go(f) }
func (h slotHost) Context() context.Context { return h.c.ctx }
func (h slotHost) Dir() string              { return h.c.root.Dir }
func (h slotHost) Env() []string            { return session.InheritedEnv() }

func (h slotHost) Resources(ctx context.Context, pool string) (domain.ResourceReport, error) {
	return h.c.store.Resources(ctx, pool)
}

func (c *Controller) sessionScope(id string) string {
	iso, ok, err := host.ReadIsolation(c.root.SessionDir(id))
	if !ok || err != nil || iso.Cgroup == nil {
		return ""
	}
	return iso.Cgroup.Dir
}
