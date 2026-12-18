package control

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"sort"
	"strings"
	"time"

	"go.opentelemetry.io/otel/metric"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
	"github.com/gfx-labs/jobshop/pkg/orchestration/scaleplan"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/writekey"
	"github.com/gfx-labs/jobshop/pkg/support/redact"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func (c *Controller) ticketCreate(ctx context.Context, sc scope, p rpc.CreateParams) (any, error) {
	proj, err := c.project(sc, p.Project)
	if err != nil {
		return nil, err
	}
	ticket, err := p.NewTicket(proj)
	if err != nil {
		return nil, err
	}
	if err := c.checkTickets(ctx, sc, ticket.ParentID); err != nil {
		return nil, err
	}
	if err := c.checkPool(sc, ticket.Pool); err != nil {
		return nil, err
	}
	var holder *string
	if ticket.Holder != "" {
		holder = &ticket.Holder
	}
	if err := c.checkTicketWrite(ctx, sc, holder, p.Force, ticket.Meta); err != nil {
		return nil, err
	}
	// A session's follow-up task with no pool would never be claimed (#244);
	// it goes to the creator's pool, which can reroute it.
	if ticket.Kind == domain.KindTask && ticket.Pool == "" && !sc.admin {
		ticket.Pool = sc.pool
	}
	if ticket.Kind == domain.KindMessage {
		// A message's sender is the caller; sessions cannot speak for others.
		var f domain.MessageFields
		if len(ticket.Fields) > 0 {
			if err := json.Unmarshal(ticket.Fields, &f); err != nil {
				return nil, fmt.Errorf("%w: message fields: %w", domain.ErrInvalid, err)
			}
		}
		if !sc.isAdmin() || f.From == "" {
			f.From = sc.actor
		}
		if target, tf, byName, ok := c.resolveOpenSession(ctx, f.To); ok {
			if byName {
				f.To = target.ID
			}
			if !f.Passive && tf.ReplyMode == conversation.ReplyMention {
				fullText := strings.TrimSpace(strings.Join([]string{ticket.Title, ticket.Body}, "\n"))
				if !conversation.ShouldTrigger(tf.ReplyMode, target.Pool, fullText, false, false) {
					f.Passive = true
				}
			}
		}
		if f.Passive {
			f.Interrupt = false
		}
		if f.Interrupt {
			if err := c.checkInterrupt(ctx, f.To); err != nil {
				return nil, err
			}
		}
		if ticket.Fields, err = json.Marshal(f); err != nil {
			return nil, err
		}
	}
	return store.Create(ctx, c.store, sc.actor, ticket)
}

func (c *Controller) ticketShow(ctx context.Context, sc scope, p rpc.IDParams) (any, error) {
	t, err := c.currentTicket(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	if sc.limited() && !sc.sees(t.Project) {
		return nil, sc.notIn(t.Project)
	}
	th, err := c.store.Thread(ctx, t.ID, store.AllParts)
	if err != nil {
		return nil, err
	}
	return rpc.ShowResult{Ticket: t, Edges: th.Edges, Comments: th.Comments, History: th.History}, nil
}

// ticketList limits session queries to the socket project.
func (c *Controller) ticketList(ctx context.Context, sc scope, p rpc.ListParams) (any, error) {
	project, projects, err := sc.listProject(p.Project)
	if err != nil {
		return nil, err
	}
	p.Project = project
	if p.Orphaned {
		if projects != nil {
			return nil, fmt.Errorf("%w: %s works in several projects; name one", domain.ErrInvalid, sc.actor)
		}
		return c.orphaned(ctx, c.config(), p.Project, p.Limit)
	}
	f, err := p.Filter()
	if err != nil {
		return nil, err
	}
	f.Projects = projects
	if p.Report != "" {
		f.MetaPack, f.MetaKey, f.MetaValue = conversation.ReportPack, "state", p.Report
	}
	return c.store.List(ctx, f)
}

func (c *Controller) ready(ctx context.Context, sc scope, p rpc.ReadyParams) (any, error) {
	proj, err := c.project(sc, p.Project)
	if err != nil {
		return nil, err
	}
	return c.store.List(ctx, store.Filter{Project: proj, Pool: p.Pool, Ready: true, Limit: p.Limit})
}

func (c *Controller) checkTicketWrite(ctx context.Context, sc scope, holder *string, force bool, meta json.RawMessage) error {
	// An explicit empty holder on update clears the assignment and needs admin too.
	if holder != nil {
		if err := requireAdmin(sc, "assigning"); err != nil {
			return err
		}
		if err := c.checkAssign(ctx, *holder, force); err != nil {
			return err
		}
	}
	if err := rpc.CheckMetaPacks(c.config(), meta); err != nil {
		return err
	}
	return checkRequesterMeta(sc, meta)
}

func checkRequesterMeta(sc scope, meta json.RawMessage) error {
	if len(meta) == 0 {
		return nil
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal(meta, &m); err != nil {
		return nil
	}
	if _, ok := m[domain.MetaRequester]; !ok {
		return nil
	}
	if !sc.isAdmin() {
		return forbidden("setting meta.%s needs admin", domain.MetaRequester)
	}
	if sc.user != "" && domain.RequesterOf(meta) != sc.user {
		return forbidden("%s cannot set meta.%s for another user", sc.actor, domain.MetaRequester)
	}
	if u := domain.RequesterOf(meta); u != "" {
		if err := rpc.ValidActor(u); err != nil {
			return fmt.Errorf("meta.%s.user: %w", domain.MetaRequester, err)
		}
	}
	return nil
}

func (c *Controller) ticketUpdate(ctx context.Context, sc scope, p rpc.UpdateParams) (any, error) {
	if err := c.checkTicketWrite(ctx, sc, p.Holder, p.Force, p.Meta); err != nil {
		return nil, err
	}
	if err := c.checkTickets(ctx, sc, p.ID); err != nil {
		return nil, err
	}
	if p.Pool != nil {
		if err := c.checkPool(sc, *p.Pool); err != nil {
			return nil, err
		}
	}
	id, err := c.current(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	if !sc.isAdmin() && len(p.Fields) > 0 {
		if p.IfRevision, err = c.checkCommandSpec(ctx, id, p); err != nil {
			return nil, err
		}
	}
	return c.store.Update(ctx, sc.actor, id, p.Update())
}

// checkCommandSpec refuses a session's fields update that adds, replaces
// or removes a step's command definition: what a command step runs was
// accepted from a callback, and a session may edit data, not that. It
// returns the revision the update must apply to, so the check and the
// write see the same ticket.
func (c *Controller) checkCommandSpec(ctx context.Context, id string, p rpc.UpdateParams) (int64, error) {
	ifRevision := p.IfRevision
	ticket, err := c.store.Get(ctx, id)
	if err != nil || ticket.Kind != domain.KindStep {
		return ifRevision, err
	}
	changed, err := p.ChangesCommand(ticket)
	if err != nil {
		return ifRevision, err
	}
	if changed {
		return ifRevision, forbidden("changing command definitions needs the admin socket")
	}
	if ifRevision == 0 {
		ifRevision = ticket.Revision
	}
	return ifRevision, nil
}

func (c *Controller) ticketReopen(ctx context.Context, sc scope, p rpc.IDParams) (any, error) {
	if err := requireAdmin(sc, "reopen"); err != nil {
		return nil, err
	}
	if err := c.checkTickets(ctx, sc, p.ID); err != nil {
		return nil, err
	}
	return store.Reopen(ctx, c.store, sc.actor, p.ID)
}

// comment redacts a comment before storing it and checking for PR links.
func (c *Controller) comment(ctx context.Context, sc scope, p rpc.CommentParams) (any, error) {
	id, err := c.current(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	if err := c.checkTickets(ctx, sc, id); err != nil {
		return nil, err
	}
	c.redactWrite(sc, "comment on", id, &p.Body)
	cm, err := store.AddComment(ctx, c.store, sc.actor, id, p.Body)
	if err != nil {
		return nil, err
	}
	if t, gerr := c.store.Get(ctx, id); gerr == nil {
		c.notePRRecorded(ctx, t, p.Body) // JOB-219
	}
	return cm, nil
}

func (c *Controller) edgeAdd(ctx context.Context, sc scope, p rpc.EdgeParams) (any, error) {
	if err := c.checkTickets(ctx, sc, p.From, p.To); err != nil {
		return nil, err
	}
	return struct{}{}, store.AddEdge(ctx, c.store, sc.actor, domain.Edge{From: p.From, To: p.To, Kind: p.Kind})
}

func (c *Controller) edgeRemove(ctx context.Context, sc scope, p rpc.EdgeParams) (any, error) {
	if err := c.checkTickets(ctx, sc, p.From, p.To); err != nil {
		return nil, err
	}
	return struct{}{}, store.RemoveEdge(ctx, c.store, sc.actor, domain.Edge{From: p.From, To: p.To, Kind: p.Kind})
}

func (c *Controller) labelAdd(ctx context.Context, sc scope, p rpc.LabelParams) (any, error) {
	if err := c.checkTickets(ctx, sc, p.ID); err != nil {
		return nil, err
	}
	if err := store.AddLabel(ctx, c.store, sc.actor, p.ID, p.Label); err != nil {
		return nil, err
	}
	if p.Label == triggers.NeedsHumanLabel {
		c.holdChat(ctx, p.ID)
	}
	return struct{}{}, nil
}

func (c *Controller) labelRemove(ctx context.Context, sc scope, p rpc.LabelParams) (any, error) {
	if err := c.checkTickets(ctx, sc, p.ID); err != nil {
		return nil, err
	}
	return struct{}{}, store.RemoveLabel(ctx, c.store, sc.actor, p.ID, p.Label)
}

func countedSessions(open []domain.Ticket) int { return scaleplan.Counted(open) }

// setPackMeta replaces one pack without overwriting concurrent edits to other packs.
func (c *Controller) setPackMeta(ctx context.Context, actor, id, pack string, value any) (domain.Ticket, error) {
	return c.editMeta(ctx, actor, id, func(_ domain.Ticket, m map[string]json.RawMessage) (bool, error) {
		b, err := json.Marshal(value)
		m[pack] = b
		return true, err
	})
}

// editMeta replays the edit on conflict. Returning false skips the write.
func (c *Controller) editMeta(ctx context.Context, actor, id string, edit func(domain.Ticket, map[string]json.RawMessage) (bool, error)) (domain.Ticket, error) {
	return store.EditMeta(ctx, c.store, actor, id, edit)
}

// upsertMetaPack holds the key of a ticket made by ticket.upsert (#577):
// meta.upsert.key.
const upsertMetaPack = "upsert"

// upsert serializes reports so concurrent callers create one open task per key.
// Closing goes through the caller's normal ticket close path, including hooks.
func (c *Controller) upsert(ctx context.Context, sc scope, p rpc.UpsertParams) (any, error) {
	if err := requireAdmin(sc, "ticket upsert"); err != nil {
		return nil, err
	}
	if p.Key == "" {
		return nil, fmt.Errorf("%w: upsert needs a key", domain.ErrInvalid)
	}
	project, err := c.project(sc, p.Project)
	if err != nil {
		return nil, err
	}
	p.Project = project

	c.upsertMu.Lock()
	defer c.upsertMu.Unlock()
	// Upsert never makes a second open ticket for a key, so the newest
	// one is the open one if any is open.
	found, err := c.store.List(ctx, store.Filter{Project: p.Project, MetaPack: upsertMetaPack, MetaKey: "key", MetaValue: p.Key, Order: store.OrderNewest, Limit: 1})
	if err != nil {
		return rpc.UpsertResult{}, err
	}
	var cur *domain.Ticket
	if len(found) > 0 && found[0].Status != domain.StatusClosed {
		cur = &found[0]
	}
	if p.Close {
		if cur == nil {
			return rpc.UpsertResult{Op: "none"}, nil
		}
		if note := joinNonEmpty(p.Title, p.Body); note != "" {
			if _, err := store.AddComment(ctx, c.store, sc.actor, cur.ID, note); err != nil {
				return rpc.UpsertResult{}, err
			}
		}
		v, err := c.closeTicket(ctx, sc, rpc.CloseParams{ID: cur.ID, Resolution: p.Resolution})
		if err != nil {
			return rpc.UpsertResult{}, err
		}
		t := v.(domain.Ticket)
		return rpc.UpsertResult{Op: "closed", Ticket: &t}, nil
	}
	if p.Title == "" {
		return rpc.UpsertResult{}, fmt.Errorf("%w: upsert needs a title", domain.ErrInvalid)
	}
	if cur == nil {
		meta, err := json.Marshal(map[string]map[string]string{upsertMetaPack: {"key": p.Key}})
		if err != nil {
			return rpc.UpsertResult{}, err
		}
		t, err := store.Create(ctx, c.store, sc.actor, store.NewTicket{
			Project: p.Project, Kind: domain.KindTask, Title: p.Title, Body: p.Body,
			Pool: p.Pool, Labels: p.Labels, Meta: meta,
		})
		if err != nil {
			return rpc.UpsertResult{}, err
		}
		return rpc.UpsertResult{Op: "created", Ticket: &t}, nil
	}
	op := "unchanged"
	var u store.Update
	if cur.Title != p.Title {
		u.Title = &p.Title
	}
	if cur.Body != p.Body {
		u.Body = &p.Body
	}
	if u.Title != nil || u.Body != nil {
		t, err := c.store.Update(ctx, sc.actor, cur.ID, u)
		if err != nil {
			return rpc.UpsertResult{}, err
		}
		cur, op = &t, "updated"
	}
	for _, l := range p.Labels {
		if slices.Contains(cur.Labels, l) {
			continue
		}
		if _, err := c.store.Update(ctx, sc.actor, cur.ID, store.Update{AddLabels: []string{l}}); err != nil {
			return rpc.UpsertResult{}, err
		}
		cur.Labels = append(cur.Labels, l)
		op = "updated"
	}
	return rpc.UpsertResult{Op: op, Ticket: cur}, nil
}

func joinNonEmpty(a, b string) string {
	switch {
	case a == "":
		return b
	case b == "":
		return a
	}
	return a + "\n\n" + b
}

// Idempotency keys for tracker writes (#280). The CLI claims a key before
// it sends a write and stores the result after, so a retry after an
// unknown outcome returns the stored record instead of posting twice.
// Keys are stored per project: a session's key cannot collide with
// another project's.

func writeKeyName(project, key string) string {
	if project == "" {
		project = "admin"
	}
	return project + "/" + strings.TrimSpace(key)
}

// writeKeyClaim returns the caller's key and the scoped key used for recovery.
func (c *Controller) writeKeyClaim(ctx context.Context, sc scope, p rpc.WriteKeyParams) (any, error) {
	if strings.TrimSpace(p.Key) == "" {
		return store.WriteKey{}, fmt.Errorf("%w: writekey.claim needs a key", domain.ErrInvalid)
	}
	k, err := writekey.Claim(ctx, c.store, writeKeyName(sc.project, p.Key), p.Op, sc.actor)
	if err != nil {
		return store.WriteKey{}, err
	}
	k.Scoped = k.Key
	k.Key = p.Key
	return k, nil
}

// writeKeyFinish records the first result for a claimed tracker write.
func (c *Controller) writeKeyFinish(ctx context.Context, sc scope, p rpc.WriteKeyParams) (any, error) {
	if strings.TrimSpace(p.Key) == "" || p.Result == "" {
		return store.WriteKey{}, fmt.Errorf("%w: writekey.finish needs a key and a result", domain.ErrInvalid)
	}
	k, err := writekey.Finish(ctx, c.store, writeKeyName(sc.project, p.Key), p.Result)
	if err != nil {
		return store.WriteKey{}, err
	}
	k.Key = p.Key
	return k, nil
}

// Redaction on write (#574): comments, reports, learnings and artifacts
// reach Desk, gateway digests and memory curation (committed to a public
// repo), so the controller masks secrets before storing them. The
// session's own env is not known here; the configured rules cover tokens.

// maxRedactFile is the largest artifact attachment scanned. Bigger files
// and binary ones are copied as they are.
const maxRedactFile = 1 << 20

// secretScan scans an outbound write's texts with the configured rules
// (#578), so the CLI's check (#574) uses the host's redact config.
// Open to every caller: it reveals rule ids and lines, not secrets.
func (c *Controller) secretScan(_ context.Context, _ scope, p rpc.SecretScanParams) (any, error) {
	sc := c.scanner()
	res := rpc.SecretScanResult{Findings: []rpc.SecretFinding{}}
	for _, t := range p.Texts {
		for _, f := range sc.Find(t.Text) {
			res.Findings = append(res.Findings, rpc.SecretFinding{From: t.From, Rule: f.Rule, Line: f.Line})
		}
	}
	return res, nil
}

// redactWhoami masks secrets in each of texts, in place. When any changed
// it records one activity item naming what (never the secret).
func (c *Controller) redactWhoami(w rpc.Whoami, what, target string, texts ...*string) {
	changed := false
	red := c.redactor(nil)
	for _, text := range texts {
		if text == nil || *text == "" {
			continue
		}
		if r := red.Text(*text); r != *text {
			*text, changed = r, true
		}
	}
	if changed {
		c.recordRedacted(cmp.Or(w.Session, w.Actor), what, target)
	}
}

func (c *Controller) redactWrite(sc scope, what, target string, texts ...*string) {
	c.redactWhoami(sc.identity(), what, target, texts...)
}

// redactFile masks secrets in a copied artifact attachment, if it is
// text and at most maxRedactFile. It reports whether anything changed.
func redactFile(red *redact.Redactor, path string) (bool, error) {
	st, err := os.Stat(path)
	if err != nil || st.Size() > maxRedactFile {
		return false, err
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return false, err
	}
	if isBinary(b) {
		return false, nil
	}
	r := red.Text(string(b))
	if r == string(b) {
		return false, nil
	}
	return true, os.WriteFile(path, []byte(r), 0o640)
}

// isBinary is a NUL byte in the first 8KB, as git decides.
func isBinary(b []byte) bool {
	if len(b) > 8192 {
		b = b[:8192]
	}
	for _, c := range b {
		if c == 0 {
			return true
		}
	}
	return false
}

// pumpReconcile runs the GitHub App delivery reconcile (#335) every
// ingest.github_reconcile until the controller stops. Each pass covers
// deliveries since the previous pass (the first looks back one
// interval), so a delivery that failed while the controller was down
// for less than that is still found.
func (c *Controller) pumpReconcile(ctx context.Context) {
	for {
		every := c.config().Ingest.GitHubReconcile.OrOff(config.DefaultGitHubReconcile)
		if every > 0 {
			c.reconcileOnce(ctx, every)
		} else {
			every = time.Minute // re-read the config
		}
		select {
		case <-ctx.Done():
			return
		case <-c.after(every):
		}
	}
}

// reconcileOnce runs one pass for every github-app identity.
func (c *Controller) reconcileOnce(ctx context.Context, every time.Duration) {
	now := c.now()
	since := c.reconcileAt
	if since.IsZero() {
		since = now.Add(-every)
	}
	cfg := c.config()
	ok := true
	for _, name := range cfg.IdentityNames() {
		id := cfg.Identities[name]
		if id.Kind != config.IdentityGitHubApp {
			continue
		}
		r := &ingest.Reconcile{Client: c.githubApp(id)}
		res, err := r.Pass(ctx, since)
		if err != nil {
			ok = false
			if ctx.Err() == nil {
				c.log.WarnContext(ctx, "github reconcile", "identity", name, "err", err)
			}
			continue
		}
		if res.Failed > 0 {
			c.log.InfoContext(ctx, "github reconcile", "identity", name, "failed", res.Failed, "redelivered", res.Redelivered)
		}
	}
	// A failed pass keeps the old cutoff, so the next pass retries it.
	if ok {
		c.reconcileAt = now
	}
}

// Reasons a ticket is orphaned (the gauge's reason label).
const (
	orphanNoPool      = "no_pool"
	orphanUnknownPool = "unknown_pool"
)

// orphaned returns open, unclaimed tickets that no configured pool will
// claim: their pool is empty or not in the loaded config. A disabled
// pool's tickets wait for it to be enabled again, so they are not
// orphans (JOB-24).
func (c *Controller) orphaned(ctx context.Context, cfg *config.Config, project string, limit int) ([]domain.Ticket, error) {
	pools := make([]string, 0, len(cfg.Pools)+len(cfg.Disabled.Pools))
	for name := range cfg.Pools {
		pools = append(pools, name)
	}
	pools = append(pools, cfg.Disabled.Pools...)
	sort.Strings(pools)
	ts, err := c.store.List(ctx, store.Filter{
		Project: project, Kinds: domain.ClaimableKinds, Status: domain.StatusOpen, Unheld: true,
		PoolNotIn: pools, Limit: limit,
	})
	if err != nil {
		return nil, err
	}
	// Command and http steps have no pool on purpose: the controller
	// runs them (#396).
	out := ts[:0]
	for _, t := range ts {
		if f, err := domain.DecodeFields[domain.StepFields](t); t.Kind == domain.KindStep && err == nil && f.Auto() {
			continue
		}
		out = append(out, t)
	}
	return out, nil
}

func orphanReason(t domain.Ticket) string {
	if t.Pool == "" {
		return orphanNoPool
	}
	return orphanUnknownPool
}

// staleAttention lists orphaned tickets older than attention.orphan_age
// (#495): ad-hoc tickets nobody will claim otherwise sit in ready forever.
// The title carries the command that closes one.
func (c *Controller) staleAttention(ctx context.Context, cfg *config.Config) ([]rpc.AttentionItem, error) {
	age := cfg.Attention.OrphanAge.OrOff(config.DefaultOrphanAge)
	if age == 0 {
		return nil, nil
	}
	ts, err := c.orphaned(ctx, cfg, "", 0)
	if err != nil {
		return nil, err
	}
	now := c.now()
	var out []rpc.AttentionItem
	for _, t := range ts {
		if now.Sub(t.CreatedAt) < age {
			continue
		}
		it := attention.TicketItem(rpc.AttentionStale, t)
		it.Title = fmt.Sprintf("%s: no claimable pool (%s) for %s; if fixed: jobshop close %s -r cancelled",
			t.Title, orphanReason(t), now.Sub(t.CreatedAt).Truncate(time.Hour), t.ID)
		out = append(out, it)
	}
	return out, nil
}

// reportOrphans runs each tick and after a reload. It warns once per
// ticket and reason, so a stuck ticket does not log every tick, and sets
// the jobshop.tickets.orphaned gauge.
func (c *Controller) reportOrphans(ctx context.Context, cfg *config.Config) {
	ts, err := c.orphaned(ctx, cfg, "", 0)
	if err != nil {
		if ctx.Err() == nil {
			c.log.ErrorContext(ctx, "orphaned tickets", "err", err)
		}
		return
	}
	counts := map[string]int64{orphanNoPool: 0, orphanUnknownPool: 0}
	seen := map[string]string{}
	c.orphanMu.Lock()
	for _, t := range ts {
		r := orphanReason(t)
		counts[r]++
		seen[t.ID] = r
		if c.orphanWarned[t.ID] != r {
			c.log.WarnContext(ctx, "ticket has no claimable pool", "ticket", t.ID, "project", t.Project,
				"pool", t.Pool, "reason", r)
		}
	}
	// Dropping fixed tickets means a ticket that becomes orphaned again
	// warns again.
	c.orphanWarned = seen
	c.orphanMu.Unlock()
	if c.metrics == nil {
		return
	}
	for r, n := range counts {
		c.metrics.Orphaned.Record(ctx, n, metric.WithAttributes(telemetry.AttrReason.String(r)))
	}
}
