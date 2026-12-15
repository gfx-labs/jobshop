package control

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/session"
	"github.com/gfx-labs/jobshop/pkg/knowledge"
	"github.com/gfx-labs/jobshop/pkg/storage/journal"
	"github.com/gfx-labs/jobshop/pkg/storage/journal/ship"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/redact"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// session.journal (#529): read-only, paged, redacted access to a
// session's ACP journal. It reads the host's journal.ndjson through
// acphost's reader, so it works for live and ended sessions while the
// session dir exists. It takes the session id only, so a later
// multi-controller setup can forward it to the owner unchanged.
//
// The reading lives in pkg/storage/journal/read (JOB-140). This file is
// the access boundary: it finds the ticket, decides with canReadJournal
// and hands the reader an authorized journal.Access.

// grantSessionJournal lets a pool read journals in its project.
const grantSessionJournal = "session-journal"

func (c *Controller) sessionJournal(ctx context.Context, sc scope, p rpc.SessionJournalParams) (any, error) {
	if p.ID == "" {
		return nil, fmt.Errorf("%w: session id is required", domain.ErrInvalid)
	}
	if err := journal.ValidatePage(p); err != nil {
		return nil, err
	}
	t, err := c.store.Get(ctx, p.ID)
	if err != nil {
		return nil, err
	}
	if t.Kind != domain.KindSession {
		return nil, fmt.Errorf("%w: %s is a %s, not a session", domain.ErrInvalid, p.ID, t.Kind)
	}
	if err := c.canReadJournal(sc, t); err != nil {
		return nil, err
	}
	dir := c.root.SessionDir(t.ID)
	res, err := journal.Page(journal.Access{Dir: dir, Redact: c.redactor(sessionEnv(dir))}, p)
	if err != nil {
		return nil, err
	}
	return res, nil
}

// sessionEnv is the env the session's agent ran with, for redacting its
// secret values: this controller's inherited env plus the spec's. The
// controller reads the spec so the journal package does not import
// session ownership (JOB-173).
func sessionEnv(dir string) []string {
	env := os.Environ()
	if s, err := session.Read(dir); err == nil {
		env = append(env, s.Env...)
	}
	return env
}

// canReadJournal: admin; a session for itself; a pool with the
// session-journal grant for sessions in its project.
func (c *Controller) canReadJournal(sc scope, t domain.Ticket) error {
	if sc.admin || sc.session == t.ID {
		return nil
	}
	if p, ok := c.config().Pools[sc.pool]; ok && p.Allows(grantSessionJournal) {
		if t.Project != sc.project {
			return forbidden("session %s is not in project %s", t.ID, sc.project)
		}
		return nil
	}
	return forbidden("reading another session's journal needs the admin socket or pool admin grant %q", grantSessionJournal)
}

// grantJournalSearch lets a pool search its own project's journals.
const grantJournalSearch = "journal-search"

// errNoVictoriaLogs is journal.search and backfill without config.
var errNoVictoriaLogs = fmt.Errorf("%w: journal search needs journal.victorialogs", domain.ErrInvalid)

// journalSearch runs a LogsQL query on VictoriaLogs (#530). Admin sees
// every project; a pool with the journal-search grant only its own,
// enforced by VictoriaLogs' extra_stream_filters, outside the query text.
// The grant and the project scope are decided here; the journal package runs the
// query (JOB-140).
func (c *Controller) journalSearch(ctx context.Context, sc scope, p rpc.JournalSearchParams) (any, error) {
	if err := c.requireGrant(sc, grantJournalSearch, "journal search"); err != nil {
		return nil, err
	}
	cl := ship.Client(c.config())
	if cl == nil {
		return nil, errNoVictoriaLogs
	}
	s := journal.Search{Client: cl, Now: c.now(), JournalSearchParams: p}
	if !sc.admin {
		s.Project = sc.project
	}
	res, err := journal.RunSearch(ctx, s)
	if err != nil {
		return nil, err
	}
	return res, nil
}

// journalBackfill ships every tracked journal from its cursor now (#530),
// adding sessions closed within Since (all closed sessions when zero), and
// flushes VictoriaLogs so the rows are searchable when it returns. The
// shipper does the work; this is the admin check.
func (c *Controller) journalBackfill(ctx context.Context, sc scope, p rpc.JournalBackfillParams) (any, error) {
	if !sc.admin {
		return nil, forbidden("journal backfill needs the admin socket")
	}
	cl := ship.Client(c.config())
	if cl == nil {
		return nil, errNoVictoriaLogs
	}
	res, err := c.shipper().Backfill(ctx, cl, p.Since)
	if err != nil {
		return nil, err
	}
	return res, nil
}

// journalHost provides the reads shared by shipping and compression.
type journalHost struct{ c *Controller }

func (h journalHost) Now() time.Time              { return h.c.now() }
func (h journalHost) SessionDir(id string) string { return h.c.root.SessionDir(id) }
func (h journalHost) List(ctx context.Context, f store.Filter) ([]domain.Ticket, error) {
	return h.c.store.List(ctx, f)
}

type shipHost struct{ journalHost }

func (h shipHost) Config() *config.Config                 { return h.c.config() }
func (h shipHost) After(d time.Duration) <-chan time.Time { return h.c.after(d) }
func (h shipHost) Redactor(session string) *redact.Redactor {
	return h.c.redactor(sessionEnv(h.SessionDir(session)))
}

func (h shipHost) SaveCursor(ctx context.Context, session string, seq int64) error {
	return h.c.updateSessionFields(ctx, session, func(f *domain.SessionFields) { f.ShippedSeq = max(f.ShippedSeq, seq) })
}

// Work is a ticket's run, workflow and step, for row fields.
func (h shipHost) Work(id string) journal.Work {
	ctx := context.WithoutCancel(h.c.ctx)
	t, err := h.c.store.Get(ctx, id)
	if err != nil || t.Kind != domain.KindStep {
		return journal.Work{}
	}
	sf, err := domain.DecodeFields[domain.StepFields](t)
	if err != nil {
		return journal.Work{}
	}
	w := journal.Work{Run: sf.Run, Step: sf.Step}
	if run, err := h.c.store.Get(ctx, sf.Run); err == nil {
		if rf, err := domain.DecodeFields[domain.RunFields](run); err == nil {
			w.Workflow = rf.Workflow
		}
	}
	return w
}

// maybeCompressJournals is the tick step: it starts a sweep when due.
func (c *Controller) maybeCompressJournals(_ context.Context, passCfg *config.Config) {
	c.compressor().Maybe(passCfg.Journal.Compress)
}

// compressHost is the controller as compress.Host.
type compressHost struct{ journalHost }

func (h compressHost) Go(f func())              { h.c.wg.Go(f) }
func (h compressHost) Context() context.Context { return h.c.ctx }

// recall searches comments, session journals and learnings (#265). The
// project scope is decided here and the three sources are merged here;
// journal.Recall and learning.Recall query their own collections, and
// journal.Summary builds what indexJournal writes (JOB-140).
func (c *Controller) recall(ctx context.Context, sc scope, p rpc.RecallParams) (any, error) {
	proj := p.Project
	if !sc.admin {
		var err error
		if proj, err = c.project(sc, p.Project); err != nil {
			return nil, err
		}
	}
	limit := p.Limit
	if limit <= 0 {
		limit = recallLimit
	}
	want := func(kind string) bool { return p.Kind == "" || p.Kind == kind }
	var sources [][]store.RecallHit
	if want(store.RecallComment) {
		hits, err := c.store.Recall(ctx, store.RecallQuery{Text: p.Query, Project: proj, TicketID: p.TicketID, Limit: limit})
		if err != nil {
			return nil, err
		}
		sources = append(sources, hits)
	}
	if want(store.RecallJournal) {
		hits, err := journal.Recall(ctx, c.store, p.Query, proj, p.TicketID, limit)
		if err != nil {
			return nil, err
		}
		sources = append(sources, hits)
	}
	if want(store.RecallLearning) {
		hits, err := knowledge.RecallLearnings(ctx, c.store, p.Query, proj, p.TicketID, limit)
		if err != nil {
			return nil, err
		}
		sources = append(sources, hits)
	}
	return mergeRecall(sources, limit), nil
}

// recallLimit is recall's limit when none is given.
const recallLimit = 10

// mergeRecall interleaves the hits of each source round robin, each in
// its own rank order: comments, journals and learnings have separate
// full-text indexes (#579) and their scores do not compare.
func mergeRecall(sources [][]store.RecallHit, limit int) []store.RecallHit {
	out := []store.RecallHit{}
	for i := 0; len(out) < limit; i++ {
		more := false
		for _, s := range sources {
			if i < len(s) && len(out) < limit {
				out = append(out, s[i])
				more = true
			}
		}
		if !more {
			break
		}
	}
	return out
}
