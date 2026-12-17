// Package ticketstore implements ticket, resource, thread, and collection
// operations shared by both SQL engines.
package ticketstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/nullism/bqb"
	"go.opentelemetry.io/otel/attribute"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/ids"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
)

// Backend supplies engine-specific transaction, dialect, and query behavior.
type Backend struct {
	Reader           DBTX
	Bind             func(*sql.Tx) DBTX
	Write            func(context.Context, func(*sql.Tx) error) error
	Render           func(*bqb.Query) (string, []any, error)
	ListQuery        func(store.Filter, int64) (*bqb.Query, error)
	CandidateQuery   func(store.ClaimNext, int64) *bqb.Query
	EndedExpr        string
	RecallSQL        string
	RecallMatch      func([]string) []string
	RecallRead       func(context.Context, func(DBTX) error) error
	Maintain         func(context.Context) error
	Constraint       func(error) error
	LabelsForSQL     string
	LabelsArg        func([]string) (any, error)
	AddTicketMetaSQL string
	Collections      CollectionDialect
	PrecheckLeases   bool
}

// slow records a child span when a store call takes at least store.SlowCall
// under a recording span in ctx (JOB-105). Arguments never go on a span.
func slow(ctx context.Context, op, coll string, start time.Time, errp *error) {
	if time.Since(start) < store.SlowCall {
		return
	}
	attrs := []attribute.KeyValue{telemetry.AttrStoreOp.String(op)}
	name := "store " + op
	if coll != "" {
		attrs = append(attrs, telemetry.AttrStoreColl.String(coll))
		name = "store " + coll + "." + op
	}
	telemetry.RecordSlow(ctx, name, start, store.SlowCall, *errp, attrs...)
}

// Maintain runs engine-specific planner maintenance when configured.
func (s *Core) Maintain(ctx context.Context) (err error) {
	defer slow(ctx, "maintain", "", time.Now(), &err)
	if s.engine.Maintain == nil {
		return nil
	}
	return s.engine.Maintain(ctx)
}

// Core owns the ticket clock, ID generators, and collection registry for one store.
type Core struct {
	engine    Backend
	ids       ids.Set
	idSpec    func(string) ids.Spec
	now, base func() time.Time
	created   monoClock
	prefix    func(string) string
	reg       collectionRegistry
}

// New seeds the creation clock from the writer before accepting requests.
func New(db *sql.DB, engine Backend, now func() time.Time, prefix func(string) string, spec func(string) ids.Spec) (*Core, error) {
	s := &Core{engine: engine, now: now, prefix: prefix, idSpec: spec}
	if s.now == nil {
		s.now = time.Now
	}
	// Creation times are strictly increasing (JOB-58); other writes never
	// go below the last one.
	clock := s.now
	s.now = func() time.Time { return s.created.Floor(clock()) }
	s.base = clock
	if s.prefix == nil {
		s.prefix = func(p string) string { return p }
	}
	var last int64
	if err := db.QueryRow("SELECT COALESCE(MAX(created_at), 0) FROM tickets").Scan(&last); err != nil {
		return nil, fmt.Errorf("seed creation clock: %w", err)
	}
	s.created.Seed(last)
	return s, nil
}

// Now returns the store clock floored at the last creation time.
func (s *Core) Now() time.Time { return s.now() }

func (s *Core) bind(tx *sql.Tx) DBTX {
	if s.engine.Bind != nil {
		return s.engine.Bind(tx)
	}
	return tx
}

func (s *Core) tx(ctx context.Context, fn func(db DBTX) error) error {
	return s.engine.Write(ctx, func(tx *sql.Tx) error { return fn(s.bind(tx)) })
}

func toTicket(r ticketRow) domain.Ticket {
	return domain.Ticket{
		ID:         r.ID,
		Project:    r.Project,
		Kind:       domain.Kind(r.Kind),
		Title:      r.Title,
		Body:       r.Body,
		Status:     domain.Status(r.Status),
		Resolution: r.Resolution,
		Priority:   int(r.Priority),
		Pool:       r.Pool,
		Holder:     r.Holder,
		LeaseUntil: FromNS(r.LeaseUntil),
		Fence:      r.Fence,
		ParentID:   r.ParentID.String,
		DeferUntil: FromNS(r.DeferUntil),
		Fields:     json.RawMessage(r.Fields),
		Meta:       json.RawMessage(r.Meta),
		Revision:   r.Revision,
		CreatedBy:  r.CreatedBy,
		CreatedAt:  FromNS(r.CreatedAt),
		UpdatedAt:  FromNS(r.UpdatedAt),
		ClosedAt:   FromNS(r.ClosedAt),
	}
}

func toTickets(rows []ticketRow) []domain.Ticket {
	out := make([]domain.Ticket, len(rows))
	for i, r := range rows {
		out[i] = toTicket(r)
	}
	return out
}

func notFound(err error, id string) error {
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: %s", domain.ErrNotFound, id)
	}
	return err
}

func (s *Core) withLabels(ctx context.Context, db DBTX, ts []domain.Ticket) ([]domain.Ticket, error) {
	if len(ts) == 0 {
		return ts, nil
	}
	idx := make(map[string]int, len(ts))
	keys := make([]string, len(ts))
	for i, t := range ts {
		idx[t.ID] = i
		keys[i] = t.ID
	}
	var arg any = keys
	if s.engine.LabelsArg != nil {
		var err error
		if arg, err = s.engine.LabelsArg(keys); err != nil {
			return nil, err
		}
	}
	err := eachQuery(ctx, db, s.engine.LabelsForSQL, func(r *sql.Rows) error {
		var id, label string
		if err := r.Scan(&id, &label); err != nil {
			return err
		}
		i := idx[id]
		ts[i].Labels = append(ts[i].Labels, label)
		return nil
	}, arg)
	if err != nil {
		return nil, err
	}
	return ts, nil
}

func (s *Core) get(ctx context.Context, db DBTX, id string) (domain.Ticket, error) {
	r, err := scanTicket(db.QueryRowContext(ctx, getTicketSQL, id))
	if err != nil {
		return domain.Ticket{}, notFound(err, id)
	}
	ts, err := s.withLabels(ctx, db, []domain.Ticket{toTicket(r)})
	if err != nil {
		return domain.Ticket{}, err
	}
	return ts[0], nil
}

// Get returns one ticket with its labels.
func (s *Core) Get(ctx context.Context, id string) (t domain.Ticket, err error) {
	defer slow(ctx, "get", "", time.Now(), &err)
	return s.get(ctx, s.engine.Reader, id)
}

func history(ctx context.Context, db DBTX, t domain.Ticket, at time.Time, actor, op string, diff any) error {
	d := []byte("{}")
	if diff != nil {
		var err error
		if d, err = json.Marshal(diff); err != nil {
			return err
		}
	}
	return execSQL(ctx, db, insertHistorySQL, t.ID, NS(at), actor, op, t.Revision, string(d))
}

// mutate is the single write path for an existing ticket: load, apply fn,
// write with a revision guard, record history.
func (s *Core) mutate(ctx context.Context, db DBTX, id, actor, op string,
	fn func(t *domain.Ticket) (diff any, err error),
) (domain.Ticket, error) {
	return s.mutateWith(ctx, db, id, actor, op, fn, nil)
}

// writeFn writes t (already at its new revision) over prev. It returns
// the rows changed; 0 means the write's guard did not hold.
type writeFn func(ctx context.Context, db DBTX, t domain.Ticket, prev int64, now time.Time) (int64, error)

// errGuard is a guarded write that matched no row; callers turn it into
// the error (or skip) that fits them.
var errGuard = errors.New("guard did not hold")

// mutateWith is mutate with a custom write. With w non-nil, a write that
// changes no row returns errGuard wrapped with ErrConflict.
func (s *Core) mutateWith(ctx context.Context, db DBTX, id, actor, op string,
	fn func(t *domain.Ticket) (diff any, err error), w writeFn,
) (domain.Ticket, error) {
	t, err := s.get(ctx, db, id)
	if err != nil {
		return t, err
	}
	diff, err := fn(&t)
	if err != nil {
		return domain.Ticket{}, err
	}
	now := s.now()
	prev := bump(&t, now)
	if w != nil {
		n, err := w(ctx, db, t, prev, now)
		if err != nil {
			return domain.Ticket{}, err
		}
		if n == 0 {
			return domain.Ticket{}, fmt.Errorf("%w: %s: %w", domain.ErrConflict, id, errGuard)
		}
		if err := history(ctx, db, t, now, actor, op, diff); err != nil {
			return domain.Ticket{}, err
		}
		return t, nil
	}
	cols := fieldColumns(t.Fields)
	n, err := writeTicket(ctx, db, t, cols, prev, now)
	if err != nil {
		return domain.Ticket{}, err
	}
	if n == 0 {
		return domain.Ticket{}, fmt.Errorf("%w: %s", domain.ErrConflict, id)
	}
	if err := s.syncMeta(ctx, db, id, t.Meta); err != nil {
		return domain.Ticket{}, err
	}
	if err := syncResources(ctx, db, id, t.Fields); err != nil {
		return domain.Ticket{}, err
	}
	if err := history(ctx, db, t, now, actor, op, diff); err != nil {
		return domain.Ticket{}, err
	}
	return t, nil
}

func (s *Core) insert(ctx context.Context, db DBTX, actor string, nt store.NewTicket) (domain.Ticket, error) {
	if nt.Project == "" {
		return domain.Ticket{}, fmt.Errorf("%w: project is required", domain.ErrInvalid)
	}
	fields, err := domain.NormalizeFields(nt.Kind, nt.Fields)
	if err != nil {
		return domain.Ticket{}, err
	}
	meta, err := domain.NormalizeMeta(nt.Meta)
	if err != nil {
		return domain.Ticket{}, err
	}
	id := nt.ID
	if id == "" {
		if id, err = s.mint(ctx, db, nt.Project, idTag(nt.Kind)); err != nil {
			return domain.Ticket{}, err
		}
	}
	prio := store.DefaultPriority
	if nt.Priority != nil {
		prio = *nt.Priority
	}
	// Strictly increasing per store (JOB-58), so tickets created in one
	// batch get distinct created_at in creation order.
	now := s.created.Next(s.base())
	var parent sql.NullString
	if nt.ParentID != "" {
		parent = sql.NullString{String: nt.ParentID, Valid: true}
	}
	cols := fieldColumns(fields)
	err = insertTicket(ctx, db, ticketRow{
		ID: id, Project: nt.Project, Kind: string(nt.Kind), Title: nt.Title, Body: nt.Body,
		Status: string(domain.StatusOpen), Priority: int64(prio), Pool: nt.Pool, Holder: nt.Holder,
		ParentID: parent, DeferUntil: NS(nt.DeferUntil),
		Fields: string(fields), Meta: string(meta), Revision: 1, CreatedBy: actor,
		CreatedAt: NS(now), UpdatedAt: NS(now),
		FKey: cols.key, FTo: cols.to, FState: cols.state, FWorkflow: cols.workflow,
		FIndex: cols.index, FWaiting: cols.waiting,
	})
	if err != nil {
		return domain.Ticket{}, s.Classify(err, id)
	}
	if err := s.syncMeta(ctx, db, id, meta); err != nil {
		return domain.Ticket{}, err
	}
	if err := syncResources(ctx, db, id, fields); err != nil {
		return domain.Ticket{}, err
	}
	for _, l := range nt.Labels {
		if err := s.addLabel(ctx, db, id, l); err != nil {
			return domain.Ticket{}, err
		}
	}
	t, err := s.get(ctx, db, id)
	if err != nil {
		return t, err
	}
	return t, history(ctx, db, t, now, actor, "create", createDiff(nt))
}

// Classify maps the driver's constraint failures to store errors.
func (s *Core) Classify(err error, id string) error {
	if err == nil {
		return nil
	}
	kind := s.engine.Constraint(err)
	switch {
	case kind == nil:
		return err
	case errors.Is(kind, domain.ErrNotFound):
		return fmt.Errorf("%w: %s: referenced ticket does not exist", domain.ErrNotFound, id)
	default:
		return fmt.Errorf("%w: %s: %w", kind, id, err)
	}
}

// Apply checks Unclaimed, inserts tickets, re-parents, removes and adds
// edges in one transaction.
func (s *Core) Apply(ctx context.Context, actor string, g store.Graph) (out []domain.Ticket, err error) {
	defer slow(ctx, "apply", "", time.Now(), &err)
	err = s.tx(ctx, func(db DBTX) error {
		for _, id := range slices.Sorted(maps.Keys(g.Revisions)) {
			t, err := s.get(ctx, db, id)
			if err != nil {
				return err
			}
			if t.Revision != g.Revisions[id] {
				return fmt.Errorf("%w: %s changed", domain.ErrConflict, id)
			}
		}
		for id, count := range g.Children {
			n, err := scanVal[int64](ctx, db, countChildrenSQL, id)
			if err != nil {
				return err
			}
			if n != count {
				return fmt.Errorf("%w: %s children changed", domain.ErrConflict, id)
			}
		}
		for _, id := range g.Unclaimed {
			t, err := s.get(ctx, db, id)
			if err != nil {
				return err
			}
			if t.Status != domain.StatusOpen || t.Holder != "" {
				return fmt.Errorf("%w: %s is %s (holder %q)", domain.ErrNotHolder, id, t.Status, t.Holder)
			}
		}
		out = make([]domain.Ticket, 0, len(g.Tickets))
		for _, nt := range g.Tickets {
			t, err := s.insert(ctx, db, actor, nt)
			if err != nil {
				return err
			}
			out = append(out, t)
		}
		for _, id := range slices.Sorted(maps.Keys(g.Reparent)) {
			parent := g.Reparent[id]
			if _, err := s.mutate(ctx, db, id, actor, "update", func(t *domain.Ticket) (any, error) {
				t.ParentID = parent
				return map[string]any{"parent_id": parent}, nil
			}); err != nil {
				return err
			}
			if err := execSQL(ctx, db, setParentSQL, sql.NullString{String: parent, Valid: parent != ""}, id); err != nil {
				return err
			}
		}
		for _, e := range g.RemoveEdges {
			if err := s.removeEdge(ctx, db, actor, e); err != nil {
				return err
			}
		}
		for _, e := range g.Edges {
			if err := s.addEdge(ctx, db, actor, e); err != nil {
				return err
			}
		}
		for _, id := range slices.Sorted(maps.Keys(g.Fields)) {
			if _, err := s.mutate(ctx, db, id, actor, "update", func(t *domain.Ticket) (any, error) {
				fields, err := domain.NormalizeFields(t.Kind, g.Fields[id])
				if err != nil {
					return nil, err
				}
				t.Fields = fields
				return map[string]any{"fields": fields}, nil
			}); err != nil {
				return err
			}
		}
		for _, id := range slices.Sorted(maps.Keys(g.Close)) {
			if _, err := s.mutate(ctx, db, id, actor, "close", func(t *domain.Ticket) (any, error) {
				d, _, err := closeRule(t, nil, g.Close[id], s.now())
				return d, err
			}); err != nil {
				return err
			}
		}
		for _, c := range g.Comments {
			if err := s.graphComment(ctx, db, actor, c); err != nil {
				return err
			}
		}
		return nil
	})
	return out, err
}

// NewID mints an id with the project's prefix, in its own transaction
// (seq bumps a counter).
func (s *Core) NewID(project string) (string, error) {
	var id string
	err := s.tx(context.Background(), func(db DBTX) error {
		var err error
		id, err = s.mint(context.Background(), db, project, "")
		return err
	})
	return id, err
}

// mint returns a new id for project inside the write transaction db.
func (s *Core) mint(ctx context.Context, db DBTX, project, tag string) (string, error) {
	var spec ids.Spec
	if s.idSpec != nil {
		spec = s.idSpec(project)
	}
	g, err := s.ids.Get(spec)
	if err != nil {
		return "", err
	}
	return ids.Mint(g, s.prefix(project), tag, func(prefix string) (int64, error) {
		return nextSeq(ctx, db, prefix)
	}, func(id string) (bool, error) { return scanVal[bool](ctx, db, ticketExistsSQL, id) })
}

// nextSeq bumps prefix's seq counter. The first use starts it past every
// seq-shaped id already under the prefix.
func nextSeq(ctx context.Context, db DBTX, prefix string) (int64, error) {
	n, err := scanVal[int64](ctx, db, bumpSeqSQL, prefix)
	if !errors.Is(err, sql.ErrNoRows) {
		return n, err
	}
	existing, err := scanStrings(ctx, db, ticketIDsWithPrefixSQL, prefix+"-")
	if err != nil {
		return 0, err
	}
	n = ids.SeqStart(prefix, existing)
	return n, execSQL(ctx, db, startSeqSQL, prefix, n)
}

// idTag is the kind tag in a new id: sessions get one so their ids are
// distinguishable from ticket ids (#615).
func idTag(k domain.Kind) string {
	if k == domain.KindSession {
		return ids.SessionTag
	}
	return ""
}

// Limit bounds ticket list results.
func Limit(n int) int64 {
	if n <= 0 {
		return store.DefaultLimit
	}
	return int64(n)
}

// Update applies u in one transaction: reopen, fields, labels, comment.
// Holder changes (pre-assignment) are allowed only while the ticket is
// open.
func (s *Core) Update(ctx context.Context, actor, id string, u store.Update) (t domain.Ticket, err error) {
	defer slow(ctx, "update", "", time.Now(), &err)
	if u.Comment != "" && strings.TrimSpace(u.Comment) == "" {
		return domain.Ticket{}, fmt.Errorf("%w: empty comment", domain.ErrInvalid)
	}
	extras := u.Reopen || len(u.AddLabels) > 0 || len(u.RemoveLabels) > 0 || u.Comment != ""
	// An update with nothing but labels or a comment leaves the revision
	// alone, as those writes always have.
	fields := !extras || u.IfRevision != 0 || u.Title != nil || u.Body != nil || u.Priority != nil ||
		u.Pool != nil || u.Holder != nil || u.DeferUntil != nil || u.Fields != nil || u.Meta != nil
	err = s.tx(ctx, func(db DBTX) error {
		if u.Reopen {
			if t, err = s.reopen(ctx, db, actor, id, u.IfRevision); err != nil {
				return err
			}
			u.IfRevision = 0
		}
		if fields {
			if t, err = s.updateFields(ctx, db, actor, id, u); err != nil {
				return err
			}
		}
		if !extras {
			return nil
		}
		if t, err = s.get(ctx, db, id); err != nil {
			return err
		}
		now := s.now()
		for _, l := range u.AddLabels {
			if slices.Contains(t.Labels, l) {
				continue
			}
			if err := s.addLabel(ctx, db, id, l); err != nil {
				return err
			}
			if err := history(ctx, db, t, now, actor, "label_add", map[string]any{"label": l}); err != nil {
				return err
			}
			t.Labels = append(t.Labels, l)
		}
		for _, l := range u.RemoveLabels {
			n, err := execRows(ctx, db, deleteLabelSQL, id, l)
			if err != nil {
				return err
			}
			if n == 0 {
				continue
			}
			if err := history(ctx, db, t, now, actor, "label_remove", map[string]any{"label": l}); err != nil {
				return err
			}
			t.Labels = slices.DeleteFunc(t.Labels, func(x string) bool { return x == l })
		}
		if u.Comment != "" {
			cid, err := scanVal[int64](ctx, db, insertCommentSQL, id, actor, u.Comment, NS(now))
			if err != nil {
				return s.Classify(err, id)
			}
			if err := history(ctx, db, t, now, actor, "comment", map[string]any{"comment": cid}); err != nil {
				return err
			}
		}
		if len(u.AddLabels) > 0 || len(u.RemoveLabels) > 0 {
			// Read back for the stored label order.
			t, err = s.get(ctx, db, id)
		}
		return err
	})
	return t, err
}

func (s *Core) updateFields(ctx context.Context, db DBTX, actor, id string, u store.Update) (domain.Ticket, error) {
	return s.mutate(ctx, db, id, actor, "update", func(t *domain.Ticket) (any, error) {
		return applyUpdate(t, u)
	})
}

func (s *Core) addEdge(ctx context.Context, db DBTX, actor string, e domain.Edge) error {
	if !e.Kind.Valid() {
		return fmt.Errorf("%w: edge kind %q", domain.ErrInvalid, e.Kind)
	}
	if e.From == e.To {
		return fmt.Errorf("%w: self edge on %s", domain.ErrInvalid, e.From)
	}
	if e.Kind.Blocking() {
		cycle, err := scanVal[bool](ctx, db, blockingPathExistsSQL, e.From, e.To)
		if err != nil {
			return err
		}
		if cycle {
			return fmt.Errorf("%w: %s -> %s", domain.ErrCycle, e.From, e.To)
		}
	}
	now := s.now()
	if err := execSQL(ctx, db, insertEdgeSQL, e.From, e.To, string(e.Kind), NS(now)); err != nil {
		return s.Classify(err, e.From)
	}
	t, err := s.get(ctx, db, e.From)
	if err != nil {
		return err
	}
	return history(ctx, db, t, now, actor, "edge_add", map[string]any{"to": e.To, "kind": e.Kind})
}

func (s *Core) removeEdge(ctx context.Context, db DBTX, actor string, e domain.Edge) error {
	n, err := execRows(ctx, db, deleteEdgeSQL, e.From, e.To, string(e.Kind))
	if err != nil {
		return err
	}
	if n == 0 {
		return fmt.Errorf("%w: edge %s -> %s (%s)", domain.ErrNotFound, e.From, e.To, e.Kind)
	}
	t, err := s.get(ctx, db, e.From)
	if err != nil {
		return err
	}
	return history(ctx, db, t, s.now(), actor, "edge_remove", map[string]any{"to": e.To, "kind": e.Kind})
}

func (s *Core) addLabel(ctx context.Context, db DBTX, id, label string) error {
	label = strings.TrimSpace(label)
	if label == "" {
		return fmt.Errorf("%w: empty label", domain.ErrInvalid)
	}
	return s.Classify(execSQL(ctx, db, insertLabelSQL, id, label), id)
}

// Record adds a history row without changing the ticket.
func (s *Core) Record(ctx context.Context, actor, id, op string, diff any) (err error) {
	defer slow(ctx, "record", "", time.Now(), &err)
	return s.tx(ctx, func(db DBTX) error {
		t, err := s.get(ctx, db, id)
		if err != nil {
			return err
		}
		return history(ctx, db, t, s.now(), actor, op, diff)
	})
}

// graphComment appends one Graph comment with its history row, as Update
// does for its Comment.
func (s *Core) graphComment(ctx context.Context, db DBTX, actor string, c store.GraphComment) error {
	if strings.TrimSpace(c.Body) == "" {
		return fmt.Errorf("%w: empty comment", domain.ErrInvalid)
	}
	t, err := s.get(ctx, db, c.TicketID)
	if err != nil {
		return err
	}
	now := s.now()
	cid, err := scanVal[int64](ctx, db, insertCommentSQL, c.TicketID, actor, c.Body, NS(now))
	if err != nil {
		return s.Classify(err, c.TicketID)
	}
	return history(ctx, db, t, now, actor, "comment", map[string]any{"comment": cid})
}
