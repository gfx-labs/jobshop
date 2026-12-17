package journal

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/cenkalti/backoff/v5"

	host "github.com/gfx-labs/acphost/pkg/acphost"
	"go.opentelemetry.io/otel/metric"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/redact"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

const (
	shipEvery       = time.Second
	shipBatchBytes  = 1 << 20
	shipPendingMax  = 4 << 20 // per session; reading pauses past it
	shipBackoffMax  = time.Minute
	shipSaveEvery   = 5 * time.Second
	shipRecentClose = 24 * time.Hour // closed sessions picked up at start
)

// ShipOptions are the dependencies of a Shipper.
type ShipOptions struct {
	Store store.Store
	// Config returns the active config: victorialogs and the pools.
	Config func() *config.Config
	Now    func() time.Time
	After  func(d time.Duration) <-chan time.Time
	// SessionDir returns where a session's ndjson lives.
	SessionDir func(id string) string
	// Redactor redacts a session's rows with its env's secret values.
	Redactor func(session string) *redact.Redactor
	Log      *slog.Logger
	Metrics  *telemetry.Metrics
}

// Shipper holds per-session shipping state. mu serializes passes: the
// pump's and backfill's.
type Shipper struct {
	opts ShipOptions

	mu       sync.Mutex
	sessions map[string]*session
	started  bool
	retry    backoff.ExponentialBackOff
	retryAt  time.Time
	lastErr  string
	// lagMu guards lag, so attention does not wait on a slow insert.
	lagMu sync.Mutex
	// lag is the oldest unshipped frame age per pool, from the last pass.
	lag    map[string]time.Duration
	lagErr string
}

// NewShipper returns a shipper with nothing tracked; the first pass picks up
// open sessions and those closed in the last day.
func NewShipper(opts ShipOptions) *Shipper {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.After == nil {
		opts.After = time.After
	}
	if opts.Log == nil {
		opts.Log = slog.New(slog.DiscardHandler)
	}
	sh := &Shipper{opts: opts, sessions: map[string]*session{}, retry: backoff.ExponentialBackOff{InitialInterval: 2 * shipEvery, Multiplier: 2, MaxInterval: shipBackoffMax}}
	sh.retry.Reset()
	return sh
}

type session struct {
	t       domain.Ticket
	mapper  *Mapper
	off     int64 // journal bytes read
	shipped int64 // last seq VictoriaLogs accepted
	queued  int64 // last seq in pending or shipped
	saved   int64 // last seq written to the ticket
	savedAt time.Time
	pending []Row
	bytes   int
	closed  bool // ticket closed: drop once caught up
	eof     bool // the last read reached the end of the file
}

func (s *session) caughtUp() bool { return len(s.pending) == 0 && s.eof }

// NewClient returns the configured VictoriaLogs client, or nil.
func NewClient(cfg *config.Config) *Client {
	v := cfg.Journal.VictoriaLogs
	if v == nil {
		return nil
	}
	return &Client{URL: v.URL, Headers: v.HeaderValues(os.Getenv)}
}

func (sh *Shipper) since(t time.Time) time.Duration { return sh.opts.Now().Sub(t) }

// Run ships journals once a second until ctx ends, then saves cursors.
func (sh *Shipper) Run(ctx context.Context) {
	for {
		if cl := NewClient(sh.opts.Config()); cl != nil {
			// Errors are logged and counted in sendBatches.
			_, _ = sh.Pass(ctx, cl, false)
		}
		select {
		case <-ctx.Done():
			sh.mu.Lock()
			sh.saveCursors(context.WithoutCancel(ctx), true)
			sh.mu.Unlock()
			return
		case <-sh.opts.After(shipEvery):
		}
	}
}

// Pass reads new frames of tracked sessions, sends one or more batches
// and saves cursors. With force it ignores the retry backoff (backfill,
// tests). It returns the frames shipped and the last insert error.
func (sh *Shipper) Pass(ctx context.Context, cl *Client, force bool) (int, error) {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	return sh.pass(ctx, cl, force)
}

// pass is Pass under sh.mu.
func (sh *Shipper) pass(ctx context.Context, cl *Client, force bool) (int, error) {
	if err := sh.trackSessions(ctx, !sh.started); err != nil {
		return 0, err
	}
	sh.started = true
	for _, s := range sh.sessions {
		sh.readJournal(ctx, s)
	}
	n := 0
	var err error
	if force || !sh.opts.Now().Before(sh.retryAt) {
		n, err = sh.sendBatches(ctx, cl)
	}
	sh.saveCursors(ctx, false)
	sh.recordLag(ctx)
	sh.dropDone()
	return n, err
}

// dropDone forgets closed sessions that are shipped and saved.
func (sh *Shipper) dropDone() {
	for id, s := range sh.sessions {
		if s.closed && s.caughtUp() && s.saved == s.shipped {
			delete(sh.sessions, id)
		}
	}
}

// Backfill ships every tracked journal from its cursor now, adding
// sessions closed within since (all closed sessions when zero), and
// flushes VictoriaLogs so the rows are searchable when it returns.
func (sh *Shipper) Backfill(ctx context.Context, cl *Client, since time.Duration) (rpc.JournalBackfillResult, error) {
	res := rpc.JournalBackfillResult{}
	closed, err := sh.opts.Store.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusClosed, Order: store.OrderNewest, Limit: 1 << 20})
	if err != nil {
		return res, err
	}
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if err := sh.trackSessions(ctx, !sh.started); err != nil {
		return res, err
	}
	sh.started = true
	for _, t := range closed {
		if since > 0 && sh.since(t.ClosedAt) > since {
			continue
		}
		sh.trackSession(ctx, t)
	}
	before := map[*session]int64{}
	for _, s := range sh.sessions {
		before[s] = s.shipped
	}
	for {
		n, err := sh.pass(ctx, cl, true)
		res.Frames += n
		if err != nil {
			return rpc.JournalBackfillResult{}, err
		}
		// A session reading in chunks has more after a pass that shipped.
		more := false
		for _, s := range sh.sessions {
			if !s.caughtUp() {
				more = true
			}
		}
		if !more || n == 0 {
			break
		}
	}
	sh.saveCursors(ctx, true)
	sh.dropDone()
	for s, seq := range before {
		if s.shipped > seq {
			res.Sessions++
		}
	}
	if err := cl.Flush(ctx); err != nil {
		return rpc.JournalBackfillResult{}, err
	}
	return res, nil
}

// trackSessions adds open sessions, and at the first pass sessions closed
// in the last day, and marks closed ones.
func (sh *Shipper) trackSessions(ctx context.Context, first bool) error {
	open, err := sh.opts.Store.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen, Limit: 1 << 20})
	if err != nil {
		return err
	}
	seen := map[string]bool{}
	for _, t := range open {
		seen[t.ID] = true
		if _, ok := sh.sessions[t.ID]; !ok {
			sh.trackSession(ctx, t)
		}
	}
	for id, s := range sh.sessions {
		if !seen[id] && !s.closed {
			s.closed = true
		}
	}
	if first {
		closed, err := sh.opts.Store.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusClosed, Order: store.OrderNewest, Limit: 1000})
		if err != nil {
			return err
		}
		for _, t := range closed {
			if sh.since(t.ClosedAt) <= shipRecentClose {
				sh.trackSession(ctx, t)
			}
		}
	}
	return nil
}

// trackSession starts shipping t from its cursor. The journal is read
// from the start anyway: the mapper needs the earlier prompts to tag
// later frames with their ticket.
func (sh *Shipper) trackSession(ctx context.Context, t domain.Ticket) {
	if _, ok := sh.sessions[t.ID]; ok {
		return
	}
	f, _ := domain.DecodeFields[domain.SessionFields](t)
	var rd *redact.Redactor
	if sh.opts.Redactor != nil {
		rd = sh.opts.Redactor(t.ID)
	}
	lookupCtx := context.WithoutCancel(ctx)
	sh.sessions[t.ID] = &session{
		t: t, shipped: f.ShippedSeq, queued: f.ShippedSeq, saved: f.ShippedSeq, savedAt: sh.opts.Now(),
		closed: t.Status == domain.StatusClosed,
		mapper: &Mapper{
			Src:    Source{Project: t.Project, Pool: t.Pool, Session: t.ID},
			Redact: rd,
			Lookup: func(id string) Work { return sh.work(lookupCtx, id) },
		},
	}
}

// work resolves a ticket's run, workflow and step from the store, for row fields.
func (sh *Shipper) work(ctx context.Context, id string) Work {
	t, err := sh.opts.Store.Get(ctx, id)
	if err != nil || t.Kind != domain.KindStep {
		return Work{}
	}
	sf, err := domain.DecodeFields[domain.StepFields](t)
	if err != nil {
		return Work{}
	}
	w := Work{Run: sf.Run, Step: sf.Step}
	if run, err := sh.opts.Store.Get(ctx, sf.Run); err == nil {
		if rf, err := domain.DecodeFields[domain.RunFields](run); err == nil {
			w.Workflow = rf.Workflow
		}
	}
	return w
}

// readJournal maps frames after the session's read offset into pending
// rows, up to shipPendingMax bytes.
func (sh *Shipper) readJournal(ctx context.Context, s *session) {
	if s.bytes >= shipPendingMax {
		s.eof = false
		return
	}
	path := filepath.Join(sh.opts.SessionDir(s.t.ID), host.JournalFile)
	frames, off, err := host.ReadFrom(path, s.off)
	if err != nil {
		if !errors.Is(err, fs.ErrNotExist) && ctx.Err() == nil {
			sh.opts.Log.WarnContext(ctx, "journal ship: read", "session", s.t.ID, "err", err)
		}
		// No journal (yet, or the dir was pruned): nothing to ship.
		s.eof = true
		return
	}
	s.eof = true
	for i, f := range frames {
		if f.Seq <= s.queued {
			s.mapper.Observe(f)
			continue
		}
		row, err := s.mapper.Map(f)
		if err != nil {
			continue
		}
		s.pending = append(s.pending, row)
		s.queued = f.Seq
		s.bytes += len(row.Line) + 1
		if s.bytes >= shipPendingMax && i < len(frames)-1 {
			// Stop here; the next read starts after this frame. ReadFrom
			// has no per-frame offsets, so re-read from the start and
			// skip by seq instead.
			s.off = 0
			s.mapper = &Mapper{Src: s.mapper.Src, Redact: s.mapper.Redact, Lookup: s.mapper.Lookup}
			s.eof = false
			return
		}
	}
	s.off = off
}

// sendBatches posts pending rows in batches of about shipBatchBytes. A
// failed batch stays pending and sets the backoff.
func (sh *Shipper) sendBatches(ctx context.Context, cl *Client) (int, error) {
	total := 0
	for {
		var body bytes.Buffer
		type part struct {
			s *session
			n int
		}
		var parts []part
		for _, s := range sh.sessions {
			n := 0
			for _, r := range s.pending {
				if body.Len() > 0 && body.Len()+len(r.Line)+1 > shipBatchBytes {
					break
				}
				body.Write(r.Line)
				body.WriteByte('\n')
				n++
			}
			if n > 0 {
				parts = append(parts, part{s, n})
			}
			if body.Len() >= shipBatchBytes {
				break
			}
		}
		if len(parts) == 0 {
			sh.retry.Reset()
			sh.lastErr = ""
			return total, nil
		}
		if err := cl.Insert(ctx, body.Bytes()); err != nil {
			sh.lastErr = err.Error()
			wait := sh.retry.NextBackOff()
			sh.retryAt = sh.opts.Now().Add(wait)
			for _, p := range parts {
				sh.opts.Metrics.JournalErrors.Add(ctx, 1, metric.WithAttributes(telemetry.AttrPool.String(p.s.t.Pool)))
			}
			if ctx.Err() == nil {
				sh.opts.Log.WarnContext(ctx, "journal ship", "err", err, "retry_in", wait)
			}
			return total, err
		}
		for _, p := range parts {
			s := p.s
			sent := s.pending[:p.n]
			b := 0
			for _, r := range sent {
				b += len(r.Line) + 1
			}
			s.shipped = sent[len(sent)-1].Seq
			s.pending = s.pending[p.n:]
			s.bytes -= b
			attrs := metric.WithAttributes(telemetry.AttrPool.String(s.t.Pool))
			sh.opts.Metrics.JournalFrames.Add(ctx, int64(p.n), attrs)
			sh.opts.Metrics.JournalBytes.Add(ctx, int64(b), attrs)
			total += p.n
		}
	}
}

// saveCursor raises the session's ShippedSeq to seq with a revision check.
func (sh *Shipper) saveCursor(ctx context.Context, id string, seq int64) error {
	writeCtx := context.WithoutCancel(ctx)
	for range 5 {
		t, err := sh.opts.Store.Get(ctx, id)
		if err != nil {
			return err
		}
		if t.Kind != domain.KindSession {
			return fmt.Errorf("%w: %s is a %s, not a session", domain.ErrInvalid, id, t.Kind)
		}
		if err := domain.EditFields(&t, func(f *domain.SessionFields) {
			f.ShippedSeq = max(f.ShippedSeq, seq)
		}); err != nil {
			return err
		}
		_, err = sh.opts.Store.Update(writeCtx, "controller", id, store.Update{Fields: t.Fields, IfRevision: t.Revision})
		if !errors.Is(err, domain.ErrConflict) {
			return err
		}
	}
	return fmt.Errorf("%w: session %s kept changing", domain.ErrConflict, id)
}

// saveCursors writes moved cursors to the session tickets, each at most
// every shipSaveEvery unless force or the session is closed.
func (sh *Shipper) saveCursors(ctx context.Context, force bool) {
	for _, s := range sh.sessions {
		if s.shipped == s.saved || (!force && !s.closed && sh.since(s.savedAt) < shipSaveEvery) {
			continue
		}
		seq := s.shipped
		if err := sh.saveCursor(ctx, s.t.ID, seq); err != nil {
			if ctx.Err() == nil {
				sh.opts.Log.WarnContext(ctx, "journal ship: save cursor", "session", s.t.ID, "err", err)
			}
			continue
		}
		s.saved, s.savedAt = seq, sh.opts.Now()
	}
}

// recordLag sets the lag gauge per pool: the age of the oldest pending
// row, 0 when every session is caught up.
func (sh *Shipper) recordLag(ctx context.Context) {
	lag := map[string]time.Duration{}
	for p := range sh.opts.Config().Pools {
		lag[p] = 0
	}
	now := sh.opts.Now()
	for _, s := range sh.sessions {
		if len(s.pending) == 0 {
			continue
		}
		age := max(now.Sub(time.UnixMilli(s.pending[0].T)), 0)
		lag[s.t.Pool] = max(lag[s.t.Pool], age)
	}
	for p, d := range lag {
		sh.opts.Metrics.JournalLag.Record(ctx, d.Seconds(), metric.WithAttributes(telemetry.AttrPool.String(p)))
	}
	sh.lagMu.Lock()
	sh.lag, sh.lagErr = lag, sh.lastErr
	sh.lagMu.Unlock()
}

// LagAttention is attention journal-lag: a pool whose oldest unshipped
// frame is older than lag_max.
func (sh *Shipper) LagAttention(cfg *config.Config) []rpc.AttentionItem {
	if cfg.Journal.VictoriaLogs == nil {
		return nil
	}
	maxLag := cfg.Journal.LagMax.Or(config.DefaultJournalLagMax)
	sh.lagMu.Lock()
	defer sh.lagMu.Unlock()
	var items []rpc.AttentionItem
	for p, d := range sh.lag {
		if d <= maxLag {
			continue
		}
		title := fmt.Sprintf("journal shipping for pool %s is %s behind (lag_max %s)", p, d.Truncate(time.Second), maxLag)
		if sh.lagErr != "" {
			title += ": " + sh.lagErr
		}
		items = append(items, rpc.AttentionItem{Kind: rpc.AttentionJournalLag, ID: "journal-lag:" + p, Title: title, Since: sh.opts.Now().Add(-d)})
	}
	return items
}
