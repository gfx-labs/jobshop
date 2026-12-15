// Package ticketservice owns ticket edits and inbox decisions inside the
// controller process. The controller authenticates callers and owns the store.
package ticketservice

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest/queue"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/writekey"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/support/redact"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Store exposes individual ticket operations and the collections used by
// inbox leases and write keys. It does not grant graph or lifecycle access.
type Store interface {
	ingest.InboxStore
	Get(context.Context, string) (domain.Ticket, error)
	List(context.Context, store.Filter) ([]domain.Ticket, error)
	Update(context.Context, string, string, store.Update) (domain.Ticket, error)
	Create(context.Context, string, store.NewTicket) (domain.Ticket, error)
	AddComment(context.Context, string, string, string) (domain.Comment, error)
}

// Service is shared by the controller's RPCs, pollers and supervisor.
// Passes take their config snapshot explicitly. Independent calls use Config.
type Service struct {
	Store   Store
	Config  func() *config.Config
	Root    config.Root
	Clock   clock.Clock
	Started time.Time
	Log     *slog.Logger
	Metrics *telemetry.Metrics
	Queue   *queue.Service

	GitHubApp      func(config.Identity) *github.Client
	LinearClient   func(*config.Config, string) (*linear.Client, error)
	RunHooks       func(context.Context, *config.Config, hooks.GuardEvent) hooks.Answer
	EnqueueHooks   func(context.Context, []domain.InboxItem) error
	Events         func([]domain.InboxItem)
	Threads        func() *threads.Engine
	DeliverThread  func(context.Context, threads.Thread, []threads.Comment, []*threads.Follower, time.Time, time.Duration) error
	AdmitActivity  func(context.Context, []rpc.ActivityItem)
	RecordRedacted func(actor, what, target string)
	AskedHuman     func(context.Context, string) (rpc.GuardResult, bool)

	upsertMu     sync.Mutex
	orphanMu     sync.Mutex
	orphanWarned map[string]string
	reconcileAt  time.Time
}

// EditSession retries from fresh fields. Only background saves detach writes from cancellation.
func (s *Service) EditSession(ctx, writeCtx context.Context, actor, id string, fn func(*domain.SessionFields)) error {
	for range 5 {
		t, f, err := s.LoadSession(ctx, id)
		if err != nil {
			return err
		}
		fn(&f)
		b, err := json.Marshal(f)
		if err != nil {
			return err
		}
		_, err = s.Store.Update(writeCtx, actor, id, store.Update{Fields: b, IfRevision: t.Revision})
		if !errors.Is(err, domain.ErrConflict) {
			return err
		}
	}
	return fmt.Errorf("%w: session %s kept changing", domain.ErrConflict, id)
}

// SetPackMeta replaces one pack without overwriting concurrent edits to other packs.
func (s *Service) SetPackMeta(ctx context.Context, actor, id, pack string, value any) (domain.Ticket, error) {
	return s.EditMeta(ctx, actor, id, func(_ domain.Ticket, m map[string]json.RawMessage) (bool, error) {
		b, err := json.Marshal(value)
		m[pack] = b
		return true, err
	})
}

// EditMeta replays the edit on conflict. Returning false skips the write.
func (s *Service) EditMeta(ctx context.Context, actor, id string, edit func(domain.Ticket, map[string]json.RawMessage) (bool, error)) (domain.Ticket, error) {
	for attempt := 0; ; attempt++ {
		t, err := s.Store.Get(ctx, id)
		if err != nil {
			return t, err
		}
		m := domain.MetaMap(t.Meta)
		if m == nil {
			m = map[string]json.RawMessage{}
		}
		if changed, err := edit(t, m); err != nil || !changed {
			return t, err
		}
		b, err := json.Marshal(m)
		if err != nil {
			return t, err
		}
		t, err = s.Store.Update(ctx, actor, id, store.Update{Meta: b, IfRevision: t.Revision})
		if attempt >= 5 || !errors.Is(err, domain.ErrConflict) {
			return t, err
		}
	}
}

// LoadSession reads the ticket and fields at the same revision.
func (s *Service) LoadSession(ctx context.Context, id string) (domain.Ticket, domain.SessionFields, error) {
	t, err := s.Store.Get(ctx, id)
	if err != nil {
		return t, domain.SessionFields{}, err
	}
	f, err := domain.DecodeFields[domain.SessionFields](t)
	return t, f, err
}

// upsertMetaPack holds the key of a ticket made by ticket.upsert (#577):
// meta.upsert.key.
const upsertMetaPack = "upsert"

// Upsert serializes reports so concurrent callers create one open task per key.
// Closing goes through the caller's normal ticket close path, including hooks.
func (s *Service) Upsert(ctx context.Context, actor string, p rpc.UpsertParams, closeTicket func(context.Context, rpc.CloseParams) (domain.Ticket, error)) (rpc.UpsertResult, error) {
	s.upsertMu.Lock()
	defer s.upsertMu.Unlock()
	// Upsert never makes a second open ticket for a key, so the newest
	// one is the open one if any is open.
	found, err := s.Store.List(ctx, store.Filter{Project: p.Project, MetaPack: upsertMetaPack, MetaKey: "key", MetaValue: p.Key, Order: store.OrderNewest, Limit: 1})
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
			if _, err := s.Store.AddComment(ctx, actor, cur.ID, note); err != nil {
				return rpc.UpsertResult{}, err
			}
		}
		t, err := closeTicket(ctx, rpc.CloseParams{ID: cur.ID, Resolution: p.Resolution})
		if err != nil {
			return rpc.UpsertResult{}, err
		}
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
		t, err := s.Store.Create(ctx, actor, store.NewTicket{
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
		t, err := s.Store.Update(ctx, actor, cur.ID, u)
		if err != nil {
			return rpc.UpsertResult{}, err
		}
		cur, op = &t, "updated"
	}
	for _, l := range p.Labels {
		if slices.Contains(cur.Labels, l) {
			continue
		}
		if _, err := s.Store.Update(ctx, actor, cur.ID, store.Update{AddLabels: []string{l}}); err != nil {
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

// WriteKeyClaim returns the caller's key and the scoped key used for recovery.
func (s *Service) WriteKeyClaim(ctx context.Context, project, actor string, p rpc.WriteKeyParams) (store.WriteKey, error) {
	if strings.TrimSpace(p.Key) == "" {
		return store.WriteKey{}, fmt.Errorf("%w: writekey.claim needs a key", domain.ErrInvalid)
	}
	k, err := writekey.Claim(ctx, s.Store, writeKeyName(project, p.Key), p.Op, actor)
	if err != nil {
		return store.WriteKey{}, err
	}
	k.Scoped = k.Key
	k.Key = p.Key
	return k, nil
}

// WriteKeyFinish records the first result for a claimed tracker write.
func (s *Service) WriteKeyFinish(ctx context.Context, project string, p rpc.WriteKeyParams) (store.WriteKey, error) {
	if strings.TrimSpace(p.Key) == "" || p.Result == "" {
		return store.WriteKey{}, fmt.Errorf("%w: writekey.finish needs a key and a result", domain.ErrInvalid)
	}
	k, err := writekey.Finish(ctx, s.Store, writeKeyName(project, p.Key), p.Result)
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

// SecretScan scans an outbound write's texts with the configured rules
// (#578), so the CLI's check (#574) uses the host's redact config.
// Open to every caller: it reveals rule ids and lines, not secrets.
func (s *Service) SecretScan(p rpc.SecretScanParams) rpc.SecretScanResult {
	sc := s.Config().Redact.Scanner()
	res := rpc.SecretScanResult{Findings: []rpc.SecretFinding{}}
	for _, t := range p.Texts {
		for _, f := range sc.Find(t.Text) {
			res.Findings = append(res.Findings, rpc.SecretFinding{From: t.From, Rule: f.Rule, Line: f.Line})
		}
	}
	return res
}

// RedactWrite masks secrets in each of texts, in place. When any changed
// it records one activity item naming what (never the secret).
func (s *Service) RedactWrite(actor, what, target string, texts ...*string) {
	changed := false
	red := s.Config().Redact.Scanner().Redactor(nil)
	for _, text := range texts {
		if text == nil || *text == "" {
			continue
		}
		if r := red.Text(*text); r != *text {
			*text, changed = r, true
		}
	}
	if changed {
		s.RecordRedacted(actor, what, target)
	}
}

// RedactFile masks secrets in a copied artifact attachment, if it is
// text and at most maxRedactFile. It reports whether anything changed.
func RedactFile(red *redact.Redactor, path string) (bool, error) {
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
