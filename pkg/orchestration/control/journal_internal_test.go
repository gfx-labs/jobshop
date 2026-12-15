package control

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	acp "github.com/coder/acp-go-sdk"
	host "github.com/gfx-labs/acphost/pkg/acphost"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/journal"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var journalYAML = strings.Replace(scanYAML, "pools:\n", "pools:\n  reader: {agent: fake, dir: %[1]q, admin: [session-journal]}\n", 1)

// writeJournal writes n frames: odd seqs are agent message chunks, even
// seqs controller prompts. Frame 3 carries a secret-named key.
func writeJournal(t *testing.T, c *Controller, id string, n int) {
	t.Helper()
	dir := c.root.SessionDir(id)
	require.NoError(t, os.MkdirAll(dir, 0o700))
	var b strings.Builder
	for i := 1; i <= n; i++ {
		from, msg := "controller", `{"jsonrpc":"2.0","id":1,"method":"session/prompt","params":{}}`
		if i%2 == 1 {
			from, msg = "agent", fmt.Sprintf(`{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"agent_message_chunk","content":{"text":"hi %d"}}}}`, i)
		}
		if i == 3 {
			msg = `{"jsonrpc":"2.0","method":"session/update","params":{"update":{"sessionUpdate":"agent_message_chunk","api_key":"sk-supersecretvalue123"}}}`
		}
		fmt.Fprintf(&b, `{"seq":%d,"t":%d,"from":%q,"msg":%s}`+"\n", i, 1000+i, from, msg)
	}
	require.NoError(t, os.WriteFile(filepath.Join(dir, "journal.ndjson"), []byte(b.String()), 0o600))
}

func TestSessionJournal(t *testing.T) {
	t.Parallel()
	c, _, _ := scanControllerYAML(t, journalYAML)
	ctx := t.Context()
	admin := scope{admin: true, actor: "admin"}
	sess := mkTicket(t, c, store.NewTicket{Kind: domain.KindSession, Pool: "dev", Fields: json.RawMessage(`{"agent":"fake"}`)})
	writeJournal(t, c, sess.ID, 10)

	page := func(sc scope, p rpc.SessionJournalParams) rpc.SessionJournalResult {
		t.Helper()
		out, err := c.sessionJournal(ctx, sc, p)
		require.NoError(t, err)
		return out.(rpc.SessionJournalResult)
	}
	seqs := func(r rpc.SessionJournalResult) []int64 {
		var s []int64
		for _, f := range r.Frames {
			s = append(s, f.Seq)
		}
		return s
	}

	// Paging by seq.
	r := page(admin, rpc.SessionJournalParams{ID: sess.ID, Limit: 4})
	assert.Equal(t, []int64{1, 2, 3, 4}, seqs(r))
	assert.False(t, r.Done)
	assert.Equal(t, int64(4), r.NextSeq)
	r = page(admin, rpc.SessionJournalParams{ID: sess.ID, SinceSeq: r.NextSeq, Limit: 4})
	assert.Equal(t, []int64{5, 6, 7, 8}, seqs(r))
	r = page(admin, rpc.SessionJournalParams{ID: sess.ID, SinceSeq: r.NextSeq, Limit: 4})
	assert.Equal(t, []int64{9, 10}, seqs(r))
	assert.True(t, r.Done)
	assert.Equal(t, int64(10), r.NextSeq)

	// Kinds and from filters.
	r = page(admin, rpc.SessionJournalParams{ID: sess.ID, Kinds: []string{"session/prompt"}})
	assert.Equal(t, []int64{2, 4, 6, 8, 10}, seqs(r))
	r = page(admin, rpc.SessionJournalParams{ID: sess.ID, Kinds: []string{"agent_message_chunk"}, Limit: 2})
	assert.Equal(t, []int64{1, 3}, seqs(r))
	r = page(admin, rpc.SessionJournalParams{ID: sess.ID, From: "agent"})
	assert.Equal(t, []int64{1, 3, 5, 7, 9}, seqs(r))

	// Redaction.
	r = page(admin, rpc.SessionJournalParams{ID: sess.ID, SinceSeq: 2, Limit: 1})
	require.Len(t, r.Frames, 1)
	assert.NotContains(t, string(r.Frames[0].Msg), "supersecretvalue")
	assert.True(t, json.Valid(r.Frames[0].Msg))

	// A session reads its own; another session without the grant is refused.
	own := scope{actor: sess.ID, session: sess.ID, project: "js", pool: "dev"}
	assert.Len(t, page(own, rpc.SessionJournalParams{ID: sess.ID}).Frames, 10)
	other := mkTicket(t, c, store.NewTicket{Kind: domain.KindSession, Pool: "dev", Fields: json.RawMessage(`{"agent":"fake"}`)})
	_, err := c.sessionJournal(ctx, scope{actor: other.ID, session: other.ID, project: "js", pool: "dev"}, rpc.SessionJournalParams{ID: sess.ID})
	require.ErrorIs(t, err, rpc.ErrForbidden)

	// A granted pool reads sessions in its project, not another project's.
	reader := scope{actor: "r", session: "r", project: "js", pool: "reader"}
	assert.Len(t, page(reader, rpc.SessionJournalParams{ID: sess.ID}).Frames, 10)
	foreign := mkTicket(t, c, store.NewTicket{Project: "zz", Kind: domain.KindSession, Pool: "dev", Fields: json.RawMessage(`{"agent":"fake"}`)})
	writeJournal(t, c, foreign.ID, 2)
	_, err = c.sessionJournal(ctx, reader, rpc.SessionJournalParams{ID: foreign.ID})
	require.ErrorIs(t, err, rpc.ErrForbidden)

	// An ended session's journal is still readable.
	_, err = store.Close(ctx, c.store, "admin", sess.ID, nil, "done")
	require.NoError(t, err)
	assert.Len(t, page(admin, rpc.SessionJournalParams{ID: sess.ID}).Frames, 10)

	// Not a session.
	task := mkTicket(t, c, store.NewTicket{})
	_, err = c.sessionJournal(ctx, admin, rpc.SessionJournalParams{ID: task.ID})
	require.ErrorIs(t, err, domain.ErrInvalid)
}

// subscribePeer is a socket peer for sessionSubscribe: notifications sent
// on conn arrive at the other end of a pipe and are collected.
type subscribePeer struct {
	mu   sync.Mutex
	seqs []int64
}

func newSubscribePeer(t *testing.T) (*peer, *subscribePeer) {
	t.Helper()
	ar, aw := io.Pipe()
	br, bw := io.Pipe()
	t.Cleanup(func() { _ = aw.Close(); _ = bw.Close() })
	got := &subscribePeer{}
	// The far end decodes session.event notifications.
	_ = acp.NewConnection(func(_ context.Context, method string, params json.RawMessage) (any, *acp.RequestError) {
		if method == rpc.NotifySessionEvent {
			var ev rpc.SessionEvent
			if json.Unmarshal(params, &ev) == nil && ev.Seq > 0 {
				got.mu.Lock()
				got.seqs = append(got.seqs, ev.Seq)
				got.mu.Unlock()
			}
		}
		return nil, nil
	}, bw, ar)
	conn := acp.NewConnection(func(context.Context, string, json.RawMessage) (any, *acp.RequestError) { return nil, nil }, aw, br)
	return &peer{conn: conn}, got
}

func (s *subscribePeer) get() []int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]int64(nil), s.seqs...)
}

// TestJournalCompressSweep: a session closed longer than
// journal.compress.after ago has its journal compressed by the sweep;
// a newer one and an open one are left. The compressed journal is still
// served by session.journal, session.subscribe (since and tail) and the
// recall index.
func TestJournalCompressSweep(t *testing.T) {
	t.Parallel()
	c, clk, _ := scanControllerYAML(t, journalYAML)
	ctx := t.Context()
	cfg := *c.config()
	cfg.Journal.Compress.After = "24h"
	cfg.Journal.Compress.Level = 3
	lc, err := newLiveConfig(&cfg)
	require.NoError(t, err)
	c.live.Store(lc)

	mk := func() domain.Ticket {
		s := mkTicket(t, c, store.NewTicket{Kind: domain.KindSession, Pool: "dev", Fields: json.RawMessage(`{"agent":"fake"}`)})
		writeJournal(t, c, s.ID, 10)
		return s
	}
	old, newer, open := mk(), mk(), mk()
	_, err = store.Close(ctx, c.store, "controller", old.ID, nil, "done")
	require.NoError(t, err)
	clk.advance(23 * time.Hour)
	_, err = store.Close(ctx, c.store, "controller", newer.ID, nil, "done")
	require.NoError(t, err)
	clk.advance(2 * time.Hour)

	c.maybeCompressJournals(t.Context(), c.config())
	c.wg.Wait()
	assert.False(t, c.compressor().Running())

	plain := func(id string) string { return filepath.Join(c.root.SessionDir(id), host.JournalFile) }
	zst := func(id string) string { return filepath.Join(c.root.SessionDir(id), host.CompressedJournalFile) }
	assert.NoFileExists(t, plain(old.ID))
	assert.FileExists(t, zst(old.ID))
	assert.FileExists(t, plain(newer.ID), "closed less than after ago")
	assert.FileExists(t, plain(open.ID), "still open")

	// The hour has not passed: no second sweep.
	before := c.compressor().LastSweep()
	assert.False(t, before.IsZero())
	c.maybeCompressJournals(t.Context(), c.config())
	assert.Equal(t, before, c.compressor().LastSweep())

	admin := scope{admin: true, actor: "admin"}
	out, err := c.sessionJournal(ctx, admin, rpc.SessionJournalParams{ID: old.ID, SinceSeq: 6})
	require.NoError(t, err)
	var seqs []int64
	for _, f := range out.(rpc.SessionJournalResult).Frames {
		seqs = append(seqs, f.Seq)
	}
	assert.Equal(t, []int64{7, 8, 9, 10}, seqs)
	assert.NotContains(t, string(out.(rpc.SessionJournalResult).Frames[0].Msg), "sk-supersecret")

	seq, _ := host.JournalTail(c.root.SessionDir(old.ID))
	assert.Equal(t, int64(10), seq)

	subscribe := func(p rpc.SessionSubscribeParams) []int64 {
		t.Helper()
		pr, got := newSubscribePeer(t)
		sc := admin
		sc.peer = pr
		res, err := c.sessionSubscribe(ctx, sc, p)
		require.NoError(t, err)
		r := res.(rpc.SessionSubscribeResult)
		assert.True(t, r.Closed)
		assert.Equal(t, int64(10), r.Seq)
		require.Eventually(t, func() bool { s := got.get(); return len(s) > 0 && s[len(s)-1] == 10 }, 5*time.Second, 10*time.Millisecond)
		return got.get()
	}
	assert.Equal(t, []int64{9}, subscribe(rpc.SessionSubscribeParams{ID: old.ID, SinceSeq: 8})[:1])
	for _, s := range subscribe(rpc.SessionSubscribeParams{ID: old.ID, Tail: 3}) {
		assert.Greater(t, s, int64(7), "only the last 3 frames")
	}

	// Recall indexes a compressed journal through the acphost reader.
	r := &runner{c: c, id: old.ID, pool: "dev", ctx: ctx, dir: c.root.SessionDir(old.ID), log: c.log}
	r.indexJournal(ctx, old.ID)
	hits, err := journal.Recall(ctx, c.store, "hi", "", "", 5)
	require.NoError(t, err)
	var refs []string
	for _, h := range hits {
		refs = append(refs, h.Ref)
	}
	assert.Contains(t, refs, old.ID)
}

// TestJournalCompressOff: with journal.compress.after empty nothing runs.
func TestJournalCompressOff(t *testing.T) {
	t.Parallel()
	c, clk, _ := scanControllerYAML(t, journalYAML)
	s := mkTicket(t, c, store.NewTicket{Kind: domain.KindSession, Pool: "dev", Fields: json.RawMessage(`{"agent":"fake"}`)})
	writeJournal(t, c, s.ID, 3)
	_, err := store.Close(t.Context(), c.store, "controller", s.ID, nil, "done")
	require.NoError(t, err)
	clk.advance(1000 * time.Hour)
	c.maybeCompressJournals(t.Context(), c.config())
	c.wg.Wait()
	_, err = os.Stat(filepath.Join(c.root.SessionDir(s.ID), host.JournalFile))
	require.NoError(t, err)
	assert.True(t, c.compressor().LastSweep().IsZero())
}

// searchYAML adds a second project and a pool with the journal-search
// grant to journalYAML. vl is the VictoriaLogs url, or empty for none.
func searchYAML(vl string) string {
	y := strings.Replace(journalYAML, "projects:\n  js: {}\n", "default_project: js\nprojects:\n  js: {}\n  zz: {}\n", 1)
	y = strings.Replace(y, "pools:\n", "pools:\n  searcher: {agent: fake, dir: %[1]q, admin: [journal-search]}\n  far: {project: zz, agent: fake, dir: %[1]q}\n", 1)
	if vl != "" {
		y += fmt.Sprintf("journal:\n  victorialogs: {url: %q}\n", vl)
	}
	return y
}

// TestJournalSearchAccess: the grant and the project scope are decided in
// the controller, and the journal package gets only the result: a pool's search
// carries its project as the stream filter, admin's carries none, a pool
// without the grant never reaches VictoriaLogs.
func TestJournalSearchAccess(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var forms []map[string]string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		got := map[string]string{}
		for k := range r.PostForm {
			got[k] = r.PostForm.Get(k)
		}
		mu.Lock()
		forms = append(forms, got)
		mu.Unlock()
		for i := range 3 {
			_, _ = fmt.Fprintf(w, `{"_msg":"row %d"}`+"\n", i)
		}
	}))
	t.Cleanup(srv.Close)
	c, _, _ := scanControllerYAML(t, searchYAML(srv.URL))
	ctx := t.Context()

	searcher := scope{actor: "s", session: "s", project: "js", pool: "searcher"}
	res, err := c.journalSearch(ctx, searcher, rpc.JournalSearchParams{Query: "*", Limit: 2})
	require.NoError(t, err)
	assert.Len(t, res.(rpc.JournalSearchResult).Rows, 2)
	assert.True(t, res.(rpc.JournalSearchResult).Truncated)

	_, err = c.journalSearch(ctx, scope{admin: true}, rpc.JournalSearchParams{Query: "*"})
	require.NoError(t, err)

	nogrant := scope{actor: "d", session: "d", project: "js", pool: "dev"}
	_, err = c.journalSearch(ctx, nogrant, rpc.JournalSearchParams{Query: "*"})
	require.ErrorIs(t, err, rpc.ErrForbidden)

	_, err = c.journalSearch(ctx, scope{admin: true}, rpc.JournalSearchParams{Query: " "})
	require.ErrorIs(t, err, domain.ErrInvalid)

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, forms, 2, "the forbidden and the blank query never reached VictoriaLogs")
	assert.Equal(t, `{project="js"}`, forms[0]["extra_stream_filters"])
	assert.NotContains(t, forms[1], "extra_stream_filters")
}

// TestRecallJournalScope: journal hits come from the summaries indexJournal
// wrote, read through journal.Summary from a plain and from a
// compressed journal, and a session's recall sees only its project's.
func TestRecallJournalScope(t *testing.T) {
	t.Parallel()
	c, _, _ := scanControllerYAML(t, searchYAML(""))
	ctx := t.Context()
	mk := func(project, pool string) domain.Ticket {
		s := mkTicket(t, c, store.NewTicket{Project: project, Kind: domain.KindSession, Pool: pool, Fields: json.RawMessage(`{"agent":"fake"}`)})
		writeJournal(t, c, s.ID, 5)
		r := &runner{c: c, id: s.ID, pool: pool, ctx: ctx, dir: c.root.SessionDir(s.ID), log: c.log}
		r.indexJournal(ctx, s.ID)
		return s
	}
	mine, theirs := mk("js", "dev"), mk("zz", "far")

	refs := func(sc scope, p rpc.RecallParams) []string {
		t.Helper()
		out, err := c.recall(ctx, sc, p)
		require.NoError(t, err)
		var r []string
		for _, h := range out.([]store.RecallHit) {
			r = append(r, h.Ref)
		}
		return r
	}
	p := rpc.RecallParams{Query: "hi", Kind: store.RecallJournal}
	assert.ElementsMatch(t, []string{mine.ID, theirs.ID}, refs(scope{admin: true}, p))
	assert.Equal(t, []string{mine.ID}, refs(scope{actor: mine.ID, session: mine.ID, project: "js", pool: "dev"}, p))
	_, err := c.recall(ctx, scope{actor: mine.ID, session: mine.ID, project: "js", pool: "dev"}, rpc.RecallParams{Query: "hi", Project: "zz"})
	require.ErrorIs(t, err, rpc.ErrForbidden)
}

// TestJournalSearchNotConfigured: without journal.victorialogs, search
// and backfill give the clear error.
func TestJournalSearchNotConfigured(t *testing.T) {
	t.Parallel()
	c, _, _ := scanControllerYAML(t, journalYAML)
	_, err := c.journalSearch(t.Context(), scope{admin: true}, rpc.JournalSearchParams{Query: "*"})
	require.ErrorIs(t, err, domain.ErrInvalid)
	assert.Contains(t, err.Error(), "journal search needs journal.victorialogs")
	_, err = c.journalBackfill(t.Context(), scope{admin: true}, rpc.JournalBackfillParams{})
	assert.Contains(t, err.Error(), "journal search needs journal.victorialogs")
}
