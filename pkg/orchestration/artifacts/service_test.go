package artifacts_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/artifacts"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ticketservice"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite/sqlitetest"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/support/redact"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

type harness struct {
	root       config.Root
	st         store.Store
	clk        *clock.Fake
	cfg        *config.Config
	red        *redact.Redactor
	step, sess domain.Ticket
}

func newHarness(t *testing.T, maxBytes int64) *harness {
	t.Helper()
	dir := t.TempDir()
	st, clk := sqlitetest.OpenDir(t, dir)
	run := storetest.CreateRun(t, st, "work", "", nil)
	step := storetest.CreateStep(t, st, run.ID, "do", "dev", 0)
	sess := storetest.CreateSession(t, st, "dev")
	storetest.Claim(t, st, step.ID, sess.ID)

	root := config.Root{Dir: dir}
	require.NoError(t, os.MkdirAll(filepath.Join(root.SessionDir(sess.ID), "work"), 0o700))
	cfg := &config.Config{DefaultProject: "js", Artifacts: config.Artifacts{MaxBytes: maxBytes}}
	return &harness{root: root, st: st, clk: clk, cfg: cfg, red: redact.New(nil), step: step, sess: sess}
}

func (h *harness) svc(admin bool) artifacts.Service {
	s := artifacts.Service{
		Root: h.root, Store: h.st, Config: func() *config.Config { return h.cfg },
		Actor: "admin", Admin: admin,
		CurrentTicket: func(ctx context.Context, id string) (domain.Ticket, error) {
			if id == "" {
				id = h.step.ID
			}
			return h.st.Get(ctx, id)
		},
		RedactFile:     func(path string) (bool, error) { return ticketservice.RedactFile(h.red, path) },
		RecordRedacted: func(string) {},
		RedactWrite: func(_ string, texts ...*string) {
			for _, p := range texts {
				if p != nil {
					*p = h.red.Text(*p)
				}
			}
		},
		SetPackMeta: func(ctx context.Context, actor, id, pack string, v any) (domain.Ticket, error) {
			return storetest.SetPackMeta(ctx, h.st, actor, id, pack, v)
		},
	}
	if !admin {
		s.Actor, s.Session, s.Project, s.Pool = h.sess.ID, h.sess.ID, "js", "dev"
	}
	return s
}

func (h *harness) writeWorkFile(t *testing.T, name, content string) string {
	t.Helper()
	p := filepath.Join(h.root.SessionDir(h.sess.ID), "work", name)
	testutil.WriteText(t, p, content)
	return p
}

func TestDeliverAckAndPrune(t *testing.T) {
	t.Parallel()
	h := newHarness(t, 0)
	ctx := t.Context()
	sess, admin := h.svc(false), h.svc(true)

	out, err := sess.Deliver(ctx, rpc.ArtifactDeliverParams{Title: "Weekly report", Body: "# hi"})
	require.NoError(t, err)
	a := out.(rpc.Artifact)
	assert.Equal(t, domain.KindMessage, a.Ticket.Kind)
	assert.Contains(t, a.Ticket.Labels, artifacts.Label)
	assert.Equal(t, h.step.ID, a.Meta.Ticket)
	assert.Equal(t, h.step.ParentID, a.Meta.Run)
	assert.Equal(t, "dev", a.Meta.Pool)
	assert.Equal(t, h.sess.ID, a.Meta.Session)
	assert.Empty(t, a.Meta.Files)
	assert.NoDirExists(t, artifacts.Dir(h.root.Dir, a.Ticket.ID))
	edges, err := store.Edges(ctx, h.st, a.Ticket.ID)
	require.NoError(t, err)
	assert.Contains(t, edges, domain.Edge{From: a.Ticket.ID, To: h.step.ID, Kind: domain.EdgeTracks, CreatedAt: edges[0].CreatedAt})
	cms := storetest.Comments(t, h.st, h.step.ID)
	assert.Equal(t, "artifact delivered: "+a.Ticket.ID+" Weekly report", cms[len(cms)-1].Body)

	p1 := h.writeWorkFile(t, "out.csv", strings.Repeat("x", 10))
	p2 := h.writeWorkFile(t, "chart.png", strings.Repeat("x", 20))
	out, err = sess.Deliver(ctx, rpc.ArtifactDeliverParams{Title: "With files", Body: "b", Files: []string{p1, p2}})
	require.NoError(t, err)
	b := out.(rpc.Artifact)
	require.Len(t, b.Meta.Files, 2)
	assert.Equal(t, "out.csv", b.Meta.Files[0].Name)
	assert.Equal(t, int64(10), b.Meta.Files[0].Size)
	assert.Equal(t, "image/png", b.Meta.Files[1].Type)
	assert.FileExists(t, filepath.Join(artifacts.Dir(h.root.Dir, b.Ticket.ID), "chart.png"))

	_, err = sess.Ack(ctx, rpc.ArtifactAckParams{ID: a.Ticket.ID})
	require.ErrorIs(t, err, rpc.ErrForbidden)
	out, err = admin.Ack(ctx, rpc.ArtifactAckParams{ID: b.Ticket.ID, Note: "looks good"})
	require.NoError(t, err)
	acked := out.(rpc.Artifact)
	assert.True(t, acked.Read)
	assert.Equal(t, artifacts.Acknowledged, acked.Ticket.Resolution)
	show, err := admin.Show(ctx, rpc.IDParams{ID: b.Ticket.ID})
	require.NoError(t, err)
	sr := show.(rpc.ArtifactShowResult)
	assert.Equal(t, "looks good", sr.Comments[len(sr.Comments)-1].Body)
	last := sr.History[len(sr.History)-1]
	assert.Equal(t, "close", last.Op)
	assert.Equal(t, "admin", last.Actor)
	_, err = admin.Ack(ctx, rpc.ArtifactAckParams{ID: b.Ticket.ID})
	require.ErrorIs(t, err, domain.ErrClosed)

	ls, err := admin.List(ctx, rpc.ArtifactListParams{})
	require.NoError(t, err)
	got := ls.([]rpc.Artifact)
	require.Len(t, got, 2)
	assert.Equal(t, a.Ticket.ID, got[0].Ticket.ID, "unread first")
	ls, err = admin.List(ctx, rpc.ArtifactListParams{Unread: true})
	require.NoError(t, err)
	assert.Len(t, ls.([]rpc.Artifact), 1)

	n, err := admin.PruneBefore(ctx, h.clk.Now().Add(-h.cfg.Artifacts.RetentionDuration()))
	require.NoError(t, err)
	assert.Zero(t, n)
	h.clk.Advance(91 * 24 * time.Hour)
	n, err = admin.PruneBefore(ctx, h.clk.Now().Add(-h.cfg.Artifacts.RetentionDuration()))
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	assert.NoDirExists(t, artifacts.Dir(h.root.Dir, b.Ticket.ID))
	am, ok := artifacts.Meta(storetest.Get(t, h.st, b.Ticket.ID))
	require.True(t, ok)
	for _, f := range am.Files {
		assert.True(t, f.Pruned, f.Name)
	}
	n, err = admin.PruneBefore(ctx, h.clk.Now())
	require.NoError(t, err)
	assert.Zero(t, n, "pruned once")
}

func TestDeliverRefused(t *testing.T) {
	t.Parallel()
	h := newHarness(t, 100)
	ctx := t.Context()
	sess, admin := h.svc(false), h.svc(true)

	outside := filepath.Join(h.root.Dir, "secret.txt")
	testutil.WriteText(t, outside, "s")
	_, err := sess.Deliver(ctx, rpc.ArtifactDeliverParams{Title: "x", Files: []string{outside}})
	require.ErrorIs(t, err, rpc.ErrForbidden)
	link := filepath.Join(h.root.SessionDir(h.sess.ID), "work", "link.txt")
	require.NoError(t, os.Symlink(outside, link))
	_, err = sess.Deliver(ctx, rpc.ArtifactDeliverParams{Title: "x", Files: []string{link}})
	require.ErrorIs(t, err, rpc.ErrForbidden)

	p1 := h.writeWorkFile(t, "a.txt", strings.Repeat("x", 60))
	p2 := h.writeWorkFile(t, "b.txt", strings.Repeat("x", 60))
	_, err = sess.Deliver(ctx, rpc.ArtifactDeliverParams{Title: "big", Files: []string{p1, p2}})
	require.ErrorIs(t, err, domain.ErrInvalid)
	assert.Contains(t, err.Error(), "max_bytes")
	assert.NoDirExists(t, filepath.Join(h.root.Dir, "artifacts"))
	ls, err := admin.List(ctx, rpc.ArtifactListParams{})
	require.NoError(t, err)
	assert.Empty(t, ls.([]rpc.Artifact))
}

func TestDeliverTriggerFilter(t *testing.T) {
	t.Parallel()
	h := newHarness(t, 0)
	ctx := t.Context()
	meta, err := json.Marshal(map[string]any{triggers.Pack: map[string]string{"name": "nightly"}})
	require.NoError(t, err)
	run := storetest.CreateRun(t, h.st, "work", "nightly", meta)
	step := storetest.CreateStep(t, h.st, run.ID, "do", "dev", 0)

	admin := h.svc(true)
	out, err := admin.Deliver(ctx, rpc.ArtifactDeliverParams{Title: "Nightly", Ticket: step.ID})
	require.NoError(t, err)
	assert.Equal(t, "nightly", out.(rpc.Artifact).Meta.Trigger)
	ls, err := admin.List(ctx, rpc.ArtifactListParams{Trigger: "nightly"})
	require.NoError(t, err)
	assert.Len(t, ls.([]rpc.Artifact), 1)
	ls, err = admin.List(ctx, rpc.ArtifactListParams{Trigger: "other"})
	require.NoError(t, err)
	assert.Empty(t, ls.([]rpc.Artifact))
}

func TestDeliverRedactsBodyAndTextFiles(t *testing.T) {
	t.Parallel()
	const tok = "ghp_" + "Zx9Qw3Er5Ty7Ui9Op1As3Df5Gh7Jk9Lz1Xc3V"
	h := newHarness(t, 0)
	txt := h.writeWorkFile(t, "log.txt", "line\nkey "+tok+"\n")
	bin := h.writeWorkFile(t, "blob.bin", "\x00"+tok)

	out, err := h.svc(false).Deliver(t.Context(), rpc.ArtifactDeliverParams{Title: "r", Body: "b " + tok, Files: []string{txt, bin}})
	require.NoError(t, err)
	a := out.(rpc.Artifact)
	assert.NotContains(t, a.Ticket.Body, tok)
	b, err := os.ReadFile(filepath.Join(artifacts.Dir(h.root.Dir, a.Ticket.ID), "log.txt"))
	require.NoError(t, err)
	assert.NotContains(t, string(b), tok)
	assert.Equal(t, int64(len(b)), a.Meta.Files[0].Size, "size is of the masked file")
	b, err = os.ReadFile(filepath.Join(artifacts.Dir(h.root.Dir, a.Ticket.ID), "blob.bin"))
	require.NoError(t, err)
	assert.Contains(t, string(b), tok, "binary attachments are not rewritten")
}
