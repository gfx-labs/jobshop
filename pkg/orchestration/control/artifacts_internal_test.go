package control

import (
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
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

type artifactHarness struct {
	c          *Controller
	clk        *scanClock
	step, sess domain.Ticket
}

func newArtifactHarness(t *testing.T, maxBytes int64) *artifactHarness {
	t.Helper()
	dir := t.TempDir()
	root := config.Root{Dir: dir}
	clk := newScanClock(time.Date(2026, 11, 2, 8, 0, 0, 0, time.UTC))
	cfg := &config.Config{DefaultProject: "js", Artifacts: config.Artifacts{MaxBytes: maxBytes}}
	c := fixtureController(t, root, cfg, clk, nil)
	run := storetest.CreateRun(t, c.store, "work", "", nil)
	step := storetest.CreateStep(t, c.store, run.ID, "do", "dev", 0)
	sess := storetest.CreateSession(t, c.store, "dev")
	storetest.Claim(t, c.store, step.ID, sess.ID)
	require.NoError(t, os.MkdirAll(filepath.Join(root.SessionDir(sess.ID), "work"), 0o700))
	return &artifactHarness{c: c, clk: clk, step: step, sess: sess}
}

func (h *artifactHarness) scope(admin bool) scope {
	if admin {
		return scope{actor: "admin", admin: true}
	}
	return scope{actor: h.sess.ID, session: h.sess.ID, project: "js", pool: "dev"}
}

func (h *artifactHarness) writeWorkFile(t *testing.T, name, content string) string {
	t.Helper()
	p := filepath.Join(h.c.root.SessionDir(h.sess.ID), "work", name)
	testutil.WriteText(t, p, content)
	return p
}

func TestDeliverAckAndPrune(t *testing.T) {
	t.Parallel()
	h := newArtifactHarness(t, 0)
	ctx := t.Context()
	sess, admin := h.scope(false), h.scope(true)

	out, err := h.c.artifactDeliver(ctx, sess, rpc.ArtifactDeliverParams{Title: "Weekly report", Body: "# hi"})
	require.NoError(t, err)
	a := out.(rpc.Artifact)
	assert.Equal(t, domain.KindMessage, a.Ticket.Kind)
	assert.Contains(t, a.Ticket.Labels, artifactLabel)
	assert.Equal(t, h.step.ID, a.Meta.Ticket)
	assert.Equal(t, h.step.ParentID, a.Meta.Run)
	assert.Equal(t, "dev", a.Meta.Pool)
	assert.Equal(t, h.sess.ID, a.Meta.Session)
	assert.Empty(t, a.Meta.Files)
	assert.NoDirExists(t, h.c.artifactDir(a.Ticket.ID))
	edges, err := store.Edges(ctx, h.c.store, a.Ticket.ID)
	require.NoError(t, err)
	assert.Contains(t, edges, domain.Edge{From: a.Ticket.ID, To: h.step.ID, Kind: domain.EdgeTracks, CreatedAt: edges[0].CreatedAt})
	cms := storetest.Comments(t, h.c.store, h.step.ID)
	assert.Equal(t, "artifact delivered: "+a.Ticket.ID+" Weekly report", cms[len(cms)-1].Body)

	p1 := h.writeWorkFile(t, "out.csv", strings.Repeat("x", 10))
	p2 := h.writeWorkFile(t, "chart.png", strings.Repeat("x", 20))
	out, err = h.c.artifactDeliver(ctx, sess, rpc.ArtifactDeliverParams{Title: "With files", Body: "b", Files: []string{p1, p2}})
	require.NoError(t, err)
	b := out.(rpc.Artifact)
	require.Len(t, b.Meta.Files, 2)
	assert.Equal(t, "out.csv", b.Meta.Files[0].Name)
	assert.Equal(t, int64(10), b.Meta.Files[0].Size)
	assert.Equal(t, "image/png", b.Meta.Files[1].Type)
	assert.FileExists(t, filepath.Join(h.c.artifactDir(b.Ticket.ID), "chart.png"))

	_, err = h.c.artifactAck(ctx, sess, rpc.ArtifactAckParams{ID: a.Ticket.ID})
	require.ErrorIs(t, err, rpc.ErrForbidden)
	out, err = h.c.artifactAck(ctx, admin, rpc.ArtifactAckParams{ID: b.Ticket.ID, Note: "looks good"})
	require.NoError(t, err)
	acked := out.(rpc.Artifact)
	assert.True(t, acked.Read)
	assert.Equal(t, artifactAcknowledged, acked.Ticket.Resolution)
	show, err := h.c.artifactShow(ctx, admin, rpc.IDParams{ID: b.Ticket.ID})
	require.NoError(t, err)
	sr := show.(rpc.ArtifactShowResult)
	assert.Equal(t, "looks good", sr.Comments[len(sr.Comments)-1].Body)
	last := sr.History[len(sr.History)-1]
	assert.Equal(t, "close", last.Op)
	assert.Equal(t, "admin", last.Actor)
	_, err = h.c.artifactAck(ctx, admin, rpc.ArtifactAckParams{ID: b.Ticket.ID})
	require.ErrorIs(t, err, domain.ErrClosed)

	ls, err := h.c.artifactList(ctx, admin, rpc.ArtifactListParams{})
	require.NoError(t, err)
	got := ls.([]rpc.Artifact)
	require.Len(t, got, 2)
	assert.Equal(t, a.Ticket.ID, got[0].Ticket.ID, "unread first")
	ls, err = h.c.artifactList(ctx, admin, rpc.ArtifactListParams{Unread: true})
	require.NoError(t, err)
	assert.Len(t, ls.([]rpc.Artifact), 1)

	ret := h.c.config().Artifacts.Retention.Or(config.DefaultArtifactRetention)
	n, err := h.c.pruneArtifactsBefore(ctx, h.clk.Now().Add(-ret))
	require.NoError(t, err)
	assert.Zero(t, n)
	h.clk.Advance(91 * 24 * time.Hour)
	n, err = h.c.pruneArtifactsBefore(ctx, h.clk.Now().Add(-ret))
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	assert.NoDirExists(t, h.c.artifactDir(b.Ticket.ID))
	am, ok := artifactMeta(storetest.Get(t, h.c.store, b.Ticket.ID))
	require.True(t, ok)
	for _, f := range am.Files {
		assert.True(t, f.Pruned, f.Name)
	}
	n, err = h.c.pruneArtifactsBefore(ctx, h.clk.Now())
	require.NoError(t, err)
	assert.Zero(t, n, "pruned once")
}

func TestDeliverRefused(t *testing.T) {
	t.Parallel()
	h := newArtifactHarness(t, 100)
	ctx := t.Context()
	sess, admin := h.scope(false), h.scope(true)

	outside := filepath.Join(h.c.root.Dir, "secret.txt")
	testutil.WriteText(t, outside, "s")
	_, err := h.c.artifactDeliver(ctx, sess, rpc.ArtifactDeliverParams{Title: "x", Files: []string{outside}})
	require.ErrorIs(t, err, rpc.ErrForbidden)
	link := filepath.Join(h.c.root.SessionDir(h.sess.ID), "work", "link.txt")
	require.NoError(t, os.Symlink(outside, link))
	_, err = h.c.artifactDeliver(ctx, sess, rpc.ArtifactDeliverParams{Title: "x", Files: []string{link}})
	require.ErrorIs(t, err, rpc.ErrForbidden)

	p1 := h.writeWorkFile(t, "a.txt", strings.Repeat("x", 60))
	p2 := h.writeWorkFile(t, "b.txt", strings.Repeat("x", 60))
	_, err = h.c.artifactDeliver(ctx, sess, rpc.ArtifactDeliverParams{Title: "big", Files: []string{p1, p2}})
	require.ErrorIs(t, err, domain.ErrInvalid)
	assert.Contains(t, err.Error(), "max_bytes")
	assert.NoDirExists(t, filepath.Join(h.c.root.Dir, "artifacts"))
	ls, err := h.c.artifactList(ctx, admin, rpc.ArtifactListParams{})
	require.NoError(t, err)
	assert.Empty(t, ls.([]rpc.Artifact))
}

func TestDeliverTriggerFilter(t *testing.T) {
	t.Parallel()
	h := newArtifactHarness(t, 0)
	ctx := t.Context()
	meta, err := json.Marshal(map[string]any{triggers.Pack: map[string]string{"name": "nightly"}})
	require.NoError(t, err)
	run := storetest.CreateRun(t, h.c.store, "work", "nightly", meta)
	step := storetest.CreateStep(t, h.c.store, run.ID, "do", "dev", 0)

	admin := h.scope(true)
	out, err := h.c.artifactDeliver(ctx, admin, rpc.ArtifactDeliverParams{Title: "Nightly", Ticket: step.ID})
	require.NoError(t, err)
	assert.Equal(t, "nightly", out.(rpc.Artifact).Meta.Trigger)
	ls, err := h.c.artifactList(ctx, admin, rpc.ArtifactListParams{Trigger: "nightly"})
	require.NoError(t, err)
	assert.Len(t, ls.([]rpc.Artifact), 1)
	ls, err = h.c.artifactList(ctx, admin, rpc.ArtifactListParams{Trigger: "other"})
	require.NoError(t, err)
	assert.Empty(t, ls.([]rpc.Artifact))
}

func TestDeliverRedactsBodyAndTextFiles(t *testing.T) {
	t.Parallel()
	const tok = "ghp_" + "Zx9Qw3Er5Ty7Ui9Op1As3Df5Gh7Jk9Lz1Xc3V"
	h := newArtifactHarness(t, 0)
	txt := h.writeWorkFile(t, "log.txt", "line\nkey "+tok+"\n")
	bin := h.writeWorkFile(t, "blob.bin", "\x00"+tok)

	out, err := h.c.artifactDeliver(t.Context(), h.scope(false), rpc.ArtifactDeliverParams{Title: "r", Body: "b " + tok, Files: []string{txt, bin}})
	require.NoError(t, err)
	a := out.(rpc.Artifact)
	assert.NotContains(t, a.Ticket.Body, tok)
	b, err := os.ReadFile(filepath.Join(h.c.artifactDir(a.Ticket.ID), "log.txt"))
	require.NoError(t, err)
	assert.NotContains(t, string(b), tok)
	assert.Equal(t, int64(len(b)), a.Meta.Files[0].Size, "size is of the masked file")
	b, err = os.ReadFile(filepath.Join(h.c.artifactDir(a.Ticket.ID), "blob.bin"))
	require.NoError(t, err)
	assert.Contains(t, string(b), tok, "binary attachments are not rewritten")
}
