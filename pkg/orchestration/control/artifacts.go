package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation/question"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/sandbox"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ticketservice"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Artifacts (#508): deliverables a human reads and acks in Desk. An
// artifact is a message ticket to "human" with label artifact, like a
// question, so it is never claimed and is not an orphan. Open means
// unread; ack closes it. Attachments are copied by the controller into
// <root>/artifacts/<id>/, a dir sessions cannot write from the sandbox.
const (
	artifactLabel        = "artifact"
	artifactMetaPack     = "artifact"
	artifactAcknowledged = "acknowledged"
)

type artifactFile struct {
	path string
	name string
	size int64
}

func artifactDir(root, id string) string { return filepath.Join(root, "artifacts", id) }

func (c *Controller) artifactDir(id string) string { return artifactDir(c.root.Dir, id) }

// artifactDeliver handles the artifact.deliver command.
func (c *Controller) artifactDeliver(ctx context.Context, sc scope, p rpc.ArtifactDeliverParams) (any, error) {
	title := strings.TrimSpace(p.Title)
	if title == "" {
		return nil, fmt.Errorf("%w: artifact title is required", domain.ErrInvalid)
	}
	am := rpc.ArtifactMeta{Session: sc.session, Pool: sc.pool}
	project := sc.project
	if p.Ticket != "" || !sc.admin {
		t, err := c.currentTicket(ctx, sc, p.Ticket)
		if err != nil {
			return nil, err
		}
		if !sc.admin && t.Project != sc.project {
			return nil, forbidden("session is scoped to project %s", sc.project)
		}
		project, am.Ticket = t.Project, t.ID
		if t.Pool != "" {
			am.Pool = t.Pool
		}
		am.Run, am.Trigger = c.artifactRun(ctx, t)
	}
	if project == "" {
		project = c.config().DefaultProject
	}
	if project == "" {
		return nil, fmt.Errorf("%w: no project; pass a source ticket with -t", domain.ErrInvalid)
	}
	files, err := c.artifactFiles(ctx, sc, p.Files)
	if err != nil {
		return nil, err
	}
	id, err := c.store.NewID(project)
	if err != nil {
		return nil, err
	}
	if len(files) > 0 {
		if am.Files, err = copyArtifactFiles(c.root.Dir, id, files); err != nil {
			return nil, err
		}
	}
	masked := false
	for i, f := range am.Files {
		fp := filepath.Join(c.artifactDir(id), f.Name)
		m, err := ticketservice.RedactFile(c.redactor(nil), fp)
		if err != nil {
			_ = os.RemoveAll(c.artifactDir(id))
			return nil, err
		}
		if m {
			if st, err := os.Stat(fp); err == nil {
				am.Files[i].Size = st.Size()
			}
		}
		masked = masked || m
	}
	if masked {
		c.tickets().RecordRedacted(sc.actor, "artifact", id)
	}
	c.redactWrite(sc, "artifact", id, &title, &p.Body)
	meta, err := json.Marshal(map[string]rpc.ArtifactMeta{artifactMetaPack: am})
	if err != nil {
		return nil, err
	}
	fields, err := json.Marshal(domain.MessageFields{To: question.To, From: sc.actor})
	if err != nil {
		return nil, err
	}
	t, err := store.Create(ctx, c.store, sc.actor, store.NewTicket{
		ID: id, Project: project, Kind: domain.KindMessage, Title: title, Body: p.Body,
		Labels: []string{artifactLabel}, Meta: meta, Fields: fields,
	})
	if err != nil {
		_ = os.RemoveAll(c.artifactDir(id))
		return nil, err
	}
	if am.Ticket != "" {
		if err := store.AddEdge(ctx, c.store, sc.actor, domain.Edge{From: t.ID, To: am.Ticket, Kind: domain.EdgeTracks}); err != nil {
			return nil, err
		}
		if _, err := store.AddComment(ctx, c.store, sc.actor, am.Ticket, "artifact delivered: "+t.ID+" "+title); err != nil {
			return nil, err
		}
	}
	return rpc.Artifact{Ticket: t, Meta: am}, nil
}

// artifactRun finds the run of a source ticket (itself, or a step's run)
// and the trigger that started it.
func (c *Controller) artifactRun(ctx context.Context, t domain.Ticket) (run, trigger string) {
	switch t.Kind {
	case domain.KindRun:
		run = t.ID
	case domain.KindStep:
		if f, err := domain.DecodeFields[domain.StepFields](t); err == nil && f.Run != "" {
			run = f.Run
		} else {
			run = t.ParentID
		}
	}
	if run == "" {
		return "", domain.MetaString(t.Meta, triggers.Pack, "name")
	}
	r, err := c.store.Get(ctx, run)
	if err != nil {
		return run, ""
	}
	return run, domain.MetaString(r.Meta, triggers.Pack, "name")
}

// artifactFiles checks the paths and the size cap before anything is
// written. A session may only pass files inside its session dir or
// worktree, after symlinks are resolved.
func (c *Controller) artifactFiles(ctx context.Context, sc scope, paths []string) ([]artifactFile, error) {
	if len(paths) == 0 {
		return nil, nil
	}
	var sessionDir string
	if !sc.admin {
		st, err := c.store.Get(ctx, sc.session)
		if err != nil {
			return nil, err
		}
		// The session dir holds the worktree (work/). A pool dir without a
		// repo is shared by sessions, so it is not the session's own.
		if dir, err := filepath.EvalSymlinks(c.root.SessionDir(st.ID)); err == nil {
			sessionDir = dir
		}
	}
	return validateArtifactFiles(paths, sc.admin, sessionDir, c.config().Artifacts.MaxBytesOrDefault())
}

// artifactList handles the artifact.list command: unread first, then newest first.
func (c *Controller) artifactList(ctx context.Context, sc scope, p rpc.ArtifactListParams) (any, error) {
	f := store.Filter{Kind: domain.KindMessage, Label: artifactLabel, Order: store.OrderNewest}
	if !sc.admin {
		f.Project = sc.project
	}
	if p.Unread {
		f.Status = domain.StatusOpen
	}
	ts, err := c.store.List(ctx, f)
	if err != nil {
		return nil, err
	}
	return listArtifacts(ts, p), nil
}

func (c *Controller) getArtifact(ctx context.Context, sc scope, id string) (domain.Ticket, rpc.ArtifactMeta, error) {
	t, err := c.store.Get(ctx, id)
	if err != nil {
		return t, rpc.ArtifactMeta{}, err
	}
	if !sc.admin && t.Project != sc.project {
		return t, rpc.ArtifactMeta{}, domain.ErrNotFound
	}
	am, ok := artifactMeta(t)
	if !ok {
		return t, am, fmt.Errorf("%w: %s is not an artifact", domain.ErrInvalid, id)
	}
	return t, am, nil
}

// artifactShow handles the artifact.show command.
func (c *Controller) artifactShow(ctx context.Context, sc scope, p rpc.IDParams) (any, error) {
	t, am, err := c.getArtifact(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	r := rpc.ArtifactShowResult{Artifact: artifactView(t, am)}
	th, err := c.store.Thread(ctx, t.ID, store.Parts{Comments: true, History: true})
	if err != nil {
		return nil, err
	}
	r.Comments, r.History = th.Comments, th.History
	if sc.admin {
		r.Dir = c.artifactDir(t.ID)
	}
	return r, nil
}

// artifactAck closes an artifact acknowledged; history records who and when.
func (c *Controller) artifactAck(ctx context.Context, sc scope, p rpc.ArtifactAckParams) (any, error) {
	if err := requireAdmin(sc, "artifact ack"); err != nil {
		return nil, err
	}
	t, am, err := c.getArtifact(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	if t.Status == domain.StatusClosed {
		return nil, fmt.Errorf("%w: artifact %s is already acknowledged", domain.ErrClosed, t.ID)
	}
	if note := strings.TrimSpace(p.Note); note != "" {
		if _, err := store.AddComment(ctx, c.store, sc.actor, t.ID, note); err != nil {
			return nil, err
		}
	}
	if t, err = store.Close(ctx, c.store, sc.actor, t.ID, nil, artifactAcknowledged); err != nil {
		return nil, err
	}
	return artifactView(t, am), nil
}

// pruneArtifacts deletes attachments of artifacts acked longer than
// artifacts.retention ago and marks their files pruned. The ticket stays.
func (c *Controller) pruneArtifacts(ctx context.Context, cfg *config.Config) {
	now := c.now()
	if !c.cleanup.ArtifactsDue(now) {
		return
	}
	n, err := c.pruneArtifactsBefore(ctx, now.Add(-cfg.Artifacts.Retention.Or(config.DefaultArtifactRetention)))
	c.logPrune(ctx, "artifact prune", "artifacts pruned", "artifacts", int64(n), err)
}

// pruneArtifactsBefore removes attachments acknowledged before cutoff.
func (c *Controller) pruneArtifactsBefore(ctx context.Context, cutoff time.Time) (int, error) {
	ts, err := c.store.List(ctx, store.Filter{Kind: domain.KindMessage, Label: artifactLabel, Status: domain.StatusClosed})
	if err != nil {
		return 0, err
	}
	n := 0
	var errs []error
	for _, t := range ts {
		am, ok := artifactMeta(t)
		if !ok || t.ClosedAt.IsZero() || !t.ClosedAt.Before(cutoff) ||
			!slices.ContainsFunc(am.Files, func(f rpc.ArtifactFile) bool { return !f.Pruned }) {
			continue
		}
		if err := os.RemoveAll(c.artifactDir(t.ID)); err != nil {
			errs = append(errs, err)
			continue
		}
		for i := range am.Files {
			am.Files[i].Pruned = true
		}
		if _, err := c.tickets().SetPackMeta(ctx, "controller", t.ID, artifactMetaPack, am); err != nil {
			errs = append(errs, err)
			continue
		}
		n++
	}
	return n, errors.Join(errs...)
}

// validateArtifactFiles checks all attachments before any files are copied.
func validateArtifactFiles(paths []string, admin bool, sessionDir string, limit int64) ([]artifactFile, error) {
	var out []artifactFile
	var total int64
	for _, p := range paths {
		if !filepath.IsAbs(p) {
			return nil, fmt.Errorf("%w: attachment %q must be an absolute path", domain.ErrInvalid, p)
		}
		resolved, err := filepath.EvalSymlinks(p)
		if err != nil {
			return nil, fmt.Errorf("%w: attachment %s: %w", domain.ErrInvalid, p, err)
		}
		if !admin && (sessionDir == "" || !sandbox.Within(resolved, sessionDir)) {
			return nil, forbidden("attachment %s is outside the session dir", p)
		}
		fi, err := os.Stat(resolved)
		if err != nil {
			return nil, fmt.Errorf("%w: attachment %s: %w", domain.ErrInvalid, p, err)
		}
		if !fi.Mode().IsRegular() {
			return nil, fmt.Errorf("%w: attachment %s is not a regular file", domain.ErrInvalid, p)
		}
		name := filepath.Base(p)
		if !validArtifactName(name) {
			return nil, fmt.Errorf("%w: attachment name %q is not allowed", domain.ErrInvalid, name)
		}
		if slices.ContainsFunc(out, func(f artifactFile) bool { return f.name == name }) {
			return nil, fmt.Errorf("%w: two attachments are named %s", domain.ErrInvalid, name)
		}
		total += fi.Size()
		out = append(out, artifactFile{path: resolved, name: name, size: fi.Size()})
	}
	if total > limit {
		return nil, fmt.Errorf("%w: attachments total %d bytes, over artifacts.max_bytes %d; nothing was delivered", domain.ErrInvalid, total, limit)
	}
	return out, nil
}

// validArtifactName is a plain file name Desk can serve by name.
func validArtifactName(name string) bool {
	return name != "" && !strings.HasPrefix(name, ".") &&
		!strings.ContainsAny(name, "/\\\x00") && len(name) <= 255
}

// copyArtifactFiles copies into a temp dir and renames it into place, so
// a failed copy leaves nothing behind.
func copyArtifactFiles(root, id string, files []artifactFile) ([]rpc.ArtifactFile, error) {
	base := filepath.Join(root, "artifacts")
	if err := os.MkdirAll(base, 0o750); err != nil {
		return nil, err
	}
	tmp, err := os.MkdirTemp(base, ".tmp-"+id+"-")
	if err != nil {
		return nil, err
	}
	out := make([]rpc.ArtifactFile, 0, len(files))
	for _, f := range files {
		n, err := copyArtifactFile(f.path, filepath.Join(tmp, f.name), f.size)
		if err != nil {
			_ = os.RemoveAll(tmp)
			return nil, err
		}
		typ := mime.TypeByExtension(filepath.Ext(f.name))
		out = append(out, rpc.ArtifactFile{Name: f.name, Size: n, Type: typ})
	}
	if err := os.Rename(tmp, artifactDir(root, id)); err != nil {
		_ = os.RemoveAll(tmp)
		return nil, err
	}
	return out, nil
}

// copyArtifactFile copies at most limit bytes: a file that grew after the size
// check fails instead of passing the cap.
func copyArtifactFile(src, dst string, limit int64) (int64, error) {
	in, err := os.Open(src)
	if err != nil {
		return 0, err
	}
	defer func() { _ = in.Close() }()
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o640)
	if err != nil {
		return 0, err
	}
	n, err := io.Copy(out, io.LimitReader(in, limit+1))
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	if err == nil && n > limit {
		err = fmt.Errorf("%w: attachment %s changed size while copying", domain.ErrInvalid, filepath.Base(src))
	}
	return n, err
}

// artifactMeta parses meta.artifact; ok is false for other tickets.
func artifactMeta(t domain.Ticket) (rpc.ArtifactMeta, bool) {
	if !slices.Contains(t.Labels, artifactLabel) || t.Kind != domain.KindMessage {
		return rpc.ArtifactMeta{}, false
	}
	am, _ := domain.DecodeMeta[rpc.ArtifactMeta](t.Meta, artifactLabel)
	return am, true
}

func artifactView(t domain.Ticket, am rpc.ArtifactMeta) rpc.Artifact {
	return rpc.Artifact{Ticket: t, Meta: am, Read: t.Status == domain.StatusClosed}
}

// listArtifacts filters and orders artifact tickets, unread first.
func listArtifacts(ts []domain.Ticket, p rpc.ArtifactListParams) []rpc.Artifact {
	out := []rpc.Artifact{}
	for _, t := range ts {
		am, ok := artifactMeta(t)
		if !ok || (p.Trigger != "" && am.Trigger != p.Trigger) || (p.Pool != "" && am.Pool != p.Pool) {
			continue
		}
		out = append(out, artifactView(t, am))
	}
	slices.SortStableFunc(out, func(a, b rpc.Artifact) int {
		if a.Read != b.Read {
			if a.Read {
				return 1
			}
			return -1
		}
		return b.Ticket.CreatedAt.Compare(a.Ticket.CreatedAt)
	})
	if p.Limit > 0 && len(out) > p.Limit {
		out = out[:p.Limit]
	}
	return out
}
