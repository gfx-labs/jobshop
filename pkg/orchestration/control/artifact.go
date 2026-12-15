package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/orchestration/artifacts"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Artifacts (#508): deliverables a human reads and acks in Desk. An
// artifact is a message ticket to "human" with label artifact, like a
// question, so it is never claimed and is not an orphan. Open means
// unread; ack closes it. Attachments are copied by the controller into
// <root>/artifacts/<id>/, a dir sessions cannot write from the sandbox.

const (
	artifactLabel    = artifacts.Label
	artifactMetaPack = artifacts.Label
	// resolutionAcknowledged closes an artifact a human read.
	resolutionAcknowledged = "acknowledged"
)

// artifactDir is where an artifact's attachments live.
func (c *Controller) artifactDir(id string) string {
	return artifacts.Dir(c.root.Dir, id)
}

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
		if am.Files, err = artifacts.Copy(c.root.Dir, id, files); err != nil {
			return nil, err
		}
	}
	masked := false
	for i, f := range am.Files {
		p := filepath.Join(c.artifactDir(id), f.Name)
		m, err := redactFile(c.redactor(nil), p)
		if err != nil {
			_ = os.RemoveAll(c.artifactDir(id))
			return nil, err
		}
		if m {
			if st, err := os.Stat(p); err == nil {
				am.Files[i].Size = st.Size()
			}
		}
		masked = masked || m
	}
	if masked {
		c.recordRedacted(sc, "artifact", id)
	}
	c.redactWrite(sc, "artifact", id, &title, &p.Body)
	meta, err := json.Marshal(map[string]rpc.ArtifactMeta{artifactMetaPack: am})
	if err != nil {
		return nil, err
	}
	fields, err := json.Marshal(domain.MessageFields{To: questionTo, From: sc.actor})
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
		return "", metaString(t.Meta, triggerPack, "name")
	}
	r, err := c.store.Get(ctx, run)
	if err != nil {
		return run, ""
	}
	return run, metaString(r.Meta, triggerPack, "name")
}

// artifactFiles checks the paths and the size cap before anything is
// written. A session may only pass files inside its session dir or
// worktree, after symlinks are resolved.
func (c *Controller) artifactFiles(ctx context.Context, sc scope, paths []string) ([]artifacts.File, error) {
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
	return artifacts.Validate(paths, sc.admin, sessionDir, c.config().Artifacts.MaxBytesOrDefault())
}

// artifactList lists artifacts unread first, then newest first.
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
	return artifacts.List(ts, p), nil
}

func (c *Controller) getArtifact(ctx context.Context, sc scope, id string) (domain.Ticket, rpc.ArtifactMeta, error) {
	t, err := c.store.Get(ctx, id)
	if err != nil {
		return t, rpc.ArtifactMeta{}, err
	}
	if !sc.admin && t.Project != sc.project {
		return t, rpc.ArtifactMeta{}, domain.ErrNotFound
	}
	am, ok := artifacts.Meta(t)
	if !ok {
		return t, am, fmt.Errorf("%w: %s is not an artifact", domain.ErrInvalid, id)
	}
	return t, am, nil
}

func (c *Controller) artifactShow(ctx context.Context, sc scope, p rpc.IDParams) (any, error) {
	t, am, err := c.getArtifact(ctx, sc, p.ID)
	if err != nil {
		return nil, err
	}
	r := rpc.ArtifactShowResult{Artifact: artifacts.View(t, am)}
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
	if t, err = store.Close(ctx, c.store, sc.actor, t.ID, nil, resolutionAcknowledged); err != nil {
		return nil, err
	}
	return artifacts.View(t, am), nil
}

// artifactPruneEvery spaces attachment prunes; retention is days.
const artifactPruneEvery = time.Hour

// pruneArtifacts deletes attachments of artifacts acked longer than
// artifacts.retention ago and marks their files pruned. The ticket stays.
func (c *Controller) pruneArtifacts(ctx context.Context, cfg *config.Config) {
	now, due := c.pruneDue(&c.artifactsPrunedAt, artifactPruneEvery)
	if !due {
		return
	}
	n, err := c.pruneArtifactsBefore(ctx, now.Add(-cfg.Artifacts.RetentionDuration()))
	c.logPrune(ctx, "artifact prune", "artifacts pruned", "artifacts", int64(n), err)
}

func (c *Controller) pruneArtifactsBefore(ctx context.Context, cutoff time.Time) (int, error) {
	ts, err := c.store.List(ctx, store.Filter{Kind: domain.KindMessage, Label: artifactLabel, Status: domain.StatusClosed})
	if err != nil {
		return 0, err
	}
	n := 0
	var errs []error
	for _, t := range ts {
		am, ok := artifacts.Meta(t)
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
		if _, err := c.setPackMeta(ctx, "controller", t.ID, artifactMetaPack, am); err != nil {
			errs = append(errs, err)
			continue
		}
		n++
	}
	return n, errors.Join(errs...)
}
