package artifacts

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

	"github.com/gfx-labs/jobshop/pkg/conversation/question"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Service handles a single authenticated caller's artifact requests.
type Service struct {
	Root                          config.Root
	Store                         store.Store
	Config                        func() *config.Config
	Actor, Project, Pool, Session string
	Admin                         bool
	CurrentTicket                 func(context.Context, string) (domain.Ticket, error)
	RedactFile                    func(string) (bool, error)
	RecordRedacted                func(string)
	RedactWrite                   func(string, ...*string)
	SetPackMeta                   func(context.Context, string, string, string, any) (domain.Ticket, error)
}

// Artifacts (#508): deliverables a human reads and acks in Desk. An
// artifact is a message ticket to "human" with label artifact, like a
// question, so it is never claimed and is not an orphan. Open means
// unread; ack closes it. Attachments are copied by the controller into
// <root>/artifacts/<id>/, a dir sessions cannot write from the sandbox.

const (
	artifactLabel    = Label
	artifactMetaPack = Label
	// Acknowledged closes an artifact a human read.
	Acknowledged = "acknowledged"
)

// artifactDir is where an artifact's attachments live.
func (c Service) artifactDir(id string) string {
	return Dir(c.Root.Dir, id)
}

// Deliver handles the artifact.deliver command.
func (c Service) Deliver(ctx context.Context, p rpc.ArtifactDeliverParams) (any, error) {
	title := strings.TrimSpace(p.Title)
	if title == "" {
		return nil, fmt.Errorf("%w: artifact title is required", domain.ErrInvalid)
	}
	am := rpc.ArtifactMeta{Session: c.Session, Pool: c.Pool}
	project := c.Project
	if p.Ticket != "" || !c.Admin {
		t, err := c.CurrentTicket(ctx, p.Ticket)
		if err != nil {
			return nil, err
		}
		if !c.Admin && t.Project != c.Project {
			return nil, fmt.Errorf("%w: session is scoped to project %s", rpc.ErrForbidden, c.Project)
		}
		project, am.Ticket = t.Project, t.ID
		if t.Pool != "" {
			am.Pool = t.Pool
		}
		am.Run, am.Trigger = c.artifactRun(ctx, t)
	}
	if project == "" {
		project = c.Config().DefaultProject
	}
	if project == "" {
		return nil, fmt.Errorf("%w: no project; pass a source ticket with -t", domain.ErrInvalid)
	}
	files, err := c.artifactFiles(ctx, p.Files)
	if err != nil {
		return nil, err
	}
	id, err := c.Store.NewID(project)
	if err != nil {
		return nil, err
	}
	if len(files) > 0 {
		if am.Files, err = Copy(c.Root.Dir, id, files); err != nil {
			return nil, err
		}
	}
	masked := false
	for i, f := range am.Files {
		p := filepath.Join(c.artifactDir(id), f.Name)
		m, err := c.RedactFile(p)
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
		c.RecordRedacted(id)
	}
	c.RedactWrite(id, &title, &p.Body)
	meta, err := json.Marshal(map[string]rpc.ArtifactMeta{artifactMetaPack: am})
	if err != nil {
		return nil, err
	}
	fields, err := json.Marshal(domain.MessageFields{To: question.To, From: c.Actor})
	if err != nil {
		return nil, err
	}
	t, err := store.Create(ctx, c.Store, c.Actor, store.NewTicket{
		ID: id, Project: project, Kind: domain.KindMessage, Title: title, Body: p.Body,
		Labels: []string{artifactLabel}, Meta: meta, Fields: fields,
	})
	if err != nil {
		_ = os.RemoveAll(c.artifactDir(id))
		return nil, err
	}
	if am.Ticket != "" {
		if err := store.AddEdge(ctx, c.Store, c.Actor, domain.Edge{From: t.ID, To: am.Ticket, Kind: domain.EdgeTracks}); err != nil {
			return nil, err
		}
		if _, err := store.AddComment(ctx, c.Store, c.Actor, am.Ticket, "artifact delivered: "+t.ID+" "+title); err != nil {
			return nil, err
		}
	}
	return rpc.Artifact{Ticket: t, Meta: am}, nil
}

// artifactRun finds the run of a source ticket (itself, or a step's run)
// and the trigger that started it.
func (c Service) artifactRun(ctx context.Context, t domain.Ticket) (run, trigger string) {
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
	r, err := c.Store.Get(ctx, run)
	if err != nil {
		return run, ""
	}
	return run, domain.MetaString(r.Meta, triggers.Pack, "name")
}

// artifactFiles checks the paths and the size cap before anything is
// written. A session may only pass files inside its session dir or
// worktree, after symlinks are resolved.
func (c Service) artifactFiles(ctx context.Context, paths []string) ([]File, error) {
	if len(paths) == 0 {
		return nil, nil
	}
	var sessionDir string
	if !c.Admin {
		st, err := c.Store.Get(ctx, c.Session)
		if err != nil {
			return nil, err
		}
		// The session dir holds the worktree (work/). A pool dir without a
		// repo is shared by sessions, so it is not the session's own.
		if dir, err := filepath.EvalSymlinks(c.Root.SessionDir(st.ID)); err == nil {
			sessionDir = dir
		}
	}
	return Validate(paths, c.Admin, sessionDir, c.Config().Artifacts.MaxBytesOrDefault())
}

// List lists artifacts unread first, then newest first.
// List handles the artifact.list command.
func (c Service) List(ctx context.Context, p rpc.ArtifactListParams) (any, error) {
	f := store.Filter{Kind: domain.KindMessage, Label: artifactLabel, Order: store.OrderNewest}
	if !c.Admin {
		f.Project = c.Project
	}
	if p.Unread {
		f.Status = domain.StatusOpen
	}
	ts, err := c.Store.List(ctx, f)
	if err != nil {
		return nil, err
	}
	return List(ts, p), nil
}

func (c Service) getArtifact(ctx context.Context, id string) (domain.Ticket, rpc.ArtifactMeta, error) {
	t, err := c.Store.Get(ctx, id)
	if err != nil {
		return t, rpc.ArtifactMeta{}, err
	}
	if !c.Admin && t.Project != c.Project {
		return t, rpc.ArtifactMeta{}, domain.ErrNotFound
	}
	am, ok := Meta(t)
	if !ok {
		return t, am, fmt.Errorf("%w: %s is not an artifact", domain.ErrInvalid, id)
	}
	return t, am, nil
}

// Show handles the artifact.show command.
func (c Service) Show(ctx context.Context, p rpc.IDParams) (any, error) {
	t, am, err := c.getArtifact(ctx, p.ID)
	if err != nil {
		return nil, err
	}
	r := rpc.ArtifactShowResult{Artifact: View(t, am)}
	th, err := c.Store.Thread(ctx, t.ID, store.Parts{Comments: true, History: true})
	if err != nil {
		return nil, err
	}
	r.Comments, r.History = th.Comments, th.History
	if c.Admin {
		r.Dir = c.artifactDir(t.ID)
	}
	return r, nil
}

// Ack closes an artifact acknowledged; history records who and when.
// Ack handles the artifact.ack command.
func (c Service) Ack(ctx context.Context, p rpc.ArtifactAckParams) (any, error) {
	if !c.Admin {
		return nil, fmt.Errorf("%w: artifact ack needs the admin socket", rpc.ErrForbidden)
	}
	t, am, err := c.getArtifact(ctx, p.ID)
	if err != nil {
		return nil, err
	}
	if t.Status == domain.StatusClosed {
		return nil, fmt.Errorf("%w: artifact %s is already acknowledged", domain.ErrClosed, t.ID)
	}
	if note := strings.TrimSpace(p.Note); note != "" {
		if _, err := store.AddComment(ctx, c.Store, c.Actor, t.ID, note); err != nil {
			return nil, err
		}
	}
	if t, err = store.Close(ctx, c.Store, c.Actor, t.ID, nil, Acknowledged); err != nil {
		return nil, err
	}
	return View(t, am), nil
}

// PruneBefore removes attachments acknowledged before cutoff.
func (c Service) PruneBefore(ctx context.Context, cutoff time.Time) (int, error) {
	ts, err := c.Store.List(ctx, store.Filter{Kind: domain.KindMessage, Label: artifactLabel, Status: domain.StatusClosed})
	if err != nil {
		return 0, err
	}
	n := 0
	var errs []error
	for _, t := range ts {
		am, ok := Meta(t)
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
		if _, err := c.SetPackMeta(ctx, "controller", t.ID, artifactMetaPack, am); err != nil {
			errs = append(errs, err)
			continue
		}
		n++
	}
	return n, errors.Join(errs...)
}
