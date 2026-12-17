package threads

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/integrations/issuetracker"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
)

// Source reads a thread's comments newer than since. Tests replace it;
// the controller uses GitHub and Linear API clients. It is also what the thread.reply
// wait reads through, so both apply the same filters (waitengine.ReplySource).
type Source interface {
	Comments(ctx context.Context, th Thread, since time.Time) ([]Comment, error)
}

// Registry dispatches thread comment reads by Thread.ProviderName().
type Registry map[string]Source

// Comments implements Source.
func (r Registry) Comments(ctx context.Context, th Thread, since time.Time) ([]Comment, error) {
	p := th.ProviderName()
	src := r[p]
	if src == nil {
		return nil, fmt.Errorf("threads: no source registered for provider %q", p)
	}
	return src.Comments(ctx, th, since)
}

// Mux sends Linear threads to Linear and GitHub threads to GH.
// Use Registry directly when wiring additional tracker providers.
type Mux struct{ GH, Linear Source }

// Comments implements Source.
func (m Mux) Comments(ctx context.Context, th Thread, since time.Time) ([]Comment, error) {
	return Registry{
		"github": m.GH,
		"linear": m.Linear,
	}.Comments(ctx, th, since)
}

// GHSource reads GitHub threads through the repo's GitHub API client.
type GHSource struct {
	h Host
}

// Comments implements Source.
func (s GHSource) Comments(ctx context.Context, th Thread, since time.Time) ([]Comment, error) {
	gh := th.GitHub()
	cs, err := s.h.GitHub(gh.Repo).Comments(ctx, gh, since)
	if err != nil {
		return nil, err
	}
	out := make([]Comment, len(cs))
	for i, cm := range cs {
		out[i] = Comment{Comment: cm, Provider: "github"}
	}
	return out, nil
}

// LinearSource reads a Linear issue's comments as the identity covering
// its team (#200). Comments by that identity's own user are jobshop's
// sessions talking, so they count as bot comments: seen, not delivered.
type LinearSource struct {
	h Host
}

// Comments implements Source.
func (s LinearSource) Comments(ctx context.Context, th Thread, since time.Time) ([]Comment, error) {
	key := th.Linear
	if key == "" {
		key = th.Ref
	}
	team, ok := linear.Team(key)
	if !ok {
		return nil, fmt.Errorf("linear: bad issue key %q", key)
	}
	cfg := s.h.Config()
	name, ok := cfg.IdentityFor(cfg.IdentityNames(), team)
	if !ok {
		return nil, fmt.Errorf("linear: no identity covers team %s", team)
	}
	var (
		is      linear.Issue
		appSelf string
	)
	err := s.h.LinearDo(ctx, name, func(ctx context.Context, cl *linear.Client) error {
		var err error
		if is, err = cl.GetIssue(ctx, key); err != nil {
			return err
		}
		// A linear-app's own comments can arrive as its app actor, not
		// isMe: match the viewer's name so a listed bot never wakes on
		// itself (#402).
		if cfg.Identities[name].Kind == config.IdentityLinearApp && cfg.Subscriptions != nil && len(cfg.Subscriptions.Bots) > 0 {
			v, err := cl.Viewer(ctx)
			if err != nil {
				return err
			}
			appSelf = v.Name
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	var out []Comment
	byID := map[string]linear.Comment{}
	for _, cm := range is.Comments {
		byID[cm.ID] = cm
	}
	for _, cm := range is.Comments {
		if cm.Bot && appSelf != "" && cm.Author == appSelf {
			cm.Self = true
		}
		out = appendLinearComment(out, is, cm, byID, since)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].At.Before(out[j].At) })
	return out, nil
}

// appendLinearComment adds cm when it is new or edited after since
// (#595). An edit is delivered at its editedAt with kind "comment
// (edited)": the inbox key is the id plus that time, so each edit is
// delivered once. A new comment edited since takes the later time, so
// the read position passes the edit and it is not sent again. Edits by
// self or bots are not delivered.
func appendLinearComment(out []Comment, is linear.Issue, cm linear.Comment, byID map[string]linear.Comment, since time.Time) []Comment {
	at, kind := cm.CreatedAt, "comment"
	edited := cm.EditedAt != nil && cm.EditedAt.After(since)
	switch {
	case cm.CreatedAt.After(since):
		if edited && cm.EditedAt.After(at) {
			at = *cm.EditedAt
		}
	case edited && !cm.Self && !cm.Bot:
		at, kind = *cm.EditedAt, "comment (edited)"
	default:
		return out
	}
	url := cm.URL
	if url == "" {
		url = is.URL
	}
	return append(out, Comment{
		Comment: github.Comment{ID: cm.ID, Author: cm.Display(), Bot: cm.Bot, Kind: kind, Body: cm.Body, URL: url, At: at},
		Self:    cm.Self, Parent: cm.ParentID, Provider: "linear",
		Linear: true, AuthorID: cm.AuthorID, Name: cm.Author, Handle: cm.Handle, Email: cm.Email,
		Reply: replyLine(cm, byID), Title: is.Title, IssueState: is.State.Name,
	})
}

// TrackerSource adapts any issuetracker.Tracker into a thread Source,
// applying edit detection ("comment (edited)") and reply quoting.
type TrackerSource struct {
	Tracker issuetracker.Tracker
}

// Comments implements Source.
func (s TrackerSource) Comments(ctx context.Context, th Thread, since time.Time) ([]Comment, error) {
	if s.Tracker == nil {
		return nil, fmt.Errorf("threads: nil tracker for provider %q", th.ProviderName())
	}
	ref, ok := th.IssueRef()
	if !ok {
		return nil, fmt.Errorf("threads: invalid %s thread reference %q", th.ProviderName(), th.Key())
	}
	cs, err := s.Tracker.Comments(ctx, ref, since)
	if err != nil {
		return nil, err
	}
	provider := strings.ToLower(strings.TrimSpace(s.Tracker.Name()))
	if provider == "" {
		provider = th.ProviderName()
	}
	byID := make(map[string]issuetracker.Comment, len(cs))
	for _, cm := range cs {
		if cm.ID != "" {
			byID[cm.ID] = cm
		}
	}
	var out []Comment
	for _, cm := range cs {
		out = appendTrackerComment(out, provider, cm, byID, since)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].At.Before(out[j].At) })
	return out, nil
}

func appendTrackerComment(out []Comment, provider string, cm issuetracker.Comment, byID map[string]issuetracker.Comment, since time.Time) []Comment {
	kind := cm.Kind
	if kind == "" {
		kind = "comment"
	}
	at := cm.At
	edited := cm.EditedAt != nil && cm.EditedAt.After(since)
	switch {
	case cm.At.After(since):
		if edited && cm.EditedAt.After(at) {
			at = *cm.EditedAt
		}
	case edited && !cm.Self && !cm.Bot:
		at = *cm.EditedAt
		if !strings.HasSuffix(kind, "(edited)") {
			kind += " (edited)"
		}
	default:
		return out
	}
	author := cm.Display()
	if author == "" {
		author = cm.Author
	}
	name := cm.Name
	if name == "" {
		name = cm.Author
	}
	return append(out, Comment{
		Comment: github.Comment{
			ID:     cm.ID,
			Author: author,
			Bot:    cm.Bot,
			Kind:   kind,
			Body:   cm.Body,
			URL:    cm.URL,
			At:     at,
		},
		Self:       cm.Self,
		Parent:     cm.ParentID,
		Provider:   provider,
		Linear:     provider == "linear",
		AuthorID:   cm.AuthorID,
		Name:       name,
		Handle:     cm.Handle,
		Email:      cm.Email,
		Reply:      trackerReplyLine(cm, byID),
		Title:      cm.IssueTitle,
		IssueState: cm.IssueState,
	})
}

// replyLine is the "in reply to" line for a reply: the parent's author
// and first line when it was fetched, else its URL.
func replyLine(cm linear.Comment, byID map[string]linear.Comment) string {
	p, ok := byID[cm.ParentID]
	return formatReplyLine(cm.ParentID, cm.ParentURL, p.Display(), p.Body, ok)
}

func trackerReplyLine(cm issuetracker.Comment, byID map[string]issuetracker.Comment) string {
	p, ok := byID[cm.ParentID]
	return formatReplyLine(cm.ParentID, cm.ParentURL, p.Display(), p.Body, ok)
}

func formatReplyLine(parentID, parentURL, parentDisplay, parentBody string, hasParent bool) string {
	if parentID == "" {
		return ""
	}
	if !hasParent {
		ref := parentURL
		if ref == "" {
			ref = parentID
		}
		return "in reply to " + ref
	}
	first, _, _ := strings.Cut(strings.TrimSpace(parentBody), "\n")
	if r := []rune(first); len(r) > replyQuoteMax {
		first = string(r[:replyQuoteMax]) + "..."
	}
	return fmt.Sprintf("in reply to %s: %q", parentDisplay, first)
}
