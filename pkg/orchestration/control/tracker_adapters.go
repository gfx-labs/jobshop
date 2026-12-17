package control

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/integrations/issuetracker"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
)

var (
	_ issuetracker.Writer = (*linearTracker)(nil)
	_ issuetracker.Writer = (*githubIssueTracker)(nil)
)

// linearTracker adapts *Controller's Linear clients to issuetracker.Writer.
type linearTracker struct {
	c *Controller
}

func (*linearTracker) Name() string { return "linear" }

func (t *linearTracker) GetIssue(ctx context.Context, ref domain.IssueRef) (issuetracker.Issue, error) {
	var lc linear.Context
	err := t.c.linearSvc().DoKey(ctx, ref.Key, func(ctx context.Context, cl *linear.Client) error {
		var err error
		lc, err = cl.GetContext(ctx, ref.Key, false)
		return err
	})
	if err != nil {
		return issuetracker.Issue{}, err
	}
	return mapLinearContext(ref.Scope, lc), nil
}

func (t *linearTracker) ListIssues(ctx context.Context, q issuetracker.Query) ([]issuetracker.Issue, error) {
	team := strings.TrimSpace(q.Scope)
	if team == "" {
		return nil, errors.New("linear: list issues requires team scope")
	}
	cfg := t.c.config()
	name, ok := cfg.IdentityFor(cfg.IdentityNames(), team)
	if !ok {
		return nil, fmt.Errorf("no identity covers team %s", team)
	}
	f := linear.Filter{Team: team, Limit: q.Limit}
	if len(q.States) == 1 {
		f.State = q.States[0]
	}
	if len(q.Labels) == 1 {
		f.Label = q.Labels[0]
	}
	var page linear.Page
	err := t.c.linearSvc().Do(ctx, name, func(ctx context.Context, cl *linear.Client) error {
		var err error
		page, err = cl.List(ctx, f)
		return err
	})
	if err != nil {
		return nil, err
	}
	out := make([]issuetracker.Issue, 0, len(page.Issues))
	for _, sm := range page.Issues {
		is := mapLinearSummary(team, sm)
		if !matchesQuery(is, q) {
			continue
		}
		out = append(out, is)
		if q.Limit > 0 && len(out) >= q.Limit {
			break
		}
	}
	return out, nil
}

func (t *linearTracker) Comments(ctx context.Context, ref domain.IssueRef, since time.Time) ([]issuetracker.Comment, error) {
	var is linear.Issue
	err := t.c.linearSvc().DoKey(ctx, ref.Key, func(ctx context.Context, cl *linear.Client) error {
		var err error
		is, err = cl.GetIssue(ctx, ref.Key)
		return err
	})
	if err != nil {
		return nil, err
	}
	out := make([]issuetracker.Comment, 0, len(is.Comments))
	for _, cm := range is.Comments {
		if !since.IsZero() && !cm.CreatedAt.After(since) && (cm.EditedAt == nil || !cm.EditedAt.After(since)) {
			continue
		}
		out = append(out, mapLinearComment(cm, is.Title, is.State.Name))
	}
	return out, nil
}

func (t *linearTracker) AddComment(ctx context.Context, ref domain.IssueRef, body string) (issuetracker.CommentReceipt, error) {
	cl, err := t.c.linearClientIn(t.c.config(), ref.Key)
	if err != nil {
		return issuetracker.CommentReceipt{}, err
	}
	return issuetracker.CommentReceipt{}, cl.AddComment(ctx, ref.Key, body)
}

func (t *linearTracker) AddLabel(ctx context.Context, ref domain.IssueRef, label string) error {
	cl, err := t.c.linearClientIn(t.c.config(), ref.Key)
	if err != nil {
		return err
	}
	return cl.AddLabel(ctx, ref.Key, label)
}

func (t *linearTracker) RemoveLabel(ctx context.Context, ref domain.IssueRef, label string) error {
	cl, err := t.c.linearClientIn(t.c.config(), ref.Key)
	if err != nil {
		return err
	}
	return cl.RemoveLabel(ctx, ref.Key, label)
}

func (t *linearTracker) SetState(ctx context.Context, ref domain.IssueRef, state string) error {
	cl, err := t.c.linearClientIn(t.c.config(), ref.Key)
	if err != nil {
		return err
	}
	_, err = cl.SetState(ctx, ref.Key, state)
	return err
}

func (t *linearTracker) CanceledState(ctx context.Context, ref domain.IssueRef) (string, error) {
	cl, err := t.c.linearClientIn(t.c.config(), ref.Key)
	if err != nil {
		return "", err
	}
	return cl.CanceledState(ctx, ref.Key)
}

func linearStateCategory(typ string) issuetracker.StateCategory {
	switch strings.ToLower(typ) {
	case "started":
		return issuetracker.CategoryStarted
	case "completed":
		return issuetracker.CategoryCompleted
	case "canceled":
		return issuetracker.CategoryCanceled
	default:
		return issuetracker.CategoryUnstarted
	}
}

func mapLinearContext(scope string, lc linear.Context) issuetracker.Issue {
	out := issuetracker.Issue{
		Ref: domain.IssueRef{
			Provider: "linear",
			Scope:    scope,
			Key:      lc.Identifier,
			URL:      lc.URL,
		},
		Title:       lc.Title,
		Description: lc.Description,
		State:       lc.State.Name,
		Category:    linearStateCategory(lc.State.Type),
		Labels:      slices.Clone(lc.Labels),
		Blockers:    make([]issuetracker.Blocker, len(lc.Blockers)),
		Children:    make([]issuetracker.Child, len(lc.Children)),
		Comments:    make([]issuetracker.Comment, len(lc.Comments)),
	}
	for i, b := range lc.Blockers {
		out.Blockers[i] = issuetracker.Blocker{
			Ref:      domain.IssueRef{Provider: "linear", Scope: scope, Key: b.Identifier},
			Title:    b.Title,
			State:    b.State.Name,
			Category: linearStateCategory(b.State.Type),
		}
	}
	for i, ch := range lc.Children {
		out.Children[i] = issuetracker.Child{
			Ref:      domain.IssueRef{Provider: "linear", Scope: scope, Key: ch.Identifier},
			Title:    ch.Title,
			State:    ch.State.Name,
			Category: linearStateCategory(ch.State.Type),
		}
	}
	for i, cm := range lc.Comments {
		out.Comments[i] = mapLinearComment(cm, lc.Title, lc.State.Name)
	}
	return out
}

func mapLinearSummary(scope string, sm linear.Summary) issuetracker.Issue {
	return issuetracker.Issue{
		Ref: domain.IssueRef{
			Provider: "linear",
			Scope:    scope,
			Key:      sm.Identifier,
			URL:      sm.URL,
		},
		Title:     sm.Title,
		State:     sm.State.Name,
		Category:  linearStateCategory(sm.State.Type),
		Labels:    slices.Clone(sm.Labels),
		UpdatedAt: sm.UpdatedAt,
	}
}

func mapLinearComment(cm linear.Comment, title, state string) issuetracker.Comment {
	return issuetracker.Comment{
		ID:         cm.ID,
		ParentID:   cm.ParentID,
		ParentURL:  cm.ParentURL,
		Author:     cm.Display(),
		AuthorID:   cm.AuthorID,
		Handle:     cm.Handle,
		Name:       cm.Author,
		Email:      cm.Email,
		Body:       cm.Body,
		URL:        cm.URL,
		Kind:       "comment",
		At:         cm.CreatedAt,
		EditedAt:   cm.EditedAt,
		Self:       cm.Self,
		Bot:        cm.Bot,
		IssueTitle: title,
		IssueState: state,
	}
}

// githubIssueTracker adapts *Controller's GitHub clients to issuetracker.Writer.
type githubIssueTracker struct {
	c *Controller
}

func (*githubIssueTracker) Name() string { return "github" }

func parseGitHubIssueRef(ref domain.IssueRef) (string, int, error) {
	repo := strings.TrimSpace(ref.Scope)
	if repo == "" || !strings.Contains(repo, "/") {
		return "", 0, fmt.Errorf("github: bad issue repo %q", ref.Scope)
	}
	n, err := strconv.Atoi(strings.TrimSpace(ref.Key))
	if err != nil || n <= 0 {
		return "", 0, fmt.Errorf("github: bad issue number %q", ref.Key)
	}
	return repo, n, nil
}

func githubStateCategory(state, stateReason string) issuetracker.StateCategory {
	if strings.EqualFold(state, "closed") {
		if strings.EqualFold(stateReason, "not_planned") {
			return issuetracker.CategoryCanceled
		}
		return issuetracker.CategoryCompleted
	}
	return issuetracker.CategoryUnstarted
}

func (t *githubIssueTracker) GetIssue(ctx context.Context, ref domain.IssueRef) (issuetracker.Issue, error) {
	repo, num, err := parseGitHubIssueRef(ref)
	if err != nil {
		return issuetracker.Issue{}, err
	}
	info, err := t.c.githubOrHost(t.c.config(), "", repo).Issue(ctx, repo, num)
	if err != nil {
		return issuetracker.Issue{}, err
	}
	return issuetracker.Issue{
		Ref: domain.IssueRef{
			Provider: "github",
			Scope:    repo,
			Key:      strconv.Itoa(num),
			URL:      cmp.Or(ref.URL, fmt.Sprintf("https://github.com/%s/issues/%d", repo, num)),
		},
		State:    info.State,
		Category: githubStateCategory(info.State, ""),
		Labels:   slices.Clone(info.Labels),
	}, nil
}

func (t *githubIssueTracker) ListIssues(ctx context.Context, q issuetracker.Query) ([]issuetracker.Issue, error) {
	repo := strings.TrimSpace(q.Scope)
	if repo == "" || !strings.Contains(repo, "/") {
		return nil, fmt.Errorf("github: bad issue repo %q", q.Scope)
	}
	vals := url.Values{"state": {githubListState(q.States)}, "per_page": {"100"}}
	if q.Limit > 0 && q.Limit < 100 {
		vals.Set("per_page", strconv.Itoa(q.Limit))
	}
	if len(q.Labels) > 0 {
		vals.Set("labels", strings.Join(q.Labels, ","))
	}
	raw, _, err := t.c.githubOrHost(t.c.config(), "", repo).List(ctx, github.Request{
		Path:  fmt.Sprintf("/repos/%s/issues", repo),
		Query: vals,
		Route: "/repos/{repo}/issues",
	}, 1)
	if err != nil {
		return nil, err
	}
	type ghListIssue struct {
		Number      int             `json:"number"`
		Title       string          `json:"title"`
		Body        string          `json:"body"`
		HTMLURL     string          `json:"html_url"`
		State       string          `json:"state"`
		StateReason string          `json:"state_reason"`
		UpdatedAt   time.Time       `json:"updated_at"`
		PullRequest json.RawMessage `json:"pull_request"`
		Labels      []struct {
			Name string `json:"name"`
		} `json:"labels"`
	}
	out := make([]issuetracker.Issue, 0, len(raw))
	for _, b := range raw {
		var item ghListIssue
		if err := json.Unmarshal(b, &item); err != nil {
			return nil, fmt.Errorf("github list %s: %w", repo, err)
		}
		if len(item.PullRequest) > 0 && string(item.PullRequest) != "null" {
			continue
		}
		labels := make([]string, len(item.Labels))
		for i, l := range item.Labels {
			labels[i] = l.Name
		}
		is := issuetracker.Issue{
			Ref: domain.IssueRef{
				Provider: "github",
				Scope:    repo,
				Key:      strconv.Itoa(item.Number),
				URL:      item.HTMLURL,
			},
			Title:       item.Title,
			Description: item.Body,
			State:       item.State,
			Category:    githubStateCategory(item.State, item.StateReason),
			Labels:      labels,
			UpdatedAt:   item.UpdatedAt,
		}
		if !matchesQuery(is, q) {
			continue
		}
		out = append(out, is)
		if q.Limit > 0 && len(out) >= q.Limit {
			break
		}
	}
	return out, nil
}

func githubListState(states []string) string {
	if len(states) == 0 {
		return "open"
	}
	wantOpen, wantClosed := false, false
	for _, s := range states {
		switch strings.ToLower(strings.TrimSpace(s)) {
		case "closed", "completed", "canceled", "cancelled":
			wantClosed = true
		default:
			wantOpen = true
		}
	}
	if wantOpen && wantClosed {
		return "all"
	}
	if wantClosed {
		return "closed"
	}
	return "open"
}

func (t *githubIssueTracker) Comments(ctx context.Context, ref domain.IssueRef, since time.Time) ([]issuetracker.Comment, error) {
	repo, num, err := parseGitHubIssueRef(ref)
	if err != nil {
		return nil, err
	}
	cs, err := t.c.githubOrHost(t.c.config(), "", repo).Comments(ctx, github.Thread{Repo: repo, Number: num}, since)
	if err != nil {
		return nil, err
	}
	out := make([]issuetracker.Comment, 0, len(cs))
	for _, cm := range cs {
		if !since.IsZero() && !cm.At.After(since) {
			continue
		}
		out = append(out, issuetracker.Comment{
			ID:     cm.ID,
			Author: cm.Author,
			Handle: cm.Author,
			Bot:    cm.Bot,
			Kind:   cm.Kind,
			Body:   cm.Body,
			URL:    cm.URL,
			At:     cm.At,
		})
	}
	return out, nil
}

func (t *githubIssueTracker) AddComment(ctx context.Context, ref domain.IssueRef, body string) (issuetracker.CommentReceipt, error) {
	repo, num, err := parseGitHubIssueRef(ref)
	if err != nil {
		return issuetracker.CommentReceipt{}, err
	}
	resp, err := t.c.githubOrHost(t.c.config(), "", repo).Do(ctx, github.Request{
		Method: http.MethodPost,
		Path:   fmt.Sprintf("/repos/%s/issues/%d/comments", repo, num),
		Body:   map[string]string{"body": body},
		Route:  "/repos/{repo}/issues/{n}/comments",
	})
	if err != nil {
		return issuetracker.CommentReceipt{}, err
	}
	var out struct {
		ID      int64  `json:"id"`
		HTMLURL string `json:"html_url"`
	}
	_ = json.Unmarshal(resp.Body, &out)
	var rec issuetracker.CommentReceipt
	if out.ID != 0 {
		rec.ID = strconv.FormatInt(out.ID, 10)
	}
	rec.URL = out.HTMLURL
	return rec, nil
}

func (t *githubIssueTracker) AddLabel(ctx context.Context, ref domain.IssueRef, label string) error {
	repo, num, err := parseGitHubIssueRef(ref)
	if err != nil {
		return err
	}
	_, err = t.c.githubOrHost(t.c.config(), "", repo).Do(ctx, github.Request{
		Method: http.MethodPost,
		Path:   fmt.Sprintf("/repos/%s/issues/%d/labels", repo, num),
		Body:   map[string][]string{"labels": {label}},
		Route:  "/repos/{repo}/issues/{n}/labels",
	})
	return err
}

func (t *githubIssueTracker) RemoveLabel(ctx context.Context, ref domain.IssueRef, label string) error {
	repo, num, err := parseGitHubIssueRef(ref)
	if err != nil {
		return err
	}
	_, err = t.c.githubOrHost(t.c.config(), "", repo).Do(ctx, github.Request{
		Method: http.MethodDelete,
		Path:   fmt.Sprintf("/repos/%s/issues/%d/labels/%s", repo, num, url.PathEscape(label)),
		Route:  "/repos/{repo}/issues/{n}/labels/{label}",
	})
	if github.IsNotFound(err) {
		return nil
	}
	return err
}

func (t *githubIssueTracker) SetState(ctx context.Context, ref domain.IssueRef, state string) error {
	repo, num, err := parseGitHubIssueRef(ref)
	if err != nil {
		return err
	}
	var body map[string]string
	switch strings.ToLower(strings.TrimSpace(state)) {
	case "open":
		body = map[string]string{"state": "open"}
	case "closed", "completed":
		body = map[string]string{"state": "closed"}
	case "canceled", "cancelled", "not_planned":
		body = map[string]string{"state": "closed", "state_reason": "not_planned"}
	default:
		return fmt.Errorf("github: unsupported issue state %q", state)
	}
	_, err = t.c.githubOrHost(t.c.config(), "", repo).Do(ctx, github.Request{
		Method: http.MethodPatch,
		Path:   fmt.Sprintf("/repos/%s/issues/%d", repo, num),
		Body:   body,
		Route:  "/repos/{repo}/issues/{n}",
	})
	return err
}

func (*githubIssueTracker) CanceledState(context.Context, domain.IssueRef) (string, error) {
	return "closed", nil
}

func matchesQuery(is issuetracker.Issue, q issuetracker.Query) bool {
	if len(q.States) > 0 && !slices.ContainsFunc(q.States, is.MatchesState) {
		return false
	}
	for _, want := range q.Labels {
		if !is.HasLabel(want) {
			return false
		}
	}
	for _, skip := range q.SkipLabels {
		if is.HasLabel(skip) {
			return false
		}
	}
	return true
}
