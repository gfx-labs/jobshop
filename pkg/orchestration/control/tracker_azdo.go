package control

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/azdo"
	"github.com/gfx-labs/jobshop/pkg/integrations/issuetracker"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

var _ issuetracker.Writer = (*azdoTracker)(nil)

// azdoTracker adapts *Controller's Azure DevOps Boards clients to
// issuetracker.Writer.
type azdoTracker struct {
	c *Controller
}

func (*azdoTracker) Name() string { return config.TrackerAzDO }

func (t *azdoTracker) resolve(ref domain.IssueRef) (*azdo.Client, string, int, error) {
	id, err := azdo.ParseID(ref.Key)
	if err != nil {
		return nil, "", 0, err
	}
	cl, project, err := t.c.azdoForScope(t.c.config(), ref.Scope)
	if err != nil {
		return nil, "", 0, err
	}
	return cl, project, id, nil
}

func (t *azdoTracker) GetIssue(ctx context.Context, ref domain.IssueRef) (issuetracker.Issue, error) {
	cl, project, id, err := t.resolve(ref)
	if err != nil {
		return issuetracker.Issue{}, err
	}
	wi, err := cl.GetContext(ctx, project, id)
	if err != nil {
		return issuetracker.Issue{}, err
	}
	selfID := azdoViewerID(ctx, cl)
	return mapAzDOContext(ref.Scope, wi, selfID), nil
}

func (t *azdoTracker) ListIssues(ctx context.Context, q issuetracker.Query) ([]issuetracker.Issue, error) {
	cl, project, err := t.c.azdoForScope(t.c.config(), q.Scope)
	if err != nil {
		return nil, err
	}
	items, err := cl.QueryWorkItems(ctx, project, azdo.Filter{
		States:   q.States,
		Tags:     q.Labels,
		SkipTags: q.SkipLabels,
		Limit:    q.Limit,
	})
	if err != nil {
		return nil, err
	}
	out := make([]issuetracker.Issue, 0, len(items))
	for _, wi := range items {
		is := mapAzDOWorkItem(q.Scope, wi)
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

func (t *azdoTracker) Comments(ctx context.Context, ref domain.IssueRef, since time.Time) ([]issuetracker.Comment, error) {
	cl, project, id, err := t.resolve(ref)
	if err != nil {
		return nil, err
	}
	wi, err := cl.GetWorkItem(ctx, project, id)
	if err != nil {
		return nil, err
	}
	cs, err := cl.ListComments(ctx, project, id)
	if err != nil {
		return nil, err
	}
	selfID := azdoViewerID(ctx, cl)
	out := make([]issuetracker.Comment, 0, len(cs))
	for _, cm := range cs {
		if !since.IsZero() && !cm.CreatedAt.After(since) && (cm.ModifiedAt == nil || !cm.ModifiedAt.After(since)) {
			continue
		}
		out = append(out, mapAzDOComment(cm, wi.Title, wi.State, selfID))
	}
	return out, nil
}

func (t *azdoTracker) AddComment(ctx context.Context, ref domain.IssueRef, body string) (issuetracker.CommentReceipt, error) {
	cl, project, id, err := t.resolve(ref)
	if err != nil {
		return issuetracker.CommentReceipt{}, err
	}
	cm, err := cl.AddComment(ctx, project, id, body)
	if err != nil {
		return issuetracker.CommentReceipt{}, err
	}
	return issuetracker.CommentReceipt{ID: cm.ID, URL: cm.URL}, nil
}

func (t *azdoTracker) AddLabel(ctx context.Context, ref domain.IssueRef, label string) error {
	cl, project, id, err := t.resolve(ref)
	if err != nil {
		return err
	}
	return cl.AddTag(ctx, project, id, label)
}

func (t *azdoTracker) RemoveLabel(ctx context.Context, ref domain.IssueRef, label string) error {
	cl, project, id, err := t.resolve(ref)
	if err != nil {
		return err
	}
	return cl.RemoveTag(ctx, project, id, label)
}

func (t *azdoTracker) SetState(ctx context.Context, ref domain.IssueRef, state string) error {
	cl, project, id, err := t.resolve(ref)
	if err != nil {
		return err
	}
	_, err = cl.SetState(ctx, project, id, state)
	return err
}

func (t *azdoTracker) CanceledState(ctx context.Context, ref domain.IssueRef) (string, error) {
	cl, project, id, err := t.resolve(ref)
	if err != nil {
		return "", err
	}
	return cl.CanceledState(ctx, project, id)
}

func azdoViewerID(ctx context.Context, cl *azdo.Client) string {
	v, err := cl.Viewer(ctx)
	if err != nil {
		return ""
	}
	return v.ID
}

func mapAzDOWorkItem(scope string, wi azdo.WorkItem) issuetracker.Issue {
	if scope == "" {
		scope = wi.Project
	}
	return issuetracker.Issue{
		Ref: domain.IssueRef{
			Provider: config.TrackerAzDO,
			Scope:    scope,
			Key:      strconv.Itoa(wi.ID),
			URL:      wi.URL,
		},
		Title:       wi.Title,
		Description: wi.Description,
		State:       wi.State,
		Category:    issuetracker.StateCategory(wi.Category),
		Labels:      slices.Clone(wi.Tags),
		UpdatedAt:   wi.UpdatedAt,
	}
}

func mapAzDOContext(scope string, wi azdo.Context, selfID string) issuetracker.Issue {
	out := mapAzDOWorkItem(scope, wi.WorkItem)
	out.Blockers = make([]issuetracker.Blocker, len(wi.Blockers))
	for i, b := range wi.Blockers {
		out.Blockers[i] = issuetracker.Blocker{
			Ref:      domain.IssueRef{Provider: config.TrackerAzDO, Scope: scope, Key: strconv.Itoa(b.ID), URL: b.URL},
			Title:    b.Title,
			State:    b.State,
			Category: issuetracker.StateCategory(b.Category),
		}
	}
	out.Children = make([]issuetracker.Child, len(wi.Children))
	for i, ch := range wi.Children {
		out.Children[i] = issuetracker.Child{
			Ref:      domain.IssueRef{Provider: config.TrackerAzDO, Scope: scope, Key: strconv.Itoa(ch.ID), URL: ch.URL},
			Title:    ch.Title,
			State:    ch.State,
			Category: issuetracker.StateCategory(ch.Category),
		}
	}
	out.Comments = make([]issuetracker.Comment, len(wi.Comments))
	for i, cm := range wi.Comments {
		out.Comments[i] = mapAzDOComment(cm, wi.Title, wi.State, selfID)
	}
	return out
}

func mapAzDOComment(cm azdo.Comment, title, state, selfID string) issuetracker.Comment {
	self := cm.Self || (selfID != "" && strings.EqualFold(cm.AuthorID, selfID))
	return issuetracker.Comment{
		ID:         cm.ID,
		Author:     cm.Author,
		AuthorID:   cm.AuthorID,
		Name:       cm.Author,
		Email:      cm.Email,
		Body:       cm.Body,
		URL:        cm.URL,
		Kind:       "comment",
		At:         cm.CreatedAt,
		EditedAt:   cm.ModifiedAt,
		Self:       self,
		IssueTitle: title,
		IssueState: state,
	}
}

// azdoScanState tracks last poll time and cached findings per scan signal key.
type azdoScanCache struct {
	mu    sync.Mutex
	polls map[string]azdoPollEntry
}

type azdoPollEntry struct {
	at       time.Time
	findings []triggers.Finding
}

func (c *Controller) azdoPollKey(sig config.ScanSignal) string {
	return strings.Join([]string{sig.Project, sig.States, sig.Labels, sig.SkipLabels, sig.WorkItemTypes, sig.AreaPath}, "\x00")
}

// signalAzDOIssues computes azdo_issue_no_run findings via WIQL off the tick.
func (c *Controller) signalAzDOIssues(ctx context.Context, cfg *config.Config, sig config.ScanSignal) ([]triggers.Finding, error) {
	scope := strings.TrimSpace(sig.Project)
	if scope == "" {
		return nil, nil
	}
	poll := config.Duration(sig.Poll, config.DefaultAzDOPoll)
	now := c.now()
	pkey := c.azdoPollKey(sig)

	c.clients.azdoScan.mu.Lock()
	entry, have := c.clients.azdoScan.polls[pkey]
	c.clients.azdoScan.mu.Unlock()
	if have && now.Sub(entry.at) < poll {
		return c.filterOpenAzDOFindings(ctx, scope, entry.findings)
	}

	res, err := triggers.OffTick(ctx, triggers.Need{
		Key: "azdo_scan\x00" + pkey, Poller: "azdo_scan", Timeout: 2 * time.Minute,
		Run: func(ctx context.Context) triggers.Result {
			cl, project, err := c.azdoForScope(cfg, scope)
			if err != nil {
				return triggers.Result{Err: err}
			}
			items, err := cl.QueryWorkItems(ctx, project, azdo.Filter{
				States:        config.SplitList(sig.States),
				Tags:          config.SplitList(sig.Labels),
				SkipTags:      config.SplitList(sig.SkipLabels),
				WorkItemTypes: config.SplitList(sig.WorkItemTypes),
				AreaPath:      sig.AreaPath,
				Limit:         200,
			})
			if err != nil {
				return triggers.Result{Err: err}
			}
			grace := config.Duration(sig.Grace, 0)
			var found []triggers.Finding
			for _, wi := range items {
				if wi.Category == azdo.CategoryCompleted || wi.Category == azdo.CategoryCanceled {
					continue
				}
				if grace > 0 && !wi.UpdatedAt.IsZero() && now.Sub(wi.UpdatedAt) < grace {
					continue
				}
				found = append(found, triggers.Finding{
					Signal:  config.SignalAzDOIssueNoRun,
					Subject: strconv.Itoa(wi.ID),
					Detail:  fmt.Sprintf("%s #%d (%s): %s", scope, wi.ID, wi.State, wi.Title),
				})
			}
			return triggers.Result{Val: found}
		},
	})
	if err != nil {
		return nil, err
	}
	if res.Err != nil {
		return nil, res.Err
	}
	raw, _ := res.Val.([]triggers.Finding)
	c.clients.azdoScan.mu.Lock()
	if c.clients.azdoScan.polls == nil {
		c.clients.azdoScan.polls = map[string]azdoPollEntry{}
	}
	c.clients.azdoScan.polls[pkey] = azdoPollEntry{at: now, findings: raw}
	c.clients.azdoScan.mu.Unlock()
	return c.filterOpenAzDOFindings(ctx, scope, raw)
}

func (c *Controller) filterOpenAzDOFindings(ctx context.Context, scope string, findings []triggers.Finding) ([]triggers.Finding, error) {
	if len(findings) == 0 {
		return nil, nil
	}
	open, err := c.openAzDORunKeys(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]triggers.Finding, 0, len(findings))
	for _, f := range findings {
		if isAzDOOpen(open, scope, f.Subject) {
			continue
		}
		out = append(out, f)
	}
	return out, nil
}

func (c *Controller) openAzDORunKeys(ctx context.Context) (map[string]string, error) {
	out := map[string]string{}
	for _, st := range []domain.Status{domain.StatusOpen, domain.StatusInProgress} {
		runs, err := c.store.List(ctx, store.Filter{Kind: domain.KindRun, Status: st, Limit: 500})
		if err != nil {
			return nil, err
		}
		for _, r := range runs {
			ref, ok := domain.TicketIssueRef(r.Meta)
			if !ok || ref.Provider != config.TrackerAzDO {
				continue
			}
			out[strings.ToLower(ref.CanonicalKey())] = r.ID
			out[strings.ToLower(ref.Key)] = r.ID
		}
	}
	return out, nil
}

func isAzDOOpen(open map[string]string, scope, key string) bool {
	return openAzDORunID(open, scope, key) != ""
}

func openAzDORunID(open map[string]string, scope, key string) string {
	key = strings.TrimPrefix(strings.TrimSpace(key), "#")
	ref := domain.IssueRef{Provider: config.TrackerAzDO, Scope: strings.TrimSpace(scope), Key: key}
	if id := open[strings.ToLower(ref.CanonicalKey())]; id != "" {
		return id
	}
	if scope == "" {
		return open[strings.ToLower(key)]
	}
	return ""
}

func (c *Controller) azdoIssueBusy(ctx context.Context, scope, key string) (bool, error) {
	open, err := c.openAzDORunKeys(ctx)
	if err != nil {
		return false, err
	}
	return isAzDOOpen(open, scope, key), nil
}

func azdoSkipLabels(cfg *config.Config, scope string) []string {
	var out []string
	for _, name := range slices.Sorted(maps.Keys(cfg.Triggers)) {
		for _, sig := range cfg.Triggers[name].When.Scan {
			if sig.Signal == config.SignalAzDOIssueNoRun && strings.EqualFold(sig.Project, scope) {
				out = append(out, config.SplitList(sig.SkipLabels)...)
			}
		}
	}
	return out
}

// azdoWebhookDelivered wakes followed threads and webhook triggers when Azure
// DevOps Service Hook items land in the inbox.
func (c *Controller) azdoWebhookDelivered(its []domain.InboxItem) {
	var wake []threads.Thread
	seen := map[string]bool{}
	anyAzDO := false
	for _, it := range its {
		if it.Source != ingest.SourceAzDO {
			continue
		}
		anyAzDO = true
		if it.Number <= 0 {
			continue
		}
		th := threads.Thread{
			Provider: config.TrackerAzDO,
			Scope:    it.RepoOrTeam,
			Ref:      strconv.FormatInt(it.Number, 10),
		}
		k := th.Key()
		if !seen[k] {
			seen[k] = true
			wake = append(wake, th)
		}
	}
	if !anyAzDO {
		return
	}
	// Reset scan cache so the next trigger pass sees the updated work item.
	c.clients.azdoScan.mu.Lock()
	c.clients.azdoScan.polls = nil
	c.clients.azdoScan.mu.Unlock()

	c.wg.Go(func() {
		for _, th := range wake {
			c.pollSubscriptionThread(c.ctx, th)
		}
		c.webhookTriggers(c.ctx)
	})
}
