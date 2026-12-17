// Package issuetracker defines the provider-neutral contract for external
// issue trackers (Linear, GitHub Issues, Jira, Azure DevOps Boards, etc.).
//
// Raw provider API clients stay small and independent in sibling packages
// (pkg/integrations/github, pkg/integrations/linear, ...). Orchestration
// engines (workflow waits, thread subscriptions, decision writes, intake)
// depend on the interfaces here rather than switching on provider names.
package issuetracker

import (
	"context"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
)

// StateCategory normalizes tracker-specific workflow states into four
// canonical lifecycle buckets (Linear state.type, Jira statusCategory,
// Azure Boards state category, GitHub open/closed).
type StateCategory string

// Canonical issue lifecycle categories.
const (
	CategoryUnstarted StateCategory = "unstarted"
	CategoryStarted   StateCategory = "started"
	CategoryCompleted StateCategory = "completed"
	CategoryCanceled  StateCategory = "canceled"
)

// Issue is the normalized view of an external work item.
type Issue struct {
	Ref         domain.IssueRef
	Title       string
	Description string
	State       string
	Category    StateCategory
	Labels      []string
	Blockers    []Blocker
	Children    []Child
	UpdatedAt   time.Time
	Comments    []Comment
}

// Open reports whether the issue is neither completed nor canceled.
func (i Issue) Open() bool {
	return i.Category != CategoryCompleted && i.Category != CategoryCanceled
}

// HasLabel reports whether i carries label (case-insensitive).
func (i Issue) HasLabel(label string) bool {
	return slices.ContainsFunc(i.Labels, func(l string) bool {
		return strings.EqualFold(l, label)
	})
}

// MatchesState reports whether i's state name or canonical category matches
// want (case-insensitive).
func (i Issue) MatchesState(want string) bool {
	return strings.EqualFold(i.State, want) || strings.EqualFold(string(i.Category), want)
}

// Blocker is a work item that blocks an Issue.
type Blocker struct {
	Ref      domain.IssueRef
	Title    string
	State    string
	Category StateCategory
}

// Open reports whether the blocker is still open.
func (b Blocker) Open() bool {
	return b.Category != CategoryCompleted && b.Category != CategoryCanceled
}

// Child is a sub-issue of an Issue.
type Child struct {
	Ref      domain.IssueRef
	Title    string
	State    string
	Category StateCategory
}

// Open reports whether the child is still open.
func (c Child) Open() bool {
	return c.Category != CategoryCompleted && c.Category != CategoryCanceled
}

// Comment is a normalized comment on an external issue thread.
type Comment struct {
	ID         string
	ParentID   string
	ParentURL  string
	Author     string
	AuthorID   string
	Handle     string
	Name       string
	Email      string
	Body       string
	URL        string
	Kind       string
	At         time.Time
	EditedAt   *time.Time
	Self       bool
	Bot        bool
	IssueTitle string
	IssueState string
}

// Display returns the human-facing author label for cm.
func (cm Comment) Display() string {
	switch {
	case cm.Handle != "" && cm.Name != "" && !strings.EqualFold(cm.Handle, cm.Name):
		return cm.Handle + " (" + cm.Name + ")"
	case cm.Handle != "":
		return cm.Handle
	case cm.Name != "":
		return cm.Name
	default:
		return cm.Author
	}
}

// Query filters issues for intake scanning.
type Query struct {
	Scope      string
	States     []string
	Labels     []string
	SkipLabels []string
	Limit      int
}

// CommentReceipt identifies a comment created by Writer.AddComment.
type CommentReceipt struct {
	ID  string
	URL string
}

// Tracker is the core read contract implemented by every issue tracker
// adapter.
type Tracker interface {
	// Name is the lowercase provider key ("linear", "github", "jira", "azdo").
	Name() string
	// GetIssue fetches the issue and its state, labels, blockers, and children.
	GetIssue(ctx context.Context, ref domain.IssueRef) (Issue, error)
	// ListIssues returns issues matching q for intake scanning.
	ListIssues(ctx context.Context, q Query) ([]Issue, error)
	// Comments returns comments on ref created or edited after since.
	Comments(ctx context.Context, ref domain.IssueRef, since time.Time) ([]Comment, error)
}

// Writer is the optional write contract for trackers that support mutating
// comments, labels, and workflow state. Callers discover it via
// Registry.Writer or a type assertion on Tracker.
type Writer interface {
	Tracker
	AddComment(ctx context.Context, ref domain.IssueRef, body string) (CommentReceipt, error)
	AddLabel(ctx context.Context, ref domain.IssueRef, label string) error
	RemoveLabel(ctx context.Context, ref domain.IssueRef, label string) error
	SetState(ctx context.Context, ref domain.IssueRef, state string) error
	CanceledState(ctx context.Context, ref domain.IssueRef) (string, error)
}

// Registry maps provider names to registered Tracker implementations.
type Registry struct {
	mu       sync.RWMutex
	trackers map[string]Tracker
}

// NewRegistry returns a Registry populated with ts.
func NewRegistry(ts ...Tracker) *Registry {
	r := &Registry{trackers: map[string]Tracker{}}
	for _, t := range ts {
		r.Register(t)
	}
	return r
}

// Register adds or replaces t under its normalized Name().
func (r *Registry) Register(t Tracker) {
	if r == nil || t == nil {
		return
	}
	name := strings.ToLower(strings.TrimSpace(t.Name()))
	if name == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.trackers == nil {
		r.trackers = map[string]Tracker{}
	}
	r.trackers[name] = t
}

// Get returns the tracker registered under provider.
func (r *Registry) Get(provider string) (Tracker, bool) {
	if r == nil {
		return nil, false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	t, ok := r.trackers[strings.ToLower(strings.TrimSpace(provider))]
	return t, ok
}

// Writer returns the tracker registered under provider when it also
// implements Writer.
func (r *Registry) Writer(provider string) (Writer, bool) {
	t, ok := r.Get(provider)
	if !ok {
		return nil, false
	}
	w, ok := t.(Writer)
	return w, ok
}

// Names returns all registered provider names in sorted order.
func (r *Registry) Names() []string {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := slices.Collect(maps.Keys(r.trackers))
	slices.Sort(out)
	return out
}
