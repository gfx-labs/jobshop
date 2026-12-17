package issuetracker_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/issuetracker"
)

type stubTracker struct {
	name string
}

func (s stubTracker) Name() string { return s.name }

func (s stubTracker) GetIssue(context.Context, domain.IssueRef) (issuetracker.Issue, error) {
	return issuetracker.Issue{}, nil
}

func (s stubTracker) ListIssues(context.Context, issuetracker.Query) ([]issuetracker.Issue, error) {
	return nil, nil
}

func (s stubTracker) Comments(context.Context, domain.IssueRef, time.Time) ([]issuetracker.Comment, error) {
	return nil, nil
}

type stubWriter struct{ stubTracker }

func (stubWriter) AddComment(context.Context, domain.IssueRef, string) (issuetracker.CommentReceipt, error) {
	return issuetracker.CommentReceipt{}, nil
}

func (stubWriter) AddLabel(context.Context, domain.IssueRef, string) error    { return nil }
func (stubWriter) RemoveLabel(context.Context, domain.IssueRef, string) error { return nil }
func (stubWriter) SetState(context.Context, domain.IssueRef, string) error    { return nil }
func (stubWriter) CanceledState(context.Context, domain.IssueRef) (string, error) {
	return "Canceled", nil
}

func TestRegistryAndIssueHelpers(t *testing.T) {
	t.Parallel()
	reg := issuetracker.NewRegistry(stubTracker{name: "ReadOnly"}, stubWriter{stubTracker{name: "Jira"}})
	assert.Equal(t, []string{"jira", "readonly"}, reg.Names())

	tr, ok := reg.Get("JIRA")
	require.True(t, ok)
	assert.Equal(t, "Jira", tr.Name())

	_, ok = reg.Writer("readonly")
	assert.False(t, ok)
	_, ok = reg.Writer("jira")
	assert.True(t, ok)

	is := issuetracker.Issue{
		State:    "In Progress",
		Category: issuetracker.CategoryStarted,
		Labels:   []string{"Agent", "Needs-Review"},
	}
	assert.True(t, is.Open())
	assert.True(t, is.HasLabel("agent"))
	assert.False(t, is.HasLabel("blocked"))
	assert.True(t, is.MatchesState("in progress"))
	assert.True(t, is.MatchesState("started"))
	assert.False(t, is.MatchesState("completed"))

	is.Category = issuetracker.CategoryCompleted
	assert.False(t, is.Open())

	cm := issuetracker.Comment{Handle: "ann", Name: "Ann Lee"}
	assert.Equal(t, "ann (Ann Lee)", cm.Display())
	assert.Equal(t, "ann", (issuetracker.Comment{Handle: "ann", Name: "Ann"}).Display())
}
