package control

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/support/redact"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// A GitHub token shape the default gitleaks rules detect, split so the
// literal is not a token in this file.
const fakeGHToken = "ghp_" + "Zx9Qw3Er5Ty7Ui9Op1As3Df5Gh7Jk9Lz1Xc3V"

// TestRedactOnWrite (#574): comments, reports and learnings holding a
// token are stored masked.
func TestRedactOnWrite(t *testing.T) {
	t.Parallel()
	c, _, _ := scanController(t)
	ctx := t.Context()
	step, _, sc := startWork(t, c, "r1")

	_, err := c.comment(ctx, sc, rpc.CommentParams{Body: "token " + fakeGHToken})
	require.NoError(t, err)
	cms := mustComments(t, c, step.ID)
	last := cms[len(cms)-1].Body
	assert.NotContains(t, last, fakeGHToken)
	assert.Contains(t, last, redact.Mask)

	_, err = c.report(ctx, sc, rpc.ReportParams{State: rpc.ReportProgress, Note: "used " + fakeGHToken})
	require.NoError(t, err)
	got := mustGet(t, c, step.ID)
	assert.NotContains(t, string(got.Meta), fakeGHToken)

	out, err := c.learnAdd(ctx, sc, rpc.LearnParams{Kind: domain.LearningWorkaround, Summary: "set " + fakeGHToken, Fix: "unset " + fakeGHToken})
	require.NoError(t, err)
	l := out.(domain.Learning)
	assert.NotContains(t, l.Summary+l.Fix, fakeGHToken)
	ls := learnings(t, c, store.LearningFilter{})
	for _, x := range ls {
		assert.NotContains(t, x.Summary+x.Fix, fakeGHToken)
	}
}

// TestRedactActivity: a masked write is recorded as redacted, without the
// secret.
func TestRedactActivity(t *testing.T) {
	t.Parallel()
	c, _, _ := activityController(t)
	c.redactWrite(scope{session: "js-s1"}, "comment on", "js-1", new("plain"))
	assert.Empty(t, listActivity(t, c, rpc.ActivityListParams{Kind: "redact"}).Items, "clean text records nothing")
	s := "x " + fakeGHToken
	c.redactWrite(scope{session: "js-s1"}, "comment on", "js-1", &s)
	res := listActivity(t, c, rpc.ActivityListParams{Kind: "redact"})
	require.Len(t, res.Items, 1)
	assert.True(t, res.Items[0].Redacted)
	b, _ := json.Marshal(res.Items[0])
	assert.NotContains(t, string(b), fakeGHToken)
}
