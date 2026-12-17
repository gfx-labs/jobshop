package domain_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/domain"
)

// These tests pin representations that other processes and old data depend
// on. The types moved here from store and rpc (JOB-166): a change to a tag, a
// message or a constant below is a compatibility break, not a refactor.

func TestErrorMessagesKeepTheStorePrefix(t *testing.T) {
	for err, want := range map[error]string{
		domain.ErrNotFound:     "store: not found",
		domain.ErrConflict:     "store: revision conflict",
		domain.ErrNotHolder:    "store: caller does not hold the claim",
		domain.ErrNoWork:       "store: no claimable ticket",
		domain.ErrInvalid:      "store: invalid input",
		domain.ErrCycle:        "store: edge would create a blocking cycle",
		domain.ErrClosed:       "store: ticket is closed",
		domain.ErrAlreadyExist: "store: already exists",
	} {
		assert.EqualError(t, err, want)
	}
}

func TestTicketJSONShape(t *testing.T) {
	at := time.Date(2026, 11, 9, 10, 0, 0, 0, time.UTC)
	tk := domain.Ticket{
		ID: "js-1", Project: "js", Kind: domain.KindStep, Status: domain.StatusInProgress,
		Priority: 2, Fence: 3, Revision: 4, CreatedAt: at, UpdatedAt: at,
		Fields: json.RawMessage(`{"run":"r","step":"s"}`),
	}
	b, err := json.Marshal(tk)
	require.NoError(t, err)
	assert.JSONEq(t, `{"id":"js-1","project":"js","kind":"step","status":"in_progress","priority":2,"fence":3,"revision":4,`+
		`"created_at":"2026-11-09T10:00:00Z","updated_at":"2026-11-09T10:00:00Z","fields":{"run":"r","step":"s"}}`, string(b))

	var back domain.Ticket
	require.NoError(t, json.Unmarshal(b, &back))
	assert.Equal(t, tk.ID, back.ID)
	assert.Equal(t, domain.KindStep, back.Kind)
}

func TestFieldsRoundTripAndStrictness(t *testing.T) {
	raw := json.RawMessage(`{"run":"r","step":"s","index":1,"retries":2}`)
	out, err := domain.NormalizeFields(domain.KindStep, raw)
	require.NoError(t, err)
	f, err := domain.DecodeFields[domain.StepFields](domain.Ticket{Kind: domain.KindStep, Fields: out})
	require.NoError(t, err)
	assert.Equal(t, "r", f.Run)
	assert.Equal(t, 2, f.Retries)

	// Unknown fields and missing required ones are still rejected as invalid.
	_, err = domain.NormalizeFields(domain.KindStep, json.RawMessage(`{"run":"r","step":"s","nope":1}`))
	require.ErrorIs(t, err, domain.ErrInvalid)
	_, err = domain.NormalizeFields(domain.KindStep, json.RawMessage(`{"run":"r"}`))
	require.ErrorIs(t, err, domain.ErrInvalid)
	_, err = domain.NormalizeFields("nope", nil)
	require.ErrorIs(t, err, domain.ErrInvalid)
}

func TestStoredVocabularyIsUnchanged(t *testing.T) {
	assert.Equal(t, []string{"task", "session", "message", "run", "step", "batch"},
		[]string{
			string(domain.KindTask), string(domain.KindSession), string(domain.KindMessage),
			string(domain.KindRun), string(domain.KindStep), string(domain.KindBatch),
		})
	assert.Equal(t, []string{"open", "in_progress", "closed"},
		[]string{string(domain.StatusOpen), string(domain.StatusInProgress), string(domain.StatusClosed)})
	assert.Equal(t, []string{"blocks", "waits_for", "tracks"},
		[]string{string(domain.EdgeBlocks), string(domain.EdgeWaitsFor), string(domain.EdgeTracks)})
	assert.Equal(t, []string{"pending", "admitted", "denied", "held", "dispatched"}, domain.InboxStates)
	assert.Equal(t, []string{"allow", "deny", "ask_human"}, []string{domain.GuardAllow, domain.GuardDeny, domain.GuardAskHuman})
	assert.Equal(t, "request_changes", domain.ResolutionRequestChanges)
	assert.Equal(t, 5, domain.MaxQuestionOptions)
	assert.Equal(t, []string{"correction", "failure", "workaround"}, domain.LearningKinds)
	assert.Equal(t, "github.checks", domain.WaitChecks)
}

func TestQuestionOptionJSON(t *testing.T) {
	b, err := json.Marshal([]domain.QuestionOption{{ID: 1, Title: "A", Recommended: true}, {ID: 2, Title: "B", Description: "d"}})
	require.NoError(t, err)
	assert.JSONEq(t, `[{"id":1,"title":"A","recommended":true},{"id":2,"title":"B","description":"d"}]`, string(b))
}

func TestWaitValidation(t *testing.T) {
	ok := &domain.Wait{Reason: "ci", Conds: []domain.WaitCond{{Type: domain.WaitChecks, Repo: "a/b", PR: 1, State: "success"}}}
	require.NoError(t, ok.Validate())
	for name, w := range map[string]*domain.Wait{
		"no conditions": {Reason: "r"},
		"no reason":     {Conds: ok.Conds},
		"bad mode":      {Reason: "r", Mode: "some", Conds: ok.Conds},
		"bad checks":    {Reason: "r", Conds: []domain.WaitCond{{Type: domain.WaitChecks, Repo: "a/b", PR: 1, State: "pending"}}},
		"unknown type":  {Reason: "r", Conds: []domain.WaitCond{{Type: "nope"}}},
	} {
		require.ErrorIs(t, w.Validate(), domain.ErrInvalid, name)
	}
	assert.True(t, (&domain.Wait{Mode: domain.WaitAny, Conds: []domain.WaitCond{{Met: true}, {}}}).Satisfied())
	assert.False(t, (&domain.Wait{Conds: []domain.WaitCond{{Met: true}, {}}}).Satisfied())
}

func TestStepRules(t *testing.T) {
	closed := func(res string, f domain.StepFields) domain.Ticket {
		b, err := json.Marshal(f)
		require.NoError(t, err)
		return domain.Ticket{Kind: domain.KindStep, Status: domain.StatusClosed, Resolution: res, Fields: b}
	}
	assert.True(t, domain.StepFinished(closed("done", domain.StepFields{})))
	assert.True(t, domain.StepFinished(closed(domain.StepSkipped, domain.StepFields{})))
	assert.False(t, domain.StepFinished(closed("failed", domain.StepFields{})))
	assert.True(t, domain.StepExhausted(closed("failed", domain.StepFields{Failures: 3, Retries: 3})))
	assert.False(t, domain.StepExhausted(closed("failed", domain.StepFields{Failures: 1, Retries: 3})))
	assert.True(t, domain.ReviewCapped(closed(domain.ResolutionRequestChanges, domain.StepFields{ReviewRounds: 4})))
	assert.False(t, domain.ReviewCapped(closed(domain.ResolutionRequestChanges, domain.StepFields{ReviewRounds: 3})))

	var step domain.StepFields
	assert.Equal(t, domain.DefaultReviewRounds, step.ReviewRoundLimit())
	one := 1
	step.MaxReviewRounds = &one
	assert.Equal(t, 1, step.ReviewRoundLimit())
}

func TestMetaReaders(t *testing.T) {
	raw := json.RawMessage(`{"hook":{"kind":"approval","n":1},"run":{"id":"r1"},"empty":null}`)
	assert.Equal(t, "approval", domain.MetaString(raw, domain.MetaHook, "kind"))
	assert.Equal(t, "", domain.MetaString(raw, domain.MetaHook, "n"), "a non-string value reads as empty")
	assert.Equal(t, "", domain.MetaString(json.RawMessage(`not json`), domain.MetaHook, "kind"))
	assert.Len(t, domain.MetaMap(raw), 3)
	assert.Empty(t, domain.MetaMap(nil))

	type hookMeta struct {
		Kind string `json:"kind"`
		N    int    `json:"n"`
	}
	got, ok := domain.DecodeMeta[hookMeta](raw, domain.MetaHook)
	assert.True(t, ok)
	assert.Equal(t, hookMeta{Kind: "approval", N: 1}, got)

	_, ok = domain.DecodeMeta[hookMeta](raw, "missing")
	assert.False(t, ok)
	_, ok = domain.DecodeMeta[hookMeta](raw, "empty")
	assert.False(t, ok, "null pack is treated as absent")
	_, ok = domain.DecodeMeta[hookMeta](nil, domain.MetaHook)
	assert.False(t, ok)
	_, ok = domain.DecodeMeta[hookMeta](json.RawMessage(`not json`), domain.MetaHook)
	assert.False(t, ok)
	_, ok = domain.DecodeMeta[struct {
		Kind int `json:"kind"`
	}](raw, domain.MetaHook)
	assert.False(t, ok, "type mismatch inside pack")
}

func TestEditFields(t *testing.T) {
	tk := domain.Ticket{Kind: domain.KindSession}
	require.NoError(t, domain.EditFields(&tk, func(f *domain.SessionFields) {
		f.Agent = "claude"
		f.ShippedSeq = 7
	}))
	f, err := domain.DecodeFields[domain.SessionFields](tk)
	require.NoError(t, err)
	assert.Equal(t, "claude", f.Agent)
	assert.Equal(t, int64(7), f.ShippedSeq)

	// Preserves existing fields when editing another.
	require.NoError(t, domain.EditFields(&tk, func(f *domain.SessionFields) {
		f.ShippedSeq = 12
	}))
	f, err = domain.DecodeFields[domain.SessionFields](tk)
	require.NoError(t, err)
	assert.Equal(t, "claude", f.Agent)
	assert.Equal(t, int64(12), f.ShippedSeq)

	// Invalid existing JSON returns an error without overwriting Fields.
	bad := domain.Ticket{Kind: domain.KindSession, Fields: json.RawMessage(`{bad`)}
	require.Error(t, domain.EditFields(&bad, func(f *domain.SessionFields) { f.Agent = "x" }))
	assert.Equal(t, json.RawMessage(`{bad`), bad.Fields)
}

func TestStepFailureCountsOneAttempt(t *testing.T) {
	b, err := json.Marshal(domain.StepFields{Run: "r", Step: "s", Retries: 2})
	require.NoError(t, err)
	tk := domain.Ticket{Kind: domain.KindStep, Fields: b}
	f, exhausted, isStep, err := domain.StepFailure(&tk)
	require.NoError(t, err)
	assert.True(t, isStep)
	assert.False(t, exhausted)
	assert.Equal(t, 1, f.Failures)
	_, exhausted, _, err = domain.StepFailure(&tk)
	require.NoError(t, err)
	assert.True(t, exhausted, "the second failure reaches the retry limit of 2")

	_, _, isStep, err = domain.StepFailure(&domain.Ticket{Kind: domain.KindTask})
	require.NoError(t, err)
	assert.False(t, isStep)
}

func TestWaitValidate(t *testing.T) {
	t.Parallel()
	for _, conds := range [][]domain.WaitCond{
		nil,
		{{Type: "nope"}},
		{{Type: domain.WaitReview, Repo: "acme/widget", PR: 5}},
		{{Type: domain.WaitChecks, Repo: "acme/widget", PR: 5, State: "green"}},
		{{Type: domain.WaitReview, Repo: "acme/widget", PR: 5, Login: "bob", Workflow: "ci"}},
		{{Type: domain.WaitChecks, Repo: "acme/widget", PR: 5, State: "success", Workflow: "ci", Required: true}},
		{{Type: domain.WaitReview, Repo: "acme/widget", PR: 5, Login: "bob", Check: "go"}},
		{{Type: domain.WaitChecks, Repo: "acme/widget", PR: 5, State: "success", Workflow: "ci", Check: "go"}},
		{{Type: domain.WaitChecks, Repo: "acme/widget", PR: 5, State: "success", Check: "go["}},
		{{Type: domain.WaitReply, Thread: "bad"}},
		{{Type: domain.WaitTag, Repo: "acme/widget"}},
		{{Type: domain.WaitDeploy, Repo: "acme/widget", SHA: "main"}},
		{{Type: domain.WaitRun, Run: "js-1", State: "running"}},
		{{Type: domain.WaitQuestion}},
		{{Type: domain.WaitLinearState, Thread: "acme/widget#1", State: "Done"}},
		{{Type: domain.WaitLinearLabel, Thread: "ENG-1"}},
		{{Type: domain.WaitIssueState, Thread: "bad", State: "Done"}},
		{{Type: domain.WaitIssueState, Provider: "BAD!", Thread: "PROJ-1", State: "Done"}},
		{{Type: domain.WaitIssueState, Provider: "jira", Thread: "PROJ-1"}},
		{{Type: domain.WaitIssueLabel, Provider: "azdo", Thread: "org/proj#9"}},
	} {
		w := &domain.Wait{Reason: "x", Conds: conds}
		require.ErrorIs(t, w.Validate(), domain.ErrInvalid, "%+v", conds)
	}
	for _, cond := range []domain.WaitCond{
		{Type: domain.WaitIssueState, Provider: "jira", Thread: "PROJ-42", State: "completed"},
		{Type: domain.WaitIssueLabel, Thread: "azdo:org/proj#91", Label: "ready"},
		{Type: domain.WaitReply, Thread: "jira:PROJ-42"},
	} {
		require.NoError(t, (&domain.Wait{Reason: "x", Conds: []domain.WaitCond{cond}}).Validate(), "%+v", cond)
	}
	w := &domain.Wait{Conds: []domain.WaitCond{{Type: domain.WaitTime, At: time.Now()}}}
	require.ErrorIs(t, w.Validate(), domain.ErrInvalid, "reason is required")
}

func TestPlacementAndStepPolicy(t *testing.T) {
	t.Parallel()
	spec := domain.PlacementSpec{
		Required:  []string{"pr:1"},
		PreferFor: "5m",
		Options: []domain.PlacementOption{
			{Pool: "b", Resources: []string{"pr:1", "gpu"}, Weight: 10},
			{Pool: "a", Weight: 50, When: "drop"},
			{Pool: "c", Weight: 20},
		},
	}
	clone := spec.Clone()
	clone.Options[0].Pool = "mutated"
	assert.Equal(t, "b", spec.Options[0].Pool)
	require.NoError(t, spec.Validate())

	resolved, err := domain.ResolvePlacement(spec, domain.PlacementResolver{
		EvalWhen:         func(when string) (bool, error) { return when != "drop", nil },
		ResolvePool:      func(pool string) (string, error) { return "p-" + pool, nil },
		ResolveResources: func(keys []string) ([]string, error) { return keys, nil },
	})
	require.NoError(t, err)
	assert.Equal(t, int64(5*time.Minute/time.Millisecond), resolved.PreferMS)
	assert.Equal(t, []domain.PlacementOption{
		{Pool: "p-c", Resources: []string{"pr:1"}, Weight: 20},
		{Pool: "p-b", Resources: []string{"pr:1", "gpu"}, Weight: 10},
	}, resolved.Options)

	argv, err := domain.ParseCommandArgv("echo hi")
	require.NoError(t, err)
	assert.Equal(t, []string{"sh", "-c", "echo hi"}, argv)
	_, err = domain.ParseCommandArgv([]string{"echo", "a\x00b"})
	require.Error(t, err)

	neg := -1
	require.Error(t, domain.ValidateStepPolicy(domain.StepPolicy{HasPlacement: true, HasPool: true}))
	require.Error(t, domain.ValidateStepPolicy(domain.StepPolicy{MaxReviewRounds: &neg}))
	require.Error(t, domain.ValidateStepPolicy(domain.StepPolicy{OnRequestChanges: "a", Needs: []string{"b"}}))
	require.NoError(t, domain.ValidateStepPolicy(domain.StepPolicy{OnRequestChanges: "b", Needs: []string{"b"}}))
}

func TestIssueRef(t *testing.T) {
	t.Parallel()
	ref, ok := domain.ParseIssueRef("", "", "acme/widget#42")
	require.True(t, ok)
	assert.Equal(t, domain.IssueRef{Provider: "github", Scope: "acme/widget", Key: "42"}, ref)
	assert.Equal(t, "acme/widget#42", ref.CanonicalKey())

	ref, ok = domain.ParseIssueRef("", "", "ENG-12")
	require.True(t, ok)
	assert.Equal(t, domain.IssueRef{Provider: "linear", Key: "ENG-12"}, ref)
	assert.Equal(t, "linear:ENG-12", ref.CanonicalKey())

	ref, ok = domain.ParseIssueRef("", "", "azdo:myorg/proj#99")
	require.True(t, ok)
	assert.Equal(t, domain.IssueRef{Provider: "azdo", Scope: "myorg/proj", Key: "99"}, ref)
	assert.Equal(t, "azdo:myorg/proj#99", ref.CanonicalKey())

	// TicketIssueRef prefers meta.issue, falling back to meta.linear and meta.github.
	ref, ok = domain.TicketIssueRef(json.RawMessage(`{"issue":{"provider":"jira","scope":"acme","key":"PROJ-7"},"linear":{"issue":"ENG-1"}}`))
	require.True(t, ok)
	assert.Equal(t, domain.IssueRef{Provider: "jira", Scope: "acme", Key: "PROJ-7"}, ref)

	ref, ok = domain.TicketIssueRef(json.RawMessage(`{"linear":{"workspace":"acme","issue":"ENG-5"}}`))
	require.True(t, ok)
	assert.Equal(t, domain.IssueRef{Provider: "linear", Scope: "acme", Key: "ENG-5"}, ref)

	ref, ok = domain.TicketIssueRef(json.RawMessage(`{"github":{"repo":"acme/app","issue":19}}`))
	require.True(t, ok)
	assert.Equal(t, domain.IssueRef{Provider: "github", Scope: "acme/app", Key: "19"}, ref)
}
