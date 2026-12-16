package service_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/conversation"
	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/conversation/question"
	"github.com/gfx-labs/jobshop/pkg/conversation/service"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/scaleplan"
	"github.com/gfx-labs/jobshop/pkg/orchestration/triggers"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/storage/store/sqlite/sqlitetest"
	"github.com/gfx-labs/jobshop/pkg/storage/store/storetest"
	"github.com/gfx-labs/jobshop/pkg/support/clock"
	"github.com/gfx-labs/jobshop/pkg/support/redact"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

type convHarness struct {
	svc        *service.Service
	st         store.Store
	clk        *clock.Fake
	cfg        *config.Config
	claims     map[string]store.Claim
	watched    map[string]bool
	readOnly   map[string]bool
	ghChanges  []attention.IssueChange
	linApprove []string
	linReject  []string
	notified   []domain.Ticket
}

func newConvHarness(t *testing.T) *convHarness {
	t.Helper()
	st, clk := sqlitetest.Open(t)
	h := &convHarness{
		st: st, clk: clk,
		cfg:      &config.Config{Pools: map[string]config.Pool{"dev": {}}},
		claims:   map[string]store.Claim{},
		watched:  map[string]bool{},
		readOnly: map[string]bool{},
	}
	editMeta := func(ctx context.Context, actor, id string, fn func(domain.Ticket, map[string]json.RawMessage) (bool, error)) (domain.Ticket, error) {
		tk, err := st.Get(ctx, id)
		if err != nil {
			return domain.Ticket{}, err
		}
		m := domain.MetaMap(tk.Meta)
		changed, err := fn(tk, m)
		if err != nil || !changed {
			return tk, err
		}
		b, err := json.Marshal(m)
		if err != nil {
			return domain.Ticket{}, err
		}
		return st.Update(ctx, actor, id, store.Update{Meta: b, IfRevision: tk.Revision})
	}
	h.svc = &service.Service{
		Store: st,
		Log:   testutil.DiscardLog(),
		Config: func() *config.Config {
			return h.cfg
		},
		Now: clk.Now,
		RequireGrant: func(sc rpc.Whoami, grant, _ string) error {
			if sc.Admin {
				return nil
			}
			if slices.Contains(h.cfg.Pools[sc.Pool].Admin, grant) {
				return nil
			}
			return rpc.ErrForbidden
		},
		RedactWrite: func(rpc.Whoami, string, string, ...*string) {},
		EditMeta:    editMeta,
		SetPackMeta: func(ctx context.Context, actor, id, pack string, v any) (domain.Ticket, error) {
			return storetest.SetPackMeta(ctx, st, actor, id, pack, v)
		},
		Sessions: service.Sessions{
			Start: func(ctx context.Context, cfg *config.Config, actor, pool, key string) (domain.Ticket, error) {
				p := cfg.Pools[pool]
				proj := p.Project
				if proj == "" {
					proj = "js"
				}
				b, err := json.Marshal(domain.SessionFields{Agent: p.Agent, Key: key})
				if err != nil {
					return domain.Ticket{}, err
				}
				return store.Create(ctx, st, actor, store.NewTicket{
					Project: proj, Kind: domain.KindSession, Pool: pool, Title: pool + " " + key, Fields: b,
				})
			},
			Restore: func(domain.Ticket) error { return nil },
			Load: func(ctx context.Context, id string) (domain.Ticket, domain.SessionFields, error) {
				tk, err := st.Get(ctx, id)
				if err != nil {
					return domain.Ticket{}, domain.SessionFields{}, err
				}
				f, err := domain.DecodeFields[domain.SessionFields](tk)
				return tk, f, err
			},
			UpdateFields: func(ctx context.Context, id string, fn func(*domain.SessionFields)) error {
				tk, err := st.Get(ctx, id)
				if err != nil {
					return err
				}
				f, err := domain.DecodeFields[domain.SessionFields](tk)
				if err != nil {
					return err
				}
				fn(&f)
				b, err := json.Marshal(f)
				if err != nil {
					return err
				}
				_, err = st.Update(ctx, "controller", id, store.Update{Fields: b, IfRevision: tk.Revision})
				return err
			},
			Notify: func(ctx context.Context, actor string, nt store.NewTicket, mf domain.MessageFields) (domain.Ticket, error) {
				fields, err := json.Marshal(mf)
				if err != nil {
					return domain.Ticket{}, err
				}
				nt.Kind, nt.Fields = domain.KindMessage, fields
				m, err := store.Create(ctx, st, actor, nt)
				if err == nil {
					h.notified = append(h.notified, m)
				}
				return m, err
			},
			Counted:     scaleplan.Counted,
			Draining:    func() bool { return false },
			Wake:        func(string) {},
			Watched:     func(id string) bool { return h.watched[id] },
			IsReadOnly:  func(id string) bool { return h.readOnly[id] },
			SetReadOnly: func(id string, ro bool) { h.readOnly[id] = ro },
		},
		Reports: service.Reports{
			BlockedLabel: triggers.BlockedLabel,
			Current: func(_ context.Context, sc rpc.Whoami, id string) (string, error) {
				if id != "" {
					return id, nil
				}
				if cl, ok := h.claims[sc.Session]; ok {
					return cl.TicketID, nil
				}
				return "", domain.ErrNotFound
			},
			HeldClaim: func(_ context.Context, sc rpc.Whoami, id string) (store.Claim, error) {
				if cl, ok := h.claims[sc.Session]; ok && cl.TicketID == id {
					return cl, nil
				}
				return store.Claim{}, rpc.ErrForbidden
			},
			RecordAnswer:       func(context.Context, domain.Ticket, string, string, string) {},
			Unblock:            func(context.Context, domain.Ticket) {},
			WakeQuestionClosed: func(domain.Ticket) {},
		},
		Issues: service.Issues{
			RefNumber: func(v any) int {
				if f, ok := v.(float64); ok {
					return int(f)
				}
				return 0
			},
			GitHubWrite: func(_ context.Context, _ string, ch attention.IssueChange) error {
				h.ghChanges = append(h.ghChanges, ch)
				return nil
			},
			IsNotFound: func(err error) bool { return errors.Is(err, domain.ErrNotFound) },
			ApproveLinear: func(_ context.Context, key, _ string) error {
				h.linApprove = append(h.linApprove, key)
				return nil
			},
			RejectLinear: func(_ context.Context, key, _ string) error {
				h.linReject = append(h.linReject, key)
				return nil
			},
			LinearIntakeState: func(string) string { return "Todo" },
			CountClose:        func(context.Context, domain.Ticket) {},
			WakeWaits:         func() {},
		},
	}
	return h
}

func TestReportQuestionAnswer(t *testing.T) {
	t.Parallel()
	h := newConvHarness(t)
	ctx := t.Context()
	run := storetest.CreateRun(t, h.st, "work", "w1", nil)
	step := storetest.CreateTicket(t, h.st, store.NewTicket{
		Kind: domain.KindStep, Title: "do", Pool: "dev", ParentID: run.ID,
		Fields: json.RawMessage(`{"run":"` + run.ID + `","step":"do"}`),
		Meta:   json.RawMessage(`{"github":{"repo":"acme/widget","issue":1}}`),
	})
	sess := storetest.CreateSession(t, h.st, "dev")
	_, cl := storetest.Claim(t, h.st, step.ID, sess.ID)
	h.claims[sess.ID] = cl
	sc := rpc.Whoami{Actor: sess.ID, Session: sess.ID, Project: "js", Pool: "dev"}
	admin := rpc.Whoami{Admin: true, Actor: "admin"}

	_, err := h.svc.Report(ctx, sc, rpc.ReportParams{State: "stuck"})
	require.ErrorIs(t, err, domain.ErrInvalid)

	// blocked labels the ticket and preserves existing pack meta.
	_, err = h.svc.Report(ctx, sc, rpc.ReportParams{State: rpc.ReportBlocked, Note: "needs #12"})
	require.NoError(t, err)
	got := storetest.Get(t, h.st, step.ID)
	assert.Contains(t, got.Labels, triggers.BlockedLabel)
	rm, ok := conversation.ReportOf(got)
	require.True(t, ok)
	assert.Equal(t, "needs #12", rm.Note)
	assert.Contains(t, string(got.Meta), `"github"`)

	// waiting with a question files a needs-human question and clears blocked.
	out, err := h.svc.Report(ctx, sc, rpc.ReportParams{State: rpc.ReportWaiting, Note: "base?", Question: "Which base branch?"})
	require.NoError(t, err)
	q := out.(rpc.ReportResult).Question
	require.NotNil(t, q)
	assert.Equal(t, domain.KindMessage, q.Kind)
	assert.Contains(t, q.Labels, triggers.NeedsHumanLabel)
	qm, ok := question.Of(*q)
	require.True(t, ok)
	assert.Equal(t, step.ID, qm.Ticket)
	assert.Equal(t, sess.ID, qm.Session)
	assert.Contains(t, qm.Context, "- Ticket: "+step.ID)
	assert.Contains(t, qm.Context, "report blocked: needs #12")
	assert.NotContains(t, storetest.Get(t, h.st, step.ID).Labels, triggers.BlockedLabel)
	assert.Empty(t, h.notified)

	// Sessions cannot answer without grant; admin answers, notifies session, updates report, closes question.
	_, err = h.svc.AnswerQuestion(ctx, sc, rpc.AnswerParams{ID: q.ID, Text: "main"})
	require.ErrorIs(t, err, rpc.ErrForbidden)
	ans, err := h.svc.AnswerQuestion(ctx, admin, rpc.AnswerParams{ID: q.ID, Text: "use main", From: "@op"})
	require.NoError(t, err)
	ar := ans.(rpc.AnswerResult)
	assert.Equal(t, question.Resolution, ar.Question.Resolution)
	require.NotNil(t, ar.Message)
	mf, err := domain.DecodeFields[domain.MessageFields](*ar.Message)
	require.NoError(t, err)
	assert.Equal(t, domain.MessageFields{To: sess.ID, From: "@op"}, mf)
	assert.Equal(t, "use main", ar.Message.Body)
	require.Len(t, h.notified, 1)
	rm, _ = conversation.ReportOf(storetest.Get(t, h.st, step.ID))
	assert.Equal(t, rpc.ReportProgress, rm.State)
	cs := storetest.Comments(t, h.st, step.ID)
	assert.Contains(t, cs[len(cs)-1].Body, "use main")
	_, err = h.svc.AnswerQuestion(ctx, admin, rpc.AnswerParams{ID: q.ID, Text: "again"})
	require.ErrorIs(t, err, domain.ErrInvalid)

	// Invalid question/options/until/wait combinations fail validation and leave no question behind.
	six := make([]domain.QuestionOption, 6)
	for i := range six {
		six[i].Title = "o"
	}
	until := h.clk.Now().Add(2 * time.Hour)
	beforeMsgs, err := h.st.List(ctx, store.Filter{Kind: domain.KindMessage})
	require.NoError(t, err)
	for _, bad := range []rpc.ReportParams{
		{State: rpc.ReportWaiting, Context: "a\nb"},
		{State: rpc.ReportWaiting, Options: []domain.QuestionOption{{Title: "a"}}},
		{State: rpc.ReportWaiting, Question: "q", Options: six},
		{State: rpc.ReportWaiting, Question: "q", Options: []domain.QuestionOption{{Title: " "}}},
		{State: rpc.ReportWaiting, Question: "q", Options: []domain.QuestionOption{{Title: "two\nlines"}}},
		{State: rpc.ReportReady, Until: &until},
		{State: rpc.ReportProgress, Note: "x", Wait: true},
		{State: rpc.ReportWaiting, Note: "x", Wait: true},
		{State: rpc.ReportWaiting, Note: "x", Wait: true, Question: "q?", Context: "a\nb", Until: &until},
	} {
		_, err = h.svc.Report(ctx, sc, bad)
		require.ErrorIs(t, err, domain.ErrInvalid, "%+v", bad)
	}
	afterMsgs, err := h.st.List(ctx, store.Filter{Kind: domain.KindMessage})
	require.NoError(t, err)
	assert.Len(t, afterMsgs, len(beforeMsgs), "refused reports leave no question behind")

	// waiting --until releases the ticket deferred.
	_, err = h.svc.Report(ctx, sc, rpc.ReportParams{State: rpc.ReportWaiting, Note: "CI", Until: &until})
	require.NoError(t, err)
	got = storetest.Get(t, h.st, step.ID)
	assert.Equal(t, domain.StatusOpen, got.Status)
	assert.True(t, got.DeferUntil.Equal(until))
}

func TestDecisionResolveAndGrants(t *testing.T) {
	t.Parallel()
	seedProposal := func(h *convHarness) (domain.Ticket, domain.Ticket, domain.Ticket) {
		d := storetest.CreateTicket(t, h.st, store.NewTicket{
			Title: "Proposed target: v0.5.0 (#56)", Pool: "dev",
			Labels: []string{attention.ProposedLabel},
			Meta:   json.RawMessage(`{"github":{"repo":"acme/app","issue":56}}`),
		})
		parked := storetest.CreateTicket(t, h.st, store.NewTicket{
			Title: "Plan: waiting on approval of acme/app#56", Pool: "dev", DeferUntil: h.clk.Now().Add(24 * time.Hour),
		})
		other := storetest.CreateTicket(t, h.st, store.NewTicket{
			Title: "Unrelated #560", Pool: "dev", DeferUntil: h.clk.Now().Add(24 * time.Hour),
		})
		return d, parked, other
	}

	for _, tc := range []struct {
		action     string
		resolution string
		wantGH     int
	}{
		{rpc.DecisionApprove, "approved", 3},
		{rpc.DecisionReject, "rejected", 2},
		{rpc.DecisionDismiss, "dismissed", 0},
	} {
		t.Run(tc.action, func(t *testing.T) {
			t.Parallel()
			h := newConvHarness(t)
			ctx := t.Context()
			d, parked, other := seedProposal(h)
			out, err := h.svc.DecisionResolve(ctx, rpc.Whoami{Admin: true, Actor: "desk:alice"}, rpc.DecisionResolveParams{ID: d.ID, Action: tc.action, Note: "go"})
			require.NoError(t, err)
			res := out.(rpc.DecisionResolveResult)
			assert.Equal(t, tc.resolution, res.Ticket.Resolution)
			assert.Equal(t, []string{parked.ID}, res.Undeferred)
			assert.Len(t, h.ghChanges, tc.wantGH)
			assert.True(t, storetest.Get(t, h.st, parked.ID).DeferUntil.IsZero())
			assert.True(t, storetest.Get(t, h.st, other.ID).DeferUntil.After(h.clk.Now()), "#560 is not #56")

			// Second resolve fails with ErrClosed.
			_, err = h.svc.DecisionResolve(ctx, rpc.Whoami{Admin: true, Actor: "x"}, rpc.DecisionResolveParams{ID: d.ID, Action: tc.action})
			require.ErrorIs(t, err, domain.ErrClosed)
		})
	}

	t.Run("grants and project scope", func(t *testing.T) {
		t.Parallel()
		h := newConvHarness(t)
		ctx := t.Context()
		d, parked, _ := seedProposal(h)
		sc := rpc.Whoami{Actor: "js-s1", Session: "js-s1", Project: "js", Pool: "dev"}
		_, err := h.svc.DecisionResolve(ctx, sc, rpc.DecisionResolveParams{ID: d.ID, Action: rpc.DecisionDismiss})
		require.ErrorIs(t, err, rpc.ErrForbidden)
		_, err = h.svc.TicketUndefer(ctx, sc, rpc.IDParams{ID: parked.ID})
		require.ErrorIs(t, err, rpc.ErrForbidden)

		h.cfg.Pools["dev"] = config.Pool{Admin: []string{service.GrantTicketUndefer, service.GrantDecisionResolve}}
		out, err := h.svc.TicketUndefer(ctx, sc, rpc.IDParams{ID: parked.ID})
		require.NoError(t, err)
		assert.True(t, out.(domain.Ticket).DeferUntil.IsZero())
		_, err = h.svc.TicketUndefer(ctx, rpc.Whoami{Actor: "x", Session: "x", Project: "other", Pool: "dev"}, rpc.IDParams{ID: parked.ID})
		require.ErrorIs(t, err, rpc.ErrForbidden)
		_, err = h.svc.DecisionResolve(ctx, sc, rpc.DecisionResolveParams{ID: d.ID, Action: rpc.DecisionDismiss})
		require.NoError(t, err)
	})
}

func TestRedactEvent(t *testing.T) {
	t.Parallel()
	const tok = "ghp_" + "Zx9Qw3Er5Ty7Ui9Op1As3Df5Gh7Jk9Lz1Xc3V"
	red := redact.New([]string{"MY_API_TOKEN=env-secret-value-1234"})
	ev := rpc.SessionEvent{
		Text: "out " + tok, Context: "env-secret-value-1234", Error: tok,
		Tool: &rpc.ToolSummary{ID: "t1", Title: "curl -H " + tok, Status: "completed"},
	}
	service.RedactEvent(red, &ev)
	b, _ := json.Marshal(ev)
	assert.NotContains(t, string(b), tok)
	assert.NotContains(t, string(b), "env-secret-value-1234")
	assert.Contains(t, ev.Text, redact.Mask)
	assert.Equal(t, "t1", ev.Tool.ID)
}

// TestSuspendedSessionsTakeNoSlot (JOB-189): a suspended or parked session
// does not count against the pool's human slot or counted sessions.
func TestSuspendedSessionsTakeNoSlot(t *testing.T) {
	t.Parallel()
	h := newConvHarness(t)
	h.svc.Sessions.Counted = scaleplan.Counted
	h.cfg.Pools["dev"] = config.Pool{MaxSessions: 1}
	ctx := t.Context()

	mk := func(f domain.SessionFields) domain.Ticket {
		f.Agent = "fake"
		b, err := json.Marshal(f)
		require.NoError(t, err)
		return storetest.CreateTicket(t, h.st, store.NewTicket{Kind: domain.KindSession, Title: "s", Pool: "dev", Fields: b})
	}
	s1 := mk(domain.SessionFields{})
	mk(domain.SessionFields{})
	require.Error(t, h.svc.HumanSlot(ctx, h.cfg, "dev"), "two live sessions fill max_sessions + 1")

	update := func(f domain.SessionFields) {
		f.Agent = "fake"
		b, err := json.Marshal(f)
		require.NoError(t, err)
		_, err = h.st.Update(ctx, "test", s1.ID, store.Update{Fields: b})
		require.NoError(t, err)
	}
	update(domain.SessionFields{Suspended: true})
	require.NoError(t, h.svc.HumanSlot(ctx, h.cfg, "dev"), "a suspended chat takes no slot")
	update(domain.SessionFields{Suspended: true, Parked: "t-1"})
	require.NoError(t, h.svc.HumanSlot(ctx, h.cfg, "dev"), "nor does a parked session")

	open, err := h.st.List(ctx, store.Filter{Kind: domain.KindSession, Status: domain.StatusOpen, Pool: "dev"})
	require.NoError(t, err)
	assert.Equal(t, 1, scaleplan.Counted(open))
}
