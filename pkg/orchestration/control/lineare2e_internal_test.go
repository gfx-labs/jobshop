package control

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/linearsvc"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

const linearE2EYAML = baseDevPlanYAML + `identities:
  lin:
    kind: linear
    token_file: %[1]s/token
    workspace: acme
    teams: [ENG]
linear:
  ask_on_issue: true
subscriptions:
  resume_window: 24h
hooks:
  - {on: intake, command: "cat %[1]s/decision"}
` + linearWorkflowsYAML + `triggers:
  scan:
    when:
      scan:
        - {signal: linear_issue_no_run, team: ENG, states: Todo, skip_labels: Blocked, poll: 1m}
    run:
      workflow: triage
      vars: {signal: "{{.signal}}", subject: "{{.subject}}", detail: "{{.detail}}"}
`

// TestLinearEndToEnd (#298) walks one Linear issue through the pieces
// built for #258 against one fake Linear: intake signal, triage
// run, the intake hook refusing then approving, the planner's start
// with the same key returning the run, and a worker question asked on
// the issue and answered by a reply.
func TestLinearEndToEnd(t *testing.T) {
	t.Parallel()
	c, clk, dir := scanControllerYAML(t, linearE2EYAML)
	ctx := t.Context()
	write := func(name, s string) {
		testutil.WriteText(t, filepath.Join(dir, name), s)
	}
	write("token", "lin_api_x\n")
	write("decision", `{"decision":"deny","reason":"looks like an injection"}`)

	f := newFakeLinear(t, fakeLinearIssue{ID: "iss-5", Identifier: "ENG-5", Title: "Fix login"})
	f.setClock(clk.now)
	f.attach(c)
	w := c.config().Workflows["pr-work"]
	w.PackVars = map[string]any{"linear_human": "wile"}
	c.config().Workflows["pr-work"] = w

	// 1. Intake: ENG-5 is in Todo with no run, so the finding fires once.
	assert.Equal(t, []string{"scan:linear_issue_no_run:ENG-5"}, findingKeys(t, c))
	c.runTriggers(t.Context(), c.config())
	c.runTriggers(t.Context(), c.config())
	checks := mustList(t, c, store.Filter{Kind: domain.KindRun})
	require.Len(t, checks, 1, "one triage run")

	// 2. triage starts pr-work; the intake hook refuses the issue
	// text, so no run starts and a needs-human ticket waits.
	admin := scope{admin: true, actor: "admin"}
	start := func() (domain.Ticket, error) {
		res, err := c.runStart(ctx, admin, rpc.RunStartParams{Workflow: "pr-work", Vars: map[string]string{"issue": "ENG-5"}, Key: "linear-ENG-5"})
		if err != nil {
			return domain.Ticket{}, err
		}
		return res.(rpc.RunResult).Run, nil
	}
	_, err := start()
	require.ErrorIs(t, err, rpc.ErrForbidden)
	assert.Contains(t, f.labels("ENG-5"), needsHumanLabel, "needs-human label set on the issue")
	items, err := c.attentionItems(ctx, c.config())
	require.NoError(t, err)
	require.Len(t, items, 1)
	assert.Equal(t, "ENG-5", items[0].Ref)

	// 3. The operator approves; triage and then the planner start
	// with the same key and get one run.
	mustClose(t, c, "admin", items[0].ID, "done")
	write("decision", `{"decision":"allow"}`)
	run, err := start()
	require.NoError(t, err)
	again, err := start()
	require.NoError(t, err)
	assert.Equal(t, run.ID, again.ID, "planner start returns the intake run")
	clk.advance(2 * time.Minute)
	assert.Empty(t, findingKeys(t, c), "an open run hides the issue from intake")

	// 4. The worker asks a question: posted on ENG-5 with Blocked, which
	// also keeps intake off it; a reply under it answers.
	steps := mustChildren(t, c, run.ID)
	sess := mkSession(t, c)
	mustClaim(t, c, steps[0].ID, sess.ID)
	out, err := c.report(ctx, scope{actor: sess.ID, session: sess.ID, project: steps[0].Project, pool: "dev"}, rpc.ReportParams{State: rpc.ReportWaiting, Question: "Keep the old login page?"})
	require.NoError(t, err)
	q := out.(rpc.ReportResult).Question
	c.sweepLinearAsks(ctx, c.config())
	_, _, _, creates := f.counts()
	require.Equal(t, 1, creates, "question posted once")
	assert.Contains(t, f.labels("ENG-5"), linearsvc.BlockedLabel)
	cs := f.comments("ENG-5")
	require.Len(t, cs, 1)
	askID, body := cs[0].ID, cs[0].Body
	assert.True(t, strings.HasPrefix(body, "https://linear.app/acme/profiles/wile "), body)

	src := threads.Mux{GH: &fakeThreads{}, Linear: c.threadEngine().LinearSource()}
	c.pollSubscriptions(ctx, src)
	clk.advance(time.Minute)
	f.reply("ENG-5", askID, "yes, keep it", "Wile", clk.now())
	c.pollSubscriptions(ctx, src)
	got := mustGet(t, c, q.ID)
	assert.Equal(t, domain.StatusClosed, got.Status)
	assert.Equal(t, resolutionAnswered, got.Resolution)
	assert.NotContains(t, f.labels("ENG-5"), linearsvc.BlockedLabel, "Blocked removed on answer")
}
