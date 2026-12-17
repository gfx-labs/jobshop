package control_test

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control/controltest"
	packpkg "github.com/gfx-labs/jobshop/pkg/pack"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// accessRoot has desk.access roles and one workflow whose step prompt
// names its requester.
func accessRoot(t *testing.T) *controltest.Controller {
	t.Helper()
	t.Parallel()
	root := newConfig().pack("pack.cue").idlePool("dev", "").with(`
desk:
  access:
    users: {op@x: operator, boss@x: admin}
`).root(t)
	testutil.WriteText(t, filepath.Join(root.Dir, packpkg.FileName), `packs: pk: {
	path:   "."
	prefix: ""
	workflows: ask: steps: [{id: "do", pool: "dev", title: "Do", prompt: "For {{.requested_by}}"}]
}
`)
	return controltest.StartWith(t, root)
}

// TestDeskRoles: desk.access decides what a Desk user may call; callers
// without a Desk actor keep the admin socket's full access.
func TestDeskRoles(t *testing.T) {
	admin := accessRoot(t).Admin
	ctx := t.Context()
	call := func(user, method string, params any) error {
		return admin.Call(rpc.WithActor(ctx, rpc.DeskActorPrefix+user), method, params, nil)
	}

	var who rpc.Whoami
	require.NoError(t, admin.Call(rpc.WithActor(ctx, "desk:someone@x"), rpc.MethodWhoami, struct{}{}, &who))
	assert.Equal(t, config.RoleViewer, who.Role, "unlisted users get the default, viewer")

	require.NoError(t, call("someone@x", rpc.MethodTicketList, rpc.ListParams{}))
	require.ErrorIs(t, call("someone@x", rpc.MethodRunStart, rpc.RunStartParams{Workflow: "ask"}), rpc.ErrForbidden)
	require.ErrorIs(t, call("someone@x", rpc.MethodTicketCreate, rpc.CreateParams{Title: "t"}), rpc.ErrForbidden)

	require.NoError(t, call("op@x", rpc.MethodRunStart, rpc.RunStartParams{Workflow: "ask"}))
	require.ErrorIs(t, call("op@x", rpc.MethodReload, struct{}{}), rpc.ErrForbidden)

	require.NoError(t, call("boss@x", rpc.MethodReload, struct{}{}))
	require.NoError(t, admin.Call(ctx, rpc.MethodReload, struct{}{}, nil), "no Desk actor: admin socket access")
}

// TestRunRequester: a run records who it is for on itself and its steps,
// a step's prompt names them, and a session's runs inherit them.
func TestRunRequester(t *testing.T) {
	c := accessRoot(t)
	admin := c.Admin
	ctx := t.Context()

	var r rpc.RunResult
	require.NoError(t, admin.Call(rpc.WithActor(ctx, "desk:op@x"), rpc.MethodRunStart, rpc.RunStartParams{Workflow: "ask", Key: "a"}, &r))
	assert.Equal(t, "op@x", domain.RequesterOf(r.Run.Meta))
	require.Len(t, r.Steps, 1)
	assert.Equal(t, "op@x", domain.RequesterOf(r.Steps[0].Meta))
	assert.Equal(t, "For op@x", r.Steps[0].Body)

	err := admin.Call(rpc.WithActor(ctx, "desk:op@x"), rpc.MethodRunStart, rpc.RunStartParams{Workflow: "ask", Key: "b", RequestedBy: "boss@x"}, nil)
	require.ErrorIs(t, err, rpc.ErrForbidden, "a Desk user cannot start a run for someone else")

	var cli rpc.RunResult
	require.NoError(t, admin.Call(ctx, rpc.MethodRunStart, rpc.RunStartParams{Workflow: "ask", Key: "c", RequestedBy: "carol@x"}, &cli))
	assert.Equal(t, "carol@x", domain.RequesterOf(cli.Run.Meta))

	var mine []domain.Ticket
	require.NoError(t, admin.Call(ctx, rpc.MethodRunList, rpc.RunListParams{RequestedBy: "carol@x"}, &mine))
	require.Len(t, mine, 1)
	assert.Equal(t, cli.Run.ID, mine[0].ID)

	sess := newSession(t, admin, rpc.SessionNewParams{Agent: "fake", Pool: "dev"})
	s := c.Dial(sess.Socket)
	require.NoError(t, s.Call(ctx, rpc.MethodClaim, rpc.ClaimParams{ID: r.Steps[0].ID}, nil))
	var prompt rpc.SessionPromptResult
	require.NoError(t, admin.Call(ctx, rpc.MethodSessionPrompt, rpc.SessionPromptParams{ID: sess.Ticket.ID}, &prompt))
	assert.Contains(t, prompt.Text, "Requested-by: op@x")

	var follow rpc.RunResult
	require.NoError(t, s.Call(ctx, rpc.MethodRunStart, rpc.RunStartParams{Workflow: "ask", Key: "d"}, &follow))
	assert.Equal(t, "op@x", domain.RequesterOf(follow.Run.Meta), "a session's run inherits its ticket's requester")
}
