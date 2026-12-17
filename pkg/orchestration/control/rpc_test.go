package control_test

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control/controltest"
	packpkg "github.com/gfx-labs/jobshop/pkg/pack"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/cli"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// TestRecall: a comment added through the controller is found by the next
// recall call, and sessions only see their own project.
func TestRecall(t *testing.T) {
	t.Parallel()
	root := newConfig().defaultProject("js").projects("js", "other").root(t)
	c := controltest.StartWith(t, root)
	admin := c.Admin
	ctx := t.Context()
	var a, b domain.Ticket
	require.NoError(t, admin.Call(ctx, rpc.MethodTicketCreate, rpc.CreateParams{Project: "js", Title: "a", Pool: "dev"}, &a))
	require.NoError(t, admin.Call(ctx, rpc.MethodTicketCreate, rpc.CreateParams{Project: "other", Title: "b", Pool: "dev"}, &b))
	require.NoError(t, admin.Call(ctx, rpc.MethodCommentAdd, rpc.CommentParams{ID: a.ID, Body: "vendorHash mismatch fixed by fakeHash"}, nil))
	require.NoError(t, admin.Call(ctx, rpc.MethodCommentAdd, rpc.CommentParams{ID: b.ID, Body: "vendorHash mismatch elsewhere"}, nil))
	// Learnings have their own index (#579); recall merges them in.
	require.NoError(t, admin.Call(ctx, rpc.MethodLearnAdd, rpc.LearnParams{Kind: domain.LearningWorkaround, Summary: "vendorHash mismatch in other", Ticket: b.ID}, nil))
	require.NoError(t, admin.Call(ctx, rpc.MethodLearnAdd, rpc.LearnParams{Kind: domain.LearningWorkaround, Summary: "vendorHash: paste the got value"}, nil))

	var hits []store.RecallHit
	require.NoError(t, admin.Call(ctx, rpc.MethodRecall, rpc.RecallParams{Query: "vendorHash mismatch"}, &hits))
	assert.Len(t, hits, 3, "admin with no project searches everything; all words match first")
	require.NoError(t, admin.Call(ctx, rpc.MethodRecall, rpc.RecallParams{Query: "vendorHash", Kind: store.RecallLearning}, &hits))
	assert.Len(t, hits, 2)

	sess := newSession(t, admin, rpc.SessionNewParams{Agent: "jcode", Pool: "dev", Project: "js"})
	s := c.Dial(sess.Socket)
	require.NoError(t, s.Call(ctx, rpc.MethodRecall, rpc.RecallParams{Query: "vendorHash"}, &hits))
	require.Len(t, hits, 2, "own comment and the global learning")
	assert.Equal(t, a.ID, hits[0].TicketID)
	assert.Equal(t, store.RecallComment, hits[0].Kind)
	assert.Equal(t, store.RecallLearning, hits[1].Kind)
	assert.ErrorIs(t, s.Call(ctx, rpc.MethodRecall, rpc.RecallParams{Query: "x", Project: "other"}, nil), rpc.ErrForbidden)
}

type eventLog struct {
	mu  sync.Mutex
	evs []rpc.Event
}

func (l *eventLog) add(ev rpc.Event) { l.mu.Lock(); l.evs = append(l.evs, ev); l.mu.Unlock() }

func (l *eventLog) get() []rpc.Event {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]rpc.Event(nil), l.evs...)
}

// has reports whether an event with kind, op and id arrived.
func (l *eventLog) has(kind, op, id string) bool {
	for _, ev := range l.get() {
		if ev.Kind == kind && ev.Op == op && ev.ID == id {
			return true
		}
	}
	return false
}

func subscribe(ctx context.Context, t *testing.T, c *controltest.Controller, sock string, p rpc.EventsSubscribeParams) (*eventLog, <-chan rpc.EventsSubscribeResult) {
	t.Helper()
	cl := c.Dial(sock)
	l := &eventLog{}
	ready := make(chan struct{})
	var once sync.Once
	done := make(chan rpc.EventsSubscribeResult, 1)
	go func() {
		res, _ := cl.Events(ctx, p, func(ev rpc.Event) {
			if ev.Kind == rpc.EventKindReady {
				once.Do(func() { close(ready) })
				return
			}
			l.add(ev)
		})
		done <- res
	}()
	select {
	case <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("no ready event")
	}
	return l, done
}

func TestEventsSubscribe(t *testing.T) {
	t.Parallel()
	root := newConfig().defaultProject("js").root(t)
	c := controltest.StartWith(t, root)
	admin := c.Admin
	ctx := t.Context()

	all, _ := subscribe(ctx, t, c, root.AdminSocket(), rpc.EventsSubscribeParams{})
	labeled, _ := subscribe(ctx, t, c, root.AdminSocket(), rpc.EventsSubscribeParams{Labels: []string{"needs-human"}})
	sessions, _ := subscribe(ctx, t, c, root.AdminSocket(), rpc.EventsSubscribeParams{Kinds: []string{rpc.EventKindSession}})

	var a, b domain.Ticket
	require.NoError(t, admin.Call(ctx, rpc.MethodTicketCreate, rpc.CreateParams{Title: "a", Pool: "dev"}, &a))
	require.NoError(t, admin.Call(ctx, rpc.MethodTicketCreate, rpc.CreateParams{Title: "b"}, &b))
	require.NoError(t, admin.Call(ctx, rpc.MethodLabelAdd, rpc.LabelParams{ID: a.ID, Label: "needs-human"}, nil))
	require.NoError(t, admin.Call(ctx, rpc.MethodCommentAdd, rpc.CommentParams{ID: a.ID, Body: "hi"}, nil))
	require.NoError(t, admin.Call(ctx, rpc.MethodClaim, rpc.ClaimParams{ID: a.ID, Holder: "h"}, nil))
	require.NoError(t, admin.Call(ctx, rpc.MethodRelease, rpc.ReleaseParams{ID: a.ID}, nil))
	require.NoError(t, admin.Call(ctx, rpc.MethodLabelRemove, rpc.LabelParams{ID: a.ID, Label: "needs-human"}, nil))
	require.NoError(t, admin.Call(ctx, rpc.MethodTicketClose, rpc.CloseParams{ID: a.ID}, nil))
	sess := newSession(t, admin, rpc.SessionNewParams{Agent: "jcode", Pool: "dev"})
	require.NoError(t, admin.Call(ctx, rpc.MethodTicketClose, rpc.CloseParams{ID: sess.Ticket.ID}, nil))

	for _, op := range []string{"create", "label_add", "comment", "claim", "release", "label_remove", "close"} {
		require.Eventually(t, func() bool { return all.has(rpc.EventKindTicket, op, a.ID) }, controltest.DialWait, 10*time.Millisecond, op)
	}
	require.Eventually(t, func() bool { return all.has(rpc.EventKindSession, rpc.OpSessionStop, sess.Ticket.ID) }, controltest.DialWait, 10*time.Millisecond)
	assert.True(t, all.has(rpc.EventKindSession, rpc.OpSessionStart, sess.Ticket.ID))
	evs := all.get()
	var lastSeq int64
	for _, ev := range evs {
		if ev.Seq == 0 {
			continue // Transient state notifications have no replay cursor.
		}
		assert.Greater(t, ev.Seq, lastSeq, "in seq order")
		lastSeq = ev.Seq
	}

	// Label filter: label_add and label_remove name the label; other
	// events of a only match while it still had the label.
	require.Eventually(t, func() bool { return labeled.has(rpc.EventKindTicket, "label_remove", a.ID) }, controltest.DialWait, 10*time.Millisecond)
	for _, ev := range labeled.get() {
		assert.NotEqual(t, b.ID, ev.ID, "b never had the label")
	}
	assert.True(t, labeled.has(rpc.EventKindTicket, "label_add", a.ID))
	// Kind filter.
	require.Eventually(t, func() bool { return sessions.has(rpc.EventKindSession, rpc.OpSessionStop, sess.Ticket.ID) }, controltest.DialWait, 10*time.Millisecond)
	for _, ev := range sessions.get() {
		assert.Equal(t, rpc.EventKindSession, ev.Kind)
	}

	// Replay: a subscriber from a's create seq sees everything after it,
	// without any new write.
	var first int64
	for _, ev := range evs {
		if ev.ID == a.ID && ev.Op == "create" {
			first = ev.Seq
		}
	}
	require.NotZero(t, first)
	replay, _ := subscribe(ctx, t, c, root.AdminSocket(), rpc.EventsSubscribeParams{SinceSeq: first})
	got := replay.get()
	require.NotEmpty(t, got)
	assert.Equal(t, b.ID, got[0].ID, "replay starts after since_seq")
	assert.True(t, replay.has(rpc.EventKindTicket, "close", a.ID))
	assert.True(t, replay.has(rpc.EventKindSession, rpc.OpSessionStop, sess.Ticket.ID))

	// Session sockets cannot subscribe.
	s2 := newSession(t, admin, rpc.SessionNewParams{Agent: "jcode", Pool: "dev"})
	_, err := c.Dial(s2.Socket).Events(ctx, rpc.EventsSubscribeParams{}, func(rpc.Event) {})
	assert.ErrorIs(t, err, rpc.ErrForbidden)
}

// guideBlocks returns the fenced blocks of the "A minimal pack" section of
// docs/packs.md, in order: module, child pack, prompt, root pack and commands.
func guideBlocks(t *testing.T) []string {
	t.Helper()
	b, err := os.ReadFile("../../../docs/packs.md")
	require.NoError(t, err)
	_, sec, ok := strings.Cut(string(b), "\n## A minimal pack\n")
	require.True(t, ok, "docs/packs.md has no minimal pack section")
	sec, _, _ = strings.Cut(sec, "\n## ")
	var blocks []string
	var cur []string
	in := false
	for line := range strings.SplitSeq(sec, "\n") {
		switch {
		case !in && strings.HasPrefix(line, "```"):
			in, cur = true, nil
		case in && line == "```":
			in = false
			blocks = append(blocks, strings.Join(cur, "\n")+"\n")
		case in:
			cur = append(cur, line)
		}
	}
	require.Len(t, blocks, 6, "module, child pack, work.md, root pack, serve, try-it")
	return blocks
}

// TestNewUserPath follows docs/packs.md for a new user (#494): init a
// root, write the guide's packs and jobshop.yaml, serve, start the
// guide's run, and wait for it to finish done. The pack and config come
// from the doc, so a guide that drifts from the code fails here. Only the
// agent command (the fake agent) and the checkout (a temp repo) differ.
func TestNewUserPath(t *testing.T) {
	t.Parallel()
	root := config.Root{Dir: controltest.ShortDir(t)}
	blocks := guideBlocks(t)

	// 1. jobshop init.
	require.Equal(t, 0, cli.Main([]string{"init", root.Dir}, nil))
	require.NoError(t, os.MkdirAll(filepath.Join(root.Dir, "cue.mod"), 0o700))
	testutil.WriteText(t, filepath.Join(root.Dir, "cue.mod", "module.cue"), blocks[0])

	// 2. The guide's pack in <root>/packs/main.
	pack := filepath.Join(root.Dir, "packs", "main")
	require.NoError(t, os.MkdirAll(filepath.Join(pack, "prompts"), 0o700))
	testutil.WriteText(t, filepath.Join(pack, packpkg.FileName), blocks[1])
	testutil.WriteText(t, filepath.Join(pack, "prompts", "work.md"), blocks[2])

	// The guide's pool works a checkout at origin/main.
	repo := filepath.Join(root.Dir, "widget")
	for _, args := range [][]string{
		{"init", "-q", "-b", "main", repo},
		{"-C", repo, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "--allow-empty", "-m", "init"},
		{"-C", repo, "update-ref", "refs/remotes/origin/main", "HEAD"},
	} {
		out, err := exec.Command("git", args...).CombinedOutput()
		require.NoError(t, err, string(out))
	}

	// The guide's root pack, with the agent and checkout swapped.
	packConfig := strings.NewReplacer(
		`command: "jcode"`, fmt.Sprintf("command: %q", os.Args[0]),
		`args: ["acp"]`, `args: ["fake-agent"]`,
		`checkout: "/srv/widget"`, fmt.Sprintf("checkout: %q", repo),
	).Replace(blocks[3])
	testutil.WriteText(t, filepath.Join(root.Dir, packpkg.FileName), packConfig)
	_, err := config.LoadFile(root.Config())
	require.NoError(t, err, "the guide's config loads")

	// 3. jobshop serve, with in-process hosts and the fake agent.
	c := startPool(t, root)
	ctx := t.Context()
	runs, _ := subscribe(ctx, t, c, root.AdminSocket(), rpc.EventsSubscribeParams{Kinds: []string{rpc.EventKindRun}})

	// 4. The guide's `jobshop run start` line, through the CLI.
	var line string
	for l := range strings.SplitSeq(blocks[5], "\n") {
		if strings.HasPrefix(l, "jobshop run start ") {
			line = l
		}
	}
	require.NotEmpty(t, line, "guide has a run start line")
	args := []string{"--root", root.Dir, "--socket", root.AdminSocket()}
	args = append(args, shellWords(t, strings.TrimPrefix(line, "jobshop "))...)
	require.Equal(t, 0, cli.Main(args, nil), "jobshop %s", line)

	// The same start with the same key returns the run it made.
	var p rpc.RunStartParams
	p.Vars = map[string]string{}
	for i := 0; i < len(args); i++ {
		switch {
		case args[i] == "start" && i+1 < len(args):
			p.Workflow = args[i+1]
		case args[i] == "--var" && i+1 < len(args):
			k, v, _ := strings.Cut(args[i+1], "=")
			p.Vars[k] = v
		case args[i] == "--key" && i+1 < len(args):
			p.Key = args[i+1]
		}
	}
	r := startRun(t, c.Admin, p)
	require.True(t, r.Existing)
	require.Len(t, r.Steps, 2)

	// 5. The run finishes done: wait for its close event.
	done := func() bool {
		for _, ev := range runs.get() {
			if ev.ID == r.Run.ID && ev.Status == domain.StatusClosed {
				return true
			}
		}
		return false
	}
	c.PassEventually(done, "the guide's run did not finish")
	got := showRun(t, c.Admin, r.Run.ID)
	require.Equal(t, "done", got.Run.Resolution)
	for _, s := range got.Steps {
		require.Equal(t, domain.StatusClosed, s.Status, s.Title)
	}
}

// shellWords splits a command line on spaces, honoring double quotes.
func shellWords(t *testing.T, s string) []string {
	t.Helper()
	var out []string
	var cur strings.Builder
	quoted, has := false, false
	for _, c := range s {
		switch {
		case c == '"':
			quoted, has = !quoted, true
		case c == ' ' && !quoted:
			if has {
				out = append(out, cur.String())
				cur.Reset()
				has = false
			}
		default:
			cur.WriteRune(c)
			has = true
		}
	}
	require.False(t, quoted, "unbalanced quotes in %q", s)
	if has {
		out = append(out, cur.String())
	}
	return out
}
