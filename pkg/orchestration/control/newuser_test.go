package control_test

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	packpkg "github.com/gfx-labs/jobshop/pkg/pack"
	"github.com/gfx-labs/jobshop/pkg/transport/cli"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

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
	root, start := poolRoot(t, "1m")
	blocks := guideBlocks(t)

	// 1. jobshop init.
	require.NoError(t, os.Remove(root.Config()))
	require.Equal(t, 0, cli.Main([]string{"init", root.Dir}, nil))
	require.NoError(t, os.MkdirAll(filepath.Join(root.Dir, "cue.mod"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(root.Dir, "cue.mod", "module.cue"), []byte(blocks[0]), 0o600))

	// 2. The guide's pack in <root>/packs/main.
	pack := filepath.Join(root.Dir, "packs", "main")
	require.NoError(t, os.MkdirAll(filepath.Join(pack, "prompts"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(pack, packpkg.CUEFileName), []byte(blocks[1]), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(pack, "prompts", "work.md"), []byte(blocks[2]), 0o600))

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
	require.NoError(t, os.WriteFile(filepath.Join(root.Dir, packpkg.CUEFileName), []byte(packConfig), 0o600))
	_, err := config.LoadFile(root.Config())
	require.NoError(t, err, "the guide's config loads")

	// 3. jobshop serve, with in-process hosts and the fake agent.
	stop := start()
	defer stop()
	ctx := t.Context()
	admin := dial(t, root.AdminSocket())
	runs, _ := subscribe(ctx, t, root.AdminSocket(), rpc.EventsSubscribeParams{Kinds: []string{rpc.EventKindRun}})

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
	r := startRun(t, admin, p)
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
	passEventually(t, root.Dir, done, "the guide's run did not finish")
	got := showRun(t, admin, r.Run.ID)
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
