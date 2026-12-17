package control

import (
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/orchestration/eventstream"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

type watchResult struct {
	files []string
	err   error
}

// watchController is a finding controller whose config watches a pack, with
// its watcher running on the fake clock.
func watchController(t *testing.T) (*Controller, *scanClock, string, <-chan watchResult) {
	t.Helper()
	dir := t.TempDir()
	write := func(name, s string) {
		p := filepath.Join(dir, name)
		require.NoError(t, os.MkdirAll(filepath.Dir(p), 0o755))
		testutil.WriteText(t, p, s)
	}
	write("p/pack.cue", `package p
#Pack: {path: "p", prefix: "", pools: dev: {agent: "a", dir: "/w", max_sessions: 0, prompt_file: "prompt.md"}}
`)
	write("p/prompt.md", "one")
	write("q/pack.cue", `package q
#Pack: {path: "q", prefix: "", pools: qa: {agent: "a", dir: "/w", max_sessions: 0, prompt: "q"}}
`)
	c, clk, _ := scanControllerYAML(t, "projects:\n  js: {}\nagents:\n  a: {command: x}\n# %[1]s\n")
	// Its config is a placeholder: point it at ours and load that.
	write("jobshop.yaml", "pack: pack.cue\nreload: {watch: true, debounce: 2s}\n")
	write("cue.mod/module.cue", `module: "jobshop.test/watch@v0"
language: version: "v0.17.0"
`)
	write("pack.cue", `package watch
import ppack "jobshop.test/watch/p"
projects: js: {}
agents: a: command: "x"
packs: p: ppack.#Pack
`)
	c.root.Dir = dir
	c.metrics = testMetrics(t)
	require.NoError(t, c.reload())
	res := make(chan watchResult, 4)
	watcher := c.configWatch.Watch(c.log, c.clk(), c.config)
	c.wg.Go(func() {
		for files := range watcher.Changes(c.ctx) {
			err := c.reloadWith(c.ctx, "watch", files)
			watcher.Sync()
			res <- watchResult{files, err}
		}
	})
	t.Cleanup(c.wg.Wait)
	return c, clk, dir, res
}

// fireDebounce moves the fake clock past the debounce until the watcher
// reloads. One write can send several events, each restarting the
// debounce, so one advance may not be enough.
func fireDebounce(t *testing.T, clk *scanClock, res <-chan watchResult) watchResult {
	t.Helper()
	for range 50 {
		require.True(t, clk.WaitFor(1, t.Context().Done()))
		clk.advance(2 * time.Second)
		// Either the watcher reloads, or a later event re-armed the
		// debounce and the loop advances again.
		stop, rearmed := make(chan struct{}), make(chan struct{})
		go func() {
			if clk.WaitFor(1, stop) {
				close(rearmed)
			}
		}()
		select {
		case r := <-res:
			close(stop)
			return r
		case <-rearmed:
		}
	}
	t.Fatal("no watch reload")
	return watchResult{}
}

func prompt(c *Controller) string { return c.config().Pools["dev"].Prompt }

func TestConfigWatchReloadsPromptEdit(t *testing.T) {
	t.Parallel()
	c, clk, dir, res := watchController(t)
	require.Equal(t, "one", prompt(c))
	// A vim swap file does not arm the debounce; the edit after it does.
	testutil.WriteText(t, filepath.Join(dir, "p", ".prompt.md.swp"), "x")
	testutil.WriteText(t, filepath.Join(dir, "p", "prompt.md"), "two")
	r := fireDebounce(t, clk, res)
	require.NoError(t, r.err)
	assert.Equal(t, []string{filepath.Join(dir, "p", "prompt.md")}, r.files, "the swap file is ignored")
	assert.Equal(t, "two", prompt(c))
}

func TestConfigWatchBadPackRaisesAttention(t *testing.T) {
	t.Parallel()
	c, clk, dir, res := watchController(t)
	pack := filepath.Join(dir, "p", "pack.cue")
	testutil.WriteText(t, pack, "pools: [broken\n")
	require.Error(t, fireDebounce(t, clk, res).err)
	assert.Equal(t, "one", prompt(c), "the running config stays")
	items, err := c.attentionItems(t.Context(), c.config())
	require.NoError(t, err)
	require.Len(t, items, 1)
	assert.Equal(t, rpc.AttentionConfigInvalid, items[0].Kind)
	assert.False(t, items[0].Since.IsZero())
	clk.advance(time.Second) // shorter than the debounce
	require.Error(t, c.reload())
	after, err := c.attentionItems(t.Context(), c.config())
	require.NoError(t, err)
	require.Len(t, after, 1)
	assert.Equal(t, items[0].Since, after[0].Since, "a manual failure leaves the watch failure in place")

	testutil.WriteText(t, pack, `package p
#Pack: {path: "p", prefix: "", pools: dev: {agent: "a", dir: "/w", max_sessions: 0, prompt: "fixed"}}
`)
	require.NoError(t, fireDebounce(t, clk, res).err)
	assert.Equal(t, "fixed", prompt(c))
	items, err = c.attentionItems(t.Context(), c.config())
	require.NoError(t, err)
	assert.Empty(t, items, "a good change clears it")
}

func TestConfigWatchFollowsNewPack(t *testing.T) {
	t.Parallel()
	c, clk, dir, res := watchController(t)
	cfgFile := filepath.Join(dir, "pack.cue")
	testutil.WriteText(t, cfgFile, `package watch
import (
 ppack "jobshop.test/watch/p"
 qpack "jobshop.test/watch/q"
)
projects: js: {}
agents: a: command: "x"
packs: {p: ppack.#Pack, q: qpack.#Pack}
`)
	require.NoError(t, fireDebounce(t, clk, res).err)
	require.Contains(t, c.config().Pools, "qa")

	testutil.WriteText(t, filepath.Join(dir, "q", "pack.cue"), `package q
#Pack: {path: "q", prefix: "", pools: qa: {agent: "a", dir: "/w", max_sessions: 0, prompt: "q2"}}
`)
	require.NoError(t, fireDebounce(t, clk, res).err)
	assert.Equal(t, "q2", c.config().Pools["qa"].Prompt)
}

func TestConfigWatchCUEPackages(t *testing.T) {
	t.Parallel()
	c, clk, dir, res := watchController(t)
	packDir := filepath.Join(dir, "cue")
	require.NoError(t, os.Mkdir(packDir, 0o755))
	require.NoError(t, os.CopyFS(packDir, os.DirFS("../../config/testdata/cue-starlark-example")))
	testutil.WriteText(t, filepath.Join(dir, "jobshop.yaml"), "pack: cue/pack.cue\nreload: {watch: true, debounce: 2s}\n")
	require.NoError(t, fireDebounce(t, clk, res).err)
	require.Contains(t, c.config().Pools, "demo-dev")

	prompt := filepath.Join(packDir, "packs/demo/prompt.md")
	testutil.WriteText(t, prompt, "Edited native pack prompt.")
	require.NoError(t, fireDebounce(t, clk, res).err)
	assert.Equal(t, "Edited native pack prompt.", c.config().Pools["demo-dev"].Prompt)

	// New package members must reload even though they were absent at load.
	sibling := filepath.Join(packDir, "resources.cue")
	testutil.WriteText(t, sibling, "package city\nresources: browser: max: 2\n")
	require.NoError(t, fireDebounce(t, clk, res).err)
	assert.Equal(t, 2, c.config().ResourceCaps()["browser"])

	imported := filepath.Join(packDir, "packs/demo/constraint.cue")
	testutil.WriteText(t, imported, "package demo\n#Pack: vars: repo: int\n")
	require.ErrorContains(t, fireDebounce(t, clk, res).err, "constraint.cue")
	assert.Equal(t, "Edited native pack prompt.", c.config().Pools["demo-dev"].Prompt)
	require.NoError(t, os.Remove(imported))
	require.NoError(t, fireDebounce(t, clk, res).err)
}

// A reload tells event subscribers, so Desk re-reads desk.embeds at once
// (JOB-151). A rejected config changes nothing and says nothing.
func TestReloadPublishesStateForDesk(t *testing.T) {
	c, _, dir := scanControllerYAML(t, "projects:\n  js: {}\nagents:\n  a: {command: x}\n# %[1]s\n")
	c.metrics = testMetrics(t)
	c.events = eventstream.New(8)
	changes, _, stop := c.events.Watch()
	defer stop()

	write := func(body string) {
		testutil.WriteText(t, filepath.Join(dir, config.FileName), "projects:\n  js: {}\nagents:\n  a: {command: x}\n"+body)
	}
	write("desk:\n  embeds:\n    - {id: a, label: A, url: \"https://a.example/\"}\n")
	require.NoError(t, c.reload())
	select {
	case ev := <-changes:
		assert.Equal(t, rpc.EventKindState, ev.Kind)
	default:
		t.Fatal("no state event after a reload")
	}
	require.Len(t, c.config().Desk.Embeds, 1)

	write("desk:\n  embeds:\n    - {id: a, label: A, url: \"javascript:alert(1)\"}\n")
	require.Error(t, c.reload())
	select {
	case ev := <-changes:
		t.Fatalf("event %q after a rejected reload", ev.Kind)
	default:
	}
	assert.Equal(t, "https://a.example/", c.config().Desk.Embeds[0].URL, "the old config stays")
}

// TestConfigWatchRedactRules (#578): a redact.rules change in the watched
// config takes effect without a restart, in redaction and in the CLI's
// secret.scan; a bad rule keeps the last good scanner.
func TestConfigWatchRedactRules(t *testing.T) {
	t.Parallel()
	c, clk, dir, res := watchController(t)
	tok := "acme" + "_" + strings.Repeat("Zq8", 10) + "x9"
	scan := func() []rpc.SecretFinding {
		t.Helper()
		r, err := c.secretScan(context.Background(), scope{}, rpc.SecretScanParams{Texts: []rpc.SecretText{{From: "body", Text: "x " + tok}}})
		require.NoError(t, err)
		return r.(rpc.SecretScanResult).Findings
	}
	require.Empty(t, scan())
	assert.Contains(t, c.redactor(nil).Text("x "+tok), tok)

	cfgFile := filepath.Join(dir, "jobshop.yaml")
	base := "pack: pack.cue\nreload: {watch: true, debounce: 2s}\n"
	rule := "redact:\n  rules:\n    - {id: acme-token, regex: '\\bacme_[A-Za-z0-9]{32}\\b', keywords: [acme_]}\n"
	testutil.WriteText(t, cfgFile, base+rule)
	require.NoError(t, fireDebounce(t, clk, res).err)
	got := scan()
	require.Len(t, got, 1)
	assert.Equal(t, "acme-token", got[0].Rule)
	assert.Equal(t, "body", got[0].From)
	assert.NotContains(t, c.redactor(nil).Text("x "+tok), tok)

	bad := "redact:\n  rules:\n    - {id: acme-token, regex: '(', keywords: [acme_]}\n"
	testutil.WriteText(t, cfgFile, base+bad)
	require.Error(t, fireDebounce(t, clk, res).err)
	assert.Len(t, scan(), 1, "the last good scanner stays")
}

// passRoots are the functions that run a supervisor pass or part of one
// under tickMu: tick, and the Controller methods the trigger engine calls
// back into during a pass or an event job (JOB-104, JOB-145). The engine's
// own code is checked by TestPassConfigInEngine in pkg/orchestration/triggers.
var passRoots = []string{
	"tick", "fireTriggerEvent", "fireFinding", "signalPoolQuarantined", "signalResourceWait",
	"signalIngest", "signalLinearIssues", "waitsOnQuestion", "editsHold", "runTriggers",
}

// passLoads may read the live config: tick loads it once per pass, and
// hooksFor only resolves the compiled hook runtime matching the pass cfg.
var passLoads = map[string]bool{"tick": true, "hooksFor": true}

// requestOnly build handlers that run later on a connection's goroutine,
// beside the pass: a pass that opens a session socket only installs them.
var requestOnly = map[string]bool{"handler": true}

// liveReads are the Controller members that read the live config. Pass
// code takes the pass's cfg instead, so a reload mid-pass cannot mix two
// configs in one pass.
var liveReads = map[string]bool{"config": true, "live": true, "leaseDur": true, "scanner": true, "redactor": true}

// TestPassReadsConfigOnce walks the calls from the pass roots through
// Controller methods and package functions, and fails on any that reads
// the live config (JOB-104). Calls through other receivers (a runner's
// r.c) and goroutines the pass starts (go, wg.Go) are not followed: they
// run beside the pass, not in it.
func TestPassReadsConfigOnce(t *testing.T) {
	t.Parallel()
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	// calls maps a Controller method or package func to the names it
	// reaches through c.<name> or a plain call; reads are its live reads.
	calls := map[string][]string{}
	reads := map[string][]string{}
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		af, err := parser.ParseFile(fset, f, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range af.Decls {
			fd, ok := d.(*ast.FuncDecl)
			if !ok || fd.Body == nil {
				continue
			}
			name, recv := fd.Name.Name, ""
			if fd.Recv != nil {
				if !isController(fd.Recv.List[0].Type) || len(fd.Recv.List[0].Names) == 0 {
					continue
				}
				recv = fd.Recv.List[0].Names[0].Name
			} else {
				name = "func " + name
			}
			var cs []string
			ast.Inspect(fd.Body, func(n ast.Node) bool {
				switch x := n.(type) {
				case *ast.GoStmt:
					return false
				case *ast.CallExpr:
					if s, ok := x.Fun.(*ast.SelectorExpr); ok && s.Sel.Name == "Go" {
						return false
					}
					if id, ok := x.Fun.(*ast.Ident); ok {
						cs = append(cs, "func "+id.Name)
					}
				case *ast.SelectorExpr:
					if id, ok := x.X.(*ast.Ident); ok && recv != "" && id.Name == recv {
						if liveReads[x.Sel.Name] {
							reads[name] = append(reads[name], fset.Position(x.Pos()).String())
						} else {
							cs = append(cs, x.Sel.Name)
						}
					}
				}
				return true
			})
			calls[name] = cs
		}
	}
	for _, r := range passRoots {
		if _, ok := calls[r]; !ok {
			t.Fatalf("pass root %s not found", r)
		}
	}
	from := map[string]string{}
	q := slices.Clone(passRoots)
	for _, r := range passRoots {
		from[r] = ""
	}
	for len(q) > 0 {
		n := q[0]
		q = q[1:]
		for _, m := range calls[n] {
			if _, ok := calls[m]; !ok {
				continue
			}
			if _, ok := from[m]; ok || requestOnly[m] {
				continue
			}
			from[m] = n
			q = append(q, m)
		}
	}
	var bad []string
	for name := range from {
		if passLoads[name] {
			continue
		}
		for _, at := range reads[name] {
			path := []string{name}
			for p := from[name]; p != ""; p = from[p] {
				path = append(path, p)
			}
			slices.Reverse(path)
			bad = append(bad, at+": "+strings.Join(path, " -> "))
		}
	}
	slices.Sort(bad)
	for _, b := range bad {
		t.Errorf("pass code reads the live config; take the pass cfg instead: %s", b)
	}
}

func isController(e ast.Expr) bool {
	if s, ok := e.(*ast.StarExpr); ok {
		e = s.X
	}
	id, ok := e.(*ast.Ident)
	return ok && id.Name == "Controller"
}
