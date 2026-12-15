package cli

import (
	"bytes"
	"fmt"
	"path/filepath"
	"runtime/debug"
	"strings"

	"github.com/alecthomas/kong"
)

// docsBase is where `jobshop docs` links point.
const docsBase = "https://github.com/gfx-labs/jobshop"

// docTopics lists `jobshop docs` topics in print order. Each link is a
// path in the repo; a trailing slash is a directory (tree/, not blob/).
var docTopics = []struct {
	name, help string
	paths      []string
}{
	{"packs", "writing a pack, and the example packs", []string{"docs/packs.md", "packs/"}},
	{"readme", "overview, goals and example flows", []string{"README.md"}},
	{"llm", "entry point for agents: what to read, the full CLI", []string{"llm/README.md"}},
}

type docsCmd struct {
	Topic string `arg:"" optional:"" help:"Topic (packs, readme, llm). Empty lists topics."`
}

func (c docsCmd) Run() error {
	bi, _ := debug.ReadBuildInfo()
	out, err := docsText(c.Topic, docsRev(commit, bi))
	if err != nil {
		return err
	}
	_, err = fmt.Fprint(stdout, out)
	return err
}

// docsRev is the commit the links point at: the binary's own, so docs
// match the binary, else master. A dirty or unknown build uses master.
func docsRev(c string, bi *debug.BuildInfo) string {
	_, cm := versionInfo("dev", c, bi)
	if cm == "unknown" || cm == "" || strings.Contains(cm, "dirty") {
		return "master"
	}
	return cm
}

func docsText(topic, rev string) (string, error) {
	var b strings.Builder
	if topic == "" {
		for _, t := range docTopics {
			fmt.Fprintf(&b, "%-13s %s\n", t.name, t.help)
		}
		return b.String(), nil
	}
	for _, t := range docTopics {
		if t.name != topic {
			continue
		}
		for _, p := range t.paths {
			kind := "blob"
			if strings.HasSuffix(p, "/") {
				kind = "tree"
				p = strings.TrimSuffix(p, "/")
			}
			fmt.Fprintf(&b, "%s/%s/%s/%s\n", docsBase, kind, rev, p)
		}
		return b.String(), nil
	}
	return "", fmt.Errorf("unknown topic %q (run jobshop docs for the list)", topic)
}

// initHint is printed after `jobshop init` creates a root.
func initHint(dir string) string {
	return "next: define work in " + filepath.Join(dir, "pack.cue") +
		" or import CUE packs into its named packs: mapping\n" +
		"      jobshop docs packs   # guide and example packs\n"
}

//go:generate env JOBSHOP_UPDATE_CLI_DOC=1 go test -run TestCLIDoc .

// newParser builds the kong parser for the command tree. Main and the
// llm/cli.md generator share it so the doc matches what --help prints.
func newParser(r *root, exit func(int), opts ...kong.Option) (*kong.Kong, error) {
	return kong.New(r, append([]kong.Option{
		kong.Name("jobshop"),
		kong.Description("Multi-agent work orchestration."),
		kong.UsageOnError(),
		kong.Exit(exit),
	}, opts...)...)
}

// cliDoc renders `jobshop --help` and the help of every visible
// subcommand as markdown, for llm/cli.md (#551).
func cliDoc() (string, error) {
	var r root
	p, err := newParser(&r, func(int) {})
	if err != nil {
		return "", err
	}
	var paths [][]string
	var walk func(n *kong.Node, path []string)
	walk = func(n *kong.Node, path []string) {
		paths = append(paths, path)
		for _, c := range n.Children {
			if c.Type != kong.CommandNode || c.Hidden {
				continue
			}
			walk(c, append(append([]string(nil), path...), c.Name))
		}
	}
	walk(p.Model.Node, nil)

	var b strings.Builder
	b.WriteString("# jobshop CLI\n\nGenerated from the kong help by `go generate ./pkg/transport/cli`. Do not edit.\n")
	// One parser for every help: trace the command's path and print its
	// help, as --help does. A parser per help (JOB-16) cost 3-8s under
	// -race, most of TestCLIDoc (JOB-117).
	for _, path := range paths {
		help, err := traceHelp(p, path)
		if err != nil {
			return "", err
		}
		title := strings.Join(append([]string{"jobshop"}, path...), " ")
		fmt.Fprintf(&b, "\n## %s\n\n```\n%s```\n", title, help)
	}
	return b.String(), nil
}

// helpText is the help of a command path, the text `<path> --help`
// prints.
func helpText(path []string) (string, error) {
	var r root
	p, err := newParser(&r, func(int) {})
	if err != nil {
		return "", err
	}
	return traceHelp(p, path)
}

// traceHelp renders path's help on p without parsing or running it.
func traceHelp(p *kong.Kong, path []string) (string, error) {
	var buf bytes.Buffer
	stdout := p.Stdout
	p.Stdout = &buf
	defer func() { p.Stdout = stdout }()
	ctx, err := kong.Trace(p, path)
	if err != nil {
		return "", err
	}
	if ctx.Error != nil {
		return "", ctx.Error
	}
	if err := ctx.PrintUsage(false); err != nil {
		return "", err
	}
	return buf.String(), nil
}
