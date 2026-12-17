package cli

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"slices"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/storage/store"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// ghExtra is the guard event's extra for a jobshop gh write (JOB-113).
// detail only holds the body, so a hook could not see who a write asks
// for review, labels, assigns or what an api call sends. Argv is the
// whole command; the other fields are parsed from it for hooks that do
// not want to parse gh flags themselves.
type ghExtra struct {
	Argv    []string `json:"argv"`
	Command string   `json:"command"` // subcommand words, e.g. "pr edit"

	Title            string   `json:"title,omitempty"`
	ReviewersAdded   []string `json:"reviewers_added,omitempty"`
	ReviewersRemoved []string `json:"reviewers_removed,omitempty"`
	LabelsAdded      []string `json:"labels_added,omitempty"`
	LabelsRemoved    []string `json:"labels_removed,omitempty"`
	AssigneesAdded   []string `json:"assignees_added,omitempty"`
	AssigneesRemoved []string `json:"assignees_removed,omitempty"`

	// gh api only.
	Method string    `json:"method,omitempty"`
	Path   string    `json:"path,omitempty"`
	Fields []ghField `json:"fields,omitempty"`
	Input  string    `json:"input,omitempty"` // --input file contents
}

// ghField is one -f/-F/--raw-field/--field of gh api, in argument order.
// A typed field's @file or @- value is replaced by what it reads.
type ghField struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// buildGHExtra parses a write's args into ghExtra. stdin is what the
// secret check already read from stdin (nil if nothing asked for it).
func buildGHExtra(c ghCall, args []string, stdin []byte) json.RawMessage {
	return buildGHExtraParsed(c, parseGHArgs(args), stdin)
}

func buildGHExtraParsed(c ghCall, p ghParsed, stdin []byte) json.RawMessage {
	e := ghExtra{Argv: p.args}
	if e.Argv == nil {
		e.Argv = []string{}
	}
	if len(p.words) > 0 && p.words[0] == "api" {
		e.Command = "api"
		e.Method = c.method
		e.Path = c.apiPath
		e.Fields = decodeAPIFields(p.apiFields, stdin)
		if f, ok := flagValue(p.flags, "--input"); ok {
			e.Input = readArg(f, stdin)
		}
	} else {
		e.Command = strings.Join(p.words[:ghCmdLen(p.words)], " ")
		fillGHEdit(&e, p.words, p.flags)
	}
	b, err := json.Marshal(e)
	if err != nil {
		return nil
	}
	return b
}

// ghCmdLen is how many leading words of a ghWrites command are the
// subcommand, so positional arguments stay out of Command.
func ghCmdLen(words []string) int {
	for _, w := range ghWrites {
		if len(words) >= len(w.cmd) && slices.Equal(words[:len(w.cmd)], w.cmd) {
			return len(w.cmd)
		}
	}
	return len(words)
}

// fillGHEdit sets title, reviewers, labels and assignees for pr, issue
// and release create and edit. Short flags mean different things across
// gh subcommands (-r is --reviewer in pr create, --rebase in pr merge),
// so each one is read only where it is that flag.
func fillGHEdit(e *ghExtra, words []string, flags map[string][]string) {
	if len(words) < 2 {
		return
	}
	cmd := words[0] + " " + words[1]
	switch cmd {
	case "pr create", "pr edit", "issue create", "issue edit", "release create":
		e.Title, _ = flagValue(flags, "-t", "--title")
	}
	switch cmd {
	case "pr create":
		e.ReviewersAdded = splitList(flags["--reviewer"], flags["-r"])
		fallthrough
	case "issue create":
		e.LabelsAdded = splitList(flags["--label"], flags["-l"])
		e.AssigneesAdded = splitList(flags["--assignee"], flags["-a"])
	case "pr edit", "issue edit":
		e.ReviewersAdded = splitList(flags["--add-reviewer"])
		e.ReviewersRemoved = splitList(flags["--remove-reviewer"])
		e.LabelsAdded = splitList(flags["--add-label"])
		e.LabelsRemoved = splitList(flags["--remove-label"])
		e.AssigneesAdded = splitList(flags["--add-assignee"])
		e.AssigneesRemoved = splitList(flags["--remove-assignee"])
	}
}

// splitList flattens flag values the way gh reads them: each may hold a
// comma separated list.
func splitList(vals ...[]string) []string {
	var out []string
	for _, vs := range vals {
		for _, v := range vs {
			for p := range strings.SplitSeq(v, ",") {
				if p = strings.TrimSpace(p); p != "" {
					out = append(out, p)
				}
			}
		}
	}
	return out
}

// decodeAPIFields resolves -F/--field "@path" and "@-" values in argument order.
func decodeAPIFields(raw []ghRawFlag, stdin []byte) []ghField {
	if len(raw) == 0 {
		return nil
	}
	out := make([]ghField, 0, len(raw))
	for _, f := range raw {
		k, v, _ := strings.Cut(f.val, "=")
		if p, ok := strings.CutPrefix(v, "@"); ok && (f.name == "-F" || f.name == "--field") {
			v = readArg(p, stdin)
		}
		out = append(out, ghField{Key: k, Value: v})
	}
	return out
}

// readArg reads a file argument; "-" is stdin. An unreadable file gives
// "": the secret check already refused the write if it could not read it.
func readArg(path string, stdin []byte) string {
	b, err := readInputFile(path, bytes.NewReader(stdin))
	if err != nil {
		return ""
	}
	return string(b)
}

// Keyed GitHub writes (#415). GitHub has no idempotency key, so the key
// travels in the posted body as a hidden HTML comment. The local write key
// is a 48h cache: a done key replays its result, and a missing or pending
// one first searches the target for the marker, so a retry after the
// local row is gone finds the first post instead of posting again.

// ghKeyFlag is jobshop's own flag, stripped before gh runs. It is not
// --key so it can never shadow a gh flag.
const ghKeyFlag = "--jobshop-key"

// ghKeyMarker is the hidden marker for a project-scoped key. GitHub does
// not render HTML comments, so readers and the agent guidelines see
// nothing.
func ghKeyMarker(scoped string) string { return "<!-- jobshop-key: " + scoped + " -->" }

// ghKeyed is a keyed write: where to look for the marker and how.
type ghKeyed struct {
	kind   string // "comment", "review" or "issue"
	repo   string
	number string
	body   string
	args   []string // gh args with the body replaced by body+marker
}

// planGHKeyed checks a keyed call and puts the marker in its body.
func planGHKeyed(c ghCall, p ghParsed, repo, scoped string, stdin io.Reader) (ghKeyed, error) {
	k := ghKeyed{repo: repo, number: c.number}
	switch {
	case len(p.words) >= 2 && p.words[1] == "comment" && (p.words[0] == "pr" || p.words[0] == "issue"):
		k.kind = "comment"
	case len(p.words) >= 2 && p.words[0] == "pr" && p.words[1] == "review":
		k.kind = "review"
	case len(p.words) >= 2 && p.words[0] == "issue" && p.words[1] == "create":
		k.kind = "issue"
	default:
		return k, fmt.Errorf("%s works with pr|issue comment, pr review and issue create", ghKeyFlag)
	}
	if repo == "" || (k.kind != "issue" && k.number == "") {
		return k, fmt.Errorf("%s needs the repo and the PR or issue number", ghKeyFlag)
	}
	if p.bodyMissing != "" {
		return k, fmt.Errorf("%s needs a value", p.bodyMissing)
	}
	var body string
	for _, f := range p.bodyFlags {
		if f.name == "-b" || f.name == "--body" {
			body = f.val
			continue
		}
		b, err := readInputFile(f.val, stdin)
		if err != nil {
			return k, err
		}
		body = string(b)
	}
	if strings.TrimSpace(body) == "" {
		return k, fmt.Errorf("%s needs a body (-b or -F)", ghKeyFlag)
	}
	k.body = body + "\n\n" + ghKeyMarker(scoped)
	k.args = append(slices.Clone(p.noBodyArgs), "--body", k.body)
	return k, nil
}

// findMarker returns the URL of what already carries marker, "" if
// nothing does.
func (k ghKeyed) findMarker(gh string, env []string, marker string) (string, error) {
	jq := fmt.Sprintf(`[.[] | select((.body // "") | contains(%q)) | .html_url] | first // ""`, marker)
	var args []string
	switch k.kind {
	case "comment":
		args = []string{"api", "--paginate", "--slurp", fmt.Sprintf("repos/%s/issues/%s/comments?per_page=100", k.repo, k.number), "--jq", "add // [] | " + jq}
	case "review":
		args = []string{"api", "--paginate", "--slurp", fmt.Sprintf("repos/%s/pulls/%s/reviews?per_page=100", k.repo, k.number), "--jq", "add // [] | " + jq}
	case "issue":
		// Search is eventually consistent: a post seconds old may be
		// missed. A key that young still has its local row.
		args = []string{"api", "-X", "GET", "search/issues", "-f", fmt.Sprintf(`q=repo:%s in:body "%s"`, k.repo, marker), "--jq", ".items | " + jq}
	}
	var out, errb bytes.Buffer
	cmd := exec.Command(gh, args...)
	cmd.Stdout, cmd.Stderr, cmd.Env = &out, &errb, env
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("search for %s: %w: %s", marker, err, strings.TrimSpace(errb.String()))
	}
	return strings.TrimSpace(out.String()), nil
}

// runGHKeyed runs a keyed write after the guard allowed it. It returns
// the exit code.
func runGHKeyed(g *Globals, gh string, env []string, c ghCall, p ghParsed, repo string, stdin io.Reader, stdout, stderr io.Writer) int {
	var w store.WriteKey
	if err := g.call(rpc.MethodWriteKeyClaim, rpc.WriteKeyParams{Key: p.key, Op: "gh." + c.action}, &w); err != nil {
		warn(stderr, "jobshop gh: write key: "+err.Error()+" (not run)")
		return 1
	}
	if w.Done {
		_, _ = fmt.Fprintln(stdout, w.Result)
		return 0
	}
	scoped := cmp.Or(w.Scoped, p.key)
	k, err := planGHKeyed(c, p, repo, scoped, stdin)
	if err != nil {
		warn(stderr, "jobshop gh: "+err.Error()+" (not run)")
		return 1
	}
	url, err := k.findMarker(gh, env, ghKeyMarker(scoped))
	if err != nil {
		warn(stderr, "jobshop gh: "+err.Error()+" (not run)")
		return 1
	}
	if url == "" {
		var out bytes.Buffer
		cmd := exec.Command(gh, k.args...)
		cmd.Stdin, cmd.Stdout, cmd.Stderr, cmd.Env = nil, io.MultiWriter(stdout, &out), stderr, env
		if err := cmd.Run(); err != nil {
			var ee *exec.ExitError
			if errors.As(err, &ee) {
				return ee.ExitCode()
			}
			warn(stderr, "jobshop gh: "+err.Error())
			return 1
		}
		url = strings.TrimSpace(out.String())
	} else {
		_, _ = fmt.Fprintln(stdout, url)
	}
	if url == "" {
		url = "posted" // finish needs a result; gh pr review prints nothing
	}
	if err := g.call(rpc.MethodWriteKeyFinish, rpc.WriteKeyParams{Key: p.key, Result: url}, &w); err != nil {
		warn(stderr, "jobshop gh: write key finish: "+err.Error())
	}
	return 0
}
