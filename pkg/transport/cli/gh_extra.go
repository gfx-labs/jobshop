package cli

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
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
	words, flags := ghWords(args)
	e := ghExtra{Argv: args}
	if e.Argv == nil {
		e.Argv = []string{}
	}
	if len(words) > 0 && words[0] == "api" {
		e.Command = "api"
		e.Method = c.method
		e.Path = c.apiPath
		e.Fields = apiFields(args, stdin)
		if f, ok := flagValue(flags, "--input"); ok {
			e.Input = readArg(f, stdin)
		}
	} else {
		e.Command = strings.Join(words[:ghCmdLen(words)], " ")
		fillGHEdit(&e, words, flags, args)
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
func fillGHEdit(e *ghExtra, words []string, flags map[string][]string, args []string) {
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
		e.ReviewersAdded = splitList(flags["--reviewer"], shortValues(args, "-r"))
		fallthrough
	case "issue create":
		e.LabelsAdded = splitList(flags["--label"], flags["-l"])
		e.AssigneesAdded = splitList(flags["--assignee"], shortValues(args, "-a"))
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

// shortValues is the values of a short flag that ghWords leaves alone
// because it is a boolean in other subcommands: "-r v" and "-rv".
func shortValues(args []string, name string) []string {
	var out []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		switch {
		case a == "--":
			return out
		case a == name && i+1 < len(args):
			out = append(out, args[i+1])
			i++
		case len(a) > 2 && strings.HasPrefix(a, name):
			out = append(out, a[2:])
		}
	}
	return out
}

// apiWords is the positional words of gh api args. ghWords keeps the
// value of -f and -F as a word (they are booleans elsewhere), so they
// are dropped first: `gh api -f a=b repos/o/n/x` has path repos/o/n/x.
func apiWords(args []string) []string {
	var rest []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			rest = append(rest, args[i:]...)
			break
		}
		if a == "-f" || a == "-F" {
			i++
			continue
		}
		rest = append(rest, a)
	}
	words, _ := ghWords(rest)
	return words
}

// apiFields is the request fields of gh api args in order. -F/--field
// values "@path" and "@-" are read like gh does.
func apiFields(args []string, stdin []byte) []ghField {
	var out []ghField
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			break
		}
		var name, val string
		switch {
		case a == "-f" || a == "-F" || a == "--field" || a == "--raw-field":
			if i+1 >= len(args) {
				continue
			}
			name, val = a, args[i+1]
			i++
		case strings.HasPrefix(a, "--field=") || strings.HasPrefix(a, "--raw-field="):
			name, val, _ = strings.Cut(a, "=")
		case len(a) > 2 && (strings.HasPrefix(a, "-f") || strings.HasPrefix(a, "-F")) && a[1] != '-':
			name, val = a[:2], a[2:]
		default:
			continue
		}
		k, v, _ := strings.Cut(val, "=")
		if p, ok := strings.CutPrefix(v, "@"); ok && (name == "-F" || name == "--field") {
			v = readArg(p, stdin)
		}
		out = append(out, ghField{Key: k, Value: v})
	}
	return out
}

// readArg reads a file argument; "-" is stdin. An unreadable file gives
// "": the secret check already refused the write if it could not read it.
func readArg(path string, stdin []byte) string {
	if path == "-" {
		return string(stdin)
	}
	b, err := os.ReadFile(path)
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

// cutGHKey removes --jobshop-key K (or =K) from args.
func cutGHKey(args []string) (key string, rest []string) {
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			return key, append(rest, args[i:]...)
		}
		if v, ok := strings.CutPrefix(a, ghKeyFlag+"="); ok {
			key = v
			continue
		}
		if a == ghKeyFlag && i+1 < len(args) {
			key = args[i+1]
			i++
			continue
		}
		rest = append(rest, a)
	}
	return key, rest
}

// ghKeyed is a keyed write: where to look for the marker and how.
type ghKeyed struct {
	kind   string // "comment", "review" or "issue"
	repo   string
	number string
	body   string
	args   []string // gh args with the body replaced by body+marker
}

// planGHKeyed checks a keyed call and puts the marker in its body.
func planGHKeyed(c ghCall, repo string, args []string, scoped string, stdin io.Reader) (ghKeyed, error) {
	words, _ := ghWords(args)
	k := ghKeyed{repo: repo, number: c.number}
	switch {
	case len(words) >= 2 && words[1] == "comment" && (words[0] == "pr" || words[0] == "issue"):
		k.kind = "comment"
	case len(words) >= 2 && words[0] == "pr" && words[1] == "review":
		k.kind = "review"
	case len(words) >= 2 && words[0] == "issue" && words[1] == "create":
		k.kind = "issue"
	default:
		return k, fmt.Errorf("%s works with pr|issue comment, pr review and issue create", ghKeyFlag)
	}
	if repo == "" || (k.kind != "issue" && k.number == "") {
		return k, fmt.Errorf("%s needs the repo and the PR or issue number", ghKeyFlag)
	}
	body, rest, err := cutGHBody(args, stdin)
	if err != nil {
		return k, err
	}
	if strings.TrimSpace(body) == "" {
		return k, fmt.Errorf("%s needs a body (-b or -F)", ghKeyFlag)
	}
	k.body = body + "\n\n" + ghKeyMarker(scoped)
	k.args = append(slices.Clone(rest), "--body", k.body)
	return k, nil
}

// cutGHBody removes -b/--body/-F/--body-file from args and returns the
// body text, read from the file or stdin for -F.
func cutGHBody(args []string, stdin io.Reader) (string, []string, error) {
	var body string
	var rest []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		name, val, hasVal := a, "", false
		if k, v, ok := strings.Cut(a, "="); ok && strings.HasPrefix(a, "--") {
			name, val, hasVal = k, v, true
		} else if len(a) > 2 && (a[:2] == "-b" || a[:2] == "-F") {
			name, val, hasVal = a[:2], a[2:], true
		}
		if !slices.Contains([]string{"-b", "--body", "-F", "--body-file"}, name) {
			rest = append(rest, a)
			continue
		}
		if !hasVal {
			if i+1 >= len(args) {
				return "", nil, fmt.Errorf("%s needs a value", name)
			}
			val = args[i+1]
			i++
		}
		if name == "-b" || name == "--body" {
			body = val
			continue
		}
		var b []byte
		var err error
		if val == "-" {
			b, err = io.ReadAll(stdin)
		} else {
			b, err = os.ReadFile(val)
		}
		if err != nil {
			return "", nil, err
		}
		body = string(b)
	}
	return body, rest, nil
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
func runGHKeyed(g *Globals, gh string, env []string, c ghCall, repo, key string, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	var w store.WriteKey
	if err := g.call(rpc.MethodWriteKeyClaim, rpc.WriteKeyParams{Key: key, Op: "gh." + c.action}, &w); err != nil {
		warn(stderr, "jobshop gh: write key: "+err.Error()+" (not run)")
		return 1
	}
	if w.Done {
		_, _ = fmt.Fprintln(stdout, w.Result)
		return 0
	}
	scoped := cmp.Or(w.Scoped, key)
	k, err := planGHKeyed(c, repo, args, scoped, stdin)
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
	if err := g.call(rpc.MethodWriteKeyFinish, rpc.WriteKeyParams{Key: key, Result: url}, &w); err != nil {
		warn(stderr, "jobshop gh: write key finish: "+err.Error())
	}
	return 0
}
