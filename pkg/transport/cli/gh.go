package cli

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// `jobshop gh` (#349) runs the real gh with the identity token for the
// repo it acts on, and asks the guardrail hooks before any command that
// writes to GitHub. It replaces the shell gh wrapper from #216. Main runs
// it before kong, so every gh flag (including --help) reaches gh as is.

// ghWrite is one mutating gh command and the guard action it maps to.
type ghWrite struct {
	cmd    []string // gh subcommand words, e.g. {"pr", "create"}
	action string
}

// ghWrites lists the commands that write to GitHub. Anything else is
// read-only and runs without a guard. Action names match the on: action
// names hooks use (pkg/config/hook.go).
var ghWrites = []ghWrite{
	{[]string{"pr", "create"}, "pr-create"},
	{[]string{"pr", "merge"}, "merge"},
	{[]string{"pr", "comment"}, "comment"},
	{[]string{"pr", "review"}, "review"},
	{[]string{"pr", "edit"}, "pr-edit"},
	{[]string{"pr", "close"}, "pr-close"},
	{[]string{"pr", "reopen"}, "pr-reopen"},
	{[]string{"pr", "ready"}, "pr-edit"},
	{[]string{"issue", "create"}, "issue-create"},
	{[]string{"issue", "edit"}, "issue-edit"},
	{[]string{"issue", "comment"}, "comment"},
	{[]string{"issue", "close"}, "issue-close"},
	{[]string{"issue", "reopen"}, "issue-reopen"},
	{[]string{"release", "create"}, "release-create"},
	{[]string{"repo", "create"}, "repo-write"},
	{[]string{"repo", "edit"}, "repo-write"},
	{[]string{"repo", "delete"}, "repo-write"},
	{[]string{"repo", "rename"}, "repo-write"},
	{[]string{"repo", "archive"}, "repo-write"},
	{[]string{"repo", "unarchive"}, "repo-write"},
	{[]string{"repo", "fork"}, "repo-write"},
	{[]string{"repo", "sync"}, "repo-write"},
	{[]string{"repo", "set-default"}, "repo-write"},
	{[]string{"repo", "deploy-key", "add"}, "repo-write"},
	{[]string{"repo", "deploy-key", "delete"}, "repo-write"},
}

// ghFlagsWithValue are gh flags that take a separate value, so the
// word after them is not a subcommand or positional argument. Short
// flags that are booleans in some subcommand (pr merge -m/-r, pr review
// -a/-c, pr create -f) are left out: the cost of missing one is a missed
// PR number, while eating a word could hide the subcommand.
var ghFlagsWithValue = map[string]bool{
	"-R": true, "--repo": true, "-b": true, "--body": true, "-F": true, "--body-file": true,
	"-t": true, "--title": true, "-B": true, "--base": true, "-H": true, "--head": true,
	"-X": true, "--method": true, "--raw-field": true, "--field": true,
	"--input": true, "--header": true, "--assignee": true,
	"-l": true, "--label": true, "--milestone": true, "--reviewer": true,
	"--project": true, "-q": true, "--jq": true, "--template": true,
	"--hostname": true, "--subject": true, "--match-head-commit": true, "--author-email": true,
	"--add-label": true, "--remove-label": true, "--add-assignee": true, "--remove-assignee": true,
	"--add-reviewer": true, "--remove-reviewer": true, "--add-project": true, "--remove-project": true,
	"--notes": true, "-n": true, "--notes-file": true, "--target": true, "--cache": true,
	"--preview": true, "--comment": true,
}

// ghCall is what jobshop gh learned from the arguments.
type ghCall struct {
	action   string // guard action; "" for read-only
	repo     string // owner/name, "" if not given on the command line
	number   string // PR or issue number, "" if none
	body     string // -b/--body text, for the guard's detail
	bodyFile string // -F/--body-file for pr/issue, read for detail
	method   string // gh api HTTP method, upper case
	apiPath  string // gh api endpoint
}

// ghRawFlag is one flag occurrence in argument order (for gh api fields and
// keyed body stripping).
type ghRawFlag struct {
	name string
	val  string
}

// ghParsed holds everything extracted in a single subcommand-aware pass over
// gh arguments.
type ghParsed struct {
	args         []string            // args without jobshop-only flags
	noBodyArgs   []string            // args without jobshop-only or body flags
	words        []string            // positional words (subcommand + positionals)
	flags        map[string][]string // flag name -> values in order
	apiFields    []ghRawFlag         // -f/-F/--field/--raw-field in order (api)
	bodyFlags    []ghRawFlag         // -b/--body/-F/--body-file in order (non-api)
	bodyMissing  string              // body flag that lacked a value
	key          string              // --jobshop-key value
	allowSecrets bool                // --allow-secret-findings
}

func takesGHValue(flag string, words []string) bool {
	if ghFlagsWithValue[flag] {
		return true
	}
	if len(words) > 0 && words[0] == "api" {
		return flag == "-f"
	}
	if len(words) >= 2 && words[1] == "create" {
		if words[0] == "pr" {
			return flag == "-r" || flag == "-a"
		}
		if words[0] == "issue" {
			return flag == "-a"
		}
	}
	return false
}

// parseGHArgs scans gh arguments once: strips jobshop-only flags, collects
// positional words and flag values with subcommand awareness (-f for api,
// -r/-a for create), and captures ordered api fields and body flags.
func parseGHArgs(args []string) ghParsed {
	p := ghParsed{flags: map[string][]string{}}
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			p.args = append(p.args, args[i:]...)
			p.noBodyArgs = append(p.noBodyArgs, args[i:]...)
			p.words = append(p.words, args[i+1:]...)
			break
		}
		if a == allowSecretsFlag {
			p.allowSecrets = true
			continue
		}
		if v, ok := strings.CutPrefix(a, ghKeyFlag+"="); ok {
			p.key = v
			continue
		}
		if a == ghKeyFlag && i+1 < len(args) {
			p.key = args[i+1]
			i++
			continue
		}
		if !strings.HasPrefix(a, "-") || a == "-" {
			p.words = append(p.words, a)
			p.args = append(p.args, a)
			p.noBodyArgs = append(p.noBodyArgs, a)
			continue
		}
		var name, val string
		var hasVal, next bool
		switch {
		case strings.HasPrefix(a, "--") && strings.Contains(a, "="):
			name, val, _ = strings.Cut(a, "=")
			hasVal = true
		case len(a) > 2 && a[1] != '-' && takesGHValue(a[:2], p.words):
			name, val, hasVal = a[:2], a[2:], true
		case takesGHValue(a, p.words):
			name = a
			if i+1 < len(args) {
				val, hasVal, next = args[i+1], true, true
			}
		default:
			name = a
		}
		p.args = append(p.args, a)
		if next {
			p.args = append(p.args, val)
			i++
		}
		p.flags[name] = append(p.flags[name], val)
		isAPI := len(p.words) > 0 && p.words[0] == "api"
		if isAPI && hasVal && (name == "-f" || name == "-F" || name == "--field" || name == "--raw-field") {
			p.apiFields = append(p.apiFields, ghRawFlag{name, val})
		}
		if !isAPI && (name == "-b" || name == "--body" || name == "-F" || name == "--body-file") {
			if hasVal {
				p.bodyFlags = append(p.bodyFlags, ghRawFlag{name, val})
			} else if p.bodyMissing == "" {
				p.bodyMissing = name
			}
			continue
		}
		p.noBodyArgs = append(p.noBodyArgs, a)
		if next {
			p.noBodyArgs = append(p.noBodyArgs, val)
		}
	}
	return p
}

func flagValue(flags map[string][]string, names ...string) (string, bool) {
	for _, n := range names {
		if v, ok := flags[n]; ok && len(v) > 0 {
			return v[len(v)-1], true
		}
	}
	return "", false
}

var ghNumber = regexp.MustCompile(`^(?:#?(\d+)|https://github\.com/[^/]+/[^/]+/(?:pull|issues)/(\d+)\S*)$`)

// classifyGH reads gh arguments. A command is mutating when it is in
// ghWrites, or is `api` with a method other than GET (explicit, or POST
// implied by -f/-F/--field/--raw-field/--input).
func classifyGH(args []string) ghCall {
	return classifyGHParsed(parseGHArgs(args))
}

func classifyGHParsed(p ghParsed) ghCall {
	var c ghCall
	c.repo, _ = flagValue(p.flags, "-R", "--repo")
	c.repo = normRepo(c.repo)
	if len(p.words) == 0 {
		return c
	}
	if p.words[0] == "api" {
		method, ok := flagValue(p.flags, "-X", "--method")
		if !ok {
			method = "GET"
			for _, f := range []string{"-f", "-F", "--field", "--raw-field", "--input"} {
				if _, has := p.flags[f]; has {
					method = "POST"
				}
			}
		}
		c.method = strings.ToUpper(method)
		if len(p.words) > 1 {
			c.apiPath = p.words[1]
		}
		// The repo picks the identity token, so a GET needs it too: the
		// controller's waits run gh api outside any clone (#686).
		if c.repo == "" {
			c.repo = apiRepo(c.apiPath)
		}
		if !strings.EqualFold(method, "GET") {
			c.action = "api-" + strings.ToLower(method)
		}
		return c
	}
	for _, w := range ghWrites {
		if len(p.words) >= len(w.cmd) && slices.Equal(p.words[:len(w.cmd)], w.cmd) {
			c.action = w.action
			rest := p.words[len(w.cmd):]
			if len(rest) > 0 {
				if m := ghNumber.FindStringSubmatch(rest[0]); m != nil {
					c.number = m[1] + m[2]
					if c.repo == "" && strings.HasPrefix(rest[0], "https://") {
						c.repo = normRepo(rest[0])
					}
				}
			}
			c.body, _ = flagValue(p.flags, "-b", "--body")
			if p.words[0] == "pr" || p.words[0] == "issue" {
				// -F is --body-file for pr and issue (it is a field for api).
				c.bodyFile, _ = flagValue(p.flags, "-F", "--body-file")
			}
			return c
		}
	}
	return c
}

// apiRepo is owner/name from an api path like repos/o/n/issues/1.
func apiRepo(path string) string {
	parts := strings.Split(strings.TrimPrefix(path, "/"), "/")
	if len(parts) >= 3 && parts[0] == "repos" {
		return parts[1] + "/" + parts[2]
	}
	return ""
}

var repoURL = regexp.MustCompile(`github\.com[:/]+([A-Za-z0-9_.-]+)/([A-Za-z0-9_.-]+?)(?:\.git)?(?:/.*)?$`)

// normRepo turns owner/name, a github.com URL or HOST/owner/name into
// owner/name; "" if it is none of those.
func normRepo(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	if m := repoURL.FindStringSubmatch(s); m != nil {
		return m[1] + "/" + m[2]
	}
	parts := strings.Split(s, "/")
	switch len(parts) {
	case 2:
		return s
	case 3: // HOST/owner/name
		return parts[1] + "/" + parts[2]
	}
	return ""
}

// originRepo is owner/name of the cwd's git origin, "" if it is not a
// GitHub remote.
func originRepo() string {
	out, err := exec.Command("git", "remote", "get-url", "origin").Output()
	if err != nil {
		return ""
	}
	return normRepo(string(out))
}

// realGH finds the gh to run: JOBSHOP_GH, else the first gh on PATH that
// is not this binary, so a gh symlink to jobshop does not recurse.
func realGH() (string, error) {
	if p := os.Getenv("JOBSHOP_GH"); p != "" {
		return p, nil
	}
	self, _ := os.Executable()
	self, _ = filepath.EvalSymlinks(self)
	for _, dir := range filepath.SplitList(os.Getenv("PATH")) {
		p := filepath.Join(dir, "gh")
		fi, err := os.Stat(p)
		if err != nil || fi.IsDir() || fi.Mode()&0o111 == 0 {
			continue
		}
		if r, err := filepath.EvalSymlinks(p); err == nil && r == self {
			continue
		}
		return p, nil
	}
	return "", errors.New("jobshop gh: no gh found: set JOBSHOP_GH or put gh on PATH")
}

// runGH is `jobshop gh args...`; it returns the process exit code.
func runGH(g *Globals, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	gh, err := realGH()
	if err != nil {
		warn(stderr, err.Error())
		return 1
	}
	p := parseGHArgs(args)
	c := classifyGHParsed(p)
	var extra json.RawMessage // parsed write arguments for hooks (JOB-113)
	if p.key != "" && c.action == "" {
		warn(stderr, "jobshop gh: "+ghKeyFlag+" is only for writes (not run)")
		return 1
	}
	if c.action != "" {
		// Scan what the write sends before the guard and gh see it (#574).
		texts, in, err := ghOutTextParsed(p, stdin)
		if err != nil {
			warn(stderr, "jobshop gh: "+err.Error()+" (not run)")
			return 1
		}
		if in != nil {
			stdin = bytes.NewReader(in)
		}
		extra = buildGHExtraParsed(c, p, in)
		if err := checkOut(g, "jobshop gh", p.allowSecrets, texts...); err != nil {
			warn(stderr, err.Error())
			return 1
		}
	} else if p.allowSecrets {
		warn(stderr, "jobshop gh: "+allowSecretsFlag+" is only for writes (not run)")
		return 1
	}
	repo := c.repo
	if repo == "" {
		repo = originRepo()
	}
	env := os.Environ()
	if os.Getenv("GH_TOKEN") == "" && repo != "" {
		var r rpc.IdentityTokenResult
		if err := g.call(rpc.MethodIdentityToken, rpc.IdentityParams{Target: repo}, &r); err == nil && r.Token != "" {
			env = append(env, "GH_TOKEN="+r.Token)
		}
	}
	target := repo
	if c.number != "" {
		target += "#" + c.number
	}
	record := func(decision string, code int) {
		// Only the command words are kept, not flag values, so a body or token
		// passed as a flag does not land in the feed.
		recordActivity(g, "jobshop gh", rpc.ActivityRecordParams{
			Action: c.action, Repo: repo, Target: target, Decision: decision, ExitCode: code,
			Command: "gh " + strings.Join(p.words, " "),
		}, stderr)
	}
	if c.action != "" {
		detail := c.body
		if detail == "" && c.bodyFile != "" && c.bodyFile != "-" {
			if b, err := os.ReadFile(c.bodyFile); err == nil {
				detail = string(b)
			}
		}
		if dec, err := checkGuard(g, "jobshop gh", "not run", rpc.GuardParams{Action: c.action, Target: target, Detail: detail, Extra: extra}); err != nil {
			warn(stderr, err.Error())
			if dec != "" {
				record(dec, 1)
			}
			return 1
		}
	}
	if p.key != "" {
		code := runGHKeyed(g, gh, env, c, p, repo, stdin, stdout, stderr)
		record(domain.GuardAllow, code)
		return code
	}
	cmd := exec.Command(gh, p.args...)
	cmd.Stdin, cmd.Stdout, cmd.Stderr, cmd.Env = stdin, stdout, stderr, env
	code := 0
	if err := cmd.Run(); err != nil {
		var ee *exec.ExitError
		if !errors.As(err, &ee) {
			warn(stderr, "jobshop gh: "+err.Error())
			return 1
		}
		code = ee.ExitCode()
	}
	if c.action != "" {
		record(domain.GuardAllow, code)
	}
	return code
}

// warn writes a line to stderr; there is nowhere to report a failed write.
func warn(w io.Writer, msg string) { _, _ = fmt.Fprintln(w, msg) }
