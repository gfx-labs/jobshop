package cli

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// identityCmd exposes the controller's identities (#200).
type identityCmd struct {
	List          identityListCmd          `cmd:"" help:"List identities and who may act as them (admin)."`
	Check         identityCheckCmd         `cmd:"" help:"Show which identity covers a repo or team and obtain a credential to prove it works (admin)."`
	Token         identityTokenCmd         `cmd:"" help:"Print a token for a repo (owner/name) or Linear team key, as the identity that covers it."`
	GitCredential identityGitCredentialCmd `cmd:"" name:"git-credential" help:"git credential helper: get returns an installation token for the repo in the request. Set credential.useHttpPath=true."`
}

type identityListCmd struct{}

func (identityListCmd) Run(g *Globals) error { return g.call(rpc.MethodIdentityList, nil, nil) }

type identityCheckCmd rpc.IdentityParams

func (c identityCheckCmd) Run(g *Globals) error {
	return g.call(rpc.MethodIdentityCheck, rpc.IdentityParams(c), nil)
}

type identityTokenCmd rpc.IdentityParams

func (c identityTokenCmd) Run(g *Globals) error {
	var r rpc.IdentityTokenResult
	if err := g.call(rpc.MethodIdentityToken, rpc.IdentityParams(c), &r); err != nil {
		return err
	}
	_, err := fmt.Fprintln(stdout, r.Token)
	return err
}

type identityGitCredentialCmd struct {
	Op string `arg:"" help:"get, store or erase (git passes it)."`
}

func (c identityGitCredentialCmd) Run(g *Globals) error {
	if c.Op != "get" {
		// Tokens are minted per request; nothing to store or erase.
		_, _ = io.Copy(io.Discard, stdin)
		return nil
	}
	req := parseCredential(stdin)
	repo, ok := credentialRepo(req)
	if !ok {
		// Not ours: let git try the next helper.
		return nil
	}
	var r rpc.IdentityTokenResult
	if err := g.call(rpc.MethodIdentityToken, rpc.IdentityParams{Target: repo}, &r); err != nil {
		return err
	}
	_, err := fmt.Fprintf(stdout, "username=x-access-token\npassword=%s\n", r.Token)
	return err
}

func parseCredential(r io.Reader) map[string]string {
	m := map[string]string{}
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		line := sc.Text()
		if line == "" {
			break
		}
		if k, v, ok := strings.Cut(line, "="); ok {
			m[k] = v
		}
	}
	return m
}

// credentialRepo returns owner/repo from a github.com https request. git
// sends path only with credential.useHttpPath; without it every repo
// would share one token, which cannot work across identities.
func credentialRepo(m map[string]string) (string, bool) {
	if m["protocol"] != "https" || m["host"] != "github.com" {
		return "", false
	}
	p := strings.TrimSuffix(strings.Trim(m["path"], "/"), ".git")
	parts := strings.Split(p, "/")
	if len(parts) < 2 || parts[0] == "" || parts[1] == "" {
		return "", false
	}
	return parts[0] + "/" + strings.TrimSuffix(parts[1], ".git"), true
}

// Outbound secret check (#574): jobshop gh and jobshop linear writes are
// scanned before anything is sent. The controller scans them (secret.scan)
// so the host's redact rules apply (#578); the CLI loads no config. A
// finding refuses the write with the rule and line, never the secret, and
// nothing is rewritten: the agent fixes its text. Only read when the
// command writes.

// allowSecretsFlag skips the check; only admin callers may pass it.
const allowSecretsFlag = "--allow-secret-findings"

// outText is one piece of outbound text and where it came from, for the
// refusal message.
type outText struct {
	from string
	text string
}

// secretFindings asks the controller to scan texts and returns one line
// per finding, naming the rule and where; "" when clean.
func secretFindings(g *Globals, texts []outText) (string, error) {
	p := rpc.SecretScanParams{Texts: make([]rpc.SecretText, 0, len(texts))}
	for _, t := range texts {
		if t.text != "" {
			p.Texts = append(p.Texts, rpc.SecretText{From: t.from, Text: t.text})
		}
	}
	if len(p.Texts) == 0 {
		return "", nil
	}
	var r rpc.SecretScanResult
	if err := g.call(rpc.MethodSecretScan, p, &r); err != nil {
		return "", fmt.Errorf("secret scan: %w", err)
	}
	var b strings.Builder
	for _, f := range r.Findings {
		fmt.Fprintf(&b, "  %s: rule %s, line %d\n", f.From, f.Rule, f.Line)
	}
	return b.String(), nil
}

// allowSecrets checks that the caller is admin, for allowSecretsFlag.
func allowSecrets(g *Globals) error {
	var w rpc.Whoami
	if err := g.call(rpc.MethodWhoami, nil, &w); err != nil {
		return fmt.Errorf("%s: %w", allowSecretsFlag, err)
	}
	if !w.Admin {
		return fmt.Errorf("%s is for admin callers only", allowSecretsFlag)
	}
	return nil
}

// checkOut refuses a write whose texts hold a secret finding, unless
// allow is set by an admin caller. what names the command for the error.
func checkOut(g *Globals, what string, allow bool, texts ...outText) error {
	found, err := secretFindings(g, texts)
	if err != nil {
		return fmt.Errorf("%s: %w", what, err)
	}
	if found == "" {
		return nil
	}
	if !allow {
		return fmt.Errorf("%s: refused, the text looks like it holds a secret; remove it and retry (not sent):\n%s", what, strings.TrimRight(found, "\n"))
	}
	return allowSecrets(g)
}

// checkGuard asks the controller's guardrail hooks before an outside write.
// On refusal it returns the non-allow decision and a formatted error; on
// transport failure decision is empty (fail closed).
func checkGuard(g *Globals, what, verb string, p rpc.GuardParams) (string, error) {
	var r rpc.GuardResult
	if err := g.call(rpc.MethodGuard, p, &r); err != nil {
		return "", fmt.Errorf("%s: guard %s: %w (%s)", what, p.Action, err, verb)
	}
	if r.Decision != domain.GuardAllow {
		msg := fmt.Sprintf("%s: guard %s %s: %s: %s (%s)", what, p.Action, p.Target, r.Decision, r.Reason, verb)
		if r.Ticket != "" {
			msg += "; waiting on " + r.Ticket
		}
		return r.Decision, errors.New(msg)
	}
	return r.Decision, nil
}

// recordActivity adds an outside call to the activity feed. A failure only
// warns: the call already happened (or was refused) and must report its own result.
func recordActivity(g *Globals, what string, p rpc.ActivityRecordParams, errW io.Writer) {
	if err := g.call(rpc.MethodActivityRecord, p, &struct{}{}); err != nil {
		warn(errW, what+": activity record: "+err.Error())
	}
}

// ghOutText is the text a gh write sends: -b/--body, -t/--title,
// -F/--body-file (pr, issue), -f/-F/--field/--raw-field values (api) and
// --input. "-" (stdin) is read from in and returned so it can be passed on.
func ghOutText(args []string, in io.Reader) ([]outText, []byte, error) {
	return ghOutTextParsed(parseGHArgs(args), in)
}

func ghOutTextParsed(p ghParsed, in io.Reader) ([]outText, []byte, error) {
	api := len(p.words) > 0 && p.words[0] == "api"
	var out []outText
	add := func(from string, vals []string) {
		for _, v := range vals {
			out = append(out, outText{from, v})
		}
	}
	add("--body", append(p.flags["-b"], p.flags["--body"]...))
	add("--title", append(p.flags["-t"], p.flags["--title"]...))
	var stdin []byte
	read := func(from, path string) error {
		var b []byte
		var err error
		if path == "-" {
			if stdin == nil {
				if stdin, err = io.ReadAll(in); err != nil {
					return err
				}
			}
			b = stdin
		} else if b, err = readInputFile(path, nil); err != nil {
			return fmt.Errorf("%s %s: %w", from, path, err)
		}
		out = append(out, outText{from, string(b)})
		return nil
	}
	files := p.flags["--body-file"]
	if !api {
		files = append(files, p.flags["-F"]...)
	}
	for _, f := range files {
		if err := read("--body-file", f); err != nil {
			return nil, nil, err
		}
	}
	for _, f := range p.apiFields {
		k, v, _ := strings.Cut(f.val, "=")
		if path, ok := strings.CutPrefix(v, "@"); ok && (f.name == "-F" || f.name == "--field") {
			if err := read("-F "+k+"=", path); err != nil {
				return nil, nil, err
			}
			continue
		}
		out = append(out, outText{"field " + k, v})
	}
	for _, f := range p.flags["--input"] {
		if err := read("--input", f); err != nil {
			return nil, nil, err
		}
	}
	return out, stdin, nil
}
