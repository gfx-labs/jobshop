package hooks

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/goccy/go-yaml"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/execution/automation"
	"github.com/gfx-labs/jobshop/pkg/pack"
	packcue "github.com/gfx-labs/jobshop/pkg/pack/cue"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// Program pins loaded source, credentials, authority, and the prompt asset root.
type Program struct {
	engine *automation.Engine
	entry  string
	root   string
	digest string
	// authority is digest without the configuration around the callback:
	// a run pins it so unrelated reloads do not strand the run.
	authority string
	secrets   []string
}

// LoadPrograms loads callbacks and binds source identity to configured host authority.
func LoadPrograms(ctx context.Context, cfg *config.Config, root config.Root) (map[string]*Program, error) {
	options := automation.Options{AllowHTTP: cfg.Automation.HTTP, AllowShell: cfg.Automation.Shell, ShellDir: root.Dir, Auth: map[string]automation.Credential{}, Observe: observeHookCall, Replay: replayHookCall}
	// Controller-side shell runs as the controller with its environment
	// (systemctl --user needs XDG_RUNTIME_DIR). Step functions do not get it.
	options.ShellEnv = os.Environ()
	secrets := []string{}
	options.Limits.Steps = cfg.Automation.MaxSteps
	if cfg.Automation.GitHub {
		options.GitHub = hookGitHubClient
	}
	if cfg.Automation.Linear {
		options.Linear = hookLinearClient
	}
	options.Tickets, options.Now = hookTickets, hookNow
	options.Limits.OutputBytes = cfg.Automation.OutputBytes
	if cfg.Automation.Timeout != "" {
		options.Limits.Duration, _ = time.ParseDuration(cfg.Automation.Timeout)
	}
	for name, credential := range cfg.Automation.Credentials {
		value, err := config.ReadSecret(ctx, credential.Secret.In(root.Dir))
		if err != nil {
			return nil, fmt.Errorf("automation credential %s: could not read secret", name)
		}
		secret := strings.TrimSpace(string(value))
		if secret == "" {
			return nil, fmt.Errorf("automation credential %s: empty secret", name)
		}
		options.Auth[name] = automation.Credential{Origins: credential.Origins, Headers: map[string]string{credential.Header: credential.Prefix + secret}, Secrets: []string{secret}}
		secrets = append(secrets, secret)
	}
	if cfg.Jev.Enabled {
		value, err := config.ReadSecret(ctx, cfg.Jev.APIKey.In(root.Dir))
		if err != nil {
			return nil, errors.New("jev: could not read API key")
		}
		key := strings.TrimSpace(string(value))
		if key == "" {
			return nil, errors.New("jev: empty API key")
		}
		options.Jev = automation.JevOptions{Enabled: true, Endpoint: cfg.Jev.Endpoint, APIKey: key}
		secrets = append(secrets, key)
	}
	entries := []string{}
	for _, e := range cfg.ScriptEntries() {
		entries = append(entries, e.Entry)
	}
	programs := map[string]*Program{}
	for _, entry := range slices.Sorted(slices.Values(entries)) {
		if entry == "" || programs[entry] != nil {
			continue
		}
		file, fn, ok := strings.Cut(entry, ":")
		if !ok || fn == "" {
			return nil, fmt.Errorf("hook %q: expected file.star:function", entry)
		}
		if !filepath.IsAbs(file) {
			file = filepath.Join(root.Dir, file)
		}
		dir, local := filepath.Dir(file), filepath.Base(file)+":"+fn
		engine, err := automation.Load(ctx, dir, []string{local}, options)
		if err != nil {
			return nil, fmt.Errorf("hook %s: %w", entry, err)
		}
		digest, err := hookManifestDigest(cfg, root, entry, dir, engine.Digest(), options, true)
		if err != nil {
			return nil, err
		}
		authority, err := hookManifestDigest(cfg, root, entry, dir, engine.Digest(), options, false)
		if err != nil {
			return nil, err
		}
		programs[entry] = &Program{engine: engine, entry: local, root: dir, digest: digest, authority: authority, secrets: secrets}
	}
	return programs, nil
}

// Source bytes alone do not identify a callback's scope or host authority.
// Without surroundings, owners, instances and the pool and workflow maps
// are left out; a run pins its reference scope separately (RunScope).
func hookManifestDigest(cfg *config.Config, root config.Root, entry, dir, modules string, options automation.Options, surroundings bool) (string, error) {
	rootDir, err := filepath.Abs(root.Dir)
	if err != nil {
		return "", err
	}
	assetDir, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	resolvedRoot, err := filepath.EvalSymlinks(rootDir)
	if err != nil {
		return "", err
	}
	resolvedAsset, err := filepath.EvalSymlinks(assetDir)
	if err != nil {
		return "", err
	}
	owners := map[string]any{}
	for name, w := range cfg.Workflows {
		if w.OnStart == entry || w.OnStepCompleted == entry {
			owners["workflows."+name] = w
		}
	}
	for name, tr := range cfg.Triggers {
		if tr.Handler == entry || slices.ContainsFunc(tr.When.Scan, func(s config.ScanSignal) bool { return s.Script == entry }) {
			owners["triggers."+name] = tr
		}
	}
	for i, h := range cfg.Hooks {
		if h.Handler == entry {
			owners["hooks."+strconv.Itoa(i)] = h
		}
	}
	credentials := map[string]string{}
	pools, workflows := map[string]string{}, map[string]string{}
	for name, pool := range cfg.Pools {
		pools[name] = pool.Project
	}
	for name, workflow := range cfg.Workflows {
		workflows[name] = workflow.Project
	}
	for name, credential := range options.Auth {
		data, err := json.Marshal(credential)
		if err != nil {
			return "", err
		}
		credentials[name] = hookKey(string(data))
	}
	manifest := struct {
		Version           int
		Root              string
		AssetRoot         string
		ResolvedRoot      string
		ResolvedAssetRoot string
		Entry             string
		Modules           string
		Owners            map[string]any
		Instances         []pack.Instance
		Pools             map[string]string
		Workflows         map[string]string
		Automation        config.Automation
		Jev               config.Jev
		Credentials       map[string]string
		JevKey            string
	}{1, rootDir, assetDir, resolvedRoot, resolvedAsset, entry, modules, owners, append([]pack.Instance{}, cfg.Instances...), pools, workflows, cfg.Automation, cfg.Jev, credentials, hookKey(options.Jev.APIKey)}
	if !surroundings {
		manifest.Version, manifest.Owners, manifest.Instances, manifest.Pools, manifest.Workflows = 2, nil, nil, nil, nil
	}
	// Match the last-good serializer's empty collection normalization.
	encoded, err := yaml.Marshal(manifest)
	if err != nil {
		return "", err
	}
	var canonical map[string]any
	if err := yaml.Unmarshal(encoded, &canonical); err != nil {
		return "", err
	}
	data, err := json.Marshal(canonical)
	if err != nil {
		return "", err
	}
	return hookKey(string(data)), nil
}

// WorkflowDigest is the full manifest pin of runs started before RunPin.
func WorkflowDigest(programs map[string]*Program, w config.Workflow) string {
	a, b := programs[w.OnStart], programs[w.OnStepCompleted]
	if a == nil || b == nil {
		return ""
	}
	return a.digest + ":" + b.digest
}

// runPinPrefix marks a RunPin, so a pinned run cannot match the legacy form.
const runPinPrefix = "run2:"

// ScopedRunPin reports whether pinned is a RunPin, whose run must carry
// the reference scope it accepted at start.
func ScopedRunPin(pinned string) bool { return strings.HasPrefix(pinned, runPinPrefix) }

// RunPin pins a callback workflow run to its owner and the owner's pack
// instance, selectors, code, roots and host grants. Its reference scope is
// pinned separately in the run.
func RunPin(programs map[string]*Program, cfg *config.Config, name string) string {
	w := cfg.Workflows[name]
	a, b := programs[w.OnStart], programs[w.OnStepCompleted]
	if a == nil || b == nil {
		return ""
	}
	// Host-level workflows belong to no instance: both stay empty.
	var path, prefix string
	for _, in := range cfg.Instances {
		if slices.Contains(in.Workflows, name) {
			path, prefix = in.Path, in.Prefix
			break
		}
	}
	data, err := json.Marshal([]string{name, w.Project, path, prefix, w.OnStart, w.OnStepCompleted, a.authority, b.authority})
	if err != nil {
		return ""
	}
	return runPinPrefix + hookKey(string(data))
}

// RunPinned reports whether the active configuration still runs pinned for
// workflow name: the RunPin, or the full manifest of an older run.
func RunPinned(programs map[string]*Program, cfg *config.Config, name, pinned string) bool {
	w, ok := cfg.Workflows[name]
	if !ok || pinned == "" {
		return false
	}
	if ScopedRunPin(pinned) {
		return RunPin(programs, cfg, name) == pinned
	}
	return WorkflowDigest(programs, w) == pinned
}

// FollowsLive reports whether runs of callback workflow name follow the
// live callbacks (JOB-188): the default, unless the workflow sets
// pin_callbacks. A workflow that is not a loaded callback workflow never
// follows, so its runs fail as they always did.
func FollowsLive(cfg *config.Config, name string) bool {
	w, ok := cfg.Workflows[name]
	return ok && w.OnStart != "" && !w.PinCallbacks
}

// RunAllowed reports whether a run recorded under pin may run its
// callbacks now: its workflow follows the live callbacks, or the active
// configuration still matches the pin (RunPinned).
func RunAllowed(programs map[string]*Program, cfg *config.Config, name, pinned string) bool {
	return FollowsLive(cfg, name) || RunPinned(programs, cfg, name, pinned)
}

// LiveEntry is the callback an invocation calls under the active
// configuration. A run that follows the live callbacks calls its workflow's
// current on_start or on_step_completed, even when the invocation was
// queued under a name an edit has since renamed. Any other invocation
// calls the entry it recorded.
func LiveEntry(cfg *config.Config, in Invocation) string {
	if in.Run == "" || in.RunInput == nil || !FollowsLive(cfg, in.RunInput.Workflow) {
		return in.Entry
	}
	w := cfg.Workflows[in.RunInput.Workflow]
	if in.Step == "" {
		return w.OnStart
	}
	return w.OnStepCompleted
}

// DefaultOutputBytes bounds a step's structured output when
// automation.output_bytes is unset.
const DefaultOutputBytes = 1 << 20

// CheckStepOutput validates a finished step's structured output: its size
// against limit (0 is DefaultOutputBytes) and, when the step declared one,
// its JSON Schema. Schema evaluation is pack/cue's.
func CheckStepOutput(limit int, schema, output map[string]any) error {
	data, err := json.Marshal(output)
	if err != nil {
		return err
	}
	if limit == 0 {
		limit = DefaultOutputBytes
	}
	if len(data) > limit {
		return fmt.Errorf("step output exceeds %d bytes", limit)
	}
	return packcue.CheckSchema(schema, output, true)
}

// DecodeJSON keeps structured numeric inputs exact across durable recovery.
func DecodeJSON(data []byte, out any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	return decoder.Decode(out)
}

// Digest identifies the accepted source and authority manifest.
func (p *Program) Digest() string { return p.digest }

// Prompt resolves prompt files within the accepted program's asset root.
func (p *Program) Prompt(action automation.Action) (string, error) {
	if action.PromptFile == "" {
		if strings.TrimSpace(action.Prompt) == "" {
			return "", errors.New("step prompt must not be blank")
		}
		return action.Prompt, nil
	}
	root, err := os.OpenRoot(p.root)
	if err != nil {
		return "", err
	}
	defer func() { _ = root.Close() }()
	file, err := root.Open(action.PromptFile)
	if err != nil {
		return "", err
	}
	defer func() { _ = file.Close() }()
	info, err := file.Stat()
	if err != nil {
		return "", err
	}
	if !info.Mode().IsRegular() {
		return "", errors.New("prompt_file must be a regular file")
	}
	data, err := io.ReadAll(io.LimitReader(file, (1<<20)+1))
	if err != nil {
		return "", err
	}
	if len(data) > 1<<20 {
		return "", errors.New("prompt_file exceeds 1 MiB")
	}
	return string(data), nil
}

// Resume marks only safely replayable work for retry. The host then resumes its run.
func (c *Engine) Resume(ctx context.Context, run, workflow, digest string) (string, error) {
	col, err := c.store.Collection(ctx, hookInvocations)
	if err != nil {
		return "", err
	}
	records, err := col.List(ctx, store.RecordFilter{Where: map[string]string{"run": run}, States: []string{"failed", "retry"}, Order: store.OrderCreatedDesc, Limit: 1})
	if err != nil || len(records) == 0 {
		return "", err
	}
	rec := records[0]
	var in Invocation
	if err := DecodeJSON(rec.Value, &in); err != nil {
		return "", err
	}
	runtime := c.host.CurrentHooks()
	if runtime.Programs[LiveEntry(runtime.Config, in)] == nil || !RunAllowed(runtime.Programs, runtime.Config, workflow, digest) {
		return "", errors.New("restore the pinned hook configuration before resuming")
	}
	calls, err := c.store.Collection(ctx, hookCalls)
	if err != nil {
		return "", err
	}
	observed, err := calls.List(ctx, store.RecordFilter{Where: map[string]string{"invocation": rec.Key}, Limit: 10000})
	if err != nil {
		return "", err
	}
	for _, call := range observed {
		var record hookCallRecord
		if err := DecodeJSON(call.Value, &record); err != nil {
			return "", err
		}
		if call.State != "completed" || record.Observation.Redacted {
			return "", errors.New("external outcome is unknown, failed, or redacted: reconcile it before retrying this invocation")
		}
	}
	// Retry survives a crash before the run resumes. Enqueue refreshes its read set.
	rec.State = "retry"
	if _, err := col.Update(ctx, rec); err != nil {
		return "", err
	}
	return rec.Key, nil
}
