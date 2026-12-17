package domain

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// Step execution types (#396, JOB-124).
const (
	StepAgent   = "agent"
	StepCommand = "command"
	StepHTTP    = "http"
	StepScript  = "script"
)

// Step on_restart values: what the controller does with an attempt it was
// running when it stopped.
const (
	OnRestartRetry = "retry"
	OnRestartFail  = "fail"
)

// StepPlacement records a step's placement options. The ticket's pool
// and Resources are the chosen option's; the controller moves the step
// to another option while it is open and unclaimed.
type StepPlacement struct {
	Options  []PlacementOption `json:"options"`
	Chosen   int               `json:"chosen"`
	PreferMS int64             `json:"prefer_ms,omitempty"`
	Since    time.Time         `json:"since,omitzero"`
}

// PlacementOption is one pool a step may run on, with its resource keys,
// weight, and optional static workflow "when" guard (omitted once resolved).
type PlacementOption struct {
	Pool      string   `json:"pool" yaml:"pool"`
	Resources []string `json:"resources,omitempty" yaml:"resources,omitempty"`
	Weight    int      `json:"weight" yaml:"weight"`
	When      string   `json:"when,omitempty" yaml:"when,omitempty"`
}

// Fallback reports whether the step is on an option below the top one.
func (p *StepPlacement) Fallback() bool { return p != nil && p.Chosen > 0 }

// PlacementSpec is the configured placement of an agent step (#409):
// weighted pool options, resource keys every option needs, and prefer_for.
type PlacementSpec struct {
	Required  []string          `json:"required,omitempty" yaml:"required,omitempty"`
	Options   []PlacementOption `json:"options" yaml:"options"`
	PreferFor string            `json:"prefer_for,omitempty" yaml:"prefer_for,omitempty"`
}

// Clone returns a deep copy of p.
func (p *PlacementSpec) Clone() *PlacementSpec {
	if p == nil {
		return nil
	}
	out := *p
	out.Required = slices.Clone(p.Required)
	out.Options = slices.Clone(p.Options)
	for i := range out.Options {
		out.Options[i].Resources = slices.Clone(out.Options[i].Resources)
	}
	return &out
}

// PreferDuration parses PreferFor; 0 when unset or invalid.
func (p *PlacementSpec) PreferDuration() time.Duration {
	d, _ := time.ParseDuration(p.PreferFor)
	return d
}

// Validate checks a PlacementSpec's structural invariants: at least one
// option, non-negative prefer_for, and a nonblank pool on each option.
func (p *PlacementSpec) Validate() error {
	if p == nil || len(p.Options) == 0 {
		return errors.New("placement: at least one option is required")
	}
	if _, err := ParseNonNegativeDuration("placement prefer_for", p.PreferFor); err != nil {
		return err
	}
	for i, o := range p.Options {
		if strings.TrimSpace(o.Pool) == "" {
			return fmt.Errorf("placement option %d: pool is required", i)
		}
	}
	return nil
}

// PlacementResolver supplies environment-specific lookups for ResolvePlacement.
type PlacementResolver struct {
	EvalWhen         func(when string) (bool, error)
	ResolvePool      func(pool string) (string, error)
	ResolveResources func(keys []string) ([]string, error)
	EmptyErr         error
}

// ResolvePlacement builds a StepPlacement from spec: resolves required and
// per-option resources, filters options with EvalWhen, resolves pools,
// merges required keys into every option, and stably sorts by weight desc.
func ResolvePlacement(spec PlacementSpec, r PlacementResolver) (*StepPlacement, error) {
	if len(spec.Options) == 0 {
		return nil, errors.New("placement: at least one option is required")
	}
	prefer, err := ParseNonNegativeDuration("placement prefer_for", spec.PreferFor)
	if err != nil {
		return nil, err
	}
	req, err := r.ResolveResources(spec.Required)
	if err != nil {
		return nil, fmt.Errorf("placement required: %w", err)
	}
	out := make([]PlacementOption, 0, len(spec.Options))
	for i, o := range spec.Options {
		if o.When != "" && r.EvalWhen != nil {
			ok, err := r.EvalWhen(o.When)
			if err != nil {
				return nil, fmt.Errorf("placement option %d: %w", i, err)
			}
			if !ok {
				continue
			}
		}
		pool, err := r.ResolvePool(o.Pool)
		if err != nil {
			return nil, fmt.Errorf("placement option %d: %w", i, err)
		}
		rs, err := r.ResolveResources(o.Resources)
		if err != nil {
			return nil, fmt.Errorf("placement option %d: %w", i, err)
		}
		all := slices.Clone(req)
		for _, k := range rs {
			if !slices.Contains(all, k) {
				all = append(all, k)
			}
		}
		out = append(out, PlacementOption{Pool: pool, Resources: all, Weight: o.Weight})
	}
	if len(out) == 0 {
		if r.EmptyErr != nil {
			return nil, r.EmptyErr
		}
		return nil, errors.New("placement: at least one option is required")
	}
	slices.SortStableFunc(out, func(a, b PlacementOption) int { return b.Weight - a.Weight })
	return &StepPlacement{Options: out, PreferMS: prefer.Milliseconds()}, nil
}

// ParseNonNegativeDuration parses a Go duration >= 0; empty returns 0, nil.
func ParseNonNegativeDuration(name, raw string) (time.Duration, error) {
	if raw == "" {
		return 0, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d < 0 {
		return 0, fmt.Errorf("%s %q: want a Go duration >= 0", name, raw)
	}
	return d, nil
}

// ParsePositiveDuration parses a Go duration > 0; empty returns 0, nil.
func ParsePositiveDuration(name, raw string) (time.Duration, error) {
	if raw == "" {
		return 0, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration", name)
	}
	return d, nil
}

// ValidateOnRestart checks a command step's on_restart policy.
func ValidateOnRestart(v string) error {
	switch v {
	case "", OnRestartRetry, OnRestartFail:
		return nil
	default:
		return fmt.Errorf("on_restart %q must be %s or %s", v, OnRestartRetry, OnRestartFail)
	}
}

// ValidateCommandArgv checks an exec argv: nonempty, nonblank executable,
// and no NUL bytes (exec cannot pass NUL).
func ValidateCommandArgv(argv []string) error {
	if len(argv) == 0 {
		return errors.New("run must be nonempty")
	}
	for _, arg := range argv {
		if strings.ContainsRune(arg, 0) {
			return errors.New("run must not contain NUL bytes")
		}
	}
	if strings.TrimSpace(argv[0]) == "" {
		return errors.New("run executable must be nonblank")
	}
	return nil
}

// ParseCommandArgv converts a command step's run (string, []string or []any)
// to a validated exec argv; a string runs with sh -c.
func ParseCommandArgv(run any) ([]string, error) {
	switch r := run.(type) {
	case string:
		if strings.TrimSpace(r) == "" {
			return nil, errors.New("run must be nonempty")
		}
		if strings.ContainsRune(r, 0) {
			return nil, errors.New("run must not contain NUL bytes")
		}
		return []string{"sh", "-c", r}, nil
	case []string:
		return r, ValidateCommandArgv(r)
	case []any:
		out := make([]string, len(r))
		for i, a := range r {
			out[i] = fmt.Sprint(a)
		}
		return out, ValidateCommandArgv(out)
	case nil:
		return nil, errors.New("run is required")
	default:
		return nil, fmt.Errorf("run must be a string or a list, not %T", run)
	}
}

// StepPolicy holds the step configuration fields whose invariants are
// shared between static workflow steps and callback start_step actions.
type StepPolicy struct {
	Auto             bool
	HasPool          bool
	HasResources     bool
	HasPlacement     bool
	HasRetryPool     bool
	MaxReviewRounds  *int
	OnRequestChanges string
	Needs            []string
}

// ValidateStepPolicy checks shared step policy invariants.
func ValidateStepPolicy(p StepPolicy) error {
	if p.HasPlacement {
		switch {
		case p.Auto:
			return errors.New("placement is for agent steps")
		case p.HasPool || p.HasResources:
			return errors.New("placement replaces pool and needs_resources: set one or the other")
		case p.HasRetryPool:
			return errors.New("retry_pool is for agent steps with a pool")
		}
	}
	if p.HasRetryPool && p.Auto {
		return errors.New("retry_pool is for agent steps with a pool")
	}
	if p.MaxReviewRounds != nil {
		if *p.MaxReviewRounds < 0 {
			return errors.New("max_review_rounds must be >= 0")
		}
		if p.Auto {
			return errors.New("max_review_rounds is for agent steps")
		}
	}
	if p.OnRequestChanges != "" {
		if p.Auto {
			return errors.New("on_request_changes is for agent steps")
		}
		if !slices.Contains(p.Needs, p.OnRequestChanges) {
			return fmt.Errorf("on_request_changes %q must be a step this agent step needs directly", p.OnRequestChanges)
		}
	}
	return nil
}
