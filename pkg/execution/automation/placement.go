package automation

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"go.starlark.net/starlark"
)

// nonemptyStrings reads a Starlark list of nonempty strings.
func nonemptyStrings(list *starlark.List) ([]string, bool) {
	if list == nil {
		return nil, true
	}
	out := make([]string, 0, list.Len())
	for i := 0; i < list.Len(); i++ {
		s, ok := starlark.AsString(list.Index(i))
		if !ok || strings.TrimSpace(s) == "" {
			return nil, false
		}
		out = append(out, s)
	}
	return out, true
}

func checkKeys(m map[string]any, prefix string, allowed ...string) error {
	for k := range m {
		if !slices.Contains(allowed, k) {
			return fmt.Errorf("%s: unknown key %q (want %s)", prefix, k, strings.Join(allowed, ", "))
		}
	}
	return nil
}

// parsePlacement decodes the start_step(placement=...) dict into a
// domain.PlacementSpec and validates it. Resource names are checked against
// the configuration by the controller.
func parsePlacement(d *starlark.Dict, limit int) (*domain.PlacementSpec, error) {
	data, err := FromValue(d, limit)
	if err != nil {
		return nil, fmt.Errorf("start_step: placement: %w", err)
	}
	m := data.(map[string]any)
	if err := checkKeys(m, "start_step: placement", "required", "options", "prefer_for"); err != nil {
		return nil, err
	}
	p := &domain.PlacementSpec{}
	if p.Required, err = anyStrings(m["required"], "placement required"); err != nil {
		return nil, err
	}
	if v, ok := m["prefer_for"]; ok {
		s, isString := v.(string)
		if !isString {
			return nil, errors.New("start_step: placement prefer_for must be a duration string")
		}
		p.PreferFor = s
	}
	options, _ := m["options"].([]any)
	for i, raw := range options {
		o, ok := raw.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("start_step: placement option %d must be a dict", i)
		}
		if err := checkKeys(o, fmt.Sprintf("start_step: placement option %d", i), "pool", "resources", "weight"); err != nil {
			return nil, err
		}
		opt := domain.PlacementOption{}
		opt.Pool, _ = o["pool"].(string)
		if opt.Resources, err = anyStrings(o["resources"], fmt.Sprintf("placement option %d resources", i)); err != nil {
			return nil, err
		}
		if w, ok := o["weight"]; ok {
			n, isInt := w.(int64)
			if !isInt {
				return nil, fmt.Errorf("start_step: placement option %d: weight must be an integer", i)
			}
			opt.Weight = int(n)
		}
		p.Options = append(p.Options, opt)
	}
	if err := p.Validate(); err != nil {
		return nil, fmt.Errorf("start_step: %w", err)
	}
	return p, nil
}

func anyStrings(v any, what string) ([]string, error) {
	if v == nil {
		return nil, nil
	}
	items, ok := v.([]any)
	if !ok {
		return nil, fmt.Errorf("start_step: %s must be a list of nonempty strings", what)
	}
	var out []string
	for _, item := range items {
		s, ok := item.(string)
		if !ok || strings.TrimSpace(s) == "" {
			return nil, fmt.Errorf("start_step: %s must be a list of nonempty strings", what)
		}
		out = append(out, s)
	}
	return out, nil
}

// checkStepFields validates the start_step kwargs that mirror workflow step
// fields via domain.ValidateStepPolicy. It runs after the type and needs
// checks, so a.Type, a.Script, a.RetryPool and a.Needs are final.
func (a *Action) checkStepFields(placement *starlark.Dict, needsResources *starlark.List, maxReviewRounds starlark.Value, limit int) error {
	auto := a.Script != "" || a.Type == domain.StepCommand
	var ok bool
	if a.NeedsResources, ok = nonemptyStrings(needsResources); !ok {
		return errors.New("start_step: needs_resources must be a list of nonempty strings")
	}
	if maxReviewRounds != nil && maxReviewRounds != starlark.None {
		n, isInt := maxReviewRounds.(starlark.Int)
		v, fits := n.Int64()
		if !isInt || !fits || v < 0 || v > math.MaxInt32 {
			return errors.New("start_step: max_review_rounds must be an integer >= 0")
		}
		r := int(v)
		a.MaxReviewRounds = &r
	}
	if err := domain.ValidateStepPolicy(domain.StepPolicy{
		Auto:             auto,
		HasPool:          a.Pool != "",
		HasResources:     len(a.NeedsResources) > 0,
		HasPlacement:     placement != nil,
		HasRetryPool:     a.RetryPool != "",
		MaxReviewRounds:  a.MaxReviewRounds,
		OnRequestChanges: a.OnRequestChanges,
		Needs:            a.Needs,
	}); err != nil {
		return fmt.Errorf("start_step: %w", err)
	}
	if placement != nil {
		var err error
		if a.Placement, err = parsePlacement(placement, limit); err != nil {
			return err
		}
	}
	if a.RetryAfter != "" {
		if !auto {
			return errors.New("start_step: retry_after needs script or type=\"command\"")
		}
		if _, err := domain.ParsePositiveDuration("retry_after", a.RetryAfter); err != nil {
			return fmt.Errorf("start_step: %w", err)
		}
	}
	return nil
}
