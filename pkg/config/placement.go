package config

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/domain"
)

// Placement is a step's weighted pool options (#409).
type Placement = domain.PlacementSpec

// PlacementOption is one pool a step may run on.
type PlacementOption = domain.PlacementOption

// ResolvePlacement fills the options from vars, drops those whose when
// is false, and orders the rest by weight (highest first, ties in
// declaration order). Required keys are added to each option's
// resources. It fails when no option is left.
func (c *Config) ResolvePlacement(w *Workflow, p *Placement, vars map[string]any) (*domain.StepPlacement, error) {
	proj := ""
	return domain.ResolvePlacement(*p, domain.PlacementResolver{
		EvalWhen: func(when string) (bool, error) {
			s, err := w.Render(when, vars)
			if err != nil {
				return false, fmt.Errorf("when: %w", err)
			}
			return EvalWhen(s)
		},
		ResolvePool: func(raw string) (string, error) {
			pool, err := c.ResolvePool(w, raw, vars)
			if err != nil {
				return "", err
			}
			// The step ticket moves between option pools, so they must share a project.
			if pp := c.Pools[pool].Project; proj == "" {
				proj = pp
			} else if pp != proj {
				return "", fmt.Errorf("pool %s is in project %s, not %s", pool, pp, proj)
			}
			return pool, nil
		},
		ResolveResources: func(keys []string) ([]string, error) {
			return c.ResolveResources(w, keys, vars)
		},
		EmptyErr: errors.New("placement: no option's when holds"),
	})
}

// EvalWhen evaluates a filled "A == B" or "A != B". Each side is trimmed
// and may be quoted with ' or ".
func EvalWhen(s string) (bool, error) {
	op := "=="
	a, b, ok := strings.Cut(s, "!=")
	if ok {
		op = "!="
	} else if a, b, ok = strings.Cut(s, "=="); !ok {
		return false, fmt.Errorf("when %q: want A == B or A != B", s)
	}
	unq := func(x string) string {
		x = strings.TrimSpace(x)
		if len(x) >= 2 && (x[0] == '\'' || x[0] == '"') && x[len(x)-1] == x[0] {
			x = x[1 : len(x)-1]
		}
		return x
	}
	eq := unq(a) == unq(b)
	return eq == (op == "=="), nil
}

// checkPlacement checks a step's placement at load.
func (c *Config) checkPlacement(w *Workflow, s *Step) error {
	p := s.Placement
	if err := domain.ValidateStepPolicy(domain.StepPolicy{
		Auto:         s.Auto(),
		HasPool:      s.Pool != "",
		HasResources: len(s.NeedsResources) > 0,
		HasPlacement: true,
	}); err != nil {
		return err
	}
	if err := p.Validate(); err != nil {
		return err
	}
	if err := c.checkStepResources(w, p.Required); err != nil {
		return fmt.Errorf("placement required: %w", err)
	}
	for i, o := range p.Options {
		if err := c.checkStepPool(w, o.Pool); err != nil {
			return fmt.Errorf("placement option %d: %w", i, err)
		}
		if err := c.checkStepResources(w, o.Resources); err != nil {
			return fmt.Errorf("placement option %d: %w", i, err)
		}
		if o.When == "" {
			continue
		}
		if !strings.Contains(o.When, "==") && !strings.Contains(o.When, "!=") {
			return fmt.Errorf("placement option %d: when %q: want A == B or A != B", i, o.When)
		}
		vs, err := refs(o.When)
		if err != nil {
			return fmt.Errorf("placement option %d when: %w", i, err)
		}
		for _, v := range vs {
			if _, ok := w.PackVars[v]; !ok && !slices.Contains(w.Vars, v) {
				return fmt.Errorf("placement option %d: when uses %s, not in workflow vars or pack vars", i, placeholder(v))
			}
		}
	}
	return nil
}
