package knowledge

import (
	"context"
	"fmt"
	"path"
	"regexp"
	"strconv"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// LearningFilters validates a kind pattern and normalizes the scope.
// An omitted scope matches every scope, not just global.
func LearningFilters(kind, scopeName string) (scopeFilter string, glob bool, err error) {
	glob = strings.ContainsAny(kind, "*?[")
	if glob {
		if _, err := path.Match(kind, ""); err != nil {
			return "", false, fmt.Errorf("%w: kind %q: %w", domain.ErrInvalid, kind, err)
		}
	}
	if scopeName != "" {
		scopeFilter, err = domain.ParseScope(scopeName)
	}
	return scopeFilter, glob, err
}

// QueryLearnings handles the glob and scope syntax of learn list.
func QueryLearnings(ctx context.Context, st Store, f store.LearningFilter) ([]domain.Learning, error) {
	kind, limit := f.Kind, f.Limit
	scope, glob, err := LearningFilters(f.Kind, f.Scope)
	if err != nil {
		return nil, err
	}
	f.Scope = scope
	// A glob kind (#524) is matched here: fetch without it, then filter.
	if glob {
		f.Kind, f.Limit = "", store.DefaultLimit
	}
	ls, err := ListLearnings(ctx, st, f)
	if err != nil || !glob {
		return ls, err
	}
	if limit <= 0 {
		limit = store.DefaultLimit
	}
	out := []domain.Learning{}
	for _, l := range ls {
		if domain.Glob(kind, l.Kind) && len(out) < limit {
			out = append(out, l)
		}
	}
	return out, nil
}

// learnCite finds "learning 12", "learnings #12, #14 and 15", "learning ids
// 12 13". Group 1 is the list of numbers.
var learnCite = regexp.MustCompile(`(?i)\blearnings?(?:\s+ids?)?\s*[:#]?\s*#?(\d+(?:(?:\s*(?:,|&|\band\b)\s*|\s+)#?\d+)*)`)

var digits = regexp.MustCompile(`\d+`)

// CitedLearnings returns the learning ids that texts name.
func CitedLearnings(texts []string) map[int64]bool {
	out := map[int64]bool{}
	for _, text := range texts {
		for _, m := range learnCite.FindAllStringSubmatch(text, -1) {
			for _, d := range digits.FindAllString(m[1], -1) {
				if id, err := strconv.ParseInt(d, 10, 64); err == nil {
					out[id] = true
				}
			}
		}
	}
	return out
}

// LearningUpdate describes one change applied to a group of learnings.
type LearningUpdate struct {
	IDs         []int64
	Status, PR  string
	DuplicateOf int64
}

// Plan checks the whole batch before any writes. Duplicates go through
// MarkDuplicates, which validates the target and prevents chains.
func (p LearningUpdate) Plan(ctx context.Context, st Store) ([]domain.Learning, error) {
	if len(p.IDs) == 0 {
		return nil, fmt.Errorf("%w: learn update needs at least one id", domain.ErrInvalid)
	}
	hasPR := strings.TrimSpace(p.PR) != ""
	if p.DuplicateOf != 0 {
		if p.Status != "" || hasPR {
			return nil, fmt.Errorf("%w: --duplicate-of cannot be combined with --status or --pr", domain.ErrInvalid)
		}
		return nil, nil
	}
	if p.Status == domain.LearningDuplicate {
		return nil, fmt.Errorf("%w: use --duplicate-of <id> to mark duplicates", domain.ErrInvalid)
	}
	if p.Status == "" && !hasPR {
		return nil, fmt.Errorf("%w: learn update needs --status, --pr or --duplicate-of", domain.ErrInvalid)
	}
	// Validate the whole batch before writing any updates.
	out := make([]domain.Learning, 0, len(p.IDs))
	for _, id := range p.IDs {
		l, err := GetLearning(ctx, st, id)
		if err != nil {
			return nil, err
		}
		if l.Status == domain.LearningDuplicate && p.Status != domain.LearningOpen {
			return nil, fmt.Errorf("%w: learning %d is a duplicate of %d: update %d instead, or reopen it with --status open", domain.ErrInvalid, id, l.DuplicateOf, l.DuplicateOf)
		}
		if p.Status != "" {
			l.Status = p.Status
		}
		if hasPR {
			l.PR = p.PR
		}
		if l.Status == domain.LearningRejected && strings.TrimSpace(l.PR) == "" {
			return nil, fmt.Errorf("%w: learning %d: rejected needs --pr", domain.ErrInvalid, id)
		}
		out = append(out, l)
	}
	return out, nil
}

// MergedPR groups applied learnings for one curator gate baseline.
type MergedPR struct {
	PR  string
	IDs []int64
}

// MergedPRs preserves the first-seen PR order. Local memory edits are
// recorded by memory.write, not by a PR merge.
func MergedPRs(ls []domain.Learning) []MergedPR {
	var out []MergedPR
	indexes := make(map[string]int)
	for _, l := range ls {
		if l.PR == "" || IsMemoryRef(l.PR) {
			continue
		}
		i, ok := indexes[l.PR]
		if !ok {
			i = len(out)
			indexes[l.PR] = i
			out = append(out, MergedPR{PR: l.PR})
		}
		out[i].IDs = append(out[i].IDs, l.ID)
	}
	return out
}
