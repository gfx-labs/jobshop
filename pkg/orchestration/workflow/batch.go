package workflow

import (
	"fmt"
	"slices"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/domain"
)

// batchProgress folds member runs in order so we stop reading steps once activity is known.
type batchProgress struct {
	members, done       int
	started, needsHuman bool
}

func (b batchProgress) decision(cur string) string {
	switch {
	case b.members == 0:
		return cur
	case b.done == b.members:
		return domain.BatchDone
	case b.needsHuman:
		return domain.BatchNeedsHuman
	case b.started:
		return domain.BatchRunning
	default:
		return domain.BatchOpen
	}
}

// BatchState derives the parent state, loading steps only until activity is known.
func BatchState(cur string, kids []domain.Ticket, stepsOf func(string) ([]domain.Ticket, error)) (string, error) {
	progress := batchProgress{started: cur != domain.BatchOpen}
	for _, k := range kids {
		if k.Kind != domain.KindRun {
			continue
		}
		rf, err := domain.DecodeFields[domain.RunFields](k)
		if err != nil {
			return "", err
		}
		progress.members++
		if k.Status == domain.StatusClosed {
			if rf.State != domain.RunDone {
				return domain.BatchFailed, nil
			}
			progress.done++
			progress.started = true
		} else if rf.State == domain.RunNeedsHuman {
			progress.needsHuman = true
		}
		if !progress.started {
			steps, err := stepsOf(k.ID)
			if err != nil {
				return "", err
			}
			progress.started = slices.ContainsFunc(steps, func(s domain.Ticket) bool { return s.Status != domain.StatusOpen || s.Holder != "" })
		}
	}
	return progress.decision(cur), nil
}

// PlanBatch normalizes issue numbers and validates dependency chains before
// any member runs are prepared.
func PlanBatch(key string, raw, order []string) (domain.BatchFields, error) {
	if key == "" {
		return domain.BatchFields{}, fmt.Errorf("%w: batch: key is required", domain.ErrInvalid)
	}
	if len(raw) == 0 {
		return domain.BatchFields{}, fmt.Errorf("%w: batch: issues are required", domain.ErrInvalid)
	}
	issues := make([]string, len(raw))
	for i, n := range raw {
		n = strings.TrimPrefix(strings.TrimSpace(n), "#")
		if n == "" || slices.Contains(issues[:i], n) {
			return domain.BatchFields{}, fmt.Errorf("%w: batch: empty or repeated issue %q", domain.ErrInvalid, raw[i])
		}
		issues[i] = n
	}
	pairs, err := parseOrder(order, issues)
	if err != nil {
		return domain.BatchFields{}, err
	}
	return domain.BatchFields{Key: key, Issues: issues, Order: pairs, State: domain.BatchOpen}, nil
}

// parseOrder turns "a>b>c" chains into [a b] [b c] pairs. Every issue named
// must be in issues.
func parseOrder(order, issues []string) ([][2]string, error) {
	var pairs [][2]string
	for _, chain := range order {
		parts := strings.Split(chain, ">")
		if len(parts) < 2 {
			return nil, fmt.Errorf("%w: order %q: want a>b", domain.ErrInvalid, chain)
		}
		for i := range parts {
			parts[i] = strings.TrimSpace(parts[i])
			if !slices.Contains(issues, parts[i]) {
				return nil, fmt.Errorf("%w: order %q: issue %q is not in the batch", domain.ErrInvalid, chain, parts[i])
			}
		}
		for i := 1; i < len(parts); i++ {
			if parts[i-1] == parts[i] {
				return nil, fmt.Errorf("%w: order %q: issue %s after itself", domain.ErrInvalid, chain, parts[i])
			}
			p := [2]string{parts[i-1], parts[i]}
			if !slices.Contains(pairs, p) {
				pairs = append(pairs, p)
			}
		}
	}
	return pairs, nil
}

// OrderMembers sorts a batch snapshot by the issue order at start.
func OrderMembers(b domain.Ticket, kids []domain.Ticket) error {
	f, err := domain.DecodeFields[domain.BatchFields](b)
	if err != nil {
		return err
	}
	rank := func(t domain.Ticket) int {
		if rf, err := domain.DecodeFields[domain.RunFields](t); err == nil {
			if i := slices.Index(f.Issues, strings.TrimPrefix(rf.Key, "issue-")); i >= 0 {
				return i
			}
		}
		return len(f.Issues)
	}
	slices.SortStableFunc(kids, func(x, y domain.Ticket) int { return rank(x) - rank(y) })
	return nil
}

// Member holds a batch member's run and step snapshots.
type Member struct {
	Run   domain.Ticket
	Steps []domain.Ticket
}

// BlockedBy lists the issues whose open steps block each current step.
func BlockedBy(runs []Member, edgesOf func(string) ([]domain.Edge, error)) (map[string][]string, error) {
	issueOf := map[string]string{} // open step id -> issue
	for _, r := range runs {
		rf, err := domain.DecodeFields[domain.RunFields](r.Run)
		if err != nil {
			return nil, err
		}
		for _, s := range r.Steps {
			if s.Status != domain.StatusClosed {
				issueOf[s.ID] = strings.TrimPrefix(rf.Key, "issue-")
			}
		}
	}
	blocked := map[string][]string{}
	for _, r := range runs {
		cur := currentStep(r.Steps)
		if cur == nil || r.Run.Status == domain.StatusClosed {
			continue
		}
		edges, err := edgesOf(cur.ID)
		if err != nil {
			return nil, err
		}
		for _, e := range edges {
			if e.From != cur.ID || !e.Kind.Blocking() {
				continue
			}
			if n, ok := issueOf[e.To]; ok && !slices.Contains(blocked[r.Run.ID], n) {
				blocked[r.Run.ID] = append(blocked[r.Run.ID], n)
			}
		}
	}
	return blocked, nil
}

// currentStep is the first step not closed done or skipped, or nil.
func currentStep(steps []domain.Ticket) *domain.Ticket {
	for i := range steps {
		if !domain.StepFinished(steps[i]) {
			return &steps[i]
		}
	}
	return nil
}
