package workflow

import (
	"slices"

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
