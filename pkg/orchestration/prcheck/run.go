// Package prcheck relates GitHub pull requests to workflow runs. It reads
// ticket history and provider data but leaves all writes to the controller.
package prcheck

import (
	"context"
	"iter"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// runComments visits the run first, then its steps in index order. Skip
// unreadable threads without losing the rest of the run's PR references.
func runComments(ctx context.Context, st store.Store, run domain.Ticket) iter.Seq2[domain.Ticket, []domain.Comment] {
	return func(yield func(domain.Ticket, []domain.Comment) bool) {
		steps, err := store.Children(ctx, st, run.ID)
		if err != nil {
			return
		}
		for _, t := range append([]domain.Ticket{run}, steps...) {
			cs, err := store.Comments(ctx, st, t.ID)
			if err == nil && !yield(t, cs) {
				return
			}
		}
	}
}
