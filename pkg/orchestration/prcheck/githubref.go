package prcheck

import (
	"context"
	"encoding/json"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// RepoBackfill prepares metadata changes to a legacy run and its steps and
// escalations. The controller applies them against the original revisions.
func RepoBackfill(ctx context.Context, st store.Store, cfg *config.Config, run domain.Ticket) ([]domain.Ticket, error) {
	f, err := domain.DecodeFields[domain.RunFields](run)
	if err != nil {
		return nil, nil
	}
	repo := cfg.Workflows[f.Workflow].Repo
	if repo == "" {
		return nil, nil
	}
	meta, ok := withRepo(run.Meta, repo)
	if !ok {
		return nil, nil
	}
	steps, err := store.Children(ctx, st, run.ID)
	if err != nil {
		return nil, err
	}
	esc, err := st.List(ctx, store.Filter{MetaPack: domain.MetaRun, MetaKey: "id", MetaValue: run.ID})
	if err != nil {
		return nil, err
	}
	run.Meta = meta
	updates := []domain.Ticket{run}
	for _, t := range append(steps, esc...) {
		if mb, ok := withRepo(t.Meta, repo); ok {
			t.Meta = mb
			updates = append(updates, t)
		}
	}
	return updates, nil
}

// withRepo sets meta.github.repo when meta.github exists and has none.
func withRepo(meta json.RawMessage, repo string) (json.RawMessage, bool) {
	var m map[string]map[string]any
	if len(meta) == 0 || json.Unmarshal(meta, &m) != nil {
		return nil, false
	}
	g := m["github"]
	if g == nil || g["repo"] != nil {
		return nil, false
	}
	g["repo"] = repo
	mb, err := json.Marshal(m)
	return mb, err == nil
}
