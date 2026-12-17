package knowledgesvc

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/knowledge"
)

// learnRefPages bounds the open issues and PRs read per repo (100 a page).
const learnRefPages = 10

// ExpireDue is the housekeeping step for automatic learning expiry (JOB-220).
// A failed lookup of open issues and PRs expires nothing.
func (s *Service) ExpireDue(ctx context.Context, cfg *config.Config) {
	after := cfg.Learnings.ExpireAfter.OrZero(config.DefaultLearningExpireAfter)
	if after <= 0 {
		return
	}
	now := s.Now()
	if s.LearningsDue != nil && !s.LearningsDue(now) {
		return
	}
	ls, err := knowledge.ExpireLearnings(ctx, s.Store, now.Add(-after), "", "", func(ctx context.Context, cands []domain.Learning) (map[int64]bool, error) {
		texts, err := s.openRefTexts(ctx, cfg, LearnRepos(cfg, cands))
		if err != nil {
			return nil, err
		}
		return knowledge.CitedLearnings(texts), nil
	})
	if err != nil {
		if ctx.Err() == nil {
			s.Log.WarnContext(ctx, "learning expiry", "err", err)
		}
		return
	}
	if len(ls) > 0 {
		s.Log.InfoContext(ctx, "learnings expired", "count", len(ls), "older_than", after, "by", "housekeeping")
	}
}

// LearnRepos are the repos whose open issues and PRs may cite a candidate:
// the configured workflow and activity repos, and any repo a candidate is
// scoped to.
func LearnRepos(cfg *config.Config, cands []domain.Learning) []string {
	repos := cfg.ActivityRepos()
	for _, l := range cands {
		if r, ok := strings.CutPrefix(l.Scope, "repo:"); ok && config.RepoPattern.MatchString(r) {
			repos = append(repos, r)
		}
	}
	slices.Sort(repos)
	return slices.Compact(repos)
}

func (s *Service) openRefTexts(ctx context.Context, cfg *config.Config, repos []string) ([]string, error) {
	if s.LearnRefs != nil {
		return s.LearnRefs(ctx, cfg, repos)
	}
	var out []string
	for _, repo := range repos {
		cl := s.GitHubOrHost(cfg, "", repo)
		// The issues endpoint lists PRs too.
		items, _, err := cl.List(ctx, github.Request{
			Path:  "/repos/" + repo + "/issues",
			Query: url.Values{"state": {"open"}, "per_page": {"100"}},
			Route: "learn_refs",
		}, learnRefPages)
		if err != nil {
			return nil, fmt.Errorf("open issues of %s: %w", repo, err)
		}
		for _, raw := range items {
			var it struct {
				Title string `json:"title"`
				Body  string `json:"body"`
			}
			if err := json.Unmarshal(raw, &it); err != nil {
				return nil, fmt.Errorf("open issues of %s: %w", repo, err)
			}
			out = append(out, it.Title+"\n"+it.Body)
		}
	}
	return out, nil
}
