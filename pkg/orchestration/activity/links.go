package activity

import (
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
)

// Tracker URLs in a ticket title: run titles link the PR or issue they
// work on (JOB-133, JOB-135).
var (
	titleGitHubRef = regexp.MustCompile(`^https://github\.com/([\w.-]+/[\w.-]+)/(?:issues|pull)/(\d+)`)
	titleLinearRef = regexp.MustCompile(`^https://linear\.app/[\w-]+/issue/([A-Za-z][A-Za-z0-9]*-\d+)`)
)

// Links maps "repo#n" and Linear keys to the runs and tickets
// that reference them. A step stands for its run. A reference is the
// ticket's meta, a tracker URL in its title, or a run's pr var with its
// workflow's repo: runs started by triggers and callbacks often carry
// no meta.github.
func Links(all []domain.Ticket, cfg *config.Config) map[string][]string {
	out := map[string][]string{}
	addLink := func(k, id string) {
		if !slices.Contains(out[k], id) {
			out[k] = append(out[k], id)
		}
	}
	for _, t := range all {
		if t.Kind != domain.KindRun && t.Kind != domain.KindStep && t.Kind != domain.KindTask {
			continue
		}
		var m struct {
			GitHub struct {
				Repo  string `json:"repo"`
				Issue any    `json:"issue"`
				PR    any    `json:"pr"`
			} `json:"github"`
			Linear struct {
				Issue string `json:"issue"`
			} `json:"linear"`
		}
		if len(t.Meta) > 0 {
			_ = json.Unmarshal(t.Meta, &m)
		}
		id := t.ID
		if t.Kind == domain.KindStep && t.ParentID != "" {
			id = t.ParentID
		}
		if m.GitHub.Repo != "" {
			for _, v := range []any{m.GitHub.Issue, m.GitHub.PR} {
				if n := github.RefNumber(v); n > 0 {
					addLink(fmt.Sprintf("%s#%d", m.GitHub.Repo, n), id)
				}
			}
		}
		if m.Linear.Issue != "" {
			addLink(m.Linear.Issue, id)
		}
		if t.Kind == domain.KindRun {
			if f, err := domain.DecodeFields[domain.RunFields](t); err == nil {
				repo := f.Vars["repo"]
				if repo == "" {
					repo = cfg.Workflows[f.Workflow].Repo
				}
				if n := github.RefNumber(f.Vars["pr"]); n > 0 && repo != "" {
					addLink(fmt.Sprintf("%s#%d", repo, n), id)
				}
			}
		}
		for _, raw := range domain.LinkCandidates(t.Title) {
			if g := titleGitHubRef.FindStringSubmatch(raw); g != nil {
				addLink(g[1]+"#"+g[2], id)
			}
			if l := titleLinearRef.FindStringSubmatch(raw); l != nil {
				addLink(strings.ToUpper(l[1]), id)
			}
		}
	}
	return out
}
