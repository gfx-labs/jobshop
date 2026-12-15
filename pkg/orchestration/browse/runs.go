package browse

import (
	"context"
	"strconv"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Runs lists the Jobshop runs that reference the item,
// then the runs of the work it is tied to: a Linear issue's attached PRs,
// and the issues a PR closes or mentions. Those carry the relation
// "via <ref>". They come from the store at call time, never from the
// provider, so a link is there only when a run really exists.
func Runs(ctx context.Context, get func(context.Context, string) (domain.Ticket, error), links map[string][]string, it rpc.BrowseItem, linked []rpc.BrowseLinked) []rpc.BrowseLinked {
	if it.Provider == rpc.BrowseGitHub {
		// GitHub references use repo#n.
		_, n, ok := strings.Cut(it.Ref, "#")
		if _, err := strconv.Atoi(n); !ok || err != nil {
			return nil
		}
	}
	var out []rpc.BrowseLinked
	seen := map[string]bool{}
	add := func(key, relation string) {
		for _, id := range links[key] {
			if seen[id] {
				continue
			}
			seen[id] = true
			l := rpc.BrowseLinked{Kind: "run", Ref: id, Relation: relation}
			if t, err := get(ctx, id); err == nil {
				l.Title, l.State = t.Title, runState(t)
			}
			out = append(out, l)
		}
	}
	add(it.Ref, "run")
	for _, l := range linked {
		if l.Kind == "pr" || l.Relation == "closes" || l.Relation == "mentions" {
			add(l.Ref, "via "+l.Ref)
		}
	}
	return out
}

// runState is the run's own state when it has one, else its ticket status.
func runState(t domain.Ticket) string {
	if f, err := domain.DecodeFields[domain.RunFields](t); err == nil && f.State != "" {
		return f.State
	}
	return string(t.Status)
}
