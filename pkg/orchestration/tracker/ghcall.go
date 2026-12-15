package tracker

import (
	"fmt"
	"strings"
	"sync/atomic"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/activity"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// ghCallSeq makes activity ids unique within one controller run.
var ghCallSeq atomic.Int64

// RecordRedacted names the affected write, never its content.
func (s *Service) RecordRedacted(actor, what, target string) {
	now := s.d.Now()
	s.Activity.Record(rpc.ActivityItem{
		ID:     fmt.Sprintf("redact:%s:%d:%d", actor, now.UnixNano(), ghCallSeq.Add(1)),
		Source: "jobshop", Kind: "redact", Actor: actor, Bot: true, At: now,
		Title: strings.TrimSpace(fmt.Sprintf("secrets masked in %s %s", what, target)), Redacted: true,
	})
}

// ActivityRecord adds one `jobshop gh` mutating call to the activity
// feed (#349), allowed or not, so Desk shows what agents did and tried.
// Any session may record its own calls; the actor is the caller.
func (s *Service) ActivityRecord(actor string, p rpc.ActivityRecordParams) (any, error) {
	if p.Action == "" || p.Decision == "" {
		return nil, fmt.Errorf("%w: action and decision are required", domain.ErrInvalid)
	}
	cfg := s.d.Config()
	if cfg.Activity == nil {
		return struct{}{}, nil // no feed configured: nothing to record into
	}
	now := s.d.Now()
	_, ref, _ := strings.Cut(p.Target, "#")
	title := fmt.Sprintf("gh %s %s (%s, exit %d)", p.Action, p.Target, p.Decision, p.ExitCode)
	it := rpc.ActivityItem{
		ID:     fmt.Sprintf("gh-call:%s:%d:%d", actor, now.UnixNano(), ghCallSeq.Add(1)),
		Source: rpc.ActivityGitHub, Repo: p.Repo, Kind: "gh-" + p.Action,
		Actor: actor, Bot: true, At: now, Title: strings.TrimSpace(title),
		Body: activity.Truncate(p.Command), Ref: ref,
	}
	s.Activity.Record(it)
	return struct{}{}, nil
}
