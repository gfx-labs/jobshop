package tracker

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
)

// ApproveIssue applies a decision approval on any registered writable tracker:
// adds the target label, removes proposed, moves open sub-issues to
// intakeState when non-empty, and comments (JOB-17).
func (s *Service) ApproveIssue(ctx context.Context, ref domain.IssueRef, intakeState, body string) error {
	w, ok := s.Trackers().Writer(ref.Provider)
	if !ok {
		return fmt.Errorf("no writable issue tracker registered for %q", ref.Provider)
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if err := w.AddLabel(ctx, ref, attention.TargetLabel); err != nil {
		return err
	}
	if err := w.RemoveLabel(ctx, ref, attention.ProposedLabel); err != nil {
		return err
	}
	if intakeState != "" {
		is, err := w.GetIssue(ctx, ref)
		if err != nil {
			return err
		}
		for _, ch := range is.Children {
			if !ch.Open() || strings.EqualFold(ch.State, intakeState) {
				continue
			}
			if err := w.SetState(ctx, ch.Ref, intakeState); err != nil {
				return fmt.Errorf("move %s to %s: %w", ch.Ref, intakeState, err)
			}
		}
	}
	_, err := w.AddComment(ctx, ref, body)
	return err
}

// RejectIssue comments on a proposal and moves it to the tracker's canceled
// state.
func (s *Service) RejectIssue(ctx context.Context, ref domain.IssueRef, body string) error {
	w, ok := s.Trackers().Writer(ref.Provider)
	if !ok {
		return fmt.Errorf("no writable issue tracker registered for %q", ref.Provider)
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if _, err := w.AddComment(ctx, ref, body); err != nil {
		return err
	}
	state, err := w.CanceledState(ctx, ref)
	if err != nil {
		return err
	}
	return w.SetState(ctx, ref, state)
}

// ApproveLinear applies a decision approval on Linear: adds the target label,
// removes proposed, moves open sub-issues to the intake state, and comments
// (JOB-17).
func (s *Service) ApproveLinear(ctx context.Context, key, body string) error {
	return s.ApproveIssue(ctx, domain.IssueRef{Provider: "linear", Key: key}, s.LinearIntakeState(key), body)
}

// RejectLinear comments on a Linear proposal and moves it to its canceled
// state.
func (s *Service) RejectLinear(ctx context.Context, key, body string) error {
	return s.RejectIssue(ctx, domain.IssueRef{Provider: "linear", Key: key}, body)
}

// LinearIntakeState returns the configured intake state for issue key's team.
func (s *Service) LinearIntakeState(key string) string {
	team, _ := linear.Team(key)
	return attention.LinearIntakeState(s.d.Config(), team)
}

// GitHubWrite calls the GitHub REST API as the identity covering repo, else
// the host's gh token.
func (s *Service) GitHubWrite(ctx context.Context, repo string, change attention.IssueChange) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	_, err := s.GitHubOrHost(s.d.Config(), "", repo).Do(ctx, github.Request{
		Method: change.Method, Path: change.Path, Body: change.Body, Route: "/repos/{repo}",
	})
	return err
}
