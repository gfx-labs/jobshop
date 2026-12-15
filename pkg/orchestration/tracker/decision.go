package tracker

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
)

// ApproveLinear applies a decision approval on Linear: adds the target label,
// removes proposed, moves open sub-issues to the intake state, and comments
// (JOB-17).
func (s *Service) ApproveLinear(ctx context.Context, key, body string) error {
	cl, err := s.LinearClientIn(s.d.Config(), key)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if err := cl.AddLabel(ctx, key, attention.TargetLabel); err != nil {
		return err
	}
	if err := cl.RemoveLabel(ctx, key, attention.ProposedLabel); err != nil {
		return err
	}
	lc, err := cl.GetContext(ctx, key, false)
	if err != nil {
		return err
	}
	state := s.LinearIntakeState(key)
	for _, ch := range lc.Children {
		if !ch.Open() || strings.EqualFold(ch.State.Name, state) {
			continue
		}
		if _, err := cl.SetState(ctx, ch.Identifier, state); err != nil {
			return fmt.Errorf("move %s to %s: %w", ch.Identifier, state, err)
		}
	}
	return cl.AddComment(ctx, key, body)
}

// RejectLinear comments on a Linear proposal and moves it to its canceled
// state.
func (s *Service) RejectLinear(ctx context.Context, key, body string) error {
	cl, err := s.LinearClientIn(s.d.Config(), key)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if err := cl.AddComment(ctx, key, body); err != nil {
		return err
	}
	state, err := cl.CanceledState(ctx, key)
	if err != nil {
		return err
	}
	_, err = cl.SetState(ctx, key, state)
	return err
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
