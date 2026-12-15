package control

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/conversation/attention"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
)

// The planner files Linear sub-issues in Backlog. Approval moves the
// open ones to the intake state (JOB-17).
func (c *Controller) approveLinear(ctx context.Context, key, body string) error {
	cl, err := c.linearClient(key)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if err := cl.AddLabel(ctx, key, targetLabel); err != nil {
		return err
	}
	if err := cl.RemoveLabel(ctx, key, proposedLabel); err != nil {
		return err
	}
	lc, err := cl.GetContext(ctx, key, false)
	if err != nil {
		return err
	}
	state := c.linearIntakeState(key)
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

func (c *Controller) rejectLinear(ctx context.Context, key, body string) error {
	cl, err := c.linearClient(key)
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

func (c *Controller) linearIntakeState(key string) string {
	team, _ := linear.Team(key)
	return attention.LinearIntakeState(c.config(), team)
}

// githubWrite calls the GitHub REST API as the identity covering repo,
// else the host's gh token.
func (c *Controller) githubWrite(ctx context.Context, repo string, change attention.IssueChange) error {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	_, err := c.githubOrHost(c.config(), "", repo).Do(ctx, github.Request{Method: change.Method, Path: change.Path, Body: change.Body, Route: "/repos/{repo}"})
	return err
}
