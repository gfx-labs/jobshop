package control

import (
	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
)

// linearClient returns the shared client of the identity covering key's team.
func (c *Controller) linearClient(key string) (*linear.Client, error) {
	return c.linearClientIn(c.config(), key)
}

// linearClientIn is linearClient under cfg.
func (c *Controller) linearClientIn(cfg *config.Config, key string) (*linear.Client, error) {
	return c.tracker().LinearClientIn(cfg, key)
}
