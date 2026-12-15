package control

import (
	"testing"

	"github.com/gfx-labs/jobshop/pkg/testutil"
)

// setConfig swaps c's config for cfgYAML, as a reload would.
func setConfig(t *testing.T, c *Controller, cfgYAML string) {
	t.Helper()
	testutil.WriteText(t, c.root.Config(), cfgYAML)
	installConfig(t, c, loadConfig(t, c.root))
}
