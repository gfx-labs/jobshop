package config

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const intakePack = `
#Pack: {
    path: "."
    prefix: *"" | string
    vars: {linear_team: string, linear_skip_labels: *"Blocked,target,proposed" | string, start: *"" | string}
    let V = vars
    workflows: {
        check: {vars: ["signal", "subject", "detail"], steps: [{id: "d", pool: "plan", title: "x", prompt: "x"}]}
        work: {
            vars: ["issue"]
            issue: "issue"
            tracker: "linear"
            linear_workspace: "acme"
            repo: "acme/app"
            steps: [{id: "i", pool: "plan", title: "x", prompt: "x"}]
        }
    }
    pools: plan: {agent: "a", dir: "/w"}
    triggers: scan: {
        when: scan: [{signal: "linear_issue_no_run", team: V.linear_team, skip_labels: V.linear_skip_labels, start: V.start}]
        run: {workflow: "check", vars: {signal: "{{.signal}}", subject: "{{.subject}}", detail: "{{.detail}}"}}
    }
}
`

func TestLinearIntakeSkipsTargets(t *testing.T) {
	dir := t.TempDir()
	load := func(instance string) []string {
		t.Helper()
		writePack(t, dir, intakePack+instance, "")
		c, err := LoadFile(filepath.Join(dir, FileName))
		require.NoError(t, err)
		sigs := c.Triggers["scan"].When.Scan
		require.Len(t, sigs, 1)
		assert.Equal(t, "ENG", sigs[0].Team)
		return strings.Split(sigs[0].SkipLabels, ",")
	}
	assert.Subset(t, load(`packs: pk: #Pack & {vars: linear_team: "ENG"}`), []string{"target", "proposed", "Blocked"})
	assert.Subset(t, load(`packs: pk: #Pack & {vars: {linear_team: "ENG", linear_skip_labels: "Blocked,target,proposed,wontfix"}}`), []string{"target", "proposed", "wontfix"})
}

func TestLinearIntakeStart(t *testing.T) {
	dir := t.TempDir()
	load := func(start string) (*Config, error) {
		writePack(t, dir, intakePack+`packs: app: #Pack & {prefix: "app-", vars: {linear_team: "ENG", start: "`+start+`"}}`, "")
		return LoadFile(filepath.Join(dir, FileName))
	}
	c, err := load("work")
	require.NoError(t, err)
	tr := c.Triggers["app-scan"]
	assert.Equal(t, "app-work", tr.ScanStart("linear_issue_no_run"))
	assert.Empty(t, tr.ScanStart("issue_no_run"))
	_, err = load("check")
	require.ErrorContains(t, err, "must have tracker linear")
	_, err = load("nope")
	require.ErrorContains(t, err, "unknown workflow")
}
