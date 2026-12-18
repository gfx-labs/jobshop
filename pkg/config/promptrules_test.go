package config

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/pack"
)

func TestRuleMatch(t *testing.T) {
	yes, no := true, false
	dev := RuleSubject{Pool: "dev", Agent: "jcode", Project: "js", Packs: []string{"github", "selfdev"}}
	step := dev
	step.Ticket, step.Repo, step.Workflow, step.Step, step.Labels = true, "gfx-labs/jobshop", "pr-work", "implement", []string{"x", "urgent"}
	chat := RuleSubject{Pool: "operator", Agent: "jcode", Project: "js", Chat: true}
	retailOp := RuleSender{Name: "bob@retail.example", Role: RoleOperator, Tags: []string{"retail", "frontend"}}
	hedAdmin := RuleSender{Name: "alice@hed.example", Role: RoleAdmin, Tags: []string{"hed", "platform"}}
	msgBob := chat
	msgBob.Senders = []RuleSender{retailOp}
	msgBoth := chat
	msgBoth.Senders = []RuleSender{retailOp, hedAdmin}
	for _, tc := range []struct {
		name string
		m    RuleMatch
		s    RuleSubject
		want bool
	}{
		{"empty matches all", RuleMatch{}, chat, true},
		{"pool", RuleMatch{Pools: []string{"dev"}}, dev, true},
		{"pool other", RuleMatch{Pools: []string{"plan"}}, dev, false},
		{"pool glob", RuleMatch{Pools: []string{"d*"}}, dev, true},
		{"pack", RuleMatch{Packs: []string{"selfdev"}}, dev, true},
		{"pack other", RuleMatch{Packs: []string{"operator"}}, dev, false},
		{"repo glob", RuleMatch{Repos: []string{"gfx-labs/*"}}, step, true},
		{"repo other owner", RuleMatch{Repos: []string{"other/*"}}, step, false},
		{"repo needs a ticket", RuleMatch{Repos: []string{"*"}}, dev, false},
		{"step", RuleMatch{Steps: []string{"implement"}}, step, true},
		{"step other", RuleMatch{Steps: []string{"review-merge"}}, step, false},
		{"workflow", RuleMatch{Workflows: []string{"pr-*"}}, step, true},
		{"label any", RuleMatch{Labels: []string{"urgent", "y"}}, step, true},
		{"label none", RuleMatch{Labels: []string{"y"}}, step, false},
		{"chat true", RuleMatch{Chat: &yes}, chat, true},
		{"chat true on ticket pool", RuleMatch{Chat: &yes}, dev, false},
		{"chat false", RuleMatch{Chat: &no}, dev, true},
		{"all fields AND", RuleMatch{Pools: []string{"dev"}, Steps: []string{"implement"}}, step, true},
		{"all fields AND fails", RuleMatch{Pools: []string{"plan"}, Steps: []string{"implement"}}, step, false},
		{"sender exact", RuleMatch{Senders: []string{"bob@retail.example"}}, msgBob, true},
		{"sender glob", RuleMatch{Senders: []string{"*@retail.example"}}, msgBob, true},
		{"sender miss", RuleMatch{Senders: []string{"carol@retail.example"}}, msgBob, false},
		{"sender needs message", RuleMatch{Senders: []string{"*"}}, chat, false},
		{"role match", RuleMatch{Roles: []string{RoleOperator}}, msgBob, true},
		{"role miss", RuleMatch{Roles: []string{RoleAdmin}}, msgBob, false},
		{"role needs message", RuleMatch{Roles: []string{"*"}}, dev, false},
		{"tag any", RuleMatch{Tags: []string{"retail", "other"}}, msgBob, true},
		{"tag glob", RuleMatch{Tags: []string{"front*"}}, msgBob, true},
		{"tag miss", RuleMatch{Tags: []string{"hed"}}, msgBob, false},
		{"role and tag match", RuleMatch{Roles: []string{RoleOperator}, Tags: []string{"retail"}}, msgBob, true},
		{"role and tag same sender required", RuleMatch{Roles: []string{RoleAdmin}, Tags: []string{"retail"}}, msgBoth, false},
		{"multi-sender matches second", RuleMatch{Roles: []string{RoleAdmin}, Tags: []string{"hed"}}, msgBoth, true},
	} {
		assert.Equal(t, tc.want, tc.m.Matches(tc.s), tc.name)
	}
}

// TestPromptRulesMerge: pack rules come first in pack order, host rules
// last; a file rule is read relative to its pack; a pack cannot reuse a
// host rule's name.
func TestPromptRulesMerge(t *testing.T) {
	dir := t.TempDir()
	WriteFiles(t, dir, map[string]string{"p1/rules/p1.md": "from p1 ${x}\n", "rules/host.md": "host file\n"})
	const source = `
packs: p1: {
 path: "p1"
 prefix: ""
 pools: dev: {agent: "a", dir: "/tmp"}
 prompt_rules: [{name: "p1-rule", file: "rules/p1.md", at: "system"}]
}
packs: p2: {path: ".", prefix: "", prompt_rules: [{name: "p2-rule", text: "from p2", match: pools: ["dev"]}]}
`
	const host = "prompt_rules:\n  - name: global\n    text: never push to master\n  - name: from-file\n    file: rules/host.md\n    at: before\n"
	c := mustLoadPack(t, dir, source, host)
	var names []string
	for _, r := range c.PromptRules {
		names = append(names, r.Name)
	}
	assert.Equal(t, []string{"p1-rule", "p2-rule", "global", "from-file"}, names)
	assert.Equal(t, "from p1 ${x}\n", c.PromptRules[0].Text, "rule files are literal")
	assert.Equal(t, RuleSystem, c.PromptRules[0].At)
	assert.Equal(t, RuleTurn, c.PromptRules[1].At, "default at")
	assert.Equal(t, "host file\n", c.PromptRules[3].Text)
	assert.Equal(t, []string{filepath.Join(dir, pack.FileName)}, c.Sources["prompt_rules.p2-rule"])
	assert.Equal(t, []string{"p1"}, c.PoolPacks("dev"))

	// A pack rule cannot take a host rule's name (and so cannot replace it).
	_, err := loadPack(t, dir, strings.Replace(source, `name: "p2-rule"`, `name: "global"`, 1), host)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "duplicate name")
}

// TestPromptRulesPrefix: a pack included twice with prefixes (#184) gets
// its rule names and its own pool names in matches prefixed, so the two
// copies do not collide and each matches its own pools.
func TestPromptRulesPrefix(t *testing.T) {
	c := mustLoadPack(t, t.TempDir(), `
#Pack: {
 path: "."
 prefix?: string
 pools: dev: {agent: "a", dir: "/tmp"}
 prompt_rules: [{name: "dev-rule", text: "x", match: pools: ["dev", "other"]}]
}
packs: gh: #Pack & {prefix: ""}
packs: gz: #Pack
`, "")
	require.Len(t, c.PromptRules, 2)
	assert.Equal(t, "dev-rule", c.PromptRules[0].Name)
	assert.Equal(t, []string{"dev", "other"}, c.PromptRules[0].Match.Pools)
	assert.Equal(t, "gz-dev-rule", c.PromptRules[1].Name)
	assert.Equal(t, []string{"gz-dev", "other"}, c.PromptRules[1].Match.Pools, "host pools stay")
}

func TestPromptRuleErrors(t *testing.T) {
	for _, tc := range []struct{ rules, want string }{
		{"  - text: x\n", "name"},
		{"  - name: a\n", "set text, file, command or memory"},
		{"  - {name: a, memory: {dir: x, cap: -1}}\n", "memory.cap must not be negative"},
		{"  - name: a\n    text: x\n    at: middle\n", "at \"middle\""},
		{"  - name: a\n    text: x\n    timeout: 1s\n", "timeout needs a command"},
		{"  - name: a\n    command: echo\n    timeout: soon\n", "positive duration"},
		{"  - name: a\n    text: x\n    match: {pools: [\"[\"]}\n", "bad glob"},
		{"  - name: a\n    text: x\n    match: {rooms: [\"[\"]}\n", "bad glob"},
		{"  - name: a\n    text: x\n    match: {senders: [\"[\"]}\n", "bad glob"},
		{"  - name: a\n    text: x\n    match: {roles: [\"[\"]}\n", "bad glob"},
		{"  - name: a\n    text: x\n    match: {tags: [\"[\"]}\n", "bad glob"},
		{"  - name: a\n    text: x\n    file: f\n", "not both"},
		{"  - name: a\n    text: x\n  - name: a\n    text: y\n", "duplicate name"},
	} {
		_, err := loadService(t, t.TempDir(), hostBase+"prompt_rules:\n"+tc.rules)
		if assert.Error(t, err, tc.rules) {
			assert.Contains(t, err.Error(), tc.want, tc.rules)
		}
	}

	// desk.access.tags validation.
	for _, tc := range []struct{ tags, want string }{
		{"{u@x: []}", "list at least one tag"},
		{"{u@x: [\"bad tag\"]}", "whitespace or a comma"},
		{"{\" u@x \": [team]}", "invalid user"},
	} {
		_, err := loadService(t, t.TempDir(), hostBase+"desk:\n  access:\n    tags: "+tc.tags+"\n")
		if assert.Error(t, err, tc.tags) {
			assert.Contains(t, err.Error(), tc.want, tc.tags)
		}
	}

	// desk.access.identities validation and CanonicalUser resolution.
	for _, tc := range []struct{ ids, want string }{
		{"{u@x: []}", "list at least one identity"},
		{"{u@x: [\"bad id\"]}", "invalid identity"},
		{"{u@x: [\"desk:u@x\"]}", "reserved identity"},
		{"{u@x: [\"admin\"]}", "reserved identity"},
		{"{a@x: [\"discord:1\"], b@x: [\"discord:1\"]}", "already mapped"},
	} {
		_, err := loadService(t, t.TempDir(), hostBase+"desk:\n  access:\n    identities: "+tc.ids+"\n")
		if assert.Error(t, err, tc.ids) {
			assert.Contains(t, err.Error(), tc.want, tc.ids)
		}
	}
	c, err := loadService(t, t.TempDir(), hostBase+"desk:\n  access:\n    identities: {alice@x: [\"discord:111\", \"slack:U1\"]}\n")
	require.NoError(t, err)
	u, ok := c.Desk.CanonicalUser("desk:alice@x")
	assert.True(t, ok)
	assert.Equal(t, "alice@x", u)
	u, ok = c.Desk.CanonicalUser("discord:111")
	assert.True(t, ok)
	assert.Equal(t, "alice@x", u)
	_, ok = c.Desk.CanonicalUser("discord:999")
	assert.False(t, ok)
}

func TestPromptRuleRoomMatch(t *testing.T) {
	subj := RuleSubject{
		Pool: "ops-chat", Chat: true, Key: "thread:r1:0:abc",
		Room: "Releases", RoomKey: "room:releases-1234",
		Senders: []RuleSender{{Name: "alice@x", Role: RoleAdmin, Tags: []string{"release"}}},
	}
	assert.True(t, RuleMatch{Pools: []string{"ops-chat"}, Rooms: []string{"Releases"}}.Matches(subj))
	assert.True(t, RuleMatch{Rooms: []string{"room:releases-*"}}.Matches(subj))
	assert.True(t, RuleMatch{Pools: []string{"ops-chat"}, Rooms: []string{"Releases"}, Tags: []string{"release"}}.Matches(subj))
	assert.False(t, RuleMatch{Rooms: []string{"Other"}}.Matches(subj))
	assert.False(t, RuleMatch{Rooms: []string{"Releases"}}.Matches(RuleSubject{Pool: "ops-chat", Chat: true, Key: "desk:abc"}))
}
