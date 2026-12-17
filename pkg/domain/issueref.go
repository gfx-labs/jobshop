package domain

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

// MetaIssue holds a provider-neutral issue reference on a ticket.
const MetaIssue = "issue"

// IssueRef identifies a work item in any external issue tracker (Linear,
// GitHub Issues, Jira, Azure DevOps Boards, etc.).
type IssueRef struct {
	// Provider names the tracker implementation, e.g. "linear", "github",
	// "jira", "azdo".
	Provider string `json:"provider"`
	// Scope narrows the provider when keys are not globally unique
	// (e.g. "owner/repo" for GitHub, workspace for Linear, org/project for
	// Azure DevOps).
	Scope string `json:"scope,omitempty"`
	// Key is the issue identifier within Provider/Scope (e.g. "ENG-123",
	// "42", "PROJ-9").
	Key string `json:"key"`
	// URL is the canonical human link to the issue when known.
	URL string `json:"url,omitempty"`
}

// IsZero reports whether r names no issue.
func (r IssueRef) IsZero() bool { return r.Provider == "" || r.Key == "" }

// CanonicalKey returns a stable key suitable for dedup, subscriptions, and
// wait wake routing.
func (r IssueRef) CanonicalKey() string {
	if r.IsZero() {
		return ""
	}
	if r.Provider == "github" && r.Scope != "" {
		return r.Scope + "#" + r.Key
	}
	if r.Scope != "" && !strings.Contains(r.Key, "#") && r.Provider != "linear" {
		return r.Provider + ":" + r.Scope + "#" + r.Key
	}
	return r.Provider + ":" + r.Key
}

// String formats r for human-readable diagnostics.
func (r IssueRef) String() string {
	if r.IsZero() {
		return ""
	}
	if r.Provider == "github" && r.Scope != "" {
		return r.Scope + "#" + r.Key
	}
	if r.Scope != "" && r.Provider != "linear" {
		return fmt.Sprintf("%s %s#%s", r.Provider, r.Scope, r.Key)
	}
	return r.Key
}

// ParseIssueRef parses a provider-prefixed or legacy issue key into an
// IssueRef. Supported forms:
//   - explicit provider + key (with optional "scope#key" when scope is empty)
//   - "owner/repo#42" -> provider "github", scope "owner/repo", key "42"
//   - "provider:scope#key" or "provider:key"
//   - "ENG-123" -> provider "linear", key "ENG-123"
func ParseIssueRef(provider, scope, raw string) (IssueRef, bool) {
	provider = strings.ToLower(strings.TrimSpace(provider))
	scope = strings.TrimSpace(scope)
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return IssueRef{}, false
	}
	if provider == "" {
		if p, rest, ok := strings.Cut(raw, ":"); ok && p != "" && rest != "" && !strings.ContainsAny(p, "/# ") {
			provider = strings.ToLower(p)
			raw = rest
		} else if repo, num, ok := strings.Cut(raw, "#"); ok && repoRe.MatchString(repo) && isDigits(num) {
			return IssueRef{Provider: "github", Scope: repo, Key: num}, true
		} else if linearRe.MatchString(raw) {
			return IssueRef{Provider: "linear", Scope: scope, Key: raw}, true
		} else {
			return IssueRef{}, false
		}
	}
	if scope == "" && strings.Contains(raw, "#") {
		s, k, ok := strings.Cut(raw, "#")
		if ok && s != "" && k != "" {
			scope, raw = s, k
		}
	}
	if provider == "github" && (!repoRe.MatchString(scope) || !isDigits(raw)) {
		return IssueRef{}, false
	}
	return IssueRef{Provider: provider, Scope: scope, Key: raw}, true
}

func isDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// TicketIssueRef extracts the primary external issue reference from ticket
// metadata, checking meta.issue first and falling back to legacy meta.linear
// and meta.github packs.
func TicketIssueRef(meta json.RawMessage) (IssueRef, bool) {
	if ref, ok := DecodeMeta[IssueRef](meta, MetaIssue); ok && !ref.IsZero() {
		return ref, true
	}
	if lm, ok := DecodeMeta[struct {
		Workspace string `json:"workspace"`
		Issue     string `json:"issue"`
		URL       string `json:"url"`
	}](meta, "linear"); ok && lm.Issue != "" {
		return IssueRef{Provider: "linear", Scope: lm.Workspace, Key: lm.Issue, URL: lm.URL}, true
	}
	if gm, ok := DecodeMeta[struct {
		Repo  string `json:"repo"`
		Issue any    `json:"issue"`
		URL   string `json:"url"`
	}](meta, "github"); ok && gm.Repo != "" && gm.Issue != nil {
		if key := issueKeyString(gm.Issue); key != "" {
			return IssueRef{Provider: "github", Scope: gm.Repo, Key: key, URL: gm.URL}, true
		}
	}
	return IssueRef{}, false
}

func issueKeyString(v any) string {
	switch x := v.(type) {
	case string:
		return strings.TrimSpace(x)
	case float64:
		if x > 0 && x == float64(int(x)) {
			return strconv.Itoa(int(x))
		}
	case json.Number:
		return strings.TrimSpace(x.String())
	}
	return ""
}
