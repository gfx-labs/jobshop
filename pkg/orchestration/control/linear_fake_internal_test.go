package control

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/integrations/identity"
	"github.com/gfx-labs/jobshop/pkg/testutil"
)

type gqlObj = map[string]any

type linearGQLRequest struct {
	Query     string `json:"query"`
	Variables gqlObj `json:"variables"`
}

type fakeLinearComment struct {
	ID, Body, URL, ParentID, UserName string
	CreatedAt                         time.Time
	IsMe                              bool
}

type fakeLinearBlocker struct {
	Identifier, Title, State string
}

type fakeLinearIssue struct {
	ID, Identifier, Title, Description, URL, UpdatedAt, TeamKey, State string
	Labels, Children                                                   []string
	BlockedBy                                                          []fakeLinearBlocker
	Comments                                                           []fakeLinearComment // oldest first; returned newest first
}

var fakeLinearStates = []gqlObj{
	{"id": "s-backlog", "name": "Backlog", "type": "backlog"},
	{"id": "s-todo", "name": "Todo", "type": "unstarted"},
	{"id": "s-done", "name": "Done", "type": "completed"},
	{"id": "s-canceled", "name": "Canceled", "type": "canceled"},
}

func linearStateObj(name string) gqlObj {
	for _, s := range fakeLinearStates {
		if s["name"] == name {
			return s
		}
	}
	return gqlObj{"id": "s", "name": name, "type": ""}
}

func gqlNodes(xs []any) gqlObj { return gqlObj{"nodes": xs} }

func gqlPage(xs []any) gqlObj {
	return gqlObj{"nodes": xs, "pageInfo": gqlObj{"hasNextPage": false, "endCursor": nil}}
}

// fakeLinear is a configurable fake Linear GraphQL + OAuth token server shared
// by internal controller tests.
type fakeLinear struct {
	srv *httptest.Server
	URL string

	mu            sync.Mutex
	now           func() time.Time
	defaultState  string
	createLabels  bool
	createdLabels map[string]string // labelId -> labelName
	autoIssue     bool
	listed        bool
	order         []string
	issues        map[string]*fakeLinearIssue
	byID          map[string]*fakeLinearIssue

	onRequest func(w http.ResponseWriter, r *http.Request, q linearGQLRequest) bool
	onToken   func(w http.ResponseWriter, r *http.Request) bool

	authHeaders                                       []string
	issueReads, titleReads, listReads, commentCreates int
	labeledIDs                                        []string
}

func newFakeLinear(t *testing.T, issues ...fakeLinearIssue) *fakeLinear {
	t.Helper()
	f := &fakeLinear{
		now:           func() time.Time { return time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC) },
		defaultState:  "Todo",
		listed:        true,
		createdLabels: map[string]string{},
		issues:        map[string]*fakeLinearIssue{},
		byID:          map[string]*fakeLinearIssue{},
	}
	for _, iss := range issues {
		f.addIssue(iss)
	}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.serveHTTP(t, w, r)
	}))
	f.URL = f.srv.URL
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeLinear) normalizeLocked(iss fakeLinearIssue) fakeLinearIssue {
	if iss.ID == "" {
		iss.ID = iss.Identifier
	}
	if iss.Title == "" {
		iss.Title = iss.Identifier
	}
	if iss.URL == "" {
		iss.URL = "https://linear.app/acme/issue/" + iss.Identifier
	}
	if iss.UpdatedAt == "" {
		iss.UpdatedAt = "2026-11-01T00:00:00Z"
	}
	if iss.TeamKey == "" {
		if k, _, ok := strings.Cut(iss.Identifier, "-"); ok && k != "" {
			iss.TeamKey = k
		} else {
			iss.TeamKey = "ENG"
		}
	}
	if iss.State == "" {
		iss.State = f.defaultState
	}
	iss.Labels = slices.Clone(iss.Labels)
	iss.Children = slices.Clone(iss.Children)
	iss.BlockedBy = slices.Clone(iss.BlockedBy)
	iss.Comments = slices.Clone(iss.Comments)
	return iss
}

func (f *fakeLinear) addIssue(iss fakeLinearIssue) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := f.normalizeLocked(iss)
	if _, exists := f.issues[cp.Identifier]; !exists {
		f.order = append(f.order, cp.Identifier)
	}
	f.issues[cp.Identifier] = &cp
	f.byID[cp.ID] = &cp
}

func (f *fakeLinear) attach(c *Controller) {
	c.minter, c.linearURL = identity.NewMinter(), f.URL
}

func (f *fakeLinear) attachIdentity(t *testing.T, c *Controller, teams ...string) {
	t.Helper()
	tokFile := filepath.Join(c.root.Dir, "lin_tok")
	testutil.WriteText(t, tokFile, "lin_api_x\n")
	cfg := *c.config()
	cfg.Identities = map[string]config.Identity{
		"lin": {Kind: config.IdentityLinear, TokenFile: config.SecretPath(tokFile), Workspace: "acme", Teams: teams},
	}
	installConfig(t, c, &cfg)
	f.attach(c)
}

func (f *fakeLinear) setClock(now func() time.Time) { f.mu.Lock(); f.now = now; f.mu.Unlock() }
func (f *fakeLinear) setListed(v bool)              { f.mu.Lock(); f.listed = v; f.mu.Unlock() }

func (f *fakeLinear) setOnRequest(fn func(http.ResponseWriter, *http.Request, linearGQLRequest) bool) {
	f.mu.Lock()
	f.onRequest = fn
	f.mu.Unlock()
}

func (f *fakeLinear) setOnToken(fn func(http.ResponseWriter, *http.Request) bool) {
	f.mu.Lock()
	f.onToken = fn
	f.mu.Unlock()
}

func (f *fakeLinear) setLabels(ident string, labels ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if iss := f.lookupLocked(ident); iss != nil {
		iss.Labels = slices.Clone(labels)
	}
}

func (f *fakeLinear) setBlocker(ident string, blockers ...fakeLinearBlocker) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if iss := f.lookupLocked(ident); iss != nil {
		iss.BlockedBy = slices.Clone(blockers)
	}
}

func (f *fakeLinear) reply(ident, parent, body, user string, at time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if iss := f.lookupLocked(ident); iss != nil {
		iss.Comments = append(iss.Comments, fakeLinearComment{
			ID: fmt.Sprintf("r%d", len(iss.Comments)), Body: body, CreatedAt: at, ParentID: parent, UserName: user,
		})
	}
}

func (f *fakeLinear) labels(ident string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if iss := f.lookupLocked(ident); iss != nil {
		return slices.Clone(iss.Labels)
	}
	return nil
}

func (f *fakeLinear) labeled() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.labeledIDs)
}

func (f *fakeLinear) state(ident string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if iss := f.lookupLocked(ident); iss != nil {
		return iss.State
	}
	return ""
}

func (f *fakeLinear) states() map[string]string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]string, len(f.issues))
	for k, iss := range f.issues {
		out[k] = iss.State
	}
	return out
}

func (f *fakeLinear) comments(ident string) []fakeLinearComment {
	f.mu.Lock()
	defer f.mu.Unlock()
	if iss := f.lookupLocked(ident); iss != nil {
		return slices.Clone(iss.Comments)
	}
	return nil
}

func (f *fakeLinear) commentBodies(ident string) []string {
	cs := f.comments(ident)
	out := make([]string, len(cs))
	for i, c := range cs {
		out[i] = c.Body
	}
	return out
}

func (f *fakeLinear) auths() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.authHeaders)
}

func (f *fakeLinear) counts() (issueReads, titleReads, listReads, commentCreates int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.issueReads, f.titleReads, f.listReads, f.commentCreates
}

func (f *fakeLinear) lookupLocked(id string) *fakeLinearIssue {
	if iss, ok := f.issues[id]; ok {
		return iss
	}
	if iss, ok := f.byID[id]; ok {
		return iss
	}
	if id == "" && len(f.order) == 1 {
		return f.issues[f.order[0]]
	}
	return nil
}

func (f *fakeLinear) resolveLocked(id string) *fakeLinearIssue {
	if iss := f.lookupLocked(id); iss != nil {
		return iss
	}
	if !f.autoIssue {
		return nil
	}
	cp := f.normalizeLocked(fakeLinearIssue{Identifier: id, Title: "Issue " + id})
	return &cp
}

func (f *fakeLinear) labelNameLocked(labelID string) string {
	if name, ok := f.createdLabels[labelID]; ok {
		return name
	}
	return strings.TrimPrefix(labelID, "lab-")
}

func (f *fakeLinear) serveHTTP(t *testing.T, w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/token" {
		f.mu.Lock()
		onToken := f.onToken
		f.mu.Unlock()
		if onToken != nil && onToken(w, r) {
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"access_token":"oauth-tok","expires_in":3600}`)
		return
	}

	b, _ := io.ReadAll(r.Body)
	var q linearGQLRequest
	require.NoError(t, json.Unmarshal(b, &q))

	f.mu.Lock()
	f.authHeaders = append(f.authHeaders, r.Header.Get("Authorization"))
	onRequest := f.onRequest
	f.mu.Unlock()
	if onRequest != nil && onRequest(w, r, q) {
		return
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	out := func(v any) { _ = json.NewEncoder(w).Encode(gqlObj{"data": v}) }
	id, _ := q.Variables["id"].(string)

	switch {
	case strings.Contains(q.Query, "viewer"):
		out(gqlObj{"viewer": gqlObj{"id": "app-user", "name": "elee-agent", "organization": gqlObj{"id": "org-1"}}})
	case strings.Contains(q.Query, "commentCreate"):
		out(f.handleCommentCreateLocked(q.Variables))
	case strings.Contains(q.Query, "issueUpdate"):
		in, _ := q.Variables["input"].(gqlObj)
		if iss := f.lookupLocked(id); iss != nil {
			for _, s := range fakeLinearStates {
				if s["id"] == in["stateId"] {
					iss.State = s["name"].(string)
				}
			}
		}
		out(gqlObj{"issueUpdate": gqlObj{"success": true}})
	case strings.Contains(q.Query, "issueLabelCreate"):
		in, _ := q.Variables["input"].(gqlObj)
		name, _ := in["name"].(string)
		lid := "lab-" + name
		f.createdLabels[lid] = name
		out(gqlObj{"issueLabelCreate": gqlObj{"success": true, "issueLabel": gqlObj{"id": lid}}})
	case strings.Contains(q.Query, "issueLabels("):
		name, _ := q.Variables["name"].(string)
		var nodes []any
		if f.createLabels {
			for lid, ln := range f.createdLabels {
				if strings.EqualFold(ln, name) {
					nodes = append(nodes, gqlObj{"id": lid, "team": nil})
				}
			}
		} else {
			nodes = []any{gqlObj{"id": "lab-" + name, "team": nil}}
		}
		out(gqlObj{"issueLabels": gqlNodes(nodes)})
	case strings.Contains(q.Query, "issueAddLabel"):
		lid, _ := q.Variables["labelId"].(string)
		name := f.labelNameLocked(lid)
		f.labeledIDs = append(f.labeledIDs, id)
		if iss := f.lookupLocked(id); iss != nil && !slices.Contains(iss.Labels, name) {
			iss.Labels = append(iss.Labels, name)
		}
		out(gqlObj{"issueAddLabel": gqlObj{"success": true}})
	case strings.Contains(q.Query, "issueRemoveLabel"):
		lid, _ := q.Variables["labelId"].(string)
		name := f.labelNameLocked(lid)
		if iss := f.lookupLocked(id); iss != nil {
			iss.Labels = slices.DeleteFunc(iss.Labels, func(s string) bool { return s == name })
		}
		out(gqlObj{"issueRemoveLabel": gqlObj{"success": true}})
	case strings.Contains(q.Query, "team(id"):
		teamKey, _ := q.Variables["team"].(string)
		if teamKey == "" {
			teamKey = "ENG"
		}
		out(gqlObj{"team": gqlObj{
			"id": "t", "key": teamKey,
			"states": gqlObj{"nodes": fakeLinearStates, "pageInfo": gqlObj{"hasNextPage": false}},
			"labels": gqlPage(nil),
			"members": gqlPage([]any{gqlObj{
				"id": "u1", "name": "Wile", "displayName": "wile",
				"email": "w@acme", "url": "https://linear.app/acme/profiles/wile",
			}}),
		}})
	case strings.Contains(q.Query, "issues("):
		out(f.handleIssuesListLocked())
	case strings.Contains(q.Query, "IssueTitle"):
		f.titleReads++
		if iss := f.resolveLocked(id); iss != nil {
			out(gqlObj{"issue": gqlObj{"title": iss.Title}})
		} else {
			out(gqlObj{"issue": nil})
		}
	case strings.Contains(q.Query, "labels { nodes { id name } }"):
		if iss := f.resolveLocked(id); iss != nil {
			out(gqlObj{"issue": gqlObj{"id": iss.ID, "labels": gqlNodes(labelNodes(iss.Labels))}})
		} else {
			out(gqlObj{"issue": nil})
		}
	default:
		f.issueReads++
		if iss := f.resolveLocked(id); iss != nil {
			out(gqlObj{"issue": f.issueNodeLocked(iss)})
		} else {
			out(gqlObj{"issue": nil})
		}
	}
}

func (f *fakeLinear) handleCommentCreateLocked(vars gqlObj) gqlObj {
	in, _ := vars["input"].(gqlObj)
	iid, _ := in["issueId"].(string)
	body, _ := in["body"].(string)
	cid, _ := in["id"].(string)
	iss := f.lookupLocked(iid)
	if iss == nil && len(f.order) == 1 {
		iss = f.issues[f.order[0]]
	}
	if cid == "" && iss != nil {
		cid = fmt.Sprintf("c%d", len(iss.Comments)+1)
	}
	url := "https://linear.app/c/" + cid
	f.commentCreates++
	if iss != nil {
		iss.Comments = append(iss.Comments, fakeLinearComment{
			ID: cid, Body: body, URL: url, CreatedAt: f.now(), UserName: "jobshop", IsMe: true,
		})
	}
	return gqlObj{"commentCreate": gqlObj{"success": true, "comment": gqlObj{"id": cid, "url": url}}}
}

func (f *fakeLinear) handleIssuesListLocked() gqlObj {
	f.listReads++
	var nodes []any
	if f.listed {
		for _, ident := range f.order {
			iss := f.issues[ident]
			nodes = append(nodes, gqlObj{
				"identifier": iss.Identifier, "title": iss.Title, "url": iss.URL,
				"updatedAt": iss.UpdatedAt, "state": linearStateObj(iss.State),
				"assignee": nil, "labels": gqlNodes(labelNodes(iss.Labels)),
			})
		}
	}
	return gqlObj{"issues": gqlPage(nodes)}
}

func labelNodes(labels []string) []any {
	out := make([]any, 0, len(labels))
	for _, l := range labels {
		out = append(out, gqlObj{"id": "lab-" + l, "name": l})
	}
	return out
}

func (f *fakeLinear) issueNodeLocked(iss *fakeLinearIssue) gqlObj {
	var children, inv []any
	for _, ck := range iss.Children {
		if ch := f.lookupLocked(ck); ch != nil {
			children = append(children, gqlObj{"identifier": ch.Identifier, "title": ch.Title, "state": linearStateObj(ch.State)})
		}
	}
	for _, b := range iss.BlockedBy {
		st := b.State
		if st == "" {
			st = "Todo"
		}
		inv = append(inv, gqlObj{"type": "blocks", "issue": gqlObj{"identifier": b.Identifier, "title": b.Title, "state": linearStateObj(st)}})
	}
	comments := make([]any, 0, len(iss.Comments))
	for i := len(iss.Comments) - 1; i >= 0; i-- {
		cm := iss.Comments[i]
		node := gqlObj{
			"id": cm.ID, "body": cm.Body, "url": cm.URL,
			"createdAt": cm.CreatedAt.Format(time.RFC3339Nano),
			"user":      gqlObj{"name": cm.UserName, "isMe": cm.IsMe},
		}
		if cm.ParentID != "" {
			node["parent"] = gqlObj{"id": cm.ParentID}
		}
		comments = append(comments, node)
	}
	return gqlObj{
		"id": iss.ID, "identifier": iss.Identifier, "title": iss.Title,
		"description": iss.Description, "url": iss.URL, "state": linearStateObj(iss.State),
		"team": gqlObj{"id": "t", "key": iss.TeamKey}, "labels": gqlNodes(labelNodes(iss.Labels)),
		"children": gqlNodes(children), "relations": gqlNodes(nil),
		"inverseRelations": gqlNodes(inv), "comments": gqlNodes(comments),
	}
}
