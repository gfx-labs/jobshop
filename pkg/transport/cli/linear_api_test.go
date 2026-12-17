package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	acp "github.com/coder/acp-go-sdk"
	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control/controltest"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeLinear stands in for Linear: it records each request and answers
// with resp.
type fakeLinear struct {
	mu   sync.Mutex
	reqs []linearReq
	resp string
}

type linearReq struct {
	Auth      string
	Query     string         `json:"query"`
	Variables map[string]any `json:"variables"`
}

func (f *fakeLinear) serve(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req linearReq
		b, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(b, &req)
		req.Auth = r.Header.Get("Authorization")
		f.mu.Lock()
		f.reqs = append(f.reqs, req)
		resp := f.resp
		f.mu.Unlock()
		if resp == "" {
			resp = `{"data":{"viewer":{"id":"u1"}}}`
		}
		_, _ = io.WriteString(w, resp)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

// runLinearAPI runs c with stdin in and returns stdout, stderr and the
// error.
func runLinearAPI(t *testing.T, g *Globals, url string, c linearAPICmd, in string) (string, string, error) {
	t.Helper()
	var out, errb bytes.Buffer
	oldOut, oldIn, oldErr := stdout, stdin, stderr
	stdout, stdin, stderr = &out, strings.NewReader(in), &errb
	t.Cleanup(func() { stdout, stdin, stderr = oldOut, oldIn, oldErr })
	err := c.Run(g, &linearCmd{APIURL: url})
	return out.String(), errb.String(), err
}

func TestLinearAPIStdinTeam(t *testing.T) {
	t.Setenv("LINEAR_API_KEY", "")
	lin := &fakeLinear{}
	f := &fakeController{decision: domain.GuardAllow}
	g := &Globals{Socket: f.serve(t)}
	out, _, err := runLinearAPI(t, g, lin.serve(t), linearAPICmd{Team: "ENG", Input: "-"}, "{ viewer { id name } }\n")
	require.NoError(t, err)
	assert.JSONEq(t, `{"data":{"viewer":{"id":"u1"}}}`, out)
	require.Len(t, lin.reqs, 1)
	assert.Equal(t, "{ viewer { id name } }\n", lin.reqs[0].Query)
	assert.Equal(t, "Bearer tok-ENG", lin.reqs[0].Auth, "team identity token")
	assert.Empty(t, f.guards, "a query asks no guard")
	require.Len(t, f.records, 1)
	assert.Equal(t, rpc.ActivityRecordParams{Action: "linear-api-query", Target: "ENG", Decision: domain.GuardAllow, Command: "linear api query"}, f.records[0])
}

func TestLinearAPIJSONInputAndVariables(t *testing.T) {
	t.Setenv("LINEAR_API_KEY", "")
	lin := &fakeLinear{}
	f := &fakeController{decision: domain.GuardAllow}
	g := &Globals{Socket: f.serve(t)}
	dir := t.TempDir()
	file := filepath.Join(dir, "v.json")
	require.NoError(t, os.WriteFile(filepath.Join(dir, "v.json"), []byte(`{"a":[1,2]}`+"\n"), 0o600))
	in := `  {"query": "query Get($id: String!) { issue(id: $id) { title } }", "variables": {"x": 1}}`
	c := linearAPICmd{Input: "-", Field: []string{"id=OPS-7"}, Typed: []string{"n=3", "on=true", "obj=@" + file}}
	_, _, err := runLinearAPI(t, g, lin.serve(t), c, in)
	require.NoError(t, err)
	require.Len(t, lin.reqs, 1)
	assert.Equal(t, map[string]any{"x": 1.0, "id": "OPS-7", "n": 3.0, "on": true, "obj": map[string]any{"a": []any{1.0, 2.0}}}, lin.reqs[0].Variables)
	assert.Equal(t, "Bearer tok-OPS", lin.reqs[0].Auth, "team from the issue key in the variables")
	assert.Equal(t, "linear api query Get", f.records[0].Command)
}

// TestLinearAPIOwnKey: LINEAR_API_KEY is used and no controller is asked
// for a token; the call works with the controller down.
func TestLinearAPIOwnKey(t *testing.T) {
	t.Setenv("LINEAR_API_KEY", "lin_api_mine")
	lin := &fakeLinear{}
	g := &Globals{Socket: filepath.Join(t.TempDir(), "down")}
	out, errOut, err := runLinearAPI(t, g, lin.serve(t), linearAPICmd{Query: "{ viewer { id } }"}, "")
	require.NoError(t, err)
	assert.Contains(t, out, "u1")
	require.Len(t, lin.reqs, 1)
	assert.Equal(t, "lin_api_mine", lin.reqs[0].Auth)
	assert.Contains(t, errOut, "activity record", "the record failure only warns")
}

func TestLinearAPINoTeam(t *testing.T) {
	t.Setenv("LINEAR_API_KEY", "")
	lin := &fakeLinear{}
	f := &fakeController{decision: domain.GuardAllow}
	_, _, err := runLinearAPI(t, &Globals{Socket: f.serve(t)}, lin.serve(t), linearAPICmd{Query: "{ viewer { id } }"}, "")
	require.EqualError(t, err, "linear api: no LINEAR_API_KEY and no --team (or issue key in variables) to pick an identity")
	assert.Empty(t, lin.reqs)
}

// TestLinearAPIMutationGuard: a denied mutation is not sent; an allowed
// one is, and the guard sees names only, never variable values or the
// token. The guard runs with an own key too.
func TestLinearAPIMutationGuard(t *testing.T) {
	q := `# make one
mutation Make($t: String!) { made: issueCreate(input: {title: $t, note: "x { y"}) { success } commentCreate(input: {}) { success } }`
	for _, tc := range []struct {
		decision, key string
		sent          bool
	}{
		{domain.GuardDeny, "", false},
		{domain.GuardAskHuman, "lin_api_mine", false},
		{domain.GuardAllow, "", true},
	} {
		t.Run(tc.decision, func(t *testing.T) {
			t.Setenv("LINEAR_API_KEY", tc.key)
			lin := &fakeLinear{}
			f := &fakeController{decision: tc.decision}
			c := linearAPICmd{Team: "ENG", Query: q, Field: []string{"t=secret title"}}
			_, _, err := runLinearAPI(t, &Globals{Socket: f.serve(t)}, lin.serve(t), c, "")
			if tc.sent {
				require.NoError(t, err)
				assert.Len(t, lin.reqs, 1)
			} else {
				require.Error(t, err)
				assert.Contains(t, err.Error(), "not sent")
				assert.Empty(t, lin.reqs, "no HTTP request")
			}
			require.Len(t, f.guards, 1)
			assert.Equal(t, rpc.GuardParams{Action: config.ActionLinearAPIMutation, Target: "ENG", Detail: "Make issueCreate commentCreate"}, f.guards[0])
			require.Len(t, f.records, 1)
			rec, _ := json.Marshal(f.records[0])
			assert.NotContains(t, string(rec), "tok-")
			assert.NotContains(t, string(rec), "lin_api")
			assert.NotContains(t, string(rec), "secret")
			assert.Equal(t, "linear api mutation Make", f.records[0].Command)
			assert.Equal(t, tc.decision, f.records[0].Decision)
		})
	}
}

func TestLinearAPIErrorsExit1(t *testing.T) {
	t.Setenv("LINEAR_API_KEY", "")
	lin := &fakeLinear{resp: `{"data":null,"errors":[{"message":"nope"}]}`}
	f := &fakeController{decision: domain.GuardAllow}
	out, errOut, err := runLinearAPI(t, &Globals{Socket: f.serve(t)}, lin.serve(t), linearAPICmd{Team: "ENG", Query: "{ viewer { id } }"}, "")
	require.ErrorIs(t, err, errGraphQL)
	assert.Equal(t, 1, exitCode(err))
	assert.Contains(t, out, `"nope"`, "full body on stdout")
	assert.Contains(t, errOut, "nope")
	assert.Equal(t, 1, f.records[0].ExitCode)
}

func TestParseOperation(t *testing.T) {
	for doc, want := range map[string]operation{
		`mutation { ...Write } fragment Write on Mutation { alias: issueUpdate { success } }`: {kind: "mutation", fields: []string{"issueUpdate"}},
		"{ viewer { id } }":           {kind: "query", fields: []string{"viewer"}},
		"query Q { a b(x: 1) { c } }": {kind: "query", name: "Q", fields: []string{"a", "b"}},
		"fragment F on Issue { id }\nmutation { x: issueUpdate { success } }": {kind: "mutation", fields: []string{"issueUpdate"}},
		`mutation M($a: [String!] = ["{"]) { a { ...F } }`:                    {kind: "mutation", name: "M", fields: []string{"a"}},
	} {
		got, err := parseOperation(doc)
		require.NoError(t, err, doc)
		assert.Equal(t, want, got, doc)
	}
	_, err := parseOperation("query A { viewer { id } } mutation B { issueUpdate { success } }")
	assert.Error(t, err)
	_, err = parseOperation("subscription { x }")
	assert.ErrorContains(t, err, "subscription")
	_, err = parseOperation("# only a comment")
	assert.Error(t, err)
}

// createLinear is a fake Linear for create: issues land in state unless
// the input sets a stateId.
func createLinear(t *testing.T, state string) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req linearReq
		b, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(b, &req)
		switch q := req.Query; {
		case strings.Contains(q, "issueCreate"):
			s := state
			if in, _ := req.Variables["input"].(map[string]any); in["stateId"] == "st-todo" {
				s = "Todo"
			}
			_, _ = io.WriteString(w, `{"data":{"issueCreate":{"success":true,"issue":{"id":"iss-9","identifier":"JOB-9","url":"u","state":{"name":"`+s+`"}}}}}`)
		case strings.Contains(q, "states("):
			_, _ = io.WriteString(w, `{"data":{"team":{"states":{"nodes":[{"id":"st-todo","name":"Todo","type":"unstarted"},{"id":"st-backlog","name":"Backlog","type":"backlog"}],"pageInfo":{"hasNextPage":false}}}}}`)
		case strings.Contains(q, "team(id"):
			_, _ = io.WriteString(w, `{"data":{"team":{"id":"team-1","key":"JOB"}}}`)
		default:
			_, _ = io.WriteString(w, `{"errors":[{"message":"unexpected query"}]}`)
		}
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

// TestLinearCreateIntakeNote (JOB-121): create without --state notes on
// stderr when the issue lands outside the team's intake states; it says
// nothing when the issue is in one, when --state is set, or when no
// intake signal watches the team.
func TestLinearCreateIntakeNote(t *testing.T) {
	todo := &rpc.LinearIntakeResult{Watched: true, States: []string{"Todo"}}
	for _, tc := range []struct {
		name   string
		landed string
		state  string
		intake *rpc.LinearIntakeResult
		note   bool
	}{
		{name: "backlog", landed: "Backlog", intake: todo, note: true},
		{name: "todo default", landed: "Todo", intake: todo},
		{name: "state set", landed: "Backlog", state: "Todo", intake: todo},
		{name: "not watched", landed: "Backlog", intake: &rpc.LinearIntakeResult{}},
		{name: "any state", landed: "Backlog", intake: &rpc.LinearIntakeResult{Watched: true}},
		{name: "old controller", landed: "Backlog"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeController{decision: domain.GuardAllow, keys: map[string]string{}, intake: tc.intake}
			g := &Globals{Socket: f.serve(t)}
			l := &linearCmd{APIURL: createLinear(t, tc.landed)}
			var out, errb bytes.Buffer
			oldOut, oldErr := stdout, stderr
			stdout, stderr = &out, &errb
			t.Cleanup(func() { stdout, stderr = oldOut, oldErr })

			err := linearCreateCmd{CreateParams: linear.CreateParams{Team: "JOB", Title: "t", State: tc.state}}.Run(g, l)
			require.NoError(t, err)
			assert.Contains(t, out.String(), `"identifier": "JOB-9"`)
			if !tc.note {
				assert.Empty(t, errb.String())
				return
			}
			assert.Equal(t, "note: JOB-9 is in Backlog; Linear intake only takes Todo (linear_intake_states), so no run starts until it moves there (jobshop linear state JOB-9 \"Todo\")\n", errb.String())
			assert.Contains(t, out.String(), `"state": "Backlog"`)
		})
	}
}

// labelLinear is a fake Linear that keeps one issue's labels, enough for
// update's plan, mutation and read back.
type labelLinear struct {
	mu        sync.Mutex
	labels    []string
	mutations int
}

var labelIDs = map[string]string{"lb-blocked": "Blocked", "lb-tracking": "tracking"}

func (f *labelLinear) serve(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req linearReq
		b, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(b, &req)
		f.mu.Lock()
		defer f.mu.Unlock()
		q := req.Query
		switch {
		case strings.Contains(q, "issueUpdate"):
			f.mutations++
			in, _ := req.Variables["input"].(map[string]any)
			for _, id := range strs(in["addedLabelIds"]) {
				if !slices.Contains(f.labels, labelIDs[id]) {
					f.labels = append(f.labels, labelIDs[id])
				}
			}
			for _, id := range strs(in["removedLabelIds"]) {
				f.labels = slices.DeleteFunc(f.labels, func(l string) bool { return l == labelIDs[id] })
			}
			_, _ = io.WriteString(w, `{"data":{"issueUpdate":{"success":true,"issue":{"id":"iss-1","identifier":"JOB-7","url":"u"}}}}`)
		case strings.Contains(q, "team(id"):
			_, _ = io.WriteString(w, `{"data":{"team":{"id":"team-1","key":"JOB",
 "states":{"nodes":[{"id":"st-todo","name":"Todo","type":"unstarted"}]},
 "labels":{"nodes":[{"id":"lb-blocked","name":"Blocked"},{"id":"lb-tracking","name":"tracking"}]},
 "members":{"nodes":[]}}}}`)
		case strings.Contains(q, "updatedAt team"):
			_, _ = io.WriteString(w, `{"data":{"issue":{"id":"iss-1","updatedAt":"2026-11-05T00:00:00.000Z","team":{"key":"JOB"}}}}`)
		case strings.Contains(q, "archivedAt"):
			nodes := make([]map[string]string, len(f.labels))
			for i, l := range f.labels {
				nodes[i] = map[string]string{"name": l}
			}
			nb, _ := json.Marshal(nodes)
			_, _ = io.WriteString(w, `{"data":{"issue":{"id":"iss-1","identifier":"JOB-7","title":"t","url":"u","state":{"id":"x","name":"Todo","type":"unstarted"},"team":{"id":"team-1","key":"JOB"},"labels":{"nodes":`+string(nb)+`},"children":{"nodes":[]},"relations":{"nodes":[]},"inverseRelations":{"nodes":[]},"comments":{"nodes":[]}}}}`)
		default:
			_, _ = io.WriteString(w, `{"errors":[{"message":"unexpected query"}]}`)
		}
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func strs(v any) []string {
	var out []string
	l, _ := v.([]any)
	for _, x := range l {
		s, _ := x.(string)
		out = append(out, s)
	}
	return out
}

// TestLinearLabel (JOB-9): add and remove a label, an unknown label
// names the team's labels, and a repeat with the same key sends one
// mutation.
func TestLinearLabel(t *testing.T) {
	f := &fakeController{decision: domain.GuardAllow, keys: map[string]string{}}
	g := &Globals{Socket: f.serve(t)}
	lin := &labelLinear{}
	l := &linearCmd{APIURL: lin.serve(t)}
	run := func(c linearLabelCmd) (string, error) {
		var out bytes.Buffer
		old := stdout
		stdout = &out
		t.Cleanup(func() { stdout = old })
		err := c.Run(g, l)
		stdout = old
		return out.String(), err
	}

	_, err := run(linearLabelCmd{IssueKey: "JOB-7", Op: "add", Labels: []string{"blocked"}})
	require.NoError(t, err)
	assert.Equal(t, []string{"Blocked"}, lin.labels)

	_, err = run(linearLabelCmd{IssueKey: "JOB-7", Op: "remove", Labels: []string{"Blocked"}})
	require.NoError(t, err)
	assert.Empty(t, lin.labels)

	_, err = run(linearLabelCmd{IssueKey: "JOB-7", Op: "add", Labels: []string{"nope"}})
	require.ErrorContains(t, err, `no label "nope" (have: Blocked, tracking)`)
	assert.Equal(t, 2, lin.mutations, "unknown label sends nothing")

	c := linearLabelCmd{IssueKey: "JOB-7", Op: "add", Labels: []string{"tracking"}}
	c.Key = "k1"
	_, err = run(c)
	require.NoError(t, err)
	out, err := run(c)
	require.NoError(t, err)
	assert.Equal(t, 3, lin.mutations, "same key: one mutation")
	assert.Contains(t, out, `"replayed": true`)
}

const authRefused = `{"errors":[{"message":"Authentication required, not authenticated","extensions":{"code":"AUTHENTICATION_ERROR"}}]}`

// linearApp is a Linear app with one active token, as Linear keeps per
// scope set: the controller and "someone else" both mint, and a mint
// revokes the token before it.
type linearApp struct {
	mu     sync.Mutex
	active string
	mints  int
	reqs   int // GraphQL requests
	stales []string
	// sticky: the controller hands back the token it has even when the
	// caller names it stale (a controller that cannot refresh).
	sticky bool
	held   string // the controller's cached token
}

func (a *linearApp) mintLocked() string {
	a.mints++
	a.active = "lin_oauth_" + strconv.Itoa(a.mints)
	return a.active
}

// otherMinter is another process minting for the same app.
func (a *linearApp) otherMinter() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.mintLocked()
}

func (a *linearApp) serveController(t *testing.T) string {
	t.Helper()
	sock := filepath.Join(controltest.ShortDir(t), "s")
	ln, err := net.Listen("unix", sock)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			nc, err := ln.Accept()
			if err != nil {
				return
			}
			gate := rpc.NewGate(nc)
			conn := acp.NewConnection(func(_ context.Context, method string, raw json.RawMessage) (any, *acp.RequestError) {
				raw, _ = rpc.SplitMeta(raw)
				a.mu.Lock()
				defer a.mu.Unlock()
				switch method {
				case rpc.MethodIdentityToken:
					var p rpc.IdentityParams
					_ = json.Unmarshal(raw, &p)
					if p.Stale != "" {
						a.stales = append(a.stales, p.Stale)
					}
					if a.held == "" || (p.Stale == a.held && !a.sticky) {
						a.held = a.mintLocked()
					}
					return rpc.IdentityTokenResult{Token: a.held}, nil
				case rpc.MethodActivityRecord:
					return struct{}{}, nil
				}
				return nil, acp.NewMethodNotFound(method)
			}, nc, gate)
			conn.SetLogger(slog.New(slog.DiscardHandler))
			gate.Open()
		}
	}()
	return sock
}

func (a *linearApp) serveGraphQL(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		a.mu.Lock()
		defer a.mu.Unlock()
		a.reqs++
		if r.Header.Get("Authorization") != "Bearer "+a.active {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = io.WriteString(w, authRefused)
			return
		}
		_, _ = io.WriteString(w, `{"data":{"issue":{"id":"i1","identifier":"JOB-7","title":"t","description":"","url":"u","state":{"id":"s","name":"Todo","type":"unstarted"},"team":{"id":"t1","key":"JOB"},"comments":{"nodes":[]}}}}`)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func runLinearIssue(t *testing.T, g *Globals, url string) (string, error) {
	t.Helper()
	out := captureStdout(t)
	err := linearIssueCmd{Key: "JOB-7"}.Run(g, &linearCmd{APIURL: url})
	return out.String(), err
}

// TestLinearSessionTokenRevoked (#866): the token a session got from the
// controller was revoked when another process minted for the same Linear
// app. The command asks the controller again naming the dead token, and
// succeeds, instead of failing "Authentication required".
func TestLinearSessionTokenRevoked(t *testing.T) {
	a := &linearApp{}
	g := &Globals{Socket: a.serveController(t)}
	url := a.serveGraphQL(t)

	// A first call caches the controller's token and works.
	_, err := runLinearIssue(t, g, url)
	require.NoError(t, err)
	assert.Empty(t, a.stales)

	// Another minter revokes it. The next call recovers in one retry.
	a.otherMinter()
	out, err := runLinearIssue(t, g, url)
	require.NoError(t, err)
	assert.Contains(t, out, `"identifier": "JOB-7"`)
	a.mu.Lock()
	defer a.mu.Unlock()
	assert.Equal(t, []string{"lin_oauth_1"}, a.stales, "the refused token is named")
	assert.Equal(t, 3, a.mints, "the controller's, the other's, one refresh")
}

// TestLinearSessionAuthFailureIsAnError: when the controller can only hand
// back the same dead token, the command fails with Linear's message without
// resending it and prints nothing, as it would for a missing issue.
func TestLinearSessionAuthFailureIsAnError(t *testing.T) {
	a := &linearApp{sticky: true}
	g := &Globals{Socket: a.serveController(t)}
	url := a.serveGraphQL(t)

	_, err := runLinearIssue(t, g, url)
	require.NoError(t, err)
	a.otherMinter()
	a.mu.Lock()
	before := a.reqs
	a.mu.Unlock()

	out, err := runLinearIssue(t, g, url)
	require.Error(t, err)
	assert.ErrorContains(t, err, "Authentication required, not authenticated")
	assert.Empty(t, out, "no output as if the read had worked")
	a.mu.Lock()
	defer a.mu.Unlock()
	assert.Equal(t, before+1, a.reqs, "the refused request only: the same token is not resent")
	assert.Len(t, a.stales, 1)
}
