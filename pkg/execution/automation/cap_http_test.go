package automation_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gfx-labs/jobshop/pkg/execution/automation"
)

func TestHTTPAuthJSONAndRedirects(t *testing.T) {
	var foreignRequests atomic.Int32
	foreign := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		foreignRequests.Add(1)
		if r.Header.Get("Authorization") != "" || r.Header.Get("X-Credential") != "" {
			t.Error("credential leaked across origin")
		}
	}))
	defer foreign.Close()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/public-redirect" {
			http.Redirect(w, r, foreign.URL, http.StatusFound)
			return
		}
		if r.Header.Get("Authorization") != "Bearer secret" {
			t.Error("missing named credential")
		}
		if r.URL.Path == "/redirect" {
			http.Redirect(w, r, foreign.URL, http.StatusFound)
			return
		}
		if r.Method != http.MethodPost || r.Header.Get("Content-Type") != "application/json" {
			t.Error("wrong JSON request contract")
		}
		data, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		if string(data) != "{\"nested\":[1,true]}" {
			t.Errorf("wrong JSON body %s", data)
		}
		_, _ = io.WriteString(w, `{"value":9007199254740993}`)
	}))
	defer server.Close()
	options := automation.Options{AllowHTTP: true, Auth: map[string]automation.Credential{"service": {Origins: []string{server.URL}, Headers: map[string]string{"Authorization": "Bearer secret"}}}}
	engine := hook(t, `def handle(url):
    response = http.post(url, auth="service", json={"nested": [1, True]})
    return {"status": response.status_code, "value": response.json()["value"]}
`, options)
	result, err := engine.Invoke(t.Context(), "main.star:handle", server.URL)
	if err != nil {
		t.Fatal(err)
	}
	if result.Output["value"] != int64(9007199254740993) {
		t.Fatalf("JSON conversion lost data: %#v", result.Output)
	}
	for _, url := range []string{foreign.URL, server.URL + "/redirect"} {
		if _, err := engine.Invoke(t.Context(), "main.star:handle", url); err == nil {
			t.Fatal("allowed credential origin violation")
		}
	}
	if foreignRequests.Load() != 0 {
		t.Fatal("authenticated redirect reached another origin")
	}
	public := hook(t, "def handle(url):\n    return {\"status\": http.get(url, headers={\"Authorization\": \"caller-secret\", \"X-Credential\": \"custom-secret\"}).status_code}\n", automation.Options{AllowHTTP: true})
	if _, err := public.Invoke(t.Context(), "main.star:handle", server.URL+"/public-redirect"); err != nil {
		t.Fatal(err)
	}
	if foreignRequests.Load() != 1 {
		t.Fatal("unauthenticated redirect did not reach destination")
	}
}

func TestHTTPResponseLimitAndCancellation(t *testing.T) {
	started := make(chan struct{})
	var smallRequests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/small" {
			smallRequests.Add(1)
			_, _ = io.WriteString(w, "{}")
			return
		}
		if r.URL.Path == "/large" {
			_, _ = io.WriteString(w, strings.Repeat("x", 100))
			return
		}
		close(started)
		<-r.Context().Done()
	}))
	defer server.Close()
	engine := hook(t, "def handle(url):\n    return http.get(url).text\n", automation.Options{AllowHTTP: true, Limits: automation.Limits{OutputBytes: 10}})
	if _, err := engine.Invoke(t.Context(), "main.star:handle", server.URL+"/large"); err == nil || !strings.Contains(err.Error(), "byte limit") {
		t.Fatalf("unbounded HTTP output: %v", err)
	}
	quota := hook(t, "def handle(url):\n    http.get(url)\n    return http.get(url).text\n", automation.Options{AllowHTTP: true, Limits: automation.Limits{Calls: 1}})
	if _, err := quota.Invoke(t.Context(), "main.star:handle", server.URL+"/small"); err == nil || !strings.Contains(err.Error(), "call limit") {
		t.Fatalf("unbounded capability calls: %v", err)
	}
	if smallRequests.Load() != 1 {
		t.Fatalf("call budget allowed %d requests", smallRequests.Load())
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { _, err := engine.Invoke(ctx, "main.star:handle", server.URL); done <- err }()
	<-started
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("HTTP cancellation succeeded")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("HTTP cancellation blocked")
	}
}

func TestHTTPRequestMethodsAndValidation(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("X-Method", r.Method)
		w.Header().Set("Content-Type", "application/json")
		resp, _ := json.Marshal(map[string]any{
			"method":       r.Method,
			"body":         string(body),
			"content_type": r.Header.Get("Content-Type"),
		})
		_, _ = w.Write(resp)
	}))
	defer server.Close()

	engine := hook(t, `def handle(url):
    g = http.request("get", url).json()
    p = http.request("put", url, json={"k": "v"}).json()
    pa = http.request("PATCH", url, body="patch-data").json()
    d = http.request("delete", url).json()
    db = http.request("DELETE", url, body="reason").json()
    return {"get": g, "put": p, "patch": pa, "delete": d, "delete_body": db}
`, automation.Options{AllowHTTP: true})

	res, err := engine.Invoke(t.Context(), "main.star:handle", server.URL)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]struct{ method, body, ct string }{
		"get":         {http.MethodGet, "", ""},
		"put":         {http.MethodPut, `{"k":"v"}`, "application/json"},
		"patch":       {http.MethodPatch, "patch-data", ""},
		"delete":      {http.MethodDelete, "", ""},
		"delete_body": {http.MethodDelete, "reason", ""},
	}
	for key, w := range want {
		got := res.Output[key].(map[string]any)
		if got["method"] != w.method || got["body"] != w.body || got["content_type"] != w.ct {
			t.Fatalf("%s: got %#v, want %+v", key, got, w)
		}
	}

	for name, src := range map[string]string{
		"unknown method": `def handle(url): return http.request("TRACE", url).status_code`,
		"get with body":  `def handle(url): return http.request("GET", url, body="x").status_code`,
		"body and json":  `def handle(url): return http.request("PUT", url, body="x", json={"a": 1}).status_code`,
	} {
		bad := hook(t, src, automation.Options{AllowHTTP: true})
		if _, err := bad.Invoke(t.Context(), "main.star:handle", server.URL); err == nil {
			t.Fatalf("%s: expected error", name)
		}
	}

	disabled := hook(t, `def handle(url): return http.request("PUT", url).status_code`, automation.Options{})
	if _, err := disabled.Invoke(t.Context(), "main.star:handle", server.URL); err == nil || !strings.Contains(err.Error(), "disabled") {
		t.Fatalf("disabled http.request: got %v", err)
	}
}

func TestHTTPResolveAuthOriginAndRedaction(t *testing.T) {
	const mintedSecret = "minted-dyn-secret-98765"
	var foreignRequests atomic.Int32
	foreign := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) {
		foreignRequests.Add(1)
	}))
	defer foreign.Close()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/redirect" {
			http.Redirect(w, r, foreign.URL, http.StatusFound)
			return
		}
		if r.Header.Get("X-API-Token") != "Token "+mintedSecret && r.Header.Get("Authorization") != "Bearer static-wins" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		// Echo the received token to verify secret redaction in logs, errors, and observations.
		_, _ = io.WriteString(w, "echo:"+mintedSecret)
	}))
	defer server.Close()

	var resolveCalls atomic.Int32
	var records []automation.Observation
	options := automation.Options{
		AllowHTTP: true,
		Auth: map[string]automation.Credential{
			"static": {Origins: []string{server.URL}, Headers: map[string]string{"Authorization": "Bearer static-wins"}},
		},
		ResolveAuth: func(_ context.Context, name string) (automation.Credential, error) {
			resolveCalls.Add(1)
			if name != "jira" {
				return automation.Credential{}, errors.New("unknown HTTP credential handle")
			}
			return automation.Credential{
				Origins: []string{server.URL},
				Headers: map[string]string{"X-API-Token": "Token " + mintedSecret},
			}, nil
		},
		Observe: func(_ context.Context, o automation.Observation) error {
			records = append(records, o)
			return nil
		},
	}

	// Static Auth takes precedence over ResolveAuth.
	staticEngine := hook(t, `def handle(url):
    return {"status": http.request("GET", url, auth="static").status_code}
`, options)
	res, err := staticEngine.Invoke(t.Context(), "main.star:handle", server.URL)
	if err != nil {
		t.Fatal(err)
	}
	if res.Output["status"] != int64(http.StatusOK) {
		t.Fatalf("static auth status: %#v", res.Output)
	}
	if resolveCalls.Load() != 0 {
		t.Fatalf("ResolveAuth should not be called for static handle, got %d", resolveCalls.Load())
	}

	// Dynamic ResolveAuth succeeds for matching origin and redacts echoed secret everywhere.
	records = nil
	dynEngine := hook(t, `def handle(url):
    resp = http.request("PATCH", url, {"Authorization": "Bearer caller-secret-abc"}, auth="jira", body="update")
    print(resp.text)
    fail(resp.text)
`, options)
	res, err = dynEngine.Invoke(t.Context(), "main.star:handle", server.URL)
	if err == nil {
		t.Fatal("expected script fail()")
	}
	if strings.Contains(err.Error(), mintedSecret) || strings.Contains(res.Logs, mintedSecret) {
		t.Fatalf("minted secret leaked in error or logs: logs=%q err=%v", res.Logs, err)
	}
	if !strings.Contains(res.Logs, "[redacted]") {
		t.Fatalf("expected redaction marker in logs, got %q", res.Logs)
	}
	rawRecords, marshalErr := json.Marshal(records)
	if marshalErr != nil {
		t.Fatal(marshalErr)
	}
	if strings.Contains(string(rawRecords), mintedSecret) || strings.Contains(string(rawRecords), "caller-secret-abc") {
		t.Fatalf("secret leaked in observations: %s", rawRecords)
	}
	if len(records) != 2 || !records[1].Redacted || records[1].Capability != "http.request" {
		t.Fatalf("unexpected observations: %#v", records)
	}

	// Origin mismatch and cross-origin redirect are rejected without contacting foreign server.
	okEngine := hook(t, `def handle(url):
    return {"status": http.request("PUT", url, auth="jira", body="x").status_code}
`, options)
	for _, target := range []string{foreign.URL, server.URL + "/redirect"} {
		if _, err := okEngine.Invoke(t.Context(), "main.star:handle", target); err == nil {
			t.Fatalf("expected origin rejection for %s", target)
		}
	}
	if foreignRequests.Load() != 0 {
		t.Fatalf("foreign server received %d requests", foreignRequests.Load())
	}

	// Unknown handle returns ResolveAuth error.
	unknownEngine := hook(t, `def handle(url):
    return http.request("GET", url, auth="missing").status_code
`, options)
	if _, err := unknownEngine.Invoke(t.Context(), "main.star:handle", server.URL); err == nil || !strings.Contains(err.Error(), "unknown HTTP credential handle") {
		t.Fatalf("expected unknown credential error, got %v", err)
	}
}

func TestHTTPRequestReplay(t *testing.T) {
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.Header().Set("X-Replay", "yes")
		_, _ = io.WriteString(w, `{"id":42,"method":"`+r.Method+`"}`)
	}))
	defer server.Close()

	var completed automation.Observation
	source := `def handle(url):
    resp = http.request("PATCH", url, json={"state": "closed"})
    return {"status": resp.status_code, "header": resp.headers["x-replay"], "id": resp.json()["id"], "method": resp.json()["method"], "same": resp.text == resp.body}
`
	first := hook(t, source, automation.Options{
		AllowHTTP: true,
		Observe: func(_ context.Context, o automation.Observation) error {
			if o.Phase == "completed" {
				completed = o
			}
			return nil
		},
	})
	res1, err := first.Invoke(t.Context(), "main.star:handle", server.URL)
	if err != nil {
		t.Fatal(err)
	}
	if hits.Load() != 1 || completed.Capability != "http.request" {
		t.Fatalf("unexpected initial run: hits=%d cap=%q", hits.Load(), completed.Capability)
	}

	replayed := hook(t, source, automation.Options{
		AllowHTTP: true,
		Replay: func(_ context.Context, o automation.Observation) (any, bool, error) {
			if o.Capability != completed.Capability || o.InputDigest != completed.InputDigest {
				return nil, false, nil
			}
			return completed.Result, true, nil
		},
	})
	res2, err := replayed.Invoke(t.Context(), "main.star:handle", server.URL)
	if err != nil {
		t.Fatal(err)
	}
	if hits.Load() != 1 {
		t.Fatalf("replay hit network: hits=%d", hits.Load())
	}
	if res2.Output["id"] != int64(42) || res2.Output["method"] != http.MethodPatch || res2.Output["header"] != "yes" || res2.Output["same"] != true {
		t.Fatalf("replayed output mismatch: got=%#v want=%#v", res2.Output, res1.Output)
	}

	// Replay enforces AllowHTTP grant for http.request.
	denied := hook(t, source, automation.Options{
		AllowHTTP: false,
		Replay: func(_ context.Context, _ automation.Observation) (any, bool, error) {
			return completed.Result, true, nil
		},
	})
	if _, err := denied.Invoke(t.Context(), "main.star:handle", server.URL); err == nil || !strings.Contains(err.Error(), "disabled") {
		t.Fatalf("expected disabled error on replay, got %v", err)
	}
}
