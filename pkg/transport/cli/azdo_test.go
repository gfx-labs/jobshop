package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	acp "github.com/coder/acp-go-sdk"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/orchestration/control/controltest"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func TestAzDOCLI(t *testing.T) {
	azSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/Alpha/_apis/wit/workitems/42":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id": 42,
				"fields": map[string]any{
					"System.TeamProject":  "Alpha",
					"System.Title":        "Board item",
					"System.State":        "New",
					"System.WorkItemType": "User Story",
					"System.Tags":         "agent",
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/Alpha/_apis/wit/workitems/42/comments":
			_ = json.NewEncoder(w).Encode(map[string]any{"comments": []any{}})
		case r.Method == http.MethodGet && r.URL.Path == "/Alpha/_apis/wit/workitemtypes/User Story/states":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"value": []map[string]string{{"name": "New", "category": "Proposed"}},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/Alpha/_apis/wit/workitems/42/comments":
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 9, "text": "hello"})
		default:
			http.Error(w, "unexpected "+r.Method+" "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer azSrv.Close()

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
				switch method {
				case rpc.MethodIdentityToken:
					var p rpc.IdentityParams
					_ = json.Unmarshal(raw, &p)
					return rpc.IdentityTokenResult{
						Identity:   "boards",
						Kind:       "azdo",
						Token:      "pat-xyz",
						APIURL:     azSrv.URL,
						AuthScheme: "Basic",
					}, nil
				case rpc.MethodSecretScan:
					return rpc.SecretScanResult{}, nil
				}
				return nil, acp.NewMethodNotFound(method)
			}, nc, gate)
			conn.SetLogger(slog.New(slog.DiscardHandler))
			gate.Open()
		}
	}()

	run := func(args ...string) string {
		var outBuf, errBuf bytes.Buffer
		prevOut, prevErr := stdout, stderr
		stdout, stderr = &outBuf, &errBuf
		defer func() { stdout, stderr = prevOut, prevErr }()
		code := Main(append([]string{"--socket", sock}, args...), nil)
		require.Equal(t, 0, code, "args=%v out=%s err=%s", args, outBuf.String(), errBuf.String())
		return outBuf.String()
	}

	out := run("azdo", "show", "myorg/Alpha#42")
	assert.Contains(t, out, `"Board item"`)

	out = run("azdo", "eligible", "azdo:myorg/Alpha#42")
	assert.Contains(t, out, `"eligible": true`)

	out = run("azdo", "comment", "myorg/Alpha#42", "hello")
	assert.Contains(t, out, `"id": "9"`)
}
