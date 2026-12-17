package desk_test

import (
	"bufio"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/orchestration/control/controltest"
	"github.com/gfx-labs/jobshop/pkg/transport/desk"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// TestLiveProjectLimited: a Desk user limited to some projects cannot read
// the system section (pools span every project), and still gets the
// sections it can instead of an error that ends the stream.
func TestLiveProjectLimited(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	root := controltest.NewRoot(t, `projects: {js: {}, hed: {}}
default_project: js
desk:
  access:
    users: {h@x: operator}
    projects: {h@x: [hed]}
`)
	controltest.StartWith(t, root)
	proxies, err := desk.ParseTrustedProxies([]string{"127.0.0.1"})
	require.NoError(t, err)
	server := httptest.NewServer(desk.New(desk.Config{Root: root.Dir, UserHeader: "X-User", TrustedProxies: proxies}, rpc.Socket{Path: root.AdminSocket()}, nil).Handler())
	defer server.Close()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/api/live", nil)
	require.NoError(t, err)
	req.Header.Set("X-User", "h@x")
	res, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = res.Body.Close() }()
	require.Equal(t, http.StatusOK, res.StatusCode)

	scanner := bufio.NewScanner(res.Body)
	scanner.Buffer(make([]byte, 4096), 2<<20)
	var kind string
	for scanner.Scan() {
		line := scanner.Text()
		if value, ok := strings.CutPrefix(line, "event: "); ok {
			kind = value
		}
		if data, ok := strings.CutPrefix(line, "data: "); ok {
			require.NotEqual(t, "error", kind, data)
			require.NotEqual(t, "system", kind)
			if kind == "chats" {
				return // sections come in order: system was skipped
			}
		}
	}
	t.Fatalf("live stream ended: %v", scanner.Err())
}
