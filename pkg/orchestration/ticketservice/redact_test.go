package ticketservice_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ticketservice"
	"github.com/gfx-labs/jobshop/pkg/support/redact"
	"github.com/gfx-labs/jobshop/pkg/testutil"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

const fakeGHToken = "ghp_" + "Zx9Qw3Er5Ty7Ui9Op1As3Df5Gh7Jk9Lz1Xc3V"

func TestRedactWriteAndSecretScan(t *testing.T) {
	t.Parallel()
	var recorded []string
	cfg := &config.Config{}
	svc := &ticketservice.Service{
		Config: func() *config.Config { return cfg },
		RecordRedacted: func(actor, what, target string) {
			recorded = append(recorded, actor+":"+what+":"+target)
		},
	}

	plain := "nothing sensitive here"
	svc.RedactWrite("js-s1", "comment on", "js-1", &plain)
	assert.Equal(t, "nothing sensitive here", plain)
	assert.Empty(t, recorded, "clean text records nothing")

	secret := "token " + fakeGHToken
	svc.RedactWrite("js-s1", "comment on", "js-1", &secret)
	assert.NotContains(t, secret, fakeGHToken)
	assert.Contains(t, secret, redact.Mask)
	assert.Equal(t, []string{"js-s1:comment on:js-1"}, recorded)

	res := svc.SecretScan(rpc.SecretScanParams{Texts: []rpc.SecretText{{From: "body", Text: "x " + fakeGHToken}}})
	require.Len(t, res.Findings, 1)
	assert.Equal(t, "body", res.Findings[0].From)
}

func TestRedactFile(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	red := redact.New(nil)

	txt := filepath.Join(dir, "log.txt")
	testutil.WriteText(t, txt, "line\nkey "+fakeGHToken+"\n")
	changed, err := ticketservice.RedactFile(red, txt)
	require.NoError(t, err)
	assert.True(t, changed)
	b, err := os.ReadFile(txt)
	require.NoError(t, err)
	assert.NotContains(t, string(b), fakeGHToken)

	// Binary files are left untouched.
	bin := filepath.Join(dir, "blob.bin")
	testutil.WriteText(t, bin, "\x00"+fakeGHToken)
	changed, err = ticketservice.RedactFile(red, bin)
	require.NoError(t, err)
	assert.False(t, changed)
}
