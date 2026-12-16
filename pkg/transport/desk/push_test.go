package desk

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdh"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/orchestration/control/controltest"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

func unb64(t *testing.T, s string) []byte {
	t.Helper()
	b, err := b64.DecodeString(strings.Join(strings.Fields(s), ""))
	require.NoError(t, err)
	return b
}

// Controller commits wake notification delivery without a periodic state read.
func TestPushControllerEvents(t *testing.T) {
	root := controltest.NewRoot(t, "default_project: js\nprojects:\n  js: {}\n")
	c := controltest.StartWith(t, root)
	p := &Push{File: filepath.Join(root.Dir, "desk", "push.json"), Interval: time.Hour}
	s := New(Config{Root: root.Dir, Push: p}, c.Admin, nil)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	require.NoError(t, s.Start(ctx))
	c.PassUntil(func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.state.Primed
	}, "initial event subscription did not prime notifications")
	br := newBrowser(t, p.publicKey())
	require.NoError(t, p.subscribe(br.sub()))
	var ticket domain.Ticket
	c.Call(rpc.MethodTicketCreate, rpc.CreateParams{Title: "operator decision", Labels: []string{"needs-human"}}, &ticket)
	c.PassUntil(func() bool {
		br.mu.Lock()
		defer br.mu.Unlock()
		return len(br.got) > 0
	}, "controller commit did not deliver a notification")
	c.Call(rpc.MethodTicketClose, rpc.CloseParams{ID: ticket.ID}, nil)
	c.PassUntil(func() bool {
		br.mu.Lock()
		defer br.mu.Unlock()
		return len(br.got) > 1
	}, "resolving the item did not clear its notification")
	br.mu.Lock()
	defer br.mu.Unlock()
	require.Len(t, br.got, 2)
	assert.Equal(t, "item:ticket:"+ticket.ID, br.got[0].Tag)
	assert.Equal(t, PushMessage{Clear: true, Tag: br.got[0].Tag}, br.got[1])
}

// browser is a fake push service plus user agent: it checks VAPID and
// decrypts what it receives.
type browser struct {
	t    *testing.T
	key  *ecdh.PrivateKey
	auth []byte
	srv  *httptest.Server
	mu   sync.Mutex
	got  []PushMessage
	gone bool
}

func newBrowser(t *testing.T, vapidPub string) *browser {
	b := &browser{t: t, auth: make([]byte, 16)}
	var err error
	b.key, err = ecdh.P256().GenerateKey(rand.Reader)
	require.NoError(t, err)
	_, _ = rand.Read(b.auth)
	b.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if b.gone {
			w.WriteHeader(http.StatusGone)
			return
		}
		b.checkVAPID(r.Header.Get("Authorization"), vapidPub)
		body, _ := io.ReadAll(r.Body)
		var m PushMessage
		require.NoError(t, json.Unmarshal(b.decrypt(body), &m))
		b.mu.Lock()
		b.got = append(b.got, m)
		b.mu.Unlock()
		w.WriteHeader(http.StatusCreated)
	}))
	t.Cleanup(b.srv.Close)
	return b
}

func (b *browser) sub() Subscription {
	var s Subscription
	s.Endpoint = b.srv.URL + "/push/abc"
	s.Keys.P256dh = b64.EncodeToString(b.key.PublicKey().Bytes())
	s.Keys.Auth = b64.EncodeToString(b.auth)
	return s
}

func (b *browser) checkVAPID(h, pub string) {
	t := b.t
	rest, ok := strings.CutPrefix(h, "vapid t=")
	require.True(t, ok, h)
	jwt, k, ok := strings.Cut(rest, ", k=")
	require.True(t, ok)
	assert.Equal(t, pub, k)
	parts := strings.Split(jwt, ".")
	require.Len(t, parts, 3)
	var claims map[string]any
	require.NoError(t, json.Unmarshal(unb64(t, parts[1]), &claims))
	assert.Equal(t, b.srv.URL, claims["aud"])
	pk, err := ecdsa.ParseUncompressedPublicKey(elliptic.P256(), unb64(t, k))
	require.NoError(t, err)
	sig := unb64(t, parts[2])
	sum := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	assert.True(t, ecdsa.Verify(pk, sum[:], new(big.Int).SetBytes(sig[:32]), new(big.Int).SetBytes(sig[32:])))
}

func (b *browser) decrypt(body []byte) []byte {
	t := b.t
	salt, rs, n := body[:16], binary.BigEndian.Uint32(body[16:20]), int(body[20])
	assert.EqualValues(t, 4096, rs)
	asPub, ct := body[21:21+n], body[21+n:]
	pk, err := ecdh.P256().NewPublicKey(asPub)
	require.NoError(t, err)
	shared, err := b.key.ECDH(pk)
	require.NoError(t, err)
	info := "WebPush: info\x00" + string(b.key.PublicKey().Bytes()) + string(asPub)
	ikm, _ := hkdf.Key(sha256.New, shared, b.auth, info, 32)
	prk, _ := hkdf.Extract(sha256.New, ikm, salt)
	cek, _ := hkdf.Expand(sha256.New, prk, "Content-Encoding: aes128gcm\x00", 16)
	nonce, _ := hkdf.Expand(sha256.New, prk, "Content-Encoding: nonce\x00", 12)
	blk, _ := aes.NewCipher(cek)
	gcm, _ := cipher.NewGCM(blk)
	pt, err := gcm.Open(nil, nonce, ct, nil)
	require.NoError(t, err)
	pt = bytes.TrimRight(pt, "\x00")
	require.NotEmpty(t, pt)
	require.Equal(t, byte(2), pt[len(pt)-1])
	return pt[:len(pt)-1]
}

// TestPushAttention: an item already waiting is not pushed; a new one is,
// once; a gone subscription is dropped; state survives a restart.
func TestPushAttention(t *testing.T) {
	ctx := context.Background()
	file := filepath.Join(t.TempDir(), "push.json")
	p := &Push{File: file}
	require.NoError(t, p.open())
	br := newBrowser(t, p.publicKey())
	require.NoError(t, p.subscribe(br.sub()))

	old := AttentionItem{Kind: "ticket", ID: "js-1", Title: "old", Why: "escalation"}
	assert.Empty(t, p.diff([]AttentionItem{old}))
	fresh := AttentionItem{Kind: "run", ID: "js-2", Title: "deploy blocked", Why: "run needs a human"}
	got := p.diff([]AttentionItem{old, fresh})
	require.Len(t, got, 1)
	p.send(ctx, got[0], t.Logf)
	assert.Equal(t, []PushMessage{{Title: "deploy blocked", Body: "run needs a human", Tag: "item:run:js-2", URL: "./?item=run%3Ajs-2"}}, br.got)
	assert.Empty(t, p.diff([]AttentionItem{old, fresh}))

	// Restart keeps the key, subscription and sent list.
	p2 := &Push{File: file}
	require.NoError(t, p2.open())
	assert.Equal(t, p.publicKey(), p2.publicKey())
	assert.Empty(t, p2.diff([]AttentionItem{old, fresh}))
	assert.Empty(t, p2.diff([]AttentionItem{old, fresh, {Kind: rpc.AttentionResource, ID: "reviewer", Title: "full"}}))
	cleared := p2.diff([]AttentionItem{old})
	require.Len(t, cleared, 1)
	p2.send(ctx, cleared[0], t.Logf)
	assert.Equal(t, PushMessage{Clear: true, Tag: "item:run:js-2"}, br.got[len(br.got)-1])

	br.gone = true
	p2.send(ctx, PushMessage{Title: "x"}, t.Logf)
	assert.Empty(t, p2.state.Subs)
}

// TestPushRoutes: routes exist only with push on, and need the CSRF header.
func TestPushRoutes(t *testing.T) {
	off := New(Config{}, &fakeCtl{}, nil).Handler()
	assert.Equal(t, http.StatusOK, get(t, off, "/api/push/key", nil).Code)
	p := &Push{File: filepath.Join(t.TempDir(), "push.json")}
	s := New(Config{Push: p}, &fakeCtl{results: map[string]any{rpc.MethodRunList + ":" + domain.RunNeedsHuman: []domain.Ticket{}}}, nil)
	require.NoError(t, p.open())
	var k map[string]string
	get(t, s.Handler(), "/api/push/key", &k)
	assert.Equal(t, p.publicKey(), k["key"])
	req := httptest.NewRequest(http.MethodPost, "/api/push/subscribe", strings.NewReader(`{}`))
	req.Host = "localhost"
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, req)
	assert.Equal(t, http.StatusForbidden, w.Code)
}
