package desk

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	webpush "github.com/SherClockHolmes/webpush-go"
)

// Web Push (RFC 8030) with aes128gcm payload encryption (RFC 8291) and
// VAPID (RFC 8292). Browsers' push services (FCM, Mozilla, Apple) all
// take this, so no vendor SDK or account is needed.

var b64 = base64.RawURLEncoding

// Subscription is the browser PushSubscription JSON.
type Subscription = webpush.Subscription

// VAPID is the application server key pair browsers subscribe against.
type VAPID struct {
	Private string `json:"private"` // base64url raw scalar
	key     *ecdsa.PrivateKey
}

// NewVAPID makes a new key pair.
func NewVAPID() (*VAPID, error) {
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	b, err := k.Bytes()
	if err != nil {
		return nil, err
	}
	return &VAPID{Private: b64.EncodeToString(b), key: k}, nil
}

func (v *VAPID) load() error {
	if v.key != nil {
		return nil
	}
	b, err := b64.DecodeString(v.Private)
	if err != nil {
		return err
	}
	k, err := ecdsa.ParseRawPrivateKey(elliptic.P256(), b)
	if err != nil {
		return err
	}
	v.key = k
	return nil
}

// Public is the uncompressed public key, base64url: the browser's
// applicationServerKey.
func (v *VAPID) Public() (string, error) {
	if err := v.load(); err != nil {
		return "", err
	}
	b, err := v.key.PublicKey.Bytes()
	if err != nil {
		return "", err
	}
	return b64.EncodeToString(b), nil
}

// errGone means the push service dropped the subscription (404, 410).
var errGone = errors.New("subscription gone")

// Send encrypts payload for sub and posts it. errGone means delete sub.
func (v *VAPID) Send(ctx context.Context, c *http.Client, sub Subscription, subject string, payload []byte) error {
	pub, err := v.Public()
	if err != nil {
		return err
	}
	res, err := webpush.SendNotificationWithContext(ctx, payload, &sub, &webpush.Options{
		HTTPClient: c, Subscriber: strings.TrimPrefix(subject, "mailto:"), TTL: 86400, Urgency: webpush.UrgencyHigh,
		VAPIDPublicKey: pub, VAPIDPrivateKey: v.Private,
	})
	if err != nil {
		return err
	}
	defer func() { _ = res.Body.Close() }()
	msg, _ := io.ReadAll(io.LimitReader(res.Body, 512))
	switch {
	case res.StatusCode == http.StatusNotFound || res.StatusCode == http.StatusGone:
		return errGone
	case res.StatusCode/100 != 2:
		return fmt.Errorf("push service: %s: %s", res.Status, bytes.TrimSpace(msg))
	}
	return nil
}

// encrypt is RFC 8291 aes128gcm in one record of 4096.
