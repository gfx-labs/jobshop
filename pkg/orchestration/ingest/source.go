package ingest

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
)

// WebhookSource verifies and parses HTTP webhook deliveries for one
// endpoint source (github, linear, generic, or a custom provider).
type WebhookSource interface {
	// Verify reports whether r and body are authenticated by secret for ep.
	Verify(ep config.IngestEndpoint, r *http.Request, body []byte, secret Secret) bool
	// Parse validates, filters and turns a verified delivery into a spool
	// Delivery. When status is http.StatusAccepted (202), the returned
	// Delivery is spooled. Any other status (e.g. 204 filtered, 400 bad
	// payload, 401 stale, 403 forbidden) is written back with msg when
	// non-empty.
	Parse(ep config.IngestEndpoint, r *http.Request, body []byte, now time.Time) (Delivery, int, string)
}

// VerifyHMACSHA256 reports whether sig is the hex-encoded HMAC-SHA256
// of body under key.
func VerifyHMACSHA256(sig string, key, body []byte) bool {
	got, err := hex.DecodeString(strings.TrimSpace(sig))
	if err != nil || len(got) == 0 {
		return false
	}
	mac := hmac.New(sha256.New, key)
	mac.Write(body)
	return hmac.Equal(mac.Sum(nil), got)
}

// DefaultWebhookSources returns the built-in webhook sources keyed by
// endpoint source name ("github", "linear", "azdo", "generic").
func DefaultWebhookSources() map[string]WebhookSource {
	return map[string]WebhookSource{
		config.IngestGitHub:  githubWebhookSource{},
		config.IngestLinear:  linearWebhookSource{},
		config.IngestAzDO:    azdoWebhookSource{},
		config.IngestGeneric: genericWebhookSource{},
	}
}

var defaultWebhookSources = DefaultWebhookSources()

type githubWebhookSource struct{}

func (githubWebhookSource) Verify(_ config.IngestEndpoint, r *http.Request, body []byte, secret Secret) bool {
	sig, _ := strings.CutPrefix(r.Header.Get("X-Hub-Signature-256"), "sha256=")
	return VerifyHMACSHA256(sig, secret.Key, body)
}

func (githubWebhookSource) Parse(ep config.IngestEndpoint, r *http.Request, body []byte, now time.Time) (Delivery, int, string) {
	kind := r.Header.Get("X-GitHub-Event")
	if !GitHubWanted(kind) {
		return Delivery{}, http.StatusNoContent, ""
	}
	var p struct {
		Repository *struct {
			FullName string `json:"full_name"`
		} `json:"repository"`
	}
	if err := json.Unmarshal(body, &p); err != nil {
		return Delivery{}, http.StatusBadRequest, "bad payload"
	}
	// With an allowlist, org-level and App deliveries that name no
	// repository are refused too: the endpoint is for those repos only.
	if len(ep.Repos) > 0 && (p.Repository == nil || !slices.ContainsFunc(ep.Repos, func(s string) bool {
		return strings.EqualFold(s, p.Repository.FullName)
	})) {
		return Delivery{}, http.StatusForbidden, "repository not allowed on this endpoint"
	}
	return Delivery{
		Endpoint: ep.Name, Source: SourceGitHub,
		DeliveryID: deliveryID(r.Header.Get("X-GitHub-Delivery"), body),
		Kind:       kind, ReceivedAt: now.UTC(),
		Headers: pick(r, "X-GitHub-Event", "X-GitHub-Delivery", "X-Hub-Signature-256", "X-GitHub-Hook-ID", "X-GitHub-Hook-Installation-Target-ID"),
		Payload: body,
	}, http.StatusAccepted, ""
}

type linearWebhookSource struct{}

func (linearWebhookSource) Verify(_ config.IngestEndpoint, r *http.Request, body []byte, secret Secret) bool {
	sig, _ := strings.CutPrefix(r.Header.Get("Linear-Signature"), "sha256=")
	return VerifyHMACSHA256(sig, secret.Key, body)
}

func (linearWebhookSource) Parse(ep config.IngestEndpoint, r *http.Request, body []byte, now time.Time) (Delivery, int, string) {
	var ev LinearEvent
	if err := json.Unmarshal(body, &ev); err != nil {
		return Delivery{}, http.StatusBadRequest, "bad payload"
	}
	if !ev.Fresh(now) {
		return Delivery{}, http.StatusUnauthorized, "stale"
	}
	if !ev.Wanted() {
		return Delivery{}, http.StatusNoContent, ""
	}
	return Delivery{
		Endpoint: ep.Name, Source: SourceLinear,
		DeliveryID: deliveryID(r.Header.Get("Linear-Delivery"), body),
		Kind:       ev.Type, ReceivedAt: now.UTC(),
		Headers: pick(r, "Linear-Delivery", "Linear-Event", "Linear-Signature"),
		Payload: body,
	}, http.StatusAccepted, ""
}

type genericWebhookSource struct{}

func (genericWebhookSource) Verify(ep config.IngestEndpoint, r *http.Request, body []byte, secret Secret) bool {
	sig, _ := strings.CutPrefix(r.Header.Get(ep.SignatureHeader), ep.SignaturePrefix)
	return VerifyHMACSHA256(sig, secret.Key, body)
}

func (genericWebhookSource) Parse(ep config.IngestEndpoint, r *http.Request, body []byte, now time.Time) (Delivery, int, string) {
	var id string
	if ep.DeliveryIDHeader != "" {
		id = r.Header.Get(ep.DeliveryIDHeader)
	}
	var names []string
	for _, n := range []string{ep.SignatureHeader, ep.DeliveryIDHeader} {
		if n != "" {
			names = append(names, n)
		}
	}
	d, err := GenericDelivery(ep, id, "", body, now, pick(r, names...))
	if err != nil {
		return Delivery{}, http.StatusBadRequest, "bad payload"
	}
	return d, http.StatusAccepted, ""
}
