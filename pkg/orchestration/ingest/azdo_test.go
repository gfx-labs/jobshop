package ingest_test

import (
	"bytes"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
)

func TestAzDOWebhookAuthAndSubjects(t *testing.T) {
	sp, err := ingest.OpenSpool(t.Context(), filepath.Join(t.TempDir(), "spool.db"))
	require.NoError(t, err)
	defer func() { _ = sp.Close() }()

	now := time.Date(2026, 12, 22, 18, 30, 0, 0, time.UTC)
	h := &ingest.Handler{
		Spool: sp,
		Endpoints: []config.IngestEndpoint{
			{Name: "azdo-main", Source: config.IngestAzDO, Path: "/azdo/webhook", Projects: []string{"Alpha"}},
		},
		Secret: func(config.IngestEndpoint) (ingest.Secret, error) {
			return ingest.Secret{Key: []byte("hook-secret")}, nil
		},
		Now: func() time.Time { return now },
	}
	mux := h.Mux()

	commentPayload := []byte(`{
		"id": "11111111-2222-3333-4444-555555555555",
		"eventType": "workitem.commented",
		"createdDate": "2026-12-22T18:29:00Z",
		"resource": {
			"id": 42,
			"fields": {"System.TeamProject": "Alpha"},
			"comment": {
				"id": 7,
				"text": "Please check",
				"createdDate": "2026-12-22T18:29:00Z",
				"createdBy": {"id": "u1", "displayName": "Alice", "uniqueName": "alice@example.com"}
			}
		},
		"resourceContainers": {
			"account": {"baseUrl": "https://dev.azure.com/myorg/"}
		}
	}`)

	// Missing auth -> 401.
	req := httptest.NewRequest(http.MethodPost, "/azdo/webhook", bytes.NewReader(commentPayload))
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusUnauthorized, rec.Code)

	// Basic auth (user:hook-secret) -> 202.
	req = httptest.NewRequest(http.MethodPost, "/azdo/webhook", bytes.NewReader(commentPayload))
	req.Header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte("jobshop:hook-secret")))
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusAccepted, rec.Code)

	// Updated event via Bearer auth -> 202 and extracts workItemId from resource.workItemId.
	updatePayload := []byte(`{
		"id": "22222222-2222-3333-4444-555555555555",
		"eventType": "workitem.updated",
		"resource": {
			"id": 999,
			"workItemId": 42,
			"revision": {"id": 42, "fields": {"System.TeamProject": "Alpha"}},
			"revisedBy": {"uniqueName": "bob@example.com"}
		},
		"resourceContainers": {
			"account": {"baseUrl": "https://dev.azure.com/myorg/"}
		}
	}`)
	req = httptest.NewRequest(http.MethodPost, "/azdo/webhook", bytes.NewReader(updatePayload))
	req.Header.Set("Authorization", "Bearer hook-secret")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusAccepted, rec.Code)

	// Disallowed project -> 403.
	otherPayload := []byte(`{
		"id": "33333333-2222-3333-4444-555555555555",
		"eventType": "workitem.created",
		"resource": {"id": 50, "fields": {"System.TeamProject": "Beta"}}
	}`)
	req = httptest.NewRequest(http.MethodPost, "/azdo/webhook", bytes.NewReader(otherPayload))
	req.Header.Set("Authorization", "Bearer hook-secret")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusForbidden, rec.Code)

	// Unwanted event type -> 204.
	buildPayload := []byte(`{"id": "44444444-2222-3333-4444-555555555555", "eventType": "build.complete", "resource": {"id": 1}}`)
	req = httptest.NewRequest(http.MethodPost, "/azdo/webhook", bytes.NewReader(buildPayload))
	req.Header.Set("Authorization", "Bearer hook-secret")
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusNoContent, rec.Code)

	rows, err := sp.Rows(t.Context(), 10)
	require.NoError(t, err)
	require.Len(t, rows, 2)

	it1, err := ingest.InboxItem(rows[0])
	require.NoError(t, err)
	assert.Equal(t, ingest.SourceAzDO, it1.Source)
	assert.Equal(t, "myorg/Alpha", it1.RepoOrTeam)
	assert.Equal(t, int64(42), it1.Number)
	assert.Equal(t, "7", it1.CommentID)
	assert.Equal(t, "alice@example.com", it1.Actor)
	assert.Contains(t, it1.NaturalKey, "azdo:comment:myorg/alpha#42:7:")

	it2, err := ingest.InboxItem(rows[1])
	require.NoError(t, err)
	assert.Equal(t, int64(42), it2.Number)
	assert.Equal(t, "bob@example.com", it2.Actor)
}
