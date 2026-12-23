package ingest

import (
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
)

// AzDOEvent is the subset of an Azure DevOps Service Hook payload read by
// jobshop for workitem.created, workitem.updated, workitem.commented,
// workitem.deleted, and workitem.restored events.
type AzDOEvent struct {
	ID          string    `json:"id"`
	EventType   string    `json:"eventType"`
	CreatedDate time.Time `json:"createdDate"`
	Resource    struct {
		ID         int64          `json:"id"`
		WorkItemID int64          `json:"workItemId"` // workitem.updated puts the work item id here
		Fields     map[string]any `json:"fields"`
		Revision   *struct {
			ID     int64          `json:"id"`
			Fields map[string]any `json:"fields"`
		} `json:"revision"`
		Comment *struct {
			ID          int64     `json:"id"`
			Text        string    `json:"text"`
			CreatedDate time.Time `json:"createdDate"`
			CreatedBy   *struct {
				ID          string `json:"id"`
				DisplayName string `json:"displayName"`
				UniqueName  string `json:"uniqueName"`
			} `json:"createdBy"`
		} `json:"comment"`
		RevisedBy *struct {
			ID          string `json:"id"`
			DisplayName string `json:"displayName"`
			UniqueName  string `json:"uniqueName"`
		} `json:"revisedBy"`
		Links *struct {
			HTML *struct {
				Href string `json:"href"`
			} `json:"html"`
		} `json:"_links"`
	} `json:"resource"`
	ResourceContainers *struct {
		Collection *struct {
			BaseURL string `json:"baseUrl"`
		} `json:"collection"`
		Account *struct {
			BaseURL string `json:"baseUrl"`
		} `json:"account"`
	} `json:"resourceContainers"`
}

// Wanted reports whether e is a work item event jobshop handles.
func (e AzDOEvent) Wanted() bool {
	switch strings.ToLower(strings.TrimSpace(e.EventType)) {
	case "workitem.created", "workitem.updated", "workitem.commented", "workitem.deleted", "workitem.restored":
		return e.WorkItemID() > 0
	default:
		return false
	}
}

// WorkItemID returns the work item id across all Azure Boards event shapes.
func (e AzDOEvent) WorkItemID() int64 {
	if e.Resource.WorkItemID > 0 {
		return e.Resource.WorkItemID
	}
	if e.Resource.Revision != nil && e.Resource.Revision.ID > 0 {
		return e.Resource.Revision.ID
	}
	return e.Resource.ID
}

func (e AzDOEvent) fields() map[string]any {
	if e.Resource.Revision != nil && len(e.Resource.Revision.Fields) > 0 {
		return e.Resource.Revision.Fields
	}
	return e.Resource.Fields
}

// Project returns the Azure DevOps project name carried in the payload.
func (e AzDOEvent) Project() string {
	if s, ok := e.fields()["System.TeamProject"].(string); ok && strings.TrimSpace(s) != "" {
		return strings.TrimSpace(s)
	}
	return ""
}

// Organization extracts the Azure DevOps organization segment from the
// collection/account base URL or work item HTML link when present.
func (e AzDOEvent) Organization() string {
	var candidates []string
	if e.ResourceContainers != nil {
		if e.ResourceContainers.Account != nil {
			candidates = append(candidates, e.ResourceContainers.Account.BaseURL)
		}
		if e.ResourceContainers.Collection != nil {
			candidates = append(candidates, e.ResourceContainers.Collection.BaseURL)
		}
	}
	if e.Resource.Links != nil && e.Resource.Links.HTML != nil {
		candidates = append(candidates, e.Resource.Links.HTML.Href)
	}
	for _, raw := range candidates {
		u, err := url.Parse(strings.TrimSpace(raw))
		if err != nil || u.Host == "" {
			continue
		}
		if strings.EqualFold(u.Hostname(), "dev.azure.com") {
			segs := strings.Split(strings.Trim(u.Path, "/"), "/")
			if len(segs) > 0 && segs[0] != "" {
				return segs[0]
			}
		}
		if sub, ok := strings.CutSuffix(strings.ToLower(u.Hostname()), ".visualstudio.com"); ok && sub != "" {
			return sub
		}
	}
	return ""
}

// Scope returns "org/project" when organization is known, else "project".
func (e AzDOEvent) Scope() string {
	proj := e.Project()
	if proj == "" {
		return ""
	}
	if org := e.Organization(); org != "" {
		return org + "/" + proj
	}
	return proj
}

// Actor returns the acting user identifier (email/uniqueName, displayName, or id).
func (e AzDOEvent) Actor() string {
	if e.Resource.Comment != nil && e.Resource.Comment.CreatedBy != nil {
		u := e.Resource.Comment.CreatedBy
		if u.UniqueName != "" {
			return u.UniqueName
		}
		if u.DisplayName != "" {
			return u.DisplayName
		}
		return u.ID
	}
	if e.Resource.RevisedBy != nil {
		u := e.Resource.RevisedBy
		if u.UniqueName != "" {
			return u.UniqueName
		}
		if u.DisplayName != "" {
			return u.DisplayName
		}
		return u.ID
	}
	if raw, ok := e.fields()["System.ChangedBy"].(map[string]any); ok {
		for _, k := range []string{"uniqueName", "displayName", "id"} {
			if s, _ := raw[k].(string); s != "" {
				return s
			}
		}
	}
	return ""
}

type azdoWebhookSource struct{}

// Verify authenticates an Azure DevOps Service Hook delivery using either
// HTTP Basic auth (the native Service Hook mechanism: password == secret or
// user:pass == secret) or Authorization: Bearer <secret>.
func (azdoWebhookSource) Verify(_ config.IngestEndpoint, r *http.Request, _ []byte, secret Secret) bool {
	if len(secret.Key) == 0 {
		return false
	}
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if auth == "" {
		return false
	}
	scheme, rest, ok := strings.Cut(auth, " ")
	if !ok {
		return false
	}
	rest = strings.TrimSpace(rest)
	switch strings.ToLower(scheme) {
	case "bearer":
		return subtle.ConstantTimeCompare([]byte(rest), secret.Key) == 1
	case "basic":
		decoded, err := base64.StdEncoding.DecodeString(rest)
		if err != nil {
			return false
		}
		if subtle.ConstantTimeCompare(decoded, secret.Key) == 1 {
			return true
		}
		if _, pass, hasColon := strings.Cut(string(decoded), ":"); hasColon {
			return subtle.ConstantTimeCompare([]byte(pass), secret.Key) == 1
		}
		return false
	default:
		return false
	}
}

func (azdoWebhookSource) Parse(ep config.IngestEndpoint, _ *http.Request, body []byte, now time.Time) (Delivery, int, string) {
	var ev AzDOEvent
	if err := json.Unmarshal(body, &ev); err != nil {
		return Delivery{}, http.StatusBadRequest, "bad payload"
	}
	if !ev.Wanted() {
		return Delivery{}, http.StatusNoContent, ""
	}
	proj := ev.Project()
	if len(ep.Projects) > 0 && (proj == "" || !slices.ContainsFunc(ep.Projects, func(allowed string) bool {
		return strings.EqualFold(allowed, proj) || strings.EqualFold(allowed, ev.Scope())
	})) {
		return Delivery{}, http.StatusForbidden, "project not allowed on this endpoint"
	}
	return Delivery{
		Endpoint:   ep.Name,
		Source:     SourceAzDO,
		DeliveryID: deliveryID(ev.ID, body),
		Kind:       ev.EventType,
		ReceivedAt: now.UTC(),
		Headers:    map[string]string{},
		Payload:    body,
	}, http.StatusAccepted, ""
}

func azdoSubject(it *domain.InboxItem, payload json.RawMessage) error {
	var ev AzDOEvent
	if err := json.Unmarshal(payload, &ev); err != nil {
		return fmt.Errorf("azdo payload: %w", err)
	}
	it.RepoOrTeam = ev.Scope()
	it.Number = ev.WorkItemID()
	it.Actor = ev.Actor()
	if strings.EqualFold(ev.EventType, "workitem.commented") && ev.Resource.Comment != nil && ev.Resource.Comment.ID > 0 {
		it.CommentID = strconv.FormatInt(ev.Resource.Comment.ID, 10)
		at := ev.Resource.Comment.CreatedDate
		if at.IsZero() {
			at = ev.CreatedDate
		}
		it.NaturalKey = AzDOKey(it.RepoOrTeam, it.Number, it.CommentID, at)
	}
	return nil
}
