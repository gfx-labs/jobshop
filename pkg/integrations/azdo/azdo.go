// Package azdo is a small Azure DevOps Boards REST API v7.1 client for work
// item tracking: reading work items, WIQL queries, comments, tags, states, and
// relations. Credentials come from the controller's identity covering the
// project.
package azdo

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/integrations/apicall"
	"github.com/gfx-labs/jobshop/pkg/integrations/internal/transport"
	"github.com/gfx-labs/jobshop/pkg/support/telemetry"
)

const (
	// APIVersion is the Azure DevOps Boards REST API version for work items.
	APIVersion = "7.1"
	// CommentsAPIVersion is the REST API version supporting markdown comments.
	CommentsAPIVersion = "7.1-preview.4"
	// ConnectionAPIVersion is the REST API version for connectionData.
	ConnectionAPIVersion = "7.1-preview"

	// RelChild is the Azure Boards relation type pointing from parent to child.
	RelChild = "System.LinkTypes.Hierarchy-Forward"
	// RelParent is the Azure Boards relation type pointing from child to parent.
	RelParent = "System.LinkTypes.Hierarchy-Reverse"
	// RelPredecessor points to a work item that must finish before this one (blocker).
	RelPredecessor = "System.LinkTypes.Dependency-Reverse"
	// RelSuccessor points to a work item blocked by this one.
	RelSuccessor = "System.LinkTypes.Dependency-Forward"

	maxBody   = 4 << 20
	batchSize = 200
)

// Canonical workflow state category buckets matching issuetracker.StateCategory.
const (
	CategoryUnstarted = "unstarted"
	CategoryStarted   = "started"
	CategoryCompleted = "completed"
	CategoryCanceled  = "canceled"
)

// Client calls the Azure DevOps Boards REST API for one organization/collection.
// It asks Auth for the token on every request and holds no per-call state.
type Client struct {
	BaseURL    string
	Auth       apicall.Source
	AuthScheme string // "Basic" (default, PAT) or "Bearer" (Entra ID / OAuth)
	HTTP       *http.Client
}

// New returns an Azure DevOps Boards client for baseURL (e.g.
// https://dev.azure.com/myorg). Redirects are refused so credentials are never
// forwarded to another host.
func New(baseURL string, auth apicall.Source, authScheme string) *Client {
	hc := telemetry.HTTPClient("azdo", 30*time.Second)
	hc.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	scheme := strings.TrimSpace(authScheme)
	if scheme == "" {
		scheme = "Basic"
	}
	return &Client{
		BaseURL:    strings.TrimRight(strings.TrimSpace(baseURL), "/"),
		Auth:       auth,
		AuthScheme: scheme,
		HTTP:       hc,
	}
}

// APIError is a non-2xx response from Azure DevOps.
type APIError struct {
	Status  int
	Message string
}

func (e *APIError) Error() string {
	if e.Message != "" {
		return fmt.Sprintf("azdo API %d: %s", e.Status, e.Message)
	}
	return fmt.Sprintf("azdo API %d", e.Status)
}

// IsNotFound reports whether err is a 404 from Azure DevOps.
func IsNotFound(err error) bool {
	var ae *APIError
	return errors.As(err, &ae) && ae.Status == http.StatusNotFound
}

// Viewer is the authenticated Azure DevOps user from _apis/connectionData.
type Viewer struct {
	ID          string `json:"id"`
	DisplayName string `json:"display_name"`
	Account     string `json:"account,omitempty"`
}

// IdentityRef is a user identity embedded in Azure Boards fields and comments.
type IdentityRef struct {
	ID          string `json:"id,omitempty"`
	DisplayName string `json:"displayName,omitempty"`
	UniqueName  string `json:"uniqueName,omitempty"`
}

// Relation is a link between a work item and another work item or artifact.
type Relation struct {
	Rel        string         `json:"rel"`
	URL        string         `json:"url"`
	Attributes map[string]any `json:"attributes,omitempty"`
}

// WorkItem is a normalized Azure DevOps work item.
type WorkItem struct {
	ID            int          `json:"id"`
	Rev           int          `json:"rev,omitempty"`
	Project       string       `json:"project"`
	Title         string       `json:"title"`
	Description   string       `json:"description,omitempty"`
	State         string       `json:"state"`
	Category      string       `json:"category,omitempty"`
	WorkItemType  string       `json:"work_item_type"`
	Tags          []string     `json:"tags,omitempty"`
	AssignedTo    *IdentityRef `json:"assigned_to,omitempty"`
	AreaPath      string       `json:"area_path,omitempty"`
	IterationPath string       `json:"iteration_path,omitempty"`
	URL           string       `json:"url,omitempty"`
	CreatedAt     time.Time    `json:"created_at,omitzero"`
	UpdatedAt     time.Time    `json:"updated_at,omitzero"`
	Relations     []Relation   `json:"relations,omitempty"`
}

// Comment is a single comment on an Azure DevOps work item.
type Comment struct {
	ID         string     `json:"id"`
	Body       string     `json:"body"`
	Author     string     `json:"author"`
	AuthorID   string     `json:"author_id,omitempty"`
	Email      string     `json:"email,omitempty"`
	URL        string     `json:"url,omitempty"`
	Self       bool       `json:"self,omitempty"`
	CreatedAt  time.Time  `json:"created_at"`
	ModifiedAt *time.Time `json:"modified_at,omitempty"`
}

// Context is a work item together with its resolved blockers, children, and
// comments.
type Context struct {
	WorkItem
	Blockers []WorkItem `json:"blockers,omitempty"`
	Children []WorkItem `json:"children,omitempty"`
	Comments []Comment  `json:"comments,omitempty"`
}

// WorkItemState describes one workflow state of a work item type.
type WorkItemState struct {
	Name     string `json:"name"`
	Category string `json:"category"`
	Bucket   string `json:"bucket"`
}

// Filter narrows QueryWorkItems (WIQL).
type Filter struct {
	States        []string
	Tags          []string
	SkipTags      []string
	WorkItemTypes []string
	AreaPath      string
	IterationPath string
	Limit         int
}

// CreateRequest specifies fields for CreateWorkItem.
type CreateRequest struct {
	WorkItemType  string
	Title         string
	Description   string
	State         string
	Tags          []string
	AssignedTo    string
	AreaPath      string
	IterationPath string
	ParentID      int
}

// PatchOp is a single JSON Patch (RFC 6902) operation for work item writes.
type PatchOp struct {
	Op    string `json:"op"`
	Path  string `json:"path"`
	Value any    `json:"value,omitempty"`
}

// Eligibility is the result of the intake gate check on a work item.
type Eligibility struct {
	Eligible bool   `json:"eligible"`
	Reason   string `json:"reason,omitempty"`
}

// ParseScope splits "org/project" into (org, project), or returns
// (defaultOrg, scope) when scope has no slash.
func ParseScope(scope, defaultOrg string) (org, project string) {
	scope = strings.TrimSpace(scope)
	if o, p, ok := strings.Cut(scope, "/"); ok && o != "" && p != "" {
		return strings.TrimSpace(o), strings.TrimSpace(p)
	}
	return strings.TrimSpace(defaultOrg), scope
}

// ParseID parses a work item id such as "99" or "#99".
func ParseID(raw string) (int, error) {
	s := strings.TrimPrefix(strings.TrimSpace(raw), "#")
	n, err := strconv.Atoi(s)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("azdo: bad work item id %q", raw)
	}
	return n, nil
}

// SplitTags splits Azure Boards' semicolon-delimited System.Tags string into
// trimmed, case-insensitively deduplicated tags.
func SplitTags(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	var out []string
	for part := range strings.SplitSeq(raw, ";") {
		tag := strings.TrimSpace(part)
		if tag == "" {
			continue
		}
		if slices.ContainsFunc(out, func(existing string) bool { return strings.EqualFold(existing, tag) }) {
			continue
		}
		out = append(out, tag)
	}
	return out
}

// JoinTags joins tags in Azure Boards' canonical "; " format.
func JoinTags(tags []string) string {
	var clean []string
	for _, t := range tags {
		t = strings.TrimSpace(t)
		if t == "" {
			continue
		}
		if slices.ContainsFunc(clean, func(existing string) bool { return strings.EqualFold(existing, t) }) {
			continue
		}
		clean = append(clean, t)
	}
	return strings.Join(clean, "; ")
}

// EscapeWIQL escapes a string literal for WIQL single-quoted values.
func EscapeWIQL(s string) string {
	return strings.ReplaceAll(s, "'", "''")
}

// StateCategory normalizes an Azure Boards state category ("Proposed",
// "InProgress", "Resolved", "Completed", "Removed") or fallback state name
// into one of CategoryUnstarted, CategoryStarted, CategoryCompleted, or
// CategoryCanceled.
func StateCategory(azdoCategory, stateName string) string {
	switch strings.ToLower(strings.TrimSpace(azdoCategory)) {
	case "proposed":
		return CategoryUnstarted
	case "inprogress", "resolved":
		return CategoryStarted
	case "completed":
		return CategoryCompleted
	case "removed":
		return CategoryCanceled
	}
	switch strings.ToLower(strings.TrimSpace(stateName)) {
	case "done", "closed", "completed":
		return CategoryCompleted
	case "removed", "canceled", "cancelled", "cut", "rejected":
		return CategoryCanceled
	case "active", "doing", "in progress", "committed", "resolved", "in review", "design", "ready for review":
		return CategoryStarted
	default:
		return CategoryUnstarted
	}
}

// WorkItemWebURL returns the canonical browser URL for a work item.
func (c *Client) WorkItemWebURL(project string, id int) string {
	if c.BaseURL == "" || project == "" || id <= 0 {
		return ""
	}
	return fmt.Sprintf("%s/%s/_workitems/edit/%d", c.BaseURL, url.PathEscape(project), id)
}

func (c *Client) authHeader(tok string) string {
	if strings.EqualFold(c.AuthScheme, "bearer") {
		return "Bearer " + tok
	}
	// Azure DevOps PATs use HTTP Basic auth with an empty username.
	return "Basic " + base64.StdEncoding.EncodeToString([]byte(":"+tok))
}

type rawResponse struct {
	Status int
	Body   []byte
	Header http.Header
}

// DoRaw sends an authenticated HTTP request to path under c.BaseURL and
// returns the HTTP status code, response body, and headers.
func (c *Client) DoRaw(ctx context.Context, method, relPath string, query url.Values, contentType string, body []byte) (int, []byte, http.Header, error) {
	if c.BaseURL == "" {
		return 0, nil, nil, errors.New("azdo: empty base URL")
	}
	if c.Auth == nil {
		return 0, nil, nil, errors.New("azdo: no auth source")
	}
	tok, err := c.Auth.Token(ctx)
	if err != nil {
		return 0, nil, nil, err
	}
	endpoint := c.BaseURL + "/" + strings.TrimLeft(relPath, "/")
	if len(query) > 0 {
		if strings.Contains(endpoint, "?") {
			endpoint += "&" + query.Encode()
		} else {
			endpoint += "?" + query.Encode()
		}
	}
	hc := c.HTTP
	if hc == nil {
		hc = http.DefaultClient
	}
	res, err := transport.Authorized(ctx, c.Auth, tok, func(t string) (rawResponse, int, error) {
		rctx, cancel := apicall.Request(ctx)
		defer cancel()
		var rdr io.Reader
		if len(body) > 0 {
			rdr = bytes.NewReader(body)
		}
		req, err := http.NewRequestWithContext(rctx, method, endpoint, rdr)
		if err != nil {
			return rawResponse{}, 0, err
		}
		req.Header.Set("Authorization", c.authHeader(t))
		req.Header.Set("Accept", "application/json")
		if contentType != "" {
			req.Header.Set("Content-Type", contentType)
		}
		apicall.Sending(ctx, t)
		resp, err := hc.Do(req)
		if err != nil {
			return rawResponse{}, 0, err
		}
		defer func() { _ = resp.Body.Close() }()
		b, over, err := transport.ReadLimited(resp.Body, maxBody)
		if err != nil {
			return rawResponse{}, 0, err
		}
		if over {
			return rawResponse{}, 0, fmt.Errorf("azdo response exceeded %d bytes", maxBody)
		}
		return rawResponse{Status: resp.StatusCode, Body: b, Header: resp.Header.Clone()}, resp.StatusCode, nil
	})
	if err != nil {
		return 0, nil, nil, err
	}
	if res.Status < 200 || res.Status >= 300 {
		return res.Status, res.Body, res.Header, parseAPIError(res.Status, res.Body)
	}
	return res.Status, res.Body, res.Header, nil
}

func parseAPIError(status int, body []byte) error {
	var e struct {
		Message string `json:"message"`
		TypeKey string `json:"typeKey"`
	}
	if json.Unmarshal(body, &e) == nil && e.Message != "" {
		return &APIError{Status: status, Message: e.Message}
	}
	msg := strings.TrimSpace(string(body))
	if len(msg) > 240 {
		msg = msg[:240] + "..."
	}
	return &APIError{Status: status, Message: msg}
}

func (c *Client) doJSON(ctx context.Context, method, relPath string, query url.Values, contentType string, reqBody any, out any) error {
	var raw []byte
	if reqBody != nil {
		var err error
		raw, err = json.Marshal(reqBody)
		if err != nil {
			return err
		}
		if contentType == "" {
			contentType = "application/json"
		}
	}
	_, b, _, err := c.DoRaw(ctx, method, relPath, query, contentType, raw)
	if err != nil {
		return err
	}
	if out == nil || len(b) == 0 {
		return nil
	}
	return json.Unmarshal(b, out)
}

// Viewer returns the authenticated Azure DevOps user via _apis/connectionData.
func (c *Client) Viewer(ctx context.Context) (Viewer, error) {
	var raw struct {
		AuthenticatedUser struct {
			ID                  string `json:"id"`
			ProviderDisplayName string `json:"providerDisplayName"`
			Properties          struct {
				Account struct {
					Value string `json:"$value"`
				} `json:"Account"`
			} `json:"properties"`
		} `json:"authenticatedUser"`
	}
	q := url.Values{"api-version": {ConnectionAPIVersion}}
	if err := c.doJSON(ctx, http.MethodGet, "_apis/connectionData", q, "", nil, &raw); err != nil {
		return Viewer{}, err
	}
	return Viewer{
		ID:          raw.AuthenticatedUser.ID,
		DisplayName: raw.AuthenticatedUser.ProviderDisplayName,
		Account:     raw.AuthenticatedUser.Properties.Account.Value,
	}, nil
}

// WorkItemStates lists the workflow states and categories for a work item type.
func (c *Client) WorkItemStates(ctx context.Context, project, workItemType string) ([]WorkItemState, error) {
	if strings.TrimSpace(project) == "" || strings.TrimSpace(workItemType) == "" {
		return nil, errors.New("azdo: project and work item type are required")
	}
	var raw struct {
		Value []struct {
			Name     string `json:"name"`
			Category string `json:"category"`
		} `json:"value"`
	}
	rel := fmt.Sprintf("%s/_apis/wit/workitemtypes/%s/states", url.PathEscape(project), url.PathEscape(workItemType))
	if err := c.doJSON(ctx, http.MethodGet, rel, url.Values{"api-version": {APIVersion}}, "", nil, &raw); err != nil {
		return nil, err
	}
	out := make([]WorkItemState, len(raw.Value))
	for i, s := range raw.Value {
		out[i] = WorkItemState{
			Name:     s.Name,
			Category: s.Category,
			Bucket:   StateCategory(s.Category, s.Name),
		}
	}
	return out, nil
}

type rawWorkItem struct {
	ID        int            `json:"id"`
	Rev       int            `json:"rev"`
	Fields    map[string]any `json:"fields"`
	Relations []Relation     `json:"relations"`
	URL       string         `json:"url"`
	Links     struct {
		HTML struct {
			Href string `json:"href"`
		} `json:"html"`
	} `json:"_links"`
}

func (c *Client) decodeWorkItem(raw rawWorkItem, fallbackProject string) WorkItem {
	proj := fieldString(raw.Fields, "System.TeamProject")
	if proj == "" {
		proj = fallbackProject
	}
	state := fieldString(raw.Fields, "System.State")
	wi := WorkItem{
		ID:            raw.ID,
		Rev:           raw.Rev,
		Project:       proj,
		Title:         fieldString(raw.Fields, "System.Title"),
		Description:   fieldString(raw.Fields, "System.Description"),
		State:         state,
		Category:      StateCategory("", state),
		WorkItemType:  fieldString(raw.Fields, "System.WorkItemType"),
		Tags:          SplitTags(fieldString(raw.Fields, "System.Tags")),
		AssignedTo:    fieldIdentity(raw.Fields, "System.AssignedTo"),
		AreaPath:      fieldString(raw.Fields, "System.AreaPath"),
		IterationPath: fieldString(raw.Fields, "System.IterationPath"),
		URL:           raw.Links.HTML.Href,
		CreatedAt:     fieldTime(raw.Fields, "System.CreatedDate"),
		UpdatedAt:     fieldTime(raw.Fields, "System.ChangedDate"),
		Relations:     raw.Relations,
	}
	if wi.URL == "" {
		wi.URL = c.WorkItemWebURL(proj, raw.ID)
	}
	return wi
}

func fieldString(fields map[string]any, key string) string {
	v, ok := fields[key]
	if !ok || v == nil {
		return ""
	}
	s, _ := v.(string)
	return s
}

func fieldTime(fields map[string]any, key string) time.Time {
	s := fieldString(fields, key)
	if s == "" {
		return time.Time{}
	}
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t
	}
	t, _ := time.Parse(time.RFC3339, s)
	return t
}

func fieldIdentity(fields map[string]any, key string) *IdentityRef {
	v, ok := fields[key]
	if !ok || v == nil {
		return nil
	}
	switch x := v.(type) {
	case string:
		if strings.TrimSpace(x) == "" {
			return nil
		}
		return &IdentityRef{DisplayName: x}
	case map[string]any:
		id := &IdentityRef{
			ID:          asString(x["id"]),
			DisplayName: asString(x["displayName"]),
			UniqueName:  asString(x["uniqueName"]),
		}
		if id.ID == "" && id.DisplayName == "" && id.UniqueName == "" {
			return nil
		}
		return id
	}
	return nil
}

func asString(v any) string {
	s, _ := v.(string)
	return s
}

// GetWorkItem fetches one work item including its relations.
func (c *Client) GetWorkItem(ctx context.Context, project string, id int) (WorkItem, error) {
	if strings.TrimSpace(project) == "" {
		return WorkItem{}, errors.New("azdo: project is required")
	}
	if id <= 0 {
		return WorkItem{}, fmt.Errorf("azdo: bad work item id %d", id)
	}
	var raw rawWorkItem
	rel := fmt.Sprintf("%s/_apis/wit/workitems/%d", url.PathEscape(project), id)
	q := url.Values{"$expand": {"relations"}, "api-version": {APIVersion}}
	if err := c.doJSON(ctx, http.MethodGet, rel, q, "", nil, &raw); err != nil {
		return WorkItem{}, err
	}
	return c.decodeWorkItem(raw, project), nil
}

var batchFields = []string{
	"System.Id",
	"System.TeamProject",
	"System.Title",
	"System.Description",
	"System.State",
	"System.WorkItemType",
	"System.Tags",
	"System.AssignedTo",
	"System.AreaPath",
	"System.IterationPath",
	"System.CreatedDate",
	"System.ChangedDate",
}

// BatchWorkItems fetches work items by id in chunks of up to 200.
func (c *Client) BatchWorkItems(ctx context.Context, project string, ids []int) ([]WorkItem, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	if strings.TrimSpace(project) == "" {
		return nil, errors.New("azdo: project is required")
	}
	rel := fmt.Sprintf("%s/_apis/wit/workitemsbatch", url.PathEscape(project))
	q := url.Values{"api-version": {APIVersion}}
	out := make([]WorkItem, 0, len(ids))
	for start := 0; start < len(ids); start += batchSize {
		end := min(start+batchSize, len(ids))
		var resp struct {
			Value []rawWorkItem `json:"value"`
		}
		req := map[string]any{
			"ids":         ids[start:end],
			"fields":      batchFields,
			"errorPolicy": "omit",
		}
		if err := c.doJSON(ctx, http.MethodPost, rel, q, "application/json", req, &resp); err != nil {
			return nil, err
		}
		for _, item := range resp.Value {
			if item.ID == 0 {
				continue
			}
			out = append(out, c.decodeWorkItem(item, project))
		}
	}
	return out, nil
}

// RelationIDs returns work item IDs linked via relationType.
func RelationIDs(rels []Relation, relationType string) []int {
	var ids []int
	for _, r := range rels {
		if !strings.EqualFold(r.Rel, relationType) {
			continue
		}
		if id, ok := workItemIDFromURL(r.URL); ok && !slices.Contains(ids, id) {
			ids = append(ids, id)
		}
	}
	return ids
}

func workItemIDFromURL(raw string) (int, bool) {
	u, err := url.Parse(raw)
	if err != nil {
		return 0, false
	}
	base := path.Base(strings.TrimRight(u.Path, "/"))
	n, err := strconv.Atoi(base)
	if err != nil || n <= 0 {
		return 0, false
	}
	return n, true
}

func (c *Client) resolveStateCategory(ctx context.Context, cache map[string][]WorkItemState, wi *WorkItem) {
	if wi.Project == "" || wi.WorkItemType == "" {
		return
	}
	key := strings.ToLower(wi.Project + "\x00" + wi.WorkItemType)
	states, ok := cache[key]
	if !ok {
		var err error
		states, err = c.WorkItemStates(ctx, wi.Project, wi.WorkItemType)
		if err != nil {
			cache[key] = nil
			return
		}
		cache[key] = states
	}
	for _, s := range states {
		if strings.EqualFold(s.Name, wi.State) {
			wi.Category = s.Bucket
			return
		}
	}
}

// GetContext fetches a work item along with its children, blockers
// (predecessors), resolved workflow state categories, and comments.
func (c *Client) GetContext(ctx context.Context, project string, id int) (Context, error) {
	wi, err := c.GetWorkItem(ctx, project, id)
	if err != nil {
		return Context{}, err
	}
	stateCache := map[string][]WorkItemState{}
	c.resolveStateCategory(ctx, stateCache, &wi)

	childIDs := RelationIDs(wi.Relations, RelChild)
	blockerIDs := RelationIDs(wi.Relations, RelPredecessor)
	allLinked := make([]int, 0, len(childIDs)+len(blockerIDs))
	for _, lid := range append(slices.Clone(childIDs), blockerIDs...) {
		if !slices.Contains(allLinked, lid) {
			allLinked = append(allLinked, lid)
		}
	}

	byID := map[int]WorkItem{}
	if len(allLinked) > 0 {
		linked, err := c.BatchWorkItems(ctx, wi.Project, allLinked)
		if err != nil {
			return Context{}, err
		}
		for i := range linked {
			c.resolveStateCategory(ctx, stateCache, &linked[i])
			byID[linked[i].ID] = linked[i]
		}
	}

	out := Context{WorkItem: wi}
	for _, cid := range childIDs {
		if ch, ok := byID[cid]; ok {
			out.Children = append(out.Children, ch)
		}
	}
	for _, bid := range blockerIDs {
		if bl, ok := byID[bid]; ok {
			out.Blockers = append(out.Blockers, bl)
		}
	}

	comments, err := c.ListComments(ctx, wi.Project, wi.ID)
	if err != nil {
		return Context{}, err
	}
	out.Comments = comments
	return out, nil
}

// BuildWIQL builds a WIQL query for project and filter.
func BuildWIQL(f Filter) string {
	clauses := []string{"[System.TeamProject] = @project"}
	if len(f.States) > 0 {
		vals := make([]string, 0, len(f.States))
		for _, s := range f.States {
			if s = strings.TrimSpace(s); s != "" {
				vals = append(vals, "'"+EscapeWIQL(s)+"'")
			}
		}
		if len(vals) > 0 {
			clauses = append(clauses, "[System.State] IN ("+strings.Join(vals, ", ")+")")
		}
	}
	if len(f.WorkItemTypes) > 0 {
		vals := make([]string, 0, len(f.WorkItemTypes))
		for _, t := range f.WorkItemTypes {
			if t = strings.TrimSpace(t); t != "" {
				vals = append(vals, "'"+EscapeWIQL(t)+"'")
			}
		}
		if len(vals) > 0 {
			clauses = append(clauses, "[System.WorkItemType] IN ("+strings.Join(vals, ", ")+")")
		}
	}
	for _, tag := range f.Tags {
		if tag = strings.TrimSpace(tag); tag != "" {
			clauses = append(clauses, "[System.Tags] CONTAINS '"+EscapeWIQL(tag)+"'")
		}
	}
	if ap := strings.TrimSpace(f.AreaPath); ap != "" {
		clauses = append(clauses, "[System.AreaPath] UNDER '"+EscapeWIQL(ap)+"'")
	}
	if ip := strings.TrimSpace(f.IterationPath); ip != "" {
		clauses = append(clauses, "[System.IterationPath] UNDER '"+EscapeWIQL(ip)+"'")
	}
	return "SELECT [System.Id] FROM WorkItems WHERE " + strings.Join(clauses, " AND ") + " ORDER BY [System.ChangedDate] DESC"
}

// QueryWorkItems executes a WIQL query for project and batch-fetches matching
// work items.
func (c *Client) QueryWorkItems(ctx context.Context, project string, f Filter) ([]WorkItem, error) {
	if strings.TrimSpace(project) == "" {
		return nil, errors.New("azdo: project is required")
	}
	var wiqlResp struct {
		WorkItems []struct {
			ID int `json:"id"`
		} `json:"workItems"`
	}
	rel := fmt.Sprintf("%s/_apis/wit/wiql", url.PathEscape(project))
	q := url.Values{"api-version": {APIVersion}}
	if f.Limit > 0 && len(f.SkipTags) == 0 {
		q.Set("$top", strconv.Itoa(f.Limit))
	}
	req := map[string]string{"query": BuildWIQL(f)}
	if err := c.doJSON(ctx, http.MethodPost, rel, q, "application/json", req, &wiqlResp); err != nil {
		return nil, err
	}
	ids := make([]int, 0, len(wiqlResp.WorkItems))
	for _, ref := range wiqlResp.WorkItems {
		if ref.ID > 0 {
			ids = append(ids, ref.ID)
		}
	}
	items, err := c.BatchWorkItems(ctx, project, ids)
	if err != nil {
		return nil, err
	}
	// Preserve WIQL order (batch responses are not guaranteed ordered).
	byID := make(map[int]WorkItem, len(items))
	stateCache := map[string][]WorkItemState{}
	for i := range items {
		c.resolveStateCategory(ctx, stateCache, &items[i])
		byID[items[i].ID] = items[i]
	}
	out := make([]WorkItem, 0, len(ids))
	for _, id := range ids {
		wi, ok := byID[id]
		if !ok {
			continue
		}
		if hasAnyTag(wi.Tags, f.SkipTags) {
			continue
		}
		out = append(out, wi)
		if f.Limit > 0 && len(out) >= f.Limit {
			break
		}
	}
	return out, nil
}

func hasAnyTag(tags, skip []string) bool {
	for _, s := range skip {
		if slices.ContainsFunc(tags, func(t string) bool { return strings.EqualFold(t, s) }) {
			return true
		}
	}
	return false
}

// ListComments lists all comments on a work item in ascending creation order.
func (c *Client) ListComments(ctx context.Context, project string, id int) ([]Comment, error) {
	if strings.TrimSpace(project) == "" {
		return nil, errors.New("azdo: project is required")
	}
	if id <= 0 {
		return nil, fmt.Errorf("azdo: bad work item id %d", id)
	}
	rel := fmt.Sprintf("%s/_apis/wit/workitems/%d/comments", url.PathEscape(project), id)
	var out []Comment
	token := ""
	for range 20 {
		q := url.Values{
			"format":      {"markdown"},
			"order":       {"asc"},
			"api-version": {CommentsAPIVersion},
		}
		if token != "" {
			q.Set("continuationToken", token)
		}
		var page struct {
			ContinuationToken string `json:"continuationToken"`
			Comments          []struct {
				ID           int          `json:"id"`
				Text         string       `json:"text"`
				URL          string       `json:"url"`
				CreatedBy    *IdentityRef `json:"createdBy"`
				CreatedDate  time.Time    `json:"createdDate"`
				ModifiedDate time.Time    `json:"modifiedDate"`
			} `json:"comments"`
		}
		if err := c.doJSON(ctx, http.MethodGet, rel, q, "", nil, &page); err != nil {
			return nil, err
		}
		for _, cm := range page.Comments {
			entry := Comment{
				ID:        strconv.Itoa(cm.ID),
				Body:      cm.Text,
				URL:       cm.URL,
				CreatedAt: cm.CreatedDate,
			}
			if cm.CreatedBy != nil {
				entry.Author = cm.CreatedBy.DisplayName
				entry.AuthorID = cm.CreatedBy.ID
				entry.Email = cm.CreatedBy.UniqueName
			}
			if !cm.ModifiedDate.IsZero() && cm.ModifiedDate.After(cm.CreatedDate) {
				t := cm.ModifiedDate
				entry.ModifiedAt = &t
			}
			if entry.URL == "" {
				entry.URL = c.WorkItemWebURL(project, id)
			}
			out = append(out, entry)
		}
		if page.ContinuationToken == "" || page.ContinuationToken == token {
			break
		}
		token = page.ContinuationToken
	}
	return out, nil
}

// AddComment adds a markdown comment to a work item.
func (c *Client) AddComment(ctx context.Context, project string, id int, text string) (Comment, error) {
	if strings.TrimSpace(project) == "" {
		return Comment{}, errors.New("azdo: project is required")
	}
	if id <= 0 {
		return Comment{}, fmt.Errorf("azdo: bad work item id %d", id)
	}
	rel := fmt.Sprintf("%s/_apis/wit/workitems/%d/comments", url.PathEscape(project), id)
	q := url.Values{"format": {"markdown"}, "api-version": {CommentsAPIVersion}}
	var raw struct {
		ID          int          `json:"id"`
		Text        string       `json:"text"`
		URL         string       `json:"url"`
		CreatedBy   *IdentityRef `json:"createdBy"`
		CreatedDate time.Time    `json:"createdDate"`
	}
	if err := c.doJSON(ctx, http.MethodPost, rel, q, "application/json", map[string]string{"text": text}, &raw); err != nil {
		return Comment{}, err
	}
	cm := Comment{
		ID:        strconv.Itoa(raw.ID),
		Body:      raw.Text,
		URL:       raw.URL,
		CreatedAt: raw.CreatedDate,
	}
	if raw.CreatedBy != nil {
		cm.Author = raw.CreatedBy.DisplayName
		cm.AuthorID = raw.CreatedBy.ID
		cm.Email = raw.CreatedBy.UniqueName
	}
	return cm, nil
}

// CreateWorkItem creates a new work item using JSON Patch.
func (c *Client) CreateWorkItem(ctx context.Context, project string, req CreateRequest) (WorkItem, error) {
	if strings.TrimSpace(project) == "" {
		return WorkItem{}, errors.New("azdo: project is required")
	}
	wiType := strings.TrimSpace(req.WorkItemType)
	if wiType == "" {
		wiType = "Task"
	}
	if strings.TrimSpace(req.Title) == "" {
		return WorkItem{}, errors.New("azdo: title is required")
	}
	ops := []PatchOp{{Op: "add", Path: "/fields/System.Title", Value: req.Title}}
	if req.Description != "" {
		ops = append(ops, PatchOp{Op: "add", Path: "/fields/System.Description", Value: req.Description})
	}
	if req.State != "" {
		ops = append(ops, PatchOp{Op: "add", Path: "/fields/System.State", Value: req.State})
	}
	if joined := JoinTags(req.Tags); joined != "" {
		ops = append(ops, PatchOp{Op: "add", Path: "/fields/System.Tags", Value: joined})
	}
	if req.AssignedTo != "" {
		ops = append(ops, PatchOp{Op: "add", Path: "/fields/System.AssignedTo", Value: req.AssignedTo})
	}
	if req.AreaPath != "" {
		ops = append(ops, PatchOp{Op: "add", Path: "/fields/System.AreaPath", Value: req.AreaPath})
	}
	if req.IterationPath != "" {
		ops = append(ops, PatchOp{Op: "add", Path: "/fields/System.IterationPath", Value: req.IterationPath})
	}
	if req.ParentID > 0 {
		ops = append(ops, PatchOp{
			Op:   "add",
			Path: "/relations/-",
			Value: map[string]any{
				"rel": RelParent,
				"url": fmt.Sprintf("%s/%s/_apis/wit/workItems/%d", c.BaseURL, url.PathEscape(project), req.ParentID),
			},
		})
	}
	rel := fmt.Sprintf("%s/_apis/wit/workitems/$%s", url.PathEscape(project), url.PathEscape(wiType))
	var raw rawWorkItem
	if err := c.doJSON(ctx, http.MethodPost, rel, url.Values{"api-version": {APIVersion}}, "application/json-patch+json", ops, &raw); err != nil {
		return WorkItem{}, err
	}
	return c.decodeWorkItem(raw, project), nil
}

// UpdateWorkItem applies JSON Patch operations to a work item.
func (c *Client) UpdateWorkItem(ctx context.Context, project string, id int, ops []PatchOp) (WorkItem, error) {
	if strings.TrimSpace(project) == "" {
		return WorkItem{}, errors.New("azdo: project is required")
	}
	if id <= 0 {
		return WorkItem{}, fmt.Errorf("azdo: bad work item id %d", id)
	}
	if len(ops) == 0 {
		return c.GetWorkItem(ctx, project, id)
	}
	rel := fmt.Sprintf("%s/_apis/wit/workitems/%d", url.PathEscape(project), id)
	var raw rawWorkItem
	if err := c.doJSON(ctx, http.MethodPatch, rel, url.Values{"api-version": {APIVersion}}, "application/json-patch+json", ops, &raw); err != nil {
		return WorkItem{}, err
	}
	return c.decodeWorkItem(raw, project), nil
}

// SetState updates System.State on a work item.
func (c *Client) SetState(ctx context.Context, project string, id int, state string) (WorkItem, error) {
	if strings.TrimSpace(state) == "" {
		return WorkItem{}, errors.New("azdo: state is required")
	}
	return c.UpdateWorkItem(ctx, project, id, []PatchOp{
		{Op: "add", Path: "/fields/System.State", Value: state},
	})
}

// AddTag adds tag to System.Tags if not already present (case-insensitive).
func (c *Client) AddTag(ctx context.Context, project string, id int, tag string) error {
	tag = strings.TrimSpace(tag)
	if tag == "" {
		return errors.New("azdo: tag is required")
	}
	wi, err := c.GetWorkItem(ctx, project, id)
	if err != nil {
		return err
	}
	if slices.ContainsFunc(wi.Tags, func(existing string) bool { return strings.EqualFold(existing, tag) }) {
		return nil
	}
	tags := append(slices.Clone(wi.Tags), tag)
	_, err = c.UpdateWorkItem(ctx, project, id, []PatchOp{
		{Op: "add", Path: "/fields/System.Tags", Value: JoinTags(tags)},
	})
	return err
}

// RemoveTag removes tag from System.Tags if present (case-insensitive).
func (c *Client) RemoveTag(ctx context.Context, project string, id int, tag string) error {
	tag = strings.TrimSpace(tag)
	if tag == "" {
		return nil
	}
	wi, err := c.GetWorkItem(ctx, project, id)
	if err != nil {
		return err
	}
	var kept []string
	removed := false
	for _, existing := range wi.Tags {
		if strings.EqualFold(existing, tag) {
			removed = true
			continue
		}
		kept = append(kept, existing)
	}
	if !removed {
		return nil
	}
	_, err = c.UpdateWorkItem(ctx, project, id, []PatchOp{
		{Op: "add", Path: "/fields/System.Tags", Value: JoinTags(kept)},
	})
	return err
}

// CanceledState returns the "Removed" category workflow state for the work
// item's type, falling back to "Removed" if the process template has none.
func (c *Client) CanceledState(ctx context.Context, project string, id int) (string, error) {
	wi, err := c.GetWorkItem(ctx, project, id)
	if err != nil {
		return "", err
	}
	if wi.WorkItemType != "" {
		states, err := c.WorkItemStates(ctx, wi.Project, wi.WorkItemType)
		if err == nil {
			for _, s := range states {
				if s.Bucket == CategoryCanceled {
					return s.Name, nil
				}
			}
		}
	}
	return "Removed", nil
}

// Eligible checks whether a work item is eligible for workflow intake.
func Eligible(c Context, skipTags []string, openRun string) Eligibility {
	if openRun != "" {
		return Eligibility{Eligible: false, Reason: fmt.Sprintf("open run %s already tracks #%d", openRun, c.ID)}
	}
	if c.Category == CategoryCompleted || c.Category == CategoryCanceled {
		return Eligibility{Eligible: false, Reason: fmt.Sprintf("work item is %s (%s)", c.State, c.Category)}
	}
	for _, skip := range skipTags {
		if slices.ContainsFunc(c.Tags, func(t string) bool { return strings.EqualFold(t, skip) }) {
			return Eligibility{Eligible: false, Reason: fmt.Sprintf("carries skip tag %q", skip)}
		}
	}
	for _, b := range c.Blockers {
		if b.Category != CategoryCompleted && b.Category != CategoryCanceled {
			return Eligibility{Eligible: false, Reason: fmt.Sprintf("blocked by #%d (%s)", b.ID, b.State)}
		}
	}
	return Eligibility{Eligible: true}
}
