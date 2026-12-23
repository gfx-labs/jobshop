package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/azdo"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// azdoCmd reads and updates Azure DevOps Boards work items as the identity
// covering the project. Credentials stay in the controller except as the
// scoped token for this call.
type azdoCmd struct {
	APIURL              string          `name:"api-url" hidden:"" env:"JOBSHOP_AZDO_URL" help:"Azure DevOps organization base URL override (tests)."`
	Project             string          `short:"p" env:"JOBSHOP_AZDO_PROJECT" help:"Azure DevOps scope (org/project or project)."`
	AllowSecretFindings bool            `name:"allow-secret-findings" help:"Send writes that hold a secret finding (admin callers only)."`
	Show                azdoShowCmd     `cmd:"" aliases:"issue" help:"Print an Azure DevOps work item and its comments as JSON."`
	Context             azdoContextCmd  `cmd:"" help:"Print a work item with tags, blockers, children, state, assignee and comments as JSON."`
	List                azdoListCmd     `cmd:"" help:"Query work items via WIQL as JSON."`
	Comment             azdoCommentCmd  `cmd:"" help:"Add a markdown comment to a work item."`
	State               azdoStateCmd    `cmd:"" help:"Move a work item to a new state (e.g. Active or Closed)."`
	Tag                 azdoTagCmd      `cmd:"" help:"Add or remove tags: azdo tag <REF> add|remove <tag>..."`
	Create              azdoCreateCmd   `cmd:"" help:"Create a work item in Azure DevOps Boards."`
	Update              azdoUpdateCmd   `cmd:"" help:"Update title, description, state, assignee or tags on a work item."`
	Eligible            azdoEligibleCmd `cmd:"" help:"Intake gate: print whether a work item may start a run. Exits 1 when not eligible."`
	States              azdoStatesCmd   `cmd:"" help:"List workflow states and categories for a work item type."`
	API                 azdoAPICmd      `cmd:"" name:"api" help:"Raw authenticated REST call against the Azure DevOps organization API."`
}

type azdoShowCmd struct {
	Ref string `arg:"" help:"Work item reference: <id>, <org/project>#<id> or azdo:<org/project>#<id>."`
}

type azdoContextCmd struct {
	Ref string `arg:"" help:"Work item reference."`
}

type azdoListCmd struct {
	State     []string `help:"Filter by state name (repeatable)."`
	Tag       []string `help:"Require tag (repeatable)."`
	SkipTag   []string `name:"skip-tag" help:"Exclude work items carrying tag (repeatable)."`
	Type      []string `help:"Filter by work item type, e.g. Bug, User Story (repeatable)."`
	Area      string   `help:"Filter by AreaPath UNDER prefix."`
	Iteration string   `help:"Filter by IterationPath UNDER prefix."`
	Limit     int      `default:"50" help:"Maximum work items to return."`
}

type azdoCommentCmd struct {
	Ref  string `arg:"" help:"Work item reference."`
	Body string `arg:"" help:"Markdown comment text. Use - to read stdin."`
}

type azdoStateCmd struct {
	Ref   string `arg:"" help:"Work item reference."`
	State string `arg:"" help:"Target state name, e.g. Active, Resolved, Closed."`
}

type azdoTagCmd struct {
	Ref    string   `arg:"" help:"Work item reference."`
	Action string   `arg:"" enum:"add,remove" help:"add or remove."`
	Tags   []string `arg:"" help:"Tags to add or remove."`
}

type azdoCreateCmd struct {
	Type        string   `default:"Task" help:"Work item type (e.g. Task, Bug, User Story)."`
	Title       string   `required:"" help:"Work item title."`
	Description string   `help:"Description text. Use - to read stdin."`
	State       string   `help:"Initial state name."`
	Tag         []string `help:"Tag to add (repeatable)."`
	Assignee    string   `help:"Assignee display name or email."`
	Area        string   `help:"AreaPath."`
	Iteration   string   `help:"IterationPath."`
	Parent      int      `help:"Optional parent work item id."`
}

type azdoUpdateCmd struct {
	Ref         string   `arg:"" help:"Work item reference."`
	Title       string   `help:"New title."`
	Description string   `help:"New description. Use - to read stdin."`
	State       string   `help:"New state."`
	Assignee    string   `help:"New assignee display name or email."`
	AddTag      []string `name:"add-tag" help:"Tag to add (repeatable)."`
	RemoveTag   []string `name:"remove-tag" help:"Tag to remove (repeatable)."`
}

type azdoEligibleCmd struct {
	Ref     string   `arg:"" help:"Work item reference."`
	SkipTag []string `name:"skip-tag" help:"Tag that disqualifies the work item (repeatable)."`
}

type azdoStatesCmd struct {
	Type string `default:"User Story" help:"Work item type (e.g. User Story, Bug, Task)."`
}

type azdoAPICmd struct {
	Method      string `arg:"" enum:"GET,POST,PATCH,PUT,DELETE" help:"HTTP method."`
	Path        string `arg:"" help:"Path relative to the Azure DevOps organization base URL."`
	Query       string `help:"Optional raw query string (e.g. api-version=7.1)."`
	Body        string `help:"Optional request body. Use - to read stdin."`
	ContentType string `name:"content-type" default:"application/json" help:"Request Content-Type header."`
}

type azdoControllerToken struct {
	g      *Globals
	target string
	res    rpc.IdentityTokenResult
}

func (t *azdoControllerToken) fetch() (rpc.IdentityTokenResult, error) {
	var r rpc.IdentityTokenResult
	if err := t.g.call(rpc.MethodIdentityToken, rpc.IdentityParams{Target: t.target}, &r); err != nil {
		return rpc.IdentityTokenResult{}, fmt.Errorf("identity for %s: %w", t.target, err)
	}
	t.res = r
	return r, nil
}

func (t *azdoControllerToken) Token(_ context.Context) (string, error) {
	if t.res.Token != "" {
		return t.res.Token, nil
	}
	r, err := t.fetch()
	return r.Token, err
}

func (t *azdoControllerToken) Renew(_ context.Context, _ string) (string, error) {
	r, err := t.fetch()
	return r.Token, err
}

func (a *azdoCmd) parseRef(raw string) (scope, project string, id int, err error) {
	scope = strings.TrimSpace(a.Project)
	raw = strings.TrimSpace(raw)
	if ref, ok := domain.ParseIssueRef("azdo", scope, raw); ok {
		scope = ref.Scope
		raw = ref.Key
	}
	if scope == "" {
		return "", "", 0, errors.New("azdo: pass --project <org/project> or use <org/project>#<id>")
	}
	_, project = azdo.ParseScope(scope, "")
	id, err = azdo.ParseID(raw)
	if err != nil {
		return "", "", 0, err
	}
	return scope, project, id, nil
}

func (a *azdoCmd) clientForScope(g *Globals, scope string) (*azdo.Client, string, context.Context, context.CancelFunc, error) {
	scope = strings.TrimSpace(scope)
	if scope == "" {
		return nil, "", nil, nil, errors.New("azdo: --project <org/project> is required")
	}
	tokSrc := &azdoControllerToken{g: g, target: scope}
	r, err := tokSrc.fetch()
	if err != nil {
		return nil, "", nil, nil, err
	}
	baseURL := strings.TrimSpace(a.APIURL)
	if baseURL == "" {
		baseURL = r.APIURL
	}
	if baseURL == "" {
		if org, _ := azdo.ParseScope(scope, ""); org != "" {
			baseURL = "https://dev.azure.com/" + url.PathEscape(org)
		}
	}
	if baseURL == "" {
		return nil, "", nil, nil, fmt.Errorf("azdo: no API URL for scope %q", scope)
	}
	_, project := azdo.ParseScope(scope, "")
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	return azdo.New(baseURL, tokSrc, r.AuthScheme), project, ctx, cancel, nil
}

func (c azdoShowCmd) Run(g *Globals, a *azdoCmd) error {
	scope, project, id, err := a.parseRef(c.Ref)
	if err != nil {
		return err
	}
	cl, _, ctx, cancel, err := a.clientForScope(g, scope)
	if err != nil {
		return err
	}
	defer cancel()
	wi, err := cl.GetWorkItem(ctx, project, id)
	if err != nil {
		return err
	}
	comments, err := cl.ListComments(ctx, project, id)
	if err != nil {
		return err
	}
	return printJSON(struct {
		azdo.WorkItem
		Comments []azdo.Comment `json:"comments,omitempty"`
	}{WorkItem: wi, Comments: comments})
}

func (c azdoContextCmd) Run(g *Globals, a *azdoCmd) error {
	scope, project, id, err := a.parseRef(c.Ref)
	if err != nil {
		return err
	}
	cl, _, ctx, cancel, err := a.clientForScope(g, scope)
	if err != nil {
		return err
	}
	defer cancel()
	out, err := cl.GetContext(ctx, project, id)
	if err != nil {
		return err
	}
	return printJSON(out)
}

func (c azdoListCmd) Run(g *Globals, a *azdoCmd) error {
	cl, project, ctx, cancel, err := a.clientForScope(g, a.Project)
	if err != nil {
		return err
	}
	defer cancel()
	items, err := cl.QueryWorkItems(ctx, project, azdo.Filter{
		States:        c.State,
		Tags:          c.Tag,
		SkipTags:      c.SkipTag,
		WorkItemTypes: c.Type,
		AreaPath:      c.Area,
		IterationPath: c.Iteration,
		Limit:         c.Limit,
	})
	if err != nil {
		return err
	}
	return printJSON(items)
}

func (c azdoCommentCmd) Run(g *Globals, a *azdoCmd) error {
	scope, project, id, err := a.parseRef(c.Ref)
	if err != nil {
		return err
	}
	body := c.Body
	if body == "-" {
		b, err := readInputFile("-", os.Stdin)
		if err != nil {
			return err
		}
		body = string(b)
	}
	if strings.TrimSpace(body) == "" {
		return errors.New("empty comment")
	}
	if err := checkOut(g, "azdo comment", a.AllowSecretFindings, outText{"body", body}); err != nil {
		return err
	}
	cl, _, ctx, cancel, err := a.clientForScope(g, scope)
	if err != nil {
		return err
	}
	defer cancel()
	cm, err := cl.AddComment(ctx, project, id, body)
	if err != nil {
		return err
	}
	return printJSON(cm)
}

func (c azdoStateCmd) Run(g *Globals, a *azdoCmd) error {
	scope, project, id, err := a.parseRef(c.Ref)
	if err != nil {
		return err
	}
	cl, _, ctx, cancel, err := a.clientForScope(g, scope)
	if err != nil {
		return err
	}
	defer cancel()
	wi, err := cl.SetState(ctx, project, id, c.State)
	if err != nil {
		return err
	}
	return printJSON(wi)
}

func (c azdoTagCmd) Run(g *Globals, a *azdoCmd) error {
	scope, project, id, err := a.parseRef(c.Ref)
	if err != nil {
		return err
	}
	cl, _, ctx, cancel, err := a.clientForScope(g, scope)
	if err != nil {
		return err
	}
	defer cancel()
	for _, tag := range c.Tags {
		if c.Action == "add" {
			err = cl.AddTag(ctx, project, id, tag)
		} else {
			err = cl.RemoveTag(ctx, project, id, tag)
		}
		if err != nil {
			return err
		}
	}
	wi, err := cl.GetWorkItem(ctx, project, id)
	if err != nil {
		return err
	}
	return printJSON(wi)
}

func (c azdoCreateCmd) Run(g *Globals, a *azdoCmd) error {
	desc := c.Description
	if desc == "-" {
		b, err := readInputFile("-", os.Stdin)
		if err != nil {
			return err
		}
		desc = string(b)
	}
	if err := checkOut(g, "azdo create", a.AllowSecretFindings, outText{"title", c.Title}, outText{"description", desc}); err != nil {
		return err
	}
	cl, project, ctx, cancel, err := a.clientForScope(g, a.Project)
	if err != nil {
		return err
	}
	defer cancel()
	wi, err := cl.CreateWorkItem(ctx, project, azdo.CreateRequest{
		WorkItemType:  c.Type,
		Title:         c.Title,
		Description:   desc,
		State:         c.State,
		Tags:          c.Tag,
		AssignedTo:    c.Assignee,
		AreaPath:      c.Area,
		IterationPath: c.Iteration,
		ParentID:      c.Parent,
	})
	if err != nil {
		return err
	}
	return printJSON(wi)
}

func (c azdoUpdateCmd) Run(g *Globals, a *azdoCmd) error {
	scope, project, id, err := a.parseRef(c.Ref)
	if err != nil {
		return err
	}
	desc := c.Description
	if desc == "-" {
		b, err := readInputFile("-", os.Stdin)
		if err != nil {
			return err
		}
		desc = string(b)
	}
	if err := checkOut(g, "azdo update", a.AllowSecretFindings, outText{"title", c.Title}, outText{"description", desc}); err != nil {
		return err
	}
	cl, _, ctx, cancel, err := a.clientForScope(g, scope)
	if err != nil {
		return err
	}
	defer cancel()
	var ops []azdo.PatchOp
	if c.Title != "" {
		ops = append(ops, azdo.PatchOp{Op: "add", Path: "/fields/System.Title", Value: c.Title})
	}
	if desc != "" {
		ops = append(ops, azdo.PatchOp{Op: "add", Path: "/fields/System.Description", Value: desc})
	}
	if c.State != "" {
		ops = append(ops, azdo.PatchOp{Op: "add", Path: "/fields/System.State", Value: c.State})
	}
	if c.Assignee != "" {
		ops = append(ops, azdo.PatchOp{Op: "add", Path: "/fields/System.AssignedTo", Value: c.Assignee})
	}
	if len(c.AddTag) > 0 || len(c.RemoveTag) > 0 {
		cur, err := cl.GetWorkItem(ctx, project, id)
		if err != nil {
			return err
		}
		tags := slices.Clone(cur.Tags)
		for _, add := range c.AddTag {
			if !slices.ContainsFunc(tags, func(x string) bool { return strings.EqualFold(x, add) }) {
				tags = append(tags, add)
			}
		}
		if len(c.RemoveTag) > 0 {
			tags = slices.DeleteFunc(tags, func(x string) bool {
				return slices.ContainsFunc(c.RemoveTag, func(rm string) bool { return strings.EqualFold(x, rm) })
			})
		}
		ops = append(ops, azdo.PatchOp{Op: "add", Path: "/fields/System.Tags", Value: azdo.JoinTags(tags)})
	}
	wi, err := cl.UpdateWorkItem(ctx, project, id, ops)
	if err != nil {
		return err
	}
	return printJSON(wi)
}

func (c azdoEligibleCmd) Run(g *Globals, a *azdoCmd) error {
	scope, project, id, err := a.parseRef(c.Ref)
	if err != nil {
		return err
	}
	cl, _, ctx, cancel, err := a.clientForScope(g, scope)
	if err != nil {
		return err
	}
	defer cancel()
	wi, err := cl.GetContext(ctx, project, id)
	if err != nil {
		return err
	}
	res := azdo.Eligible(wi, c.SkipTag, "")
	if err := printJSON(res); err != nil {
		return err
	}
	if !res.Eligible {
		return errors.New(res.Reason)
	}
	return nil
}

func (c azdoStatesCmd) Run(g *Globals, a *azdoCmd) error {
	cl, project, ctx, cancel, err := a.clientForScope(g, a.Project)
	if err != nil {
		return err
	}
	defer cancel()
	states, err := cl.WorkItemStates(ctx, project, c.Type)
	if err != nil {
		return err
	}
	return printJSON(states)
}

func (c azdoAPICmd) Run(g *Globals, a *azdoCmd) error {
	var body []byte
	if c.Body == "-" {
		b, err := readInputFile("-", os.Stdin)
		if err != nil {
			return err
		}
		body = b
	} else if c.Body != "" {
		body = []byte(c.Body)
	}
	if c.Method != "GET" && len(body) > 0 {
		if err := checkOut(g, "azdo api", a.AllowSecretFindings, outText{"body", string(body)}); err != nil {
			return err
		}
	}
	var q url.Values
	if c.Query != "" {
		var err error
		q, err = url.ParseQuery(c.Query)
		if err != nil {
			return err
		}
	}
	cl, _, ctx, cancel, err := a.clientForScope(g, a.Project)
	if err != nil {
		return err
	}
	defer cancel()
	ct := ""
	if len(body) > 0 {
		ct = c.ContentType
	}
	_, raw, _, err := cl.DoRaw(ctx, c.Method, c.Path, q, ct, body)
	if err != nil {
		return err
	}
	var parsed any
	if json.Unmarshal(raw, &parsed) == nil {
		return printJSON(parsed)
	}
	_, err = fmt.Fprintln(stdout, string(raw))
	return err
}
