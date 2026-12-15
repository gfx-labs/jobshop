package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/vektah/gqlparser/v2/ast"
	"github.com/vektah/gqlparser/v2/parser"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/apicall"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// stderr is swapped by tests.
var stderr io.Writer = os.Stderr

// linearAPICmd is a raw GraphQL call to Linear (#546), as `gh api` is to
// GitHub: the caller's LINEAR_API_KEY if set, else the identity token for
// the team. Mutations ask the guard first; every call is recorded.
type linearAPICmd struct {
	Team  string   `help:"Team key whose identity makes the call (default: from an issue key in the variables)."`
	Field []string `short:"f" sep:"none" help:"String variable name=value (@file reads the file). query=... sets the query."`
	Typed []string `short:"F" name:"raw-field" sep:"none" help:"Typed variable name=json (number, bool, object; @file reads the file)."`
	Input string   `help:"Request body file, - for stdin: a JSON request or bare GraphQL."`
	Query string   `arg:"" optional:"" help:"GraphQL document."`
}

// errGraphQL is a response with errors: exit 1, body already printed.
var errGraphQL = errors.New("linear api: response has errors")

func (c linearAPICmd) Run(g *Globals, l *linearCmd) error {
	query, vars, err := c.request(stdin)
	if err != nil {
		return err
	}
	op, err := parseOperation(query)
	if err != nil {
		return err
	}
	team := c.Team
	if team == "" {
		team = teamFromVars(vars)
	}
	token := os.Getenv("LINEAR_API_KEY")
	if token == "" && team == "" {
		return errors.New("linear api: no LINEAR_API_KEY and no --team (or issue key in variables) to pick an identity")
	}
	action := "linear-api-query"
	if op.kind == "mutation" {
		action = config.ActionLinearAPIMutation
	}
	command := strings.TrimSpace("linear api " + op.kind + " " + op.name)
	record := func(decision string, code int) {
		err := g.call(rpc.MethodActivityRecord, rpc.ActivityRecordParams{
			Action: action, Target: team, Decision: decision, ExitCode: code, Command: command,
		}, &struct{}{})
		if err != nil {
			warn(stderr, "jobshop linear api: activity record: "+err.Error())
		}
	}
	// The guard is about what the agent does, so it runs whoever's key
	// makes the call. No controller, no answer: a write fails closed.
	if op.kind == "mutation" {
		vb, _ := json.Marshal(vars)
		if err := checkOut(g, "linear api", l.AllowSecretFindings, outText{"query", query}, outText{"variables", string(vb)}); err != nil {
			record("secret", 1)
			return err
		}
		var r rpc.GuardResult
		detail := strings.TrimSpace(op.name + " " + strings.Join(op.fields, " "))
		if err := g.call(rpc.MethodGuard, rpc.GuardParams{Action: action, Target: team, Detail: detail}, &r); err != nil {
			return fmt.Errorf("linear api: guard %s: %w (not sent)", action, err)
		}
		if r.Decision != domain.GuardAllow {
			record(r.Decision, 1)
			msg := fmt.Sprintf("linear api: guard %s %s: %s: %s (not sent)", action, team, r.Decision, r.Reason)
			if r.Ticket != "" {
				msg += "; waiting on " + r.Ticket
			}
			return errors.New(msg)
		}
	}
	var src apicall.Source = apicall.Static(token)
	if token == "" {
		src = &controllerToken{g: g, team: team}
	}
	body, err := json.Marshal(map[string]any{"query": query, "variables": vars})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	out, err := linear.New(l.APIURL, src).Raw(ctx, body)
	if len(out) > 0 {
		_, _ = stdout.Write(out)
		if out[len(out)-1] != '\n' {
			_, _ = io.WriteString(stdout, "\n")
		}
	}
	if err != nil {
		record(domain.GuardAllow, 1)
		return err
	}
	var r struct {
		Errors json.RawMessage `json:"errors"`
	}
	if json.Unmarshal(out, &r) == nil && len(r.Errors) > 0 && string(r.Errors) != "null" && string(r.Errors) != "[]" {
		record(domain.GuardAllow, 1)
		warn(stderr, string(r.Errors))
		return errGraphQL
	}
	record(domain.GuardAllow, 0)
	return nil
}

// request assembles the query and variables from --input, the argument
// and -f/-F.
func (c linearAPICmd) request(in io.Reader) (string, map[string]any, error) {
	query := c.Query
	vars := map[string]any{}
	if c.Input != "" {
		var b []byte
		var err error
		if c.Input == "-" {
			b, err = io.ReadAll(in)
		} else {
			b, err = os.ReadFile(c.Input)
		}
		if err != nil {
			return "", nil, fmt.Errorf("linear api: input: %w", err)
		}
		if isJSONRequest(strings.TrimLeftFunc(string(b), unicode.IsSpace)) {
			var req struct {
				Query     string         `json:"query"`
				Variables map[string]any `json:"variables"`
			}
			if err := json.Unmarshal(b, &req); err != nil {
				return "", nil, fmt.Errorf("linear api: input: %w", err)
			}
			if query != "" && req.Query != "" {
				return "", nil, errors.New("linear api: query given twice (argument and --input)")
			}
			if req.Query != "" {
				query = req.Query
			}
			for k, v := range req.Variables {
				vars[k] = v
			}
		} else {
			if query != "" {
				return "", nil, errors.New("linear api: query given twice (argument and --input)")
			}
			query = string(b)
		}
	}
	for _, f := range c.Field {
		k, v, err := fieldValue(f)
		if err != nil {
			return "", nil, err
		}
		if k == "query" {
			if query != "" {
				return "", nil, errors.New("linear api: query given twice")
			}
			query = v
			continue
		}
		vars[k] = v
	}
	for _, f := range c.Typed {
		k, v, err := fieldValue(f)
		if err != nil {
			return "", nil, err
		}
		var j any
		if err := json.Unmarshal([]byte(v), &j); err != nil {
			return "", nil, fmt.Errorf("linear api: -F %s: not JSON: %w", k, err)
		}
		vars[k] = j
	}
	if strings.TrimSpace(query) == "" {
		return "", nil, errors.New("linear api: no query (argument, -f query=..., or --input)")
	}
	return query, vars, nil
}

// isJSONRequest tells a JSON request from bare GraphQL: both can start
// with "{", but only JSON has a string key next.
func isJSONRequest(t string) bool {
	if !strings.HasPrefix(t, "{") {
		return false
	}
	return strings.HasPrefix(strings.TrimLeftFunc(t[1:], unicode.IsSpace), "\"")
}

// fieldValue splits name=value; @file reads value from a file.
func fieldValue(f string) (string, string, error) {
	k, v, ok := strings.Cut(f, "=")
	if !ok || k == "" {
		return "", "", fmt.Errorf("linear api: field %q is not name=value", f)
	}
	if path, ok := strings.CutPrefix(v, "@"); ok {
		b, err := os.ReadFile(path)
		if err != nil {
			return "", "", fmt.Errorf("linear api: field %s: %w", k, err)
		}
		v = strings.TrimSuffix(string(b), "\n")
	}
	return k, v, nil
}

// teamFromVars is the team of the first issue key in the variables,
// visiting names in sorted order so the pick does not depend on map
// order.
func teamFromVars(v any) string {
	switch x := v.(type) {
	case string:
		if t, ok := linear.Team(x); ok {
			return t
		}
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			if t := teamFromVars(x[k]); t != "" {
				return t
			}
		}
	case []any:
		for _, e := range x {
			if t := teamFromVars(e); t != "" {
				return t
			}
		}
	}
	return ""
}

// operation is what the guard and the activity feed see of a document.
type operation struct {
	kind   string // query or mutation
	name   string
	fields []string // top-level fields of the operation
}

// The guard must inspect the same operation that Linear executes. The CLI
// sends no operationName, so a document must have exactly one operation.
func parseOperation(doc string) (operation, error) {
	q, err := parser.ParseQuery(&ast.Source{Input: doc})
	if err != nil {
		return operation{}, fmt.Errorf("linear api: %w", err)
	}
	if len(q.Operations) != 1 {
		return operation{}, errors.New("linear api: expected exactly one operation")
	}
	def := q.Operations[0]
	if def.Operation == ast.Subscription {
		return operation{}, errors.New("linear api: subscription is not supported")
	}
	op := operation{kind: string(def.Operation), name: def.Name}
	seen := map[string]bool{}
	var collect func(ast.SelectionSet)
	collect = func(set ast.SelectionSet) {
		for _, sel := range set {
			switch v := sel.(type) {
			case *ast.Field:
				op.fields = append(op.fields, v.Name)
			case *ast.InlineFragment:
				collect(v.SelectionSet)
			case *ast.FragmentSpread:
				if !seen[v.Name] {
					seen[v.Name] = true
					if f := q.Fragments.ForName(v.Name); f != nil {
						collect(f.SelectionSet)
					}
				}
			}
		}
	}
	collect(def.SelectionSet)
	return op, nil
}
