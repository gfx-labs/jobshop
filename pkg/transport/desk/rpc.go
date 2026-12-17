package desk

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"slices"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc/rpcschema"
)

// Generic RPC for clients (#517): POST /api/rpc/{method} forwards to the
// admin socket with the proxy user as actor, GET /api/rpc lists what this
// Desk allows.

// rpcSessionOnly are methods that only make sense from a session's own
// socket (they act on the caller's claim or write key) or stream. Never
// allowed, whatever desk.rpc says.
var rpcSessionOnly = []string{
	rpc.MethodClaim, rpc.MethodHeartbeat, rpc.MethodRelease, rpc.MethodHandoff,
	rpc.MethodWriteKeyClaim, rpc.MethodWriteKeyFinish, rpc.MethodIngestClaim, rpc.MethodIngestAdmit,
	rpc.MethodIngestDispatch,
	rpc.MethodGuard, rpc.MethodSessionSubscribe, rpc.MethodEventsSubscribe,
}

// rpcOffByDefault need a desk.rpc.allow entry.
var rpcOffByDefault = []string{rpc.MethodIdentityToken, rpc.MethodShutdown}

// rpcAllowed applies the policy: session-only never; deny globs next;
// off-by-default methods need an allow glob; with allow globs set, only
// matching methods.
func rpcAllowed(m string, p config.DeskRPC) bool {
	if m == rpc.MethodDeskConfig {
		return false
	}
	if _, ok := rpc.Specs[m]; !ok || slices.Contains(rpcSessionOnly, m) {
		return false
	}
	if globMatch(p.Deny, m) {
		return false
	}
	if slices.Contains(rpcOffByDefault, m) {
		return globMatch(p.Allow, m)
	}
	return len(p.Allow) == 0 || globMatch(p.Allow, m)
}

func globMatch(globs []string, m string) bool {
	for _, g := range globs {
		if ok, _ := path.Match(g, m); ok {
			return true
		}
	}
	return false
}

// RPCList is GET /api/rpc: the allowed methods, and a JSON schema for
// each one's params and result (#542). Schema $refs point into Defs.
type RPCList struct {
	Methods []string             `json:"methods"`
	Schemas map[string]RPCSchema `json:"schemas"`
	Defs    map[string]any       `json:"$defs"`
}

// RPCSchema is one method's params and result schemas.
type RPCSchema struct {
	Params map[string]any `json:"params"`
	Result map[string]any `json:"result"`
}

func (s *Server) rpcList(r *http.Request) (any, error) {
	dc, err := s.deskConfig(r)
	if err != nil {
		return nil, err
	}
	out := RPCList{Methods: []string{}, Schemas: map[string]RPCSchema{}, Defs: map[string]any{}}
	user := userFrom(r.Context())
	for _, m := range rpc.Methods() {
		if !rpcAllowed(m, dc.RPC) {
			continue
		}
		if user != "" && !rpc.RoleAllows(dc.RoleOf(user), m) {
			continue
		}
		if user != "" && len(dc.ProjectsOf(user)) > 0 && !rpc.ProjectLimitAllows(m) {
			continue
		}
		out.Methods = append(out.Methods, m)
		spec := rpc.Specs[m]
		out.Schemas[m] = RPCSchema{
			Params: rpcschema.Schema(spec.Params, out.Defs),
			Result: rpcschema.Schema(spec.Result, out.Defs),
		}
	}
	return out, nil
}

// errForbidden maps to 403.
var errForbidden = errors.New("forbidden")

// maxRPCBody bounds a client's request.
const maxRPCBody = 1 << 20

func (s *Server) rpcCall(r *http.Request) (any, error) {
	m := r.PathValue("method")
	dc, err := s.deskConfig(r)
	if err != nil {
		return nil, err
	}
	if !rpcAllowed(m, dc.RPC) {
		return nil, fmt.Errorf("%w: method %q is not allowed from Desk", errForbidden, m)
	}
	b, err := io.ReadAll(io.LimitReader(r.Body, maxRPCBody+1))
	if err != nil {
		return nil, err
	}
	if len(b) > maxRPCBody {
		return nil, fmt.Errorf("%w: body over %d bytes", errBadRequest, maxRPCBody)
	}
	var params json.RawMessage
	if len(b) == 0 {
		params = json.RawMessage("{}")
	} else {
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(b, &obj); err != nil {
			return nil, fmt.Errorf("%w: params must be a JSON object", errBadRequest)
		}
		// The actor comes from the proxy user, not the body.
		delete(obj, rpc.MetaKey)
		params, _ = json.Marshal(obj)
	}
	out, err := rpc.Call[json.RawMessage](r.Context(), s.ctl, m, params)
	if err != nil {
		return nil, err
	}
	if out == nil {
		out = json.RawMessage("null")
	}
	return out, nil
}

func (s *Server) deskConfig(r *http.Request) (config.Desk, error) {
	return rpc.Call[config.Desk](r.Context(), s.ctl, rpc.MethodDeskConfig, struct{}{})
}

// errorStatus maps an error to its HTTP status and JSON error code.
func errorStatus(err error) (int, string) {
	switch {
	case errors.Is(err, errForbidden):
		return http.StatusForbidden, "forbidden"
	case errors.Is(err, domain.ErrNotFound):
		return http.StatusNotFound, "not_found"
	case errors.Is(err, errBadRequest), errors.Is(err, domain.ErrInvalid), errors.Is(err, domain.ErrClosed):
		return http.StatusBadRequest, "invalid"
	case errors.Is(err, domain.ErrConflict):
		return http.StatusConflict, "conflict"
	}
	return http.StatusBadGateway, "internal"
}
