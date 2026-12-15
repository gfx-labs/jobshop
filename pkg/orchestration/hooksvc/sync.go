package hooksvc

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/automation"
	"github.com/gfx-labs/jobshop/pkg/orchestration/hooks"
)

// syncRetention is how long a guard or desk handler's journal stays for automation show.
const (
	syncRetention  = 72 * time.Hour
	syncPruneBatch = 500
)

// CallSync runs a handler loaded with cfg: a guard hook, a desk command
// or a signal script. Its arguments go through JSON so the script sees
// plain dicts and lists; a nil map is an empty dict.
func (s *Service) CallSync(ctx context.Context, cfg *config.Config, name, entry string, timeout time.Duration, args ...any) (automation.Result, error) {
	runtime := s.CurrentHooks()
	if runtime.Config != cfg {
		// A reload landed since cfg was read: its programs may differ.
		return automation.Result{}, errors.New("configuration reloaded during the call; retry")
	}
	program := runtime.Programs[entry]
	if program == nil {
		return automation.Result{}, fmt.Errorf("handler %s is not loaded", entry)
	}
	values := make([]any, len(args))
	for i, arg := range args {
		if m, ok := arg.(map[string]any); ok && m == nil {
			arg = map[string]any{}
		}
		data, err := json.Marshal(arg)
		if err != nil {
			return automation.Result{}, err
		}
		if err := hooks.DecodeJSON(data, &values[i]); err != nil {
			return automation.Result{}, err
		}
	}
	return s.Sync(ctx, name, program, timeout, values...)
}

// runHookHandler answers a guard hook from its Starlark handler. It fails
// closed like a command hook: an error or a bad answer is deny, and an
// empty dict is allow.
func (s *Service) runHookHandler(ctx context.Context, cfg *config.Config, h config.Hook, ev hooks.GuardEvent) hooks.Answer {
	result, err := s.CallSync(ctx, cfg, "hooks."+ev.On, h.Handler, config.Duration(h.Timeout, 30*time.Second), ev, h.Args)
	if err != nil {
		return hooks.Answer{Decision: domain.GuardDeny, Reason: "hook " + h.Handler + ": " + err.Error()}
	}
	if len(result.Output) == 0 {
		return hooks.Answer{Decision: domain.GuardAllow}
	}
	decision, _ := result.Output["decision"].(string)
	reason, _ := result.Output["reason"].(string)
	switch decision {
	case domain.GuardAllow, domain.GuardDeny, domain.GuardAskHuman:
		return hooks.Answer{Decision: decision, Reason: reason}
	}
	return hooks.Answer{Decision: domain.GuardDeny, Reason: fmt.Sprintf("hook decision %q is not allow, deny or ask_human", decision)}
}

// RunDeskHandler runs a Starlark desk command. The returned
// dict is the result.
func (s *Service) RunDeskHandler(ctx context.Context, cfg *config.Config, name string, dc config.DeskCommand, in []byte, limit int) (json.RawMessage, int, error) {
	var input any
	if err := hooks.DecodeJSON(in, &input); err != nil {
		return nil, -1, err
	}
	result, err := s.CallSync(ctx, cfg, "desk_commands."+name, dc.Handler, config.Duration(dc.Timeout, 30*time.Second), input, dc.Args)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return nil, -1, fmt.Errorf("desk command timed out after %s", config.Duration(dc.Timeout, 30*time.Second))
		}
		return nil, 1, fmt.Errorf("desk command: %w", err)
	}
	out, err := json.Marshal(result.Output)
	if err != nil {
		return nil, 1, err
	}
	if len(out) > limit {
		return nil, 0, fmt.Errorf("desk command output over %d bytes", limit)
	}
	return out, 0, nil
}

// PruneJournals deletes old guard and desk handler journals.
func (s *Service) PruneJournals(ctx context.Context, now time.Time) (int, error) {
	return s.PruneSync(ctx, now.Add(-syncRetention), syncPruneBatch)
}
