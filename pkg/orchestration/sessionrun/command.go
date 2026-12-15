package sessionrun

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/config"
)

// runRuleCommand runs a rule's hook with ev on stdin and returns its
// trimmed stdout, capped. A failure or timeout returns "" and logs WARN.
func (rules Rules) runRuleCommand(ctx context.Context, r config.PromptRule, ev RuleEvent) string {
	ctx, cancel := context.WithTimeout(ctx, config.Duration(r.Timeout, config.DefaultRuleTimeout))
	defer cancel()
	in, err := json.Marshal(ev)
	if err != nil {
		return ""
	}
	out := &capped{max: config.MaxRuleOutput}
	var stderr strings.Builder
	err = rules.Command(ctx, ev.Pool, r.Command, bytes.NewReader(in), out, &stderr)
	switch {
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		rules.Log.WarnContext(ctx, "prompt rule command timed out", "rule", r.Name, "session", ev.Session)
		return ""
	case err != nil:
		rules.Log.WarnContext(ctx, "prompt rule command failed", "rule", r.Name, "session", ev.Session,
			"err", err, "stderr", clipLog(stderr.String()))
		return ""
	}
	if out.over {
		rules.Log.WarnContext(ctx, "prompt rule command output truncated", "rule", r.Name, "max_bytes", config.MaxRuleOutput)
	}
	return strings.TrimSpace(strings.ToValidUTF8(out.b.String(), ""))
}

// capped keeps the first max bytes written and drops the rest.
type capped struct {
	b    bytes.Buffer
	max  int
	over bool
}

func (w *capped) Write(p []byte) (int, error) {
	if room := w.max - w.b.Len(); room < len(p) {
		w.over = true
		w.b.Write(p[:max(room, 0)])
		return len(p), nil
	}
	return w.b.Write(p)
}

func clipLog(s string) string {
	s = strings.TrimSpace(s)
	if len(s) > 500 {
		return s[:500] + "..."
	}
	return s
}
