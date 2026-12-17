package stepexec

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
)

// OutputMax bounds the stored output of one attempt.
const OutputMax = 64 << 10

// OutcomeOf is the outcome word an attempt set: a top-level JSON
// "outcome" string, or the last stdout line "outcome: <word>". For
// conditional steps (#385).
func OutcomeOf(out string) string {
	var m map[string]any
	if json.Unmarshal([]byte(out), &m) == nil {
		if s, ok := m["outcome"].(string); ok {
			return strings.TrimSpace(s)
		}
		return ""
	}
	lines := strings.Split(strings.TrimRight(out, "\n"), "\n")
	if w, ok := strings.CutPrefix(lines[len(lines)-1], "outcome:"); ok {
		return strings.TrimSpace(w)
	}
	return ""
}

// LastLines is the last n lines of s joined with " | ".
func LastLines(s string, n int) string {
	lines := strings.Split(s, "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, " | ")
}

// LimitedBuffer keeps the first OutputMax bytes and drops the rest,
// so a chatty command cannot grow the step ticket.
type LimitedBuffer struct {
	b         bytes.Buffer
	truncated bool
}

func (l *LimitedBuffer) Write(p []byte) (int, error) {
	if room := OutputMax - l.b.Len(); room < len(p) {
		l.truncated = true
		if room > 0 {
			l.b.Write(p[:room])
		}
		return len(p), nil
	}
	return l.b.Write(p)
}

func (l *LimitedBuffer) String() string {
	if l.truncated {
		return l.b.String() + "\n[truncated]"
	}
	return l.b.String()
}

// Templates is what a command or http step's templates are filled
// from: the run's workflow and vars, and earlier steps' outputs.
type Templates struct {
	W     config.Workflow
	Vars  map[string]any
	Steps map[string]any // id -> {output, outcome, json} for runtime step templates
	Out   map[string]domain.StepFields
}

// Fill renders one template.
func (t Templates) Fill(s string) (string, error) {
	return t.W.FillStepTemplate(s, t.Vars, t.Steps)
}

// LoadTemplates loads the run's vars and earlier steps' outputs.
func LoadTemplates(ctx context.Context, st store.Store, cfg *config.Config, sf domain.StepFields) (Templates, error) {
	var t Templates
	run, err := st.Get(ctx, sf.Run)
	if err != nil {
		return t, err
	}
	rf, err := domain.DecodeFields[domain.RunFields](run)
	if err != nil {
		return t, err
	}
	t.Vars = map[string]any{}
	if w, ok := cfg.Workflows[rf.Workflow]; ok {
		t.W = w
		for k, v := range w.PackVars {
			t.Vars[k] = v
		}
	}
	for k, v := range rf.Vars {
		t.Vars[k] = v
	}
	if sf.CommandSpec != nil {
		// A callback command gets the inputs the run accepted, not pack
		// defaults read again after a reload.
		t.Vars = map[string]any{}
		maps.Copy(t.Vars, rf.Inputs)
	}
	t.Vars[config.RequestedByVar] = domain.RequesterOf(run.Meta)
	steps, err := store.Children(ctx, st, sf.Run)
	if err != nil {
		return t, err
	}
	t.Out = map[string]domain.StepFields{}
	t.Steps = map[string]any{}
	for _, s := range steps {
		f, err := domain.DecodeFields[domain.StepFields](s)
		if err != nil || f.Index >= sf.Index {
			continue
		}
		t.Out[f.Step] = f
		m := map[string]any{"output": f.Output, "outcome": f.Outcome}
		var j any
		if json.Unmarshal([]byte(f.Output), &j) == nil {
			m["json"] = j
		}
		t.Steps[f.Step] = m
	}
	return t, nil
}

// Env is what a command step gets on top of the controller's env: the
// run vars as JOBSHOP_VAR_<NAME> and the attempt key.
func Env(vars map[string]any, attemptKey string, t domain.Ticket) []string {
	var env []string
	for k, v := range vars {
		env = append(env, "JOBSHOP_VAR_"+strings.ToUpper(k)+"="+fmt.Sprint(v))
	}
	return append(env, "JOBSHOP_STEP_KEY="+attemptKey, "JOBSHOP_TICKET="+t.ID)
}
