package workflow

import (
	"encoding/json"
	"fmt"
	"maps"

	"github.com/gfx-labs/jobshop/pkg/domain"
)

// MergeRunMeta overlays the initiating trigger or callback's metadata.
func MergeRunMeta(meta json.RawMessage, extra map[string]any) (json.RawMessage, error) {
	if extra == nil {
		return meta, nil
	}
	m := map[string]any{}
	if len(meta) > 0 {
		if err := json.Unmarshal(meta, &m); err != nil {
			return nil, err
		}
	}
	maps.Copy(m, extra)
	return json.Marshal(m)
}

// PlanStep returns the step's fields and blockers, recording its ID for
// later steps. Only root steps inherit the run's outside dependencies.
func PlanStep(id string, f domain.StepFields, ids map[string]string, after []string) (json.RawMessage, []domain.Edge, error) {
	data, err := json.Marshal(f)
	if err != nil {
		return nil, nil, err
	}
	var edges []domain.Edge
	for _, need := range f.Needs {
		target := ids[need]
		if target == "" {
			return nil, nil, fmt.Errorf("step %s needs unknown or later step %s", f.Step, need)
		}
		edges = append(edges, domain.Edge{From: id, To: target, Kind: domain.EdgeBlocks})
	}
	if len(f.Needs) == 0 {
		for _, target := range after {
			edges = append(edges, domain.Edge{From: id, To: target, Kind: domain.EdgeBlocks})
		}
	}
	ids[f.Step] = id
	return data, edges, nil
}
