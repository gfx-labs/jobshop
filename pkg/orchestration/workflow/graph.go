package workflow

import (
	"encoding/json"
	"fmt"
	"maps"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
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

// AppendStep adds a static or callback step with all blockers. Only root
// steps inherit the run's outside dependencies (#149).
func AppendStep(g *store.Graph, nt store.NewTicket, f domain.StepFields, ids map[string]string, after []string) error {
	data, err := json.Marshal(f)
	if err != nil {
		return err
	}
	nt.Kind, nt.ParentID, nt.Fields = domain.KindStep, f.Run, data
	g.Tickets = append(g.Tickets, nt)
	for _, need := range f.Needs {
		target := ids[need]
		if target == "" {
			return fmt.Errorf("step %s needs unknown or later step %s", f.Step, need)
		}
		g.Edges = append(g.Edges, domain.Edge{From: nt.ID, To: target, Kind: domain.EdgeBlocks})
	}
	if len(f.Needs) == 0 {
		for _, id := range after {
			g.Edges = append(g.Edges, domain.Edge{From: nt.ID, To: id, Kind: domain.EdgeBlocks})
		}
	}
	ids[f.Step] = nt.ID
	return nil
}
