package scaleplan

import (
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/config"
)

const (
	// CrashReleaseReason marks a release by a crashed session in history,
	// so crashes per ticket can be counted.
	CrashReleaseReason = "session crashed"
	QuarantineLabel    = "quarantined"
	quarantineCrashes  = 3
	quarantineFor      = time.Hour
	PoolMetaPack       = "pool"
	PoolPause          = 15 * time.Minute
)

// TicketCrashes tracks crash releases since the last quarantine label change.
type TicketCrashes []string

func (c *TicketCrashes) Record(op, actor string, diff json.RawMessage) {
	var d struct {
		Reason string `json:"reason"`
		Label  string `json:"label"`
	}
	_ = json.Unmarshal(diff, &d)
	switch {
	case (op == "label_add" || op == "label_remove") && d.Label == QuarantineLabel:
		*c = nil
	case op == "release" && d.Reason == CrashReleaseReason:
		*c = append(*c, actor)
	}
}

func (c TicketCrashes) Quarantine() bool              { return len(c) >= quarantineCrashes }
func (c TicketCrashes) Until(now time.Time) time.Time { return now.Add(quarantineFor) }

func (c TicketCrashes) Comment(id string, until time.Time, reasons map[string]string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Quarantined until %s: released by %d crashed sessions.\n", until.UTC().Format(time.RFC3339), len(c))
	for _, s := range c {
		fmt.Fprintf(&b, "- %s: %s\n", s, cmp.Or(reasons[s], "unknown"))
	}
	b.WriteString("Undo with `ticket update " + id + " --defer 0` and `label rm " + id + " quarantined`.")
	return b.String()
}

type Escalation struct {
	Project, Pool, Title, Body string
	Meta                       json.RawMessage
}

// PoolEscalation routes a permanent spawn error to an unaffected pool.
func PoolEscalation(cfg *config.Config, pool, reason string) (Escalation, error) {
	proj := cmp.Or(cfg.Pools[pool].Project, cfg.DefaultProject)
	// The escalation goes where run escalations go (a workflow's
	// escalate_pool in the same project), never to the quarantined pool.
	dest := ""
	for _, name := range slices.Sorted(maps.Keys(cfg.Workflows)) {
		ep := cfg.Workflows[name].EscalatePool
		if q, ok := cfg.Pools[ep]; ok && ep != pool && q.Project == proj {
			dest = ep
			break
		}
	}
	var payload struct {
		Pool struct {
			Name       string `json:"name"`
			Quarantine string `json:"quarantine"`
		} `json:"pool"`
	}
	payload.Pool.Name, payload.Pool.Quarantine = pool, reason
	meta, err := json.Marshal(payload)
	if err != nil {
		return Escalation{}, err
	}
	body := fmt.Sprintf("Pool %s starts no sessions: a spawn failed with an error that will repeat on every attempt.\n\n%s\n\n"+
		"This is a host config problem (a repo or workspace path, an agent command). Fix the config, then `jobshop reload` "+
		"or `jobshop pool unquarantine %s`, and close this ticket.", pool, reason, pool)
	return Escalation{Project: proj, Pool: dest, Title: fmt.Sprintf("Pool %s quarantined: %s", pool, reason), Body: body, Meta: meta}, nil
}
