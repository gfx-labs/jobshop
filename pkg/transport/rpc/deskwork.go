package rpc

import (
	"github.com/gfx-labs/jobshop/pkg/config"
	"github.com/gfx-labs/jobshop/pkg/domain"
)

// Internal admin reads for Desk, never available through the generic HTTP proxy.
var (
	MethodDeskWork   = register("desk.work", DeskWorkParams{}, Work{})
	MethodDeskConfig = register("desk.config", empty{}, config.Desk{})
)

// DeskWorkParams selects the work view and optional run cards.
type DeskWorkParams struct {
	State  string `json:"state,omitempty"`
	Limit  int    `json:"limit"`
	Detail bool   `json:"detail,omitempty"`
}

// Work is runs and batches. With ?detail=1 (Attention's In progress,
// JOB-54) Detail holds each run's steps and last comment, and Sessions
// the holder of every in-progress step, so a card needs no request of
// its own.
type Work struct {
	Runs     []domain.Ticket       `json:"runs"`
	Batches  []domain.Ticket       `json:"batches"`
	Detail   map[string]RunDetail  `json:"detail,omitempty"`
	Sessions map[string]HolderInfo `json:"sessions,omitempty"`
}

// RunDetail is a run's steps and its last comment.
type RunDetail struct {
	Steps   []domain.Ticket `json:"steps"`
	Comment *domain.Comment `json:"comment,omitempty"`
}

// FillHolders enriches only requested holders, leaving unknown IDs intact.
func FillHolders(out map[string]HolderInfo, list []SessionInfo) map[string]HolderInfo {
	for _, si := range list {
		if _, ok := out[si.ID]; !ok {
			continue
		}
		h := HolderInfo{
			ID: si.ID, DisplayName: si.DisplayName, Model: si.Model, Alive: si.Alive, Busy: si.Busy, Tool: si.Tool,
			ToolTarget: si.ToolTarget, ToolIntent: si.ToolIntent, Agent: si.Agent,
		}
		if si.Ticket != nil {
			h.Pool = si.Ticket.Pool
		}
		// A controller-driven session whose host died. An external session
		// never had a host (no pid, no exit file): nothing is known of it.
		h.HostLost = !si.Alive && (si.HostPid != 0 || si.Exit != "")
		out[si.ID] = h
	}
	return out
}
