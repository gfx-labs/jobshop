package rpc

import "github.com/gfx-labs/jobshop/pkg/config"

// MethodDeskConfig is an internal admin read for Desk, never available through the generic HTTP proxy.
var MethodDeskConfig = register("desk.config", empty{}, config.Desk{})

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
