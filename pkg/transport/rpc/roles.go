package rpc

import (
	"slices"

	"github.com/gfx-labs/jobshop/pkg/config"
)

// DeskActorPrefix starts the actor of a Desk proxy user, desk:<user>.
const DeskActorPrefix = "desk:"

// What a Desk user's role (desk.access) may call on the admin socket.
// Methods not listed for a role need admin, so a new method is admin-only
// until it is added here.

// viewerMethods read state. desk.config, events.subscribe and
// session.subscribe are what Desk itself needs to render for anyone.
var viewerMethods = []string{
	MethodWhoami, MethodVersion, MethodDeskConfig, MethodEventsSubscribe, MethodSessionSubscribe,
	MethodTicketShow, MethodTicketTrace, MethodTicketGraph, MethodTicketTimeline, MethodTicketList, MethodReady,
	MethodRecall, MethodRunShow, MethodRunList, MethodBatchShow, MethodBatchList, MethodAttention,
	MethodConfigShow, MethodPoolList, MethodPoolShow, MethodSessionList, MethodSessionJournal,
	MethodSessionPrompt, MethodSessionSandbox, MethodJournalSearch, MethodTriggerList,
	MethodAutomationList, MethodAutomationShow, MethodActivityList, MethodLearnList, MethodLearnEdits,
	MethodMemoryShow, MethodReportIncidents, MethodArtifactList, MethodArtifactShow, MethodResourceList,
	MethodWaitList, MethodStatusSummary, MethodSystemStatus, MethodLinearTeams, MethodLinearIntake,
	MethodIdentityList, MethodIngestWorkers,
	MethodRoomBindingList, MethodGatewayList, MethodGatewayStateGet, MethodGatewayStateList,
}

// operatorMethods add the day-to-day writes: tickets, runs, answers and
// chats. Controller, config, identity, ingest, pool and resource control
// stay admin.
var operatorMethods = []string{
	MethodTicketCreate, MethodTicketUpdate, MethodTicketClose, MethodTicketReopen, MethodTicketUndefer,
	MethodCommentAdd, MethodLabelAdd, MethodLabelRemove, MethodEdgeAdd, MethodEdgeRemove,
	MethodRunStart, MethodRunCancel, MethodRunResume, MethodBatchStart,
	MethodAttentionAnswer, MethodAttentionChat, MethodQuestionAnswer, MethodDecisionResolve,
	MethodChatManage, MethodDeskCommand, MethodSessionNew, MethodSessionSend, MethodSessionCancel,
	MethodSessionRename, MethodSessionClose, MethodSessionRestart, MethodWaitAdd, MethodWaitClear,
	MethodArtifactAck, MethodLearnAdd, MethodLearnUpdate,
	MethodRoomBindingPut, MethodRoomBindingDelete,
	MethodGatewayPut, MethodGatewayDelete, MethodGatewayStateSet, MethodGatewayStateDelete,
}

// projectLimitMethods are what a user limited by desk.access.projects may
// call: each checks the project of every ticket, session or pool it reads
// or changes, or filters its results. The rest span every project (config,
// pools, learnings, journal search, activity) and are refused, so a new
// method is refused until it is checked and added here.
var projectLimitMethods = []string{
	MethodWhoami, MethodVersion, MethodDeskConfig, MethodEventsSubscribe, MethodSessionSubscribe,
	MethodTicketShow, MethodTicketTrace, MethodTicketGraph, MethodTicketTimeline, MethodTicketList, MethodReady,
	MethodRunShow, MethodRunList, MethodBatchShow, MethodBatchList, MethodAttention,
	MethodSessionList, MethodSessionJournal, MethodSessionPrompt, MethodSessionSandbox,
	MethodArtifactList, MethodArtifactShow, MethodWaitList, MethodSystemStatus,
	MethodTicketCreate, MethodTicketUpdate, MethodTicketClose, MethodTicketReopen, MethodTicketUndefer,
	MethodCommentAdd, MethodLabelAdd, MethodLabelRemove, MethodEdgeAdd, MethodEdgeRemove,
	MethodRunStart, MethodRunCancel, MethodRunResume, MethodBatchStart,
	MethodAttentionAnswer, MethodAttentionChat, MethodQuestionAnswer, MethodDecisionResolve,
	MethodChatManage, MethodDeskCommand, MethodSessionNew, MethodSessionSend, MethodSessionCancel,
	MethodSessionRename, MethodSessionClose, MethodSessionRestart, MethodWaitAdd, MethodWaitClear,
	MethodArtifactAck,
	MethodRoomBindingList, MethodRoomBindingPut, MethodRoomBindingDelete,
}

// ProjectLimitAllows reports whether a project-limited Desk user may call
// method. Its role is checked separately.
func ProjectLimitAllows(method string) bool {
	return slices.Contains(projectLimitMethods, method)
}

// RoleAllows reports whether role may call method. An unknown role allows
// nothing.
func RoleAllows(role, method string) bool {
	switch role {
	case config.RoleAdmin:
		return true
	case config.RoleOperator:
		return slices.Contains(viewerMethods, method) || slices.Contains(operatorMethods, method)
	case config.RoleViewer:
		return slices.Contains(viewerMethods, method)
	}
	return false
}
