package desk

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Attention opens the chat that resolves it (#535). A click on an item
// asks the controller for its chat (attention.chat, #606): the escalation
// chat when the ticket has one, else the chat-pool session keyed
// attention:<kind>:<id>, which the controller usually started when the
// item arrived. <root>/desk/attention.json holds acknowledged items.

// AttentionChat is POST /api/attention/chat's body and result.
type AttentionChat struct {
	Kind    string `json:"kind"`
	ID      string `json:"id"`
	Key     string `json:"key,omitempty"`
	Session string `json:"session,omitempty"`
	// Pool is where the chat runs; sends by Key go there.
	Pool string `json:"pool,omitempty"`
	// Started is set when this call started the chat; a pre-started chat
	// is only attached to.
	Started bool `json:"started,omitempty"`
}

// attentionState is <root>/desk/attention.json.
type attentionState struct {
	Focus map[string]time.Time `json:"focus,omitempty"`
}

type attentionFile struct {
	mu   sync.Mutex
	path string
}

func (f *attentionFile) load() attentionState {
	var st attentionState
	if f.path == "" {
		return st
	}
	b, err := os.ReadFile(f.path)
	if err == nil {
		_ = json.Unmarshal(b, &st)
	}
	return st
}

func (f *attentionFile) update(fn func(*attentionState)) error {
	if f.path == "" {
		return fmt.Errorf("%w: Desk has no root to keep attention state in", errBadRequest)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	st := f.load()
	fn(&st)
	return writeJSONFile(f.path, st)
}

// attentionChat is POST /api/attention/chat {kind, id, title, why}: the
// session that resolves the item. The controller owns it (attention.chat,
// #606): usually the chat it pre-started when the item arrived, so this
// only attaches and the pane replays the journal with the first reply.
func (s *Server) attentionChat(r *http.Request) (any, error) {
	var b rpc.AttentionChatParams
	if err := s.decode(r, &b); err != nil {
		return nil, err
	}
	if b.Kind == "" || b.ID == "" || strings.ContainsAny(b.Kind+b.ID, " \n") {
		return nil, fmt.Errorf("%w: kind and id are required", errBadRequest)
	}
	return rpc.Call[AttentionChat](r.Context(), s.ctl, rpc.MethodAttentionChat, b)
}

// SessionEvents is GET /api/session/<id>/events?before=<seq>&limit=<n>:
// decoded events before a seq, for the chat's "Load older" (#535).
// First is the lowest seq read; 1 or less means the start was reached.
type SessionEvents struct {
	Events []rpc.SessionEvent `json:"events"`
	First  int64              `json:"first"`
}

const maxOlderFrames = 2000

func (s *Server) sessionEvents(r *http.Request) (any, error) {
	q := r.URL.Query()
	before, err := strconv.ParseInt(q.Get("before"), 10, 64)
	if err != nil || before <= 1 {
		return nil, fmt.Errorf("%w: before must be a seq > 1", errBadRequest)
	}
	limit := 400
	if v := q.Get("limit"); v != "" {
		if limit, err = strconv.Atoi(v); err != nil || limit <= 0 {
			return nil, fmt.Errorf("%w: limit must be > 0", errBadRequest)
		}
	}
	limit = min(limit, maxOlderFrames)
	since := max(before-1-int64(limit), 0)
	p := rpc.SessionJournalParams{ID: r.PathValue("id"), SinceSeq: since, Limit: int(before - 1 - since)}
	page, err := rpc.Call[rpc.SessionJournalResult](r.Context(), s.ctl, rpc.MethodSessionJournal, p)
	if err != nil {
		return nil, err
	}
	out := SessionEvents{Events: []rpc.SessionEvent{}, First: since + 1}
	var dec rpc.EventDecoder
	for _, f := range page.Frames {
		if f.Seq >= before {
			break
		}
		if ev, ok := dec.Decode(f.Seq, f.T, f.From, f.Msg); ok {
			ev.Session = p.ID
			out.Events = append(out.Events, ev)
		}
	}
	return out, nil
}
