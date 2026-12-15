package desk

import (
	"net/http"
	"testing"

	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSessionJournalProxy(t *testing.T) {
	ctl := &fakeCtl{results: map[string]any{rpc.MethodSessionJournal: rpc.SessionJournalResult{NextSeq: 7, Done: true}}}
	h := New(Config{}, ctl, nil).Handler()
	var got rpc.SessionJournalResult
	get(t, h, "/api/session/s1/journal?since_seq=3&limit=10&kinds=tool_call_update,%20agent_message_chunk&from=agent", &got)
	assert.Equal(t, int64(7), got.NextSeq)
	assert.Equal(t, rpc.MethodSessionJournal+` {"id":"s1","since_seq":3,"limit":10,"kinds":["tool_call_update","agent_message_chunk"],"from":"agent"}`, ctl.calls[len(ctl.calls)-1])
	require.Equal(t, http.StatusBadRequest, get(t, h, "/api/session/s1/journal?limit=x", nil).Code)
}

func TestJournalSearchProxy(t *testing.T) {
	ctl := &fakeCtl{results: map[string]any{rpc.MethodJournalSearch: rpc.JournalSearchResult{Truncated: true}}}
	h := New(Config{}, ctl, nil).Handler()
	var got rpc.JournalSearchResult
	get(t, h, "/api/journal/search?q=status:failed&since=2h&limit=5", &got)
	assert.True(t, got.Truncated)
	assert.Equal(t, rpc.MethodJournalSearch+` {"query":"status:failed","since":7200000000000,"limit":5}`, ctl.calls[len(ctl.calls)-1])
	require.Equal(t, http.StatusBadRequest, get(t, h, "/api/journal/search?q=x&since=soon", nil).Code)
}
