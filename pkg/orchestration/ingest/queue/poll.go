package queue

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/orchestration/ingest"
	"github.com/gfx-labs/jobshop/pkg/orchestration/threads"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// pollComment is a subscription poller row's payload: the thread and the
// comment, as admission hooks see and may rewrite them.
type pollComment struct {
	Thread  threads.Thread  `json:"thread"`
	Comment pollCommentBody `json:"comment"`
}

// pollCommentBody is ghComment with JSON names.
type pollCommentBody struct {
	ID     string    `json:"id"`
	Author string    `json:"author"`
	Bot    bool      `json:"bot,omitempty"`
	Self   bool      `json:"self,omitempty"`
	Kind   string    `json:"kind"`
	State  string    `json:"state,omitempty"`
	Body   string    `json:"body"`
	URL    string    `json:"url,omitempty"`
	At     time.Time `json:"at"`
	Parent string    `json:"parent,omitempty"`

	Provider   string `json:"provider,omitempty"`
	Linear     bool   `json:"linear,omitempty"`
	AuthorID   string `json:"author_id,omitempty"`
	Name       string `json:"name,omitempty"`
	Handle     string `json:"handle,omitempty"`
	Email      string `json:"email,omitempty"`
	Reply      string `json:"reply,omitempty"`
	Title      string `json:"title,omitempty"`
	IssueState string `json:"issue_state,omitempty"`
}

func newPollCommentBody(cm threads.Comment) pollCommentBody {
	return pollCommentBody{
		ID: cm.ID, Author: cm.Author, Bot: cm.Bot, Self: cm.Self, Kind: cm.Kind, State: cm.State,
		Body: cm.Body, URL: cm.URL, At: cm.At, Parent: cm.Parent,
		Provider: cm.Provider, Linear: cm.Linear, AuthorID: cm.AuthorID, Name: cm.Name, Handle: cm.Handle, Email: cm.Email,
		Reply: cm.Reply, Title: cm.Title, IssueState: cm.IssueState,
	}
}

func (b pollCommentBody) comment() threads.Comment {
	return threads.Comment{
		Comment: github.Comment{ID: b.ID, Author: b.Author, Bot: b.Bot, Kind: b.Kind, State: b.State, Body: b.Body, URL: b.URL, At: b.At},
		Self:    b.Self, Parent: b.Parent,
		Provider: b.Provider, Linear: b.Linear, AuthorID: b.AuthorID, Name: b.Name, Handle: b.Handle, Email: b.Email,
		Reply: b.Reply, Title: b.Title, IssueState: b.IssueState,
	}
}

// PolledComment gives the poller's find the webhook's natural key and a
// stable delivery ID. Admission may rewrite the payload before delivery.
func PolledComment(now time.Time, th threads.Thread, cm threads.Comment) (domain.InboxItem, error) {
	it := domain.InboxItem{ReceivedAt: now, Actor: cm.Author}
	seenless := th
	seenless.Seen = time.Time{}
	p := pollComment{Thread: seenless, Comment: newPollCommentBody(cm)}
	switch provider := th.ProviderName(); provider {
	case ingest.SourceLinear:
		key := th.Linear
		if key == "" {
			key = th.Ref
		}
		team, num, _ := strings.Cut(key, "-")
		it.Source, it.RepoOrTeam, it.Kind, it.CommentID = ingest.SourceLinear, team, "Comment", cm.ID
		_ = json.Unmarshal([]byte(num), &it.Number)
		it.NaturalKey = ingest.LinearKey(cm.ID, cm.At)
		it.DeliveryID = "poll:" + it.NaturalKey
	case ingest.SourceGitHub:
		gh := th.GitHub()
		it.Source, it.RepoOrTeam, it.Number = ingest.SourceGitHub, gh.Repo, int64(gh.Number)
		kind, id := ghCommentKind(cm.ID)
		it.Kind, it.CommentID = kind, id
		if id != "" {
			it.NaturalKey = ingest.GitHubKey(gh.Repo, strings.TrimPrefix(kind, "pull_request_"), id, cm.At)
			it.DeliveryID = "poll:" + it.NaturalKey
		} else {
			it.DeliveryID = "poll:github:" + gh.Repo + ":" + cm.ID + ":" + cm.At.UTC().Format("2006-01-02T15:04:05Z")
		}
	default:
		it.Source, it.RepoOrTeam, it.Kind, it.CommentID = provider, th.Scope, cm.Kind, cm.ID
		if it.Kind == "" {
			it.Kind = "comment"
		}
		it.NaturalKey = provider + ":comment:" + cm.ID + ":" + cm.At.UTC().Format("2006-01-02T15:04:05Z")
		it.DeliveryID = "poll:" + it.NaturalKey
	}
	payload, err := json.Marshal(p)
	it.Payload = payload
	return it, err
}

// ghCommentKind maps the subscription poller's prefixed ids (c, r, p) to
// the webhook event kind and the bare id. The natural key kinds are
// comment, review and review_comment, the same as the drain's.
func ghCommentKind(id string) (kind, bare string) {
	if len(id) < 2 {
		return "", ""
	}
	switch id[0] {
	case 'c':
		return "comment", id[1:]
	case 'r':
		return "pull_request_review", id[1:]
	case 'p':
		return "pull_request_review_comment", id[1:]
	}
	return "", ""
}

// activityPrefix starts an activity poller row's delivery id.
const activityPrefix = "poll:activity:"

// PolledActivity uses provider IDs, since events lack comment versions.
func PolledActivity(items []rpc.ActivityItem, now func() time.Time) []domain.InboxItem {
	its := make([]domain.InboxItem, 0, len(items))
	for _, a := range items {
		if a.Source != ingest.SourceGitHub && a.Source != ingest.SourceLinear {
			continue
		}
		p, _ := json.Marshal(a)
		it := domain.InboxItem{
			Source: a.Source, DeliveryID: activityPrefix + a.ID, Kind: a.Kind, RepoOrTeam: a.Repo,
			Actor: a.Actor, ReceivedAt: now(), Payload: p,
		}
		_ = json.Unmarshal([]byte(a.Ref), &it.Number)
		its = append(its, it)
	}
	return its
}

// Batch partitions leased rows by delivery ID, independent of mutations
// to the admitted payloads. The controller owns the leases and handoff.
type Batch struct {
	Comments, Activity, Webhooks []domain.InboxItem
}

// Add groups an admitted item with its delivery batch.
func (b *Batch) Add(it domain.InboxItem) {
	switch {
	case strings.HasPrefix(it.DeliveryID, activityPrefix):
		b.Activity = append(b.Activity, it)
	case strings.HasPrefix(it.DeliveryID, "poll:"):
		b.Comments = append(b.Comments, it)
	default:
		b.Webhooks = append(b.Webhooks, it)
	}
}

// AdmittedActivity decodes only the admission-approved payload.
func AdmittedActivity(rows []domain.InboxItem) []rpc.ActivityItem {
	var items []rpc.ActivityItem
	for _, it := range rows {
		var a rpc.ActivityItem
		if json.Unmarshal(it.Admitted, &a) == nil && a.ID != "" {
			items = append(items, a)
		}
	}
	return items
}

// CommentDelivery keeps each thread's comments in claim order. Its keys and
// rows may be finished only after the whole message was delivered.
type CommentDelivery struct {
	ThreadKey string
	Thread    threads.Thread
	Comments  []threads.Comment
	Keys      []string
	Rows      []domain.InboxItem
}

// GroupComments groups eligible rows in first-seen thread order. A failed
// write-key claim leaves the row for retry, a finished key skips redelivery.
func GroupComments(rows []domain.InboxItem, followers map[string][]*threads.Follower,
	ignored func(threads.Comment) bool, claim func(key, delivery string) (done bool, err error),
) (deliveries []*CommentDelivery, skip []domain.InboxItem) {
	groups := map[string]*CommentDelivery{}
	for _, it := range rows {
		var p pollComment
		if json.Unmarshal(it.Admitted, &p) != nil || (p.Thread.Linear == "" && p.Thread.Repo == "" && p.Thread.Ref == "") {
			skip = append(skip, it) // not a comment row (older format)
			continue
		}
		cm := p.Comment.comment()
		k := p.Thread.Key()
		if ignored(cm) || len(followers[k]) == 0 {
			skip = append(skip, it)
			continue
		}
		key := "dispatch/" + it.DeliveryID
		done, err := claim(key, it.DeliveryID)
		if err != nil {
			continue
		}
		if done {
			skip = append(skip, it)
			continue
		}
		g := groups[k]
		if g == nil {
			th, _ := threads.Of(followers[k], k)
			g = &CommentDelivery{ThreadKey: k, Thread: th}
			groups[k] = g
			deliveries = append(deliveries, g)
		}
		g.Comments = append(g.Comments, cm)
		g.Keys = append(g.Keys, key)
		g.Rows = append(g.Rows, it)
	}
	return deliveries, skip
}
