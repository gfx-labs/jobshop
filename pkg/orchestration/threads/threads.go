// Package threads is the thread-following engine behind subscriptions
// (#187): which GitHub and Linear threads a ticket follows, how their
// comments are read, which of them count as news, and the text a
// delivery carries. It reads and plans; it never delivers.
//
// The controller keeps delivery (comments on the owner ticket, messages
// to the working session, reopening a closed ticket) and every write to
// meta.subscribe. The engine reaches the store, the clock, the config,
// Linear and the identity minter through Host (JOB-156).
package threads

import (
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/integrations/github"
	"github.com/gfx-labs/jobshop/pkg/integrations/linear"
)

const (
	// MetaKey is the key of a ticket's meta that holds its Meta.
	MetaKey = "subscribe"
	// DefaultInterval is the poll interval when subscriptions.interval is
	// not set.
	DefaultInterval = time.Minute
	// DefaultResume is how long after closing a new comment still reopens
	// a ticket when subscriptions.resume_window is not set.
	DefaultResume = 7 * 24 * time.Hour

	// GitHubAuthorPrefix marks ticket comments quoted from GitHub.
	GitHubAuthorPrefix = "github:"
	// LinearAuthorPrefix marks ticket comments quoted from Linear.
	LinearAuthorPrefix = "linear:"

	commentBodyMax = 4000
	replyQuoteMax  = 120
	severalAuthors = "several"
)

// Thread is one followed external thread (GitHub issue/PR, Linear issue,
// or any issue tracker identified by Provider/Scope/Ref) and its read
// position (#187, #233).
type Thread struct {
	Provider string    `json:"provider,omitempty"`
	Scope    string    `json:"scope,omitempty"`
	Ref      string    `json:"ref,omitempty"`
	Repo     string    `json:"repo,omitempty"`
	Number   int       `json:"number,omitempty"`
	PR       bool      `json:"pr,omitempty"`
	Linear   string    `json:"linear,omitempty"`
	Seen     time.Time `json:"seen"`
}

// ProviderName returns the lowercase tracker provider name for t.
// Legacy rows with Linear set default to "linear"; others default to "github".
func (t Thread) ProviderName() string {
	if p := strings.ToLower(strings.TrimSpace(t.Provider)); p != "" {
		return p
	}
	if t.Linear != "" {
		return "linear"
	}
	return "github"
}

// IssueRef returns the canonical external issue reference for t.
func (t Thread) IssueRef() (domain.IssueRef, bool) {
	provider := t.ProviderName()
	scope := strings.TrimSpace(t.Scope)
	ref := strings.TrimSpace(t.Ref)
	switch provider {
	case "github":
		if scope == "" {
			scope = strings.TrimSpace(t.Repo)
		}
		if ref == "" && t.Number > 0 {
			ref = strconv.Itoa(t.Number)
		}
	case "linear":
		if ref == "" {
			ref = strings.TrimSpace(t.Linear)
		}
	}
	return domain.ParseIssueRef(provider, scope, ref)
}

// ThreadFromIssueRef builds a Thread for ref, populating legacy GitHub
// and Linear fields when applicable so older consumers keep working.
func ThreadFromIssueRef(ref domain.IssueRef) Thread {
	p := strings.ToLower(strings.TrimSpace(ref.Provider))
	switch p {
	case "linear":
		return Thread{Provider: "linear", Scope: ref.Scope, Ref: ref.Key, Linear: ref.Key}
	case "github":
		n, _ := strconv.Atoi(ref.Key)
		return Thread{Provider: "github", Scope: ref.Scope, Ref: ref.Key, Repo: ref.Scope, Number: n}
	default:
		return Thread{Provider: p, Scope: ref.Scope, Ref: ref.Key}
	}
}

// Key identifies the thread: owner/name#number for GitHub,
// linear:<issue> for Linear, or <provider>:[<scope>#]<ref> for other
// trackers.
func (t Thread) Key() string {
	if ref, ok := t.IssueRef(); ok {
		return ref.CanonicalKey()
	}
	if t.Linear != "" {
		return "linear:" + t.Linear
	}
	if p := t.ProviderName(); p != "github" && t.Ref != "" {
		if t.Scope != "" && !strings.Contains(t.Ref, "#") {
			return p + ":" + t.Scope + "#" + t.Ref
		}
		return p + ":" + t.Ref
	}
	return fmt.Sprintf("%s#%d", t.Repo, t.Number)
}

// AuthorPrefix marks ticket comments quoted from the thread's tracker.
func (t Thread) AuthorPrefix() string {
	return t.ProviderName() + ":"
}

// Name is the thread as a message title names it.
func (t Thread) Name() string {
	switch p := t.ProviderName(); p {
	case "linear":
		key := t.Linear
		if key == "" {
			key = t.Ref
		}
		return "Linear " + key
	case "github":
		return "GitHub " + t.Key()
	default:
		return p + " " + t.displayRef()
	}
}

func (t Thread) displayRef() string {
	if t.Scope != "" && !strings.Contains(t.Ref, "#") {
		return t.Scope + "#" + t.Ref
	}
	return t.Ref
}

// GitHub is the thread as pkg/integrations/github reads it.
func (t Thread) GitHub() github.Thread {
	repo, num := t.Repo, t.Number
	if t.ProviderName() == "github" {
		if repo == "" {
			repo = t.Scope
		}
		if num == 0 && t.Ref != "" {
			num, _ = strconv.Atoi(t.Ref)
		}
	}
	return github.Thread{Repo: repo, Number: num, PR: t.PR}
}

// Comment is a comment or review on a thread: the comment fields plus
// what the controller and tracker adapters add (the host's own identity,
// provider metadata, reply quoting, and issue context).
type Comment struct {
	github.Comment
	Self bool // the host's own identity; always dropped (#402)
	// Parent is the comment replied to.
	Parent string
	// Provider names the comment's source tracker ("github", "linear",
	// "jira", ...). Empty defaults to GitHub unless Linear is set.
	Provider string
	// Rich tracker metadata (#595). Linear marks the comment as from a
	// Linear thread; Author is then "displayName (name)", Name the full
	// name, Handle the displayName, AuthorID the user or bot actor id.
	// Reply is the "in reply to ..." line, Title and IssueState the
	// issue's. TrackerSource populates these for any issuetracker.Tracker.
	Linear     bool
	AuthorID   string
	Name       string
	Handle     string
	Email      string
	Reply      string
	Title      string
	IssueState string
}

func (c Comment) hasRichIdentity() bool {
	return c.Linear || c.AuthorID != "" || c.Handle != "" || c.Email != ""
}

// Meta is meta.subscribe.
type Meta struct {
	Threads []Thread `json:"threads,omitempty"`
}

// DecodeMeta reads meta.subscribe and returns the whole meta object too,
// for a writer to put the key back into.
func DecodeMeta(meta json.RawMessage) (Meta, map[string]json.RawMessage) {
	m := domain.MetaMap(meta)
	s, _ := domain.DecodeMeta[Meta](meta, MetaKey)
	return s, m
}

// Implicit are the threads a ticket follows without asking: its
// meta.issue reference, its meta.github issue or pr, its meta.linear
// issue, and PRs linked in its comments.
func Implicit(t domain.Ticket, comments []domain.Comment) []Thread {
	var out []Thread
	seen := map[string]bool{}
	add := func(th Thread) {
		k := th.Key()
		if seen[k] {
			return
		}
		seen[k] = true
		out = append(out, th)
	}
	if ref, ok := domain.DecodeMeta[domain.IssueRef](t.Meta, domain.MetaIssue); ok && !ref.IsZero() {
		add(ThreadFromIssueRef(ref))
	}
	if issue := domain.MetaString(t.Meta, "linear", "issue"); linear.KeyPattern.MatchString(issue) {
		add(Thread{Linear: issue})
	}
	if gh, ok := domain.DecodeMeta[struct {
		Repo  string `json:"repo"`
		Issue any    `json:"issue"`
		PR    any    `json:"pr"`
	}](t.Meta, "github"); ok && gh.Repo != "" {
		if n := github.RefNumber(gh.Issue); n > 0 {
			add(Thread{Repo: gh.Repo, Number: n})
		}
		if n := github.RefNumber(gh.PR); n > 0 {
			add(Thread{Repo: gh.Repo, Number: n, PR: true})
		}
	}
	prefixes := []string{GitHubAuthorPrefix, LinearAuthorPrefix}
	for _, th := range out {
		if p := th.AuthorPrefix(); !slices.Contains(prefixes, p) {
			prefixes = append(prefixes, p)
		}
	}
	for _, c := range comments {
		if slices.ContainsFunc(prefixes, func(p string) bool { return strings.HasPrefix(c.Author, p) }) {
			continue // quoted tracker text, not the ticket's own links
		}
		// PR URLs, e.g. the pr-work "PR <url> head <sha>".
		for _, ref := range github.PRRefs(c.Body) {
			add(Thread{Repo: ref.Repo, Number: ref.Number, PR: true})
		}
	}
	return out
}

// Follower is a ticket and the threads it follows.
type Follower struct {
	T       domain.Ticket
	Threads []Thread
	Changed bool // Threads gained an entry not yet saved
}

// Of returns the thread k and its read position, the newest seen among
// followers.
func Of(fs []*Follower, k string) (Thread, time.Time) {
	var th Thread
	found := false
	for _, f := range fs {
		for _, x := range f.Threads {
			if x.Key() != k {
				continue
			}
			if !found || x.Seen.After(th.Seen) {
				found = true
				pr := th.PR || x.PR
				th = x
				th.PR = pr
			}
			th.PR = th.PR || x.PR
		}
	}
	return th, th.Seen
}

// Owner picks the follower that gets a thread's news: the one being
// worked, else an open one, else the most recently closed.
func Owner(fs []*Follower) *Follower {
	rank := func(t domain.Ticket) int {
		switch t.Status {
		case domain.StatusInProgress:
			return 0
		case domain.StatusOpen:
			return 1
		}
		return 2
	}
	best := slices.Clone(fs)
	sort.SliceStable(best, func(i, j int) bool {
		a, b := best[i].T, best[j].T
		if rank(a) != rank(b) {
			return rank(a) < rank(b)
		}
		if a.Status == domain.StatusClosed {
			return a.ClosedAt.After(b.ClosedAt)
		}
		return a.CreatedAt.After(b.CreatedAt)
	})
	return best[0]
}
