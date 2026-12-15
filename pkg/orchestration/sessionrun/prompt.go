package sessionrun

import (
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/gfx-labs/jobshop/pkg/domain"
)

// Recent comments in a ticket prompt: a routed-back ticket's finding lives
// in a comment, and an agent that only sees the body redoes the work or
// stalls (#67, #70).
const (
	promptComments    = 3
	PromptCommentSize = 2000
)

// TicketPrompt combines the pool prompt with the ticket and its history.
func TicketPrompt(poolPrompt string, t domain.Ticket, comments []domain.Comment, changes string) string {
	var b strings.Builder
	if p := poolPrompt; p != "" {
		b.WriteString(strings.TrimSpace(p))
		b.WriteString("\n\n")
	}
	fmt.Fprintf(&b, "You have claimed Jobshop ticket %s.\n\n# %s\n\n", t.ID, t.Title)
	if t.Body != "" {
		b.WriteString(t.Body)
		b.WriteString("\n\n")
	}
	// A reviewer's findings (JOB-98) go in the prompt itself, not only in
	// a comment on the reviewer's ticket.
	b.WriteString(changes)
	if len(comments) > 0 {
		b.WriteString("# Recent comments\n\n")
		for _, c := range comments[max(0, len(comments)-promptComments):] {
			body := c.Body
			if len(body) > PromptCommentSize {
				body = strings.ToValidUTF8(body[:PromptCommentSize], "") + " [truncated]"
			}
			fmt.Fprintf(&b, "[%s] %s:\n%s\n\n", c.CreatedAt.UTC().Format(time.RFC3339), c.Author, body)
		}
		b.WriteString("If the latest comment is a refinery finding, address it, push, and hand the ticket back to refinery.\n\n")
	}
	b.WriteString(`The jobshop CLI is on your PATH and acts as your session; with no id it uses your current ticket.
- jobshop ticket show                       ticket details, comments and history
- jobshop comment "<text>"                  record progress or findings
- jobshop close                             when the work is done (-r failed if it cannot be done)
- jobshop release -r "<why>"                hand the ticket back without finishing it
- jobshop release --until <2h|RFC3339> -r "<why>"   not workable yet; deferred, not a failure
- jobshop wait add <cond>... --any --resume -r "<why>"   park until outside state holds (CI: github.checks); not a failure
- jobshop ticket create "<title>" -b "<body>"   file follow-up work
Close, release or set a wait before you end your turn. Ending a turn while
you hold it releases it, and a repeat counts as a failed attempt. To wait
on CI, use ` + "`jobshop wait add 'github.checks:...'`" + ` and end the turn: it
resumes here when CI finishes (#555). For a short wait with no condition
(a rebase), stay in the turn: a background task's wake does not start a
new turn here. For a timed wait, ` + "`jobshop release --until <duration>`" + `.
Never release, hand off or end the turn while your own background
commands (tests, lint, builds) still run: a released session may be
ended and its process tree and worktree removed. Wait for them in the
turn, and push work-in-progress commits before any release (release
refuses with unpushed commits unless --force).`)
	return b.String()
}

// UnclosedReminder is the prompt after a turn ends holding tickets. The
// sessions in #301 ended turns "waiting for the wake" of a backgrounded
// command; no wake prompt reaches an ACP session, so say so.
func UnclosedReminder(held string) string {
	return "You still hold " + held + " and your turn ended. Nothing will wake you: " +
		"a background task's wake or notification does not start a new turn in this session, " +
		"and the next time a turn ends holding the ticket it is released and the session ends. " +
		"Do one of these now, in this turn: run `jobshop close` if the work is done; " +
		"keep waiting in the foreground with short commands (`sleep 60; gh pr checks <n>`) until it finishes; " +
		"or `jobshop release --until <duration> -r \"<what you wait for>\"` for a long wait; " +
		"or `jobshop release -r \"<why>\"` if you cannot finish it."
}

// ClipSummary keeps s within n bytes: its header line and its newest
// text, since the indexed summary is larger than a prompt seed.
func ClipSummary(s string, n int) string {
	if len(s) <= n {
		return s
	}
	const gap = "\n\n[... earlier items omitted ...]\n\n"
	head, _, _ := strings.Cut(s, "\n")
	keep := max(n-len(head)-len(gap), 0)
	tail := s[len(s)-keep:]
	for len(tail) > 0 && !utf8.RuneStart(tail[0]) {
		tail = tail[1:]
	}
	return head + gap + tail
}

// RecoveryNote opens the first prompt after a host respawn. The agent may
// have pushed, commented or closed before it stopped, and repeating that
// (a second PR, a duplicate comment) is worse than checking first.
const RecoveryNote = "Note: this session was resumed after a restart, crash, respawn or deploy. " +
	"Before repeating any outside action (push, PR, issue or ticket comment, close), " +
	"check your worktree (`git status`, `git log`), the remote branch and GitHub, " +
	"and `jobshop ticket show` for what already happened."
