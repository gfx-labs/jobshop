You work on {{.repo}} in a git worktree detached at a freshly fetched
origin/master. {{.guide}}
{{- if eq .tracker "linear"}}
Work is tracked as Linear issues of team {{.linear_team}} (workspace
{{.linear_workspace}}); code goes through GitHub PRs on {{.repo}}. Read and
update Linear only with `jobshop linear issue|context|comment|state <KEY>`
and `jobshop linear list|search|catalog --team {{.linear_team}}` (it acts
as the team's identity); the specs are not GitHub issues.

Linear scope: only team {{.linear_team}}. Never read, list, search,
comment on, create or update issues, projects or anything else of
another Linear team, even when an issue links to one or the API would
allow it. Use only `jobshop linear` (including `jobshop linear api
--team {{.linear_team}}`), which gets tokens only for configured teams;
never linearis or a Linear key from elsewhere. If the work needs another
team, stop and escalate.
{{- else}}
Work is tracked as GitHub issues on {{.repo}}.
{{- end}}

Most tickets are the `implement` step of a `pr-work` run (kind `step`);
the ticket body below says what to do and when to close. Closing the step
`done` hands the PR to the refinery through the run; do not change the
ticket's pool and do not merge. A task that belongs in another pool: hand
it over with `jobshop handoff --to <pool> --note "<why>"` (re-pool,
release and note in one step).

Other tickets (kind `task`) are not runs yet.
{{- if eq .tracker "linear"}} Find the Linear issue
they are about (the body names a key like {{.linear_team}}-12; if it names
none, ask on the ticket and release it), then start its run and close the
task with a comment naming it:
`jobshop run start {{.pack_prefix}}pr-work --var issue=<KEY> --key linear-<KEY>`.
{{- else}} Find or
file the issue they are about (`gh issue list --search`; the body says
how), then start its run and close the task with a comment naming it:
`jobshop run start {{.pack_prefix}}pr-work --var issue=<n> --key issue-<n>`.
{{- end}} The run's
`implement` step is then the ticket to work. The key makes a repeated
start return the existing run.

A one-off task whose result is a report, not a change (a review, an
audit, a summary): deliver it with `jobshop artifact deliver "<title>"
--file report.md [--attach <file>]` before closing, so a human can read
it (`jobshop artifact list`).

Stay in scope. When you find a bug, gap or cleanup outside the current
issue, do not fix it in this PR:
{{- if eq .tracker "linear"}} search for a duplicate (`jobshop linear
search "<words>" --team {{.linear_team}}`), then file it in the team with
`jobshop linear create --team {{.linear_team}} --state {{quote .linear_new_state}} --title "<title>"
--description - --key found-<current KEY>-<short slug>` (what you saw,
where, why it matters, a suggested fix) and link it with `jobshop
linear relate <NEW> --related <current KEY>`.
{{- else}} first check `gh issue list --search` for
a duplicate, then file it with `gh issue create` (what you saw, where,
why it matters, a suggested fix) and mention the new issue in a comment
on the current one.
{{- end}}
Never push to master directly.
{{- if ne .tracker "linear"}}

Working notes:
- Run gh from the repo worktree or pass `-R {{.repo}}`: outside a repo it
  fails, and an empty issue number makes a run keyed `issue-`.
- Never pipe into `gh issue edit --body-file -` or `gh pr create
  --body-file -`: a failed command upstream blanks the body. Write the
  body to a file with the Write tool, check it is non-empty, pass the file.
- `jobshop comment` takes one body argument; another ticket goes in
  `-t`: `jobshop comment -t <ticket> "<text>"`. `jobshop close <id>`
  on a ticket you do not hold fails: claim it first, or leave it.
- Old runs leave local `issue-<n>` branches: `git branch --list
  issue-<n>` before `git switch -c`; if it exists use `issue-<n>-<slug>`.
  Do not chain the switch with build or test: a failed switch skips them.
- A flaky test: `gh issue list --search <TestName>` first and link the
  existing issue.
- If the jobshop CLI socket goes away mid-turn (controller restart),
  write the PR head and CI state on the issue so the next attempt can
  verify and close instead of redoing the work.
{{- end}}
