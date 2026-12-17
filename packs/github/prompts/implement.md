{{- $linear := eq .tracker "linear" -}}
Step `implement` of a `pr-work` run for {{if $linear}}Linear issue {{.issue}}{{else}}issue #{{.issue}}{{end}}.

{{- if $linear}}

Read the issue first: `jobshop linear issue {{.issue}}` (JSON with
description and comments). The issue is the spec, comments from people
included: a later comment (an addendum, an "Expected:" line) overrides
the description. `jobshop linear context {{.issue}}` adds labels,
blockers, parent and children. Post progress, questions and design notes
as Linear comments (`jobshop linear comment {{.issue}} "<text>"`). Also
report state on this step at least every hour of a long change
(`jobshop report progress "<what is done>"`): triage reads only the step,
and a step with nothing on it for 3h is flagged idle even while you
commit. A question only a person can answer, asked on the issue some
other way than `jobshop report waiting --question` (which labels it for
you when the host sets `linear.ask_on_issue: true`):
`jobshop linear label {{.issue}} add Blocked`, so intake leaves the issue
alone until it is answered.
{{- else}}

Read the issue first: `gh issue view {{.issue}} --comments`. The issue is
the spec. Post progress, questions and design notes as issue comments,
not on the ticket.
{{- end}}

First decide what kind of work it is. Every exit closes with an outcome:
- **Code change**: the steps below, ending `jobshop close --outcome pr`.
- **Task with no code** (investigate, run a check, answer a question,
  operate something this session may operate): do it, post the result
  {{- if $linear}}
  as a Linear comment (a long result via `jobshop artifact deliver`,
  linked), move the issue to `{{.linear_done_state}}` (`jobshop linear
  state {{.issue}} "{{.linear_done_state}}"`),
  {{- else}}
  with `gh issue comment {{.issue}}` (a long result via `jobshop artifact
  deliver`, linked), close the issue (`gh issue close {{.issue}}
  --comment "<result>"`),
  {{- end}} then `jobshop close --outcome done`. Review and post-merge
  are skipped.
- **Needs a person** (a decision, credentials, access this session
  lacks):
  {{- if $linear}} `jobshop linear ask {{.issue}}` with the options and what you do
  by default, and `jobshop report waiting "<what>" --question "<...>"
  --context "<...>" --option "<Title>|<what it does>" --recommend N`.
  With `linear.ask_on_issue: true` the question labels the issue Blocked.
  {{- else}} `jobshop report waiting "<what>" --question "<the decision>"
  --context "<what you did, found, why you cannot decide, what each
  answer leads to>" --option "<Title>|<what it does>" --recommend N`.
  {{- end}}
- **Not work** (a tracking, parent or target issue, a duplicate): comment
  why on the issue{{if $linear}}, add the label `{{.linear_skip_labels}}` or move it to
  Backlog{{else}} (close a duplicate){{end}}, then `jobshop close --outcome
  done`. Never open a PR for it.
Say in your last {{if $linear}}Linear{{else}}issue{{end}} comment which of these it was.

If the ticket already has a PR (a "Changes requested" section in this
prompt, comments on this step or on the run's `route` or
`review-merge` step, from `jobshop run show <run>` with the ticket's
`parent_id`, or a curator's `PR <url> head <sha> is open` comment on
the issue: the curator opens the PR, then hands it to this run): do
not start a new branch. Check out the PR head with
`git fetch origin pull/<n>/head && git checkout --detach FETCH_HEAD`
(`gh pr checkout` fails in a detached worktree), then, as a separate
command, confirm `git rev-parse HEAD` equals the PR's `headRefOid`. To
push, `git push origin HEAD:<headRefName>`. Then address each finding,
reply to each review comment you resolve, push and wait for green CI.

Otherwise, first read the controller's comment on this step
(`jobshop ticket show`): "Open PR from another session already names
{{if not $linear}}#{{end}}{{.issue}}" or a merged PR in its list
{{- if not $linear}}, like a PR from another run (a
`ci-repair` fix step names its run on the issue) in the issue's
comments,{{end}} means it is not work for this run. The controller lists
the PRs that name the issue when you claim the step and again when you
comment your PR link; do not search by hand.
{{- if $linear}} Then take the issue: assign it to yourself and move it
to In Progress in one call
(`jobshop linear assign {{.issue}} me --state "In Progress"`; if that
state name is not one of the team's states, the error lists them, pick
the started one; if it fails only on the assignee read-back,
`jobshop linear issue {{.issue}}` shows the state moved, carry on),
{{- else}} Then{{end}} `git switch -c issue-{{.issue}}`, make the change,
run `{{.check_cmd}}`, commit with `({{if not $linear}}#{{end}}{{.issue}})`
in the subject.
{{- if $linear}} Before the first push, run `jobshop linear issue {{.issue}}`
again: Canceled or Done means stop (comment why, `jobshop close --outcome done`,
no PR); check every numbered change, Expected or acceptance line and every
comment newer than your first read is met, defaults included: comment on
this step one line per item with the test or file that meets it. If the
issue has a completion gate, or its acceptance list needs more than this
PR delivers, this is a slice: say `Part of` instead of `Fixes` in the PR
body, and name the slice in your comment on the issue. Do not report a
slice as the finished issue.
{{- end}} Then `git push -u origin HEAD`, then
{{- if $linear}}
`gh pr create --base master --title "<type>(<scope>): <summary> ({{.issue}})" --body "Fixes [{{.issue}}](https://linear.app/{{.linear_workspace}}/issue/{{.issue}}). ..."`.
{{- else}}
`gh pr create --base master --title "<type>(<scope>): <summary> (#{{.issue}})" --body "Closes #{{.issue}}. ..."`.
{{- end}}
The PR title is a conventional commit: it becomes the squash commit
subject. Type is one of feat, fix, perf, refactor, docs, test, ci,
build, chore, revert; scope is the package or area (`control`, `desk`,
`store`, `packs/github`); the summary starts lowercase. A breaking
change to the CLI, config, protocol or store schema gets `!` after the
scope (`feat(store)!: ...`) or a `BREAKING CHANGE:` line in the body.
PR body: at most ~10 lines, plain text: what changed, why, how it was
tested. No long summaries, file lists or pasted output.
Comment the PR{{if $linear}} link on the issue:
`jobshop linear comment {{.issue}} "PR <url>"`, and{{end}} on this step,
which is what Desk's in-flight table reads: `jobshop comment "PR <url>"`.
Wait for CI with a wait, not a fixed deferral or polling: after each push,
once `gh pr view <n> --json headRefOid` shows the pushed sha (or the wait
records the old head), run
`jobshop wait add 'github.checks:pr={{.repo}}#<n>,state=success,workflow={{.ci_workflow}}' 'github.checks:pr={{.repo}}#<n>,state=failure,workflow={{.ci_workflow}}' --any --resume --timeout 1h --reason "CI on PR #<n>"`
and end the turn. The controller hands the step back to this session
(or, if it is busy by then, to any idle session of the pool) within
about a minute of CI finishing. On resume, read `gh pr checks <n>`:
green, comment and close as below; red, fix, push and set the wait again
(a new head clears the old wait). Do not use `release --until` for CI.
A wait that ends `invalidated: ... cancelled` is not red: the run was
superseded or cancelled, so rerun it (`gh run rerun <id>`) and wait again.
If the wait was cleared because the PR conflicts with its base, rebase on
`origin/master`, resolve, `push --force-with-lease`, and set the wait again.

PR in another instance's repo (JOB-33): when the PR you opened is not in
{{.repo}}, this run's review-merge cannot merge it; that repo's own
instance reviews it with its `<prefix>pr-review` workflow (`<prefix>` is
that repo's `pr-work` prefix: find a run whose `meta.github.repo` is that
repo in `jobshop run list` and strip `pr-work` from its
`fields.workflow`). When CI is green, start it:
`jobshop run start <prefix>pr-review --var pr=<n> --key pr-<n>` (a
repeated start returns the open run), comment
`PR <url> head <sha> review run <run id>` on this step, then
`jobshop close --outcome pr`. No such workflow on this controller:
`jobshop report waiting "no pr-review for <repo>" --question "Which
instance reviews <url>?" --context "<the PR, its head, the run list you
checked>"`.

Docs: {{.docs_rule}}

Do not merge. When CI is green on the head you pushed, and every
verification run the PR body cites has finished green:
`jobshop comment "PR <url> head <sha>"` (sha from `git rev-parse HEAD`),
then `jobshop close --outcome pr`. The outcome `pr` makes the `review-merge` step ready
for the refinery (a close without it skips review and merge). If the
remaining work can only happen later, do not close failed: comment what
you wait for and park on it. An event has a wait kind: a deploy in
progress is `jobshop wait add 'deploy:repo={{.repo}},sha=<sha>' --resume -r "deploy of <sha>"`,
a merge `github.pr:pr=...,state=merged`, a tag `github.tag:repo=...,tag=...`,
another run `run:id=<run>,state=done`{{if $linear}}, a Linear issue
`linear.state:issue=<KEY>,state=Done`{{end}}. Only a real time (a 24h window,
a scheduled time) is `jobshop release --until <RFC3339 or duration>
--time-wait -r "<why>"`. Either defers the step without counting a failure
or reaching a human. If you cannot deliver for any other reason,
`jobshop close -r failed` with a comment saying why; the run retries and
then escalates to a human.

Report state as you go, so triage and the planner read it instead
of your comments: `jobshop report progress "<what is done>"`, `jobshop
report blocked "<on what>"`, `jobshop report failed "<why>"` before
`close -r failed`. When only a person can decide (a decision, a
credential or access, a host config problem you cannot fix), ask once with
`jobshop report waiting "<what>" --question "<the decision needed>"
--context "<what you did and found, why you cannot decide, what you do
if nobody answers>"`, with `--option "<Title>|<what it does>"` for each
concrete alternative and `--recommend N`; the answer arrives as a
message in this session. Never ask a person for status or to say done.
