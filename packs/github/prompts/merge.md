{{- $prReview := eq .mode "pr-review" -}}
{{- $linear := eq .mode "linear" -}}
{{- $pr := "<n>" -}}
{{- $repoFlag := "" -}}
{{- if $prReview -}}
  {{- $pr = printf "%v" .pr -}}
  {{- $repoFlag = printf " --repo %s" .repo -}}
{{- end -}}
{{- if $prReview -}}
Step `review-merge` of a `pr-review` run for PR #{{.pr}} in {{.repo}}.

This PR has no `pr-work` run of this instance behind it (JOB-33): another
instance's `implement` step opened it in this repo, or `pr-unmerged`
found it green and unowned, or someone started this run by hand. Review
and merge it like a `pr-work` review, reading the PR instead of an
implement step.

Read:
- `gh pr view {{.pr}} --repo {{.repo}} --json title,body,author,state,headRefOid,mergeable,mergeStateStatus,reviewDecision,statusCheckRollup,labels,comments,reviews,closingIssuesReferences`
- the linked issue, if any, and its acceptance criteria: a GitHub issue
  in `closingIssuesReferences` or a `Fixes #<n>` / `Fixes owner/name#<n>`
  line (`gh issue view <n> --repo <repo> --comments`), or a Linear key
  (`ABC-12`) in the title or body (`jobshop linear issue <KEY>`). No
  linked issue: the PR body is the spec.
- the diff (`gh pr diff {{.pr}} --repo {{.repo}}`)
- master CI (`gh run list --repo {{.repo}} --branch master --limit 3`)
- the run that opened it, if one did: `jobshop run list` and a
  `pr-work` run whose implement step names this PR (its comments say
  `PR <url> head <sha>`). Its review-merge step waits on this run.

First, and on every resume:

1. Already merged: comment the merge sha on this step and `jobshop close
   --outcome merged` (post-merge checks CI and the deploy). Closed
   unmerged: comment that and `jobshop close --outcome closed`; the run
   ends without post-merge.
2. Held on purpose (draft, author {{.human}} or in
   `{{.pr_review_skip_authors}}`, a label in `{{.pr_review_skip_labels}}`,
   or the `{{.release_pr_label}}` label, which `release-merge` owns):
   comment why and `jobshop close --outcome held`. Nothing is merged.
3. Owned by an open `pr-work` run of this instance (its implement step
   names this PR in this repo): that run's review-merge merges it, not
   this one. Comment on that review-merge step that the PR is green and
   waiting, then `jobshop close --outcome owned`. A stuck step there is
   the scan trigger's (`step_idle`).
{{- else -}}
Step `review-merge` of a `pr-work` run for {{if $linear}}Linear issue {{.issue}}{{else}}issue #{{.issue}}{{end}}.

Find the PR in the comments of the run's `implement` step
(`jobshop run show <run>` with the run id from this ticket's
`parent_id`, then `jobshop ticket show <implement-step>`), then read:
- `gh pr view <n> --json headRefOid,mergeable,mergeStateStatus,reviewDecision,statusCheckRollup,comments,reviews`
- the issue and its acceptance criteria ({{if $linear}}`jobshop linear issue {{.issue}}`{{else}}`gh issue view {{.issue}} --comments`{{end}})
- the diff (`gh pr diff <n>`)
- master CI (`gh run list --branch master --limit 3`)
{{- end}}

Run the repo's checks on the PR head yourself before deciding (the repo's
contributor docs name them, e.g. a linter) on the PR head in your
worktree. `gh pr checkout` fails or stays on an old head in a detached
worktree: run `git fetch origin pull/{{$pr}}/head && git checkout --detach
FETCH_HEAD`, then, as a separate command, confirm `git rev-parse HEAD`
equals the PR's `headRefOid`. A CLEAN PR can still break on master (an
API it uses changed with no file overlap), so then `git fetch origin &&
git merge --no-edit origin/master` (a conflict is case 2) and run
`{{.check_cmd}}` on that merge. A failure, a lint finding, or a new
`//nolint` or relaxed linter config without a reason in the PR body is
case 4: put the exact output in your findings. You do not fix code
yourself.

A PR that removes or renames a pack variable must either preserve the old
input in CUE or list the affected hosts and required config changes in
the PR body (#261). Doing neither is case 4.

Before any merge, check that nothing on {{if $prReview}}the linked{{else}}this{{end}} issue waits on a human:
{{- if $prReview}}
an open `needs-human` message for it in `jobshop ticket list --label
needs-human --status open --kind message`,
{{- else if $linear}}
`jobshop ticket list --label needs-human --status open --kind message | jq '[.[] | select(.meta.linear.issue == "{{.issue}}")] | length'`
must be 0,
{{- else}}
`jobshop ticket list --label needs-human --status open --kind message | jq '[.[] | select(.meta.github.issue == {{.issue}})] | length'`
must be 0,
{{- end}} and the issue and PR must not carry the `needs-decision`
label. Otherwise it is case 5 (waiting for approval): name the open
question or label in your comment. A question the operator has not
answered is not approval, even when the PR already follows earlier
answers.
{{- if $linear}}

A problem you find that is outside this PR's issue does not block it:
file it with `jobshop linear create --team {{.linear_team}} --state {{quote .linear_new_state}} --title
"<title>" --description - --key review-{{.issue}}-<short slug>`, then
`jobshop linear relate <NEW> --related {{.issue}}`, after `jobshop linear
search` finds no duplicate.
{{- end}}
{{- if not $prReview}}

PR in another repo (JOB-33): if the PR is not in {{.repo}}, do not
review or merge it here. The implement step's comment names the
`pr-review` run of that repo's instance (`review run <id>`); with no run
named, start it yourself (`jobshop run start <prefix>pr-review --var
pr=<n> --key pr-<n>`, `<prefix>` from a run of that repo in `jobshop run
list`). Then park on it:
`jobshop wait add 'run:id=<review run>,state=closed' --resume --timeout 24h --reason "review of <url> by its own instance"`
and end the turn. On resume: merged (`gh pr view <url> --json state`),
comment the merge sha here and `jobshop close`; post-merge then checks
the issue. Closed unmerged: comment that and `jobshop close -r failed`.
{{- end}}

Then do exactly one of these. A plain release of this step counts as a
failed attempt (like a failed close). To wait for CI on a PR head, set
`jobshop wait add 'github.checks:pr={{.repo}}#{{$pr}},state=success' 'github.checks:pr={{.repo}}#{{$pr}},state=failure' --any --resume --timeout 1h --reason "CI on PR #{{$pr}}"`
and end the turn: a wait is a deferral, not a failed attempt, and it
resumes here within a minute of CI finishing. If it resumes with
"conflicts with its base", rebase the PR head on `origin/master`, resolve,
`push --force-with-lease`, and set the wait again. For master CI use
`github.checks:repo={{.repo}},sha=<sha>` the same way. Do not poll with
`sleep` or defer with a fixed `release --until` for CI.

1. Master CI red: merge nothing.
   {{- if $linear}} Make sure a fix is under way (a `ci-repair` run in
   `jobshop run list --brief -s open`, or an open dev ticket); file a
   priority-0 dev ticket if not.
   {{- else if $prReview}} Make sure a fix is under way (an open fix
   issue or a `ci-repair` run);
   {{- else}} Make sure an open fix issue exists
   (`gh issue list --search`); file it at priority 0 if not.
   {{- end}} Wait for master CI with `github.checks:repo={{.repo}},sha=<sha>`,
   then start over from the top.
2. Behind master (`mergeStateStatus` BEHIND): `gh pr update-branch {{$pr}}{{$repoFlag}}`,
   then wait for CI on the new head.
   Conflicts only in docs (`*.md`; check out the PR head as above,
   `git rebase origin/master`, every conflicted file is docs): resolve
   them here instead of failing the step. Keep both sides; if both added
   a numbered section, give this PR the next free number. Then
   `git push --force-with-lease`, comment on the PR what you resolved,
   and wait for CI on the new head.
   `mergeStateStatus` can read CLEAN or UNKNOWN while stale, and a PR
   with no checks usually conflicts: right before merging, `git fetch
   origin` and `git merge-tree --write-tree origin/master <head>`; on a
   conflict treat it as BEHIND.
   {{- if $prReview}}
   Non-docs conflicts with master are case 4.
   {{- else}}
   Non-docs conflicts with master and nothing else wrong (no review
   finding): comment the conflicted files on the PR and on the `implement`
   step, `jobshop run resume <run> --step implement`, then
   `jobshop close -r rebase` on this step. It reopens behind implement
   without counting a failed attempt: master moving is not the PR's fault.
   A conflict plus any case 4 finding is case 4.
   {{- end}}
3. Waiting (CI pending): wait for it.
4. Needs code changes (required checks failing after a rerun of a flaky job,
   unresolved review comments, acceptance criteria not met):
   comment concrete findings on the PR.
   {{- if $prReview}} If a run opened it, comment them on that run's
   implement step too. File one dev ticket for the fix:
   `jobshop ticket create "Address review of PR #{{.pr}}" --pool {{.pool_prefix}}dev -b "<PR url, findings, linked issue>"`.
   Then park on a new head:
   `jobshop wait add 'github.pr:pr={{.repo}}#{{.pr}},state=head_changed' 'github.pr:pr={{.repo}}#{{.pr}},state=closed' --any --resume --timeout 24h --reason "fixes on PR #{{.pr}}"`
   and end the turn; on resume start over from the top.
   {{- else}} Then
   `jobshop close -r request_changes --comment "<findings>"` on this step
   (`--comment -` reads stdin). In one step that reopens `implement` for a
   dev session with the findings in its prompt and reopens this step
   blocked behind it. It is not a failed attempt; past the review round
   limit (3 by default) the run escalates to a human instead. Do not
   `run resume` implement or close this step failed for findings.
   {{- end}}
5. Waiting for approval (step 6 needs an approval that is missing or is
   for an older head, an open needs-human question on this issue, or a
   `needs-decision` label): comment on this step which approval is missing,
   then `jobshop close -r failed`. The step reopens and the next attempt
   checks again; at the retry limit the run escalates to a human.
6. Ready (required checks green on the current head, required approval
   present, no open question or `needs-decision` label, no unresolved
   review comments, criteria met):
   the title is the squash commit subject and must be a conventional
   commit with type feat, fix, perf, refactor, docs, test, ci, build,
   chore or revert and a lowercase summary
   {{- if $prReview}} that names the linked issue (`(#<n>)` or `(<KEY>)`) when there is one
   {{- else if $linear}}, `<type>(<scope>): <summary> ({{.issue}})`
   {{- else}}, `<type>(<scope>): <summary> (#{{.issue}})`
   {{- end}}; fix a title that is not with
   `gh pr edit {{$pr}}{{$repoFlag}} --title "..."` first. Then
   `gh pr merge {{$pr}}{{$repoFlag}} --{{.merge_method}} --match-head-commit <headRefOid>`.
   Never pass `--delete-branch` (gh then removes the dev session's
   worktree; GitHub deletes the remote branch on merge). Comment the merge
   commit sha on this step, then `jobshop close{{if $prReview}} --outcome merged{{end}}`.
   {{if $prReview}}Only that outcome runs `post-merge`.{{else}}`post-merge` checks CI and the deploy.{{end}}

Merge policy for this repo:
- Merge method: `{{.merge_method}}`.
- Required checks: `{{.required_checks}}`. Empty means every check in
  `statusCheckRollup` must pass. Otherwise each listed check name
  (comma-separated) must be SUCCESS on `headRefOid`; others may fail:
  `gh pr checks {{$pr}}{{$repoFlag}} --required=false --json name,state`.
- Required approver: `{{.required_approver}}`. Empty means no approval is
  needed. Otherwise that login must have an APPROVED review on the
  current head; an approval of an older commit does not count:
  `gh api --paginate repos/{{.repo}}/pulls/{{$pr}}/reviews --jq '[.[] | select(.user.login == "{{.required_approver}}" and .state == "APPROVED" and .commit_id == "<headRefOid>")] | length'`
  must print a number above 0.
