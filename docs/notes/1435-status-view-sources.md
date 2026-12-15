# Status view sources, 2026-12-15

What the existing data can answer for `status.summary` (#1435, built in
#1460). The read model is `pkg/orchestration/status`; the controller reads
in `pkg/orchestration/control/status.go`. Both are read-only: no tracker
call, no new writer, no workflow name in the code.

Access: the `attention` pool grant or the admin socket. The decisions are
attention rows, which span all projects, so the whole summary does.

| Section | Read | Gap |
| --- | --- | --- |
| Targets | none | Unavailable. |
| In flight | `List` runs not closed, `List` steps not closed (one query each) | Desk's `overview` and `desk.work` read steps per run (up to 20); this reads all at once. |
| Blocked | `List` open and in-progress tickets labeled `blocked` | None. `report blocked` adds the label, any other report state or an answer removes it; the same set the `blocked` scan signal reads. |
| Merged | Controller comments on steps and tasks, one `CommentsFor` | Merge time is when the controller saw the merge, not GitHub's `merged_at`. |
| Completed runs | `List` runs closed in the window, fields.state `done` | Not a merge. Listed only when no merge evidence names the run. |
| Decisions | `attention.BuildRows` without the host rows | Per-row choices (`attention.Actions`) are not computed. |

## Targets

A target is a `target` label on a GitHub or Linear issue. Nothing local
keeps tracker labels:

- A run's `meta.github` holds the repo and issue number, `meta.linear` the
  issue key and workspace. Neither holds labels.
- Linear and GitHub labels are read live (`linearsvc` intake, `browse`,
  `github.IssueInfo`) and not stored.
- Approving a decision adds `target` (`attention.TargetLabel`) to the
  tracker issue through the GitHub or Linear API (`control/decision.go`).
  No ticket gets the label.

So the section reports `available: false` with a reason. It is not zero:
there may be targets that this host cannot list. `Build` already takes a
`Targets` source with items and checklist counts, so a later local sync
plugs in without changing the result type. Adding that sync is a new
writer and out of scope.

## Merged PRs

No ticket field records a merge. A run's `fields.state` becomes `done`
when its steps finish, with or without a merge. The only record is the
comment the controller writes when a wait ends (`clearWait`):

    Wait (<reason>) ended: condition met: <owner>/<repo>#<n> merged
    Wait (<reason>) ended: invalidated: <owner>/<repo>#<n> merged

The first is a `github.pr state=merged` wait. The second is a checks or
review wait on a PR that merged meanwhile (`workflow.evalCond`). Both come
from the PR state GitHub returned when the wait was evaluated. The summary
counts distinct `repo#n`, keeps the earliest sighting as its time, and
ignores comments by anyone but `controller`.

Limits:

- A merge nobody waited on (a PR merged by hand, a run with no merge wait)
  leaves no evidence. Its run shows under completed runs.
- The time is the controller's observation, a poll after the merge.
- Only tickets changed in the window are read, so evidence older than the
  window is not seen; a PR first seen inside the window is counted once.
- The comment text is the contract. If `clearWait` changes its wording, the
  `TestStatusSummary` test, which ends a wait through `clearWait`, fails.

The window is rolling: now minus 7 days, inclusive of the exact instant.

## Reads

Six store reads that do not depend on row counts: runs, steps, tasks
changed in the window, their comments, blocked tickets, and the attention
rows (labeled tickets, needs-human runs, timed-out waits). A test counts
store calls for 1 run and for 8 and requires equal counts.
