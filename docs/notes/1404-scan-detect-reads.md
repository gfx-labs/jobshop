# Scan detection shares its reads (#1404)

2026-12-08

One `Detect` (one evaluation of a scan trigger) used to read the same
things per signal: `workflowTickets` listed the trigger's workflow runs and
the children of each open one, and `step_idle` then listed every running
run and the children of each again; the own-workflow filter listed all
`needs-human` tickets (every status, capped at 500) and `needs_human` listed
the open ones again, as two lists.

Now `Detect` makes a `scanReads` that memoizes the children of a run and
one list of open and in-progress `needs-human` tickets, and passes it to
`workflowTickets`, `signalSteps` and `signalNeedsHuman`. Nothing is kept
across evaluations, so a trigger still sees the store as it is when it runs.

Counted with `TestDetectSharesReads` (6 own runs and 4 other runs, 2 steps
each, 3 needs-human tickets, signals `step_idle` and `needs_human`), List
calls in one `Detect`:

| | run lists | step lists | needs-human lists |
|---|---|---|---|
| before | 3 | 16 | 3 |
| after | 3 | 10 | 1 |

(before is from reading the code: the 6 own runs were read by both passes.)

Behavior change: the own-workflow filter no longer lists closed
escalations. A closed ticket is never a finding subject of the store
signals, and the old list cut off at 500 tickets of all statuses.

Not done: a profile on a database of ~100k tickets (needs a real copy; the
`JOBSHOP_SCAN_DB` harness could count calls the same way), sharing between
triggers in one tick, the per-finding run lists in `evalScan`
(`findingHeld`, `subjectHeld`) and `LastActivity` history/comment reads per
candidate ticket. Those stay as filed on #1404.
