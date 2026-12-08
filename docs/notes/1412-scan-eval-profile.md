# Scan evaluation profile on a database copy (#1412)

2026-12-08. Follow-up to `1404-scan-detect-reads.md`.

## Harness

`TestScanEvalProfile` (`pkg/orchestration/control/scaneval_profile_internal_test.go`)
extends the `JOBSHOP_SCAN_DB` harness of `1360-scan-timing-harness.md`. It
wraps the store with one that counts `List`, `Get` and `Thread` calls by
query shape (rows returned, time), then runs each scan trigger of a config
through `Engine.Info` (the read half of a tick: it starts no run) N times.
It prints p50, p95 and max per trigger, then each store signal alone with
its reads, averaged per tick.

```
cp --reflink=always ~/.local/state/jobshop/jobshop.db{,-wal} /tmp/scan/
cp ~/.local/state/jobshop/jobshop.yaml /tmp/scan/
JOBSHOP_SCAN_DB=/tmp/scan/jobshop.db \
JOBSHOP_SCAN_SESSIONS=~/.local/state/jobshop/sessions \
JOBSHOP_SCAN_CONFIG=/tmp/scan/jobshop.yaml \
  go test ./pkg/orchestration/control -run 'TestScanEvalProfile$' -v -count=1
```

- `JOBSHOP_SCAN_CONFIG` is a copy of `jobshop.yaml`; the harness copies it
  into a temp root, so the live root is not touched.
- `JOBSHOP_SCAN_TICKS` (default 20) is the number of evaluations;
  `JOBSHOP_SCAN_AFTER=0s` replaces every signal's `after:`, so a quiet copy
  still yields findings and the per-finding reads show.
- Only the store-only signals run (ready_unclaimed, pool_quarantined,
  step_idle, session_silent, needs_human, blocked). The check, script,
  Linear and ingest signals are skipped and named in the output: they call
  out, which a copy must not do.
- Same pitfalls as 1360: a fresh copy per measurement, and report the load.
- `TestScanEvalProfileFixture` runs it on a generated store so it stays
  working.

## Measured

Copy of the live `jobshop.db` (1.5 GB) at 2026-12-08, config of the live
controller (selfdev pack, two scan triggers: `scan` for `triage`,
`acphost-scan` for `acphost-triage`). Load 19-23 on 6 cores, so the times
are noisy; read them as ratios. The copy was quiet: 1 running run, 6 open
sessions, 0 open needs-human tickets, 106 `triage` runs and 33
`acphost-triage` runs, nearly all closed.

Per tick (one `Info` of the trigger, store signals only), p50 / p95:

| | before | after |
|---|---|---|
| `scan` | 11.0 / 13.1 ms | 3.4-4.5 / 3.9-4.8 ms |
| `acphost-scan` | 6.8 / 9.6 ms | 3.4 / 4.1 ms |

What cost, from the per-shape reads of `scan` (before):

| read | rows | time |
|---|---|---|
| runs of the workflow, all statuses (`workflowTickets`) | 106 | 3.1 ms |
| runs with `meta.trigger.name` (`evalScan`, to count open runs) | 115 | 2.0 ms |
| runs `state=running` (step_idle) | 1 | 1.7 ms |
| runs `state=needs_human` (needs_human) | 0 | 1.6 ms |
| 6 in-progress lists by session holder (session_silent) | 6 | 0.9 ms |
| the rest (needs-human list, ready, blocked, children, sessions) | | ~1.5 ms |

- `LastActivity`: one history and one comments `Thread` per candidate, 0.1
  ms a ticket. With two findings forced by `after: 0s` the two together
  were 0.3 ms a tick. Not worth changing.
- Per finding in `evalScan`: two run lists (key, finding id), 0.15 ms each.
  Two findings cost 0.6 ms. Not worth changing.
- Findings that fire are rare, so none of these grow with findings. The
  first two reads grow with the history of the trigger's runs, and the
  `state=` lists with the number of runs.

## Changed

- `evalScan` counted open runs by listing every run the trigger ever
  started. It lists the open ones (`Statuses` open and in progress).
- `workflowTickets` listed every run of the workflow. It lists the open
  ones. An open escalation of a closed run is still the workflow's: its run
  is read by id (`Get`, once per run per evaluation) when the open list does
  not have it. Behavior change: the ids of the workflow's closed runs are no
  longer in the own set. None of the signals returns a closed run as a
  subject (needs_human skips closed runs, the others report steps, sessions
  and open tickets).
- sqlite `List`: a run list with `State` adds a literal `kind = 'run'`.
  `tickets_run_state` is a partial index on runs; a bound `kind IN (?)`
  does not prove it applies, so SQLite walked every run and sorted them
  (1.7 ms for one row, 1.6 ms for none). Now 0.25 ms and 0.15 ms
  (`TestRunStatePlan`). Every caller of a run list by state gains,
  not only the scan. Postgres was not measured.

## Not changed, and why

- Sharing open-run reads between triggers in one tick. After the changes
  the lists two triggers read twice (running runs, needs_human runs,
  needs-human tickets, ready tickets, blocked, open sessions) are about 1.5
  ms of a ~8 ms tick per pair of triggers, on a 30 s tick. A share would
  make the second trigger read the store as it was before the first fired a
  finding, which #1404 chose not to do. Revisit if the number of scan
  triggers grows.
- The two run lists per finding, and `LastActivity`: see above, under 1 ms.
- Left as a lead: `session_silent` lists the in-progress ticket of each
  open session separately (6 lists, 0.9-1.2 ms, now the largest read). One
  list of in-progress tickets grouped by holder would replace them; it grows
  with open sessions.
