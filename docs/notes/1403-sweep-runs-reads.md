# sweep_runs reads each run once (#1403)

2026-12-08

`checkRun` used to call `gateSteps`, `escalateFailedSteps`, `escalateRun`,
`completeRun` and `runBatchEvent`, and each read the run or its steps
again. Idle running runs cost four step lists and three run reads per run
per tick.

Now `checkRunState` reads the run once and the steps once (the last read of
`gateSteps` is reused) and calls `escalateRun` or `completeRun` only when
that snapshot shows work: a needs_human run, an exhausted step, or every
step finished. Both still re-read the run and steps under `runMu` before
writing, so a stale snapshot cannot complete or escalate a run whose step
was reopened since; a missed change is caught by the next event or tick.

`sweepRuns` uses `checkRunState` and skips the per-run batch event and hook
kick: the tick kicks hooks right after `sweep_runs` and runs `sweepBatches`
after it. `checkRun` (called on step events) is unchanged in effect.

Measured with `TestSweepRunsReads` (5 idle runs, 2 steps each, store calls
during one `sweepRuns`):

| | step lists | run/ticket gets | other lists |
|---|---|---|---|
| before | 20 | 15 | 9 |
| after | 5 | 5 | 4 |

Not done: scan evaluation in `run_triggers` (open-run budget, detection,
finding history, hook admission) needs a profile on a database of
representative size; see the follow-up issue linked from #1403. Claim,
lease and restart recovery paths are untouched.
