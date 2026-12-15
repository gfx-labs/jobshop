# Slow ticks that queue on hook_* writes (#1465)

2026-12-15. Measurement only: no behaviour changed.

## The three lines

`journalctl --user -u jobshop`, 2026-12-14 12:00 to 2026-12-15 16:47 UTC.
One controller process (pid 2126983) served all of it: the only
`controller serving` is 04:08:34, and its `first ticks` were 0.067s and
0.026s. None of the three follows a restart.

| time (UTC) | seconds | slowest step | slowest call (wait, blocked by) | writer holders (s) | hints |
|---|---|---|---|---|---|
| 08:29:05 | 1.015 | `run_triggers` 0.99 | `run_triggers/Put[hook_invocations]` (0.958, `Expire`) | `Expire` 0.964, `Put[hook_invocations]` 0.038 | writer_queue |
| 16:11:06 | 1.656 | `supervise` 1.39 | `supervise/Update` (1.369, `Put[hook_calls]`) | `Put[hook_invocations]` 1.137 (longest single hold 0.863), `Put[hook_calls]` 0.279, `Put[hook_attempts]` 0.064, `Claim[hook_invocations]` 0.063 | cpu, memory, db_file_written, writer_queue |
| 16:44:06 | 1.897 | `sweep_runs` 1.46 | `Put[hook_invocations]` (0.322, `Put[hook_attempts]`) | `Put[hook_calls]` 0.235 (longest single hold 0.089), `Put[hook_invocations]` 0.213, `Put[hook_attempts]` 0.045, `supervise/Update` 0.008 | cpu_pressure, writer_queue |

Pool writer waits per tick: 10 waits / 2.93s, 21 / 9.32s, 19 / 2.04s.
No stalls, no throttling, GC pauses under 6ms in all three.

## What the code does

The issue guessed that `sweep_runs` writes hook rows one transaction each.
It does not. `sweepRuns` lists running runs and calls `reconcileRun`
(`gateSteps`, `escalateFailedSteps`, `completeRun`): ticket writes, no hook
rows. Hook rows are written by other goroutines:

- the hook worker (`hooks.Worker`, kicked by the tick and by events):
  `Engine.Put` (already reads first on the reader pool, #1288), `Claim`,
  `executeHook`, `saveHook`;
- script steps (`Engine.StepAttempt`) and sync handlers (`Engine.Sync`):
  an invocation row, one `hook_calls` row per capability call written
  before the call starts and again after it, and a `hook_attempts` row.

Calls made inside a tick step carry its name as a prefix (`run_triggers/`,
`supervise/`). The 16:44 `Put[hook_invocations]` has none, so it ran on a
background goroutine, not in `sweep_runs`. The tick's own writes queued
behind these on the one writer connection.

## Why nothing was changed

- The hook writes are not repeats of unchanged rows: each is a state change
  of a callback or a step attempt. The "started" row of a call must be
  durable before the external call runs (restart reconciliation depends on
  it), so those writes cannot be merged into one transaction per sweep.
- A single hold of 0.09 to 0.86s for one small row is not a statement
  cost. At 16:11 the file was also written (a checkpoint) under memory
  pressure; at 08:29 `Expire` held the writer 0.96s. Which hold was long
  and why was not measured: the log gives only the top holders per tick,
  and the three ticks differ.
- There is no sweep_runs-side breakdown. `slowest_call` is the call with the
  longest wait in the tick, from any goroutine, so it does not say what held
  `sweep_runs` for 1.46s. Its own writes (ticket updates) may be what waited.

## Not done / next

- Three ticks in 28 hours, 1.0 to 1.9s, under 2s: no fix without a cause.
- To name the cause the next slow tick needs the per-step list of calls that
  waited on the writer (step prefix, wait, holder), not only the slowest one.
  Not added here; file it if the lines keep coming.
