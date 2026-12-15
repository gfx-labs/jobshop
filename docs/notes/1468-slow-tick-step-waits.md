# Slow tick log: writer waits per tick step (#1468)

2026-12-15. Logging only: no write or locking behaviour changed.

[1465](1465-slow-tick-hooks.md) could not say what held `sweep_runs` for
1.46s: `slowest_call` names one call, the slowest of the slowest step. The
`slow tick` WARN record (and the tick span) now also has `step_waits`.

## `step_waits`

A JSON array, one element per tick step that had calls queue on the single
SQLite writer, steps with the most total wait first:

```json
[{"step":"sweep_runs","calls":3,"wait_seconds":1.46,"waits":[
  {"call":"sweep_runs/Update","wait_seconds":1.3,
   "blocked_by":"Put[hook_invocations]","blocked_by_hold_seconds":0.86}]}]
```

- `step`: the tick step prefix of the calls (`supervise`, `sweep_runs`).
  `(none)` is a call made outside a tick step: hook worker, script step,
  sync handler. That is what the 1465 `Put[hook_*]` holders were.
- `calls`, `wait_seconds` (step level): how many calls of the step waited
  at least 10ms during the tick, and their total wait.
- `waits`: those calls, longest first, at most 5 per step, at most 8 steps
  per tick (about 4 KB). `call` is `step/op[collection]` as in
  `slowest_call`.
- `blocked_by`: what held the writer when the call began to queue, or the
  last holder to release when none did. `blocked_by_hold_seconds` is how
  long that holder kept the writer: the one of that label holding it when
  the call began to queue, else the last one to finish before. 0 means the
  holder is not in the writer log (it held under 10ms and waited under
  10ms, or it was dropped from the 256 kept calls).

## Reading it with 1465

The per-step `wait_seconds` shows whether the slowest step waited on the
writer at all, or was slow for another reason (a step with no entry did
not queue). If `sweep_runs` has a wait whose `blocked_by` is a `(none)`
call such as `Put[hook_invocations]`, the hook writers held it, and
`blocked_by_hold_seconds` says if it was one long hold or a chain of
short ones (compare `longest_hold_*` and `writer_holders`). Many entries
blocked by each other in one step point at that step's own writes.

Existing keys (`slowest_call*`, `longest_hold_*`, `writer_holders`) are
unchanged. Test: `TestTickProbeStepWaits`.
