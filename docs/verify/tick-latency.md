# Tick latency (JOB-191)

How to read how long a supervisor tick takes, and what a quiet one costs.

1. **Whole tick.** `GET /api/system` (Desk) or `system.status` returns
   `tick_seconds` (the last pass), `p95_seconds` and `samples` (the last 60
   passes), and `steps`: seconds per tick step for the last pass. The same
   step times are the histogram `jobshop.tick.step.duration{step}`, and each
   step is a span `tick <step>` under `supervisor tick`.
2. **Which step.** Sort `steps`. A quiet instance should have `run_triggers`,
   `supervise` and `sweep_attention_chats` each in the low tens of ms. Over
   100ms: open the `tick <step>` span in the trace and look at its `store`
   children (`store.SlowCall` spans, 50ms or more).
3. **A quiet tick.** Nothing ready, no pending edits due. Expect
   `tick_seconds` under 0.1s on SQLite and Postgres alike (jobcity: 0.13s,
   selfdev before JOB-191: 0.7s to 1.9s). Before JOB-191 on selfdev,
   `run_triggers` p50 was 614ms (`trigger evaluate` 317ms) and `supervise`
   127ms.
4. **Statistics.** On SQLite, `select count(*) from sqlite_stat1` on a copy
   of the database is non-zero. `maintain_store` (a housekeeping step since
   JOB-197, `jobshop_housekeeping_duration_seconds{step="maintain_store"}`)
   is what refreshes
   it every 6h and is a few microseconds when idle.
5. **Planner check.** On a copy of the database, `EXPLAIN QUERY PLAN` of the
   claim query for `hook_invocations` with one state names
   `records_state_created`, not `records_created`; `LastFire` for a trigger
   name that never fired names `ri_hook_invocations_trigger`.
6. **A slow tick that is not these.** A tick where every store call, even a
   4ms reader-pool list, takes about 90ms or a multiple is a different
   problem (JOB-191, not explained): read its `slow tick` record as in
   `slow-tick.md`, and
   `/proc/pressure/cpu`, before changing anything.
7. **A single write holding the writer (#1489, 2026-12-16).** On
   2026-12-16T07:11Z one `Put[hook_calls]` held the SQLite writer 1.25s
   (tick 1.29s, `db_written=true`, `wal_bytes=5570272`, no CPU, IO, memory or
   GC pressure). The `Put` does nothing but one single-row `INSERT` (`hook_calls`
   has no search fields); its JSON encoding and artifact file are done before
   the store call, so there was no work to move out of the transaction.
   The WAL (5.3 MiB) was past SQLite's automatic checkpoint size (1000 pages),
   so the best explanation is the checkpoint SQLite runs inside the `COMMIT`
   that crosses it (page copy into the database file plus an fsync), on the
   writer's only connection. That was inferred, not measured, so the writer
   log now records, per call, the `COMMIT` time and whether the database file
   changed in it. A `slow tick` record then has the `wal_checkpoint` hint,
   `jobshop.tick.checkpoints` and `jobshop.tick.checkpoint_commit_seconds`,
   and `longest_hold_commit_seconds` / `longest_hold_checkpoint` on the longest
   hold. Nothing else changed: the journal content is the same. If records show
   the hold is the checkpoint, the fix is to run it off the writer connection
   (disable `wal_autocheckpoint` there and `PRAGMA wal_checkpoint(PASSIVE)`
   from a reader connection).
