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
8. **The checkpoint was the hold (#1517, 2026-12-27).** Two `slow tick`
   records (22:14:52Z, 22:47:53Z, server 0.12.9) had `longest_hold_call=Update`,
   `longest_hold_seconds=1.218`, `longest_hold_checkpoint=true`,
   `checkpoint_commit_seconds=1.2127`, `wal_bytes=6439592`, no PSI stalls, and
   five other writers each waited 0.73 to 1.27s behind it. Same shape as item 7,
   so the SQLite store no longer checkpoints on the writer: the writer
   connection has `wal_autocheckpoint=0`, and a commit that leaves the WAL
   over 4 MiB wakes a loop that runs `PRAGMA wal_checkpoint(PASSIVE)` on its
   own connection (`TRUNCATE` once past 64 MiB, which only happens when a
   reader pins the WAL). The `wal_checkpoint` hint now means a checkpoint ran
   on the writer, which should not appear; a commit that overlaps a background
   checkpoint is not marked (item 9 marks it). Check: no `longest_hold_checkpoint=true` in
   `jobshop report incidents` after the deploy.
9. **Slow COMMITs with no checkpoint in them (#1520, 2026-12-28).** After #1517
   (server 0.12.10) three slow ticks: 23:54:00Z 1.09s (`Claim[hook_invocations]`
   held 0.955s, commit 0.954s), 00:54:01Z 1.69s (`run_triggers/Put[hook_invocations]`
   held 1.561s, commit 1.561s), `longest_hold_checkpoint=false`, `psi_io_seconds`
   0.02 to 0.05; the third (00:59:30Z, 1.03s) had 151 reader waits (1.6s) with
   `run_triggers` the slowest step. What the commits waited on was not
   measured. A background checkpoint also fsyncs, so it can slow a commit
   without running in it. The writer log now sets `longest_hold_bg_checkpoint`
   and the hint `bg_checkpoint` when the background checkpoint ran during the
   commit, and the checkpoint loop skips a run while a commit is in flight (the
   commit's own wake-up reruns it; past the 64 MiB hard limit it does not wait).
   Check: slow ticks with `longest_hold_commit_seconds` over 0.5 and
   `bg_checkpoint` mean the overlap is still real; the same without it means
   the cause is elsewhere (disk), so look at `wal_bytes` and the host.
   The reader waits: each trigger listed its own open and newest tickets, so
   `run_triggers` took the reader pool about 3 times per trigger. A tick now
   lists the open tickets of all triggers once and shares the scan triggers'
   run, step and needs-human lists; the newest ticket is read only for a
   trigger with cron, cooldown or learnings that is not held by an open ticket.
10. **Reader waits from `supervise` and `run_auto_steps` (#1523, 2026-12-28).**
    After #1521 (server 0.12.11) two slow ticks had the writer cleared but
    many reader waits: 02:32:47Z 1.28s (`slowest_step=supervise`,
    `pool_reader_waits=149`, 2.40s waited) and 02:37:49Z 1.32s
    (`slowest_step=run_auto_steps`, 95 waits, 1.81s, `cpu_pressure`). The
    reader pool has 4 connections, and the wait counts cover every caller
    during the tick, not only the step. Two things in our code made reads
    that grew:
    `run_auto_steps` read each ready command or http step's run to find its
    workflow, every tick, including steps waiting for a free concurrency
    slot (one Get per step); it now reads the runs of all candidates once
    (a list for two or more, a Get for one). `supervise` listed the open
    sessions for the gauges, for each pool's scale plan and for the host
    count (pools + 2 lists); it now lists them once per pass (the list is
    read again after a resume). Reads in both no longer grow with the number
    of ready steps, runs or sessions; they still grow with the number of
    pools (ready counts per pool and per repo).
    New: the slow-tick record has `step_reads`, the reader-pool queries each
    step made in the tick (`(none)` for calls with no name; named callers are in `caller_reads`, item 12), so the
    next record shows who made the waits. Compare it with `pool_reader_waits`
    before changing a step. The `supervise/Apply` hold (0.335s, all of it
    COMMIT, `psi_io_seconds=0.001`, no checkpoint) is the session create in `newSession` (the only Apply in `supervise`),
    a small write; nothing in our code runs inside that transaction, so nothing was
    changed for it. If `longest_hold_commit_seconds` stays that high with
    `wal_delta_bytes` small, look at the disk, as in item 9.
11. **A commit of 0.97s with no checkpoint anywhere (#1526, 2026-12-28).**
    After #1517, #1521 and #1524 (server 0.12.12) one more slow tick: 03:57:15Z
    1.12s, `longest_hold_call=(*collection).Update[hook_attempts]`,
    `longest_hold_seconds=0.969`, `longest_hold_commit_seconds=0.966`,
    `longest_hold_checkpoint=false`, `longest_hold_bg_checkpoint=false`,
    `wal_bytes=2097152`, `wal_delta_bytes=0`, `psi_io_seconds=0.009`;
    `supervise/Update` waited 0.763s and `Claim[inbox]` 0.427s behind it. Same
    shape as item 9 (23:54Z 0.955s, 00:54Z 1.561s). The host's `/home` is
    btrfs on NVMe. The 03:48:45Z tick (1.06s, `sweep_attention_chats`, CPU and
    memory pressure, all holds under 0.1s) is not a commit stall.
    Not measured yet: what the commit did. SQLite does not fsync a commit under
    `synchronous=NORMAL` (the WAL is synced only by a checkpoint), so there is no
    commit sync time to split out and Go cannot time SQLite's own writes
    separately. What a commit can still do in the file system is restart the
    WAL after a finished checkpoint and, with `journal_size_limit` (half the
    soft limit, 2 MiB, set in #1517), `ftruncate` it back. `wal_bytes` of
    exactly 2097152 is that size. Truncating a file with unwritten data
    can wait on the file system's journal or ordered writes (btrfs).
    The writer log now records `WALBefore`, `WALAfter`, `WALRestart` (the WAL
    header's salt changed across the commit) and `WALTruncated` (the file
    shrank in it). A `slow tick` record has `longest_hold_wal_restart`,
    `longest_hold_wal_truncated`, `longest_hold_wal_before_bytes`,
    `longest_hold_wal_after_bytes` and the hint `wal_restart`. Behavior is
    unchanged. Check: a slow tick with `longest_hold_commit_seconds` over 0.5,
    no `checkpoint` or `bg_checkpoint`, and `wal_restart` with
    `wal_truncated` means the trim is the cost: stop setting
    `journal_size_limit` on the writer (and size `notify` from the live WAL
    instead of the file). Without them, the cause is outside our code (the
    disk or another process's writes on the same file system); change nothing.
12. **Reads outside any step (#1529, 2026-12-28).** After #1524 (server
    0.12.13+2f62134) three slow ticks 06:04 to 06:25Z. Two (2.16s, 1.34s) had
    `step_reads["(none)"]` of 263 and 267 while every step's own reads were
    flat (`run_triggers` 38, `supervise` 32, `sweep_attention_chats` 16), with
    `pool_reader_waits` 88 and 78 (`pool_reader_wait_seconds` 4.56 and 2.34).
    The third (1.51s, `(none)` 20, no reader waits) was a 1.41s `COMMIT` with no
    checkpoint, as in item 11. The extra reads come from callers outside the
    tick steps, which the log did not name. Now a read made outside a step is
    counted under the caller's name: an RPC method (`rpc <method>`, so Desk and
    the CLI), `tick` (between steps), or a pump (`events_pump`, `waits`,
    `activity`, `reconcile`, `ingest`, `ingest_drain`, `shipper`, `hooks`).
    A slow tick has `caller_reads`, the five busiest (`{"rpc ticket.list":120,...}`);
    `(none)` is only what still has no name. Check: on the next slow tick with
    `(none)` or `caller_reads` in the hundreds, the top name is the source;
    fix that path (batch, cache for the tick or bound it) and do not grow the
    pool. No code path was changed for the reads themselves: the source was
    not known before this.
13. **Commits of 1.0 to 1.56s, five in two days (#1532, 2026-12-29).**
    After #1530 (server 0.12.14+6a1ce8e) slow ticks show no reader queueing
    (`pool_reader_waits=0`) but one writer COMMIT holding 1.0 to 1.4s:
    01:29:59Z `Put[hook_invocations]` hold 1.245s, commit 1.236s, no
    checkpoint, no WAL restart or truncation, `wal_delta_bytes=424360`,
    `psi_io_seconds=0.005`, 14 writer waits (7.19s) behind it; 06:04Z
    `Put[hook_invocations]` 1.41s; 18:57Z `Claim[inbox]` 1.0s; earlier
    `Claim`/`Put[hook_invocations]` (#1520) and `Update[hook_attempts]` (#1526).
    Checkpoint and WAL reset are ruled out (#1521, #1527).
    - Sync time: under `synchronous=NORMAL` a commit does not fsync, so there
      is no sync time inside it to split out. New: a commit of 250ms or more
      is followed, after the writer is released, by a timed fsync of the WAL
      (the cost of syncing the pages it just wrote). A slow tick has
      `longest_hold_commit_sync_seconds` and `longest_hold_commit_bytes` (WAL
      growth, or the new size after a restart), and the hint `wal_sync_slow`
      when the probe took 100ms or more. The hold excludes the probe.
    - Commits per hook delivery (counted in `pkg/orchestration/hooks`): the
      invocation `Put`, `Claim`, attempt `Put`, one `planned` update, the
      `done` update and the attempt `Update` are 6 or 7 commits, plus 2 per
      capability call (`started` Put, finished `Update`). They are not batched
      on purpose: the `started` row must be durable before the external
      effect, `planned` before the plan is applied, and each is separated in
      time by work (the script, the call, the apply), so no two are "in the
      same call". Batching would break crash recovery. Nothing changed.
    - Check: a slow tick with `commit_sync_seconds` near the commit time and
      `wal_sync_slow` means the disk (btrfs on NVMe) is slow to flush, not our
      code: change nothing. A small `commit_sync_seconds` with a long commit
      points at the write path or another process on the file system.
14. **Where a slow COMMIT sits (#1535).** The first clean sample after #1532
    was a 1.3s `Put[hook_invocations]` commit (78KB) with a 0.05s fsync probe
    and no checkpoint or WAL restart. A commit now samples its goroutine's
    stack every 250ms (up to 6 samples; a fast commit takes none):
    `longest_hold_commit_where` lists them, innermost frame first (`lib.Xpwrite
    < ... < lib._walFrames` is a page write, a `sqlite3InvokeBusyHandler` or
    `time.Sleep` frame is a lock wait). `slow scan_sessions` now also logs the
    slow-tick evidence (`hints`, `writer_holders`, `longest_hold_*`). Check:
    the next slow commit's `longest_hold_commit_where`; write frames mean the
    file system, lock frames mean another connection holds a lock, and no
    samples with a long commit means the time is before the first 250ms mark.
15. **First scan after a restart probed every directory (#1540, 2026-12-29).**
    `slow scan_sessions` at 8.18s and 2.00s, both the first scan after a
    deploy (11.1k dirs, `walk_seconds` 1.76 of 2.00): the dead-host cache was
    in memory only, so each restart probed every closed session's host again.
    `walkSessionDirs` now writes an empty `scan.dead` file in a closed
    session's directory when its host is found stopped, and the next
    controller reads it (one `stat`) instead of probing. `spawnHost` and a
    scan that finds the ticket open again remove it; prune keeps it. A write
    failure only means a probe after the next restart. Measured (3000
    closed dirs with stopped hosts, `go test`, idle host, fresh `scanState`):
    first scan 314 to 325ms without markers, 21 to 22ms with. Check: after
    the next deploy `slow scan_sessions` should not appear with `dirs` in the
    thousands and `walk_seconds` near the whole scan; the first deploy that
    ships this still probes once to write the markers.
16. **What a blocked `pwrite` waits on (#1542, 2026-12-29).** Slow commits of
    3.7 to 5.9s (8 to 45 KB) ended in `Xpwrite` with fsync 1.6ms and quiet
    cgroup PSI. A commit past the first sample now adds to `longest_hold_*`:
    `commit_blocked` (per sample, this process's threads in D state with
    `wchan` and kernel `stack` when `/proc` allows), `commit_write_bytes` and
    `commit_wchar` (this process's `/proc/self/io` growth from the first sample),
    `host_loadavg` and `host_psi_io` (host-wide, at commit end). `slow tick` and
    `slow scan_sessions` have `host_loadavg` and `host_psi_io` too. Check: high
    host io `some avg10` or load with small `commit_write_bytes` means the host
    (btrfs, other processes), so look at `iostat`/`btrfs` on the host and change
    nothing in the store; `commit_write_bytes` in the hundreds of MB means our own
    WAL or journal writes.
17. **`wchan=__reserve_bytes` (#1547, 2026-12-29).** After #1543 (server
    0.12.17+): 5 `slow tick` lines (12:26Z to 13:35Z) and 4 `slow scan_sessions`
    (last 13:46Z). Sample, tick 5.864s: `run_triggers/(*collection).Put[hook_invocations]`
    held 5.166s in `COMMIT` for 45320 bytes (`longest_hold_commit_write_bytes`
    69632), `commit_sync_seconds` 0.234, no checkpoint, WAL restart or truncate;
    all 6 sampled threads were in `pwrite` from `walWriteOneFrame` with
    `wchan=__reserve_bytes`. Host `loadavg` 115.99 96.56 91.34, io PSI
    `some avg10=1.68`, cgroup `psi_io_seconds` 0.116; `/home` is btrfs
    (nvme0n1p2, 58% used). `__reserve_bytes` is the kernel waiting to reserve
    file system space for a buffered write (btrfs space reservation, with the
    flusher behind at that load), not disk IO and not our write size.
    Store: nothing changed. The WAL grows a frame at a time (4.3 to 4.6 MB),
    so a commit can extend the file, but modernc.org/sqlite v1.61.1 exposes
    only `FileControlPersistWAL` and `FileControlDataVersion`: no
    `SQLITE_FCNTL_CHUNK_SIZE`, and the connection handle needed to call
    `sqlite3_file_control` directly is unexported. `journal_size_limit`
    (2 MiB) is already set and only trims. Revisit if the driver adds it.
    Check on the host (the operator's change, not code): `btrfs filesystem
    usage /home` and `btrfs filesystem df /home` (metadata and global reserve
    nearly full, or unallocated space low, makes reservations wait), and what
    drives load 100 on `/home` (parallel builds, worktrees, other agents'
    `go test`). A slow commit with `wchan=__reserve_bytes`, small
    `commit_write_bytes` and a high `host_loadavg` is the host; with low load
    it points at btrfs space, not our code.
18. **`replan` and `scan_sessions` on their own (#1558, 2026-12-31).** 37 slow
    ticks with no DB waits: `slowest_trigger=replan` 1.19s of a 1.32s
    `run_triggers`, and four `slow scan_sessions` at 1.2s over 11353 dirs.
    Changes: in a tick a `ready_below`/`ready_above` count reads only as many
    ready tickets as decide it (`ready_below: 1` is one row, not 500 full
    tickets), and a trigger inside its `cooldown_max` window checks the counts
    first, so a tick with work ready skips the past-ticket and per-window
    change reads. The scan probes a directory whose host is stopped and whose
    ticket is not closed (no ticket) once per 10 minutes, not on every pass.
    Cause not measured on the host: the 1.2s may be CPU pressure (load 33).
    Check after deploy: `jobshop report incidents --since 24h`, no `slow tick`
    with `slowest_trigger=replan` and no `slow scan_sessions` with
    `walk_seconds` near 1; the first scan after a start still walks all dirs.
