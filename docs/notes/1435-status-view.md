# Status view: HTTP and CLI, 2026-12-15

`GET /api/status` (Desk) and `jobshop status` (#1461) are thin readers of
the `status.summary` RPC (#1460). The sources, the 7-day window and their
limits are in `1435-status-view-sources.md`; nothing here reads more.

- `GET /api/status` (`pkg/transport/desk/status.go`) calls `status.summary`
  and returns the typed result as it is. A caller the controller refuses
  (no `attention` grant) gets 403 with code `forbidden`. It is not in the
  `/api/live` stream: the Desk view that needs it comes with the UI issue.
- `jobshop status` prints counts per section, then one line per run,
  blocked ticket, merged PR, completed run and decision, each with its age
  at the summary's `at`. `jobshop status --json` prints the RPC result;
  its fields equal the HTTP body (the CLI indents it).
- It is not `jobshop system status`, which prints supervisor pass timings.
- A section with `available: false` prints `<section>: unavailable:
  <reason>`, never a count. Targets are always unavailable today: the
  tracker labels are not stored locally.
- Done runs with no merge evidence print under `completed_runs (no merge
  evidence)`, not as merges.

Limits: merged times are when the controller saw the merge; a PR merged
with no wait on it is not counted (its run shows under `completed_runs`).
