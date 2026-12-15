# Status view: CLI and Desk (#1435, #1461)

Compare `jobshop status` with Desk's `GET /api/status` on one root. The
UI part is added by the UI issue.

1. Text form: one section line per source, then one line per item.
   `targets` is `unavailable: ...` (tracker labels are not stored
   locally), not `0`.

```sh readonly
JOBSHOP_ROOT=/var/lib/jobshop jobshop status
```

2. `--json` is the `status.summary` result; `.at` is the read time.

```sh readonly
JOBSHOP_ROOT=/var/lib/jobshop jobshop status --json | jq '{at, in_flight: .in_flight.runs, blocked: (.blocked.items | length), merged: .merged.count, completed: .completed_runs.count, decisions: (.decisions.items | length)}'
```

3. The same counts from Desk. Reads differ only if something changed
   between the two calls: compare `in_flight.runs`, `merged.count` and the
   blocked and decision ids.

```sh
curl -s 127.0.0.1:7480/api/status | jq '{at, in_flight: .in_flight.runs, blocked: (.blocked.items | length), merged: .merged.count, completed: .completed_runs.count, decisions: (.decisions.items | length)}'
```

4. Each merged PR in `jobshop status` appears once, and each has a
   "Wait ... ended: ... #<n> merged" controller comment on `ticket`.
   A done run with no such comment is under `completed_runs`, not `merged`.
5. From a session without the `attention` grant, `jobshop status` is
   refused with `forbidden`.
