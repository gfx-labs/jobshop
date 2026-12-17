# Jobshop architecture

[cmd/jobshop](../cmd/jobshop) wires the CLI to the controller. The CLI,
controller and session host run as separate processes of the same binary.
The controller owns ticket writes. A CLI command talks to a socket rather
than opening the database.

## Follow a request

```mermaid
flowchart TD
  CLI & Desk & Gateway -->|JSON-RPC| Controller
  Controller -->|evaluate waits and triggers| Engines
  Controller -->|commit ticket changes| Store
  Store --> DB[(SQLite or Postgres)]
  Controller -->|start or adopt| Host[Session host]
  Host <-->|ACP| Agent
```

1. [Transport](../pkg/transport) parses commands and serves Desk and the
   A2A gateway. Start with `rpc` for request and response types. Agents use
   a session socket, not the operator's admin socket.
2. [Control](../pkg/orchestration/control) authorizes requests, manages
   claims and leases, and supervises sessions. The other [orchestration
   packages](../pkg/orchestration) take typed inputs without importing
   control. For example, `workflow` plans wakes and control commits them.
3. [Execution](../pkg/execution) separates session lifecycle (`session`),
   process isolation (`sandbox`) and Starlark hooks (`automation`). A host
   can outlive a controller restart. See [isolation](isolation.md) for
   socket access, credentials and process limits.
4. [Storage](../pkg/storage) separates ticket state from session history.
   `store` exposes the ticket interface. `journal` handles session records,
   compression, shipping and VictoriaLogs queries.

## Where to change behavior

| Change | Start here |
| --- | --- |
| Ticket kinds, edges and shared invariants | [domain](../pkg/domain) |
| Store semantics across backends | [ticketstore](../pkg/storage/store/internal/ticketstore) and [storetest](../pkg/storage/store/storetest) |
| Queries and schema | [SQLite](../pkg/storage/store/sqlite) or [Postgres](../pkg/storage/store/postgres). Each has handwritten SQL and its own Goose migrations. |
| Agents, pools and prompts | [Configuration guide](configuration/README.md), [config](../pkg/config) and [pack](../pkg/pack) |
| Chat escalation, attention and questions | [conversation](../pkg/conversation) |
| Learnings and memory edits | [knowledge](../pkg/knowledge) and [knowledgesvc](../pkg/orchestration/knowledgesvc) |
| Issue trackers, GitHub, Linear and credentials | [integrations](../pkg/integrations) (`issuetracker` contract + provider clients) |
| Desk frontend | [jobshop-ui-p9](https://github.com/gfx-labs/jobshop-ui-p9) |

## Controller ownership

`control` authorizes requests, owns ticket writes and supervises runners.
Step completion reconciles the run and then the batch synchronously, and
recovery sweeps revisit incomplete work.

| Responsibility | Package |
| --- | --- |
| Lifecycle decisions and capacity | `workflow`, `scaleplan` |
| Ticket graph, timeline and trace reads | `ticketview` |
| PR checks and tracker reads/writes | `activity`, `linearsvc`, `threads`, `control` |
| Learnings, local memory and expiry | `knowledgesvc` |
| Chat routing and decision validation | `conversation`, `conversation/attention` |
| Prompts, turns, orphan scans and pruning | `control` |
| Launch preparation and worktrees | `execution/session` |
| Run callback scheduling | `hooks` |
| Slow tick evidence | `tickprobe` |

`scaleplan` owns drains, quarantine and scaling history. `workflow` serializes
wait passes and coalesces wakes. `control` owns controller bootstrap, config
watching, reloads, housekeeping schedules, session runners, prompts, orphan
scans, pruning, run/conversation mutations and initializes each service
independently in `control/services.go`.

## Build and inspect

Follow [Develop](../README.md#develop) to build Go. Desk serves separately built assets with `--ui-dir`. See [go.mod](../go.mod) for dependencies.

Print package ownership and check import boundaries from the repo root:

```sh
go run ./pkg/tooling/archcheck/cmd/archcheck -inventory
go test ./pkg/tooling/archcheck
```

For root discovery and service setup, see [Running](running.md),
[NixOS](nixos.md) and [Home Manager](home-manager.md). The [design
archive](plan.md) describes earlier revisions.
