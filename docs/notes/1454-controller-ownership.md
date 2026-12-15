# Controller ownership, 2026-12-15

`control` authorizes requests, owns ticket writes and supervises runners.
Step completion still reconciles the run and then the batch synchronously.
Recovery sweeps revisit incomplete work.

| Responsibility | Package |
| --- | --- |
| Lifecycle decisions and capacity | `workflow`, `scaleplan` |
| Ticket graph, timeline and trace reads | `ticketview` |
| PR checks and tracker reads | `prcheck`, `activity`, `browse` |
| Chat routing and decision validation | `conversation`, `conversation/attention` |
| Prompts and turns | `sessionrun` |
| Launch preparation and worktrees | `execution/session` |
| Run callback scheduling | `hooks` |
| Slow tick evidence | `tickprobe` |

## Runtime state

`scaleplan` owns drains, quarantine and scaling history. `sessionrun` tracks
orphan scans and pruning. `workflow` serializes wait passes and coalesces
wakes. `configwatch` serializes reloads and tracks watcher health.
`housekeeping` schedules maintenance. Control applies the resulting writes
and initializes each service independently in `control/services.go`.
