# Running a root

Moved from the README (2026-11-05, #551). Pack authoring is in
[packs.md](packs.md), isolation in [isolation.md](isolation.md),
webhooks in [ingest.md](ingest.md), NixOS in [nixos.md](nixos.md), other Linux hosts in [install.md](install.md).
For service YAML, CUE packs, Starlark callbacks and migration, start at
[configuration](configuration/README.md).

## Concepts

- **Tickets.** One graph of tickets (`task`, `session`, `message`) with
  blocking edges, labels, comments, claims with leases and fences, and
  defers. The controller is the only writer. Agents use the `jobshop` CLI,
  which acts as their session. See [data-model.md](data-model.md).
- **Sessions.** Each session runs in a detached host process from
  [gfx-labs/acphost](https://github.com/gfx-labs/acphost), which spawns
  the agent, proxies ACP over `acp.sock` and journals frames for replay.
  Sessions survive controller restarts and deploys. Crash loops, stuck
  sessions and spawn errors are detected, and the pool is quarantined.
- **Pools.** Each pool has an agent, a repo (sessions get a git worktree),
  a prompt, `max_sessions` and timeouts. `type: chat` pools hold one
  session per conversation key.
- **Triggers.** These create tickets or start runs from store counts, cron,
  webhook events, Starlark handlers, or scan signals (unclaimed work,
  silent sessions, idle steps, issues without a run, green PRs nobody
  merged). See [configuration/callbacks.md](configuration/callbacks.md).
- **Workflows and runs.** Steps run in pools, with retries and
  dependencies between runs. A step that runs out of retries escalates to
  a human. Batches group runs in an order. See [packs.md](packs.md#the-parts).
- **Packs.** A CUE package defines pools, prompts, triggers and workflows.
  A root `pack.cue` composes reusable packages through imports and typed
  vars. Named instances can sit side by side with explicit prefixes.
  Prompts retain Go templates for instance and run inputs. The service
  file stays YAML and selects the CUE root. See [packs.md](packs.md).
- **Trackers.** GitHub issues and PRs, or Linear issues. Tickets subscribe
  to issue threads, so new human comments come back to them. Identities
  map GitHub App installations and Linear tokens to repos and teams.
- **Guidance and guardrails.** `prompt_rules` inject text, files or
  command output into matching sessions' prompts. `hooks` gate claims and
  outside actions (see [isolation.md](isolation.md)).
- **Humans.** Workers report progress and ask questions (`jobshop
  report`). Questions and escalations go to the `attention` list and Desk,
  and optionally to an A2A peer (below).
- **Desk and A2A.** Desk is a web UI (React) and versioned ConnectRPC
  API (`jobshop.desk.v1.DeskService`, defined in `proto/jobshop/desk/v1/desk.proto`
  with generated TypeScript SDK in `sdk/ts`) over the admin socket, plus
  legacy `/api/...` routes. It shows tickets, runs, sessions, rooms and
  attention, with native server streaming for transcripts and live updates.
  An A2A gateway hands escalation chats to
  another agent. The Matrix and Discord gateways were removed (2026-11-06).
- **Telemetry.** OpenTelemetry traces and logs, a Prometheus endpoint, and
  optional export of agent conversations.

## Run

```
nix build .#jobshop
jobshop init ./root          # writes root/jobshop.yaml and root/pack.cue
cd root && jobshop serve     # controller
```

A small `jobshop.yaml` selects its work definitions:

```yaml
pack: pack.cue
```

The generated `pack.cue` contains the empty project. To use the minimal
pack from [the authoring guide](packs.md#a-minimal-pack), create its local
module and assets, then compose it in the root:

```cue
package city

import mainpack "jobshop.example/minimal/packs/main"

default_project: "js"
projects: js: {}
agents: jcode: {command: "jcode", args: ["acp"]}
packs: main: mainpack.#Pack & {
    prefix: ""
    vars: {checkout: "/srv/widget", agent: "jcode"}
}
```

YAML pack files and `packs:` lists are rejected. Configure service
identities and automation grants for any external API a trigger uses.
Then, from another terminal in the root:

```
jobshop config show                      # resolved pools, triggers, workflows
jobshop run start change --var task="add a --verbose flag" --key verbose
jobshop run list
jobshop session list
jobshop session attach <id> [--rw]
jobshop attention                        # what needs a human
jobshop reload                           # service YAML, CUE, prompts or Starlark
jobshop desk                             # web UI on 127.0.0.1:7480
```

`jobshop --help` lists the rest (tickets, edges, labels, send, batches,
reports, events, identities). The full tree is in
[../llm/cli.md](../llm/cli.md).

## Desk users and requesters

Behind an authenticating proxy, `jobshop desk --user-header <header>
--trusted-proxy <addr>` calls the controller as `desk:<user>`, and
history, comments and created tickets record that actor. `desk.access`
in `jobshop.yaml` gives each user a role; without it every user is
admin:

```yaml
desk:
  access:
    default_role: viewer          # users not listed; default viewer
    users:
      alice@example.com: admin
      bob@example.com: operator
```

- **viewer** reads tickets, runs, sessions, journals and attention.
- **operator** also creates, comments on and closes tickets, starts,
  cancels and resumes runs, answers questions and escalations, and chats.
- **admin** has every method: reload, shutdown, pools, resources,
  identities and ingest. A method is admin-only until
  `pkg/transport/rpc/roles.go` lists it for a role.

`whoami` and Desk's `/api/whoami` return the caller's role, so a UI can
hide what it cannot do. The controller enforces it either way.

`desk.access.projects` limits a viewer or operator to some projects:

```yaml
desk:
  access:
    users: {carol@example.com: operator}
    projects:
      carol@example.com: [hed]
```

Carol then sees and changes only tickets, runs, sessions, chats,
artifacts and attention items in `hed`, gets only its events, and new
tickets, runs and sessions default to it when it is her only project.
Methods that span every project (config, pools, resources, learnings,
journal search, recall, activity, triggers, identities) are refused, so
Desk's system and improvements views stay empty for her, and she cannot
subscribe to push notifications. A push subscription made before the
limit keeps receiving every project's attention titles until it is
removed from Desk's push state file. `whoami` lists her projects. Users
not listed see every project; an admin cannot be listed.

`desk.access.tags` assigns team or group tags to users (reported in
`whoami`), and `prompt_rules[].match` can match chat message turns by
`senders`, `roles`, and `tags` (each a glob list; all set fields must
match the same sender):

```yaml
desk:
  access:
    users: {alice@example.com: admin, bob@example.com: operator}
    tags: {alice@example.com: [retail, platform], bob@example.com: [retail]}
prompt_rules:
  - name: retail-team
    match: {chat: true, tags: [retail]}
    text: "Use retail conventions."
  - name: retail-operator
    match: {chat: true, roles: [operator], tags: [retail]}
    text: "Confirm before deploying."
```

For Desk users (`desk:<user>`), `senders` matches `<user>`. Rule commands
also receive `senders` (`name`, `role`, `tags`) on stdin JSON. Preview
what a chat session would send to a given person with
`jobshop session prompt <id> --sender <user>`.

`desk.access.identities` maps external channel actors (Discord, Slack,
Teams, etc.) to a canonical user so messages, runs and RPCs from those
channels share the same role, project limits, tags, prompt rules and
`requested_by` attribution:

```yaml
desk:
  access:
    users: {alice@example.com: admin}
    tags: {alice@example.com: [retail]}
    identities:
      alice@example.com: ["discord:123456789", "slack:U0123ABC"]
```

Chat pools also support long-running **rooms** (`chat.manage` `action:
room`, optional initial message, `reply_mode: always|mention`, optional
per-room `prompt` updatable via `action: prompt`), message-anchored
**threads** (`action: thread` with `parent_session` and
`root_seq`/`root_message`, seeding the new thread with the anchored
message and recent room excerpt), and non-triggering **passive notes**
(`no_reply: true`, `jobshop send --no-reply "room:<name>" "..."` from
any worker session, or unmentioned messages in a `mention` room,
streamed as `note` events so users can reply to start a thread without
waking the room's agent). Regular chats and rooms are tied to a chosen
`type: chat` pool (`whoami.chat_pools` lists accessible chat pools), and
`prompt_rules[].match.rooms` matches room display names or keys (for
both the room and its forked threads) alongside `pools`, `senders`,
`roles`, and `tags`.

Rooms can be bound to multiple external gateways at once (Discord, Slack,
Teams, Matrix, etc.) through `BindRoom`/`UnbindRoom`/`ListRoomBindings` on
`jobshop.desk.v1.DeskService`, `jobshop room bind|unbind|bindings`, or
optional declarative `rooms:` entries in `jobshop.yaml`. Creating or
configuring rooms (reply mode, prompt, rename, archive/restore), managing
gateway bindings, and gateway registry/state operations require the `admin`
role; operators can still view room bindings, post messages, start regular
chats, and fork threads. Bindings
(`room_bindings`), registered gateways (`gateways`), and durable cursor/map
state (`gateway_state`) are stored in the ticket store (Postgres or SQLite).
Each binding configures `direction` (`bidirectional`, `inbound`, `outbound`)
and `relay_humans` (default `true`); `StreamSession` with `gateway`/`channel`
enforces echo suppression and relay rules server-side while worker `--no-reply`
notes and agent replies fan out to all outbound bindings.

A run records the person it is for as `meta.requester.user` on the run
and its steps:

- A Desk user is the requester of the runs it starts, and cannot name
  someone else.
- A session's runs take the requester of the ticket it holds.
- Other admin-socket callers may pass `--requested-by` (`requested_by`).

Step titles, prompts and commands can use `{{.requested_by}}` (empty when
there is none). `jobshop run list --requested-by <user>` lists a person's
runs. An agent working a step with a requester is asked to end its
commit messages and pull request descriptions with
`Requested-by: <user>`.

## Escalate to another agent

An escalation can go to another agent, not only to a chat room. A
`network: a2a` gateway sends each escalation chat to an A2A v1.0 peer,
such as Hermes with its A2A plugin. The conversation's `contextId` is the
ticket id. The peer's replies go to the escalation session, which still
resolves the escalation. Desk and humans can answer at any time, and the
first answer wins. The gateway is outbound only, so Jobshop needs no
public endpoint.

```yaml
gateway:
  hermes:
    network: a2a
    url: https://hermes.example/a2a     # card: <url>/.well-known/agent-card.json
    token_file: /run/secrets/hermes-a2a # bearer token, never in yaml
    pool: operator
    escalations: [all]                  # or causes: run, pool, wait, guard, label
    poll: 30s
```

`escalations` is the routing policy. A cause that is not listed is not
sent, and the peer decides whether to ask its own human.

## Running as your own user

No GitHub App or Linear App is needed. Give jobshop a personal access
token and a Linear API key, each in a file only the jobshop user reads:

```yaml
identities:
  me-gh: {kind: github-token, token_file: /secrets/gh-pat, repos: ["acme/*"]}
  me-lin:
    kind: linear
    token_file: /secrets/linear-key
    workspace: acme
    teams: [ENG]
    webhook_secret_file: /secrets/linear-webhook   # optional workspace webhook
  boards:
    kind: azdo
    organization: myorg
    projects: [Alpha]
    token_file: /secrets/azdo-pat                  # PAT (default basic) or Entra ID (auth_scheme: bearer)
    webhook_secret_file: /secrets/azdo-webhook     # optional Service Hook secret (/azdo/webhook)
```

For Azure DevOps Server (on-prem), set `api_url` to the collection URL instead of `organization`. Workflows use `tracker: azdo` and `azdo_project: myorg/Alpha`, intake scans use `signal: azdo_issue_no_run`, and sessions use `jobshop azdo` (`show`, `context`, `list`, `comment`, `state`, `tag`, `create`, `update`, `eligible`, `states`, `api`).

Associate these service identities with a project in `pack.cue`:

```cue
projects: js: identities: ["me-gh", "me-lin"]
```

The PAT (fine-grained or classic) is used wherever an App installation
token would be: `jobshop identity token`, the git credential helper, the
gh wrapper and controller reads. Agents post as you, so comments by the
token's own login (`GET /user`) are ignored like the App bot's. Check
with `jobshop identity check acme/widget`. App-only features, such as
reconciling missed App webhook deliveries, are off; point a repo
webhook at an `ingest.endpoints` entry with its own `secret_file`
([ingest.md](ingest.md)).

## Secret files

Any `*_file` value (identity `token_file`, `private_key_file`,
`client_id_file`, `client_secret_file`, `webhook_secret_file`, ingest
and admission `secret_file`, gateway `token_file`) is a path, or a
mapping `{type: file, path: ...}` or `{type: command, command: ...}`. A
command runs with `sh -c` as the jobshop user, each time the secret is
read (30s timeout), and its stdout is the secret:

```yaml
  me-gh: {kind: github-token, token_file: {type: command, command: "pass show gh/jobshop"}, repos: ["acme/*"]}
  me-lin: {kind: linear, token_file: {type: command, command: "op read op://ci/linear/key"}, ...}
```

## Secret scanning (redact)

Text leaving the controller (session events, journal reads and shipping,
command step output, stored comments, reports, learnings, artifacts) and
`jobshop gh`/`linear` writes are scanned with betterleaks' default rules
plus jobshop's built-ins (`pkg/support/redact/rules.toml`). `redact` adds rules
and turns rules off. Host-only: packs cannot set it.

```yaml
redact:
  rules:                 # betterleaks rule fields, snake_case
    - id: acme-token
      description: ACME internal token
      regex: '\bacme_[A-Za-z0-9]{32}\b'
      keywords: [acme_]  # required
      value_group: 0     # optional: capture group holding the secret
  disabled_rules: [generic-api-key]
```

A bad regex, an id already used, or an unknown id in `disabled_rules`
fails `jobshop config check` with the rule id. Reload rebuilds the
scanner; a reload with bad rules keeps the last good one.

## Journal compression

A closed session's `journal.ndjson` is compressed with zstd to
`journal.ndjson.zst` (plus a seq index) once it has been closed for
`journal.compress.after`. The sweep runs on start and hourly, one
session at a time at idle IO priority. Every journal reader (Desk,
`session attach`, recall, shipping) reads both forms. Host-only; off by
default (#631).

```yaml
journal:
  compress:
    after: 24h   # empty: off
    level: 3     # zstd 1-22
```

## Session directory retention

`sessions.prune_after` (e.g. `30d`; empty is off, the default) removes
the host files, sockets, scratch and worktree of a closed session whose
host is dead, that long after it closed. Its journal, index, `spec.json`
and `exit.json` stay, so Desk, recall and `session attach` still read it (#1324).
