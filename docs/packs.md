# Writing a pack

A pack is a CUE package defining pools, prompts, triggers and workflows.
The service file stays `jobshop.yaml`; it selects a root `pack.cue` that
owns projects, agents, resources and reusable pack instances. YAML packs
and filesystem `packs:` lists are not supported.
The bundled packs are examples, not defaults enabled by `jobshop init`.

For the full schema, imports, provenance and reload behavior, see the
[pack reference](configuration/packs.md). For bounded automation in
Starlark, see [callbacks](configuration/callbacks.md) and
[built-ins](configuration/automation.md). Upgrading an older root is
covered by [migration](configuration/migration.md).

## Loading

`jobshop init ./root` creates `root/jobshop.yaml` and `root/pack.cue` with
an empty project. The service selects its work definitions:

```yaml
# jobshop.yaml
pack: pack.cue
```

The selector resolves relative to the service file. Root work definitions
belong in CUE, not alongside the selector in service YAML. Storage,
identities, secrets, listeners, runtime security defaults and automation
grants stay in the service file.

A reusable pack exports a definition such as `#Pack`. Import it into the
root package and unify it with typed inputs. `packs` is a mapping of named
instances, not a list of filesystem paths. Each instance needs a `path`
for its prompt and Starlark assets, relative to the root pack directory or
absolute. An omitted `prefix` defaults to `<instance>-`; `prefix: ""`
uses unprefixed names. The bundled packs define their own empty prefix
default, so set a prefix explicitly when composing multiple instances.
The loader prefixes local agents, pools, triggers and workflows and rewrites
their local references. The GitHub pack exposes `{{.pack_prefix}}` in its
prompt vars. The loader supplies `{{.pool_prefix}}` for pool references,
including when an instance shares pools with another instance.

CUE references and interpolation fill static configuration. Required vars
are constraints such as `checkout: string`; defaults use CUE disjunctions,
for example `sessions: *1 | int & >=0`. CUE unification constrains values
rather than overwriting them. Imports replace YAML inheritance. The
loader is offline, so commit imported source and module metadata or use
checked-in local module replacements.

Prompts retain Go `text/template` syntax where Jobshop renders text.
Step `title`, `prompt` and `pool` can use run inputs such as `{{.task}}`.
Prompt files can use instance vars such as `{{.repo}}`. This is separate
from CUE field evaluation, which does not interpolate Go templates. In
Starlark, use `run.inputs` and `run.vars` directly, not Go template strings.
`${SESSION_DIR}` in agent args is a controller expansion, not pack syntax.
Text templates support `{{if .team}}...{{end}}`, `{{range .repos}}`,
`{{.cmd | default "make test"}}` and helpers including `join`, `quote`,
`lower`, `indent` and `toYAML`. Write literal `{{` as `{{"{{"}}`.

`jobshop config check` validates without a controller. `jobshop config
show` prints the active resolved configuration; `jobshop reload` stages
and validates edits, keeping the old configuration if the candidate fails.

## The parts

**Pools** are where sessions run. Fields include `agent` (an `agents`
entry), `repo` (a checkout, with a worktree per session at `ref`) or `dir`,
`prompt` or `prompt_file`, `max_sessions`, `min_sessions`, `max_tickets`,
`idle_timeout`, `turn_timeout`, `admin` grants and `interrupt` (`allow`,
`queue` or `refuse`). `type: "chat"` starts sessions per conversation
rather than from tickets. `max_tickets` defaults to 0 (unlimited) and
makes non-chat sessions single use when set. Waiting tickets suspend their
sessions without consuming an active slot. See
[single-use sessions](notes/JOB-189-single-use-sessions.md) and
[interrupt policy](notes/JOB-206-pool-interrupt.md).

**Prompts and `prompt_rules`.** A pool prompt is sent on a session's first
turn. Rules add text to matching sessions using text, files, command output
or memory. Matches can select pools, agents, workflows, steps, labels,
keys or chat sessions. See [prompt rules](notes/205-prompt-rules.md).

**Triggers** create tickets or start runs from counts, cron, webhook events
or scan findings. A `handler: "events.star:function"` can read the store
and external sources and return actions. `on` registers webhook matches,
`fallback` controls reconciliation, and `cooldown`, `max_runs` and
`max_open` bound firing. Scan `max_open` defaults to 3. Scan runs use keys
`scan:<signal>:<subject>` unless `run.key_prefix` changes the first part.
See [callback wiring](configuration/callbacks.md).

**Workflows** move work between pools. A declarative `steps` list creates
a ticket per step, with dependencies and retries. A Starlark workflow uses
`on_start` and `on_step_completed` to return step and completion actions.
The controller owns durable state, scheduling and escalation in both
cases. `jobshop run resume <run> --step <id>` reopens an earlier step.
Workflow `vars` name required run inputs. Declarative steps name `id`,
`pool`, `title`, `prompt` or `prompt_file`, and optional `retries`.
`escalate_pool` routes a step that exhausts retries for a human decision.
See [workflow callbacks](configuration/callbacks.md#workflow-and-trigger-registration).

**Resources** cap how many steps hold something at once. Declare shared
resources in the root `pack.cue`, for example
`resources: {emulator: {max: 8}, pr: {keyed: true}}`. Steps name them with
`needs_resources: ["emulator", "pr:{{.repo}}#{{.issue}}"]`.
A keyed resource has `capacity_per_key` slots (default 1) per key. A step
waits without starting a session while its resource is full, and releases
the slot when its claim ends. Unknown resources fail validation.

**Turning an entry off.** `enabled: false` on a pool, workflow or trigger
keeps it validated but removes it from the active configuration. Use typed
CUE booleans, not templated strings. A live entry cannot depend on a
disabled entry.

**Text in files.** Use pool and step `prompt_file`, trigger ticket
`body_file`, or prompt rule `file` for long text. Set the inline field or
the file field, not both. Root-relative assets resolve beside the root
package; instance assets resolve under that instance's explicit `path`.

## A minimal pack

One `work` pool and a `change` workflow with `implement` and `review`
steps. Create this module metadata in `cue.mod/module.cue`:

```cue
module: "jobshop.example/minimal@v0"
language: version: "v0.17.0"
```

`packs/main/pack.cue`:

```cue
package main

#Pack: {
    let V = vars
    path: "packs/main"
    prefix: *"" | string
    vars: {
        agent: string
        checkout: string
        sessions: *1 | int & >=0
    }
    pools: work: {
        agent: V.agent
        repo: V.checkout
        ref: "origin/main"
        max_sessions: V.sessions
        prompt_file: "prompts/work.md"
    }
    workflows: change: {
        vars: ["task"]
        steps: [{
            id: "implement"
            pool: "work"
            title: "Implement: {{.task}}"
            prompt: "Make this change on a new branch and push it: {{.task}}. Close when pushed."
        }, {
            id: "review"
            pool: "work"
            title: "Review: {{.task}}"
            prompt: "Review the branch pushed for: {{.task}}. Close done if it is right, failed if not."
        }]
    }
}
```

`packs/main/prompts/work.md`:

```text
You work in a git worktree of this repo. Run the tests before you push.
Use `jobshop comment` for progress and `jobshop close` when the step is done.
```

Keep `pack: pack.cue` in `jobshop.yaml`. The root `pack.cue` imports the
reusable package:

```cue
package city

import mainpack "jobshop.example/minimal/packs/main"

default_project: "js"
projects: js: {}
agents: jcode: {command: "jcode", args: ["acp"]}
packs: main: mainpack.#Pack & {
    prefix: ""
    vars: {agent: "jcode", checkout: "/srv/widget"}
}
```

Set `checkout` to your repository and configure an installed ACP agent.
Then check and deliberately start work:

```sh
jobshop config check
jobshop serve
```

In another terminal in the same root:

```sh
jobshop config show
jobshop run start change --var task="add a --verbose flag" --key verbose
jobshop run list
```

A copy lives in [`pkg/config/testdata/minimal`](../pkg/config/testdata/minimal);
`TestMinimalPackDoc` loads it. Keep the example and fixture aligned.

## Tailoring to a flow

- **No review step.** Use one step whose prompt says to push to the main
  branch once the tests pass.
- **Human approval before merge.** A guard hook on `merge` can return
  `{"decision":"ask_human"}`. The merge waits for the human decision.
  Alternatively, a step can report waiting with a question.
- **Intake or triage in front.** A trigger handler starts a `triage` step;
  that step starts a `change` run for work worth doing.
- **Linear instead of GitHub issues.** Prompts use `jobshop linear` and
  scan signals include `linear_issue_no_run`. `packs/github` with
  `tracker: "linear"` shows the setup. `jobshop linear api` handles raw
  GraphQL, with mutations checked by the `linear-api-mutation` guard.
- **Several repos.** Compose one named CUE instance per repo with an
  explicit prefix and typed vars. To share one planner and set of dev
  pools, use `pools_from: "<owner-instance>"`. See
  [shared pools](notes/JOB-207-shared-pools.md).
- **A scheduled report.** A cron trigger starts a one-step workflow whose
  prompt ends with `jobshop artifact deliver`. Artifacts retain the trigger
  name, so `jobshop artifact list --trigger` groups its reports:

  ```cue
  workflows: "weekly-report": steps: [{
      id: "report"
      pool: "work"
      title: "Weekly report"
      prompt: "Summarize this week's merged PRs and open incidents in report.md. Then run `jobshop artifact deliver \"Weekly report\" --file report.md` and `jobshop close`."
  }]
  triggers: "weekly-report": {
      when: cron: "0 8 * * 1"
      run: workflow: "weekly-report"
  }
  ```

## Example packs

- [`packs/github`](../packs/github/README.md): one GitHub repo or Linear
  team, with a planner, `pr-work`, `ci-repair` and `triage`.
- [`packs/selfdev`](../packs/selfdev/README.md): the GitHub pack composed
  with Jobshop's settings and learning workflows.
- [`packs/operator`](../packs/operator/README.md): an operator chat pool
  for managing tickets, issues and runs across instances.

`jobshop docs packs` prints links to this guide and the example packs for
the binary's commit.
