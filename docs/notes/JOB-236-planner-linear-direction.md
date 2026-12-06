# JOB-236: planner direction and progress live in a Linear project

2026-12-03

The planner (`packs/github/prompts/github/plan.md` and
`prompts/linear/plan.md`) commented a progress summary on its target on every
pass, and proposed work from roadmap leftovers with no human direction.

New github pack var `linear_project` (a Linear project id, default empty).
Empty keeps the old prompts. When set, both plan prompts get a "Direction
(JOB-236)" section:

* The planner reads the project content (`project(id) { content }`) at the
  start of each pass. A human owns its Now, Next and Not now lists; the
  planner never edits them.
* A proposal, or any issue that is not a CI or incident repair, cites the Now
  or Next line it serves. Nothing under Not now is proposed or filed.
* Progress is one `projectUpdateCreate` per pass through
  `jobshop linear api --team <team>`, only when the pass filed, closed or
  merged something or found a new blocker or decision. An idle pass posts
  nothing on GitHub or Linear. Health is `onTrack`, `atRisk` (blocked or red
  CI) or `offTrack` (a target waiting more than a day on a human).
* The per-pass progress comment on targets is off; comments that carry a
  decision or a blocker stay.

`packs/selfdev` has a `linear_project` setting that defaults to jobshop's
project (`1705ec64-e8c0-47d4-95fa-16996f15171d`). The acphost instance is
configured in the host config, not in this repo: set its `linear_project` to
`8a03e919-7cfb-4b04-b742-123f3964f739` and its `linear_team` to `JOB` there.
The project steps use `linear_team` for `--team`, so set it wherever the
project is set.

Test: `TestPlanPromptsLinearProject` (`packs/packs_test.go`) renders both plan
prompts with and without the var.

Not checked here: the selfdev behaviour (idle pass posts nothing, a pass that
files or merges posts one update, proposals cite a line). That needs a
deployed pass.
