# JOB-235: a pass's own session is not a change

2026-12-03

`changedIn` (`pkg/orchestration/triggers/backoff.go`) decides whether a
trigger pass was idle for the `cooldown_max` backoff (JOB-229). It counted
any ticket without `meta.trigger.name == <trigger>` as someone else's change.
The plan session a pass starts (kind `session`, empty meta) is created and
closed inside every window, so every pass looked active and `acphost-replan`
stayed at its 10m cooldown for a week (about 120 plan sessions a day).

Now `changedIn` lists only the kinds `task`, `message`, `run`, `step` and
`batch`. Session tickets never count; what a session does still shows as
other tickets (runs, steps, messages, escalations) and resets the wait to the
plain cooldown.

Test: `TestCooldownForOwnSession`. Passes that each start and close a session
back off 20m, 40m, 80m, then the 2h cap; a run created after a pass resets to
10m.

Check after deploy: `jobshop trigger list` shows `why: cooldown until ...`
for an idle `acphost-replan`; the gaps between its "Plan next step" tickets
reach 2h within about 3 hours.
