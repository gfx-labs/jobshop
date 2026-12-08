# Scan finding holds share the escalation list (#1404)

2026-12-08

Follow-up to `1404-scan-detect-reads.md`. `evalScan` checks each finding
with `subjectHeld`, which listed the needs-human escalations of every closed
run of that finding, one `List` per closed run. With F findings and R closed
runs each, that is F*R lists per evaluation, on top of the one list
`Detect` already read.

Now `evalScan` makes one `scanReads` for the whole evaluation and passes it
to `Detect`'s body (`detect`) and to `subjectHeld`. A hold looks the run up
in an index built from the single open and in-progress needs-human list.
A closed escalation never held a finding, so nothing is lost. The index
lives for one `evalScan` only; nothing is kept across evaluations or
triggers.

Counted with `TestEvalScanSharesEscalationList` (5 findings, 4 with a closed
run, one escalation still open): needs-human lists per evaluation went from
5 to 1; the same findings fire.

Still not done, as filed on #1404: a p50/p95 profile on a ~100k-ticket
database copy (needs a copy of a real database, never the live file),
sharing between triggers in one tick, the two run lists per finding in
`evalScan` (by key and by finding, one pair per finding), and the
`LastActivity` history and comment reads per candidate ticket (they cannot
be skipped: heartbeats do not write history, so `updated_at` is no
substitute).
