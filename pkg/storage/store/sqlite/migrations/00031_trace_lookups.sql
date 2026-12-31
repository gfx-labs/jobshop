-- +goose Up
-- The trace and graph list the tickets a holder created inside a hold
-- window (JOB-240): created_by with a created_at range. Without an index
-- each call scanned every ticket.
CREATE INDEX tickets_created_by ON tickets(created_by, created_at);

-- A "repo#12" reference finds its ticket by meta.github.pr or issue. The
-- store now writes those numbers into ticket_meta; add the existing ones.
INSERT OR IGNORE INTO ticket_meta (ticket_id, pack, mkey, value, created_at)
SELECT t.id, 'github', k.key, CAST(k.value AS TEXT), t.created_at
FROM tickets t, json_each(t.meta, '$.github') k
WHERE json_valid(t.meta) AND k.key IN ('pr', 'issue') AND k.type = 'integer';

-- +goose Down
-- The ticket_meta rows stay: they are what the store writes now.
DROP INDEX tickets_created_by;
