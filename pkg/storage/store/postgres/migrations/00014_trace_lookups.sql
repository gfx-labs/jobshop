-- +goose Up
-- As sqlite 00031: tickets by creator and creation time, and the numbers of
-- meta.github.pr and issue in ticket_meta (JOB-240). The backfill reads the
-- meta text with a pattern, not a jsonb cast, so one odd row cannot fail the
-- migration; a ticket it misses is found by the trace's text search.
CREATE INDEX tickets_created_by ON tickets(created_by, created_at);

INSERT INTO ticket_meta (ticket_id, pack, mkey, value)
SELECT m.id, 'github', m.key, m.value
FROM (
  SELECT t.id, k.key,
    substring(t.meta from '"github"\s*:\s*\{[^{}]*"' || k.key || '"\s*:\s*([0-9]+)') AS value
  FROM tickets t CROSS JOIN (VALUES ('pr'), ('issue')) k(key)
  WHERE t.meta LIKE '%"github"%'
) m
WHERE m.value IS NOT NULL
ON CONFLICT DO NOTHING;

-- +goose Down
-- The ticket_meta rows stay: they are what the store writes now.
DROP INDEX tickets_created_by;
