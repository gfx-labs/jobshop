package ticketstore

import (
	"context"
	"database/sql"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
)

// DBTX is a database or transaction the queries run on.
type DBTX interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// RowScanner is satisfied by *sql.Row and *sql.Rows.
type RowScanner interface {
	Scan(dest ...any) error
}

type resourceSlotRow struct {
	Pool      string
	ID        string
	State     string
	Env       string
	Ticket    string
	Fence     int64
	Removing  int64
	UpdatedAt int64
}

type ticketRow struct {
	ID         string
	Project    string
	Kind       string
	Title      string
	Body       string
	Status     string
	Resolution string
	Priority   int64
	Pool       string
	Holder     string
	LeaseUntil int64
	Fence      int64
	ParentID   sql.NullString
	DeferUntil int64
	Fields     string
	Meta       string
	Revision   int64
	CreatedBy  string
	CreatedAt  int64
	UpdatedAt  int64
	ClosedAt   int64
	FKey       sql.NullString
	FTo        sql.NullString
	FState     sql.NullString
	FWorkflow  sql.NullString
	FIndex     sql.NullInt64
	FWaiting   int64
}

func execSQL(ctx context.Context, db DBTX, query string, args ...any) error {
	_, err := db.ExecContext(ctx, query, args...)
	return err
}

func execRows(ctx context.Context, db DBTX, query string, args ...any) (int64, error) {
	res, err := db.ExecContext(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func scanVal[T any](ctx context.Context, db DBTX, query string, args ...any) (T, error) {
	var v T
	err := db.QueryRowContext(ctx, query, args...).Scan(&v)
	return v, err
}

func eachQuery(ctx context.Context, db DBTX, query string, fn func(*sql.Rows) error, args ...any) error {
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		if err := fn(rows); err != nil {
			return err
		}
	}
	return rows.Err()
}

func scanMany[T any](ctx context.Context, db DBTX, query string, scan func(RowScanner) (T, error), args ...any) ([]T, error) {
	out := []T{}
	err := eachQuery(ctx, db, query, func(r *sql.Rows) error {
		v, err := scan(r)
		if err != nil {
			return err
		}
		out = append(out, v)
		return nil
	}, args...)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func scanStrings(ctx context.Context, db DBTX, query string, args ...any) ([]string, error) {
	return scanMany(ctx, db, query, func(r RowScanner) (string, error) {
		var s string
		return s, r.Scan(&s)
	}, args...)
}

func scanTicket(r RowScanner) (ticketRow, error) {
	var i ticketRow
	var ephemeral int64
	err := r.Scan(
		&i.ID, &i.Project, &i.Kind, &i.Title, &i.Body, &i.Status, &i.Resolution, &i.Priority,
		&i.Pool, &i.Holder, &i.LeaseUntil, &i.Fence, &i.ParentID, &i.DeferUntil, &ephemeral, &i.Fields,
		&i.Meta, &i.Revision, &i.CreatedBy, &i.CreatedAt, &i.UpdatedAt, &i.ClosedAt, &i.FKey, &i.FTo,
		&i.FState, &i.FWorkflow, &i.FIndex, &i.FWaiting,
	)
	return i, err
}

func scanSlot(r RowScanner) (resourceSlotRow, error) {
	var i resourceSlotRow
	err := r.Scan(&i.Pool, &i.ID, &i.State, &i.Env, &i.Ticket, &i.Fence, &i.Removing, &i.UpdatedAt)
	return i, err
}

// Each shared query below keeps a leading "-- name: X" line, which
// postgres's TestEveryQueryPrepares and TestNoSQLitePlaceholders check.
const (
	blockingPathExistsSQL = `-- name: BlockingPathExists :one
WITH RECURSIVE reach(id) AS (
  SELECT CAST($2 AS TEXT)
  UNION
  SELECT e.to_id FROM edges e JOIN reach r ON e.from_id = r.id
  WHERE e.kind IN ('blocks','waits_for')
)
SELECT EXISTS (SELECT 1 FROM reach WHERE reach.id = CAST($1 AS TEXT))
`
	deleteEdgeSQL = `-- name: DeleteEdge :execrows
DELETE FROM edges WHERE from_id = $1 AND to_id = $2 AND kind = $3
`
	deleteLabelSQL = `-- name: DeleteLabel :execrows
DELETE FROM labels WHERE ticket_id = $1 AND label = $2
`
	insertCommentSQL = `-- name: InsertComment :one
INSERT INTO comments (ticket_id, author, body, created_at) VALUES ($1, $2, $3, $4)
RETURNING id
`
	insertEdgeSQL = `-- name: InsertEdge :exec
INSERT INTO edges (from_id, to_id, kind, created_at) VALUES ($1, $2, $3, $4)
`
	insertHistorySQL = `-- name: InsertHistory :exec
INSERT INTO history (ticket_id, at, actor, op, revision, diff) VALUES ($1, $2, $3, $4, $5, $6)
`
	insertLabelSQL = `-- name: InsertLabel :execrows
INSERT INTO labels (ticket_id, label) VALUES ($1, $2)
ON CONFLICT DO NOTHING
`
	listEdgesSQL = `-- name: ListEdges :many
SELECT from_id, to_id, kind, created_at FROM edges
WHERE from_id = $1 OR to_id = $1
ORDER BY created_at, from_id, to_id, kind
`
	countChildrenSQL = `-- name: CountChildren :one
SELECT count(*) FROM tickets WHERE parent_id = $1
`
	bumpSeqSQL = `-- name: BumpSeq :one
UPDATE id_seqs SET last = last + 1 WHERE prefix = $1 RETURNING last
`
	startSeqSQL = `-- name: StartSeq :exec
INSERT INTO id_seqs (prefix, last) VALUES ($1, $2)
`
	ticketExistsSQL = `-- name: TicketExists :one
SELECT EXISTS (SELECT 1 FROM tickets WHERE id = $1)
`
	ticketIDsWithPrefixSQL = `-- name: TicketIDsWithPrefix :many
SELECT id FROM tickets WHERE substr(id, 1, length($1)) = $1
`
	addTicketResourceSQL = `-- name: AddTicketResource :exec
INSERT INTO ticket_resources (ticket_id, rkey, rname) VALUES ($1, $2, $3)
ON CONFLICT DO NOTHING
`
	clearTicketResourcesSQL = `-- name: ClearTicketResources :exec
DELETE FROM ticket_resources WHERE ticket_id = $1
`
	deleteResourceCapsSQL = `-- name: DeleteResourceCaps :exec
DELETE FROM resource_caps
`
	deleteResourceProvidersSQL = `-- name: DeleteResourceProviders :exec
DELETE FROM resource_providers
`
	deleteSlotSQL = `-- name: DeleteSlot :exec
DELETE FROM resource_slots WHERE pool = $1 AND id = $2
`
	getSlotSQL = `-- name: GetSlot :one
SELECT pool, id, state, env, ticket, fence, removing, updated_at FROM resource_slots WHERE pool = $1 AND id = $2
`
	insertResourceCapSQL = `-- name: InsertResourceCap :exec
INSERT INTO resource_caps (name, capacity) VALUES ($1, $2)
`
	insertResourceProviderSQL = `-- name: InsertResourceProvider :exec
INSERT INTO resource_providers (name) VALUES ($1)
`
	insertSlotSQL = `-- name: InsertSlot :exec
INSERT INTO resource_slots (pool, id, state, env, updated_at) VALUES ($1, $2, 'ready', $3, $4)
`
	listSlotsSQL = `-- name: ListSlots :many
SELECT pool, id, state, env, ticket, fence, removing, updated_at FROM resource_slots ORDER BY pool, id
`
	markSlotsReleasingSQL = `-- name: MarkSlotsReleasing :exec
UPDATE resource_slots SET state = 'releasing', updated_at = $1
WHERE state = 'held' AND NOT EXISTS (
  SELECT 1 FROM tickets t WHERE t.id = resource_slots.ticket
    AND t.status = 'in_progress' AND t.fence = resource_slots.fence)
`
	providerDemandSQL = `-- name: ProviderDemand :one
SELECT count(*) AS waiting, CAST(coalesce(min(t.created_at), 0) AS BIGINT) AS oldest
FROM tickets t JOIN ticket_resources r ON r.ticket_id = t.id
WHERE t.status = 'open' AND r.rkey = CAST($1 AS TEXT)
`
	providerEmptySQL = `-- name: ProviderEmpty :one
SELECT CAST(CAST(EXISTS (
  SELECT 1 FROM ticket_resources r
  JOIN resource_providers p ON p.name = r.rkey
  WHERE r.ticket_id = $1 AND NOT EXISTS (
    SELECT 1 FROM resource_slots s WHERE s.pool = p.name AND s.state = 'ready')
) AS INT) AS BIGINT) AS is_empty
`
	resourceCapsSQL = `-- name: ResourceCaps :many
SELECT name, capacity FROM resource_caps ORDER BY name
`
	resourceFullSQL = `-- name: ResourceFull :one
SELECT CAST(CAST(EXISTS (
  SELECT 1 FROM ticket_resources r
  JOIN resource_caps c ON c.name = r.rkey OR c.name = r.rname
  WHERE r.ticket_id = $1 AND c.capacity <= (
    SELECT count(*) FROM ticket_resources hr JOIN tickets h ON h.id = hr.ticket_id
    WHERE h.status = 'in_progress' AND h.id <> r.ticket_id AND hr.rkey = r.rkey)
) AS INT) AS BIGINT) AS is_full
`
	resourceUseSQL = `-- name: ResourceUse :many
SELECT r.rkey, count(*) AS held
FROM ticket_resources r JOIN tickets t ON t.id = r.ticket_id
WHERE t.status = 'in_progress'
GROUP BY r.rkey
ORDER BY r.rkey
`
	resourceWaitersSQL = `-- name: ResourceWaiters :many
SELECT t.id, r.rkey
FROM ticket_resources r JOIN tickets t ON t.id = r.ticket_id
WHERE t.status = 'open'
  AND t.defer_until <= $1
  AND t.f_waiting = 0
  AND NOT EXISTS (
    SELECT 1 FROM edges e JOIN tickets b ON b.id = e.to_id
    WHERE e.from_id = t.id AND e.kind IN ('blocks','waits_for')
      AND (b.status <> 'closed' OR (b.kind = 'step' AND b.resolution NOT IN ('done','skipped'))))
ORDER BY r.rkey, t.priority, t.created_at, t.id
`
	resourceWaitingSQL = `-- name: ResourceWaiting :many
SELECT r.rkey, count(*) AS waiting
FROM ticket_resources r JOIN tickets t ON t.id = r.ticket_id
WHERE t.status = 'open'
GROUP BY r.rkey
ORDER BY r.rkey
`
	takeSlotSQL = `-- name: TakeSlot :one
UPDATE resource_slots SET state = 'held', ticket = $1, fence = $2,
  updated_at = $3
WHERE resource_slots.pool = $4 AND resource_slots.id = (
  SELECT s.id FROM resource_slots s WHERE s.pool = $4 AND s.state = 'ready'
  ORDER BY s.updated_at, s.id LIMIT 1)
RETURNING pool, id, state, env, ticket, fence, removing, updated_at
`
	ticketProviderResourcesSQL = `-- name: TicketProviderResources :many
SELECT r.rkey AS name
FROM ticket_resources r
JOIN resource_providers p ON p.name = r.rkey
WHERE r.ticket_id = $1
ORDER BY r.rkey
`
	updateSlotSQL = `-- name: UpdateSlot :exec
UPDATE resource_slots SET
  state = $1, env = $2, ticket = $3,
  fence = $4, removing = $5, updated_at = $6
WHERE pool = $7 AND id = $8
`
	claimWriteTicketSQL = `-- name: ClaimWriteTicket :execrows
UPDATE tickets SET
  status      = $1,
  holder      = $2,
  lease_until = $3,
  fence       = $4,
  revision    = $5,
  updated_at  = $6
WHERE tickets.id = $7 AND tickets.revision = $8
  AND tickets.status IN ('open', 'in_progress')
  AND NOT EXISTS (
    SELECT 1 FROM edges e JOIN tickets b ON b.id = e.to_id
    WHERE e.from_id = tickets.id AND e.kind IN ('blocks','waits_for')
      AND (b.status <> 'closed' OR (b.kind = 'step' AND b.resolution NOT IN ('done','skipped'))))
  -- An open ticket also needs a free slot for each resource (#400), so
  -- two claimers cannot both take the last slot. An in-progress resume
  -- already holds its slots.
  AND (tickets.status = 'in_progress' OR NOT EXISTS (
    SELECT 1 FROM ticket_resources r
    JOIN resource_caps c ON c.name = r.rkey OR c.name = r.rname
    WHERE r.ticket_id = tickets.id AND c.capacity <= (
      SELECT count(*) FROM ticket_resources hr JOIN tickets h ON h.id = hr.ticket_id
      WHERE h.status = 'in_progress' AND h.id <> tickets.id AND hr.rkey = r.rkey)))
  -- And a ready slot of each provider resource (#407).
  AND (tickets.status = 'in_progress' OR NOT EXISTS (
    SELECT 1 FROM ticket_resources r
    JOIN resource_providers p ON p.name = r.rkey
    WHERE r.ticket_id = tickets.id
      AND NOT EXISTS (SELECT 1 FROM resource_slots s WHERE s.pool = p.name AND s.state = 'ready')))
`
	clearTicketMetaSQL = `-- name: ClearTicketMeta :exec
DELETE FROM ticket_meta WHERE ticket_id = $1
`
	expireWriteTicketSQL = `-- name: ExpireWriteTicket :execrows
UPDATE tickets SET
  status      = $1,
  resolution  = $2,
  holder      = $3,
  lease_until = $4,
  fields      = $5,
  revision    = $6,
  updated_at  = $7,
  closed_at   = $8
WHERE id = $9 AND revision = $10
  AND status = 'in_progress' AND lease_until > 0 AND lease_until < $11
`
	expiredLeasesSQL = `-- name: ExpiredLeases :many
SELECT id FROM tickets
WHERE status = 'in_progress' AND lease_until > 0 AND lease_until < $1
ORDER BY id
`
	getTicketSQL = `-- name: GetTicket :one
SELECT id, project, kind, title, body, status, resolution, priority, pool, holder, lease_until, fence, parent_id, defer_until, ephemeral, fields, meta, revision, created_by, created_at, updated_at, closed_at, f_key, f_to, f_state, f_workflow, f_index, f_waiting FROM tickets WHERE id = $1
`
	heartbeatSQL = `-- name: Heartbeat :execrows
UPDATE tickets SET lease_until = $1, updated_at = $2
WHERE id = $3
  AND holder = $4
  AND fence = $5
  AND status = 'in_progress'
`
	heldBySQL = `-- name: HeldBy :many
SELECT id FROM tickets WHERE holder = $1 AND status <> 'closed' ORDER BY id
`
	insertTicketSQL = `-- name: InsertTicket :exec
INSERT INTO tickets (
  id, project, kind, title, body, status, resolution, priority, pool, holder,
  lease_until, fence, parent_id, defer_until, ephemeral, fields, meta,
  revision, created_by, created_at, updated_at, closed_at,
  f_key, f_to, f_state, f_workflow, f_index, f_waiting
) VALUES (
  $1, $2, $3, $4, $5, $6, $7, $8, $9, $10,
  $11, $12, $13, $14, $15, $16, $17,
  $18, $19, $20, $21, $22,
  $23, $24, $25, $26, $27, $28
)
`
	setParentSQL = `-- name: SetParent :exec
UPDATE tickets SET parent_id = $1 WHERE id = $2
`
	writeTicketSQL = `-- name: WriteTicket :execrows
UPDATE tickets SET
  title       = $1,
  body        = $2,
  status      = $3,
  resolution  = $4,
  priority    = $5,
  pool        = $6,
  holder      = $7,
  lease_until = $8,
  fence       = $9,
  defer_until = $10,
  fields      = $11,
  f_key       = $12,
  f_to        = $13,
  f_state     = $14,
  f_workflow  = $15,
  f_index     = $16,
  f_waiting   = $17,
  meta        = $18,
  revision    = $19,
  updated_at  = $20,
  closed_at   = $21
WHERE id = $22 AND revision = $23
`
)

func claimWriteTicket(ctx context.Context, db DBTX, t domain.Ticket, prev int64, now time.Time) (int64, error) {
	return execRows(ctx, db, claimWriteTicketSQL,
		string(t.Status), t.Holder, NS(t.LeaseUntil), t.Fence, t.Revision, NS(now), t.ID, prev)
}

func expireWriteTicket(ctx context.Context, db DBTX, t domain.Ticket, prev int64, at, now time.Time) (int64, error) {
	return execRows(ctx, db, expireWriteTicketSQL,
		string(t.Status), t.Resolution, t.Holder, NS(t.LeaseUntil), string(t.Fields),
		t.Revision, NS(at), NS(t.ClosedAt), t.ID, prev, NS(now))
}

func insertTicket(ctx context.Context, db DBTX, r ticketRow) error {
	return execSQL(ctx, db, insertTicketSQL,
		r.ID, r.Project, r.Kind, r.Title, r.Body, r.Status, r.Resolution, r.Priority, r.Pool, r.Holder,
		r.LeaseUntil, r.Fence, r.ParentID, r.DeferUntil, 0, r.Fields, r.Meta,
		r.Revision, r.CreatedBy, r.CreatedAt, r.UpdatedAt, r.ClosedAt,
		r.FKey, r.FTo, r.FState, r.FWorkflow, r.FIndex, r.FWaiting,
	)
}

func writeTicket(ctx context.Context, db DBTX, t domain.Ticket, cols fieldCols, prev int64, now time.Time) (int64, error) {
	return execRows(ctx, db, writeTicketSQL,
		t.Title, t.Body, string(t.Status), t.Resolution, int64(t.Priority), t.Pool, t.Holder,
		NS(t.LeaseUntil), t.Fence, NS(t.DeferUntil), string(t.Fields),
		cols.key, cols.to, cols.state, cols.workflow, cols.index, cols.waiting,
		string(t.Meta), t.Revision, NS(now), NS(t.ClosedAt), t.ID, prev)
}
