package ticketstore

import (
	"context"
	"database/sql"
	"time"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/storage/store"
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

type edgeRow struct {
	FromID    string
	ToID      string
	Kind      string
	CreatedAt int64
}

type labelRow struct {
	TicketID string
	Label    string
}

type resourceCapRow struct {
	Name     string
	Capacity int64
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

type providerDemandRow struct {
	Waiting int64
	Oldest  int64
}

type resourceUseRow struct {
	Rkey string
	Held int64
}

type resourceWaiterRow struct {
	ID   string
	Rkey string
}

type resourceWaitingRow struct {
	Rkey    string
	Waiting int64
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
	Ephemeral  int64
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

func scanMany[T any](ctx context.Context, db DBTX, query string, scan func(*sql.Rows) (T, error), args ...any) ([]T, error) {
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	out := []T{}
	for rows.Next() {
		v, err := scan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

func scanStrings(ctx context.Context, db DBTX, query string, args ...any) ([]string, error) {
	return scanMany(ctx, db, query, func(r *sql.Rows) (string, error) {
		var s string
		return s, r.Scan(&s)
	}, args...)
}

func execRows(ctx context.Context, db DBTX, query string, args ...any) (int64, error) {
	res, err := db.ExecContext(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func scanTicket(r RowScanner) (ticketRow, error) {
	var i ticketRow
	err := r.Scan(
		&i.ID, &i.Project, &i.Kind, &i.Title, &i.Body, &i.Status, &i.Resolution, &i.Priority,
		&i.Pool, &i.Holder, &i.LeaseUntil, &i.Fence, &i.ParentID, &i.DeferUntil, &i.Ephemeral, &i.Fields,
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

const blockingPathExistsSQL = `-- name: BlockingPathExists :one
WITH RECURSIVE reach(id) AS (
  SELECT CAST($2 AS TEXT)
  UNION
  SELECT e.to_id FROM edges e JOIN reach r ON e.from_id = r.id
  WHERE e.kind IN ('blocks','waits_for')
)
SELECT EXISTS (SELECT 1 FROM reach WHERE reach.id = CAST($1 AS TEXT))
`

func blockingPathExists(ctx context.Context, db DBTX, target, start string) (bool, error) {
	var exists bool
	err := db.QueryRowContext(ctx, blockingPathExistsSQL, target, start).Scan(&exists)
	return exists, err
}

const deleteEdgeSQL = `-- name: DeleteEdge :execrows
DELETE FROM edges WHERE from_id = $1 AND to_id = $2 AND kind = $3
`

func deleteEdge(ctx context.Context, db DBTX, fromID, toID, kind string) (int64, error) {
	return execRows(ctx, db, deleteEdgeSQL, fromID, toID, kind)
}

const deleteLabelSQL = `-- name: DeleteLabel :execrows
DELETE FROM labels WHERE ticket_id = $1 AND label = $2
`

func deleteLabel(ctx context.Context, db DBTX, ticketID, label string) (int64, error) {
	return execRows(ctx, db, deleteLabelSQL, ticketID, label)
}

const insertCommentSQL = `-- name: InsertComment :one
INSERT INTO comments (ticket_id, author, body, created_at) VALUES ($1, $2, $3, $4)
RETURNING id
`

func insertComment(ctx context.Context, db DBTX, ticketID, author, body string, createdAt int64) (int64, error) {
	var id int64
	err := db.QueryRowContext(ctx, insertCommentSQL, ticketID, author, body, createdAt).Scan(&id)
	return id, err
}

const insertEdgeSQL = `-- name: InsertEdge :exec
INSERT INTO edges (from_id, to_id, kind, created_at) VALUES ($1, $2, $3, $4)
`

func insertEdge(ctx context.Context, db DBTX, fromID, toID, kind string, createdAt int64) error {
	_, err := db.ExecContext(ctx, insertEdgeSQL, fromID, toID, kind, createdAt)
	return err
}

const insertHistorySQL = `-- name: InsertHistory :exec
INSERT INTO history (ticket_id, at, actor, op, revision, diff) VALUES ($1, $2, $3, $4, $5, $6)
`

func insertHistory(ctx context.Context, db DBTX, ticketID string, at int64, actor, op string, revision int64, diff string) error {
	_, err := db.ExecContext(ctx, insertHistorySQL, ticketID, at, actor, op, revision, diff)
	return err
}

const insertLabelSQL = `-- name: InsertLabel :execrows
INSERT INTO labels (ticket_id, label) VALUES ($1, $2)
ON CONFLICT DO NOTHING
`

func insertLabel(ctx context.Context, db DBTX, ticketID, label string) (int64, error) {
	return execRows(ctx, db, insertLabelSQL, ticketID, label)
}

const listEdgesSQL = `-- name: ListEdges :many
SELECT from_id, to_id, kind, created_at FROM edges
WHERE from_id = $1 OR to_id = $1
ORDER BY created_at, from_id, to_id, kind
`

func listEdges(ctx context.Context, db DBTX, id string) ([]edgeRow, error) {
	return scanMany(ctx, db, listEdgesSQL, func(r *sql.Rows) (edgeRow, error) {
		var e edgeRow
		return e, r.Scan(&e.FromID, &e.ToID, &e.Kind, &e.CreatedAt)
	}, id)
}

const countChildrenSQL = `-- name: CountChildren :one
SELECT count(*) FROM tickets WHERE parent_id = $1
`

func countChildren(ctx context.Context, db DBTX, parent string) (int64, error) {
	var n int64
	err := db.QueryRowContext(ctx, countChildrenSQL, parent).Scan(&n)
	return n, err
}

const bumpSeqSQL = `-- name: BumpSeq :one
UPDATE id_seqs SET last = last + 1 WHERE prefix = $1 RETURNING last
`

func bumpSeq(ctx context.Context, db DBTX, prefix string) (int64, error) {
	var n int64
	err := db.QueryRowContext(ctx, bumpSeqSQL, prefix).Scan(&n)
	return n, err
}

const startSeqSQL = `-- name: StartSeq :exec
INSERT INTO id_seqs (prefix, last) VALUES ($1, $2)
`

func startSeq(ctx context.Context, db DBTX, prefix string, last int64) error {
	_, err := db.ExecContext(ctx, startSeqSQL, prefix, last)
	return err
}

const ticketExistsSQL = `-- name: TicketExists :one
SELECT EXISTS (SELECT 1 FROM tickets WHERE id = $1)
`

func ticketExists(ctx context.Context, db DBTX, id string) (bool, error) {
	var ok bool
	err := db.QueryRowContext(ctx, ticketExistsSQL, id).Scan(&ok)
	return ok, err
}

const ticketIDsWithPrefixSQL = `-- name: TicketIDsWithPrefix :many
SELECT id FROM tickets WHERE substr(id, 1, length($1)) = $1
`

func ticketIDsWithPrefix(ctx context.Context, db DBTX, prefix string) ([]string, error) {
	return scanStrings(ctx, db, ticketIDsWithPrefixSQL, prefix)
}

const addTicketResourceSQL = `-- name: AddTicketResource :exec
INSERT INTO ticket_resources (ticket_id, rkey, rname) VALUES ($1, $2, $3)
ON CONFLICT DO NOTHING
`

func addTicketResource(ctx context.Context, db DBTX, ticketID, rkey, rname string) error {
	_, err := db.ExecContext(ctx, addTicketResourceSQL, ticketID, rkey, rname)
	return err
}

const clearTicketResourcesSQL = `-- name: ClearTicketResources :exec
DELETE FROM ticket_resources WHERE ticket_id = $1
`

func clearTicketResources(ctx context.Context, db DBTX, ticketID string) error {
	_, err := db.ExecContext(ctx, clearTicketResourcesSQL, ticketID)
	return err
}

const deleteResourceCapsSQL = `-- name: DeleteResourceCaps :exec
DELETE FROM resource_caps
`

func deleteResourceCaps(ctx context.Context, db DBTX) error {
	_, err := db.ExecContext(ctx, deleteResourceCapsSQL)
	return err
}

const deleteResourceProvidersSQL = `-- name: DeleteResourceProviders :exec
DELETE FROM resource_providers
`

func deleteResourceProviders(ctx context.Context, db DBTX) error {
	_, err := db.ExecContext(ctx, deleteResourceProvidersSQL)
	return err
}

const deleteSlotSQL = `-- name: DeleteSlot :exec
DELETE FROM resource_slots WHERE pool = $1 AND id = $2
`

func deleteSlot(ctx context.Context, db DBTX, pool, id string) error {
	_, err := db.ExecContext(ctx, deleteSlotSQL, pool, id)
	return err
}

const getSlotSQL = `-- name: GetSlot :one
SELECT pool, id, state, env, ticket, fence, removing, updated_at FROM resource_slots WHERE pool = $1 AND id = $2
`

func getSlotRow(ctx context.Context, db DBTX, pool, id string) (resourceSlotRow, error) {
	return scanSlot(db.QueryRowContext(ctx, getSlotSQL, pool, id))
}

const insertResourceCapSQL = `-- name: InsertResourceCap :exec
INSERT INTO resource_caps (name, capacity) VALUES ($1, $2)
`

func insertResourceCap(ctx context.Context, db DBTX, name string, capacity int64) error {
	_, err := db.ExecContext(ctx, insertResourceCapSQL, name, capacity)
	return err
}

const insertResourceProviderSQL = `-- name: InsertResourceProvider :exec
INSERT INTO resource_providers (name) VALUES ($1)
`

func insertResourceProvider(ctx context.Context, db DBTX, name string) error {
	_, err := db.ExecContext(ctx, insertResourceProviderSQL, name)
	return err
}

const insertSlotSQL = `-- name: InsertSlot :exec
INSERT INTO resource_slots (pool, id, state, env, updated_at) VALUES ($1, $2, 'ready', $3, $4)
`

func insertSlot(ctx context.Context, db DBTX, pool, id, env string, updatedAt int64) error {
	_, err := db.ExecContext(ctx, insertSlotSQL, pool, id, env, updatedAt)
	return err
}

const listSlotsSQL = `-- name: ListSlots :many
SELECT pool, id, state, env, ticket, fence, removing, updated_at FROM resource_slots ORDER BY pool, id
`

func listSlots(ctx context.Context, db DBTX) ([]resourceSlotRow, error) {
	return scanMany(ctx, db, listSlotsSQL, func(r *sql.Rows) (resourceSlotRow, error) {
		return scanSlot(r)
	})
}

const markSlotsReleasingSQL = `-- name: MarkSlotsReleasing :exec
UPDATE resource_slots SET state = 'releasing', updated_at = $1
WHERE state = 'held' AND NOT EXISTS (
  SELECT 1 FROM tickets t WHERE t.id = resource_slots.ticket
    AND t.status = 'in_progress' AND t.fence = resource_slots.fence)
`

func markSlotsReleasing(ctx context.Context, db DBTX, updatedAt int64) error {
	_, err := db.ExecContext(ctx, markSlotsReleasingSQL, updatedAt)
	return err
}

const providerDemandSQL = `-- name: ProviderDemand :one
SELECT count(*) AS waiting, CAST(coalesce(min(t.created_at), 0) AS BIGINT) AS oldest
FROM tickets t JOIN ticket_resources r ON r.ticket_id = t.id
WHERE t.status = 'open' AND r.rkey = CAST($1 AS TEXT)
`

func providerDemand(ctx context.Context, db DBTX, pool string) (providerDemandRow, error) {
	var i providerDemandRow
	err := db.QueryRowContext(ctx, providerDemandSQL, pool).Scan(&i.Waiting, &i.Oldest)
	return i, err
}

const providerEmptySQL = `-- name: ProviderEmpty :one
SELECT CAST(CAST(EXISTS (
  SELECT 1 FROM ticket_resources r
  JOIN resource_providers p ON p.name = r.rkey
  WHERE r.ticket_id = $1 AND NOT EXISTS (
    SELECT 1 FROM resource_slots s WHERE s.pool = p.name AND s.state = 'ready')
) AS INT) AS BIGINT) AS is_empty
`

func providerEmpty(ctx context.Context, db DBTX, id string) (int64, error) {
	var isEmpty int64
	err := db.QueryRowContext(ctx, providerEmptySQL, id).Scan(&isEmpty)
	return isEmpty, err
}

const resourceCapsSQL = `-- name: ResourceCaps :many
SELECT name, capacity FROM resource_caps ORDER BY name
`

func resourceCaps(ctx context.Context, db DBTX) ([]resourceCapRow, error) {
	return scanMany(ctx, db, resourceCapsSQL, func(r *sql.Rows) (resourceCapRow, error) {
		var c resourceCapRow
		return c, r.Scan(&c.Name, &c.Capacity)
	})
}

const resourceFullSQL = `-- name: ResourceFull :one
SELECT CAST(CAST(EXISTS (
  SELECT 1 FROM ticket_resources r
  JOIN resource_caps c ON c.name = r.rkey OR c.name = r.rname
  WHERE r.ticket_id = $1 AND c.capacity <= (
    SELECT count(*) FROM ticket_resources hr JOIN tickets h ON h.id = hr.ticket_id
    WHERE h.status = 'in_progress' AND h.id <> r.ticket_id AND hr.rkey = r.rkey)
) AS INT) AS BIGINT) AS is_full
`

func resourceFull(ctx context.Context, db DBTX, id string) (int64, error) {
	var isFull int64
	err := db.QueryRowContext(ctx, resourceFullSQL, id).Scan(&isFull)
	return isFull, err
}

const resourceUseSQL = `-- name: ResourceUse :many
SELECT r.rkey, count(*) AS held
FROM ticket_resources r JOIN tickets t ON t.id = r.ticket_id
WHERE t.status = 'in_progress'
GROUP BY r.rkey
ORDER BY r.rkey
`

func resourceUseRows(ctx context.Context, db DBTX) ([]resourceUseRow, error) {
	return scanMany(ctx, db, resourceUseSQL, func(r *sql.Rows) (resourceUseRow, error) {
		var u resourceUseRow
		return u, r.Scan(&u.Rkey, &u.Held)
	})
}

const resourceWaitersSQL = `-- name: ResourceWaiters :many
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

func resourceWaiters(ctx context.Context, db DBTX, now int64) ([]resourceWaiterRow, error) {
	return scanMany(ctx, db, resourceWaitersSQL, func(r *sql.Rows) (resourceWaiterRow, error) {
		var w resourceWaiterRow
		return w, r.Scan(&w.ID, &w.Rkey)
	}, now)
}

const resourceWaitingSQL = `-- name: ResourceWaiting :many
SELECT r.rkey, count(*) AS waiting
FROM ticket_resources r JOIN tickets t ON t.id = r.ticket_id
WHERE t.status = 'open'
GROUP BY r.rkey
ORDER BY r.rkey
`

func resourceWaiting(ctx context.Context, db DBTX) ([]resourceWaitingRow, error) {
	return scanMany(ctx, db, resourceWaitingSQL, func(r *sql.Rows) (resourceWaitingRow, error) {
		var w resourceWaitingRow
		return w, r.Scan(&w.Rkey, &w.Waiting)
	})
}

const takeSlotSQL = `-- name: TakeSlot :one
UPDATE resource_slots SET state = 'held', ticket = $1, fence = $2,
  updated_at = $3
WHERE resource_slots.pool = $4 AND resource_slots.id = (
  SELECT s.id FROM resource_slots s WHERE s.pool = $4 AND s.state = 'ready'
  ORDER BY s.updated_at, s.id LIMIT 1)
RETURNING pool, id, state, env, ticket, fence, removing, updated_at
`

func takeSlot(ctx context.Context, db DBTX, ticket string, fence, updatedAt int64, pool string) (resourceSlotRow, error) {
	return scanSlot(db.QueryRowContext(ctx, takeSlotSQL, ticket, fence, updatedAt, pool))
}

const ticketProviderResourcesSQL = `-- name: TicketProviderResources :many
SELECT r.rkey AS name
FROM ticket_resources r
JOIN resource_providers p ON p.name = r.rkey
WHERE r.ticket_id = $1
ORDER BY r.rkey
`

func ticketProviderResources(ctx context.Context, db DBTX, id string) ([]string, error) {
	return scanStrings(ctx, db, ticketProviderResourcesSQL, id)
}

const updateSlotSQL = `-- name: UpdateSlot :exec
UPDATE resource_slots SET
  state = $1, env = $2, ticket = $3,
  fence = $4, removing = $5, updated_at = $6
WHERE pool = $7 AND id = $8
`

func updateSlot(ctx context.Context, db DBTX, r resourceSlotRow, updatedAt int64) error {
	_, err := db.ExecContext(ctx, updateSlotSQL, r.State, r.Env, r.Ticket, r.Fence, r.Removing, updatedAt, r.Pool, r.ID)
	return err
}

const claimWriteTicketSQL = `-- name: ClaimWriteTicket :execrows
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

func claimWriteTicket(ctx context.Context, db DBTX, t domain.Ticket, prev int64, now time.Time) (int64, error) {
	return execRows(ctx, db, claimWriteTicketSQL,
		string(t.Status), t.Holder, NS(t.LeaseUntil), t.Fence, t.Revision, NS(now), t.ID, prev)
}

const clearTicketMetaSQL = `-- name: ClearTicketMeta :exec
DELETE FROM ticket_meta WHERE ticket_id = $1
`

func clearTicketMeta(ctx context.Context, db DBTX, ticketID string) error {
	_, err := db.ExecContext(ctx, clearTicketMetaSQL, ticketID)
	return err
}

const expireWriteTicketSQL = `-- name: ExpireWriteTicket :execrows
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

func expireWriteTicket(ctx context.Context, db DBTX, t domain.Ticket, prev int64, at, now time.Time) (int64, error) {
	return execRows(ctx, db, expireWriteTicketSQL,
		string(t.Status), t.Resolution, t.Holder, NS(t.LeaseUntil), string(t.Fields),
		t.Revision, NS(at), NS(t.ClosedAt), t.ID, prev, NS(now))
}

const expiredLeasesSQL = `-- name: ExpiredLeases :many
SELECT id FROM tickets
WHERE status = 'in_progress' AND lease_until > 0 AND lease_until < $1
ORDER BY id
`

func expiredLeases(ctx context.Context, db DBTX, now int64) ([]string, error) {
	return scanStrings(ctx, db, expiredLeasesSQL, now)
}

const getTicketSQL = `-- name: GetTicket :one
SELECT id, project, kind, title, body, status, resolution, priority, pool, holder, lease_until, fence, parent_id, defer_until, ephemeral, fields, meta, revision, created_by, created_at, updated_at, closed_at, f_key, f_to, f_state, f_workflow, f_index, f_waiting FROM tickets WHERE id = $1
`

func getTicket(ctx context.Context, db DBTX, id string) (ticketRow, error) {
	return scanTicket(db.QueryRowContext(ctx, getTicketSQL, id))
}

const heartbeatSQL = `-- name: Heartbeat :execrows
UPDATE tickets SET lease_until = $1, updated_at = $2
WHERE id = $3
  AND holder = $4
  AND fence = $5
  AND status = 'in_progress'
`

func heartbeat(ctx context.Context, db DBTX, c store.Claim, now int64) (int64, error) {
	return execRows(ctx, db, heartbeatSQL, NS(c.LeaseUntil), now, c.TicketID, c.Holder, c.Fence)
}

const heldBySQL = `-- name: HeldBy :many
SELECT id FROM tickets WHERE holder = $1 AND status <> 'closed' ORDER BY id
`

func heldBy(ctx context.Context, db DBTX, holder string) ([]string, error) {
	return scanStrings(ctx, db, heldBySQL, holder)
}

const insertTicketSQL = `-- name: InsertTicket :exec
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

func insertTicket(ctx context.Context, db DBTX, r ticketRow) error {
	_, err := db.ExecContext(ctx, insertTicketSQL,
		r.ID, r.Project, r.Kind, r.Title, r.Body, r.Status, r.Resolution, r.Priority, r.Pool, r.Holder,
		r.LeaseUntil, r.Fence, r.ParentID, r.DeferUntil, r.Ephemeral, r.Fields, r.Meta,
		r.Revision, r.CreatedBy, r.CreatedAt, r.UpdatedAt, r.ClosedAt,
		r.FKey, r.FTo, r.FState, r.FWorkflow, r.FIndex, r.FWaiting,
	)
	return err
}

const setParentSQL = `-- name: SetParent :exec
UPDATE tickets SET parent_id = $1 WHERE id = $2
`

func setParent(ctx context.Context, db DBTX, parentID sql.NullString, id string) error {
	_, err := db.ExecContext(ctx, setParentSQL, parentID, id)
	return err
}

const writeTicketSQL = `-- name: WriteTicket :execrows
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

func writeTicket(ctx context.Context, db DBTX, t domain.Ticket, cols fieldCols, prev int64, now time.Time) (int64, error) {
	return execRows(ctx, db, writeTicketSQL,
		t.Title, t.Body, string(t.Status), t.Resolution, int64(t.Priority), t.Pool, t.Holder,
		NS(t.LeaseUntil), t.Fence, NS(t.DeferUntil), string(t.Fields),
		cols.key, cols.to, cols.state, cols.workflow, cols.index, cols.waiting,
		string(t.Meta), t.Revision, NS(now), NS(t.ClosedAt), t.ID, prev)
}
