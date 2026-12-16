// Package sqlite is the modernc.org/sqlite store backend (JOB-42). It
// owns its driver, statement cache, query planner hints, FTS5 indexes,
// transactions and connections; it shares store types and core SQL logic
// in internal/ticketstore with the Postgres backend. Schema lives in
// migrations/ (goose).
package sqlite
