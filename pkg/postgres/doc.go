// Package postgres provides a zero-dependency PostgreSQL writeback.Backend
// built purely on database/sql. Bring any standard driver such as pgx/v5/stdlib
// or lib/pq.
//
// Mutations are sorted by (table, pk) to reduce lock contention, UPDATE
// statements are bucketed by dirty bitmask to reuse prepared SQL, and retries
// downgrade to idempotent INSERT ... ON CONFLICT DO UPDATE statements.
package postgres
