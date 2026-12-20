// Package mysql provides a MySQL writeback.Backend implementation that sorts
// mutations by (table, pk) to reduce InnoDB deadlocks and buckets UPDATE
// statements by dirty bitmask to reuse prepared SQL statements within a
// transaction.
package mysql
