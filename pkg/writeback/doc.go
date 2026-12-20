// Package writeback provides a zero-dependency, storage-agnostic write-back
// coalescing engine for stateful Go services.
//
// It tracks field-level dirtiness with an arbitrary-width BitSet, coalesces
// repeated mutations into a compact state machine (Insert/Update/Delete/Upsert),
// and flushes immutable snapshots through a sharded, backpressured batch writer
// with barrier synchronization for safe entity shutdown.
package writeback
