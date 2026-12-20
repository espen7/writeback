# writeback

English | [简体中文](README.zh-CN.md)

[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![Go Version](https://img.shields.io/badge/go-1.26+-00ADD8.svg)](go.mod)

**A lightweight Go write-back coalescing engine for stateful services.**

`writeback` tracks field-level dirtiness with an arbitrary-width **`BitSet`**, compacts repeated mutations through a **`Coalesce` state machine**, and flushes immutable snapshots via a **key-sharded, backpressured `ShardedWriter`** with barrier synchronization.

The core package (`pkg/writeback`) has **zero external dependencies (Go standard library only)**. It pairs naturally with sharded runtimes such as [`github.com/espen7/shard`](https://github.com/espen7/shard), or can be used standalone in any single-writer / sequential in-memory model.

---

## Features

- **Zero-dependency core**: `pkg/writeback` uses only the Go standard library; the MySQL driver lives exclusively in the optional `pkg/mysql` package.
- **Arbitrary-width `BitSet`**: Supports more than 64 columns. `Key()` strips trailing zero words so semantically equivalent masks always land in the same bucket.
- **Dirty-only copying**: Normal `KindUpdate && !Retry` paths only copy dirty columns via `entity.ChangedValues(mask)`; full `Snapshot()` is taken only for `KindInsert`, `KindUpsert`, or retry fallbacks.
- **Latest-state idempotent retries**: Failed `Ack` events do not replay stale snapshots. Instead, retries pull the latest in-memory state from the authoritative owner and downgrade to idempotent `KindUpsert` (`INSERT ... ON DUPLICATE KEY UPDATE`).
- **Composite primary keys & multi-codec codegen (`cmd/dirtygen`)**: Supports single and composite `db:"col,pk"` keys (`PKFields` + typed `PKValues()`), plus lazy encoding via `codec:"json"`, `codec:"binary"` (`encoding.BinaryMarshaler`), and `codec:"proto"` (`google.golang.org/protobuf/proto.Marshal`).
- **Ordered shutdown with `Barrier`**: `ShardedWriter.Barrier(ctx, key)` drains all prior mutations in that shard before a synchronous fallback write executes, preventing stale `UPDATE`s from overwriting newer `UPSERT`s.
- **MySQL & PostgreSQL backends (`pkg/mysql`, `pkg/postgres`)**: Both sort each batch by `(table, pk)` to reduce lock deadlocks and bucket `UPDATE` statements by `(table, kind, dirtyMask)` to reuse prepared SQL statements inside one transaction (`ON DUPLICATE KEY UPDATE` / `ON CONFLICT (...) DO UPDATE`). `pkg/postgres` uses only `database/sql` with zero extra driver dependencies.
- **Pluggable metrics hook**: `Options.Metrics` (defaults to `NoopMetrics`) reports batch latency, batch size, errors, and backpressure (`OnQueueFull`) events.

---

## State Diagrams & Data Flow

### 1. `Coalesce` Mutation State Machine

```mermaid
stateDiagram-v2
    [*] --> KindNone
    KindNone --> KindInsert: Insert
    KindNone --> KindUpdate: Update
    KindNone --> KindDelete: Delete
    KindNone --> KindUpsert: Upsert

    KindInsert --> KindInsert: Update (not persisted yet; stays full Insert)
    KindInsert --> KindNone: Delete (cancels out; zero DB ops)
    KindInsert --> KindUpsert: Upsert

    KindUpdate --> KindUpdate: Update (stagedDirty.Or merges bits)
    KindUpdate --> KindDelete: Delete (clears dirty bits)
    KindUpdate --> KindUpsert: Insert / Upsert

    KindDelete --> KindUpsert: Insert / Upsert (avoids delete+insert conflict)

    KindUpsert --> KindUpsert: Update / Insert / Upsert
    KindUpsert --> KindDelete: Delete

    note right of KindInsert
        Invalid transitions (ErrInvalidTransition):
        Insert + Insert
        Delete + Update
        Delete + Delete
    end note
```

### 2. Per-Entity Write-Back Lifecycle

```mermaid
stateDiagram-v2
    [*] --> Clean: Track(entity)
    Clean --> Staged: SetXxx / MutateXxx / Insert / Delete
    Staged --> Staged: Coalesce further writes before Flush
    Staged --> InFlight: Flush freezes Mutation into shard channel
    InFlight --> InFlightWithStaged: Mutated while in flight (single-flight order)
    InFlight --> Clean: ApplyAck OK (no staged changes)
    InFlightWithStaged --> Staged: ApplyAck OK (next Flush sends staged)
    InFlight --> RetryPending: ApplyAck error (RetryKind -> Upsert)
    InFlightWithStaged --> RetryPending: ApplyAck error (staged != Delete)
    InFlightWithStaged --> StagedDelete: ApplyAck error (staged == Delete; skip stale retry)
    RetryPending --> InFlight: Flush snapshots latest state as Upsert
    StagedDelete --> InFlight: Flush sends Delete
    Clean --> [*]: Deleted and idle (pruneIfIdle)
```

### 3. Main Data Flow

```mermaid
flowchart LR
    A["Owner goroutine: SetXxx / MutateXxx"] --> B["Entity.dirty (BitSet)"]
    B --> C["Store.Flush(writer): freeze Mutation"]
    C --> D["ShardedWriter: FNV-1a shard by key"]
    D --> E["Backend.ExecuteBatch: sort + bucket SQL"]
    E --> F["OnAck callback: Store.ApplyAck"]
    C -. "ErrQueueFull backpressure" .-> B
```

---

## Naming & Terminology Attribution

Public names follow established Go and distributed-storage conventions instead of custom abbreviations:

| Term / Identifier | Inspiration / Reference | Rationale |
| --- | --- | --- |
| **`Mutation` / `MutationKind`** | **Google Cloud Spanner Go SDK** ([`spanner.Mutation`](https://pkg.go.dev/cloud.google.com/go/spanner#Mutation)), Ent, CockroachDB, GraphQL | Clearly models an immutable, single-row change ready to be batched to storage |
| **`KindInsert` / `KindUpdate` / `KindDelete` / `KindUpsert`** | Standard SQL / KV CRUD verbs | Avoids redundant `Op` prefixes alongside `MutationKind` |
| **`Coalesce`** | Storage engine write coalescing | Expresses collapsing multiple writes on the same key into fewer operations |
| **`BitSet`** | Go bitset libraries (e.g. `bits-and-blooms/bitset`) with `Has` / `Or` | Idiomatic bit/set terminology |
| **`writeback`** | Classic cache & OS storage terminology | Contrasts with write-through: mutate in memory, flush asynchronously |
| **`Barrier`** | Concurrency / storage write barriers | Drains earlier writes in a shard before fallback operations |

---

## Layout

```text
writeback/
├── pkg/
│   ├── writeback/       # Zero-dependency core (BitSet, Mutation, Coalesce, Store, ShardedWriter, Metrics)
│   ├── mysql/           # Optional MySQL Backend + transactional bucketed SQLExecutor
│   └── postgres/        # Zero-dependency PostgreSQL Backend (database/sql, $1..$N, ON CONFLICT)
├── cmd/
│   └── dirtygen/        # go/ast code generator (single/composite PK + json/binary/proto codecs)
├── examples/
│   └── basic/           # Runnable example (UserProfile + composite-PK BagItem with BinaryMarshaler)
├── LICENSE              # Apache License 2.0
└── Makefile
```

---

## Installation

Requires **Go 1.26+**.

```bash
go get github.com/espen7/writeback
```

---

## Quick Start

### 1. Define an Entity and Run `dirtygen`

```go
package model

import "github.com/espen7/writeback/pkg/writeback"

//go:generate go run github.com/espen7/writeback/cmd/dirtygen -type=UserProfile

type UserSettings struct {
	SoundOn bool             `json:"sound_on"`
	Tags    []string         `json:"tags,omitempty"`
	Counts  map[string]int64 `json:"counts,omitempty"`
}

//writeback:entity table=user_profile
type UserProfile struct {
	userID   int64        `db:"user_id,pk"`
	name     string       `db:"name"`
	level    int32        `db:"level"`
	gold     int64        `db:"gold"`
	settings UserSettings `db:"settings" codec:"json"`

	dirty writeback.BitSet
}
```

Run `go generate ./...` to generate `SetName`, `SetLevel`, `SetGold`, `MutateSettings`, `Snapshot`, `ChangedValues`, and the shared `Schema`.

### 2. Wire `Store`, `ShardedWriter`, and `mysql.Backend`

```go
db, err := mysql.Open(ctx, mysql.Config{DSN: dsn})
// ...
backend := mysql.NewBackend(mysql.NewSQLExecutor(db))

ackCh := make(chan writeback.Ack, 64)
writer := writeback.NewShardedWriter(ctx, backend, writeback.Options{
	Shards:       4,
	QueueSize:    256,
	BatchSize:    64,
	FlushTimeout: 20 * time.Millisecond,
	OnAck:        func(ack writeback.Ack) { ackCh <- ack },
})
defer writer.Close()

store := writeback.NewStore(nil, 32)
store.Track(user)

user.SetLevel(10)
user.MutateSettings(func(s *UserSettings) {
	s.Tags = append(s.Tags, "vip")
})
_, _ = store.Flush(writer)
```

Run the self-contained example (no external database needed):

```bash
go run ./examples/basic
```

### 3. Integration Notes for `github.com/espen7/shard`

- Keep one `writeback.Store` exclusively owned by each sequential `shard` entity.
- Do not call `store.ApplyAck()` directly from `Options.OnAck`; route ACKs into a lightweight per-entity queue and drain them inside the entity's sequential loop or tick handler.
- Before executing a synchronous fallback on entity shutdown timeout, call `writer.Barrier(ctx, key)` and then flush `store.BuildSyncFallback()`.

---

## Benchmarks

In-memory compilation and hot-path benchmarks (`darwin/arm64`, Apple M6, `go test -run=^$ -bench=. -benchmem ./pkg/...`, excluding database network RTT):

| Benchmark | Latency | Memory | Allocs |
| --- | ---: | ---: | ---: |
| `BenchmarkCoalesce` | `0.84 ns/op` | `0 B/op` | `0 allocs/op` |
| `BenchmarkBitSetSetAndKey` (128-bit) | `28.60 ns/op` | `96 B/op` | `2 allocs/op` |
| `ChangedValues` (scalar-only dirty update) | **`7.77 ns/op`** | **`16 B/op`** | **`1 allocs/op`** |
| `FullSnapshot` (includes JSON marshal) | `248.10 ns/op` | `224 B/op` | `10 allocs/op` |
| `BenchmarkExecuteBatch100SameMask` (100 rows sort + bucket + SQL) | `22.63 µs/op` | `87,548 B/op` | `327 allocs/op` |

On a scalar-only update, dirty-only copying is **~32x faster** with **14x less allocation** than taking a full JSON snapshot.

---

## Build & Test

```bash
make fmt        # gofmt -s -w .
make vet        # go vet ./...
make test       # go test -race -count=1 ./...
make build      # go build ./...
make generate   # go generate ./...
```

---

## License

Licensed under the [Apache License 2.0](LICENSE).
