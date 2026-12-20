# writeback

[English](README.md) | 简体中文

[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![Go Version](https://img.shields.io/badge/go-1.26+-00ADD8.svg)](go.mod)

**轻量级 Go 异步合并回写（Write-Back Coalescing）引擎。**

`writeback` 面向有状态服务（如游戏服、Actor/分片系统、内存计算节点），通过任意宽度的 **`BitSet` 脏位图** 追踪字段级变更，利用 **`Coalesce` 合并状态机** 压缩高频抖动写，再经由 **按主键分片、带背压与 `Barrier` 屏障的 `ShardedWriter`** 异步批量落库。

核心包 `pkg/writeback` **零外部依赖（仅 Go 标准库）**，可与 [`github.com/espen7/shard`](https://github.com/espen7/shard) 等分片运行时搭配使用，也可独立接入任何单协程或串行化的内存模型。

---

## 核心特性

- **零外部依赖核心**：`pkg/writeback` 仅使用标准库；MySQL 驱动隔离在可选的 `pkg/mysql`。
- **任意列宽 `BitSet`**：突破 64 列限制，规范化 `Key()` 自动去除尾部零 word，确保等价位图落入同一分桶。
- **只拷脏列，消除冗余快照**：正常 `KindUpdate && !Retry` 仅调用 `entity.ChangedValues(mask)` 拷贝置脏列；只有 `KindInsert`、`KindUpsert` 或失败重试时才调用 `Snapshot()`。
- **失败重试取最新内存态**：收到失败 `Ack` 后不重试过期快照，而是回到所属内存权威源以最新状态降级为幂等 `KindUpsert`（`INSERT ... ON DUPLICATE KEY UPDATE`）。
- **复合主键与多编码延迟序列化（`cmd/dirtygen`）**：支持单主键与复合主键 `db:"col,pk"`（生成 `PKFields` 与强类型 `PKValues()`），支持 `codec:"json"`、`codec:"binary"`（标准库 `encoding.BinaryMarshaler`）与 `codec:"proto"`（`google.golang.org/protobuf/proto.Marshal`）。
- **安全排空屏障 `Barrier`**：`ShardedWriter.Barrier(ctx, key)` 保证同步兜底写之前，该分片队列里此前提交的旧 `UPDATE` 一定先执行完毕，杜绝乱序覆盖。
- **MySQL 与 PostgreSQL 双后端（`pkg/mysql`、`pkg/postgres`）**：同批内按 `(table, pk)` 升序排序降低死锁概率，并按 `(table, kind, dirtyMask)` 分桶复用 `PreparedStatement`（`ON DUPLICATE KEY UPDATE` / `ON CONFLICT (...) DO UPDATE`）；`pkg/postgres` 仅依赖标准库 `database/sql`。
- **可插拔可观测钩子**：`Options.Metrics`（默认 `NoopMetrics`）上报批写耗时、批次大小、错误与背压满事件。

---

## 状态图与数据流

### 1. `Coalesce` 写操作合并状态机

```mermaid
stateDiagram-v2
    [*] --> KindNone
    KindNone --> KindInsert: Insert
    KindNone --> KindUpdate: Update
    KindNone --> KindDelete: Delete
    KindNone --> KindUpsert: Upsert

    KindInsert --> KindInsert: Update（未落库，保持全量新增）
    KindInsert --> KindNone: Delete（抵消，零 DB 操作）
    KindInsert --> KindUpsert: Upsert

    KindUpdate --> KindUpdate: Update（stagedDirty.Or 合并位图）
    KindUpdate --> KindDelete: Delete（清脏位直接删）
    KindUpdate --> KindUpsert: Insert / Upsert

    KindDelete --> KindUpsert: Insert / Upsert（防先删后建冲突）

    KindUpsert --> KindUpsert: Update / Insert / Upsert
    KindUpsert --> KindDelete: Delete

    note right of KindInsert
        非法转移（返回 ErrInvalidTransition）：
        Insert + Insert
        Delete + Update
        Delete + Delete
    end note
```

### 2. 单条实体（`entry`）回写生命周期状态图

```mermaid
stateDiagram-v2
    [*] --> Clean: Track(entity)
    Clean --> Staged: SetXxx / MutateXxx / Insert / Delete
    Staged --> Staged: Flush 前继续合并 Coalesce
    Staged --> InFlight: Flush 冻结 Mutation 并入分片 chan
    InFlight --> InFlightWithStaged: 在途期间又被修改（单飞保序）
    InFlight --> Clean: ApplyAck 成功且无 staged
    InFlightWithStaged --> Staged: ApplyAck 成功（下轮发出新 staged）
    InFlight --> RetryPending: ApplyAck 失败（RetryKind 降级 Upsert）
    InFlightWithStaged --> RetryPending: ApplyAck 失败且 staged != Delete
    InFlightWithStaged --> StagedDelete: ApplyAck 失败且 staged == Delete（跳过旧重试）
    RetryPending --> InFlight: Flush 取最新内存态发幂等 Upsert
    StagedDelete --> InFlight: Flush 发 Delete
    Clean --> [*]: 已删除且无在途操作（pruneIfIdle）
```

### 3. 主链路数据流

```mermaid
flowchart LR
    A["业务协程：SetXxx / MutateXxx"] --> B["Entity.dirty (BitSet)"]
    B --> C["Store.Flush(writer)：冻结 Mutation"]
    C --> D["ShardedWriter：FNV-1a 分片"]
    D --> E["Backend.ExecuteBatch：排序 + 分桶 SQL"]
    E --> F["OnAck 回流：Store.ApplyAck"]
    C -. "背压 ErrQueueFull" .-> B
```

---

## 命名与关键字来源说明

本库的公开命名刻意对齐主流 Go 与分布式存储开源生态，避免自定义黑话缩写：

| 关键字 / 概念 | 参考来源 | 选型原因 |
| --- | --- | --- |
| **`Mutation` / `MutationKind`** | **Google Cloud Spanner Go SDK**（[`spanner.Mutation`](https://pkg.go.dev/cloud.google.com/go/spanner#Mutation)）、Ent、CockroachDB、GraphQL | 精确表达“已冻结、跨协程只读、待批量提交到存储层的单行变更记录” |
| **`KindInsert` / `KindUpdate` / `KindDelete` / `KindUpsert`** | SQL / KV 通用 CRUD 语义 | 与 `MutationKind` 配合避免 `Op` 前缀冗余 |
| **`Coalesce`** | 存储引擎通用术语（Write Coalescing） | 直观表达“将同一主键的多笔写合并压缩为更少操作” |
| **`BitSet`** | Go 开源位图库（如 `bits-and-blooms/bitset`）与 `Has` / `Or` 方法约定 | 标准集合/位运算术语，可读性强 |
| **`Write-Back`（`writeback`）** | 缓存与操作系统存储体系经典术语 | 对照 Write-Through，准确描述“先改内存、后异步合并回写” |
| **`Barrier`** | 并发编程 / 数据库写屏障术语 | 明确表达“排空分片队列中先序写入”的语义 |

---

## 目录结构

```text
writeback/
├── pkg/
│   ├── writeback/       # 零外部依赖核心（BitSet / Mutation / Coalesce / Store / ShardedWriter / Metrics）
│   ├── mysql/           # 可选 MySQL Backend + 事务分桶 SQLExecutor
│   └── postgres/        # 零驱动依赖 PostgreSQL Backend（database/sql、$1..$N、ON CONFLICT）
├── cmd/
│   └── dirtygen/        # go/ast 代码生成器（单/复合主键 + json/binary/proto 延迟编码）
├── examples/
│   └── basic/           # 可运行演示（UserProfile + 复合主键/BinaryMarshaler 的 BagItem）
├── LICENSE              # Apache License 2.0
└── Makefile
```

---

## 安装

环境要求：**Go 1.26+**

```bash
go get github.com/espen7/writeback
```

---

## 快速开始

### 1. 定义实体并使用 `dirtygen` 生成代码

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

运行 `go generate ./...` 生成 `SetName` / `SetLevel` / `SetGold`、`MutateSettings`、`Snapshot`、`ChangedValues` 与共享 `Schema`。

### 2. 接入 `Store` + `ShardedWriter` + `mysql.Backend`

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

运行内置演示（零外部数据库依赖）：

```bash
go run ./examples/basic
```

### 3. 与 `github.com/espen7/shard` 协作提示

- 每个 `shard` 实体在其串行 `EntityHandler` 内独占一个 `writeback.Store`。
- `OnAck` 不要直接调用 `store.ApplyAck()`，应投递到该实体私有的轻量队列，由实体处理消息前或 Tick 时非阻塞排空。
- 实体 `cleanup` 强刷超时兜底前，先调用 `writer.Barrier(ctx, key)`，再使用 `store.BuildSyncFallback()` 同步写入最新态。

---

## 基准测试（Benchmark）

以下为内存热路径与 SQL 编译实测数据（`darwin/arm64`，Apple M6，`go test -run=^$ -bench=. -benchmem ./pkg/...`，不含数据库网络 RTT）：

| 基准项 | 耗时 | 内存分配 | 分配次数 |
| --- | ---: | ---: | ---: |
| `BenchmarkCoalesce` | `0.84 ns/op` | `0 B/op` | `0 allocs/op` |
| `BenchmarkBitSetSetAndKey`（128 位） | `28.60 ns/op` | `96 B/op` | `2 allocs/op` |
| `ChangedValues`（仅改标量列） | **`7.77 ns/op`** | **`16 B/op`** | **`1 allocs/op`** |
| `FullSnapshot`（含 JSON 序列化） | `248.10 ns/op` | `224 B/op` | `10 allocs/op` |
| `BenchmarkExecuteBatch100SameMask`（100 行排序 + 分桶 + SQL） | `22.63 µs/op` | `87,548 B/op` | `327 allocs/op` |

仅修改标量列时，`ChangedValues` 相比全量 JSON 快照**快约 32 倍、少分配 14 倍内存**。

---

## 构建与测试

```bash
make fmt        # gofmt -s -w .
make vet        # go vet ./...
make test       # go test -race -count=1 ./...
make build      # go build ./...
make generate   # go generate ./...
```

---

## 许可证

本项目基于 [Apache License 2.0](LICENSE) 开源。
