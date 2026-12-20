package writeback

import (
	"context"
	"errors"
	"fmt"
)

// ErrInvalidTransition 表示变更合并遇到非法状态转移。
var ErrInvalidTransition = errors.New("writeback: invalid mutation transition")

// MutationKind 表示单行持久化变更种类。
type MutationKind uint8

const (
	KindNone   MutationKind = iota
	KindInsert              // INSERT
	KindUpdate              // UPDATE（仅脏列）
	KindDelete              // DELETE
	KindUpsert              // INSERT ... ON DUPLICATE KEY UPDATE（幂等整行覆盖）
)

// String 返回便于日志排查的变更种类名称。
func (k MutationKind) String() string {
	switch k {
	case KindNone:
		return "NONE"
	case KindInsert:
		return "INSERT"
	case KindUpdate:
		return "UPDATE"
	case KindDelete:
		return "DELETE"
	case KindUpsert:
		return "UPSERT"
	default:
		return fmt.Sprintf("MutationKind(%d)", uint8(k))
	}
}

// Field 描述一个可持久化 MySQL 列的元数据。
type Field struct {
	BitIndex int
	Column   string
	IsPK     bool
}

// Schema 描述一张数据库表的字段清单（支持单主键与复合主键）。
type Schema struct {
	Table    string
	PKFields []Field // 主键列（按声明顺序排列，支持复合主键）
	Fields   []Field // 全部列（按 BitIndex 升序排列）
}

// Entity 是由 cmd/dirtygen 生成的持久化实体必须实现的最小接口。
type Entity interface {
	Table() string
	PrimaryKey() string
	// PKValues 返回与 Schema.PKFields 一一对应的强类型主键值。
	PKValues() []any
	Schema() *Schema
	Dirty() BitSet
	ClearDirty()
	// Snapshot 生成不可变全量字段快照（与 Schema.Fields 下标一一对应）。
	Snapshot() ([]any, error)
	// ChangedValues 仅拷贝 mask 置脏位对应的不可变字段值（按 BitIndex 升序）。
	ChangedValues(mask BitSet) ([]any, error)
}

// Mutation 是一次已冻结、跨 goroutine 只读安全的回写变更记录。
type Mutation struct {
	Table    string
	PK       string
	PKValues []any // 与 Schema.PKFields 一一对应的强类型主键值；为空时回退使用 PK
	Key      EntityKey
	Kind     MutationKind
	Retry    bool
	Dirty    BitSet
	Schema   *Schema
	// Values 当 Kind==KindUpdate && !Retry 时仅包含 Dirty 置脏列的值（与置脏 BitIndex 升序对齐）；
	// 其余情况（KindInsert/KindUpsert/Retry）包含 Schema.Fields 的全量值快照。
	Values []any
	// Seq 用于 Ack 回流时核对是否匹配当前在途提交（防止旧 Ack 误消费新状态）。
	Seq uint64
}

// EntityKey 是表名与主键组成的全局唯一标识。
type EntityKey struct {
	Table string
	PK    string
}

// String 返回 "table:pk" 格式的可读键。
func (k EntityKey) String() string {
	return k.Table + ":" + k.PK
}

// Ack 是 Writer 完成后回传给所属实体的结果通知。
type Ack struct {
	Key   EntityKey
	Kind  MutationKind
	Seq   uint64
	Retry bool
	Err   error
}

// Backend 是 MySQL 批写执行后端接口（生产用 mysql.Backend，单测可注入假实现）。
type Backend interface {
	Name() string
	ExecuteBatch(ctx context.Context, muts []Mutation) ([]error, error)
}

// Coalesce 实现写操作状态合并机。
//
// 合并规则：
//   - None + X        -> X
//   - Insert + Update -> Insert
//   - Insert + Delete -> None（抵消，无需落库）
//   - Update + Update -> Update
//   - Update + Delete -> Delete
//   - Delete + Insert -> Upsert（防先删后建主键冲突）
//   - Upsert + Update -> Upsert
//   - Upsert + Delete -> Delete
//   - Insert + Insert / Delete + Update / Delete + Delete 返回 ErrInvalidTransition。
func Coalesce(existing, incoming MutationKind) (MutationKind, error) {
	if existing == KindNone {
		return incoming, nil
	}
	if incoming == KindNone {
		return existing, nil
	}

	switch existing {
	case KindInsert:
		switch incoming {
		case KindUpdate:
			return KindInsert, nil
		case KindDelete:
			return KindNone, nil
		case KindUpsert:
			return KindUpsert, nil
		case KindInsert:
			return KindInsert, fmt.Errorf("%w: %s + %s", ErrInvalidTransition, existing, incoming)
		}
	case KindUpdate:
		switch incoming {
		case KindUpdate:
			return KindUpdate, nil
		case KindDelete:
			return KindDelete, nil
		case KindInsert, KindUpsert:
			return KindUpsert, nil
		}
	case KindDelete:
		switch incoming {
		case KindInsert, KindUpsert:
			return KindUpsert, nil
		case KindUpdate, KindDelete:
			return KindDelete, fmt.Errorf("%w: %s + %s", ErrInvalidTransition, existing, incoming)
		}
	case KindUpsert:
		switch incoming {
		case KindUpdate:
			return KindUpsert, nil
		case KindDelete:
			return KindDelete, nil
		case KindInsert, KindUpsert:
			return KindUpsert, nil
		}
	}

	return existing, fmt.Errorf("%w: %s + %s", ErrInvalidTransition, existing, incoming)
}

// RetryKind 定义重试时的幂等降级策略：
// Insert/Update 失败或超时后不确定 DB 是否已写入，统一降级为幂等 Upsert。
func RetryKind(kind MutationKind) MutationKind {
	if kind == KindInsert || kind == KindUpdate {
		return KindUpsert
	}
	return kind
}
