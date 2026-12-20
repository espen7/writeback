package writeback

import (
	"errors"
	"fmt"
	"log/slog"
)

// ErrQueueFull 表示异步 Writer 通道已满，Store 应保留脏状态等待下次 Flush 继续合并。
var ErrQueueFull = errors.New("writeback: writer queue full")

// Submitter 定义 Store 向异步 Writer 投递 Mutation 的最小接口。
type Submitter interface {
	TrySubmit(mut Mutation) error
}

type entry struct {
	key          EntityKey
	entity       Entity
	schema       *Schema
	inFlightKind MutationKind
	inFlightSeq  uint64
	stagedKind   MutationKind
	stagedDirty  BitSet
	retryPending bool
	retryKind    MutationKind
	deleted      bool
}

// Store 是归属于单个串行实体（如一个 PlayerEntity 或 GuildEntity）的内存回写缓冲。
// 非并发安全：所有方法必须在所属实体的串行 goroutine 内调用。
type Store struct {
	logger      *slog.Logger
	entries     map[EntityKey]*entry
	dirtyKeys   map[EntityKey]struct{}
	seqGen      uint64
	maxInFlight int
	inFlight    int
}

// NewStore 创建内存回写缓冲实例。
func NewStore(logger *slog.Logger, maxInFlight int) *Store {
	if logger == nil {
		logger = slog.Default()
	}
	if maxInFlight <= 0 {
		maxInFlight = 32
	}
	return &Store{
		logger:      logger,
		entries:     make(map[EntityKey]*entry),
		dirtyKeys:   make(map[EntityKey]struct{}),
		maxInFlight: maxInFlight,
	}
}

// Track 注册从 MySQL 加载的存量实体（不触发写入）。
func (s *Store) Track(e Entity) {
	key := EntityKey{Table: e.Table(), PK: e.PrimaryKey()}
	if _, ok := s.entries[key]; ok {
		return
	}
	e.ClearDirty()
	s.entries[key] = &entry{
		key:    key,
		entity: e,
		schema: e.Schema(),
	}
}

// Insert 登记新增实体。若同 key 先前已存在 Delete，会自动合并为 Upsert。
func (s *Store) Insert(e Entity) error {
	en := s.getOrCreate(e)
	merged, err := Coalesce(en.stagedKind, KindInsert)
	if err != nil {
		return fmt.Errorf("writeback insert %s: %w", en.key, err)
	}
	en.stagedKind = merged
	en.deleted = false
	if merged == KindNone {
		en.stagedDirty.Reset()
		e.ClearDirty()
		s.pruneIfIdle(en)
		return nil
	}
	en.stagedDirty.SetAll(len(en.schema.Fields))
	s.dirtyKeys[en.key] = struct{}{}
	return nil
}

// Update 收集实体当前脏位并合并进待提交队列（Flush 也会自动扫描）。
func (s *Store) Update(e Entity) error {
	bits := e.Dirty()
	if bits.IsZero() {
		return nil
	}
	en := s.getOrCreate(e)
	merged, err := Coalesce(en.stagedKind, KindUpdate)
	if err != nil {
		return fmt.Errorf("writeback update %s: %w", en.key, err)
	}
	en.stagedKind = merged
	en.stagedDirty.Or(bits)
	e.ClearDirty()
	s.dirtyKeys[en.key] = struct{}{}
	return nil
}

// Delete 登记删除实体。若先前有未提交的 Insert，会直接抵消为 None 并跳过 DB 操作。
func (s *Store) Delete(e Entity) error {
	en := s.getOrCreate(e)
	merged, err := Coalesce(en.stagedKind, KindDelete)
	if err != nil {
		return fmt.Errorf("writeback delete %s: %w", en.key, err)
	}
	en.stagedKind = merged
	en.deleted = true
	en.stagedDirty.Reset()
	e.ClearDirty()
	if merged == KindNone {
		s.pruneIfIdle(en)
		return nil
	}
	s.dirtyKeys[en.key] = struct{}{}
	return nil
}

// HasDirty 检查当前是否有待提交、在途、待重试或尚未扫描的实体变更。
func (s *Store) HasDirty() bool {
	return s.PendingCount() > 0
}

// Flush 将可提交的变更冻结为不可变 Mutation 并通过 submitter 投递到异步 Writer。
// 遇到 ErrQueueFull 或达到 maxInFlight 背压上限时安全保留在内存中继续合并。
func (s *Store) Flush(submitter Submitter) (int, error) {
	for _, en := range s.entries {
		if en.deleted {
			continue
		}
		if !en.entity.Dirty().IsZero() {
			if err := s.Update(en.entity); err != nil {
				return 0, err
			}
		}
	}

	submitted := 0
	for key := range s.dirtyKeys {
		if s.inFlight >= s.maxInFlight {
			break
		}
		en, ok := s.entries[key]
		if !ok {
			delete(s.dirtyKeys, key)
			continue
		}
		if en.inFlightKind != KindNone && !en.retryPending {
			continue
		}

		kind, isRetry, dirtySnapshot, values, ok, err := s.prepareMutation(en)
		if err != nil {
			return submitted, fmt.Errorf("writeback prepare mutation %s: %w", en.key, err)
		}
		if !ok {
			s.pruneIfIdle(en)
			continue
		}

		s.seqGen++
		seq := s.seqGen
		mut := Mutation{
			Table:    en.key.Table,
			PK:       en.key.PK,
			PKValues: en.entity.PKValues(),
			Key:      en.key,
			Kind:     kind,
			Retry:    isRetry,
			Dirty:    dirtySnapshot,
			Schema:   en.schema,
			Values:   values,
			Seq:      seq,
		}

		if err := submitter.TrySubmit(mut); err != nil {
			if errors.Is(err, ErrQueueFull) {
				break
			}
			return submitted, err
		}

		en.inFlightKind = kind
		en.inFlightSeq = seq
		if isRetry {
			en.retryPending = false
			en.retryKind = KindNone
			if en.stagedKind != KindDelete {
				en.stagedKind = KindNone
				en.stagedDirty.Reset()
			}
		} else {
			en.stagedKind = KindNone
			en.stagedDirty.Reset()
		}
		s.inFlight++
		submitted++
		if en.stagedKind == KindNone && !en.retryPending {
			delete(s.dirtyKeys, key)
		}
	}

	return submitted, nil
}

// BuildSyncFallback 收集所有尚未完全落库的条目，生成最新内存态的幂等同步 Mutation（Upsert/Delete）。
// 仅在实体卸载强刷超时兜底前使用，调用前必须先对相应分片执行 Barrier 以防止与旧写乱序。
func (s *Store) BuildSyncFallback() ([]Mutation, error) {
	for _, en := range s.entries {
		if en.deleted {
			continue
		}
		if !en.entity.Dirty().IsZero() {
			if err := s.Update(en.entity); err != nil {
				return nil, err
			}
		}
	}

	var out []Mutation
	for _, en := range s.entries {
		if en.inFlightKind == KindNone && en.stagedKind == KindNone && !en.retryPending {
			continue
		}
		if en.deleted || en.stagedKind == KindDelete || en.retryKind == KindDelete || en.inFlightKind == KindDelete {
			out = append(out, Mutation{
				Table:    en.key.Table,
				PK:       en.key.PK,
				PKValues: en.entity.PKValues(),
				Key:      en.key,
				Kind:     KindDelete,
				Retry:    true,
				Schema:   en.schema,
			})
			continue
		}
		vals, err := en.entity.Snapshot()
		if err != nil {
			return nil, fmt.Errorf("writeback fallback snapshot %s: %w", en.key, err)
		}
		out = append(out, Mutation{
			Table:    en.key.Table,
			PK:       en.key.PK,
			PKValues: en.entity.PKValues(),
			Key:      en.key,
			Kind:     KindUpsert,
			Retry:    true,
			Schema:   en.schema,
			Values:   vals,
		})
	}
	return out, nil
}

// ApplyAck 在原实体协程内消费 Writer 返回的 Ack。
func (s *Store) ApplyAck(ack Ack) {
	en, ok := s.entries[ack.Key]
	if !ok {
		return
	}
	if en.inFlightSeq != ack.Seq {
		return
	}
	if s.inFlight > 0 {
		s.inFlight--
	}

	completedKind := en.inFlightKind
	en.inFlightKind = KindNone
	en.inFlightSeq = 0

	if ack.Err != nil {
		s.logger.Warn("writeback flush failed, schedule idempotent retry",
			"key", ack.Key.String(),
			"kind", completedKind.String(),
			"err", ack.Err,
		)
		if en.stagedKind == KindDelete {
			s.dirtyKeys[ack.Key] = struct{}{}
			return
		}
		en.retryPending = true
		en.retryKind = RetryKind(completedKind)
		s.dirtyKeys[ack.Key] = struct{}{}
		return
	}

	if en.stagedKind != KindNone {
		s.dirtyKeys[ack.Key] = struct{}{}
		return
	}
	s.pruneIfIdle(en)
}

// Keys 返回当前 Store 跟踪的全部 EntityKey（供 AckRouter 注册/注销使用）。
func (s *Store) Keys() []EntityKey {
	keys := make([]EntityKey, 0, len(s.entries))
	for k := range s.entries {
		keys = append(keys, k)
	}
	return keys
}

// PendingCount 返回当前仍在途、待刷盘、待重试或刚置脏的实体数。
func (s *Store) PendingCount() int {
	n := 0
	for _, en := range s.entries {
		if en.inFlightKind != KindNone || en.stagedKind != KindNone || en.retryPending || !en.entity.Dirty().IsZero() {
			n++
		}
	}
	return n
}

func (s *Store) getOrCreate(e Entity) *entry {
	key := EntityKey{Table: e.Table(), PK: e.PrimaryKey()}
	if en, ok := s.entries[key]; ok {
		return en
	}
	en := &entry{
		key:    key,
		entity: e,
		schema: e.Schema(),
	}
	s.entries[key] = en
	return en
}

func (s *Store) prepareMutation(en *entry) (kind MutationKind, isRetry bool, dirty BitSet, values []any, ok bool, err error) {
	if en.retryPending {
		kind = en.retryKind
		isRetry = true
		if kind == KindDelete {
			return kind, true, BitSet{}, nil, true, nil
		}
		values, err = en.entity.Snapshot()
		if err != nil {
			return KindNone, false, BitSet{}, nil, false, err
		}
		return kind, true, BitSet{}, values, true, nil
	}

	if en.stagedKind == KindNone {
		return KindNone, false, BitSet{}, nil, false, nil
	}

	kind = en.stagedKind
	switch kind {
	case KindDelete:
		return KindDelete, false, BitSet{}, nil, true, nil
	case KindUpdate:
		dirty = en.stagedDirty.Clone()
		if dirty.IsZero() {
			return KindNone, false, BitSet{}, nil, false, nil
		}
		values, err = en.entity.ChangedValues(dirty)
		if err != nil {
			return KindNone, false, BitSet{}, nil, false, err
		}
		return KindUpdate, false, dirty, values, true, nil
	case KindInsert, KindUpsert:
		values, err = en.entity.Snapshot()
		if err != nil {
			return KindNone, false, BitSet{}, nil, false, err
		}
		return kind, false, BitSet{}, values, true, nil
	default:
		return KindNone, false, BitSet{}, nil, false, nil
	}
}

func (s *Store) pruneIfIdle(en *entry) {
	if en.inFlightKind != KindNone || en.stagedKind != KindNone || en.retryPending {
		return
	}
	delete(s.dirtyKeys, en.key)
	if en.deleted {
		delete(s.entries, en.key)
	}
}
