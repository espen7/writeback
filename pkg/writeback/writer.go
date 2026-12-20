package writeback

import (
	"context"
	"fmt"
	"hash/fnv"
	"log/slog"
	"sync"
	"time"
)

// Options 配置分片异步批写池的吞吐、背压与回调。
type Options struct {
	Shards       int
	QueueSize    int
	BatchSize    int
	FlushTimeout time.Duration
	Logger       *slog.Logger
	Metrics      Metrics
	OnAck        func(Ack)
}

func (o Options) withDefaults() Options {
	if o.Shards <= 0 {
		o.Shards = 4
	}
	if o.QueueSize <= 0 {
		o.QueueSize = 256
	}
	if o.BatchSize <= 0 {
		o.BatchSize = 64
	}
	if o.FlushTimeout <= 0 {
		o.FlushTimeout = 20 * time.Millisecond
	}
	if o.Logger == nil {
		o.Logger = slog.Default()
	}
	if o.Metrics == nil {
		o.Metrics = NoopMetrics{}
	}
	return o
}

type shardItem struct {
	mut     Mutation
	barrier chan struct{} // 非 nil 时表示排空屏障：先刷完当前 batch，再 close(barrier)
}

// ShardedWriter 按 EntityKey 哈希将 Mutation 分片到固定 goroutine 批量执行。
// 同一 EntityKey 始终命中同一分片，保证写序严格一致。
type ShardedWriter struct {
	opts    Options
	backend Backend

	mu     sync.RWMutex
	closed bool
	shards []chan shardItem
	wg     sync.WaitGroup
}

// NewShardedWriter 创建并启动分片批写池。
func NewShardedWriter(ctx context.Context, backend Backend, opts Options) *ShardedWriter {
	opts = opts.withDefaults()
	w := &ShardedWriter{
		opts:    opts,
		backend: backend,
		shards:  make([]chan shardItem, opts.Shards),
	}

	for i := 0; i < opts.Shards; i++ {
		ch := make(chan shardItem, opts.QueueSize)
		w.shards[i] = ch
		w.wg.Add(1)
		go w.runShard(ctx, i, ch)
	}
	return w
}

// Backend 返回底层批写后端（供超时兜底同步直写使用）。
func (w *ShardedWriter) Backend() Backend {
	return w.backend
}

// TrySubmit 非阻塞投递 Mutation；队列满时立即返回 ErrQueueFull 以触发内存侧继续合并。
func (w *ShardedWriter) TrySubmit(mut Mutation) error {
	w.mu.RLock()
	defer w.mu.RUnlock()

	if w.closed {
		return fmt.Errorf("writeback: writer already closed")
	}
	idx := w.shardIndex(mut.Key)
	select {
	case w.shards[idx] <- shardItem{mut: mut}:
		return nil
	default:
		w.opts.Metrics.OnQueueFull(mut.Table)
		return ErrQueueFull
	}
}

// Barrier 向 key 所属分片投递一个排空屏障，并阻塞直到该屏障之前的所有 Mutation 执行完毕或 ctx 超时。
// 同步兜底写之前必须先调用 Barrier，防止旧的异步 UPDATE 反向覆盖新的同步 UPSERT。
func (w *ShardedWriter) Barrier(ctx context.Context, key EntityKey) error {
	done := make(chan struct{})
	w.mu.RLock()
	if w.closed {
		w.mu.RUnlock()
		return nil
	}
	ch := w.shards[w.shardIndex(key)]
	select {
	case ch <- shardItem{barrier: done}:
		w.mu.RUnlock()
	case <-ctx.Done():
		w.mu.RUnlock()
		return ctx.Err()
	}

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close 停止接收新任务，关闭全部分片通道并等待已入队任务全部落库完成。
func (w *ShardedWriter) Close() {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return
	}
	w.closed = true
	for _, ch := range w.shards {
		close(ch)
	}
	w.mu.Unlock()
	w.wg.Wait()
}

func (w *ShardedWriter) shardIndex(key EntityKey) int {
	h := fnv.New32a()
	// FNV-1a 写入内存缓冲不会返回错误，显式忽略。
	_, _ = h.Write([]byte(key.Table))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(key.PK))
	return int(h.Sum32()) % len(w.shards)
}

func (w *ShardedWriter) runShard(ctx context.Context, shardID int, ch <-chan shardItem) {
	defer w.wg.Done()

	batch := make([]Mutation, 0, w.opts.BatchSize)
	timer := time.NewTimer(w.opts.FlushTimeout)
	stopTimer(timer)
	defer stopTimer(timer)

	timerActive := false

	flush := func() {
		if len(batch) == 0 {
			return
		}
		w.execBatch(ctx, shardID, batch)
		clear(batch)
		batch = batch[:0]
		if timerActive {
			stopTimer(timer)
			timerActive = false
		}
	}

	for {
		select {
		case item, ok := <-ch:
			if !ok {
				flush()
				return
			}
			if item.barrier != nil {
				flush()
				close(item.barrier)
				continue
			}
			batch = append(batch, item.mut)
			if len(batch) >= w.opts.BatchSize {
				flush()
				continue
			}
			if !timerActive {
				timer.Reset(w.opts.FlushTimeout)
				timerActive = true
			}
		case <-timer.C:
			timerActive = false
			flush()
		}
	}
}

func (w *ShardedWriter) execBatch(ctx context.Context, shardID int, batch []Mutation) {
	start := time.Now()
	errs, batchErr := w.backend.ExecuteBatch(ctx, batch)
	w.opts.Metrics.OnBatchExecuted(w.backend.Name(), len(batch), time.Since(start), batchErr)
	if batchErr != nil {
		w.opts.Logger.Error("writeback backend execute batch failed",
			"backend", w.backend.Name(),
			"shard", shardID,
			"size", len(batch),
			"err", batchErr,
		)
	}
	if w.opts.OnAck == nil {
		return
	}
	for i, mut := range batch {
		var err error
		if i < len(errs) && errs[i] != nil {
			err = errs[i]
		} else if batchErr != nil {
			err = batchErr
		}
		w.opts.OnAck(Ack{
			Key:   mut.Key,
			Kind:  mut.Kind,
			Seq:   mut.Seq,
			Retry: mut.Retry,
			Err:   err,
		})
	}
}

func stopTimer(t *time.Timer) {
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
}
