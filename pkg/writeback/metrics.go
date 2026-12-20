package writeback

import "time"

// Metrics defines optional observability hooks for ShardedWriter.
// Implementations must be safe for concurrent calls from multiple shard goroutines.
type Metrics interface {
	OnBatchExecuted(backend string, size int, duration time.Duration, err error)
	OnQueueFull(table string)
}

// NoopMetrics is the default Metrics implementation that discards all events.
type NoopMetrics struct{}

// OnBatchExecuted discards batch metrics.
func (NoopMetrics) OnBatchExecuted(string, int, time.Duration, error) {}

// OnQueueFull discards backpressure events.
func (NoopMetrics) OnQueueFull(string) {}
