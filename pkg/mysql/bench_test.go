package mysql_test

import (
	"context"
	"strconv"
	"testing"

	"github.com/espen7/writeback/pkg/mysql"
	"github.com/espen7/writeback/pkg/writeback"
)

func BenchmarkExecuteBatch100SameMask(b *testing.B) {
	exec := &spyExecutor{}
	backend := mysql.NewBackend(exec)

	var d writeback.BitSet
	d.Set(1)
	d.Set(2)

	muts := make([]writeback.Mutation, 100)
	for i := range muts {
		pk := strconv.Itoa(i + 1)
		muts[i] = writeback.Mutation{
			Table:    "hero",
			PK:       pk,
			PKValues: []any{int64(i + 1)},
			Kind:     writeback.KindUpdate,
			Dirty:    d,
			Schema:   heroSchema,
			Values:   []any{int32(10), int64(1000)},
		}
	}

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		exec.mu.Lock()
		exec.history = exec.history[:0]
		exec.mu.Unlock()
		_, _ = backend.ExecuteBatch(ctx, muts)
	}
}
