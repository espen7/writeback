package writeback_test

import (
	"testing"

	"github.com/espen7/writeback/pkg/writeback"
)

func BenchmarkBitSetSetAndKey(b *testing.B) {
	bits := writeback.NewBitSet(128)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		bits.Reset()
		bits.Set(1)
		bits.Set(64)
		bits.Set(100)
		_ = bits.Key()
	}
}

func BenchmarkCoalesce(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, _ = writeback.Coalesce(writeback.KindUpdate, writeback.KindUpdate)
	}
}

func BenchmarkEntityChangedValuesVsSnapshot(b *testing.B) {
	item := &testItem{id: 1, name: "alice", count: 42, meta: map[string]string{"a": "1", "b": "2", "c": "3"}}
	var mask writeback.BitSet
	mask.Set(2) // Only count changed (skip json.Marshal on meta).

	b.Run("ChangedValues_ScalarOnly", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_, _ = item.ChangedValues(mask)
		}
	})
	b.Run("FullSnapshot_WithJSON", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_, _ = item.Snapshot()
		}
	})
}
