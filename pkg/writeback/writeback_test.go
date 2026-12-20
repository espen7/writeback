package writeback_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/espen7/writeback/pkg/writeback"
)

type testItem struct {
	id    int64
	name  string
	count int64
	meta  map[string]string
	dirty writeback.BitSet
}

var testItemSchema = &writeback.Schema{
	Table:    "test_item",
	PKFields: []writeback.Field{{BitIndex: 0, Column: "id", IsPK: true}},
	Fields: []writeback.Field{
		{BitIndex: 0, Column: "id", IsPK: true},
		{BitIndex: 1, Column: "name"},
		{BitIndex: 2, Column: "count"},
		{BitIndex: 3, Column: "meta"},
	},
}

func (e *testItem) Table() string             { return "test_item" }
func (e *testItem) PrimaryKey() string        { return string(rune('0' + e.id)) }
func (e *testItem) PKValues() []any           { return []any{e.id} }
func (e *testItem) Schema() *writeback.Schema { return testItemSchema }
func (e *testItem) Dirty() writeback.BitSet   { return e.dirty.Clone() }
func (e *testItem) ClearDirty()               { e.dirty.Reset() }

func (e *testItem) SetName(v string) {
	if e.name == v {
		return
	}
	e.name = v
	e.dirty.Set(1)
}

func (e *testItem) SetCount(v int64) {
	if e.count == v {
		return
	}
	e.count = v
	e.dirty.Set(2)
}

func (e *testItem) MutateMeta(fn func(map[string]string)) {
	if e.meta == nil {
		e.meta = make(map[string]string)
	}
	fn(e.meta)
	e.dirty.Set(3)
}

func (e *testItem) Snapshot() ([]any, error) {
	raw, err := json.Marshal(e.meta)
	if err != nil {
		return nil, err
	}
	return []any{e.id, e.name, e.count, raw}, nil
}

func (e *testItem) ChangedValues(mask writeback.BitSet) ([]any, error) {
	vals := make([]any, 0, mask.Count())
	if mask.Has(0) {
		vals = append(vals, e.id)
	}
	if mask.Has(1) {
		vals = append(vals, e.name)
	}
	if mask.Has(2) {
		vals = append(vals, e.count)
	}
	if mask.Has(3) {
		raw, err := json.Marshal(e.meta)
		if err != nil {
			return nil, err
		}
		vals = append(vals, raw)
	}
	return vals, nil
}

type mockBackend struct {
	mu       sync.Mutex
	muts     []writeback.Mutation
	failNext bool
	delay    time.Duration
}

func (b *mockBackend) Name() string { return "mock" }

func (b *mockBackend) ExecuteBatch(_ context.Context, muts []writeback.Mutation) ([]error, error) {
	if b.delay > 0 {
		time.Sleep(b.delay)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	errs := make([]error, len(muts))
	for i, m := range muts {
		b.muts = append(b.muts, m)
		if b.failNext && m.Kind == writeback.KindUpdate {
			b.failNext = false
			errs[i] = errors.New("transient failure")
		}
	}
	return errs, nil
}

func (b *mockBackend) recorded() []writeback.Mutation {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]writeback.Mutation, len(b.muts))
	copy(out, b.muts)
	return out
}

type spyMetrics struct {
	batches   atomic.Int64
	queueFull atomic.Int64
}

func (m *spyMetrics) OnBatchExecuted(string, int, time.Duration, error) { m.batches.Add(1) }
func (m *spyMetrics) OnQueueFull(string)                                { m.queueFull.Add(1) }

func TestBitSetOver64Bits(t *testing.T) {
	b := writeback.NewBitSet(130)
	b.Set(0)
	b.Set(63)
	b.Set(64)
	b.Set(129)

	if b.Count() != 4 {
		t.Fatalf("expected count=4, got %d", b.Count())
	}
	for _, i := range []int{0, 63, 64, 129} {
		if !b.Has(i) {
			t.Fatalf("expected bit %d set", i)
		}
	}
	var compact writeback.BitSet
	compact.Set(0)
	compact.Set(63)
	compact.Set(64)
	compact.Set(129)
	if b.Key() != compact.Key() {
		t.Fatalf("expected identical canonical keys: %s != %s", b.Key(), compact.Key())
	}
	clone := b.Clone()
	b.Reset()
	if !b.IsZero() || clone.Count() != 4 {
		t.Fatalf("clone/reset semantics broken")
	}
}

func TestCoalesceStateMachine(t *testing.T) {
	cases := []struct {
		name               string
		existing, incoming writeback.MutationKind
		want               writeback.MutationKind
		wantErr            bool
	}{
		{"none+insert", writeback.KindNone, writeback.KindInsert, writeback.KindInsert, false},
		{"insert+update", writeback.KindInsert, writeback.KindUpdate, writeback.KindInsert, false},
		{"insert+delete", writeback.KindInsert, writeback.KindDelete, writeback.KindNone, false},
		{"update+update", writeback.KindUpdate, writeback.KindUpdate, writeback.KindUpdate, false},
		{"update+delete", writeback.KindUpdate, writeback.KindDelete, writeback.KindDelete, false},
		{"delete+insert", writeback.KindDelete, writeback.KindInsert, writeback.KindUpsert, false},
		{"upsert+update", writeback.KindUpsert, writeback.KindUpdate, writeback.KindUpsert, false},
		{"upsert+delete", writeback.KindUpsert, writeback.KindDelete, writeback.KindDelete, false},
		{"insert+insert", writeback.KindInsert, writeback.KindInsert, writeback.KindInsert, true},
		{"delete+update", writeback.KindDelete, writeback.KindUpdate, writeback.KindDelete, true},
		{"delete+delete", writeback.KindDelete, writeback.KindDelete, writeback.KindDelete, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := writeback.Coalesce(tc.existing, tc.incoming)
			if tc.wantErr {
				if !errors.Is(err, writeback.ErrInvalidTransition) {
					t.Fatalf("expected ErrInvalidTransition, got %v", err)
				}
				return
			}
			if err != nil || got != tc.want {
				t.Fatalf("got (%s, %v), want (%s, nil)", got, err, tc.want)
			}
		})
	}
}

func TestStoreRetryUsesLatestSnapshotAndMetrics(t *testing.T) {
	backend := &mockBackend{failNext: true}
	metrics := &spyMetrics{}
	ackCh := make(chan writeback.Ack, 8)
	writer := writeback.NewShardedWriter(context.Background(), backend, writeback.Options{
		Shards:       2,
		QueueSize:    16,
		BatchSize:    8,
		FlushTimeout: 5 * time.Millisecond,
		Logger:       slog.Default(),
		Metrics:      metrics,
		OnAck:        func(ack writeback.Ack) { ackCh <- ack },
	})
	defer writer.Close()

	store := writeback.NewStore(slog.Default(), 8)
	item := &testItem{id: 1, name: "init", count: 10}
	store.Track(item)

	// Equal value must not mark dirty.
	item.SetCount(10)
	if n, err := store.Flush(writer); err != nil || n != 0 {
		t.Fatalf("expected 0 flushed, got n=%d err=%v", n, err)
	}

	item.SetCount(20)
	item.MutateMeta(func(m map[string]string) { m["tier"] = "gold" })
	if _, err := store.Flush(writer); err != nil {
		t.Fatalf("flush: %v", err)
	}
	ack := <-ackCh
	store.ApplyAck(ack)
	if ack.Err == nil {
		t.Fatalf("expected first ack error")
	}

	// Update again before retry; retry UPSERT must carry latest state.
	item.SetName("updated")
	if _, err := store.Flush(writer); err != nil {
		t.Fatalf("retry flush: %v", err)
	}
	ack2 := <-ackCh
	store.ApplyAck(ack2)
	if ack2.Err != nil {
		t.Fatalf("expected retry success, got %v", ack2.Err)
	}

	muts := backend.recorded()
	if len(muts) != 2 {
		t.Fatalf("expected 2 mutations, got %d", len(muts))
	}
	if muts[0].Kind != writeback.KindUpdate || len(muts[0].Values) != 2 {
		t.Fatalf("expected delta UPDATE with 2 values, got %s len=%d", muts[0].Kind, len(muts[0].Values))
	}
	if muts[1].Kind != writeback.KindUpsert || !muts[1].Retry || muts[1].Values[1] != "updated" {
		t.Fatalf("expected retry UPSERT with latest name=updated, got %+v", muts[1])
	}
	if metrics.batches.Load() < 2 {
		t.Fatalf("expected >=2 batch metric events, got %d", metrics.batches.Load())
	}
	if store.PendingCount() != 0 {
		t.Fatalf("expected pending=0, got %d", store.PendingCount())
	}
}

func TestWriterBarrierOrdersPriorMutations(t *testing.T) {
	backend := &mockBackend{delay: 15 * time.Millisecond}
	writer := writeback.NewShardedWriter(context.Background(), backend, writeback.Options{
		Shards:       1,
		QueueSize:    16,
		BatchSize:    8,
		FlushTimeout: 50 * time.Millisecond,
	})
	defer writer.Close()

	key := writeback.EntityKey{Table: "test_item", PK: "1"}
	if err := writer.TrySubmit(writeback.Mutation{Table: "test_item", PK: "1", Key: key, Kind: writeback.KindUpdate, Schema: testItemSchema}); err != nil {
		t.Fatalf("submit: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := writer.Barrier(ctx, key); err != nil {
		t.Fatalf("barrier: %v", err)
	}
	if got := len(backend.recorded()); got != 1 {
		t.Fatalf("expected prior mutation flushed before barrier returned, got %d", got)
	}
}
