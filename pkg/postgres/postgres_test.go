package postgres_test

import (
	"context"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/espen7/writeback/pkg/postgres"
	"github.com/espen7/writeback/pkg/writeback"
)

type spyExecutor struct {
	mu      sync.Mutex
	history []postgres.Statement
}

func (s *spyExecutor) ExecStatements(_ context.Context, stmts []postgres.Statement) ([]error, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.history = append(s.history, stmts...)
	return make([]error, len(stmts)), nil
}

func (s *spyExecutor) stmts() []postgres.Statement {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.history)
}

var bagItemSchema = &writeback.Schema{
	Table: "bag_item",
	PKFields: []writeback.Field{
		{BitIndex: 0, Column: "player_id", IsPK: true},
		{BitIndex: 1, Column: "item_id", IsPK: true},
	},
	Fields: []writeback.Field{
		{BitIndex: 0, Column: "player_id", IsPK: true},
		{BitIndex: 1, Column: "item_id", IsPK: true},
		{BitIndex: 2, Column: "qty"},
		{BitIndex: 3, Column: "extra"},
	},
}

func TestBackendCompositePKBucketsAndUpsert(t *testing.T) {
	exec := &spyExecutor{}
	backend := postgres.NewBackend(exec)

	var d writeback.BitSet
	d.Set(2)
	d.Set(3)

	muts := []writeback.Mutation{
		{
			Table: "bag_item", PK: "1001:20", PKValues: []any{int64(1001), int32(20)},
			Kind: writeback.KindUpdate, Dirty: d, Schema: bagItemSchema, Values: []any{int64(5), []byte("a")},
		},
		{
			Table: "bag_item", PK: "1001:10", PKValues: []any{int64(1001), int32(10)},
			Kind: writeback.KindUpdate, Dirty: d, Schema: bagItemSchema, Values: []any{int64(9), []byte("b")},
		},
		{
			Table: "bag_item", PK: "1001:30", PKValues: []any{int64(1001), int32(30)},
			Kind: writeback.KindUpdate, Retry: true, Schema: bagItemSchema, Values: []any{int64(1001), int32(30), int64(7), []byte("c")},
		},
		{
			Table: "bag_item", PK: "1001:40", PKValues: []any{int64(1001), int32(40)},
			Kind: writeback.KindDelete, Schema: bagItemSchema,
		},
	}

	if _, err := backend.ExecuteBatch(context.Background(), muts); err != nil {
		t.Fatalf("execute batch: %v", err)
	}

	got := exec.stmts()
	if len(got) != 3 {
		t.Fatalf("expected 3 statements, got %d", len(got))
	}
	wantUpdate := `UPDATE "bag_item" SET "qty"=$1, "extra"=$2 WHERE "player_id"=$3 AND "item_id"=$4`
	if got[0].SQL != wantUpdate {
		t.Fatalf("unexpected update sql:\n got: %s\nwant: %s", got[0].SQL, wantUpdate)
	}
	if got[0].PKs[0] != "1001:10" || got[0].PKs[1] != "1001:20" {
		t.Fatalf("expected sorted composite PKs, got %v", got[0].PKs)
	}
	if !strings.Contains(got[1].SQL, `ON CONFLICT ("player_id", "item_id") DO UPDATE SET "qty"=EXCLUDED."qty", "extra"=EXCLUDED."extra"`) {
		t.Fatalf("unexpected upsert sql: %s", got[1].SQL)
	}
	if got[2].SQL != `DELETE FROM "bag_item" WHERE "player_id"=$1 AND "item_id"=$2` {
		t.Fatalf("unexpected delete sql: %s", got[2].SQL)
	}
}
