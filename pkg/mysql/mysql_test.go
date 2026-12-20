package mysql_test

import (
	"context"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/espen7/writeback/pkg/mysql"
	"github.com/espen7/writeback/pkg/writeback"
)

type spyExecutor struct {
	mu      sync.Mutex
	history []mysql.Statement
}

func (s *spyExecutor) ExecStatements(_ context.Context, stmts []mysql.Statement) ([]error, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.history = append(s.history, stmts...)
	return make([]error, len(stmts)), nil
}

func (s *spyExecutor) stmts() []mysql.Statement {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.history)
}

var heroSchema = &writeback.Schema{
	Table:   "hero",
	PKField: writeback.Field{BitIndex: 0, Column: "id", IsPK: true},
	Fields: []writeback.Field{
		{BitIndex: 0, Column: "id", IsPK: true},
		{BitIndex: 1, Column: "level"},
		{BitIndex: 2, Column: "power"},
	},
}

func TestBackendBucketsSortsAndCoalescesRetry(t *testing.T) {
	exec := &spyExecutor{}
	backend := mysql.NewBackend(exec)

	var d writeback.BitSet
	d.Set(1)
	d.Set(2)

	muts := []writeback.Mutation{
		{Table: "hero", PK: "20", Kind: writeback.KindUpdate, Dirty: d, Schema: heroSchema, Values: []any{int32(5), int64(500)}},
		{Table: "hero", PK: "10", Kind: writeback.KindUpdate, Dirty: d, Schema: heroSchema, Values: []any{int32(8), int64(800)}},
		{Table: "hero", PK: "30", Kind: writeback.KindUpdate, Retry: true, Schema: heroSchema, Values: []any{int64(30), int32(9), int64(900)}},
		{Table: "hero", PK: "40", Kind: writeback.KindDelete, Schema: heroSchema},
	}

	if _, err := backend.ExecuteBatch(context.Background(), muts); err != nil {
		t.Fatalf("execute batch: %v", err)
	}

	got := exec.stmts()
	if len(got) != 3 {
		t.Fatalf("expected 3 statements (UPDATE bucket, UPSERT, DELETE), got %d", len(got))
	}
	if !strings.Contains(got[0].SQL, "UPDATE `hero` SET `level`=?, `power`=? WHERE `id`=?") {
		t.Fatalf("unexpected update sql: %s", got[0].SQL)
	}
	if got[0].PKs[0] != "10" || got[0].PKs[1] != "20" {
		t.Fatalf("expected sorted PKs [10 20], got %v", got[0].PKs)
	}
	if !strings.Contains(got[1].SQL, "ON DUPLICATE KEY UPDATE") {
		t.Fatalf("expected retry upsert sql, got %s", got[1].SQL)
	}
	if !strings.Contains(got[2].SQL, "DELETE FROM `hero` WHERE `id`=?") {
		t.Fatalf("expected delete sql, got %s", got[2].SQL)
	}
}
