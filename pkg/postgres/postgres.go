package postgres

import (
	"cmp"
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/espen7/writeback/pkg/writeback"
)

// Statement represents a compiled PostgreSQL statement and its batched parameter sets.
type Statement struct {
	Table     string
	Kind      writeback.MutationKind
	SQL       string
	BatchArgs [][]any
	PKs       []string
}

// Executor abstracts transactional execution of compiled PostgreSQL statements.
type Executor interface {
	ExecStatements(ctx context.Context, stmts []Statement) ([]error, error)
}

// SQLExecutor executes batched statements within a single database/sql transaction.
type SQLExecutor struct {
	db *sql.DB
}

// NewSQLExecutor creates a new PostgreSQL SQLExecutor using an existing *sql.DB pool.
func NewSQLExecutor(db *sql.DB) *SQLExecutor {
	return &SQLExecutor{db: db}
}

// ExecStatements prepares and executes each statement bucket inside one transaction.
func (e *SQLExecutor) ExecStatements(ctx context.Context, stmts []Statement) ([]error, error) {
	if len(stmts) == 0 {
		return nil, nil
	}
	tx, err := e.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("postgres begin tx: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	errs := make([]error, len(stmts))
	anyErr := false
	for i, st := range stmts {
		prep, err := tx.PrepareContext(ctx, st.SQL)
		if err != nil {
			errs[i] = fmt.Errorf("prepare %s: %w", st.Table, err)
			anyErr = true
			break
		}
		for rowIdx, args := range st.BatchArgs {
			if _, err := prep.ExecContext(ctx, args...); err != nil {
				pk := ""
				if rowIdx < len(st.PKs) {
					pk = st.PKs[rowIdx]
				}
				errs[i] = fmt.Errorf("exec %s pk=%s: %w", st.Table, pk, err)
				anyErr = true
				break
			}
		}
		if closeErr := prep.Close(); closeErr != nil && errs[i] == nil {
			errs[i] = fmt.Errorf("close stmt %s: %w", st.Table, closeErr)
			anyErr = true
		}
		if anyErr {
			break
		}
	}

	if anyErr {
		return errs, fmt.Errorf("postgres batch rolled back")
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("postgres commit: %w", err)
	}
	committed = true
	return errs, nil
}

// Backend compiles storage-agnostic writeback.Mutation batches into PostgreSQL SQL.
type Backend struct {
	exec Executor
}

// NewBackend creates a PostgreSQL writeback.Backend.
func NewBackend(exec Executor) *Backend {
	return &Backend{exec: exec}
}

// Name returns the backend identifier.
func (b *Backend) Name() string {
	return "postgres"
}

type indexedMutation struct {
	origIdx int
	mut     writeback.Mutation
}

type bucketKey struct {
	table string
	kind  writeback.MutationKind
	mask  string
}

// ExecuteBatch sorts mutations by (table, pk) and buckets UPDATE statements by dirty mask.
func (b *Backend) ExecuteBatch(ctx context.Context, muts []writeback.Mutation) ([]error, error) {
	if len(muts) == 0 {
		return nil, nil
	}

	sorted := make([]indexedMutation, len(muts))
	for i, m := range muts {
		sorted[i] = indexedMutation{origIdx: i, mut: m}
	}
	slices.SortFunc(sorted, func(a, b indexedMutation) int {
		if c := cmp.Compare(a.mut.Table, b.mut.Table); c != 0 {
			return c
		}
		return cmp.Compare(a.mut.PK, b.mut.PK)
	})

	buckets := make(map[bucketKey][]indexedMutation)
	var order []bucketKey
	for _, item := range sorted {
		effKind := item.mut.Kind
		if item.mut.Retry {
			effKind = writeback.RetryKind(effKind)
		}
		maskKey := ""
		if effKind == writeback.KindUpdate && !item.mut.Retry {
			maskKey = item.mut.Dirty.Key()
		}
		bk := bucketKey{table: item.mut.Table, kind: effKind, mask: maskKey}
		if _, ok := buckets[bk]; !ok {
			order = append(order, bk)
		}
		buckets[bk] = append(buckets[bk], item)
	}

	stmts := make([]Statement, 0, len(order))
	stmtOrigIdxs := make([][]int, 0, len(order))
	for _, bk := range order {
		items := buckets[bk]
		first := items[0].mut
		sqlText := buildSQL(first.Schema, bk.kind, first.Dirty)
		batchArgs := make([][]any, 0, len(items))
		pks := make([]string, 0, len(items))
		origIdxs := make([]int, 0, len(items))
		for _, it := range items {
			batchArgs = append(batchArgs, buildArgs(it.mut, bk.kind))
			pks = append(pks, it.mut.PK)
			origIdxs = append(origIdxs, it.origIdx)
		}
		stmts = append(stmts, Statement{
			Table:     bk.table,
			Kind:      bk.kind,
			SQL:       sqlText,
			BatchArgs: batchArgs,
			PKs:       pks,
		})
		stmtOrigIdxs = append(stmtOrigIdxs, origIdxs)
	}

	stmtErrs, batchErr := b.exec.ExecStatements(ctx, stmts)
	if batchErr != nil {
		return nil, fmt.Errorf("postgres execute batch: %w", batchErr)
	}
	errs := make([]error, len(muts))
	for i, err := range stmtErrs {
		if err == nil || i >= len(stmtOrigIdxs) {
			continue
		}
		for _, origIdx := range stmtOrigIdxs[i] {
			errs[origIdx] = err
		}
	}
	return errs, nil
}

func quoteIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

func buildWherePK(pkFields []writeback.Field, startIdx int) string {
	conds := make([]string, 0, len(pkFields))
	for i, f := range pkFields {
		conds = append(conds, quoteIdent(f.Column)+"=$"+strconv.Itoa(startIdx+i))
	}
	return strings.Join(conds, " AND ")
}

func buildSQL(schema *writeback.Schema, kind writeback.MutationKind, dirty writeback.BitSet) string {
	switch kind {
	case writeback.KindInsert:
		cols := make([]string, 0, len(schema.Fields))
		holders := make([]string, 0, len(schema.Fields))
		for i, f := range schema.Fields {
			cols = append(cols, quoteIdent(f.Column))
			holders = append(holders, "$"+strconv.Itoa(i+1))
		}
		return fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s)",
			quoteIdent(schema.Table), strings.Join(cols, ", "), strings.Join(holders, ", "))

	case writeback.KindUpsert:
		cols := make([]string, 0, len(schema.Fields))
		holders := make([]string, 0, len(schema.Fields))
		pkCols := make([]string, 0, len(schema.PKFields))
		updates := make([]string, 0, len(schema.Fields))
		for i, f := range schema.Fields {
			q := quoteIdent(f.Column)
			cols = append(cols, q)
			holders = append(holders, "$"+strconv.Itoa(i+1))
			if f.IsPK {
				pkCols = append(pkCols, q)
			} else {
				updates = append(updates, fmt.Sprintf("%s=EXCLUDED.%s", q, q))
			}
		}
		conflict := fmt.Sprintf("ON CONFLICT (%s)", strings.Join(pkCols, ", "))
		if len(updates) == 0 {
			return fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s) %s DO NOTHING",
				quoteIdent(schema.Table), strings.Join(cols, ", "), strings.Join(holders, ", "), conflict)
		}
		return fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s) %s DO UPDATE SET %s",
			quoteIdent(schema.Table), strings.Join(cols, ", "), strings.Join(holders, ", "), conflict, strings.Join(updates, ", "))

	case writeback.KindUpdate:
		sets := make([]string, 0, dirty.Count())
		idx := 1
		for _, f := range schema.Fields {
			if dirty.Has(f.BitIndex) {
				sets = append(sets, quoteIdent(f.Column)+"=$"+strconv.Itoa(idx))
				idx++
			}
		}
		return fmt.Sprintf("UPDATE %s SET %s WHERE %s",
			quoteIdent(schema.Table), strings.Join(sets, ", "), buildWherePK(schema.PKFields, idx))

	case writeback.KindDelete:
		return fmt.Sprintf("DELETE FROM %s WHERE %s",
			quoteIdent(schema.Table), buildWherePK(schema.PKFields, 1))

	default:
		return ""
	}
}

func pkArgs(mut writeback.Mutation) []any {
	if len(mut.PKValues) > 0 {
		return mut.PKValues
	}
	return []any{mut.PK}
}

func buildArgs(mut writeback.Mutation, effKind writeback.MutationKind) []any {
	switch effKind {
	case writeback.KindDelete:
		return pkArgs(mut)
	case writeback.KindUpdate:
		pks := pkArgs(mut)
		args := make([]any, 0, len(mut.Values)+len(pks))
		args = append(args, mut.Values...)
		args = append(args, pks...)
		return args
	default:
		return mut.Values
	}
}
