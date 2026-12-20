package mysql

import (
	"cmp"
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"
	"time"

	// 注册 MySQL database/sql 驱动。
	_ "github.com/go-sql-driver/mysql"

	"github.com/espen7/writeback/pkg/writeback"
)

// Config 控制 MySQL 连接池参数。
type Config struct {
	DSN             string
	MaxOpenConns    int
	MaxIdleConns    int
	ConnMaxLifetime time.Duration
	ConnMaxIdleTime time.Duration
}

func (c Config) withDefaults() Config {
	if c.MaxOpenConns <= 0 {
		c.MaxOpenConns = 32
	}
	if c.MaxIdleConns <= 0 {
		c.MaxIdleConns = 16
	}
	if c.ConnMaxLifetime <= 0 {
		c.ConnMaxLifetime = 30 * time.Minute
	}
	if c.ConnMaxIdleTime <= 0 {
		c.ConnMaxIdleTime = 5 * time.Minute
	}
	return c
}

// Open 建立并校验 MySQL 连接池。
func Open(ctx context.Context, cfg Config) (*sql.DB, error) {
	cfg = cfg.withDefaults()
	if strings.TrimSpace(cfg.DSN) == "" {
		return nil, fmt.Errorf("mysql: DSN 不能为空")
	}
	db, err := sql.Open("mysql", cfg.DSN)
	if err != nil {
		return nil, fmt.Errorf("mysql open: %w", err)
	}
	db.SetMaxOpenConns(cfg.MaxOpenConns)
	db.SetMaxIdleConns(cfg.MaxIdleConns)
	db.SetConnMaxLifetime(cfg.ConnMaxLifetime)
	db.SetConnMaxIdleTime(cfg.ConnMaxIdleTime)

	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("mysql ping: %w", err)
	}
	return db, nil
}

// Statement 表示编译后即将发往 MySQL 的一条 SQL 语句及其多行参数组（PreparedStatement 复用）。
type Statement struct {
	Table     string
	Kind      writeback.MutationKind
	SQL       string
	BatchArgs [][]any
	PKs       []string
}

// Executor 是 MySQL 批量执行抽象（生产用 SQLExecutor，单测可注入 RecordingExecutor）。
type Executor interface {
	ExecStatements(ctx context.Context, stmts []Statement) ([]error, error)
}

// SQLExecutor 基于 *sql.DB 在单事务内按分桶执行 PreparedStatement 批写。
type SQLExecutor struct {
	db *sql.DB
}

// NewSQLExecutor 创建基于真实 MySQL 连接池的执行器。
func NewSQLExecutor(db *sql.DB) *SQLExecutor {
	return &SQLExecutor{db: db}
}

// ExecStatements 在事务内按分桶 PreparedStatement 批量写入，确保出错时完整回滚。
func (e *SQLExecutor) ExecStatements(ctx context.Context, stmts []Statement) ([]error, error) {
	if len(stmts) == 0 {
		return nil, nil
	}
	tx, err := e.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("mysql begin tx: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			// 回滚失败通常因连接已断或事务已终结，主错误已在下方返回。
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
		return errs, fmt.Errorf("mysql batch rolled back")
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("mysql commit: %w", err)
	}
	committed = true
	return errs, nil
}

// Backend 将 writeback.Mutation 批次编译为按 (table, pk) 排序、按 (table, kind, dirtyMask) 分桶的 MySQL 批写语句。
type Backend struct {
	exec Executor
}

// NewBackend 创建 MySQL 批写后端。
func NewBackend(exec Executor) *Backend {
	return &Backend{exec: exec}
}

// Name 返回后端名称。
func (b *Backend) Name() string {
	return "mysql"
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

// ExecuteBatch 按 (table, pk) 升序排序防 InnoDB 死锁，并按 (table, kind, dirtyMask) 分桶复用 SQL 模板。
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
		return nil, fmt.Errorf("mysql execute batch: %w", batchErr)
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

func buildSQL(schema *writeback.Schema, kind writeback.MutationKind, dirty writeback.BitSet) string {
	switch kind {
	case writeback.KindInsert:
		cols := make([]string, 0, len(schema.Fields))
		holders := make([]string, 0, len(schema.Fields))
		for _, f := range schema.Fields {
			cols = append(cols, "`"+f.Column+"`")
			holders = append(holders, "?")
		}
		return fmt.Sprintf("INSERT INTO `%s` (%s) VALUES (%s)",
			schema.Table, strings.Join(cols, ", "), strings.Join(holders, ", "))

	case writeback.KindUpsert:
		cols := make([]string, 0, len(schema.Fields))
		holders := make([]string, 0, len(schema.Fields))
		updates := make([]string, 0, len(schema.Fields))
		for _, f := range schema.Fields {
			cols = append(cols, "`"+f.Column+"`")
			holders = append(holders, "?")
			if !f.IsPK {
				updates = append(updates, fmt.Sprintf("`%s`=VALUES(`%s`)", f.Column, f.Column))
			}
		}
		return fmt.Sprintf("INSERT INTO `%s` (%s) VALUES (%s) ON DUPLICATE KEY UPDATE %s",
			schema.Table, strings.Join(cols, ", "), strings.Join(holders, ", "), strings.Join(updates, ", "))

	case writeback.KindUpdate:
		sets := make([]string, 0, dirty.Count())
		for _, f := range schema.Fields {
			if dirty.Has(f.BitIndex) {
				sets = append(sets, fmt.Sprintf("`%s`=?", f.Column))
			}
		}
		return fmt.Sprintf("UPDATE `%s` SET %s WHERE %s",
			schema.Table, strings.Join(sets, ", "), buildWherePK(schema.PKFields))

	case writeback.KindDelete:
		return fmt.Sprintf("DELETE FROM `%s` WHERE %s",
			schema.Table, buildWherePK(schema.PKFields))

	default:
		return ""
	}
}

func buildWherePK(pkFields []writeback.Field) string {
	conds := make([]string, 0, len(pkFields))
	for _, f := range pkFields {
		conds = append(conds, fmt.Sprintf("`%s`=?", f.Column))
	}
	return strings.Join(conds, " AND ")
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
