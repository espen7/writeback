package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/espen7/writeback/pkg/mysql"
	"github.com/espen7/writeback/pkg/writeback"
)

type dryRunExecutor struct {
	mu    sync.Mutex
	stmts []mysql.Statement
}

func (d *dryRunExecutor) ExecStatements(_ context.Context, stmts []mysql.Statement) ([]error, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.stmts = append(d.stmts, stmts...)
	return make([]error, len(stmts)), nil
}

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	exec := &dryRunExecutor{}
	backend := mysql.NewBackend(exec)

	ackCh := make(chan writeback.Ack, 16)
	writer := writeback.NewShardedWriter(context.Background(), backend, writeback.Options{
		Shards:       1, // 单分片便于直观展示跨行同 mask 分桶效果
		QueueSize:    64,
		BatchSize:    16,
		FlushTimeout: 10 * time.Millisecond,
		Logger:       logger,
		OnAck: func(ack writeback.Ack) {
			ackCh <- ack
		},
	})

	store := writeback.NewStore(logger, 16)
	u1 := NewUserProfile(1001, "Alice")
	u2 := NewUserProfile(1002, "Bob")
	store.Track(u1)
	store.Track(u2)

	// Same dirty mask across rows gets bucketed into one UPDATE statement.
	u1.SetLevel(5)
	u1.SetGold(300)
	u2.SetLevel(8)
	u2.SetGold(900)

	if _, err := store.Flush(writer); err != nil {
		logger.Error("flush failed", "err", err)
		os.Exit(1)
	}
	for i := 0; i < 2; i++ {
		store.ApplyAck(<-ackCh)
	}

	// Composite field mutated twice, marshaled to JSON once at flush time.
	u1.MutateSettings(func(s *UserSettings) {
		s.SoundOn = false
		s.Tags = []string{"vip"}
	})
	u1.MutateSettings(func(s *UserSettings) {
		s.Tags = append(s.Tags, "founder")
		s.Counts = map[string]int64{"logins": 7}
	})
	if _, err := store.Flush(writer); err != nil {
		logger.Error("flush settings failed", "err", err)
		os.Exit(1)
	}
	store.ApplyAck(<-ackCh)
	writer.Close()

	for i, st := range exec.stmts {
		fmt.Printf("SQL#%d [%s rows=%d pks=%v]: %s\n", i+1, st.Kind, len(st.BatchArgs), st.PKs, st.SQL)
	}
}
