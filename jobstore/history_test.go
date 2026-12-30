package jobstore

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestRedisStoreExecutionHistory(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()

	s := NewWithPrefix(rdb, "test")
	ctx := context.Background()
	base := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	for i := 0; i < 3; i++ {
		rec := ExecutionRecord{
			JobID:     "job-1",
			JobName:   "demo",
			StartedAt: base.Add(time.Duration(i) * time.Minute),
			CreatedAt: base.Add(time.Duration(i) * time.Second),
			Success:   i != 1,
		}
		if err := s.OnExecuted(ctx, rec); err != nil {
			t.Fatalf("OnExecuted #%d: %v", i, err)
		}
	}

	last, ok, err := s.LastExecution(ctx, "job-1")
	if err != nil || !ok {
		t.Fatalf("LastExecution = (%+v, %v, %v)", last, ok, err)
	}
	if last.CreatedAt.IsZero() {
		t.Fatal("LastExecution created_at should be populated")
	}

	all, err := s.ExecutionHistory(ctx, "job-1", HistoryOptions{})
	if err != nil {
		t.Fatalf("ExecutionHistory: %v", err)
	}
	if len(all) != 3 {
		t.Fatalf("history len = %d, want 3", len(all))
	}
	if !all[0].CreatedAt.After(all[1].CreatedAt) || !all[1].CreatedAt.After(all[2].CreatedAt) {
		t.Fatalf("history not newest first: %+v", all)
	}

	limited, err := s.ExecutionHistory(ctx, "job-1", HistoryOptions{Limit: 2})
	if err != nil {
		t.Fatalf("limited history: %v", err)
	}
	if len(limited) != 2 {
		t.Fatalf("limited len = %d, want 2", len(limited))
	}

	recent, err := s.ExecutionHistory(ctx, "job-1", HistoryOptions{Since: all[2].CreatedAt.Add(time.Millisecond)})
	if err != nil {
		t.Fatalf("filtered history: %v", err)
	}
	if len(recent) != 2 {
		t.Fatalf("Since filter len = %d, want 2", len(recent))
	}

	empty, err := s.ExecutionHistory(ctx, "missing", HistoryOptions{})
	if err != nil || len(empty) != 0 {
		t.Fatalf("missing job history = (%+v, %v)", empty, err)
	}
}
