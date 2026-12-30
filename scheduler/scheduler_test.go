package scheduler

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"

	"github.com/foreveryouyou/agcron/elector"
	"github.com/foreveryouyou/agcron/executor"
	"github.com/foreveryouyou/agcron/jobstore"
	"github.com/foreveryouyou/agcron/logx"
)

// memStore is a minimal in-memory jobstore.Store for reconciler tests.
type memStore struct {
	mu    sync.Mutex
	jobs  map[string]jobstore.JobDef
	execs map[string]jobstore.ExecutionRecord
}

func newMemStore() *memStore {
	return &memStore{
		jobs:  make(map[string]jobstore.JobDef),
		execs: make(map[string]jobstore.ExecutionRecord),
	}
}

func (m *memStore) List(context.Context) (map[string]jobstore.JobDef, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]jobstore.JobDef, len(m.jobs))
	for k, v := range m.jobs {
		out[k] = v
	}
	return out, nil
}

func (m *memStore) Get(_ context.Context, id string) (jobstore.JobDef, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	d, ok := m.jobs[id]
	return d, ok, nil
}

func (m *memStore) Put(_ context.Context, d jobstore.JobDef) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.jobs[d.ID] = d
	return nil
}

func (m *memStore) Delete(_ context.Context, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.jobs, id)
	return nil
}

func (m *memStore) OnExecuted(_ context.Context, rec jobstore.ExecutionRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.execs[rec.JobID] = rec
	return nil
}

func (m *memStore) LastExecution(_ context.Context, id string) (jobstore.ExecutionRecord, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.execs[id]
	return rec, ok, nil
}

func (m *memStore) ExecutionHistory(_ context.Context, id string, opts jobstore.HistoryOptions) ([]jobstore.ExecutionRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if rec, ok := m.execs[id]; ok {
		return []jobstore.ExecutionRecord{rec}, nil
	}
	return nil, nil
}

func newTestScheduler(t *testing.T, store jobstore.Store) *Scheduler {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	e := elector.New(rdb, "leader", "test", time.Second, logx.Noop())
	t.Cleanup(e.Close)
	ex := executor.New(store, "test", nil, logx.Noop())
	s, err := New(store, ex, e, 20*time.Millisecond, logx.Noop())
	if err != nil {
		t.Fatal(err)
	}
	s.Start()
	t.Cleanup(s.Stop)
	return s
}

func localSnapshot(s *Scheduler) map[string]localEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]localEntry, len(s.local))
	for k, v := range s.local {
		out[k] = v
	}
	return out
}

func waitLocal(t *testing.T, s *Scheduler, want int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if len(localSnapshot(s)) == want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("local job count = %d, want %d", len(localSnapshot(s)), want)
}

func waitUIDChange(t *testing.T, s *Scheduler, id string, old uuid.UUID) uuid.UUID {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cur, ok := localSnapshot(s)[id]; ok && cur.uid != old {
			return cur.uid
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("job %s was not rebuilt after a schedule change", id)
	return uuid.Nil
}

func TestReconcileAddUpdateRemove(t *testing.T) {
	store := newMemStore()
	s := newTestScheduler(t, store)
	waitLocal(t, s, 0)

	base := jobstore.JobDef{
		ID: "job-1", Name: "demo", Type: jobstore.JobTypeFunc,
		Schedule: "*/5 * * * * *", WithSeconds: true, Enabled: true, Func: "noop",
	}
	if err := store.Put(context.Background(), base); err != nil {
		t.Fatal(err)
	}
	waitLocal(t, s, 1)
	first := localSnapshot(s)["job-1"].uid

	changed := base
	changed.Schedule = "*/10 * * * * *"
	if err := store.Put(context.Background(), changed); err != nil {
		t.Fatal(err)
	}
	waitUIDChange(t, s, "job-1", first)

	if err := store.Delete(context.Background(), "job-1"); err != nil {
		t.Fatal(err)
	}
	waitLocal(t, s, 0)
}

func TestStopIsIdempotent(t *testing.T) {
	store := newMemStore()
	s := newTestScheduler(t, store)
	s.Stop()
	s.Stop()
}

func TestValidateSchedule(t *testing.T) {
	if err := ValidateSchedule("*/5 * * * * *", true); err != nil {
		t.Fatalf("valid 6-field cron rejected: %v", err)
	}
	if err := ValidateSchedule("*/5 * * * * *", false); err == nil {
		t.Fatal("6-field cron accepted as a 5-field schedule")
	}
}
