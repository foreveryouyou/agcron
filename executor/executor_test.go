package executor_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/foreveryouyou/agcron/executor"
	"github.com/foreveryouyou/agcron/jobstore"
	"github.com/foreveryouyou/agcron/logx"
)

func newExecutor(t *testing.T, funcs executor.FuncRegistry) (*executor.Executor, jobstore.Store) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	store := jobstore.New(rdb)
	return executor.New(store, "test", funcs, logx.Noop()), store
}

func putHTTPJob(t *testing.T, store jobstore.Store, url string) {
	t.Helper()
	if err := store.Put(context.Background(), jobstore.JobDef{
		ID: "job-http", Name: "http", Type: jobstore.JobTypeHTTP, Enabled: true,
		HTTP: jobstore.HTTPConfig{Method: http.MethodGet, URL: url},
	}); err != nil {
		t.Fatal(err)
	}
}

func TestHTTPNon2xxIsFailure(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(500)
		_, _ = w.Write([]byte(`{"err":"boom"}`))
	}))
	defer srv.Close()
	ex, store := newExecutor(t, nil)
	putHTTPJob(t, store, srv.URL)

	ex.ForceRun(context.Background(), "job-http")
	rec, ok, err := store.LastExecution(context.Background(), "job-http")
	if err != nil || !ok {
		t.Fatalf("no execution record: ok=%v err=%v", ok, err)
	}
	if rec.Success || rec.HTTPStatus != 500 || !strings.Contains(rec.Error, "http status 500") {
		t.Fatalf("non-2xx must fail: %+v", rec)
	}
}

func TestHTTPResponseBodyIsBounded(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(strings.Repeat("x", 256<<10)))
	}))
	defer srv.Close()
	ex, store := newExecutor(t, nil)
	putHTTPJob(t, store, srv.URL)

	ex.ForceRun(context.Background(), "job-http")
	rec, _, _ := store.LastExecution(context.Background(), "job-http")
	if !rec.Success {
		t.Fatalf("200 response should succeed: %+v", rec)
	}
	if len(rec.Result) > 203 {
		t.Fatalf("recorded result is not truncated: len=%d", len(rec.Result))
	}
}

func TestPanicBecomesFailureRecord(t *testing.T) {
	ex, store := newExecutor(t, executor.FuncRegistry{
		"boom": func(context.Context, jobstore.JobDef) (string, error) { panic("boom") },
	})
	_ = store.Put(context.Background(), jobstore.JobDef{
		ID: "job-panic", Name: "panic", Type: jobstore.JobTypeFunc, Enabled: true, Func: "boom",
	})

	ex.ForceRun(context.Background(), "job-panic")
	rec, ok, _ := store.LastExecution(context.Background(), "job-panic")
	if !ok || rec.Success || !strings.Contains(rec.Error, "panic") {
		t.Fatalf("panic must be recorded as failure: ok=%v rec=%+v", ok, rec)
	}
}

func TestShellDisabledByDefault(t *testing.T) {
	ex, store := newExecutor(t, nil)
	_ = store.Put(context.Background(), jobstore.JobDef{
		ID: "job-shell", Name: "shell", Type: jobstore.JobTypeShell, Enabled: true,
		Shell: jobstore.ShellConfig{Command: "echo hi"},
	})

	ex.ForceRun(context.Background(), "job-shell")
	rec, ok, _ := store.LastExecution(context.Background(), "job-shell")
	if !ok || rec.Success || !strings.Contains(rec.Error, "disabled") {
		t.Fatalf("shell job must be refused by default: ok=%v rec=%+v", ok, rec)
	}
}

func TestRegisterFuncOnEmptyRegistry(t *testing.T) {
	ex, _ := newExecutor(t, nil)
	ex.RegisterFunc("late", func(context.Context, jobstore.JobDef) (string, error) { return "", nil })
	names := ex.FuncNames()
	if len(names) != 1 || names[0] != "late" {
		t.Fatalf("FuncNames() = %v, want [late]", names)
	}
}
