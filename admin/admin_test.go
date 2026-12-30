package admin_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/foreveryouyou/agcron/admin"
	"github.com/foreveryouyou/agcron/elector"
	"github.com/foreveryouyou/agcron/executor"
	"github.com/foreveryouyou/agcron/jobstore"
	"github.com/foreveryouyou/agcron/logx"
	"github.com/foreveryouyou/agcron/scheduler"
)

func newAPI(t *testing.T) (*admin.API, *jobstore.RedisStore, *redis.Client) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	e := elector.New(rdb, "leader", "test", time.Second, logx.Noop())
	t.Cleanup(e.Close)
	store := jobstore.New(rdb)
	ex := executor.New(store, "test", nil, logx.Noop())
	sched, err := scheduler.New(store, ex, e, time.Hour, logx.Noop())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sched.Stop)
	return admin.NewWithPrefix(store, "test", e, sched, "/agcron", logx.Noop()), store, rdb
}

func request(mux http.Handler, method, path, body string, headers map[string]string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(method, path, strings.NewReader(body))
	for k, v := range headers {
		r.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, r)
	return w
}

func TestAdminTokenGuard(t *testing.T) {
	api, _, _ := newAPI(t)
	api.SetToken("s3cr3t")
	mux := api.Mux()

	if w := request(mux, http.MethodGet, "/agcron/api/status?with_jobs=0", "", nil); w.Code != 401 {
		t.Fatalf("missing token -> %d, want 401", w.Code)
	}
	if w := request(mux, http.MethodGet, "/agcron/api/status?with_jobs=0", "",
		map[string]string{"X-Admin-Token": "wrong"}); w.Code != 401 {
		t.Fatalf("wrong token -> %d, want 401", w.Code)
	}
	for name, tc := range map[string]struct {
		path    string
		headers map[string]string
	}{
		"header":  {"/agcron/api/status?with_jobs=0", map[string]string{"X-Admin-Token": "s3cr3t"}},
		"bearer":  {"/agcron/api/status?with_jobs=0", map[string]string{"Authorization": "Bearer s3cr3t"}},
		"browser": {"/agcron/api/status?with_jobs=0&token=s3cr3t", nil},
	} {
		if w := request(mux, http.MethodGet, tc.path, "", tc.headers); w.Code != 200 {
			t.Fatalf("%s token -> %d, want 200", name, w.Code)
		}
	}
}

func TestShellJobRequiresOptIn(t *testing.T) {
	api, _, _ := newAPI(t)
	mux := api.Mux()
	body := `{"id":"job-shell","name":"sh","type":"shell","schedule":"*/5 * * * * *","withSeconds":true,"enabled":true,"shell":{"command":"echo hi"}}`
	if w := request(mux, http.MethodPost, "/agcron/api/jobs", body, nil); w.Code != 403 {
		t.Fatalf("shell job without opt-in -> %d, want 403", w.Code)
	}
	api.SetAllowShell(true)
	if w := request(mux, http.MethodPost, "/agcron/api/jobs", body, nil); w.Code != 201 {
		t.Fatalf("shell job with opt-in -> %d (%s), want 201", w.Code, w.Body.String())
	}
	if w := request(mux, http.MethodGet, "/agcron/api/jobs/job-shell", "", nil); w.Code != 200 {
		t.Fatalf("get created job -> %d, want 200", w.Code)
	}
}

func TestActionRoutesRequirePost(t *testing.T) {
	api, _, _ := newAPI(t)
	mux := api.Mux()
	if w := request(mux, http.MethodGet, "/agcron/api/jobs/job-1/pause", "", nil); w.Code != 405 {
		t.Fatalf("GET /pause -> %d, want 405", w.Code)
	}
	if w := request(mux, http.MethodGet, "/agcron/api/jobs/job-1/run", "", nil); w.Code != 405 {
		t.Fatalf("GET /run -> %d, want 405", w.Code)
	}
	if w := request(mux, http.MethodPost, "/agcron/api/jobs/job-1/foo/run", "", nil); w.Code != 404 {
		t.Fatalf("unknown action -> %d, want 404", w.Code)
	}
}

func TestRunNowRejectsFollower(t *testing.T) {
	api, store, rdb := newAPI(t)
	// Give the leadership lock to someone else.
	if err := rdb.Set(context.Background(), "leader", "other", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	_ = store.Put(context.Background(), jobstore.JobDef{
		ID: "job-1", Name: "demo", Type: jobstore.JobTypeFunc,
		Schedule: "0 0 * * *", Enabled: true, Func: "noop",
	})
	if w := request(api.Mux(), http.MethodPost, "/agcron/api/jobs/job-1/run", "", nil); w.Code != 403 {
		t.Fatalf("/run on follower -> %d (%s), want 403", w.Code, w.Body.String())
	}
}

func TestInvalidPagingParamsRejected(t *testing.T) {
	api, _, _ := newAPI(t)
	mux := api.Mux()
	for _, q := range []string{"limit=-1", "offset=-2", "limit=abc"} {
		if w := request(mux, http.MethodGet, "/agcron/api/jobs?"+q, "", nil); w.Code != 400 {
			t.Fatalf("%s -> %d, want 400", q, w.Code)
		}
	}
	if w := request(mux, http.MethodGet, "/agcron/api/jobs?limit=1", "", nil); w.Code != 200 {
		t.Fatalf("valid limit -> %d, want 200", w.Code)
	}
}

func TestStatusReportsStoreFailure(t *testing.T) {
	api, _, rdb := newAPI(t)
	_ = rdb.Close() // force the store read to fail
	if w := request(api.Mux(), http.MethodGet, "/agcron/api/status", "", nil); w.Code != 500 {
		t.Fatalf("status with broken store -> %d, want 500", w.Code)
	}
}
