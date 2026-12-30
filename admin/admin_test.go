package admin_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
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

func basicAuth(user, pass string) string {
	return "Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"+pass))
}

func TestAdminBasicAuthGuard(t *testing.T) {
	api, _, _ := newAPI(t)
	api.SetToken("s3cr3t") // defaults to username "admin"
	mux := api.Mux()

	w := request(mux, http.MethodGet, "/agcron/api/status?with_jobs=0", "", nil)
	if w.Code != 401 {
		t.Fatalf("missing auth -> %d, want 401", w.Code)
	}
	if got := w.Header().Get("WWW-Authenticate"); !strings.HasPrefix(got, "Basic ") {
		t.Fatalf("WWW-Authenticate = %q, want Basic challenge", got)
	}
	for name, hdr := range map[string]string{
		"wrong password": basicAuth("admin", "wrong"),
		"wrong user":     basicAuth("other", "s3cr3t"),
		"old x-token":    "",
		"old bearer":     "Bearer s3cr3t",
	} {
		headers := map[string]string{"Authorization": hdr}
		if name == "old x-token" {
			headers = map[string]string{"X-Admin-Token": "s3cr3t"}
		}
		if w := request(mux, http.MethodGet, "/agcron/api/status?with_jobs=0", "", headers); w.Code != 401 {
			t.Fatalf("%s -> %d, want 401", name, w.Code)
		}
	}
	if w := request(mux, http.MethodGet, "/agcron/api/status?with_jobs=0&token=s3cr3t", "", nil); w.Code != 401 {
		t.Fatalf("old query token -> %d, want 401", w.Code)
	}

	// Both the built-in UI and its API calls are protected by the same credentials.
	for _, p := range []string{"/agcron", "/agcron/", "/agcron/api/status?with_jobs=0"} {
		if w := request(mux, http.MethodGet, p, "",
			map[string]string{"Authorization": basicAuth("admin", "s3cr3t")}); w.Code != 200 {
			t.Fatalf("GET %s with basic auth -> %d, want 200", p, w.Code)
		}
	}
}

func TestAdminCustomBasicAuthUser(t *testing.T) {
	api, _, _ := newAPI(t)
	api.SetBasicAuth("ops", "p@ss")
	mux := api.Mux()
	if w := request(mux, http.MethodGet, "/agcron/api/status?with_jobs=0", "",
		map[string]string{"Authorization": basicAuth("admin", "p@ss")}); w.Code != 401 {
		t.Fatalf("default user with custom user configured -> %d, want 401", w.Code)
	}
	if w := request(mux, http.MethodGet, "/agcron/api/status?with_jobs=0", "",
		map[string]string{"Authorization": basicAuth("ops", "p@ss")}); w.Code != 200 {
		t.Fatalf("custom user -> %d, want 200", w.Code)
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

func TestJobHistoryEndpoint(t *testing.T) {
	api, store, rdb := newAPI(t)
	mux := api.Mux()
	ctx := context.Background()
	base := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	for i := 0; i < 3; i++ {
		if err := store.OnExecuted(ctx, jobstore.ExecutionRecord{
			JobID:      "job-1",
			JobName:    "demo",
			StartedAt:  base.Add(time.Duration(i) * time.Minute),
			FinishedAt: base.Add(time.Duration(i) * time.Minute),
			CreatedAt:  base.Add(time.Duration(i) * time.Minute),
			Success:    i != 1,
		}); err != nil {
			t.Fatal(err)
		}
	}

	get := func(path string) []jobstore.ExecutionRecord {
		t.Helper()
		w := request(mux, http.MethodGet, path, "", nil)
		if w.Code != 200 {
			t.Fatalf("GET %s -> %d (%s), want 200", path, w.Code, w.Body.String())
		}
		var recs []jobstore.ExecutionRecord
		if err := json.Unmarshal(w.Body.Bytes(), &recs); err != nil {
			t.Fatalf("decode %s: %v", path, err)
		}
		return recs
	}

	all := get("/agcron/api/jobs/job-1/history")
	if len(all) != 3 || !all[0].CreatedAt.After(all[1].CreatedAt) || !all[1].CreatedAt.After(all[2].CreatedAt) {
		t.Fatalf("history order = %+v, want newest first", all)
	}
	limited := get("/agcron/api/jobs/job-1/history?limit=2")
	if len(limited) != 2 || !limited[0].CreatedAt.Equal(all[0].CreatedAt) {
		t.Fatalf("limit=2 -> %+v", limited)
	}
	filtered := get("/agcron/api/jobs/job-1/history?since=" +
		url.QueryEscape(base.Add(time.Minute).Format(time.RFC3339)) + "&until=" +
		url.QueryEscape(base.Add(2*time.Minute).Format(time.RFC3339)))
	if len(filtered) != 2 {
		t.Fatalf("since/until filter -> %d records, want 2", len(filtered))
	}
	wall := get("/agcron/api/jobs/job-1/history?since=" +
		url.QueryEscape(base.Add(2*time.Minute).In(time.Local).Format("2006-01-02 15:04:05")))
	if len(wall) != 1 {
		t.Fatalf("wall-clock since -> %d records, want 1", len(wall))
	}
	if recs := get("/agcron/api/jobs/missing/history"); len(recs) != 0 {
		t.Fatalf("missing job history -> %+v, want []", recs)
	}

	for _, q := range []string{"limit=-1", "limit=abc", "since=not-a-time", "until=bad",
		"since=" + url.QueryEscape(base.Add(2*time.Minute).Format(time.RFC3339)) +
			"&until=" + url.QueryEscape(base.Format(time.RFC3339))} {
		if w := request(mux, http.MethodGet, "/agcron/api/jobs/job-1/history?"+q, "", nil); w.Code != 400 {
			t.Fatalf("%s -> %d, want 400", q, w.Code)
		}
	}
	if w := request(mux, http.MethodPost, "/agcron/api/jobs/job-1/history", "", nil); w.Code != 405 {
		t.Fatalf("POST /history -> %d, want 405", w.Code)
	}
	if w := request(mux, http.MethodGet, "/agcron/api/jobs/job-1/other/run", "", nil); w.Code != 404 {
		t.Fatalf("unknown action -> %d, want 404", w.Code)
	}
	_ = rdb.Close()
	if w := request(mux, http.MethodGet, "/agcron/api/jobs/job-1/history", "", nil); w.Code != 500 {
		t.Fatalf("history with broken store -> %d, want 500", w.Code)
	}
}
