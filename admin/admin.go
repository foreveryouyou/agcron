// Package admin exposes a tiny HTTP control surface so you can modify jobs at
// runtime and watch leadership. Changes are written to the shared store; the
// reconciler on every instance picks them up, so a single write converges the
// cluster.
package admin

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/foreveryouyou/agcron/elector"
	"github.com/foreveryouyou/agcron/jobstore"
	"github.com/foreveryouyou/agcron/logx"
	"github.com/foreveryouyou/agcron/scheduler"
)

// API exposes a tiny control surface so you can modify jobs at runtime and
// watch leadership. Changes are written to the shared store; the reconciler
// on every instance picks them up, so a single write converges the cluster.
type API struct {
	store      jobstore.Store
	instID     string
	elector    *elector.RedisElector
	sched      *scheduler.Scheduler
	log        logx.Logger
	prefix     string          // URL prefix of the admin UI/API, e.g. "/agcron"
	funcs      func() []string // returns registered func names; optional, nil means "unknown"
	authUser   string          // HTTP Basic Auth username guarding the whole admin surface
	authPass   string          // HTTP Basic Auth password; empty keeps admin unauthenticated
	allowShell bool            // whether the API may create/update shell jobs
}

// jobView enriches a JobDef with its most recent execution result.
type jobView struct {
	jobstore.JobDef
	LastExecution *jobstore.ExecutionRecord `json:"last_execution,omitempty"`
}

// withExec augments a JobDef view with its last execution record (if any).
func (a *API) withExec(ctx context.Context, d jobstore.JobDef) jobView {
	v := jobView{JobDef: d}
	rec, ok, err := a.store.LastExecution(ctx, d.ID)
	if err != nil {
		a.log.Warnf("[admin] last execution of %s error: %v", d.ID, err)
		return v
	}
	if ok {
		v.LastExecution = &rec
	}
	return v
}

// New constructs the admin API with the default "/agcron" URL prefix. log is
// optional; a nil value uses the logx.Default logger.
func New(store jobstore.Store, instID string, e *elector.RedisElector, sched *scheduler.Scheduler, log logx.Logger) *API {
	return NewWithPrefix(store, instID, e, sched, "", log)
}

// NewWithPrefix is like New but mounts the admin UI/API under the given URL
// prefix, e.g. "/agcron" serves the UI at /agcron and the API at
// /agcron/api/*. An empty prefix uses the default "/agcron"; "/" mounts the
// admin at the server root (the pre-prefix behaviour).
func NewWithPrefix(store jobstore.Store, instID string, e *elector.RedisElector, sched *scheduler.Scheduler, prefix string, log logx.Logger) *API {
	return &API{
		store:   store,
		instID:  instID,
		elector: e,
		sched:   sched,
		log:     logx.With(log),
		prefix:  normalizePrefix(prefix),
	}
}

// normalizePrefix ensures the prefix has a leading "/" and no trailing "/".
// "" falls back to "/agcron"; "/" means "no prefix" (mount at root).
func normalizePrefix(p string) string {
	if p == "" {
		return "/agcron"
	}
	if p == "/" {
		return ""
	}
	if !strings.HasPrefix(p, "/") {
		p = "/" + p
	}
	return strings.TrimSuffix(p, "/")
}

// Prefix returns the normalized URL prefix the admin UI/API is mounted under,
// e.g. "/agcron" ("" when mounted at the root).
func (a *API) Prefix() string { return a.prefix }

// SetFuncNames wires up the callback that returns the registered func names,
// so GET /api/funcs can offer them to the UI when creating func-type jobs.
func (a *API) SetFuncNames(fn func() []string) { a.funcs = fn }

// SetToken sets the HTTP Basic Auth password guarding the whole admin surface.
// An empty password keeps the historical unauthenticated behaviour; callers
// exposing the admin port outside a trusted network should always set one.
// The username defaults to "admin" and can be changed with SetBasicAuth.
func (a *API) SetToken(token string) { a.SetBasicAuth(a.authUser, token) }

// SetBasicAuth guards the whole admin surface with HTTP Basic Auth. An empty
// password disables authentication. An empty username falls back to "admin".
// Browsers prompt once for the built-in UI and then attach the credentials to
// every same-origin API call automatically, so no secret ever needs to appear
// in the page's JavaScript or in a URL query parameter.
func (a *API) SetBasicAuth(user, pass string) {
	if user == "" {
		user = "admin"
	}
	a.authUser, a.authPass = user, pass
}

// SetAllowShell controls whether the admin API may create or update shell jobs.
func (a *API) SetAllowShell(v bool) { a.allowShell = v }

// checkShell rejects shell jobs unless they were explicitly enabled. The
// executor enforces the same rule, so writing directly to the store cannot
// bypass it.
func (a *API) checkShell(d jobstore.JobDef) error {
	if d.Type == jobstore.JobTypeShell && !a.allowShell {
		return fmt.Errorf("shell jobs are disabled; set Config.AllowShell to enable")
	}
	return nil
}

// requireBasicAuth enforces HTTP Basic Auth on both the UI and the API. The
// WWW-Authenticate challenge triggers the browser's native login dialog for
// the built-in UI, and works with standard clients such as curl -u.
func (a *API) requireBasicAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, pass, ok := r.BasicAuth()
		if !ok ||
			subtle.ConstantTimeCompare([]byte(user), []byte(a.authUser)) != 1 ||
			subtle.ConstantTimeCompare([]byte(pass), []byte(a.authPass)) != 1 {
			w.Header().Set("WWW-Authenticate", `Basic realm="agcron admin", charset="UTF-8"`)
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (a *API) Mux() http.Handler {
	p := a.prefix
	mux := http.NewServeMux()
	mux.HandleFunc(p+"/api/status", a.status)
	mux.HandleFunc(p+"/api/echo", a.echo)
	mux.HandleFunc(p+"/api/funcs", a.funcsHandler)
	mux.HandleFunc(p+"/api/jobs", a.jobs)
	mux.HandleFunc(p+"/api/jobs/", a.jobByID)
	// task management UI: index.html is rendered via html/template with the API
	// prefix injected, so the page's /api/* requests always resolve correctly
	// regardless of the mount path.
	ui := a.ui()
	mux.Handle(p+"/", ui)
	if p != "" {
		// 直接渲染 UI 首页,而不是 301 重定向到 p+"/"。
		// 部分 Web 框架(如 GoFrame)在路由匹配前会剥离 URL.Path 末尾的 "/",
		// 使 "/agcron/" 被还原成 "/agcron" 后再次命中 301,造成无限重定向
		// (ERR_TOO_MANY_REDIRECTS)。模板渲染不依赖请求路径,直接复用 ui 即可。
		mux.HandleFunc(p, ui.ServeHTTP)
	}
	if a.authPass != "" {
		return a.requireBasicAuth(mux)
	}
	return mux
}

// status reports the instance identity, leadership and (by default) every job.
//
// Pass ?with_jobs=0 to skip the job map: the UI does that on every poll and
// fetches its current page from GET /api/jobs instead, so a large job set no
// longer forces a full read plus one LastExecution lookup per job on each
// refresh. Omitting the parameter keeps the original behaviour.
func (a *API) status(w http.ResponseWriter, r *http.Request) {
	resp := map[string]any{
		"instance_id": a.instID,
		"is_leader":   a.elector.IsLeaderNow(),
	}
	if r.URL.Query().Get("with_jobs") != "0" {
		defs, err := a.store.List(r.Context())
		if err != nil {
			a.log.Errorf("[admin] status list error: %v", err)
			writeJSON(w, 500, map[string]string{"error": err.Error()})
			return
		}
		jobs := make(map[string]jobView, len(defs))
		for id, d := range defs {
			jobs[id] = a.withExec(r.Context(), d)
		}
		resp["jobs"] = jobs
	}
	writeJSON(w, 200, resp)
}

// echo is a self-contained HTTP target the http-type demo job calls.
func (a *API) echo(w http.ResponseWriter, r *http.Request) {
	b, _ := io.ReadAll(r.Body)
	a.log.Debugf("[echo %s] %s %s body=%s", a.instID, r.Method, r.URL.Path, string(b))
	w.WriteHeader(200)
	_, _ = w.Write([]byte(`{"ok":true}`))
}

// funcsHandler returns the names of all registered Go functions, sorted, so the
// UI can render a dropdown when creating/editing func-type jobs.
func (a *API) funcsHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	names := []string{}
	if a.funcs != nil {
		names = a.funcs()
	}
	writeJSON(w, 200, map[string]any{"funcs": names})
}

func (a *API) jobs(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		if err := validatePaging(r); err != nil {
			writeJSON(w, 400, map[string]string{"error": err.Error()})
			return
		}
		// jobstore.AsPager picks the store's own paging implementation when it
		// has one (e.g. mysqlstore pushes LIMIT/OFFSET into SQL) and otherwise
		// falls back to listing everything in memory. The admin layer stays
		// unaware of which path is taken.
		res, err := jobstore.AsPager(a.store).ListPage(r.Context(), listOptions(r))
		if err != nil {
			writeJSON(w, 500, map[string]string{"error": err.Error()})
			return
		}
		jobs := make([]jobView, 0, len(res.Jobs))
		for _, d := range res.Jobs {
			jobs = append(jobs, a.withExec(r.Context(), d))
		}
		writeTotalCount(w, res.Total)
		writeJSON(w, 200, jobs)
	case http.MethodPost:
		var d jobstore.JobDef
		if err := json.NewDecoder(r.Body).Decode(&d); err != nil {
			writeJSON(w, 400, map[string]string{"error": err.Error()})
			return
		}
		if d.ID == "" {
			writeJSON(w, 400, map[string]string{"error": "id required"})
			return
		}
		if err := a.checkShell(d); err != nil {
			writeJSON(w, 403, map[string]string{"error": err.Error()})
			return
		}
		if err := scheduler.ValidateSchedule(d.Schedule, d.WithSeconds); err != nil {
			writeJSON(w, 400, map[string]string{"error": err.Error()})
			return
		}
		if _, ok, err := a.store.Get(r.Context(), d.ID); err != nil {
			writeJSON(w, 500, map[string]string{"error": err.Error()})
			return
		} else if ok {
			writeJSON(w, 409, map[string]string{"error": "job id already exists: " + d.ID})
			return
		}
		if err := a.store.Put(r.Context(), d); err != nil {
			writeJSON(w, 500, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, 201, d)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (a *API) jobByID(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, a.prefix+"/api/jobs/")
	jobID, action, _ := strings.Cut(rest, "/")
	if jobID == "" {
		w.WriteHeader(404)
		return
	}
	switch action {
	case "history":
		if r.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		a.history(w, r, jobID)
		return
	case "pause", "resume", "run":
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		switch action {
		case "pause":
			a.setEnabled(w, r, jobID, false)
		case "resume":
			a.setEnabled(w, r, jobID, true)
		case "run":
			switch err := a.sched.RunNow(r.Context(), jobID); {
			case err == nil:
				writeJSON(w, 200, map[string]string{"ok": "true", "job_id": jobID, "triggered_on": a.instID})
			case errors.Is(err, scheduler.ErrNotLeader):
				writeJSON(w, 403, map[string]string{"error": "only the leader can run jobs"})
			case errors.Is(err, scheduler.ErrJobNotFound):
				writeJSON(w, 404, map[string]string{"error": "job not found"})
			case errors.Is(err, scheduler.ErrRunBusy):
				writeJSON(w, 429, map[string]string{"error": "too many manual runs"})
			default:
				writeJSON(w, 500, map[string]string{"error": err.Error()})
			}
		}
		return
	case "", "/":
	default:
		w.WriteHeader(404)
		return
	}
	switch {
	case r.Method == http.MethodPut:
		// update an existing job: 409-free, but the job must already exist
		var d jobstore.JobDef
		if err := json.NewDecoder(r.Body).Decode(&d); err != nil {
			writeJSON(w, 400, map[string]string{"error": err.Error()})
			return
		}
		if d.ID != jobID {
			writeJSON(w, 400, map[string]string{"error": "id mismatch: path id and body id differ"})
			return
		}
		if err := a.checkShell(d); err != nil {
			writeJSON(w, 403, map[string]string{"error": err.Error()})
			return
		}
		if err := scheduler.ValidateSchedule(d.Schedule, d.WithSeconds); err != nil {
			writeJSON(w, 400, map[string]string{"error": err.Error()})
			return
		}
		if _, ok, err := a.store.Get(r.Context(), jobID); err != nil {
			writeJSON(w, 500, map[string]string{"error": err.Error()})
			return
		} else if !ok {
			writeJSON(w, 404, map[string]string{"error": "job not found"})
			return
		}
		if err := a.store.Put(r.Context(), d); err != nil {
			writeJSON(w, 500, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, 200, d)
	case r.Method == http.MethodDelete:
		if err := a.store.Delete(r.Context(), jobID); err != nil {
			writeJSON(w, 500, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, 200, map[string]string{"deleted": jobID})
	default:
		d, ok, err := a.store.Get(r.Context(), jobID)
		if err != nil {
			writeJSON(w, 500, map[string]string{"error": err.Error()})
			return
		}
		if !ok {
			w.WriteHeader(404)
			return
		}
		writeJSON(w, 200, a.withExec(r.Context(), d))
	}
}

func (a *API) setEnabled(w http.ResponseWriter, r *http.Request, id string, enabled bool) {
	d, ok, err := a.store.Get(r.Context(), id)
	if err != nil || !ok {
		w.WriteHeader(404)
		return
	}
	d.Enabled = enabled
	if err := a.store.Put(r.Context(), d); err != nil {
		writeJSON(w, 500, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, 200, d)
}

// history returns a job's execution records, newest first, optionally bounded
// by since/until and limit. Storage failures surface as 500 rather than an
// empty list, so monitoring cannot mistake an outage for "no history".
func (a *API) history(w http.ResponseWriter, r *http.Request, jobID string) {
	opts, err := historyOptions(r)
	if err != nil {
		writeJSON(w, 400, map[string]string{"error": err.Error()})
		return
	}
	recs, err := a.store.ExecutionHistory(r.Context(), jobID, opts)
	if err != nil {
		a.log.Errorf("[admin] history of %s error: %v", jobID, err)
		writeJSON(w, 500, map[string]string{"error": err.Error()})
		return
	}
	if recs == nil {
		recs = []jobstore.ExecutionRecord{}
	}
	writeJSON(w, 200, recs)
}

// historyOptions parses the history endpoint's query parameters:
//
//	limit   max records to return; omitted or 0 uses jobstore's default, values
//	        above MaxHistoryLimit are truncated by Normalize.
//	since   lower bound on created_at (inclusive).
//	until   upper bound on created_at (inclusive).
//
// Both timestamps accept RFC3339 (with optional fractional seconds) as well as
// local wall-clock forms like "2006-01-02 15:04:05" or "2006-01-02T15:04".
func historyOptions(r *http.Request) (jobstore.HistoryOptions, error) {
	q := r.URL.Query()
	var opts jobstore.HistoryOptions
	if raw := strings.TrimSpace(q.Get("limit")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 0 {
			return opts, fmt.Errorf("invalid limit: %q", raw)
		}
		opts.Limit = n
	}
	var err error
	if raw := strings.TrimSpace(q.Get("since")); raw != "" {
		opts.Since, err = parseHistoryTime(raw)
		if err != nil {
			return opts, fmt.Errorf("invalid since: %w", err)
		}
	}
	if raw := strings.TrimSpace(q.Get("until")); raw != "" {
		opts.Until, err = parseHistoryTime(raw)
		if err != nil {
			return opts, fmt.Errorf("invalid until: %w", err)
		}
	}
	if !opts.Since.IsZero() && !opts.Until.IsZero() && opts.Since.After(opts.Until) {
		return opts, fmt.Errorf("since must not be after until")
	}
	return opts.Normalize(), nil
}

func parseHistoryTime(raw string) (time.Time, error) {
	for _, layout := range []string{
		time.RFC3339Nano, time.RFC3339,
		"2006-01-02T15:04:05", "2006-01-02 15:04:05.999", "2006-01-02 15:04:05",
		"2006-01-02T15:04", "2006-01-02 15:04",
	} {
		if t, err := time.ParseInLocation(layout, raw, time.Local); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("expected RFC3339 or YYYY-MM-DD HH:MM:SS")
}

// listOptions parses the list endpoint's paging / filter / sort parameters:
//
//	limit   max items to return; absent or <=0 means "no limit", i.e. a plain
//	        full list, so callers that never pass it keep the original
//	        behaviour. Values above jobstore.MaxPageSize are truncated.
//	offset  items to skip, default 0.
//	q       keyword matched case-insensitively against job id and name.
//	sort    "name" (default) or "id".
//	order   "asc" (default) or "desc".
//
// validatePaging rejects malformed or negative paging parameters instead of
// silently treating them as "no limit" / offset 0.
func validatePaging(r *http.Request) error {
	q := r.URL.Query()
	for _, key := range []string{"limit", "offset"} {
		raw := strings.TrimSpace(q.Get(key))
		if raw == "" {
			continue
		}
		n, err := strconv.Atoi(raw)
		if err != nil {
			return fmt.Errorf("invalid %s: %q", key, raw)
		}
		if n < 0 {
			return fmt.Errorf("%s must be >= 0", key)
		}
	}
	return nil
}

func listOptions(r *http.Request) jobstore.ListOptions {
	q := r.URL.Query()
	opts := jobstore.ListOptions{
		Query:  q.Get("q"),
		SortBy: q.Get("sort"),
		Desc:   strings.EqualFold(q.Get("order"), "desc"),
	}
	if n, err := strconv.Atoi(strings.TrimSpace(q.Get("limit"))); err == nil {
		opts.Limit = n
	}
	if n, err := strconv.Atoi(strings.TrimSpace(q.Get("offset"))); err == nil {
		opts.Offset = n
	}
	return opts.Normalize()
}

// writeTotalCount exposes how many jobs match the current filter so a paging
// caller can compute the page count. It travels in a header because the
// response body stays a plain job array, which keeps existing clients working.
func writeTotalCount(w http.ResponseWriter, total int) {
	w.Header().Set("X-Total-Count", strconv.Itoa(total))
	// Cross-origin callers can only read a header when it is explicitly exposed.
	w.Header().Set("Access-Control-Expose-Headers", "X-Total-Count")
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
