// Package agcron is a distributed, Redis-backed cron library. It wraps gocron
// with a Redis leader election and a shared job store, so a cluster of
// processes runs each scheduled job exactly once — on the leader instance —
// while followers stay warm and take over if the leader dies.
//
// Minimal usage:
//
//	eng, err := agcron.New(ctx, agcron.Config{
//		RedisAddr: "localhost:6379",
//		InstanceID: "node-1",
//		Funcs:      executor.FuncRegistry{"sayHello": sayHello},
//		Seed:       []jobstore.JobDef{ /* ... */ },
//	})
//	if err != nil { log.Fatal(err) }
//	// 同时监听 ctx 取消与默认退出信号,收到后自动优雅停止
//	eng.Start(ctx)
//	defer eng.Stop() // 幂等,可安全重复调用
package agcron

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/foreveryouyou/agcron/admin"
	"github.com/foreveryouyou/agcron/elector"
	"github.com/foreveryouyou/agcron/executor"
	"github.com/foreveryouyou/agcron/jobstore"
	"github.com/foreveryouyou/agcron/logx"
	"github.com/foreveryouyou/agcron/scheduler"
)

// Config configures an Engine.
type Config struct {
	RedisAddr   string                // Redis address, e.g. "localhost:6379"
	RedisDb     int                   // Redis DB number; <=0 means the default DB 0
	RedisPass   string                // Redis password (may be empty)
	RedisUser   string                // Redis username (may be empty; for ACL-enabled servers)
	RedisPrefix string                // Redis key prefix; defaults to "cron", avoids collisions when sharing one Redis DB
	InstanceID  string                // unique per process; defaults to hostname
	ElectorKey  string                // Redis key used for leader election
	ElectorTTL  time.Duration         // leader lock TTL; <=0 means 10s
	Reconcile   time.Duration         // reconciler poll interval; <=0 means 5s
	Store       jobstore.Store        // job store; defaults to a Redis-backed store
	Funcs       executor.FuncRegistry // Go-function jobs keyed by name
	Seed        []jobstore.JobDef     // seeded only when the store is empty
	AdminAddr   string                // if non-empty, serves the admin HTTP API here
	AdminPrefix string                // URL prefix of the admin UI/API; empty means "/agcron", "/" mounts at the server root
	AdminUser   string                // optional HTTP Basic Auth username for the admin UI/API; defaults to "admin"
	AdminToken  string                // optional HTTP Basic Auth password for the admin UI/API; empty keeps it unauthenticated
	AllowShell  bool                  // opt-in for shell jobs; false by default (they execute commands on the leader)
	HTTPTimeout time.Duration         // timeout for http jobs; <=0 means 10s
	JobTimeout  time.Duration         // deadline for the ctx passed to a job; <=0 means unlimited
	Logger      logx.Logger           // optional custom logger; nil uses logx.Default
}

// DefaultStopSignals are watched by Start when it receives a non-nil but
// empty signals slice. SIGKILL is intentionally absent: it cannot be caught.
var DefaultStopSignals = []os.Signal{
	syscall.SIGINT,
	syscall.SIGTERM,
	syscall.SIGQUIT,
}

// Engine ties together the store, executor, elector and scheduler.
type Engine struct {
	cfg      Config
	rdb      *redis.Client
	store    jobstore.Store
	exec     *executor.Executor
	elector  *elector.RedisElector
	sched    *scheduler.Scheduler
	admin    *admin.API
	log      logx.Logger
	adminSrv atomic.Pointer[http.Server] // set when Start serves the admin API itself

	mu         sync.Mutex // guards signalStop against a concurrent Stop
	stopOnce   sync.Once
	signalStop context.CancelFunc
	done       chan struct{} // closed once Stop completes; see Done
}

// New constructs and wires up an Engine. It pings Redis and, if Seed is
// provided, populates the store when empty.
func New(ctx context.Context, cfg Config) (eng *Engine, err error) {
	if cfg.InstanceID == "" {
		cfg.InstanceID, _ = os.Hostname()
	}
	// All Redis keys share a fixed "agcron" segment in the middle so a custom
	// KeyPrefix is simply prepended, e.g. "my:" -> "my:agcron:jobs".
	// An empty KeyPrefix yields the bare "agcron:*" keys. A non-empty
	// KeyPrefix is normalized to end with ":" so users may pass "my" or "my:".
	if cfg.RedisPrefix != "" && !strings.HasSuffix(cfg.RedisPrefix, ":") {
		cfg.RedisPrefix += ":"
	}
	prefix := cfg.RedisPrefix + "agcron"
	if cfg.ElectorKey == "" {
		cfg.ElectorKey = prefix + ":leader"
	}
	lg := logx.With(cfg.Logger)

	// Keep the client timeouts aligned with the elector: an election operation
	// must not be cut short by a shorter ReadTimeout (the old 2s election
	// timeout vs go-redis' 3s default caused spurious leadership loss).
	ioTimeout := elector.OpTimeout(cfg.ElectorTTL) + time.Second
	rdb := redis.NewClient(&redis.Options{
		Addr:         cfg.RedisAddr,
		DB:           cfg.RedisDb,
		Password:     cfg.RedisPass,
		Username:     cfg.RedisUser,
		DialTimeout:  5 * time.Second,
		ReadTimeout:  ioTimeout,
		WriteTimeout: ioTimeout,
	})
	// The elector starts campaigning immediately. If construction fails after
	// that point we must stop it and close the client, otherwise a "ghost
	// leader" keeps renewing the lock forever with no scheduler behind it.
	var e *elector.RedisElector
	defer func() {
		if err == nil {
			return
		}
		if e != nil {
			e.Close()
		}
		_ = rdb.Close()
	}()
	if err := rdb.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("redis ping failed: %w", err)
	}

	store := cfg.Store
	if store == nil {
		rs := jobstore.NewWithPrefix(rdb, prefix) // default: Redis-backed store, namespaced by KeyPrefix
		rs.SetLogger(lg)
		store = rs
	}
	exec := executor.New(store, cfg.InstanceID, cfg.Funcs, lg)
	exec.SetAllowShell(cfg.AllowShell)
	exec.SetHTTPTimeout(cfg.HTTPTimeout)
	e = elector.New(rdb, cfg.ElectorKey, cfg.InstanceID, cfg.ElectorTTL, lg)
	sched, err := scheduler.New(store, exec, e, cfg.Reconcile, lg)
	if err != nil {
		return nil, fmt.Errorf("create scheduler failed: %w", err)
	}
	sched.SetJobTimeout(cfg.JobTimeout)
	api := admin.NewWithPrefix(store, cfg.InstanceID, e, sched, cfg.AdminPrefix, lg)
	api.SetFuncNames(exec.FuncNames)
	api.SetBasicAuth(cfg.AdminUser, cfg.AdminToken)
	api.SetAllowShell(cfg.AllowShell)

	eng = &Engine{
		cfg:     cfg,
		rdb:     rdb,
		store:   store,
		exec:    exec,
		elector: e,
		sched:   sched,
		admin:   api,
		log:     lg,
		done:    make(chan struct{}),
	}

	if len(cfg.Seed) > 0 {
		if err := jobstore.SeedIfEmpty(ctx, store, cfg.Seed); err != nil {
			return nil, fmt.Errorf("seed jobs failed: %w", err)
		}
	}
	return eng, nil
}

// Start begins scheduling and, if configured, serves the admin API.
// The engine stops gracefully when ctx is canceled or a watched signal is
// received (whichever comes first). If signals is nil or empty,
// DefaultStopSignals (SIGINT/SIGTERM/SIGQUIT) are watched; otherwise the
// given signals are watched.
//
// ctx must be non-nil. Start should be called exactly once per Engine.
func (e *Engine) Start(ctx context.Context, signals ...os.Signal) {
	e.sched.Start()
	if e.cfg.AdminAddr != "" {
		srv := &http.Server{
			Addr:              e.cfg.AdminAddr,
			Handler:           e.admin.Mux(),
			ReadHeaderTimeout: 5 * time.Second,
			ReadTimeout:       15 * time.Second,
			WriteTimeout:      30 * time.Second,
			IdleTimeout:       60 * time.Second,
		}
		e.adminSrv.Store(srv)
		go func() {
			e.log.Infof("[%s] admin on %s%s", e.cfg.InstanceID, e.cfg.AdminAddr, e.admin.Prefix())
			if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				e.log.Errorf("admin http error: %v", err)
			}
		}()
	}
	e.watchStopSignals(ctx, signals)
}

// watchStopSignals stops the engine when ctx is canceled or a watched signal
// is received. See Start for the signals semantics.
func (e *Engine) watchStopSignals(ctx context.Context, signals []os.Signal) {
	if len(signals) == 0 {
		signals = DefaultStopSignals
	}
	sigCtx, stop := signal.NotifyContext(context.Background(), signals...)
	e.mu.Lock()
	e.signalStop = stop
	e.mu.Unlock()
	go func() {
		select {
		case <-ctx.Done():
		case <-sigCtx.Done():
		}
		e.Stop()
	}()
}

// Stop shuts the scheduler down, releases the leadership lock and closes Redis.
// It is safe to call multiple times; only the first call has any effect.
func (e *Engine) Stop() {
	e.stopOnce.Do(func() {
		e.log.Infof("[%s] stopping engine", e.cfg.InstanceID)
		e.mu.Lock()
		stop := e.signalStop
		e.mu.Unlock()
		if stop != nil {
			stop()
		}
		if srv := e.adminSrv.Load(); srv != nil {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			if err := srv.Shutdown(shutdownCtx); err != nil {
				e.log.Errorf("[%s] admin shutdown error: %v", e.cfg.InstanceID, err)
			}
			cancel()
		}
		e.sched.Stop()
		e.elector.Close()
		_ = e.rdb.Close()
		close(e.done)
	})
}

// Done returns a channel that is closed once the engine has fully stopped
// (graceful shutdown finished, leadership released, Redis closed). Block on
// it instead of select {} so the process can exit after a stop signal:
//
//	eng.Start(context.Background())
//	<-eng.Done()
func (e *Engine) Done() <-chan struct{} { return e.done }

// Store returns the underlying job store for direct read/write access.
func (e *Engine) Store() jobstore.Store { return e.store }

// Mux returns the admin HTTP handler so you can mount it on your own server.
func (e *Engine) Mux() http.Handler { return e.admin.Mux() }

// RegisterFunc registers (or replaces) a Go-function job by name.
func (e *Engine) RegisterFunc(name string, fn executor.JobFunc) {
	e.exec.RegisterFunc(name, fn)
}

// IsLeader reports whether this instance currently holds leadership.
func (e *Engine) IsLeader() bool { return e.elector.IsLeaderNow() }
