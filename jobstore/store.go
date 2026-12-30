// Package jobstore defines the cluster-wide store of scheduled job
// definitions. It is interface-based so any backend (Redis, MySQL, in-memory,
// ...) can be plugged in. Every instance in a cluster reads from the same
// store, so a single write (add/update/delete) converges the whole cluster.
package jobstore

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/foreveryouyou/agcron/logx"
)

// ErrNotFound is returned by implementations when a requested key does not
// exist. Get implementations should instead return ok=false; ErrNotFound is
// provided for advanced callers that need to distinguish "missing" from other
// failures in a scan-like context.
var ErrNotFound = errors.New("jobstore: not found")

type Map = map[string]any

// Store is the persistence interface used by the scheduler, executor and admin
// layers. Implementations must be safe for concurrent use from multiple
// goroutines and instances.
type Store interface {
	// List returns all job definitions keyed by ID.
	List(ctx context.Context) (map[string]JobDef, error)
	// Get returns the job with the given ID; ok is false when it does not exist.
	Get(ctx context.Context, id string) (JobDef, bool, error)
	// Put creates or overwrites a job definition (upsert by ID).
	Put(ctx context.Context, d JobDef) error
	// Delete removes the job with the given ID.
	Delete(ctx context.Context, id string) error
	// OnExecuted records the result of a single job execution. Implementations
	// overwrite the latest result per job and may also append to an execution
	// history. The executor calls this once after every run (on the leader).
	OnExecuted(ctx context.Context, rec ExecutionRecord) error
	// LastExecution returns the most recent execution record for the job, or
	// ok=false when none has been recorded yet.
	LastExecution(ctx context.Context, jobID string) (ExecutionRecord, bool, error)
	// ExecutionHistory returns a job's execution records, newest first, bounded
	// by opts. Since/Until filter on CreatedAt (inclusive).
	ExecutionHistory(ctx context.Context, jobID string, opts HistoryOptions) ([]ExecutionRecord, error)
}

// ExecutionRecord describes the outcome of one job execution. It is recorded by
// the executor via Store.OnExecuted and can be retrieved through
// Store.LastExecution, Store.ExecutionHistory or the admin API.
type ExecutionRecord struct {
	JobID      string    `json:"job_id"`                // matches JobDef.ID
	JobName    string    `json:"job_name"`              // denormalized for display
	Instance   string    `json:"instance"`              // instanceID that ran the job (the leader)
	StartedAt  time.Time `json:"started_at"`            // when the run began
	FinishedAt time.Time `json:"finished_at"`           // when the run completed
	CreatedAt  time.Time `json:"created_at,omitempty"`  // when the record was persisted (history tables partition on this)
	Success    bool      `json:"success"`               // true when the run succeeded
	Error      string    `json:"error,omitempty"`       // failure reason; empty on success
	Result     string    `json:"result,omitempty"`      // outcome returned by a func job / HTTP response body (truncated)
	HTTPStatus int       `json:"http_status,omitempty"` // HTTP status; 0 for func jobs
}

const (
	// DefaultHistoryLimit is used when HistoryOptions.Limit <= 0.
	DefaultHistoryLimit = 100
	// MaxHistoryLimit caps a single history query regardless of the requested limit.
	MaxHistoryLimit = 1000
)

// HistoryOptions filters a job's execution history. Since/Until bound created_at
// (inclusive) and let partitioned backends prune partitions.
type HistoryOptions struct {
	Since time.Time // optional lower bound on created_at
	Until time.Time // optional upper bound on created_at
	Limit int       // max records returned, newest first; <=0 => DefaultHistoryLimit
}

// Normalize returns a copy with Limit defaulted and capped.
func (o HistoryOptions) Normalize() HistoryOptions {
	if o.Limit <= 0 {
		o.Limit = DefaultHistoryLimit
	}
	if o.Limit > MaxHistoryLimit {
		o.Limit = MaxHistoryLimit
	}
	return o
}

type JobType string

const (
	JobTypeFunc  JobType = "func"
	JobTypeHTTP  JobType = "http"
	JobTypeShell JobType = "shell"
)

type HTTPConfig struct {
	Method  string            `json:"method"`
	URL     string            `json:"url"`
	Body    string            `json:"body"`
	Headers map[string]string `json:"headers,omitempty"` // custom request headers
}

// ShellConfig configures a shell-command job (Type == "shell"). The command is
// executed through the system shell ("/bin/sh -c"), so pipes, redirection and
// environment variable expansion all work as expected.
type ShellConfig struct {
	Command    string            `json:"command"`              // the shell command to run, e.g. `df -h | tail -1`
	WorkingDir string            `json:"workingDir,omitempty"` // optional working directory; empty uses the process CWD
	Timeout    int               `json:"timeout,omitempty"`    // optional timeout in seconds; <=0 means no timeout
	Env        map[string]string `json:"env,omitempty"`        // optional extra environment variables
}

// JobDef is the shared, cluster-wide definition of a scheduled job.
// It lives in the store so every instance converges to the same set.
type JobDef struct {
	ID          string      `json:"id"`
	Name        string      `json:"name"`                // task name
	Type        JobType     `json:"type"`                // "func", "http" or "shell"
	Schedule    string      `json:"schedule"`            // cron expression
	WithSeconds bool        `json:"withSeconds"`         // true => 6-field cron (with seconds)
	Enabled     bool        `json:"enabled"`             //
	Singleton   bool        `json:"singleton,omitempty"` // true => runs never overlap: a trigger arriving while the job is still running is skipped, and one catch-up run happens right after
	Func        string      `json:"func,omitempty"`      // used when Type == "func"
	FuncParam   Map         `json:"funcParam,omitempty"` // per-job params passed to the func task
	HTTP        HTTPConfig  `json:"http"`                // used when Type == "http"
	Shell       ShellConfig `json:"shell"`               // used when Type == "shell"
}

// RedisStore is the default, Redis-backed implementation of Store.
// Job definitions are kept in a single hash.
type RedisStore struct {
	client *redis.Client
	prefix string // Redis key prefix to avoid collisions across systems
	log    logx.Logger
}

// New constructs a RedisStore backed by the given Redis client. The default
// key prefix "agcron" is used (keys look like "agcron:jobs").
func New(client *redis.Client) *RedisStore {
	return NewWithPrefix(client, "agcron")
}

// NewWithPrefix is like New but lets you namespace all Redis keys under prefix
// (e.g. "myapp") so multiple systems can share one Redis DB without clashes.
// An empty prefix falls back to "cron".
func NewWithPrefix(client *redis.Client, prefix string) *RedisStore {
	if prefix == "" {
		prefix = "cron"
	}
	return &RedisStore{client: client, prefix: prefix, log: logx.Default()}
}

// SetLogger replaces the logger used to report corrupt stored data.
func (s *RedisStore) SetLogger(lg logx.Logger) { s.log = logx.With(lg) }

// jobsKey returns the hash key for job definitions under this store's prefix.
func (s *RedisStore) jobsKey() string { return s.prefix + ":jobs" }

// execKey returns the hash key for last executions under this store's prefix.
func (s *RedisStore) execKey() string { return s.prefix + ":executions" }

// historyKey returns the list key storing a job's execution history.
func (s *RedisStore) historyKey(jobID string) string { return s.prefix + ":history:" + jobID }

// Ensure RedisStore satisfies the Store interface at compile time.
var _ Store = (*RedisStore)(nil)

func (s *RedisStore) List(ctx context.Context) (map[string]JobDef, error) {
	res, err := s.client.HGetAll(ctx, s.jobsKey()).Result()
	if err != nil {
		return nil, err
	}
	out := make(map[string]JobDef, len(res))
	for id, raw := range res {
		var d JobDef
		if err := json.Unmarshal([]byte(raw), &d); err != nil {
			// Skipping one bad entry keeps the cluster alive, but it must not be
			// silent: the reconciler will remove the local schedule for it.
			s.log.Warnf("[jobstore] skip corrupt job %q: %v", id, err)
			continue
		}
		out[id] = d
	}
	return out, nil
}

func (s *RedisStore) Get(ctx context.Context, id string) (JobDef, bool, error) {
	raw, err := s.client.HGet(ctx, s.jobsKey(), id).Result()
	if errors.Is(err, redis.Nil) {
		return JobDef{}, false, nil
	}
	if err != nil {
		return JobDef{}, false, err
	}
	var d JobDef
	if err := json.Unmarshal([]byte(raw), &d); err != nil {
		return JobDef{}, false, err
	}
	return d, true, nil
}

func (s *RedisStore) Put(ctx context.Context, d JobDef) error {
	raw, err := json.Marshal(d)
	if err != nil {
		return err
	}
	return s.client.HSet(ctx, s.jobsKey(), d.ID, raw).Err()
}

func (s *RedisStore) Delete(ctx context.Context, id string) error {
	return s.client.HDel(ctx, s.jobsKey(), id).Err()
}

func (s *RedisStore) OnExecuted(ctx context.Context, rec ExecutionRecord) error {
	if rec.CreatedAt.IsZero() {
		rec.CreatedAt = time.Now()
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	cmds, err := s.client.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		pipe.HSet(ctx, s.execKey(), rec.JobID, raw)
		pipe.LPush(ctx, s.historyKey(rec.JobID), raw)
		pipe.LTrim(ctx, s.historyKey(rec.JobID), 0, MaxHistoryLimit-1)
		return nil
	})
	if err != nil {
		return err
	}
	for _, cmd := range cmds {
		if err := cmd.Err(); err != nil {
			return err
		}
	}
	return nil
}

func (s *RedisStore) LastExecution(ctx context.Context, jobID string) (ExecutionRecord, bool, error) {
	raw, err := s.client.HGet(ctx, s.execKey(), jobID).Result()
	if errors.Is(err, redis.Nil) {
		return ExecutionRecord{}, false, nil
	}
	if err != nil {
		return ExecutionRecord{}, false, err
	}
	var rec ExecutionRecord
	if err := json.Unmarshal([]byte(raw), &rec); err != nil {
		return ExecutionRecord{}, false, err
	}
	return rec, true, nil
}

// ExecutionHistory reads the job's history list (newest first) and applies
// CreatedAt bounds and limit in memory; the list is capped at MaxHistoryLimit.
func (s *RedisStore) ExecutionHistory(ctx context.Context, jobID string, opts HistoryOptions) ([]ExecutionRecord, error) {
	opts = opts.Normalize()
	raws, err := s.client.LRange(ctx, s.historyKey(jobID), 0, MaxHistoryLimit-1).Result()
	if err != nil {
		return nil, err
	}
	out := make([]ExecutionRecord, 0, len(raws))
	for _, raw := range raws {
		var rec ExecutionRecord
		if err := json.Unmarshal([]byte(raw), &rec); err != nil {
			s.log.Warnf("[jobstore] skip corrupt history entry for %q: %v", jobID, err)
			continue
		}
		if !opts.Since.IsZero() && rec.CreatedAt.Before(opts.Since) {
			continue
		}
		if !opts.Until.IsZero() && rec.CreatedAt.After(opts.Until) {
			continue
		}
		out = append(out, rec)
		if len(out) >= opts.Limit {
			break
		}
	}
	return out, nil
}

// SeedIfEmpty populates the store with defs only when it is empty, so the demo
// shows activity out of the box without clobbering user edits. It works with
// any Store implementation.
func SeedIfEmpty(ctx context.Context, s Store, defs []JobDef) error {
	all, err := s.List(ctx)
	if err != nil {
		return err
	}
	if len(all) > 0 {
		return nil
	}
	for _, d := range defs {
		if err := s.Put(ctx, d); err != nil {
			return err
		}
	}
	return nil
}
