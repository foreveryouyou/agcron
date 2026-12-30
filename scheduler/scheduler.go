// Package scheduler wraps gocron with a reconciler loop. The reconciler polls
// the shared job store and converges this instance's local gocron scheduler
// (add / update / remove) so all instances track the same job set. Only the
// leader instance actually executes jobs (gated by the Elector).
package scheduler

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-co-op/gocron/v2"
	"github.com/google/uuid"

	"github.com/foreveryouyou/agcron/elector"
	"github.com/foreveryouyou/agcron/executor"
	"github.com/foreveryouyou/agcron/jobstore"
	"github.com/foreveryouyou/agcron/logx"
)

// Manual runs bypass gocron entirely, so they need their own concurrency gate.
// Without one, repeated POST /run requests spawn unbounded goroutines.
const maxManualRuns = 8

// reconcileTimeout bounds a store read so a hanging custom Store cannot block
// the reconciler goroutine forever, nor the graceful shutdown waiting on it.
const reconcileTimeout = 5 * time.Second

var (
	ErrJobNotFound = errors.New("job not found")
	ErrNotLeader   = errors.New("not leader")
	ErrRunBusy     = errors.New("too many manual runs")
)

type localEntry struct {
	uid         uuid.UUID
	schedule    string
	withSeconds bool
	singleton   bool
}

// Scheduler wraps a gocron scheduler plus a reconciler loop.
type Scheduler struct {
	gocron   gocron.Scheduler
	store    jobstore.Store
	exec     *executor.Executor
	elect    *elector.RedisElector
	interval time.Duration
	log      logx.Logger

	mu    sync.Mutex
	local map[string]localEntry

	stopCh   chan struct{}
	wg       sync.WaitGroup
	stopOnce sync.Once
	runs     chan struct{} // bounds concurrent manual runs

	jobTimeout atomic.Int64 // nanoseconds; <=0 means no deadline for job funcs
}

// SetJobTimeout bounds the context passed to a job (and to its outbound HTTP /
// shell work). Values <= 0 keep the historical unlimited behaviour. Safe to
// call while the scheduler is running.
func (s *Scheduler) SetJobTimeout(d time.Duration) { s.jobTimeout.Store(int64(d)) }

// New constructs a Scheduler. interval controls how often the reconciler polls
// the store; pass <=0 for the 5s default. log is optional; a nil value uses the
// logx.Default logger.
// gocronLogger forwards gocron's internal logs (cron parse failures, recovered
// panics, executor errors) to the caller's logger. gocron defaults to a no-op
// logger, which made those failures invisible.
type gocronLogger struct{ l logx.Logger }

func (l gocronLogger) Debug(msg string, args ...any) {
	l.l.Debugf("[gocron] %s %v", msg, fmt.Sprint(args...))
}
func (l gocronLogger) Info(msg string, args ...any) {
	l.l.Infof("[gocron] %s %v", msg, fmt.Sprint(args...))
}
func (l gocronLogger) Warn(msg string, args ...any) {
	l.l.Warnf("[gocron] %s %v", msg, fmt.Sprint(args...))
}
func (l gocronLogger) Error(msg string, args ...any) {
	l.l.Errorf("[gocron] %s %v", msg, fmt.Sprint(args...))
}

func New(store jobstore.Store, exec *executor.Executor, e *elector.RedisElector, interval time.Duration, log logx.Logger) (*Scheduler, error) {
	lg := logx.With(log)
	g, err := gocron.NewScheduler(
		gocron.WithDistributedElector(e),
		gocron.WithLogger(gocronLogger{l: lg}),
	)
	if err != nil {
		return nil, err
	}
	if interval <= 0 {
		interval = 5 * time.Second
	}
	return &Scheduler{
		gocron:   g,
		store:    store,
		exec:     exec,
		elect:    e,
		interval: interval,
		log:      lg,
		local:    make(map[string]localEntry),
		stopCh:   make(chan struct{}),
		runs:     make(chan struct{}, maxManualRuns),
	}, nil
}

func (s *Scheduler) Start() {
	s.gocron.Start()
	s.wg.Add(1)
	go s.reconcileLoop()
}

func (s *Scheduler) reconcileLoop() {
	defer s.wg.Done()
	s.reconcile()
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()
	for {
		select {
		case <-s.stopCh:
			return
		case <-ticker.C:
			s.reconcile()
		}
	}
}

func (s *Scheduler) reconcile() {
	ctx, cancel := context.WithTimeout(context.Background(), reconcileTimeout)
	defer cancel()
	defs, err := s.store.List(ctx)
	if err != nil {
		s.log.Errorf("[reconcile] list error: %v", err)
		return
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	for id, d := range defs {
		entry, ok := s.local[id]
		if !ok {
			s.add(id, d)
			continue
		}
		if entry.schedule != d.Schedule || entry.withSeconds != d.WithSeconds || entry.singleton != d.Singleton {
			if err := s.gocron.RemoveJob(entry.uid); err != nil {
				s.log.Errorf("[reconcile] remove %s error: %v", id, err)
			}
			delete(s.local, id)
			s.add(id, d)
		}
	}

	for id, entry := range s.local {
		if _, ok := defs[id]; !ok {
			if err := s.gocron.RemoveJob(entry.uid); err != nil {
				s.log.Errorf("[reconcile] remove %s error: %v", id, err)
			}
			delete(s.local, id)
		}
	}
}

// ValidateSchedule reports whether the given cron expression can be parsed by
// the same cron implementation used when a job is added to the scheduler
// (gocron.NewDefaultCron). It is meant to be called by the admin API before
// writing a job to the store, so an invalid crontab is rejected up front
// instead of surfacing later as a "[reconcile] add job ... crontab parse
// failure". The check uses the process's local timezone, matching the
// Scheduler's default location.
func ValidateSchedule(schedule string, withSeconds bool) error {
	return gocron.NewDefaultCron(withSeconds).IsValid(schedule, time.Local, time.Now())
}

func (s *Scheduler) add(id string, d jobstore.JobDef) {
	task := gocron.NewTask(func() {
		ctx := context.Background()
		if d := time.Duration(s.jobTimeout.Load()); d > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, d)
			defer cancel()
		}
		// gocron checks the elector when it dispatches the job; check the lease
		// once more at execution time to close the gap for queued/singleton jobs.
		if err := s.elect.IsLeader(ctx); err != nil {
			s.log.Debugf("[scheduler] skip %s: lease lost before execution", id)
			return
		}
		s.exec.Run(ctx, id)
	})
	opts := []gocron.JobOption{
		gocron.WithName(d.Name),
		gocron.WithTags(id),
	}
	if d.Singleton {
		// 防重叠:上一次未完成时跳过本次触发,上一次结束后立即补跑一次
		opts = append(opts, gocron.WithSingletonMode(gocron.LimitModeReschedule))
	}
	job, err := s.gocron.NewJob(
		gocron.CronJob(d.Schedule, d.WithSeconds),
		task,
		opts...,
	)
	if err != nil {
		s.log.Errorf("[reconcile] add job %s error: %v", id, err)
		return
	}
	s.local[id] = localEntry{uid: job.ID(), schedule: d.Schedule, withSeconds: d.WithSeconds, singleton: d.Singleton}
	s.log.Infof("[reconcile] added job %q (%s, seconds=%v) -> %s", d.Name, d.Schedule, d.WithSeconds, job.ID())
}

// RunNow triggers an immediate execution of a job on the leader instance,
// outside its regular schedule. It is used by the admin API for manual runs.
// Unlike scheduled runs, a manual run executes the job even when it is
// disabled (paused).
//
// Only the leader may trigger a manual run, and at most maxManualRuns of them
// can be in flight, so the admin API can never be used to launch unbounded
// work (or to make a follower execute a job behind the elector's back).
//
// The run is started asynchronously: this method returns as soon as the run
// has been launched, so a long-running job never blocks the admin HTTP request.
// The execution runs on a context detached from ctx, because the request
// context is cancelled the moment the HTTP handler returns and would otherwise
// abort the job instantly.
func (s *Scheduler) RunNow(ctx context.Context, id string) error {
	if err := s.elect.IsLeader(ctx); err != nil {
		return ErrNotLeader
	}
	if _, ok, err := s.store.Get(ctx, id); err != nil {
		return err
	} else if !ok {
		return ErrJobNotFound
	}
	select {
	case s.runs <- struct{}{}:
	default:
		return ErrRunBusy
	}
	runCtx := context.WithoutCancel(ctx) // keep ctx values, drop its cancellation/deadline
	go func() {
		defer func() { <-s.runs }()
		defer func() {
			if r := recover(); r != nil {
				// a panic in user code would otherwise crash the whole process
				s.log.Errorf("[runnow] job %s panicked: %v", id, r)
			}
		}()
		s.exec.ForceRun(runCtx, id)
	}()
	return nil
}

// Stop is idempotent: a second call used to panic on close(stopCh).
func (s *Scheduler) Stop() {
	s.stopOnce.Do(func() {
		close(s.stopCh)
		s.wg.Wait()
		_ = s.gocron.Shutdown()
	})
}
