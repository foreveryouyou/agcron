// Package elector implements a Redis-based leader election used to make a
// gocron cluster run jobs on exactly one instance at a time.
package elector

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/foreveryouyou/agcron/logx"
)

var errNotLeader = errors.New("not leader")

// Every check-and-mutate pair on the leadership key runs in Redis via Lua so
// that it is atomic. A plain GET followed by PEXPIRE/DEL can renew or delete a
// lock that expired in between and now belongs to another instance.
var (
	// KEYS: lock key. ARGV: instance id, ttl in milliseconds.
	acquireScript = redis.NewScript(`
if redis.call("SET", KEYS[1], ARGV[1], "NX", "PX", ARGV[2]) then
  return 1
end
return 0
`)
	// KEYS: lock key. ARGV: instance id, ttl in milliseconds.
	renewScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("PEXPIRE", KEYS[1], ARGV[2])
end
return 0
`)
	// KEYS: lock key. ARGV: instance id.
	releaseScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("DEL", KEYS[1])
end
return 0
`)
)

// RedisElector implements gocron's Elector interface (IsLeader(context.Context) error)
// using a Redis lock (SET NX + heartbeat renewal). Only the instance holding the lock
// is the leader and runs jobs; followers stay warm and take over if the leader dies.
type RedisElector struct {
	client *redis.Client
	key    string
	id     string
	ttl    time.Duration
	log    logx.Logger

	mu       sync.RWMutex
	isLeader bool

	stopCh chan struct{}
	wg     sync.WaitGroup
	once   sync.Once
}

// New constructs a RedisElector and starts its campaign loop. ttl is the lock
// lifetime; pass <=0 for the default of 10s. log is optional; a nil value uses
// the logx.Default logger.
func New(client *redis.Client, key, id string, ttl time.Duration, log logx.Logger) *RedisElector {
	if ttl <= 0 {
		ttl = 10 * time.Second
	}
	e := &RedisElector{
		client: client,
		key:    key,
		id:     id,
		ttl:    ttl,
		log:    logx.With(log),
		stopCh: make(chan struct{}),
	}
	e.wg.Add(1)
	go e.campaign()
	return e
}

func (e *RedisElector) campaign() {
	defer e.wg.Done()
	e.try()
	ticker := time.NewTicker(e.ttl / 3)
	defer ticker.Stop()
	for {
		select {
		case <-e.stopCh:
			return
		case <-ticker.C:
			e.try()
		}
	}
}

func (e *RedisElector) try() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	ok, err := acquireScript.Run(ctx, e.client, []string{e.key}, e.id, e.ttl.Milliseconds()).Int64()
	if err != nil {
		e.log.Errorf("[elector %s] acquire error: %v", e.id, err)
		e.setLeader(false)
		return
	}
	if ok == 1 {
		e.setLeader(true)
		return
	}

	// The lock already exists. Only its owner may extend it, and the check +
	// PEXPIRE must be atomic (see the comment on the scripts above).
	n, err := renewScript.Run(ctx, e.client, []string{e.key}, e.id, e.ttl.Milliseconds()).Int64()
	if err != nil {
		e.log.Errorf("[elector %s] renew error: %v", e.id, err)
		e.setLeader(false)
		return
	}
	if n != 1 {
		e.setLeader(false)
		return
	}
	e.setLeader(true)
}

func (e *RedisElector) setLeader(v bool) {
	e.mu.Lock()
	if e.isLeader != v {
		e.isLeader = v
		if v {
			e.log.Infof("[elector %s] became LEADER", e.id)
		} else {
			e.log.Infof("[elector %s] lost leadership", e.id)
		}
	}
	e.mu.Unlock()
}

// IsLeader implements gocron's Elector interface.
func (e *RedisElector) IsLeader(_ context.Context) error {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.isLeader {
		return nil
	}
	return errNotLeader
}

// IsLeaderNow is a convenience for the /status endpoint.
func (e *RedisElector) IsLeaderNow() bool {
	return e.IsLeader(context.Background()) == nil
}

// Close stops the campaign loop and releases the lock only if we still own it.
// The loop is stopped first: otherwise an in-flight try() could re-acquire the
// lock right after we released it, delaying takeover by a whole TTL.
func (e *RedisElector) Close() {
	e.once.Do(func() {
		close(e.stopCh)
		e.wg.Wait()
		ctx := context.Background()
		if _, err := releaseScript.Run(ctx, e.client, []string{e.key}, e.id).Result(); err != nil {
			e.log.Errorf("[elector %s] release error: %v", e.id, err)
		}
	})
}
