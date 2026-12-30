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

const (
	// DefaultTTL is used when the caller passes a non-positive TTL.
	DefaultTTL = 10 * time.Second
	// MinTTL is the smallest accepted lock TTL. Below this the heartbeat ticker
	// interval would round to zero and normal network jitter would look like
	// leadership loss.
	MinTTL = time.Second
)

// Every check-and-mutate pair on the leadership key runs in Redis via Lua so
// that it is atomic. A plain GET followed by PEXPIRE/DEL can renew or delete a
// lock that expired in between and now belongs to another instance.
var (
	// KEYS: lock key, epoch key. ARGV: instance id, ttl in milliseconds.
	// Returns the new fencing token (epoch), or 0 when the lock is held.
	acquireScript = redis.NewScript(`
if redis.call("SET", KEYS[1], ARGV[1], "NX", "PX", ARGV[2]) then
  return redis.call("INCR", KEYS[2])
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
	// KEYS: lock key. ARGV: instance id.
	checkScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return 1
end
return 0
`)
)

// NormalizeTTL clamps a user supplied TTL to a usable range.
func NormalizeTTL(ttl time.Duration) time.Duration {
	if ttl <= 0 {
		return DefaultTTL
	}
	if ttl < MinTTL {
		return MinTTL
	}
	return ttl
}

// OpTimeout is the timeout used for a single election Redis operation. Callers
// configuring their own go-redis client can use it to keep ReadTimeout aligned
// with the elector (see agcron.New).
func OpTimeout(ttl time.Duration) time.Duration {
	t := NormalizeTTL(ttl) / 2
	if t < time.Second {
		t = time.Second
	}
	if t > 5*time.Second {
		t = 5 * time.Second
	}
	return t
}

// RedisElector implements gocron's Elector interface (IsLeader(context.Context) error)
// using a Redis lock (SET NX + heartbeat renewal). Only the instance holding the lock
// is the leader and runs jobs; followers stay warm and take over if the leader dies.
type RedisElector struct {
	client    *redis.Client
	key       string
	id        string
	ttl       time.Duration
	opTimeout time.Duration
	log       logx.Logger

	mu       sync.RWMutex
	isLeader bool
	token    uint64

	stopCh chan struct{}
	wg     sync.WaitGroup
	once   sync.Once
}

// New constructs a RedisElector and starts its campaign loop. ttl is the lock
// lifetime; pass <=0 for DefaultTTL, values below MinTTL are clamped. log is
// optional; a nil value uses the logx.Default logger.
func New(client *redis.Client, key, id string, ttl time.Duration, log logx.Logger) *RedisElector {
	ttl = NormalizeTTL(ttl)
	e := &RedisElector{
		client:    client,
		key:       key,
		id:        id,
		ttl:       ttl,
		opTimeout: OpTimeout(ttl),
		log:       logx.With(log),
		stopCh:    make(chan struct{}),
	}
	e.wg.Add(1)
	go e.campaign()
	return e
}

// epochKey holds a monotonically increasing fencing token. It never expires:
// a new leader always gets a strictly greater token than any previous leader.
func (e *RedisElector) epochKey() string { return e.key + ":epoch" }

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
	ctx, cancel := context.WithTimeout(context.Background(), e.opTimeout)
	defer cancel()

	epoch, err := acquireScript.Run(ctx, e.client,
		[]string{e.key, e.epochKey()}, e.id, e.ttl.Milliseconds()).Int64()
	if err != nil {
		e.log.Errorf("[elector %s] acquire error: %v", e.id, err)
		e.setLeader(false)
		return
	}
	if epoch > 0 {
		e.setToken(uint64(epoch))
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
	if tok, err := e.client.Get(ctx, e.epochKey()).Int64(); err == nil {
		e.setToken(uint64(tok))
	}
	e.setLeader(true)
}

func (e *RedisElector) setLeader(v bool) {
	e.mu.Lock()
	if e.isLeader != v {
		e.isLeader = v
		if v {
			e.log.Infof("[elector %s] became LEADER (epoch=%d)", e.id, e.token)
		} else {
			e.log.Infof("[elector %s] lost leadership", e.id)
		}
	}
	e.mu.Unlock()
}

func (e *RedisElector) setToken(tok uint64) {
	if tok == 0 {
		return
	}
	e.mu.Lock()
	e.token = tok
	e.mu.Unlock()
}

// FencingToken returns the epoch of the lease this instance currently holds.
// It is strictly increasing across leadership changes; pass it to downstream
// systems that need to reject writes from a stale leader. It returns 0 when
// this instance is not the leader (or has never won an election).
func (e *RedisElector) FencingToken() uint64 {
	// Check the authoritative lease, not the local flag: the latter may still
	// be true for up to one heartbeat after a takeover.
	if err := e.IsLeader(context.Background()); err != nil {
		return 0
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.token
}

// IsLeader implements gocron's Elector interface. Besides the cheap local
// flag, it asks Redis whether the lease still belongs to this instance, so a
// stale local leader can never pass the check after its lease was taken over.
func (e *RedisElector) IsLeader(ctx context.Context) error {
	e.mu.RLock()
	local := e.isLeader
	e.mu.RUnlock()
	if !local {
		return errNotLeader
	}
	if ctx == nil {
		ctx = context.Background()
	}
	c, cancel := context.WithTimeout(ctx, e.opTimeout)
	defer cancel()
	n, err := checkScript.Run(c, e.client, []string{e.key}, e.id).Int64()
	if err != nil {
		e.log.Errorf("[elector %s] check lease error: %v", e.id, err)
		e.setLeader(false)
		return errNotLeader
	}
	if n != 1 {
		e.setLeader(false)
		return errNotLeader
	}
	return nil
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
		ctx, cancel := context.WithTimeout(context.Background(), e.opTimeout)
		defer cancel()
		if _, err := releaseScript.Run(ctx, e.client, []string{e.key}, e.id).Result(); err != nil {
			e.log.Errorf("[elector %s] release error: %v", e.id, err)
		}
	})
}
