package elector_test

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/foreveryouyou/agcron/elector"
	"github.com/foreveryouyou/agcron/logx"
)

func newRedis(t *testing.T) (*miniredis.Miniredis, *redis.Client) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return mr, rdb
}

func waitLeader(t *testing.T, e *elector.RedisElector, want bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if e.IsLeaderNow() == want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("leader state did not become %v in time", want)
}

// A stale local leader must never pass IsLeader after the lease was taken over.
func TestNoDoubleLeaderAfterTakeover(t *testing.T) {
	mr, rdb := newRedis(t)
	a := elector.New(rdb, "leader", "A", time.Second, logx.Noop())
	defer a.Close()
	waitLeader(t, a, true)

	mr.FastForward(2 * time.Second) // lease expires while A keeps its local flag
	c := elector.New(rdb, "leader", "C", time.Second, logx.Noop())
	defer c.Close()
	waitLeader(t, c, true)

	if owner, _ := mr.Get("leader"); owner != "C" {
		t.Fatalf("redis owner = %q, want C", owner)
	}
	if a.IsLeaderNow() {
		t.Fatal("stale leader A still passes IsLeader (double leader window)")
	}
}

// The renew script must not extend a lease owned by another instance, and the
// original owner may only win again after that lease really expires.
func TestAtomicRenewDoesNotExtendOthersLock(t *testing.T) {
	mr, rdb := newRedis(t)
	a := elector.New(rdb, "leader", "A", time.Second, logx.Noop())
	defer a.Close()
	waitLeader(t, a, true)

	mr.FastForward(2 * time.Second)
	if err := rdb.Set(context.Background(), "leader", "C", 200*time.Millisecond).Err(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(450 * time.Millisecond) // at least one A heartbeat (ttl/3)

	if owner, _ := mr.Get("leader"); owner != "C" {
		t.Fatalf("owner = %q, want C (A must not steal or delete C's lock)", owner)
	}
	if ttl := mr.TTL("leader"); ttl > 200*time.Millisecond {
		t.Fatalf("C's lease was extended to %v by A's renew", ttl)
	}

	mr.FastForward(300 * time.Millisecond) // C's lease expires
	waitLeader(t, a, true)
	if owner, _ := mr.Get("leader"); owner != "A" {
		t.Fatalf("owner = %q, want A after takeover", owner)
	}
}

func TestCloseDoesNotDeleteOthersLock(t *testing.T) {
	mr, rdb := newRedis(t)
	a := elector.New(rdb, "leader", "A", time.Second, logx.Noop())
	waitLeader(t, a, true)

	if err := rdb.Set(context.Background(), "leader", "C", time.Minute).Err(); err != nil {
		t.Fatal(err)
	}
	a.Close()
	if owner, _ := mr.Get("leader"); owner != "C" {
		t.Fatalf("Close deleted/replaced C's lock, owner = %q", owner)
	}
}

func TestFencingTokenIncreasesAcrossLeaders(t *testing.T) {
	mr, rdb := newRedis(t)
	a := elector.New(rdb, "leader", "A", time.Second, logx.Noop())
	defer a.Close()
	waitLeader(t, a, true)
	first := a.FencingToken()
	if first == 0 {
		t.Fatal("leader has no fencing token")
	}

	mr.FastForward(2 * time.Second)
	b := elector.New(rdb, "leader", "B", time.Second, logx.Noop())
	defer b.Close()
	waitLeader(t, b, true)
	if second := b.FencingToken(); second <= first {
		t.Fatalf("fencing token did not increase: %d -> %d", first, second)
	}
	if a.FencingToken() != 0 {
		t.Fatal("non-leader should not expose a fencing token")
	}
}

func TestTTLNormalization(t *testing.T) {
	if got := elector.NormalizeTTL(0); got != elector.DefaultTTL {
		t.Fatalf("NormalizeTTL(0) = %v", got)
	}
	if got := elector.NormalizeTTL(time.Nanosecond); got != elector.MinTTL {
		t.Fatalf("NormalizeTTL(1ns) = %v", got)
	}
	if got := elector.OpTimeout(0); got != 5*time.Second {
		t.Fatalf("OpTimeout(0) = %v", got)
	}
	if got := elector.OpTimeout(time.Second); got != time.Second {
		t.Fatalf("OpTimeout(1s) = %v", got)
	}
}
