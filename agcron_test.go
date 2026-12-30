package agcron_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"

	"github.com/foreveryouyou/agcron"
	"github.com/foreveryouyou/agcron/logx"
)

func newEngine(t *testing.T, mr *miniredis.Miniredis, id string) *agcron.Engine {
	t.Helper()
	eng, err := agcron.New(context.Background(), agcron.Config{
		RedisAddr:  mr.Addr(),
		InstanceID: id,
		ElectorTTL: time.Second,
		Reconcile:  100 * time.Millisecond,
		Logger:     logx.Noop(),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(eng.Stop)
	return eng
}

func waitOneLeader(t *testing.T, engines ...*agcron.Engine) *agcron.Engine {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		n := 0
		var leader *agcron.Engine
		for _, e := range engines {
			if e.IsLeader() {
				n++
				leader = e
			}
		}
		if n == 1 {
			return leader
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("cluster did not converge to exactly one leader")
	return nil
}

func TestSingleLeaderAndTakeover(t *testing.T) {
	mr := miniredis.RunT(t)
	a := newEngine(t, mr, "A")
	b := newEngine(t, mr, "B")

	leader := waitOneLeader(t, a, b)
	follower := b
	if leader == b {
		follower = a
	}
	if follower.IsLeader() {
		t.Fatal("follower reports leadership")
	}

	leader.Stop() // graceful stop releases the lease immediately
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if follower.IsLeader() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("follower did not take over after the leader stopped")
}

func TestAdminWriteVisibleToAllInstances(t *testing.T) {
	mr := miniredis.RunT(t)
	a := newEngine(t, mr, "A")
	b := newEngine(t, mr, "B")
	waitOneLeader(t, a, b)

	body := `{"id":"job-x","name":"demo","type":"func","schedule":"*/5 * * * * *","withSeconds":true,"enabled":true,"func":"noop"}`
	r := httptest.NewRequest(http.MethodPost, "/agcron/api/jobs", strings.NewReader(body))
	w := httptest.NewRecorder()
	a.Mux().ServeHTTP(w, r)
	if w.Code != 201 {
		t.Fatalf("create job -> %d (%s)", w.Code, w.Body.String())
	}
	if _, ok, err := b.Store().Get(context.Background(), "job-x"); err != nil || !ok {
		t.Fatalf("job not visible on peer: ok=%v err=%v", ok, err)
	}
}

func TestStartStopIdempotentAndDoneClosed(t *testing.T) {
	mr := miniredis.RunT(t)
	eng := newEngine(t, mr, "A")
	eng.Start(context.Background())
	eng.Stop()
	eng.Stop()
	select {
	case <-eng.Done():
	default:
		t.Fatal("Done channel is still open after Stop")
	}
}
