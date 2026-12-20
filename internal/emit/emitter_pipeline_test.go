package emit

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/saturncloud/phoebe/internal/logging"
)

// slowValkey delays every round trip to Valkey, as a Valkey on another node
// does, and counts the round trips.
type slowValkey struct {
	delay      time.Duration
	roundTrips atomic.Int64
	failOdd    bool // fail every second command of a pipeline
}

func (h *slowValkey) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *slowValkey) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		h.roundTrips.Add(1)
		time.Sleep(h.delay)
		return next(ctx, cmd)
	}
}

func (h *slowValkey) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		h.roundTrips.Add(1)
		time.Sleep(h.delay)
		if !h.failOdd {
			return next(ctx, cmds)
		}
		// Every second command fails without reaching Valkey.
		sent := make([]redis.Cmder, 0, len(cmds))
		for i, cmd := range cmds {
			if i%2 == 1 {
				cmd.SetErr(errors.New("injected xadd failure"))
				continue
			}
			sent = append(sent, cmd)
		}
		if len(sent) == 0 {
			return nil
		}
		return next(ctx, sent)
	}
}

var _ redis.Hook = (*slowValkey)(nil)

// With Valkey 5 ms away, the workers keep up with a burst far above the
// ~1,000 events/s that one XADD per round trip allowed, so nothing falls to
// the WAL on the request path (issue 66: that set phoebe's ceiling of about
// 830 short requests/s).
func TestEmitter_WorkersPipelineQueuedEventsSoABurstNeverReachesTheWAL(t *testing.T) {
	mr := miniredis.RunT(t)
	cfg := testConfig(t, mr)
	cfg.WorkerCount = 4
	cfg.ChanBuf = 8192
	hook := &slowValkey{delay: 5 * time.Millisecond}
	rdb := redisClient(mr.Addr())
	rdb.AddHook(hook)
	em, err := New(cfg, logging.New(logging.ERROR), rdb)
	if err != nil {
		t.Fatal(err)
	}

	const events = 4000
	start := time.Now()
	for i := 0; i < events; i++ {
		em.Emit(context.Background(), makeEvent(fmt.Sprintf("req-%d", i)))
	}
	waitForCondition(t, 10*time.Second, func() bool {
		return streamLen(t, rdb, cfg.StreamName) == events
	})
	elapsed := time.Since(start)

	// One XADD per round trip would need events/WorkerCount*delay = 5 s.
	if elapsed > 2*time.Second {
		t.Fatalf("shipping %d events took %v; want well under the 5 s of one XADD per round trip", events, elapsed)
	}
	if pending, _ := em.WALPending(); pending != 0 {
		t.Fatalf("%d events fell to the WAL; want 0", pending)
	}
	if trips := hook.roundTrips.Load(); trips > events/4 {
		t.Fatalf("%d round trips for %d events; want them batched", trips, events)
	}
	if err := em.Close(context.Background()); err != nil {
		t.Error(err)
	}
}

// A command that fails inside a pipelined batch falls to the WAL on its own;
// the other events of the batch are stored, and none is lost.
func TestEmitter_EachFailedXaddInABatchFallsToTheWAL(t *testing.T) {
	mr := miniredis.RunT(t)
	cfg := testConfig(t, mr)
	cfg.WorkerCount = 1
	cfg.ChanBuf = 1024
	cfg.ShipInterval = time.Hour // keep the WAL as it is for the count
	hook := &slowValkey{delay: 20 * time.Millisecond, failOdd: true}
	rdb := redisClient(mr.Addr())
	rdb.AddHook(hook)
	em, err := New(cfg, logging.New(logging.ERROR), rdb)
	if err != nil {
		t.Fatal(err)
	}

	const events = 200
	for i := 0; i < events; i++ {
		em.Emit(context.Background(), makeEvent(fmt.Sprintf("req-%d", i)))
	}
	waitForCondition(t, 10*time.Second, func() bool {
		pending, _ := em.WALPending()
		return streamLen(t, rdb, cfg.StreamName)+int64(pending) == events
	})
	pending, _ := em.WALPending()
	if pending == 0 {
		t.Fatal("no failed XADD reached the WAL")
	}
	if got := streamLen(t, rdb, cfg.StreamName); got == 0 {
		t.Fatal("no event of a batch was stored")
	}
	if err := em.Close(context.Background()); err != nil {
		t.Error(err)
	}
}

// A batch sent while Valkey refuses connections falls to the WAL whole: go-redis
// sets no error on each command when the pipeline cannot dial, so a missing
// entry id must count as a failure, or the batch would be dropped.
func TestEmitter_ABatchSentWhileValkeyIsDownFallsWholeToTheWAL(t *testing.T) {
	mr := miniredis.RunT(t)
	cfg := testConfig(t, mr)
	cfg.WorkerCount = 1
	cfg.ChanBuf = 1024
	cfg.ShipInterval = time.Hour
	cfg.XADDTimeout = 50 * time.Millisecond
	hook := &slowValkey{delay: 50 * time.Millisecond}
	rdb := fastFailClient(mr.Addr())
	rdb.AddHook(hook)
	em, err := New(cfg, logging.New(logging.ERROR), rdb)
	if err != nil {
		t.Fatal(err)
	}
	mr.Close()

	const events = 40
	for i := 0; i < events; i++ {
		em.Emit(context.Background(), makeEvent(fmt.Sprintf("down-%d", i)))
	}
	waitForCondition(t, 5*time.Second, func() bool {
		return len(unshipped(t, em.wal)) == events
	})
	if trips := hook.roundTrips.Load(); trips >= events {
		t.Fatalf("%d round trips for %d events; the test needs batches", trips, events)
	}
	_ = em.Close(context.Background())
}
