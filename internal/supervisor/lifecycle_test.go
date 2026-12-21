package supervisor_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dagimg-dot/abay"
	"github.com/dagimg-dot/abay/internal/claimtimer/clocktest"
	"github.com/dagimg-dot/abay/internal/supervisor"
	"github.com/dagimg-dot/abay/internal/testdb"
)

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// The background loop driven by the fake clock: the first pass runs one interval after Start (no
// run at start), the pass claims the queue, and the timer is anchored after the claims, before the
// tail, so the next pass is measured from there. A pass whose queue is not due claims nothing. A
// manual Supervise does not move the timer.
func TestBackgroundLoop(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("q", abay.QueueOptions{RetryLimit: abay.Ptr(0)})
	clock := clocktest.New(t0)
	s, log := e.sup(supervisor.Config{Clock: clock})

	// The hooks act on background passes only.
	var manual atomic.Bool
	var claims atomic.Int32
	supervisor.SetBeforeStatement(s, func(_ context.Context, op, _ string, _ []string) error {
		if op == supervisor.OpMonitorClaim && !manual.Load() {
			claims.Add(1)
			clock.Advance(time.Second) // the claim statement takes a second
		}
		return nil
	})
	tail := make(chan struct{}, 1)
	var passes atomic.Int32
	supervisor.SetAfterAnchor(s, func(ctx context.Context) {
		if manual.Load() {
			return
		}
		// The timer's goroutine arms the anchored attempt once it has taken the anchor; let it
		// before moving the clock on.
		if _, err := clock.WaitArmed(ctx, int(passes.Add(1))+1); err != nil {
			t.Error(err)
		}
		clock.Advance(5 * time.Second) // a slow tail after the anchor
		tail <- struct{}{}
	})
	manualPass := func(names ...string) {
		t.Helper()
		manual.Store(true)
		defer manual.Store(false)
		supervise(t, s, names...)
	}
	// barrier waits for a background pass to return: a manual pass waits for it, and a pass over a
	// name that is no queue does nothing. The timer takes the return a moment later, and skips an
	// attempt that comes due before that.
	barrier := func() {
		t.Helper()
		manualPass("no-such-queue")
		for deadline := time.Now().Add(30 * time.Second); supervisor.TimerRunning(s); time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatal("the background pass did not return")
			}
		}
	}

	s.Start(bg)
	arms, err := clock.WaitArmed(bg, 1)
	if err != nil {
		t.Fatal(err)
	}
	if want := (clocktest.Arm{At: t0, Due: t0.Add(time.Minute)}); arms[0] != want {
		t.Fatalf("first arm %+v, want %+v", arms[0], want)
	}

	id := e.active("q", abay.SendOptions{})
	e.expireActive("q")
	clock.Advance(time.Minute)
	wait(t, tail)
	barrier()
	e.wantState("failed", id)
	if !e.claimed("monitor_claim_on", "q") || claims.Load() != 1 {
		t.Fatalf("first pass: claimed %v, %d claim statements", e.claimed("monitor_claim_on", "q"), claims.Load())
	}
	arms = clock.Armed()
	if len(arms) != 2 {
		t.Fatalf("arms %+v", arms)
	}
	// Anchored after the claim (t0+61s), not after the tail (t0+66s).
	if want := (clocktest.Arm{At: t0.Add(61 * time.Second), Due: t0.Add(121 * time.Second)}); arms[1] != want {
		t.Fatalf("anchor %+v, want %+v", arms[1], want)
	}

	// Manual passes do not touch the timer.
	e.dueMonitor("q")
	manualPass()
	manualPass("q")
	if n := len(clock.Armed()); n != 2 {
		t.Fatalf("manual passes armed the timer: %+v", clock.Armed())
	}

	// The second pass finds q claimed less than a monitor interval ago (by the database's clock).
	id = e.active("q", abay.SendOptions{})
	e.expireActive("q")
	clock.Advance(55 * time.Second) // to t0+121s
	wait(t, tail)
	barrier()
	e.wantState("active", id)
	if want := (clocktest.Arm{At: t0.Add(122 * time.Second), Due: t0.Add(182 * time.Second)}); clock.Armed()[2] != want {
		t.Fatalf("second anchor %+v, want %+v", clock.Armed()[2], want)
	}

	// Once q is due, the next pass claims it again.
	e.exec(`UPDATE ` + e.schema + `.queue SET monitor_claim_on = monitor_claim_on - interval '61 seconds'`)
	clock.Advance(55 * time.Second) // to t0+182s
	wait(t, tail)
	barrier()
	e.wantState("failed", id)
	if errs := log.errors(); len(errs) != 0 {
		t.Fatalf("OnError got %v", errs)
	}
}

// opsTest: "should stop maintaining before stop resolves". Stop during a background pass cancels
// the pass's context and returns only once the pass has returned. The cancellation is not reported.
func TestStopDuringBackgroundPass(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("q", abay.QueueOptions{})
	clock := clocktest.New(t0)
	s, log := e.sup(supervisor.Config{Clock: clock})
	reached := make(chan struct{})
	var returned atomic.Bool
	supervisor.SetBeforeStatement(s, func(ctx context.Context, op, _ string, _ []string) error {
		if op != supervisor.OpMonitorClaim {
			return nil
		}
		close(reached)
		<-ctx.Done()
		returned.Store(true)
		return ctx.Err()
	})
	s.Start(bg)
	if _, err := clock.WaitArmed(bg, 1); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Minute)
	wait(t, reached)

	s.Stop()
	if !returned.Load() {
		t.Fatal("Stop returned before the pass")
	}
	if errs := log.errors(); len(errs) != 0 {
		t.Fatalf("OnError got %v", errs)
	}
	// opsTest: "should not run supervise() after stop".
	if err := s.Supervise(bg); !errors.Is(err, supervisor.ErrStopped) {
		t.Fatalf("Supervise after Stop = %v", err)
	}
	if len(clock.Pending()) != 0 {
		t.Fatalf("timer still armed: %v", clock.Pending())
	}
}

// opsTest: "should wait for a manual supervise() before stop resolves".
func TestStopDuringManualPass(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("q", abay.QueueOptions{})
	s, _ := e.sup(supervisor.Config{})
	reached := make(chan struct{})
	var returned atomic.Bool
	supervisor.SetBeforeStatement(s, func(ctx context.Context, op, _ string, _ []string) error {
		if op != supervisor.OpMaintainClaim {
			return nil
		}
		close(reached)
		<-ctx.Done()
		returned.Store(true)
		return ctx.Err()
	})
	result := make(chan error, 1)
	go func() { result <- s.Supervise(bg) }()
	wait(t, reached)
	s.Stop()
	if !returned.Load() {
		t.Fatal("Stop returned before the manual pass")
	}
	if err := wait(t, result); !errors.Is(err, supervisor.ErrStopped) {
		t.Fatalf("Supervise = %v, want ErrStopped", err)
	}
}

// opsTest: "should run a manual supervise() after the background pass in flight, not alongside it".
func TestManualPassWaitsForBackgroundPass(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("q", abay.QueueOptions{})
	clock := clocktest.New(t0)
	s, _ := e.sup(supervisor.Config{Clock: clock})
	reached, gate := make(chan struct{}), make(chan struct{})
	var reads atomic.Int32
	var once sync.Once
	supervisor.SetBeforeStatement(s, func(_ context.Context, op, _ string, _ []string) error {
		switch op {
		case supervisor.OpReadQueues:
			reads.Add(1)
		case supervisor.OpMaintainClaim:
			once.Do(func() {
				close(reached)
				<-gate
			})
		}
		return nil
	})
	s.Start(bg)
	if _, err := clock.WaitArmed(bg, 1); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Minute)
	wait(t, reached)

	result := make(chan error, 1)
	go func() { result <- s.Supervise(bg) }()
	time.Sleep(200 * time.Millisecond)
	if n := reads.Load(); n != 1 {
		close(gate)
		t.Fatalf("%d queue reads while the background pass was held; the manual pass ran alongside it", n)
	}
	close(gate)
	if err := wait(t, result); err != nil {
		t.Fatal(err)
	}
	if n := reads.Load(); n != 2 {
		t.Fatalf("%d queue reads, want 2", n)
	}
}

// A manual Supervise naming one queue touches only that queue, even in the same table.
func TestManualPassNamedQueue(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("a", abay.QueueOptions{RetryLimit: abay.Ptr(0)})
	e.queue("b", abay.QueueOptions{RetryLimit: abay.Ptr(0)})
	s, _ := e.sup(supervisor.Config{})
	ja, jb := e.active("a", abay.SendOptions{}), e.active("b", abay.SendOptions{})
	e.expireActive("a")
	e.expireActive("b")
	da, db := e.completed("a", 1), e.completed("b", 1)
	e.ageFinished(append(da, db...)...)

	supervise(t, s, "a")
	e.wantState("failed", ja)
	e.wantState("", da...)
	e.wantState("active", jb)
	e.wantState("completed", db...)
	if e.claimed("monitor_claim_on", "b") || e.claimed("maintain_on", "b") {
		t.Fatal("b was claimed")
	}
	if err := s.Supervise(bg, "bad name!"); err == nil {
		t.Fatal("Supervise accepted an invalid queue name")
	}
}

// A failing statement for one queue's table is reported through OnError, and the other queues are
// still processed in the same background pass.
func TestFailureDoesNotStopOtherQueues(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("p", abay.QueueOptions{Partition: true, RetryLimit: abay.Ptr(0)})
	e.queue("s", abay.QueueOptions{RetryLimit: abay.Ptr(0)})
	pTable := e.table("p")
	clock := clocktest.New(t0)
	s, log := e.sup(supervisor.Config{Clock: clock})
	injected := errors.New("injected")
	supervisor.SetBeforeStatement(s, func(_ context.Context, op, table string, _ []string) error {
		if op == supervisor.OpExpireTimeout && table == pTable {
			return injected
		}
		return nil
	})
	tail := make(chan struct{}, 1)
	supervisor.SetAfterAnchor(s, func(context.Context) { tail <- struct{}{} })

	jp, js := e.active("p", abay.SendOptions{}), e.active("s", abay.SendOptions{})
	e.expireActive("p")
	e.expireActive("s")
	s.Start(bg)
	if _, err := clock.WaitArmed(bg, 1); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Minute)
	wait(t, tail)

	e.wantState("active", jp)
	e.wantState("failed", js)
	errs := log.errors()
	var se *supervisor.Error
	if len(errs) != 1 || !errors.Is(errs[0], injected) || !errors.As(errs[0], &se) ||
		se.Op != supervisor.OpExpireTimeout || se.Table != pTable || !slices.Equal(se.Queues, []string{"p"}) {
		t.Fatalf("OnError got %v", errs)
	}
}

// A transient failure (here a server shutdown, 57P01) is reported as transient, and the next pass
// runs normally.
func TestTransientFailureNextPassRuns(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("q", abay.QueueOptions{RetryLimit: abay.Ptr(0)})
	clock := clocktest.New(t0)
	s, log := e.sup(supervisor.Config{Clock: clock})
	var reads atomic.Int32
	supervisor.SetBeforeStatement(s, func(_ context.Context, op, _ string, _ []string) error {
		if op == supervisor.OpReadQueues && reads.Add(1) == 1 {
			return &pgconn.PgError{Code: "57P01", Message: "terminating connection due to administrator command"}
		}
		return nil
	})
	tail := make(chan struct{}, 1)
	supervisor.SetAfterAnchor(s, func(context.Context) { tail <- struct{}{} })
	id := e.active("q", abay.SendOptions{})
	e.expireActive("q")

	s.Start(bg)
	if _, err := clock.WaitArmed(bg, 1); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Minute) // fails reading the queues and does not anchor
	if _, err := clock.WaitArmed(bg, 2); err != nil {
		t.Fatal(err)
	}
	errs := log.errors()
	var se *supervisor.Error
	if len(errs) != 1 || !errors.As(errs[0], &se) || se.Op != supervisor.OpReadQueues || !se.Transient() {
		t.Fatalf("OnError got %v, want one transient read error", errs)
	}
	e.wantState("active", id)

	clock.Advance(time.Minute)
	wait(t, tail)
	e.wantState("failed", id)
}

// A real outage: the supervisor's connections are terminated by the server. The pass that meets the
// dead connections may fail, transiently; the pass after it runs normally.
func TestConnectionsTerminated(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("q", abay.QueueOptions{RetryLimit: abay.Ptr(0)})
	app := fmt.Sprintf("abay-supervisor-test-%d", time.Now().UnixNano())
	cfg, err := pgxpool.ParseConfig(testdb.URL())
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 2
	cfg.ConnConfig.RuntimeParams["application_name"] = app
	pool, err := pgxpool.NewWithConfig(bg, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	s, _ := e.sup(supervisor.Config{Pool: pool})
	supervise(t, s)

	id := e.active("q", abay.SendOptions{})
	e.expireActive("q")
	e.dueMonitor("q")
	if n := e.int(`SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE application_name = $1`, app); n == 0 {
		t.Fatal("no connection to terminate")
	}
	if err := s.Supervise(bg); err != nil {
		var se *supervisor.Error
		if !errors.As(err, &se) || !se.Transient() {
			t.Fatalf("Supervise after the outage = %v, want a transient error", err)
		}
		e.dueMonitor("q")
		supervise(t, s)
	}
	e.wantState("failed", id)
}

// monitoringTest: "slow maintenance should emit warning".
func TestSlowQueryWarning(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("q", abay.QueueOptions{})
	s, log := e.sup(supervisor.Config{})
	supervisor.WarnAlways(s)
	supervise(t, s, "q")
	log.mu.Lock()
	defer log.mu.Unlock()
	if len(log.warnings) == 0 {
		t.Fatal("no warning")
	}
	w := log.warnings[0]
	if w.kind != supervisor.WarningSlowQuery || !strings.HasPrefix(w.msg, "Warning: slow query") {
		t.Fatalf("warning %+v", w)
	}
	if _, ok := w.data["elapsed"].(float64); !ok || w.data["sql"] == "" {
		t.Fatalf("warning data %v", w.data)
	}
}

// Two supervisors on the same schema, running passes at the same time over many rounds, fail each
// expired job once and delete each expired job once, without deadlock or error. Run with -race.
func TestTwoSupervisorsConcurrently(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("dlq", abay.QueueOptions{})
	queues := []string{"s1", "s2", "p1"}
	for _, q := range queues {
		e.queue(q, abay.QueueOptions{Partition: q == "p1", RetryLimit: abay.Ptr(0), DeadLetter: "dlq"})
	}
	a, logA := e.sup(supervisor.Config{ExpiryBatchSize: 3, WalkBatchSize: 3})
	b, logB := e.sup(supervisor.Config{ExpiryBatchSize: 3, WalkBatchSize: 3})

	const rounds, expired, finished = 12, 7, 5
	for round := 1; round <= rounds; round++ {
		var expiring, deleting []string
		for _, q := range queues {
			done := e.completed(q, finished)
			e.ageFinished(done...)
			deleting = append(deleting, done...)
			e.insert(q, expired)
			expiring = append(expiring, e.fetch(q, expired)...)
			e.expireActive(q)
		}
		e.dueMonitor(queues...)
		e.dueMaintain(queues...)

		var wg sync.WaitGroup
		errs := make([]error, 2)
		for i, s := range []*supervisor.Supervisor{a, b} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				errs[i] = s.Supervise(bg)
			}()
		}
		wg.Wait()
		if err := errors.Join(errs...); err != nil {
			t.Fatalf("round %d: %v", round, err)
		}

		e.wantState("failed", expiring...)
		e.wantState("", deleting...)
		if n := e.int(`SELECT count(*) FROM ` + e.schema + `.job WHERE name = 'dlq'`); n != round*expired*len(queues) {
			t.Fatalf("round %d: %d dead letter copies, want %d", round, n, round*expired*len(queues))
		}
		if n := e.int(`SELECT count(*) FROM `+e.schema+`.job WHERE name = 'dlq' AND source_id = ANY($1::uuid[])`, expiring); n != len(expiring) {
			t.Fatalf("round %d: %d copies of this round's %d jobs", round, n, len(expiring))
		}
	}
	if errs := append(logA.errors(), logB.errors()...); len(errs) != 0 {
		t.Fatalf("OnError got %v", errs)
	}
}

// No goroutine of the supervisor or its timer survives Stop. Not parallel: the other tests' live
// supervisors would show in the stacks.
func TestNoGoroutineLeak(t *testing.T) {
	e := newEnv(t)
	e.queue("q", abay.QueueOptions{})
	clock := clocktest.New(t0)
	s, err := supervisor.New(supervisor.Config{Pool: e.pool, Schema: e.schema, Clock: clock})
	if err != nil {
		t.Fatal(err)
	}
	tail := make(chan struct{}, 1)
	supervisor.SetAfterAnchor(s, func(context.Context) { tail <- struct{}{} })
	s.Start(bg)
	if _, err := clock.WaitArmed(bg, 1); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Minute)
	wait(t, tail)
	supervise(t, s, "q")
	s.Stop()
	s.Stop() // twice is fine

	deadline := time.Now().Add(5 * time.Second)
	for {
		buf := make([]byte, 1<<20)
		stacks := string(buf[:runtime.Stack(buf, true)])
		leaked := false
		for _, g := range strings.Split(stacks, "\n\n") {
			if strings.Contains(g, "abay/internal/supervisor.(*Supervisor)") || strings.Contains(g, "abay/internal/claimtimer.(*Timer)") {
				leaked = true
			}
		}
		if !leaked {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("goroutines left after Stop:\n%s", stacks)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// Start after Stop reopens the Supervisor.
func TestRestart(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("q", abay.QueueOptions{RetryLimit: abay.Ptr(0)})
	s, _ := e.sup(supervisor.Config{})
	s.Start(bg)
	s.Stop()
	s.Start(bg)
	id := e.active("q", abay.SendOptions{})
	e.expireActive("q")
	supervise(t, s, "q")
	e.wantState("failed", id)
}

func TestConfig(t *testing.T) {
	t.Parallel()
	pool := testdb.Pool(t, 1)
	for _, cfg := range []supervisor.Config{
		{Schema: "abay"},
		{Pool: pool, Schema: "bad name"},
		{Pool: pool, Schema: "abay", SuperviseInterval: 500 * time.Millisecond},
		{Pool: pool, Schema: "abay", MonitorInterval: 25 * time.Hour},
		{Pool: pool, Schema: "abay", MaintenanceInterval: -time.Second},
		{Pool: pool, Schema: "abay", SlowQuery: time.Millisecond},
		{Pool: pool, Schema: "abay", ExpiryBatchSize: -1},
		{Pool: pool, Schema: "abay", WalkBatchSize: -1},
	} {
		if _, err := supervisor.New(cfg); err == nil {
			t.Errorf("New(%+v) accepted", cfg)
		}
	}
	if _, err := supervisor.New(supervisor.Config{Pool: pool, Schema: "abay"}); err != nil {
		t.Fatal(err)
	}
}
