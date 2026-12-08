package timekeeper_test

import (
	"context"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/dagimg-dot/abay"
	"github.com/dagimg-dot/abay/internal/timekeeper"
)

// Config defaults and bounds: cronMonitorIntervalSeconds and clockMonitorIntervalSeconds
// (attorney.ts:928-936), and the schema name.
func TestNewValidatesConfig(t *testing.T) {
	e := newEnv(t, t0)
	tk, err := timekeeper.New(timekeeper.Config{DB: e.pool, Schema: e.schema})
	if err != nil {
		t.Fatal(err)
	}
	if tk.CronInterval() != timekeeper.DefaultCronInterval || timekeeper.DefaultCronInterval != 30*time.Second {
		t.Errorf("default cron interval %s", tk.CronInterval())
	}
	bad := []timekeeper.Config{
		{Schema: e.schema},
		{DB: e.pool, Schema: "bad schema"},
		{DB: e.pool, Schema: e.schema, CronInterval: 46 * time.Second},
		{DB: e.pool, Schema: e.schema, CronInterval: 500 * time.Millisecond},
		{DB: e.pool, Schema: e.schema, CronInterval: 1500 * time.Millisecond},
		{DB: e.pool, Schema: e.schema, ClockMonitorInterval: 11 * time.Minute},
		{DB: e.pool, Schema: e.schema, ClockMonitorInterval: 500 * time.Millisecond},
	}
	for i, c := range bad {
		if _, err := timekeeper.New(c); err == nil {
			t.Errorf("config %d accepted", i)
		}
	}
	for _, d := range []time.Duration{time.Second, 45 * time.Second} {
		if _, err := timekeeper.New(timekeeper.Config{DB: e.pool, Schema: e.schema, CronInterval: d}); err != nil {
			t.Errorf("CronInterval %s: %v", d, err)
		}
	}
}

// pg-boss #914 (timekeeper.ts:806, 863-869): an instance that loses the claim times its next
// attempt from the age of the claim it lost to, not from its own start, and wins it once the
// holder stops renewing.
func TestLoserRetimesFromClaimAge(t *testing.T) {
	e := newEnv(t, t0)
	a := e.newTK()
	e.start(a)
	e.jump(t0.Add(7 * second))
	b := e.newTK()
	e.start(b)

	found := false
	for _, arm := range e.clock.Armed() {
		if arm.At.Equal(t0.Add(7*second)) && arm.Due.Equal(t0.Add(31*second)) {
			found = true
		}
	}
	if !found {
		t.Fatalf("the loser did not arm for T0+31 (claim due at T0+30, plus a beat): %+v", e.clock.Armed())
	}

	e.advanceTo(t0.Add(45 * second))
	if got := e.lastPass(); !got.Equal(t0.Add(30 * second)) {
		t.Fatalf("cron_on %v, want the holder's renewal at T0+30", got)
	}
	a.Stop()
	e.advanceTo(t0.Add(60 * second))
	if got := e.lastPass(); !got.Equal(t0.Add(30 * second)) {
		t.Fatalf("cron_on %v before the claim came due", got)
	}
	e.advanceTo(t0.Add(62 * second))
	if got := e.lastPass(); !got.Equal(t0.Add(61 * second)) {
		t.Errorf("cron_on %v, want the loser's claim at T0+61", got)
	}
	noErrors(t, e.rec)
}

// Stop waits for a pass in flight, here one blocked in the Wake hook after its statement
// committed, and returns once it does.
func TestStopDuringPassWaits(t *testing.T) {
	e := newEnv(t, t0)
	e.createQueue("q", abay.QueueOptions{})
	e.store("q", "* * * * *", nil, timekeeper.Options{})
	e.jump(t0.Add(61 * second))

	entered, release := make(chan struct{}), make(chan struct{})
	tk := e.newTK(withWake(func(string) {
		close(entered)
		<-release
	}))
	if err := tk.Start(e.ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the pass did not reach Wake")
	}
	stopped := make(chan struct{})
	go func() {
		tk.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
		t.Fatal("Stop returned while the pass was still running")
	case <-time.After(300 * time.Millisecond):
	}
	close(release)
	select {
	case <-stopped:
	case <-time.After(10 * time.Second):
		t.Fatal("Stop did not return after the pass finished")
	}
	if n := e.jobs("q"); n != 1 {
		t.Errorf("%d jobs, want 1", n)
	}
	if busy, timers := tk.Quiet(); busy != 0 || timers != 0 {
		t.Errorf("after Stop: busy %d timers %d", busy, timers)
	}
	noErrors(t, e.rec)
}

// Stop cancels a claim blocked on the version row's lock instead of waiting for the lock, and the
// cancellation is not reported as an error.
func TestStopCancelsBlockedClaim(t *testing.T) {
	e := newEnv(t, t0)
	conn, err := e.pool.Acquire(e.ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	tx, err := conn.Begin(e.ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(e.ctx) }()
	if _, err := tx.Exec(e.ctx, `SELECT 1 FROM `+e.schema+`.version FOR UPDATE`); err != nil {
		t.Fatal(err)
	}

	tk := e.newTK()
	if err := tk.Start(e.ctx); err != nil {
		t.Fatal(err)
	}
	// Wait until the claim's UPDATE waits on the lock, as the server reports it. The busy count
	// cannot say this: it counts the claim from Start, before its statement is even sent.
	deadline := time.Now().Add(30 * time.Second)
	for {
		var waiting int
		if err := e.pool.QueryRow(e.ctx, `SELECT count(*)::int FROM pg_stat_activity
			WHERE wait_event_type = 'Lock' AND pid <> pg_backend_pid() AND query LIKE '%' || $1 || '%'`,
			e.schema+".version").Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the claim never waited on the version row's lock")
		}
		time.Sleep(5 * time.Millisecond)
	}

	// Stop must not wait for the lock, which is held until the rollback below: a Stop that waited
	// would never return.
	stopped := make(chan struct{})
	go func() {
		tk.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(30 * time.Second):
		t.Fatal("Stop waited on the blocked claim")
	}
	// On the cancelled context pgx gives up the connection: it sends the server a CancelRequest,
	// then closes the connection. The CancelRequest travels on a connection of its own and may
	// land after the rollback below releases the lock, so the server may still run the UPDATE and
	// cron_on is not asserted.
	if err := tx.Rollback(e.ctx); err != nil {
		t.Fatal(err)
	}
	noErrors(t, e.rec)
}

// Start and Stop are idempotent, a stopped timekeeper starts again, and Start refuses a cancelled
// context.
func TestStartStopRestart(t *testing.T) {
	e := newEnv(t, t0)
	e.createQueue("q", abay.QueueOptions{})
	e.store("q", "* * * * * *", nil, timekeeper.Options{Precision: "second"})
	tk := e.newTK()

	cancelled, cancel := context.WithCancel(e.ctx)
	cancel()
	if err := tk.Start(cancelled); err == nil {
		t.Error("Start accepted a cancelled context")
	}

	e.start(tk)
	if err := tk.Start(e.ctx); err != nil {
		t.Fatalf("second Start: %v", err)
	}
	e.settle()
	if _, timers := tk.Quiet(); timers != 3 {
		t.Errorf("timers %d after a second Start", timers)
	}
	e.advanceTo(t0.Add(5 * second))
	tk.Stop()
	tk.Stop()
	if n := e.jobs("q"); n != 5 {
		t.Fatalf("first run: %d jobs", n)
	}
	e.advanceTo(t0.Add(10 * second))
	if n := e.jobs("q"); n != 5 {
		t.Fatalf("while stopped: %d jobs", n)
	}

	// Its claim from the first run still stands in the version row, 10s old, so the restart loses
	// and claims again at T0+31. That pass follows the one at T0 within an interval, so nothing
	// counts as missed: it sends T0+6..31 and the ticks resume at T0+32.
	e.start(tk)
	e.advanceTo(t0.Add(35 * second))
	if n := e.jobs("q"); n != 35 {
		t.Errorf("after the restart: %d jobs, want 35", n)
	}
	if got := e.lastPass(); !got.Equal(t0.Add(31 * second)) {
		t.Errorf("cron_on %v, want T0+31", got)
	}
	noErrors(t, e.rec)
}

// No goroutine outlives Stop: the claim timer, the skew monitor, the per-second tick and the
// interval loops all exit.
func TestNoGoroutineLeak(t *testing.T) {
	e := newEnv(t, t0)
	e.createQueue("sec", abay.QueueOptions{})
	e.createQueue("tick", abay.QueueOptions{Notify: true})
	e.store("sec", "* * * * * *", nil, timekeeper.Options{Precision: "second"})
	e.storeEvery("tick", 250*time.Millisecond, nil, timekeeper.Options{AllowBacklog: true})
	e.storeEvery("tick", time.Second, nil, timekeeper.Options{Key: "slow", AllowBacklog: true})

	now := t0
	cycle := func() {
		tk := e.newTK()
		e.start(tk)
		now = now.Add(3 * second)
		e.advanceTo(now)
		if _, timers := tk.Quiet(); timers != 5 {
			t.Fatalf("timers %d, want claim, skew, second tick and two interval loops", timers)
		}
		tk.Stop()
		// The next instance must win the claim at once.
		e.exec(`UPDATE ` + e.schema + `.version SET cron_on = NULL`)
	}
	cycle() // warms the pool
	base := runtime.NumGoroutine()
	for range 5 {
		cycle()
	}
	deadline := time.Now().Add(5 * time.Second)
	for runtime.NumGoroutine() > base {
		if time.Now().After(deadline) {
			buf := make([]byte, 1<<20)
			n := runtime.Stack(buf, true)
			var ours []string
			for _, g := range strings.Split(string(buf[:n]), "\n\n") {
				if strings.Contains(g, "internal/timekeeper") || strings.Contains(g, "internal/claimtimer") {
					ours = append(ours, g)
				}
			}
			t.Fatalf("goroutines %d, baseline %d; timekeeper goroutines:\n%s", runtime.NumGoroutine(), base, strings.Join(ours, "\n\n"))
		}
		time.Sleep(10 * time.Millisecond)
	}
	noErrors(t, e.rec)
}
