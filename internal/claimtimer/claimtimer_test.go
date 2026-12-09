package claimtimer_test

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dagimg-dot/abay/internal/claimtimer"
	"github.com/dagimg-dot/abay/internal/claimtimer/clocktest"
)

// Tests named Test<Name>_ts<line> port the case at that line of pg-boss's
// test/claimTimerTest.ts. The rest cover rules of claimTimer.ts that pg-boss tests elsewhere or
// that the Go port adds.

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// patience bounds a wait for something the timer must do. A passing test returns as soon as it is
// done; the bound is long so that a slow, shared runner does not fail a test that is only slow.
const patience = 30 * time.Second

// start creates and starts a Timer whose loop reports each callback return it has handled.
func start(t *testing.T, clk claimtimer.Clock, interval time.Duration, fn claimtimer.Func, opts claimtimer.Options) (*claimtimer.Timer, <-chan struct{}) {
	t.Helper()
	tm := claimtimer.New(clk, interval, fn, opts)
	returns := make(chan struct{}, 100)
	claimtimer.SetReturnHook(tm, func() { returns <- struct{}{} })
	tm.Start(context.Background())
	t.Cleanup(tm.Stop)
	return tm, returns
}

func recv[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(patience):
		t.Fatal("timed out waiting on a channel")
		panic("unreachable")
	}
}

// none checks that nothing arrives on ch within a few milliseconds of real time.
func none[T any](t *testing.T, ch <-chan T) {
	t.Helper()
	select {
	case v := <-ch:
		t.Fatalf("unexpected value %v", v)
	case <-time.After(5 * time.Millisecond):
	}
}

func waitArmed(t *testing.T, clk *clocktest.Clock, n int) []clocktest.Arm {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), patience)
	defer cancel()
	arms, err := clk.WaitArmed(ctx, n)
	if err != nil {
		t.Fatalf("waiting for %d timers armed, have %d: %v", n, len(arms), err)
	}
	return arms
}

func blockUntil(t *testing.T, clk *clocktest.Clock, n int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), patience)
	defer cancel()
	if err := clk.BlockUntil(ctx, n); err != nil {
		t.Fatalf("waiting for %d timers pending, have %d: %v", n, len(clk.Pending()), err)
	}
}

func waits(arms []clocktest.Arm) []time.Duration {
	out := make([]time.Duration, len(arms))
	for i, a := range arms {
		out[i] = a.Wait()
	}
	return out
}

func equal[T comparable](t *testing.T, what string, got, want []T) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: got %v, want %v", what, got, want)
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("%s: got %v, want %v", what, got, want)
		}
	}
}

func pending(t *testing.T, clk *clocktest.Clock, want ...time.Time) {
	t.Helper()
	got := clk.Pending()
	if len(got) != len(want) {
		t.Fatalf("pending: got %v, want %v", got, want)
	}
	for i := range got {
		if !got[i].Equal(want[i]) {
			t.Fatalf("pending: got %v, want %v", got, want)
		}
	}
}

// Rule 1: the first attempt is one interval after Start.
func TestArmsFirstAttemptOneIntervalOut_ts95(t *testing.T) {
	clk := clocktest.New(t0.Add(time.Second))
	calls := make(chan time.Time, 10)
	start(t, clk, 30*time.Second, func(context.Context, *claimtimer.Timer) error {
		calls <- clk.Now()
		return nil
	}, claimtimer.Options{})

	arms := waitArmed(t, clk, 1)
	equal(t, "armed", arms, []clocktest.Arm{{At: t0.Add(time.Second), Due: t0.Add(31 * time.Second)}})

	clk.Advance(30*time.Second - time.Nanosecond)
	none(t, calls)
	clk.Advance(time.Nanosecond)
	if got := recv(t, calls); !got.Equal(t0.Add(31 * time.Second)) {
		t.Fatalf("first attempt at %v", got)
	}
}

// Rule 2: the next attempt is measured from the claim, so latency inside the pass lands in the
// gap instead of eating into it.
func TestMeasuresNextAttemptFromClaim_ts104(t *testing.T) {
	clk := clocktest.New(t0)
	const latency = 40 * time.Millisecond
	stamps := make(chan time.Duration, 10)
	_, returns := start(t, clk, 30*time.Second, func(_ context.Context, tm *claimtimer.Timer) error {
		clk.Advance(latency) // the claim statement's round trip
		stamps <- clk.Now().Sub(t0)
		tm.Anchor()
		return nil
	}, claimtimer.Options{})

	var got []time.Duration
	for i := range 4 {
		waitArmed(t, clk, i+1)
		clk.Advance(30 * time.Second)
		got = append(got, recv(t, stamps))
		// The pass must have returned before the next attempt comes due, or the loop skips that
		// attempt as one that overlaps it (rule 6).
		recv(t, returns)
	}

	ms := time.Millisecond
	equal(t, "stamps", got, []time.Duration{30_040 * ms, 60_080 * ms, 90_120 * ms, 120_160 * ms})
	for i := 1; i < len(got); i++ {
		if gap := got[i] - got[i-1]; gap < 30*time.Second {
			t.Fatalf("gap %v shorter than the interval", gap)
		}
	}
}

// Rule 4: a pass that returns before its claim is re-armed from its return.
func TestRearmsPassThatReturnedBeforeClaim_ts134(t *testing.T) {
	clk := clocktest.New(t0)
	calls := make(chan time.Time, 10)
	_, returns := start(t, clk, 10*time.Second, func(context.Context, *claimtimer.Timer) error {
		calls <- clk.Now()
		clk.Advance(time.Second) // work before the guard returns; the re-arm is from the return
		return nil
	}, claimtimer.Options{})

	for i := range 3 {
		waitArmed(t, clk, i+1)
		clk.Advance(10 * time.Second)
		recv(t, calls)
		recv(t, returns)
	}

	arms := waitArmed(t, clk, 4)
	equal(t, "waits", waits(arms), []time.Duration{10 * time.Second, 10 * time.Second, 10 * time.Second, 10 * time.Second})
	equal(t, "armed at", []time.Time{arms[1].At, arms[2].At, arms[3].At},
		[]time.Time{t0.Add(11 * time.Second), t0.Add(22 * time.Second), t0.Add(33 * time.Second)})
	pending(t, clk, t0.Add(43*time.Second))
}

// Rule 4 and OnError: a failed pass is reported and the chain outlives it.
func TestRearmsPassThatFailed_ts153(t *testing.T) {
	clk := clocktest.New(t0)
	errs := make(chan error, 10)
	_, returns := start(t, clk, 10*time.Second, func(context.Context, *claimtimer.Timer) error {
		return errors.New("pass failed")
	}, claimtimer.Options{OnError: func(err error) { errs <- err }})

	for i := range 3 {
		waitArmed(t, clk, i+1)
		clk.Advance(10 * time.Second)
		if err := recv(t, errs); err.Error() != "pass failed" {
			t.Fatalf("OnError got %v", err)
		}
		recv(t, returns)
	}

	waitArmed(t, clk, 4)
	pending(t, clk, t0.Add(40*time.Second))
}

// Rule 2: AnchorAfter arms the wait the caller names.
func TestArmsWaitCallerNames_ts191(t *testing.T) {
	clk := clocktest.New(t0)
	var mu sync.Mutex
	named := []time.Duration{7 * time.Second, 0}
	_, returns := start(t, clk, 30*time.Second, func(_ context.Context, tm *claimtimer.Timer) error {
		mu.Lock()
		defer mu.Unlock()
		if len(named) == 0 {
			tm.Anchor()
			return nil
		}
		tm.AnchorAfter(named[0])
		named = named[1:]
		return nil
	}, claimtimer.Options{})

	waitArmed(t, clk, 1)
	clk.Advance(30 * time.Second)
	recv(t, returns)
	clk.Advance(7 * time.Second)
	recv(t, returns)
	clk.Advance(0)
	recv(t, returns)

	equal(t, "waits", waits(waitArmed(t, clk, 4)), []time.Duration{30 * time.Second, 7 * time.Second, 0, 30 * time.Second})
}

// Rule 3: RetryDelay, the cron loser's wait.
func TestRetryDelay_ts245(t *testing.T) {
	s := func(f float64) time.Duration { return time.Duration(f * float64(time.Second)) }
	cases := []struct {
		name          string
		interval, age time.Duration
		want          time.Duration
	}{
		{"a third of the way into the interval", s(30), s(10), s(21)},
		{"most of the way through it", s(30), s(29.5), s(1.5)},
		{"an interval whose quarter is under a second", s(2), s(1), s(1.5)},
		{"the age as a driver renders it", s(30), s(10.25), s(20.75)},
		{"a row the snapshot saw as already due", s(30), s(45), s(1)},
		{"a row exactly one interval old", s(30), s(30), s(1)},
		{"no timestamp on the row", s(30), 0, s(31)},
		{"a negative age reads as unknown", s(30), -s(5), s(31)},
		{"the smallest interval", s(1), s(0.5), s(0.75)},
	}
	for _, c := range cases {
		if got := claimtimer.RetryDelay(c.interval, c.age); got != c.want {
			t.Errorf("%s: RetryDelay(%v, %v) = %v, want %v", c.name, c.interval, c.age, got, c.want)
		}
	}
}

// Rule 3: AnchorLost arms RetryDelay from the moment it is called.
func TestAnchorLostArmsRetryDelay(t *testing.T) {
	for _, c := range []struct {
		age, want time.Duration
	}{
		{10 * time.Second, 21 * time.Second},
		{45 * time.Second, time.Second},
		{0, 31 * time.Second},
	} {
		clk := clocktest.New(t0)
		_, returns := start(t, clk, 30*time.Second, func(_ context.Context, tm *claimtimer.Timer) error {
			tm.AnchorLost(c.age)
			return nil
		}, claimtimer.Options{})
		waitArmed(t, clk, 1)
		clk.Advance(30 * time.Second)
		recv(t, returns)
		arms := waitArmed(t, clk, 2)
		if arms[1].Wait() != c.want || !arms[1].At.Equal(t0.Add(30*time.Second)) {
			t.Errorf("age %v: armed %+v, want a wait of %v", c.age, arms[1], c.want)
		}
	}
}

// claimRow models a version-row interval claim: it is taken when the row is at least one interval
// old, and answers with the row's age either way.
type claimRow struct {
	mu      sync.Mutex
	stamped time.Time
	set     bool
}

func (r *claimRow) try(now time.Time, interval time.Duration) (won bool, age time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.set {
		age = now.Sub(r.stamped)
	}
	if !r.set || age >= interval {
		r.stamped, r.set = now, true
		return true, age
	}
	return false, age
}

type attempt struct {
	who string
	at  time.Duration
	won bool
}

// The worked example in the package documentation, for both kinds of caller. The cron case is
// pg-boss #914 and the real-clock test "covers the deployment when the instance holding the cron
// claim stops" (claimTimerTest.ts:715).
func TestWorkedExample(t *testing.T) {
	sec := func(n int) time.Duration { return time.Duration(n) * time.Second }
	for _, c := range []struct {
		name string
		cron bool
		want []attempt // A stops after its third attempt
	}{
		{"cron loser waits for the row", true, []attempt{
			{"A", 0, true}, {"B", sec(7), false},
			{"A", sec(60), true}, {"B", sec(61), false},
			{"A", sec(120), true}, {"B", sec(121), false},
			{"B", sec(181), true}, {"B", sec(241), true},
		}},
		{"other loops anchor on loss", false, []attempt{
			{"A", 0, true}, {"B", sec(7), false},
			{"A", sec(60), true}, {"B", sec(67), false},
			{"A", sec(120), true}, {"B", sec(127), false},
			{"B", sec(187), true}, {"B", sec(247), true},
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			const interval = 60 * time.Second
			clk := clocktest.New(t0.Add(-interval))
			row := &claimRow{}
			events := make(chan attempt, 10)
			fn := func(who string) claimtimer.Func {
				return func(_ context.Context, tm *claimtimer.Timer) error {
					won, age := row.try(clk.Now(), interval)
					if won || !c.cron {
						tm.Anchor() // timekeeper.ts:799, navigator.ts:106, boss.ts:291
					} else {
						tm.AnchorLost(age) // timekeeper.ts:806
					}
					events <- attempt{who, clk.Now().Sub(t0), won}
					return nil
				}
			}

			a, returnsA := start(t, clk, interval, fn("A"), claimtimer.Options{})
			blockUntil(t, clk, 1)
			clk.Advance(7 * time.Second)
			_, returnsB := start(t, clk, interval, fn("B"), claimtimer.Options{})
			blockUntil(t, clk, 2)

			live := 2
			for i, want := range c.want {
				clk.Advance(t0.Add(want.at).Sub(clk.Now()))
				if got := recv(t, events); got != want {
					t.Fatalf("attempt %d: got %+v, want %+v", i, got, want)
				}
				if want.who == "A" {
					recv(t, returnsA)
				} else {
					recv(t, returnsB)
				}
				if i == 4 {
					a.Stop()
					live = 1
				}
				blockUntil(t, clk, live)
			}
		})
	}
}

// Rule 2: however often a pass anchors, one timer is armed.
func TestHoldsOneTimerAtATime_ts280(t *testing.T) {
	clk := clocktest.New(t0)
	_, returns := start(t, clk, 10*time.Second, func(_ context.Context, tm *claimtimer.Timer) error {
		tm.Anchor()
		tm.Anchor()
		tm.Anchor()
		return nil
	}, claimtimer.Options{})

	waitArmed(t, clk, 1)
	clk.Advance(10 * time.Second)
	recv(t, returns)
	if n := len(clk.Pending()); n != 1 {
		t.Fatalf("%d timers pending, want 1", n)
	}
}

// earlyClock fires every timer longer than a millisecond one millisecond short.
type earlyClock struct{ *clocktest.Clock }

func (c earlyClock) NewTimer(d time.Duration) claimtimer.ClockTimer {
	if d > time.Millisecond {
		d -= time.Millisecond
	}
	return c.Clock.NewTimer(d)
}

// Rule 5: a timer that fires early is waited out for the remainder.
func TestNoAttemptBeforeIntervalOnEarlyTimer_ts295(t *testing.T) {
	clk := clocktest.New(t0)
	stamps := make(chan time.Duration, 10)
	_, returns := start(t, earlyClock{clk}, time.Second, func(_ context.Context, tm *claimtimer.Timer) error {
		stamps <- clk.Now().Sub(t0)
		tm.Anchor()
		return nil
	}, claimtimer.Options{})

	var got []time.Duration
	for i := range 3 {
		waitArmed(t, clk, 2*i+1)
		clk.Advance(999 * time.Millisecond) // the early firing
		waitArmed(t, clk, 2*i+2)            // the remainder
		none(t, stamps)
		clk.Advance(time.Millisecond)
		got = append(got, recv(t, stamps))
		recv(t, returns) // as in the test above, so the next attempt is not skipped as an overlap
	}

	equal(t, "stamps", got, []time.Duration{time.Second, 2 * time.Second, 3 * time.Second})
	blockUntil(t, clk, 1)
	if n := len(clk.Pending()); n != 1 {
		t.Fatalf("%d timers pending, want 1", n)
	}
}

// Rule 7: Stop during a pass cancels its context, waits for it, and the pass's anchor does not
// put the chain back.
func TestStopsAndPassInFlightDoesNotRearm_ts324(t *testing.T) {
	clk := clocktest.New(t0)
	calls := make(chan struct{}, 10)
	cancelled := make(chan struct{})
	release := make(chan struct{})
	errs := make(chan error, 10)
	tm, _ := start(t, clk, 10*time.Second, func(ctx context.Context, tm *claimtimer.Timer) error {
		calls <- struct{}{}
		<-ctx.Done()
		close(cancelled)
		<-release
		tm.Anchor()
		return ctx.Err()
	}, claimtimer.Options{OnError: func(err error) { errs <- err }})

	waitArmed(t, clk, 1)
	clk.Advance(10 * time.Second)
	recv(t, calls)

	stopped := make(chan struct{})
	go func() { tm.Stop(); close(stopped) }()
	recv(t, cancelled)
	none(t, stopped) // Stop waits for the pass
	close(release)
	recv(t, stopped)

	pending(t, clk)
	clk.Advance(60 * time.Second)
	none(t, calls)
	none(t, errs) // the cancellation Stop caused is not an error
	if n := len(clk.Armed()); n != 1 {
		t.Fatalf("%d timers armed, want 1", n)
	}
}

// Rules 1 and 7: Start while started does nothing, Stop disarms, Anchor after Stop does nothing.
func TestStartsOnceAndStopsClean_ts347(t *testing.T) {
	clk := clocktest.New(t0)
	tm := claimtimer.New(clk, 10*time.Second, func(context.Context, *claimtimer.Timer) error { return nil }, claimtimer.Options{})

	tm.Start(context.Background())
	tm.Start(context.Background())
	tm.Start(context.Background())
	blockUntil(t, clk, 1)
	none(t, make(chan struct{}))
	if n := len(clk.Armed()); n != 1 {
		t.Fatalf("%d timers armed, want 1", n)
	}

	tm.Stop()
	pending(t, clk)

	tm.Anchor() // the pass in flight when the instance shut down
	pending(t, clk)
	if n := len(clk.Armed()); n != 1 {
		t.Fatalf("%d timers armed after Anchor on a stopped timer", n)
	}
}

// Rule 6: an attempt that comes due during a slow pass is skipped, nothing replays the skipped
// attempts, and the next one is an interval after the pass returns.
func TestSlowPassNoOverlapNoBurst(t *testing.T) {
	clk := clocktest.New(t0)
	calls := make(chan time.Duration, 10)
	release := make(chan struct{})
	var inFlight, overlaps atomic.Int32
	var n atomic.Int32
	_, returns := start(t, clk, 10*time.Second, func(_ context.Context, tm *claimtimer.Timer) error {
		if inFlight.Add(1) > 1 {
			overlaps.Add(1)
		}
		defer inFlight.Add(-1)
		calls <- clk.Now().Sub(t0)
		if n.Add(1) == 1 {
			tm.Anchor() // claimed at t=10, then a long pass
			<-release
		}
		return nil
	}, claimtimer.Options{})

	waitArmed(t, clk, 1)
	clk.Advance(10 * time.Second)
	recv(t, calls)
	waitArmed(t, clk, 2) // the anchor, due at t=20

	clk.Advance(10 * time.Second) // t=20: due, but the pass is running
	waitArmed(t, clk, 3)
	clk.Advance(10 * time.Second) // t=30: again
	waitArmed(t, clk, 4)
	clk.Advance(5 * time.Second) // t=35
	none(t, calls)

	close(release)
	recv(t, returns)
	arms := waitArmed(t, clk, 5)
	at := func(s int) time.Time { return t0.Add(time.Duration(s) * time.Second) }
	equal(t, "armed at", []time.Time{arms[0].At, arms[1].At, arms[2].At, arms[3].At, arms[4].At},
		[]time.Time{at(0), at(10), at(20), at(30), at(35)})
	pending(t, clk, at(45))

	clk.Advance(10 * time.Second)
	if got := recv(t, calls); got != 45*time.Second {
		t.Fatalf("next attempt at %v, want 45s", got)
	}
	recv(t, returns)
	none(t, calls)
	if overlaps.Load() != 0 {
		t.Fatal("callbacks overlapped")
	}
}

// Rule 4: a slow pass that never anchors has nothing armed while it runs, and is re-armed from
// its return.
func TestSlowPassWithoutClaimRearmsFromReturn(t *testing.T) {
	clk := clocktest.New(t0)
	calls := make(chan struct{}, 10)
	release := make(chan struct{})
	var n atomic.Int32
	_, returns := start(t, clk, 10*time.Second, func(context.Context, *claimtimer.Timer) error {
		calls <- struct{}{}
		if n.Add(1) == 1 {
			<-release
		}
		return nil
	}, claimtimer.Options{})

	waitArmed(t, clk, 1)
	clk.Advance(10 * time.Second)
	recv(t, calls)
	clk.Advance(27 * time.Second)
	pending(t, clk)
	close(release)
	recv(t, returns)
	pending(t, clk, t0.Add(47*time.Second))
	none(t, calls)
}

// Rule 7: Stop while waiting returns at once and the callback never runs.
func TestStopWhileWaitingReturnsAtOnce(t *testing.T) {
	clk := clocktest.New(t0)
	calls := make(chan struct{}, 1)
	tm, _ := start(t, clk, time.Hour, func(context.Context, *claimtimer.Timer) error {
		calls <- struct{}{}
		return nil
	}, claimtimer.Options{})
	blockUntil(t, clk, 1)

	// The only thing Stop could wait for is the timer, an hour away.
	began := time.Now()
	tm.Stop()
	if d := time.Since(began); d > 10*time.Second {
		t.Fatalf("Stop took %v", d)
	}
	t.Logf("Stop returned after %s", time.Since(began))
	pending(t, clk)
	clk.Advance(2 * time.Hour)
	none(t, calls)
}

func TestStopBeforeStartAndTwice(t *testing.T) {
	clk := clocktest.New(t0)
	calls := make(chan struct{}, 1)
	release := make(chan struct{})
	tm := claimtimer.New(clk, time.Second, func(ctx context.Context, _ *claimtimer.Timer) error {
		calls <- struct{}{}
		<-release
		return nil
	}, claimtimer.Options{})

	tm.Stop()
	tm.Stop()
	tm.Anchor()

	tm.Start(context.Background())
	waitArmed(t, clk, 1)
	clk.Advance(time.Second)
	recv(t, calls)

	// Two concurrent Stops both wait for the pass.
	stopped := make(chan struct{}, 2)
	for range 2 {
		go func() { tm.Stop(); stopped <- struct{}{} }()
	}
	none(t, stopped)
	close(release)
	recv(t, stopped)
	recv(t, stopped)
	tm.Stop()
}

func TestStartStopStart(t *testing.T) {
	clk := clocktest.New(t0)
	calls := make(chan time.Duration, 10)
	tm, returns := start(t, clk, 10*time.Second, func(context.Context, *claimtimer.Timer) error {
		calls <- clk.Now().Sub(t0)
		return nil
	}, claimtimer.Options{})

	waitArmed(t, clk, 1)
	clk.Advance(10 * time.Second)
	recv(t, calls)
	recv(t, returns)
	tm.Stop()
	pending(t, clk)

	clk.Advance(3 * time.Second)
	tm.Start(context.Background())
	arms := waitArmed(t, clk, 3)
	if arms[2] != (clocktest.Arm{At: t0.Add(13 * time.Second), Due: t0.Add(23 * time.Second)}) {
		t.Fatalf("restart armed %+v", arms[2])
	}
	clk.Advance(10 * time.Second)
	if got := recv(t, calls); got != 23*time.Second {
		t.Fatalf("attempt after restart at %v", got)
	}
}

// Cancelling the context given to Start ends the loop like Stop. Stop and Start still work.
func TestStartContextEndsLoop(t *testing.T) {
	clk := clocktest.New(t0)
	tm := claimtimer.New(clk, time.Second, func(context.Context, *claimtimer.Timer) error { return nil }, claimtimer.Options{})
	ctx, cancel := context.WithCancel(context.Background())
	tm.Start(ctx)
	blockUntil(t, clk, 1)
	cancel()
	tm.Stop()
	pending(t, clk)

	tm.Start(context.Background())
	defer tm.Stop()
	waitArmed(t, clk, 2)
	blockUntil(t, clk, 1)
}

// Options.RunAtStart, the setImmediate first pass of Navigator, Bam and Timekeeper.
func TestRunAtStart(t *testing.T) {
	t.Run("a pass that claims anchors the timer", func(t *testing.T) {
		clk := clocktest.New(t0)
		calls := make(chan time.Duration, 10)
		_, returns := start(t, clk, 30*time.Second, func(_ context.Context, tm *claimtimer.Timer) error {
			calls <- clk.Now().Sub(t0)
			clk.Advance(2 * time.Second)
			tm.Anchor()
			return nil
		}, claimtimer.Options{RunAtStart: true})

		if got := recv(t, calls); got != 0 {
			t.Fatalf("immediate pass at %v", got)
		}
		recv(t, returns)
		arms := waitArmed(t, clk, 2)
		equal(t, "armed", arms, []clocktest.Arm{
			{At: t0, Due: t0.Add(30 * time.Second)},
			{At: t0.Add(2 * time.Second), Due: t0.Add(32 * time.Second)},
		})
		pending(t, clk, t0.Add(32*time.Second))
	})

	t.Run("a pass that fails keeps the timer Start armed", func(t *testing.T) {
		clk := clocktest.New(t0)
		calls := make(chan time.Duration, 10)
		errs := make(chan error, 10)
		_, returns := start(t, clk, 30*time.Second, func(context.Context, *claimtimer.Timer) error {
			calls <- clk.Now().Sub(t0)
			clk.Advance(2 * time.Second)
			return errors.New("connection refused")
		}, claimtimer.Options{RunAtStart: true, OnError: func(err error) { errs <- err }})

		recv(t, calls)
		recv(t, errs)
		recv(t, returns)
		pending(t, clk, t0.Add(30*time.Second))
		clk.Advance(28 * time.Second)
		if got := recv(t, calls); got != 30*time.Second {
			t.Fatalf("first timed attempt at %v", got)
		}
	})
}

// After Stop, neither the loop nor a callback goroutine remains.
func TestNoGoroutineLeak(t *testing.T) {
	base := runtime.NumGoroutine()

	for i := range 20 {
		clk := clocktest.New(t0)
		calls := make(chan struct{}, 1)
		tm := claimtimer.New(clk, time.Second, func(ctx context.Context, tm *claimtimer.Timer) error {
			tm.Anchor()
			calls <- struct{}{}
			<-ctx.Done()
			return ctx.Err()
		}, claimtimer.Options{RunAtStart: i%2 == 0})
		tm.Start(context.Background())
		blockUntil(t, clk, 1)
		if i%3 != 0 {
			clk.Advance(time.Second)
			recv(t, calls)
		}
		tm.Stop()
	}

	deadline := time.Now().Add(patience)
	for runtime.NumGoroutine() > base {
		if time.Now().After(deadline) {
			t.Fatalf("%d goroutines, %d before", runtime.NumGoroutine(), base)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestNewRejectsBadArguments(t *testing.T) {
	fn := func(context.Context, *claimtimer.Timer) error { return nil }
	for name, f := range map[string]func(){
		"zero interval": func() { claimtimer.New(nil, 0, fn, claimtimer.Options{}) },
		"nil callback":  func() { claimtimer.New(nil, time.Second, nil, claimtimer.Options{}) },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s: no panic", name)
				}
			}()
			f()
		}()
	}
	if got := claimtimer.New(nil, time.Minute, fn, claimtimer.Options{}).Interval(); got != time.Minute {
		t.Errorf("Interval() = %v", got)
	}
}

// The system clock drives a Timer for real, on a millisecond interval.
func TestSystemClock(t *testing.T) {
	calls := make(chan struct{}, 100)
	tm := claimtimer.New(claimtimer.System(), time.Millisecond, func(_ context.Context, tm *claimtimer.Timer) error {
		tm.Anchor()
		calls <- struct{}{}
		return nil
	}, claimtimer.Options{})
	tm.Start(context.Background())
	for range 3 {
		recv(t, calls)
	}
	tm.Stop()

	timer := claimtimer.System().NewTimer(time.Hour)
	if !timer.Stop() {
		t.Fatal("Stop on a pending system timer reported false")
	}
}
