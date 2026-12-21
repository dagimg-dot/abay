// Package claimtimer is the timer behind pg-boss's interval claims, ported from ClaimTimer in
// pg-boss 12.41.0 (src/claimTimer.ts).
//
// An interval claim is a conditional UPDATE that stamps a timestamp row only when the row is at
// least one interval old by the server's clock. Every instance in a deployment tries on a timer of
// its own, and the instance whose UPDATE goes through does that round of work for the whole fleet.
// The timer is anchored to the claim: the next attempt is measured from the moment the claim
// statement returned, never from a fixed grid. Two stamps are then at least one interval plus one
// round trip apart, and an attempt cannot measure the row a few milliseconds short and lose the
// claim for a whole interval.
//
// # Timing contract
//
// Line numbers refer to .reference/pg-boss/src/claimTimer.ts unless another file is named.
//
//  1. Start arms the first attempt one interval after Start. There is no attempt at Start unless
//     Options.RunAtStart is set (lines 50-55, 80-87).
//  2. The callback calls Anchor once its claim statement has returned, won or lost. The next
//     attempt is then one interval after that call. AnchorAfter(d) names the wait instead. Each
//     anchor replaces the attempt already armed, so a Timer holds one timer at a time
//     (lines 73-78, 80-81).
//  3. A cron instance whose claim was refused calls AnchorLost(age), where age is how old the row
//     was when its claim read it. The wait is RetryDelay: what is left of the interval on that
//     row, plus a beat of a quarter interval capped at one second. An age of zero or less means
//     unknown and waits one interval plus the beat (timekeeper.ts:806, 863-869; pg-boss #914).
//  4. A callback that returns without anchoring is re-armed one interval after it returns. That
//     covers a pass that skipped its claim, stopped, or failed (lines 113-115, 122-128).
//  5. An attempt never runs before its deadline by the clock's Now. A timer that fires early is
//     waited out for the remainder (lines 94-103).
//  6. Attempts never overlap. An attempt that comes due while the callback is still running is
//     skipped, and the callback's return then arms the next attempt one interval after it
//     returns. pg-boss gets the same result from a busy flag in each caller (Timekeeper.onCron,
//     Navigator.#onPoll, Boss.#onSupervise): the skipped attempt clears the anchored flag
//     (line 115), and the running pass re-arms from its own end (line 127). Missed attempts are
//     never replayed.
//  7. Stop disarms the timer, and an Anchor after Stop does nothing (lines 57-60, 74, 83). Unlike
//     pg-boss, Stop also cancels the callback's context and waits for it to return.
//
// # Worked example
//
// Interval 60s. Instance A's claim statement stamps the row at t=0 and A calls Anchor: A tries
// next at t=60 (rule 2). Instance B tries at t=7, its claim is refused, and the claim reports the
// row 7s old. A cron instance calls AnchorLost(7s): RetryDelay is 60-7 = 53s plus a beat of
// min(1s, 60s/4) = 1s, so B tries next at t=61 (rule 3). At t=60 A's attempt finds the row 60s old
// and wins again. B at t=61 finds it 1s old, waits 59s+1s, and tries at t=121, one second behind A
// on every round. If A stops after its claim at t=120, B's attempt at t=181 finds the row 61s old
// and wins: the deployment's passes stay one interval and a beat apart.
//
// The supervisor and flow resolver call Anchor whatever the outcome. Instance B there
// tries next at t=67, then t=127, and so on. Measured from its own refusal, a loser can trail the
// row by up to one interval, which is why pg-boss uses the age only for cron.
package claimtimer

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// Func is one pass of the loop: an attempt at the claim and whatever work winning it brings. It
// calls t.Anchor, t.AnchorAfter or t.AnchorLost as soon as its claim statement has returned, and
// may keep working afterwards. ctx is cancelled by Stop. A non-nil error goes to Options.OnError
// and does not stop the loop. Func must not call t.Stop.
type Func func(ctx context.Context, t *Timer) error

// Options are the optional settings of a Timer.
type Options struct {
	// OnError receives each error the callback returns, except the cancellation of its own
	// context after Stop. It runs on the callback's goroutine. Nil drops errors.
	OnError func(error)
	// RunAtStart runs the callback once at Start, as Navigator, Bam and Timekeeper do with
	// setImmediate. The first timed attempt stays armed one interval after Start. That immediate
	// run is not re-armed when it returns without anchoring (navigator.ts:68,
	// timekeeper.ts:600).
	RunAtStart bool
}

// Timer runs a callback on an interval anchored to the claim the callback makes. The zero value
// is not usable; create one with New. Its methods are safe for concurrent use.
type Timer struct {
	clock    Clock
	interval time.Duration
	fn       Func
	opts     Options

	mu  sync.Mutex
	cur *run

	inFlight atomic.Bool // see Running

	returned func() // test hook: the loop has taken a callback's return; see export_test.go
}

// run is one Start-to-Stop lifetime of a Timer.
type run struct {
	ctx    context.Context
	cancel context.CancelFunc
	anchor chan time.Duration
	done   chan struct{}
}

// New returns a stopped Timer that calls fn every interval, anchored as described in the package
// documentation. A nil clock means System(). New panics if interval is not positive or fn is nil.
func New(clock Clock, interval time.Duration, fn Func, opts Options) *Timer {
	if interval <= 0 {
		panic("claimtimer: interval must be positive")
	}
	if fn == nil {
		panic("claimtimer: nil callback")
	}
	if clock == nil {
		clock = System()
	}
	return &Timer{clock: clock, interval: interval, fn: fn, opts: opts}
}

// Interval returns the interval the Timer was created with.
func (t *Timer) Interval() time.Duration { return t.interval }

// Running reports whether the loop still counts a callback as in flight: from its launch until the
// loop has taken its return, a moment after the callback itself ends. An attempt that comes due
// while Running is skipped (rule 6).
func (t *Timer) Running() bool { return t.inFlight.Load() }

// Start arms the first attempt one interval from now. It does nothing while the Timer is running.
// The loop ends at Stop or when ctx is done. A Start that finds a Stop in progress waits for it
// and then starts.
func (t *Timer) Start(ctx context.Context) {
	for {
		t.mu.Lock()
		r := t.cur
		if r != nil && !closed(r.done) {
			t.mu.Unlock()
			if r.ctx.Err() == nil {
				return // claimTimer.ts:51, start() while started is a no-op
			}
			<-r.done // stopping; start fresh once it has
			continue
		}
		rctx, cancel := context.WithCancel(ctx)
		r = &run{ctx: rctx, cancel: cancel, anchor: make(chan time.Duration), done: make(chan struct{})}
		t.cur = r
		t.mu.Unlock()
		go t.loop(r)
		return
	}
}

// Stop disarms the Timer, cancels the context of a callback in flight and waits for it to return.
// It is safe to call more than once, concurrently, and before Start. It must not be called from
// the callback.
func (t *Timer) Stop() {
	t.mu.Lock()
	r := t.cur
	t.mu.Unlock()
	if r == nil {
		return
	}
	r.cancel()
	<-r.done
}

// Anchor arms the next attempt one interval from now. A pass calls it once its claim statement
// has returned (claimTimer.ts:73, anchor() with its default).
func (t *Timer) Anchor() { t.AnchorAfter(t.interval) }

// AnchorLost arms the next attempt for when the row this instance lost the claim to comes due,
// plus a beat. age is how old the row was in the refused claim's snapshot; zero or less means
// unknown. See RetryDelay (timekeeper.ts:806).
func (t *Timer) AnchorLost(age time.Duration) { t.AnchorAfter(RetryDelay(t.interval, age)) }

// AnchorAfter arms the next attempt d from now, replacing the one armed. It does nothing on a
// stopped Timer (claimTimer.ts:73-78).
func (t *Timer) AnchorAfter(d time.Duration) {
	t.mu.Lock()
	r := t.cur
	t.mu.Unlock()
	if r == nil {
		return
	}
	select {
	case r.anchor <- d:
	case <-r.ctx.Done(): // claimTimer.ts:74, anchor() after stop()
	}
}

// RetryDelay is how long an instance whose claim was refused waits before trying again: the rest
// of the interval on the row it lost to, plus a beat of a quarter interval capped at one second.
// An age of zero or less reads as a row never stamped and waits the whole interval plus the
// beat. An age past the interval waits the beat alone. Port of Timekeeper.claimRetryDelay
// (timekeeper.ts:863-869).
func RetryDelay(interval, age time.Duration) time.Duration {
	remaining := interval
	if age > 0 {
		remaining = max(0, interval-age)
	}
	return remaining + min(time.Second, interval/4)
}

// loop owns the armed timer and the anchored flag for one run, so no lock guards them.
func (t *Timer) loop(r *run) {
	defer close(r.done)

	var (
		timer    ClockTimer
		due      time.Time
		anchored bool
		running  chan struct{} // non-nil while a callback is in flight
		owned    bool          // the callback in flight was started by the timer
	)

	// claimTimer.ts:80-87: disarm, then arm d from now.
	arm := func(d time.Duration) {
		if timer != nil {
			timer.Stop()
		}
		due = t.clock.Now().Add(d)
		timer = t.clock.NewTimer(d)
	}
	launch := func(byTimer bool) {
		running, owned = make(chan struct{}), byTimer
		t.inFlight.Store(true)
		go t.call(r.ctx, running)
	}
	// finish handles a callback that has returned.
	finish := func() {
		running = nil
		if owned && !anchored && r.ctx.Err() == nil {
			arm(t.interval) // rule 4, claimTimer.ts:127
		}
		t.inFlight.Store(false)
		if t.returned != nil {
			t.returned()
		}
	}

	arm(t.interval) // rule 1, claimTimer.ts:54
	if t.opts.RunAtStart {
		launch(false)
	}

	for {
		var fired <-chan time.Time
		if timer != nil {
			fired = timer.C()
		}

		select {
		case <-r.ctx.Done():
			if timer != nil {
				timer.Stop() // claimTimer.ts:57-60
			}
			if running != nil {
				<-running
				t.inFlight.Store(false)
			}
			return

		case d := <-r.anchor:
			if r.ctx.Err() != nil {
				continue
			}
			anchored = true // claimTimer.ts:76-77
			arm(d)

		case <-fired:
			timer = nil // claimTimer.ts:114
			if r.ctx.Err() != nil {
				continue
			}
			if remaining := due.Sub(t.clock.Now()); remaining > 0 {
				timer = t.clock.NewTimer(remaining) // rule 5, claimTimer.ts:96-99
				continue
			}
			if running != nil && closed(running) {
				// The callback returned before this timer fired; take the return first, as the
				// single-threaded original would. A re-arm there replaces this attempt.
				finish()
				if timer != nil {
					continue
				}
			}
			anchored = false // claimTimer.ts:115
			if running != nil {
				// Rule 6: the attempt the callers' busy flag turns away, which re-arms like a
				// pass that never anchored (claimTimer.ts:127).
				arm(t.interval)
				continue
			}
			launch(true)

		case <-running:
			finish()
		}
	}
}

// call runs the callback once and reports its error.
func (t *Timer) call(ctx context.Context, done chan struct{}) {
	defer close(done)
	err := t.fn(ctx, t)
	if err == nil || t.opts.OnError == nil {
		return
	}
	if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
		return // the cancellation Stop asked for
	}
	t.opts.OnError(err)
}

func closed(ch chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}
