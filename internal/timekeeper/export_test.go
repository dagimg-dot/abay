package timekeeper

import (
	"context"
	"time"

	"github.com/dagimg-dot/abay/internal/plans"
)

var plansGetSchedulesForPass = plans.GetSchedulesForPass

// Quiet reports the work a Timekeeper has in flight: busy passes, ticks and skew checks, the claim
// timer's callback until its loop has taken the return (it skips an attempt due before that), and how
// many timers its running loops hold armed when idle (the claim timer, the skew monitor, the
// per-second tick, one per interval). A test whose fake clock holds exactly that many pending
// timers, with nothing busy, has let every fired timer run to completion.
func (tk *Timekeeper) Quiet() (busy, timers int) {
	r := tk.current()
	tk.mu.Lock()
	defer tk.mu.Unlock()
	busy = tk.busy
	if r != nil {
		timers = 2
		if r.claim.Running() {
			busy++
		}
	}
	if tk.secondLoop {
		timers++
	}
	timers += len(tk.everyLoops)
	return busy, timers
}

// Skew returns the measured clock skew.
func (tk *Timekeeper) Skew() time.Duration {
	tk.mu.Lock()
	defer tk.mu.Unlock()
	return tk.skew
}

// LeaseUntil returns when this instance's lease runs out, on its clock.
func (tk *Timekeeper) LeaseUntil() time.Time {
	tk.mu.Lock()
	defer tk.mu.Unlock()
	return tk.leaseUntil
}

// ForceSecondTick runs the per-second evaluation as a lease holder would, whatever the lease, as a
// stale holder whose tick overlaps the next holder's would.
func (tk *Timekeeper) ForceSecondTick(ctx context.Context) {
	tk.mu.Lock()
	saved := tk.leaseUntil
	tk.leaseUntil = tk.clock.Now().Add(time.Hour)
	tk.mu.Unlock()
	tk.onSecond(ctx)
	tk.mu.Lock()
	tk.leaseUntil = saved
	tk.mu.Unlock()
}

// ForceEveryTick runs one interval tick as a lease holder would, whatever the lease.
func (tk *Timekeeper) ForceEveryTick(ctx context.Context, every time.Duration) {
	tk.mu.Lock()
	saved := tk.leaseUntil
	tk.leaseUntil = tk.clock.Now().Add(time.Hour)
	tk.mu.Unlock()
	tk.onEvery(ctx, every)
	tk.mu.Lock()
	tk.leaseUntil = saved
	tk.mu.Unlock()
}

// ForcePass runs a pass without the claim, as an instance that believes it holds the claim would,
// with lastPass as the claim's prior stamp. It caches the lease's schedules but arms no tick.
func (tk *Timekeeper) ForcePass(ctx context.Context, lastPass time.Time) error {
	tk.enter()
	defer tk.leave()
	rows, err := tk.readRows(ctx, plansGetSchedulesForPass(tk.schema))
	if err != nil {
		return err
	}
	return tk.pass(ctx, lastPass, rows)
}

// CachedSeconds and CachedEvery count the schedules the lease evaluates between passes.
func (tk *Timekeeper) CachedSeconds() int {
	tk.mu.Lock()
	defer tk.mu.Unlock()
	return len(tk.secondCache)
}

// CachedEvery counts the interval schedules the lease evaluates between passes.
func (tk *Timekeeper) CachedEvery() int {
	tk.mu.Lock()
	defer tk.mu.Unlock()
	return len(tk.everyCache)
}

// DebounceStartAfter is plans.DebounceStartAfter, which the timekeeper defers a debounced
// occurrence by.
var DebounceStartAfter = plans.DebounceStartAfter

// LoadLocked reports whether someone holds tk's loadMu.
func LoadLocked(tk *Timekeeper) bool {
	if tk.loadMu.TryLock() {
		tk.loadMu.Unlock()
		return false
	}
	return true
}
