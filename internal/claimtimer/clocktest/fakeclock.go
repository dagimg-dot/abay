// Package clocktest provides a hand-driven claimtimer.Clock for tests.
package clocktest

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/dagimg-dot/abay/internal/claimtimer"
)

// Arm records one timer created on a Clock: when it was created and when it was due.
type Arm struct {
	At, Due time.Time
}

// Wait returns how far out the timer was armed.
func (a Arm) Wait() time.Duration { return a.Due.Sub(a.At) }

// Clock is a claimtimer.Clock whose time moves only through Advance, and whose timers fire only
// from Advance. It records every timer created on it. It is safe for concurrent use.
//
// Advance fires the timers that are pending when it runs. It does not wait for the goroutines
// those timers wake. A test synchronizes with them through WaitArmed or BlockUntil before it
// advances again.
type Clock struct {
	mu      sync.Mutex
	now     time.Time
	seq     int
	pending []*timer // sorted by due, then by creation order
	armed   []Arm
	changed chan struct{} // closed and replaced on every change
}

var _ claimtimer.Clock = (*Clock)(nil)

// New returns a Clock that reads start until it is advanced.
func New(start time.Time) *Clock {
	return &Clock{now: start, changed: make(chan struct{})}
}

// Now returns the clock's current time.
func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// NewTimer returns a timer due d from now. A d of zero or less is due now and fires on the next
// Advance, Advance(0) included.
func (c *Clock) NewTimer(d time.Duration) claimtimer.ClockTimer {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &timer{c: c, due: c.now.Add(max(d, 0)), seq: c.seq, ch: make(chan time.Time, 1)}
	c.seq++
	c.armed = append(c.armed, Arm{At: c.now, Due: t.due})
	i, _ := slices.BinarySearchFunc(c.pending, t, compare)
	c.pending = slices.Insert(c.pending, i, t)
	c.notify()
	return t
}

// Advance moves time forward by d, firing each pending timer that comes due on the way, in order,
// with the clock set to that timer's due time when it fires.
func (c *Clock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	target := c.now.Add(d)
	for len(c.pending) > 0 && !c.pending[0].due.After(target) {
		t := c.pending[0]
		c.pending = c.pending[1:]
		if t.due.After(c.now) {
			c.now = t.due
		}
		t.ch <- c.now // buffered, and a timer fires once
	}
	if target.After(c.now) {
		c.now = target
	}
	c.notify()
}

// Pending returns the due times of the timers that have not fired or been stopped, earliest
// first.
func (c *Clock) Pending() []time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]time.Time, len(c.pending))
	for i, t := range c.pending {
		out[i] = t.due
	}
	return out
}

// Armed returns every timer created so far, in creation order.
func (c *Clock) Armed() []Arm {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.armed)
}

// BlockUntil waits until at least n timers are pending, or ctx is done.
func (c *Clock) BlockUntil(ctx context.Context, n int) error {
	return c.wait(ctx, func() bool { return len(c.pending) >= n })
}

// WaitArmed waits until at least n timers have been created in total, or ctx is done. It returns
// the records of all of them.
func (c *Clock) WaitArmed(ctx context.Context, n int) ([]Arm, error) {
	err := c.wait(ctx, func() bool { return len(c.armed) >= n })
	return c.Armed(), err
}

func (c *Clock) wait(ctx context.Context, ok func() bool) error {
	for {
		c.mu.Lock()
		if ok() {
			c.mu.Unlock()
			return nil
		}
		ch := c.changed
		c.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// notify wakes every waiter. The caller holds c.mu.
func (c *Clock) notify() {
	close(c.changed)
	c.changed = make(chan struct{})
}

type timer struct {
	c   *Clock
	due time.Time
	seq int
	ch  chan time.Time
}

func compare(a, b *timer) int {
	if c := a.due.Compare(b.due); c != 0 {
		return c
	}
	return a.seq - b.seq
}

func (t *timer) C() <-chan time.Time { return t.ch }

func (t *timer) Stop() bool {
	c := t.c
	c.mu.Lock()
	defer c.mu.Unlock()
	i := slices.Index(c.pending, t)
	if i < 0 {
		return false
	}
	c.pending = slices.Delete(c.pending, i, i+1)
	c.notify()
	return true
}
