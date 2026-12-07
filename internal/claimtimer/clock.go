package claimtimer

import "time"

// Clock is the time source a Timer reads and arms its waits on. It is the Go form of pg-boss's
// Clock (types.ts:532), cut down to what the claim timer uses. Tests substitute
// clocktest.Clock.
type Clock interface {
	// Now returns the current time.
	Now() time.Time
	// NewTimer returns a one-shot timer that sends on its channel once d has passed.
	NewTimer(d time.Duration) ClockTimer
}

// ClockTimer is a one-shot timer created by a Clock.
type ClockTimer interface {
	// C returns the channel the timer sends on when it fires. It fires at most once.
	C() <-chan time.Time
	// Stop prevents the timer from firing. It reports whether the timer was still pending.
	Stop() bool
}

// System returns the Clock backed by the time package.
func System() Clock { return systemClock{} }

type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now() }

func (systemClock) NewTimer(d time.Duration) ClockTimer { return systemTimer{time.NewTimer(d)} }

type systemTimer struct{ t *time.Timer }

func (s systemTimer) C() <-chan time.Time { return s.t.C }

func (s systemTimer) Stop() bool { return s.t.Stop() }
