package timekeeper

import (
	"fmt"
	"time"
)

// MinEvery is the shortest interval an interval schedule may have (DESIGN D8). Each occurrence is
// one insert and one cursor update; below this a row per tick costs more than it is worth, and
// Leader is the better tool.
const MinEvery = 100 * time.Millisecond

// ValidateEvery checks an interval schedule's interval: at least MinEvery and a whole number of
// milliseconds, so every instance computes the same occurrences from the Unix epoch.
func ValidateEvery(d time.Duration) error {
	if d < MinEvery {
		return fmt.Errorf("%w: interval must be at least %s, got %s", ErrInvalidSchedule, MinEvery, d)
	}
	if d%time.Millisecond != 0 {
		return fmt.Errorf("%w: interval must be a whole number of milliseconds, got %s", ErrInvalidSchedule, d)
	}
	return nil
}

// EveryText is how an interval is stored in schedule.cron: Go duration syntax, for example "250ms"
// or "1m30s".
func EveryText(d time.Duration) string { return d.String() }

// ParseEvery reads an interval as stored by EveryText and validates it.
func ParseEvery(text string) (time.Duration, error) {
	d, err := time.ParseDuration(text)
	if err != nil {
		return 0, fmt.Errorf("%w: interval %q: %w", ErrInvalidSchedule, text, err)
	}
	if err := ValidateEvery(d); err != nil {
		return 0, err
	}
	return d, nil
}

// EveryLatest returns the latest occurrence of an interval schedule at or before t: the largest
// multiple of every, counted from the Unix epoch, that is not after t. every must have passed
// ValidateEvery. The result is in UTC with millisecond precision.
func EveryLatest(t time.Time, every time.Duration) time.Time {
	step := every.Milliseconds()
	ms := floorDiv(t.UnixMilli(), step) * step
	return time.UnixMilli(ms).UTC()
}

// EveryNext returns the earliest occurrence strictly after t.
func EveryNext(t time.Time, every time.Duration) time.Time {
	latest := EveryLatest(t, every)
	return latest.Add(every)
}

// floorDiv is integer division rounding towards negative infinity, so instants before the epoch
// stay on the same grid.
func floorDiv(a, b int64) int64 {
	q := a / b
	if (a%b != 0) && ((a < 0) != (b < 0)) {
		q--
	}
	return q
}
