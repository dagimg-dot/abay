package timekeeper

import (
	"fmt"
	"strings"
	"time"

	"github.com/dagimg-dot/abay/internal/cron"
	"github.com/dagimg-dot/abay/internal/rrule"
)

// Preview bounds, pg-boss PREVIEW_DEFAULT_COUNT, PREVIEW_MAX_COUNT and PREVIEW_TIME_BUDGET_MS
// (timekeeper.ts:37-52).
const (
	// PreviewDefaultCount is how many occurrences a preview lists when the caller names no count.
	PreviewDefaultCount = cron.PreviewDefaultCount
	// PreviewMaxCount is the most occurrences one preview lists. A caller who wants more pages by
	// passing the last occurrence back as the reference point.
	PreviewMaxCount = cron.PreviewMaxCount
	// PreviewBudget bounds the time one preview walks. Occurrences of a sparse expression cost
	// more to find than those of a dense one, so the count alone does not bound the work.
	PreviewBudget = time.Second
)

// Preview lists up to count occurrences of expr strictly after from, oldest first: pg-boss
// previewSchedule (timekeeper.ts:1700-1740) once its defaults are applied. expr is a cron
// expression or an RRULE, told apart by rrule.IsRule as Store tells them apart, and it and tz are
// validated as Store validates them, the expression first, so anything Preview lists can also be
// stored. tz "" is UTC. The error of an expression or zone Store would refuse, and of a count
// outside 1 to PreviewMaxCount, wraps ErrInvalidSchedule.
//
// A cron expression is walked as cron-parser walks it (cron.Schedule.Walk), which differs from what
// the pass sends on the nights the clocks change. A rule is walked with rrule.Rule.Next from the
// occurrence before, as pg-boss's rruleWalker does. A finite rule that runs out answers with fewer
// than count, and a spent one with none: Preview does not ask for an occurrence after the
// database's clock, as Store does.
//
// now is the clock of the time budget. A walk still short of count once now passes PreviewBudget
// returns an error rather than a partial list, as pg-boss's does.
func Preview(expr, tz string, from time.Time, count int, now func() time.Time) ([]time.Time, error) {
	// The expression before the count, so an out-of-range count cannot mask an expression that could
	// never be stored (timekeeper.ts:1713-1718).
	next, err := walker(expr, tz, from)
	if err != nil {
		return nil, err
	}
	if count < 1 || count > PreviewMaxCount {
		return nil, invalid("count must be an integer between 1 and %d", PreviewMaxCount)
	}
	deadline := now().Add(PreviewBudget)
	out := make([]time.Time, 0, min(count, 64))
	for len(out) < count {
		t, ok, err := next()
		if err != nil {
			return nil, fmt.Errorf("timekeeper: preview %q: %w", expr, err)
		}
		if !ok {
			break
		}
		out = append(out, t)
		if len(out) < count && now().After(deadline) {
			return nil, fmt.Errorf("gave up after %s with %d of %d occurrences of %q; ask for fewer and page with From", PreviewBudget, len(out), count, expr)
		}
	}
	return out, nil
}

// walker is pg-boss occurrenceWalker (timekeeper.ts:1669-1681): the validated walk of expr's
// occurrences after from.
func walker(expr, tz string, from time.Time) (func() (time.Time, bool, error), error) {
	if strings.TrimSpace(expr) == "" {
		return nil, fmt.Errorf("%w: %w", ErrInvalidSchedule, cron.ErrEmptyExpression)
	}
	if rrule.IsRule(expr) {
		if err := rrule.Validate(expr, tz); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalidSchedule, err)
		}
		r, err := rrule.New(expr, tz)
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrInvalidSchedule, err)
		}
		// rrule.ts rruleWalker: the rule is built once, and each call asks for the occurrence
		// after the last one handed back.
		after, done := from, false
		return func() (time.Time, bool, error) {
			if done {
				return time.Time{}, false, nil
			}
			t, ok, err := r.Next(after)
			if err != nil || !ok {
				done = true
				return time.Time{}, false, err
			}
			after = t
			return t, true, nil
		}, nil
	}
	s, err := cron.New(expr, tz)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidSchedule, err)
	}
	walk := s.Walk(from)
	return func() (time.Time, bool, error) {
		t, ok := walk()
		return t, ok, nil
	}, nil
}

// PreviewEvery lists up to count occurrences of an interval schedule strictly after from, oldest
// first: the multiples of every since the Unix epoch, as the lease holder's ticks send them. every
// must pass ValidateEvery and count must be 1 to PreviewMaxCount; either error wraps
// ErrInvalidSchedule. abay addition: pg-boss has no interval schedules.
func PreviewEvery(every time.Duration, from time.Time, count int) ([]time.Time, error) {
	if err := ValidateEvery(every); err != nil {
		return nil, err
	}
	if count < 1 || count > PreviewMaxCount {
		return nil, invalid("count must be an integer between 1 and %d", PreviewMaxCount)
	}
	out := make([]time.Time, 0, count)
	for t := EveryNext(from, every); len(out) < count; t = t.Add(every) {
		out = append(out, t)
	}
	return out, nil
}

// Now is database time as this timekeeper reads it: its clock plus the skew Start measured, the
// reading the pass evaluates against (pg-boss databaseTime, timekeeper.ts:562-568). The skew is
// zero until Start has measured it.
func (tk *Timekeeper) Now() time.Time { return tk.dbNow() }
