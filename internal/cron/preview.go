package cron

import (
	"fmt"
	"math"
	"math/bits"
	"time"
)

// Preview bounds, as pg-boss's previewSchedule has them.
const (
	PreviewDefaultCount = 5
	PreviewMaxCount     = 1000
)

// Preview returns up to count occurrences strictly after from, oldest first, as pg-boss's
// previewSchedule lists them for a cron expression. count must be from 1 to PreviewMaxCount. The
// list is shorter only when an expression has no further occurrence within about 400 years.
//
// previewSchedule walks cron-parser's next(), which steps through local wall time and differs from
// what the pass sends (Matches, Next) on the nights the clocks change. Preview reproduces that walk:
//
//   - Clocks going back by exactly one hour, with the repeated local times starting on a whole hour
//     (01:00-01:59 in New York): an expression whose hour field does not name all 24 hours lists
//     only the first copy, whatever KeepsRepeatedHour says. `*/30 0-3 * * *` lists 05:30Z then
//     07:00Z on 2026-11-01 in New York, while the pass also sends 06:00Z and 06:30Z. An expression
//     naming all 24 hours lists both copies.
//   - Any other change that repeats local times (Lord Howe's half hour, Troll's two hours): both
//     copies are listed, for every expression.
//   - Clocks going forward by exactly one hour onto a whole hour H (H >= 2, so the skipped hour
//     H-1 is after midnight): an expression whose hour field does not name all 24 hours, names
//     H-1 and does not name H, lists each skipped H-1:mm:ss at H:mm:ss. `30 2 * * *` lists 03:30
//     EDT on 2026-03-08 in New York, where the pass sends nothing.
//   - Any other skipped local time is not listed.
//
// Both DST rules apply only when from is before the change, since cron-parser notices a change by
// stepping across it. These rules are this package's reading of cron-parser's walk (its source is
// not vendored): the two New York cases above are pinned by pg-boss's tests, the rest is inferred.
// Away from those changes Preview and repeated Next agree.
func (s *Schedule) Preview(from time.Time, count int) ([]time.Time, error) {
	if count < 1 || count > PreviewMaxCount {
		return nil, fmt.Errorf("count must be an integer between 1 and %d", PreviewMaxCount)
	}
	next := s.Walk(from)
	out := make([]time.Time, 0, count)
	for len(out) < count {
		t, ok := next()
		if !ok {
			break
		}
		out = append(out, t)
	}
	return out, nil
}

// Walk returns the walk Preview lists, one occurrence per call, strictly after from and oldest
// first, as pg-boss's previewSchedule takes them from one cron-parser interval. The bool is false
// once no occurrence is left within about 400 years, and on every call after that. The DST rules
// of Preview are judged against from, the start of the walk, so on the night the clocks change a
// page that starts at the last occurrence of the page before can differ from one longer walk, as
// it can in pg-boss.
func (s *Schedule) Walk(from time.Time) func() (time.Time, bool) {
	walkStart := from.Unix()
	x := walkStart + 1
	done := false
	return func() (time.Time, bool) {
		if done {
			return time.Time{}, false
		}
		u, ok := s.previewNext(x, x+searchHorizon, walkStart)
		if !ok {
			done = true
			return time.Time{}, false
		}
		x = u + 1
		return time.Unix(u, 0).UTC(), true
	}
}

// previewNext returns the earliest instant in [x, limit) that the cron-parser walk begun at
// walkStart lists.
func (s *Schedule) previewNext(x, limit, walkStart int64) (int64, bool) {
	e := s.expr
	restricted := bits.OnesCount64(e.hour) != 24

	for x < limit {
		p := periodAt(s.loc, x)
		hi := min(p.end, limit)
		lo := x

		if restricted {
			if start, end, ok := repeatedSpan(s.loc, p); ok && lo < end && walkStart < start &&
				end-start == 3600 && (start+p.off)%3600 == 0 {
				lo = end
			}
		}

		best, found := int64(0), false
		if lo < hi {
			if c, ok := e.nextCivil(lo+p.off, hi+p.off, e.hour); ok {
				best, found = c-p.off, true
			}
		}

		if restricted && p.start != math.MinInt64 && walkStart < p.start {
			if c, ok := s.shiftedAfterGap(p, max(x, p.start), hi); ok && (!found || c < best) {
				best, found = c, true
			}
		}

		if found {
			return best, true
		}
		x = hi
	}
	return 0, false
}

// shiftedAfterGap returns the earliest instant in [from, to) at which cron-parser lists a local time
// skipped by the one-hour forward change that starts period p, or false.
func (s *Schedule) shiftedAfterGap(p period, from, to int64) (int64, bool) {
	prev := periodAt(s.loc, p.start-1)
	if p.off-prev.off != 3600 {
		return 0, false
	}
	landing := p.start + p.off
	if landing%3600 != 0 {
		return 0, false
	}
	h := int((landing - floorDiv(landing, secondsPerDay)*secondsPerDay) / 3600)
	e := s.expr
	if h < 2 || e.hour&(1<<(h-1)) == 0 || e.hour&(1<<h) != 0 {
		return 0, false
	}
	from = max(from, p.start)
	to = min(to, p.start+3600)
	if from >= to {
		return 0, false
	}
	c, ok := e.nextCivil(from+p.off, to+p.off, 1<<h)
	if !ok {
		return 0, false
	}
	return c - p.off, true
}
