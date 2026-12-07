package cron

import (
	"math"
	"math/bits"
	"time"
)

// Schedule is an Expression bound to a time zone. It is immutable and safe for concurrent use.
//
// All methods work on whole seconds. An occurrence is always a whole-second instant; an argument's
// sub-second part only matters for which side of a bound a whole second falls on. Returned
// times are in UTC (time.Time values with Location UTC); use In to show them elsewhere.
type Schedule struct {
	expr *Expression
	loc  *time.Location
}

// New parses expr and resolves tz with LoadLocation. The expression is checked first, as pg-boss
// checks it, so an expression that is wrong reports as such even when the zone is wrong too.
func New(expr, tz string) (*Schedule, error) {
	e, err := Parse(expr)
	if err != nil {
		return nil, err
	}
	loc, err := LoadLocation(tz)
	if err != nil {
		return nil, err
	}
	return &Schedule{expr: e, loc: loc}, nil
}

// NewIn binds an already parsed expression to a location. A nil loc means UTC.
func NewIn(e *Expression, loc *time.Location) *Schedule {
	if loc == nil {
		loc = time.UTC
	}
	return &Schedule{expr: e, loc: loc}
}

// Expression returns the parsed expression.
func (s *Schedule) Expression() *Expression { return s.expr }

// Location returns the zone the expression is evaluated in.
func (s *Schedule) Location() *time.Location { return s.loc }

// searchHorizon bounds every search: a little over 400 years. The Gregorian calendar repeats every
// 400 years (146097 days, a whole number of weeks), so an expression with no occurrence in that
// span has none at all.
const searchHorizon = 401 * 366 * secondsPerDay

// Matches reports whether the schedule fires at instant t (its sub-second part is ignored). This is
// pg-boss's cronMatches:
//
//   - t matches when its local wall time in the schedule's zone matches every field. A local time
//     the clocks skipped never matches, because no instant shows it: `30 2 * * *` sends nothing in
//     America/New_York on the night the clocks spring forward.
//   - An instant in the second copy of a local time the clocks went back over matches only when the
//     expression keeps the repeated hour (see Expression.KeepsRepeatedHour) and its local time
//     matches. The first copy is judged as any other instant. So `30 1 * * *` fires once on the
//     night New York goes back, `30 * * * *` fires at both 01:30s, and `*/5 0-3 * * *` keeps
//     running through both copies.
func (s *Schedule) Matches(t time.Time) bool {
	u := t.Unix()
	p := periodAt(s.loc, u)
	if !s.expr.matchesCivil(u+p.off, s.expr.hour) {
		return false
	}
	if _, end, ok := repeatedSpan(s.loc, p); ok && u < end {
		return s.expr.KeepsRepeatedHour()
	}
	return true
}

// Next returns the earliest occurrence strictly after t, by the rules of Matches. The bool is false
// when there is none within about 400 years.
//
// This is the per-instant answer, which is what the cron pass sends. pg-boss's previewSchedule
// lists cron-parser's walk instead, which differs around DST changes; see Preview.
func (s *Schedule) Next(t time.Time) (time.Time, bool) {
	from := t.Unix() + 1
	return s.unix(s.nextFrom(from, from+searchHorizon))
}

// Prev returns the latest occurrence at or before t, by the rules of Matches. The bool is false
// when there is none within about 400 years.
func (s *Schedule) Prev(t time.Time) (time.Time, bool) {
	at := t.Unix()
	return s.unix(s.prevFrom(at, at-searchHorizon))
}

// Latest returns the latest occurrence in (after, upTo], by the rules of Matches. This is pg-boss's
// latestOccurrenceBefore for a cron expression, which a missed-run catch-up reads. Its cost
// follows the distance from upTo back to the occurrence, not the width of the range.
func (s *Schedule) Latest(after, upTo time.Time) (time.Time, bool) {
	return s.unix(s.prevFrom(upTo.Unix(), after.Unix()+1))
}

// Between returns every occurrence in (after, upTo], oldest first, by the rules of Matches. This is
// pg-boss's cronOccurrencesBetween. The result holds one entry per occurrence, so keep the range
// short for dense expressions: the pass only asks for the 60-second due window.
func (s *Schedule) Between(after, upTo time.Time) []time.Time {
	var out []time.Time
	limit := upTo.Unix() + 1
	for x := after.Unix() + 1; x < limit; {
		u, ok := s.nextFrom(x, limit)
		if !ok {
			break
		}
		out = append(out, time.Unix(u, 0).UTC())
		x = u + 1
	}
	return out
}

// Due returns the occurrence a minute-precision pass at database time now finds due: the latest
// occurrence in (now - OccurrenceWindow, now]. At most one, as pg-boss's readOccurrences reads a
// cron expression. An occurrence exactly at now is due; one exactly at now - 60s is not.
func (s *Schedule) Due(now time.Time) (time.Time, bool) {
	return s.Latest(now.Add(-OccurrenceWindow), now)
}

// FirstInMinute returns the first occurrence, by the rules of Matches, in the UTC minute that
// contains t: [minute, minute+60s). pg-boss files a minute-precision job as the first occurrence of
// its minute, so a later occurrence of a minute already sent compares at or before the cursor and
// sends nothing more.
func (s *Schedule) FirstInMinute(t time.Time) (time.Time, bool) {
	m := floorDiv(t.Unix(), 60) * 60
	return s.unix(s.nextFrom(m, m+60))
}

func (s *Schedule) unix(u int64, ok bool) (time.Time, bool) {
	if !ok {
		return time.Time{}, false
	}
	return time.Unix(u, 0).UTC(), true
}

// nextFrom returns the earliest matching instant in [x, limit).
func (s *Schedule) nextFrom(x, limit int64) (int64, bool) {
	keeps := s.expr.KeepsRepeatedHour()
	for x < limit {
		p := periodAt(s.loc, x)
		hi := min(p.end, limit)
		lo := x
		if !keeps {
			if _, end, ok := repeatedSpan(s.loc, p); ok && lo < end {
				lo = end
			}
		}
		if lo < hi {
			if c, ok := s.expr.nextCivil(lo+p.off, hi+p.off, s.expr.hour); ok {
				return c - p.off, true
			}
		}
		x = hi
	}
	return 0, false
}

// prevFrom returns the latest matching instant in [lower, x].
func (s *Schedule) prevFrom(x, lower int64) (int64, bool) {
	keeps := s.expr.KeepsRepeatedHour()
	for x >= lower {
		p := periodAt(s.loc, x)
		lo := max(p.start, lower)
		if !keeps {
			if _, end, ok := repeatedSpan(s.loc, p); ok && lo < end {
				lo = end
			}
		}
		if lo <= x {
			if c, ok := s.expr.prevCivil(x+p.off, lo+p.off, s.expr.hour); ok {
				return c - p.off, true
			}
		}
		if p.start == math.MinInt64 {
			break
		}
		x = p.start - 1
	}
	return 0, false
}

// matchesCivil reports whether a civil time matches every field, with hours in place of the hour
// field.
func (e *Expression) matchesCivil(c int64, hours uint64) bool {
	days := floorDiv(c, secondsPerDay)
	sod := c - days*secondsPerDay
	y, m, d := civilFromDays(days)
	return e.month&(1<<m) != 0 &&
		hours&(1<<(sod/3600)) != 0 &&
		e.minute&(1<<(sod/60%60)) != 0 &&
		e.second&(1<<(sod%60)) != 0 &&
		e.dayMatches(y, m, d, days)
}

// nextCivil returns the earliest civil time in [c, end) matching every field, with hours in place
// of the hour field.
func (e *Expression) nextCivil(c, end int64, hours uint64) (int64, bool) {
	for c < end {
		days := floorDiv(c, secondsPerDay)
		sod := c - days*secondsPerDay
		y, m, d := civilFromDays(days)
		dayStart := days * secondsPerDay

		if e.month&(1<<m) == 0 {
			if m == 12 {
				c = daysFromCivil(y+1, 1, 1) * secondsPerDay
			} else {
				c = daysFromCivil(y, m+1, 1) * secondsPerDay
			}
			continue
		}
		if !e.dayMatches(y, m, d, days) {
			c = dayStart + secondsPerDay
			continue
		}
		h, mi, sec := int(sod/3600), int(sod/60%60), int(sod%60)
		if hours&(1<<h) == 0 {
			if nh := nextBit(hours, h+1); nh < 0 {
				c = dayStart + secondsPerDay
			} else {
				c = dayStart + int64(nh)*3600
			}
			continue
		}
		if e.minute&(1<<mi) == 0 {
			if nm := nextBit(e.minute, mi+1); nm < 0 {
				c = dayStart + int64(h+1)*3600
			} else {
				c = dayStart + int64(h)*3600 + int64(nm)*60
			}
			continue
		}
		if e.second&(1<<sec) == 0 {
			if ns := nextBit(e.second, sec+1); ns < 0 {
				c += int64(60 - sec)
			} else {
				c += int64(ns - sec)
			}
			continue
		}
		return c, true
	}
	return 0, false
}

// prevCivil returns the latest civil time in [start, c] matching every field, with hours in place
// of the hour field.
func (e *Expression) prevCivil(c, start int64, hours uint64) (int64, bool) {
	for c >= start {
		days := floorDiv(c, secondsPerDay)
		sod := c - days*secondsPerDay
		y, m, d := civilFromDays(days)
		dayStart := days * secondsPerDay

		if e.month&(1<<m) == 0 {
			c = daysFromCivil(y, m, 1)*secondsPerDay - 1
			continue
		}
		if !e.dayMatches(y, m, d, days) {
			c = dayStart - 1
			continue
		}
		h, mi, sec := int(sod/3600), int(sod/60%60), int(sod%60)
		if hours&(1<<h) == 0 {
			if ph := prevBit(hours, h-1); ph < 0 {
				c = dayStart - 1
			} else {
				c = dayStart + int64(ph)*3600 + 3599
			}
			continue
		}
		if e.minute&(1<<mi) == 0 {
			if pm := prevBit(e.minute, mi-1); pm < 0 {
				c = dayStart + int64(h)*3600 - 1
			} else {
				c = dayStart + int64(h)*3600 + int64(pm)*60 + 59
			}
			continue
		}
		if e.second&(1<<sec) == 0 {
			if ps := prevBit(e.second, sec-1); ps < 0 {
				c -= int64(sec + 1)
			} else {
				c -= int64(sec - ps)
			}
			continue
		}
		return c, true
	}
	return 0, false
}

// dayMatches applies the day-of-month and day-of-week fields to a date. days is the date's day count
// from daysFromCivil.
func (e *Expression) dayMatches(y int64, m, d int, days int64) bool {
	if e.domAny && e.dowAny {
		return true
	}
	wd := weekdayOfDays(days)
	if e.domAny {
		return e.dowMatches(y, m, d, wd)
	}
	if e.dowAny {
		return e.domMatches(y, m, d, wd)
	}
	return e.domMatches(y, m, d, wd) || e.dowMatches(y, m, d, wd)
}

func (e *Expression) domMatches(y int64, m, d, wd int) bool {
	if e.dom&(1<<d) != 0 {
		return true
	}
	if !e.domLast && !e.domLastWeekday && e.domNearest == 0 {
		return false
	}
	last := daysIn(y, m)
	if e.domLast && d == last {
		return true
	}
	if wd == 0 || wd == 6 {
		// L W and nW only ever land on Monday to Friday.
		return false
	}
	if e.domLastWeekday && d == nearestWeekday(last, last, wd+(last-d)) {
		return true
	}
	for n := e.domNearest; n != 0; n &= n - 1 {
		day := bits.TrailingZeros64(n)
		if day <= last && d == nearestWeekday(day, last, wd+(day-d)) {
			return true
		}
	}
	return false
}

// nearestWeekday returns the Monday-to-Friday day nearest day n of a month with last days, without
// leaving the month. wdOfN is n's weekday, in any representative modulo 7.
func nearestWeekday(n, last, wdOfN int) int {
	switch ((wdOfN % 7) + 7) % 7 {
	case 6: // Saturday: the Friday before, or the Monday after when n is the 1st.
		if n == 1 {
			return n + 2
		}
		return n - 1
	case 0: // Sunday: the Monday after, or the Friday before when n is the last day.
		if n == last {
			return n - 2
		}
		return n + 1
	}
	return n
}

func (e *Expression) dowMatches(y int64, m, d, wd int) bool {
	if e.dow&(1<<wd) != 0 {
		return true
	}
	if e.dowNth[wd]&(1<<((d-1)/7+1)) != 0 {
		return true
	}
	return e.dowLast&(1<<wd) != 0 && d+7 > daysIn(y, m)
}

// nextBit returns the lowest set bit of mask at or above from, or -1.
func nextBit(mask uint64, from int) int {
	if from > 63 {
		return -1
	}
	if from > 0 {
		mask &^= 1<<from - 1
	}
	if mask == 0 {
		return -1
	}
	return bits.TrailingZeros64(mask)
}

// prevBit returns the highest set bit of mask at or below from, or -1.
func prevBit(mask uint64, from int) int {
	if from < 0 {
		return -1
	}
	if from < 63 {
		mask &= 1<<(from+1) - 1
	}
	if mask == 0 {
		return -1
	}
	return 63 - bits.LeadingZeros64(mask)
}
