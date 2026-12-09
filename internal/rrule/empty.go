package rrule

import (
	"sync"
	"sync/atomic"
	"time"
)

// emptiness caches whether a rule's RRULE provably generates nothing (Rule.never).
type emptiness struct {
	once  sync.Once
	known atomic.Bool // set once v holds the answer
	v     bool
}

// never reports whether the RRULE provably generates no occurrence at all, RDATE aside. It proves
// three things, each from the rule alone, and says false when none holds even though the rule may
// still be empty:
//
//   - No day passes the day filters. The Gregorian calendar, weekdays and week numbers included,
//     repeats every 400 years, so one 400-year cycle decides it.
//   - An HOURLY, MINUTELY or SECONDLY rule's candidates never show a local time of day its
//     BYHOUR, BYMINUTE and BYSECOND allow. Its instants step by a fixed number of seconds, so in
//     one offset from UTC their local times of day keep one remainder modulo the greatest common
//     divisor of that step and a day. Every offset the zone uses from DTSTART to the search's
//     horizon is tried.
//   - Every BYSETPOS lies beyond the most candidates a period can hold.
//
// The answer is worked out once, when a search reaches MaxSteps or CheckSends asks, and cached.
// A rule dense in candidates and empty of occurrences, which would otherwise give up with
// ErrSearchLimit, then reads as having none. rrule-temporal and pg-boss have no such check;
// python-dateutil proves the BYHOUR, BYMINUTE and BYSECOND case for a fixed offset.
func (r *Rule) never() bool {
	r.empty.once.Do(func() {
		r.empty.v = r.setPosNever() || r.daysNever() || r.timesNever()
		r.empty.known.Store(true)
	})
	return r.empty.v
}

// knownNever reports never's answer when it has been worked out already, and false otherwise.
func (r *Rule) knownNever() bool {
	return r.empty.known.Load() && r.empty.v
}

// setPosNever reports whether every BYSETPOS value lies beyond the candidates a period can hold:
// the times of a period, times the days a period can have.
func (r *Rule) setPosNever() bool {
	if len(r.e.bySetPos) == 0 {
		return false
	}
	most := int64(len(r.times))
	switch r.e.freq {
	case weekly:
		most *= 7
	case monthly:
		most *= 31
	case yearly:
		most *= 366
	}
	for _, p := range r.e.bySetPos {
		if int64(abs(p)) <= most {
			return false
		}
	}
	return true
}

// gregorianCycle is the number of days in 400 Gregorian years, a whole number of weeks.
const gregorianCycle = 146097

// daysNever reports whether no day of a 400-year cycle passes the day filters.
func (r *Rule) daysNever() bool {
	if !r.hasMonth && !r.hasMonthDay && !r.hasYearDay && !r.hasWeekNo && !r.hasDay {
		return false
	}
	z0 := daysFromCivil(2000, 1, 1)
	for z := z0; z < z0+gregorianCycle; z++ {
		if r.dayOK(z) {
			return false
		}
	}
	return true
}

// timesNever reports whether an elapsed-time rule's candidates never show a local time of day that
// its BYHOUR, BYMINUTE and BYSECOND allow, in any offset its zone uses.
func (r *Rule) timesNever() bool {
	if !r.elapsed() || (!r.limitHour && !r.limitMin && !r.limitSecond) {
		return false
	}
	offsets, ok := r.offsets()
	if !ok {
		return false
	}
	g := gcd(r.step, secondsPerDay)
	reached := make([]bool, g)
	for _, t := range r.times {
		for _, off := range offsets {
			reached[mod(r.p0+t+off, g)] = true
		}
	}
	for sod := int64(0); sod < secondsPerDay; sod++ {
		if !reached[sod%g] {
			continue
		}
		switch {
		case r.limitHour && !r.hours[sod/3600]:
		case r.limitMin && !r.minutes[sod%3600/60]:
		case r.limitSecond && !r.seconds[sod%60]:
		default:
			return false
		}
	}
	return true
}

// maxZoneChanges bounds the steps offsets takes over the horizon: a few offset changes a year, and
// about 30 hourly steps a year where Go's ZoneBounds does not move forward.
const maxZoneChanges = 64 * 402

// offsets returns every offset from UTC, in seconds, that the rule's zone uses from DTSTART to the
// search horizon. ok is false when the zone changes offset more often than maxZoneChanges allows,
// so the list may be incomplete.
func (r *Rule) offsets() (out []int64, ok bool) {
	end := r.start + horizon
	t := time.Unix(r.start, 0).In(r.loc)
	seen := map[int]bool{}
	for range maxZoneChanges {
		if _, off := t.Zone(); !seen[off] {
			seen[off] = true
			out = append(out, int64(off))
		}
		_, next := t.ZoneBounds()
		if next.IsZero() || next.Unix() > end {
			return out, true
		}
		// Past its last listed transition Go works a zone's changes out from its rule a year at a
		// time, and for about a day around a year's end ZoneBounds returns an end at or before the
		// instant it was given. Such a stretch is walked an hour at a time, each hour's offset
		// recorded; only an offset lasting less than an hour could be missed.
		if !next.After(t) {
			next = t.Add(time.Hour)
		}
		t = next
	}
	return nil, false
}

func gcd(a, b int64) int64 {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}

// mod returns a modulo m in [0, m).
func mod(a, m int64) int64 {
	return a - floorDiv(a, m)*m
}

func abs(n int) int {
	if n < 0 {
		return -n
	}
	return n
}
