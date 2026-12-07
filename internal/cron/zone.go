package cron

import (
	"errors"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	// Embedded IANA data, used when the host has no zoneinfo database.
	_ "time/tzdata"
)

// ErrUnknownTimeZone is wrapped by the error LoadLocation and New return for a zone they cannot
// use. The message reads `Unknown or unsupported time zone: "<name>"`, as pg-boss words it.
var ErrUnknownTimeZone = errors.New("Unknown or unsupported time zone")

var (
	// Luxon's fixed-offset spelling, read before IANA names: UTC+3, utc-05:30.
	utcOffsetZone = regexp.MustCompile(`(?i)^utc([+-])(\d{1,2})(?::(\d{2}))?$`)
	// ECMA-402 offset time zones, which Intl (and so Luxon) accepts: +05:30, -0800, +09.
	isoOffsetZone = regexp.MustCompile(`^([+-])(\d{2})(?::?(\d{2}))?$`)
)

// LoadLocation resolves a schedule's time zone the way pg-boss's cron evaluation does:
//
//   - "" means UTC, as a null or empty `schedule.timezone` does in pg-boss.
//   - "utc" and "gmt" in any case are UTC.
//   - Fixed offsets "UTC+3", "UTC-05:30" (any case) and "+05:30", "-0800", "+09" are fixed zones.
//   - Anything else is an IANA name, loaded with time.LoadLocation. The package imports
//     time/tzdata, so every IANA zone resolves even on a host without a zoneinfo database (Go still
//     prefers the host's database when there is one). IANA names are case-sensitive here.
//   - "Local", "local", "system" and "default" are rejected: they name the host's zone, which would
//     make the result depend on which instance evaluated the schedule.
//
// The error for an unusable zone wraps ErrUnknownTimeZone.
func LoadLocation(name string) (*time.Location, error) {
	unknown := fmt.Errorf("%w: %q", ErrUnknownTimeZone, name)

	if name == "" {
		return time.UTC, nil
	}

	switch strings.ToLower(name) {
	case "utc", "gmt":
		return time.UTC, nil
	case "local", "system", "default":
		return nil, unknown
	}

	if m := utcOffsetZone.FindStringSubmatch(name); m != nil {
		return fixedZone(name, m[1], m[2], m[3], unknown)
	}
	if m := isoOffsetZone.FindStringSubmatch(name); m != nil {
		return fixedZone(name, m[1], m[2], m[3], unknown)
	}

	loc, err := time.LoadLocation(name)
	if err != nil || loc == time.Local {
		return nil, unknown
	}
	return loc, nil
}

func fixedZone(name, sign, hours, minutes string, unknown error) (*time.Location, error) {
	h, _ := strconv.Atoi(hours)
	m := 0
	if minutes != "" {
		m, _ = strconv.Atoi(minutes)
	}
	if h > 23 || m > 59 {
		return nil, unknown
	}
	offset := h*3600 + m*60
	if sign == "-" {
		offset = -offset
	}
	return time.FixedZone(name, offset), nil
}

// A period is a span of instants [start, end) over which a zone's UTC offset is constant. Unix
// seconds; start is math.MinInt64 and end math.MaxInt64 when the zone has no change in that
// direction.
type period struct {
	off, start, end int64
}

// Bounds come from time.Time.ZoneBounds where it answers sensibly. It may split a span of constant
// offset at extra instants (abbreviation changes), which is harmless: the searches only need every
// real offset change to be a bound, and treat equal offsets on both sides of a bound as one span.
// Past a zone's last listed transition, where Go computes zones from the TZ rule string, Go (seen
// with 1.27) answers with an end at or before t itself from 2040 on. Then the bounds come from the
// offset changes of t's UTC year instead (yearChanges), with the year's ends as bounds when no
// change is nearer.
func periodAt(loc *time.Location, t int64) period {
	tm := time.Unix(t, 0).In(loc)
	_, o := tm.Zone()
	s, e := tm.ZoneBounds()
	p := period{off: int64(o), start: math.MinInt64, end: math.MaxInt64}
	if !s.IsZero() {
		p.start = s.Unix()
	}
	if !e.IsZero() {
		p.end = e.Unix()
	}
	if p.start <= t && t < p.end {
		return p
	}

	y0, y1 := utcYearBounds(t)
	p.start, p.end = y0, y1
	for _, c := range yearChanges(loc, y0, y1) {
		if c <= t {
			p.start = c
		} else {
			p.end = c
			break
		}
	}
	return p
}

func offsetAt(loc *time.Location, t int64) int64 {
	_, off := time.Unix(t, 0).In(loc).Zone()
	return int64(off)
}

// utcYearBounds returns [start, end) of the UTC calendar year holding t.
func utcYearBounds(t int64) (int64, int64) {
	y, _, _ := civilFromDays(floorDiv(t, secondsPerDay))
	return daysFromCivil(y, 1, 1) * secondsPerDay, daysFromCivil(y+1, 1, 1) * secondsPerDay
}

type yearKey struct {
	zone  string
	start int64
}

var (
	yearCacheMu sync.Mutex
	yearCache   = map[yearKey][]int64{}
)

// yearChanges returns, ascending, every instant c in [y0, y1) at which loc's offset differs from
// the offset a second earlier. It probes a day apart and bisects each day whose ends differ, which
// finds every change as long as no zone changes its offset twice within a day (none does). Results
// are cached per zone name and year; the cache is dropped whole when it grows past a bound.
func yearChanges(loc *time.Location, y0, y1 int64) []int64 {
	key := yearKey{loc.String(), y0}
	yearCacheMu.Lock()
	cached, ok := yearCache[key]
	yearCacheMu.Unlock()
	if ok {
		return cached
	}

	var changes []int64
	prev, prevOff := y0-1, offsetAt(loc, y0-1)
	for probe := y0; prev < y1-1; probe = min(probe+secondsPerDay, y1-1) {
		off := offsetAt(loc, probe)
		if off != prevOff {
			lo, hi := prev, probe // offset(lo) == prevOff, offset(hi) != prevOff
			for hi-lo > 1 {
				mid := lo + (hi-lo)/2
				if offsetAt(loc, mid) == prevOff {
					lo = mid
				} else {
					hi = mid
				}
			}
			changes = append(changes, hi)
		}
		prev, prevOff = probe, off
	}

	yearCacheMu.Lock()
	if len(yearCache) >= 4096 {
		yearCache = map[yearKey][]int64{}
	}
	yearCache[key] = changes
	yearCacheMu.Unlock()
	return changes
}

// repeatReach is how far back from a period the change that repeats local times can sit. No zone
// goes back by more than two hours (pg-boss REPEAT_REACH_MS).
const repeatReach = 3 * 3600

// repeatedSpan returns the second copy of the local times the clocks went back over, when it
// overlaps period p: [start, end) shows the same local times as [start-shift, start), where shift
// is the drop in offset. It walks back over zone changes that keep the offset (abbreviation-only
// changes) to find the change that lowered it.
func repeatedSpan(loc *time.Location, p period) (start, end int64, ok bool) {
	q := p
	for q.start != math.MinInt64 && p.start-q.start <= repeatReach {
		prev := periodAt(loc, q.start-1)
		switch {
		case prev.off > q.off:
			end := q.start + (prev.off - q.off)
			return q.start, end, end > p.start
		case prev.off < q.off:
			return 0, 0, false
		}
		q = prev
	}
	return 0, 0, false
}

// Civil time: a local wall-clock time encoded as the Unix seconds it would be in UTC.

const secondsPerDay = 86400

func floorDiv(a, b int64) int64 {
	q := a / b
	if a%b != 0 && (a < 0) != (b < 0) {
		q--
	}
	return q
}

// daysFromCivil returns days since 1970-01-01 for a proleptic Gregorian date (H. Hinnant).
func daysFromCivil(y int64, m, d int) int64 {
	if m <= 2 {
		y--
	}
	era := floorDiv(y, 400)
	yoe := y - era*400
	mp := int64((m + 9) % 12)
	doy := (153*mp+2)/5 + int64(d) - 1
	doe := yoe*365 + yoe/4 - yoe/100 + doy
	return era*146097 + doe - 719468
}

// civilFromDays is the inverse of daysFromCivil.
func civilFromDays(z int64) (y int64, m, d int) {
	z += 719468
	era := floorDiv(z, 146097)
	doe := z - era*146097
	yoe := (doe - doe/1460 + doe/36524 - doe/146096) / 365
	y = yoe + era*400
	doy := doe - (365*yoe + yoe/4 - yoe/100)
	mp := (5*doy + 2) / 153
	d = int(doy - (153*mp+2)/5 + 1)
	if mp < 10 {
		m = int(mp + 3)
	} else {
		m = int(mp - 9)
	}
	if m <= 2 {
		y++
	}
	return y, m, d
}

// weekdayOfDays returns the weekday (Sunday = 0) of a day count from daysFromCivil.
func weekdayOfDays(z int64) int {
	// 1970-01-01 was a Thursday.
	return int(((z+4)%7 + 7) % 7)
}

func isLeap(y int64) bool {
	return y%4 == 0 && (y%100 != 0 || y%400 == 0)
}

func daysIn(y int64, m int) int {
	if m == 2 && isLeap(y) {
		return 29
	}
	if m == 2 {
		return 28
	}
	return maxDaysInMonth[m]
}
