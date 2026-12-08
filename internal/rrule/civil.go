package rrule

import "time"

// Civil time: a local wall-clock time encoded as the Unix seconds it would be in UTC. Instants are
// Unix seconds. The zone of a rule turns one into the other.

const secondsPerDay = 86400

func floorDiv(a, b int64) int64 {
	q := a / b
	if a%b != 0 && (a < 0) != (b < 0) {
		q--
	}
	return q
}

func ceilDiv(a, b int64) int64 { return -floorDiv(-a, b) }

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

// weekday returns the weekday of a day count from daysFromCivil, Monday = 0, as RFC 5545 lists
// them (MO, TU, WE, TH, FR, SA, SU).
func weekday(z int64) int {
	// 1970-01-01 was a Thursday.
	return int(((z+3)%7 + 7) % 7)
}

func isLeap(y int64) bool {
	return y%4 == 0 && (y%100 != 0 || y%400 == 0)
}

var monthDays = [13]int{0, 31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31}

func daysInMonth(y int64, m int) int {
	if m == 2 && isLeap(y) {
		return 29
	}
	return monthDays[m]
}

func daysInYear(y int64) int {
	if isLeap(y) {
		return 366
	}
	return 365
}

// offsetAt returns loc's UTC offset in seconds at instant u.
func offsetAt(loc *time.Location, u int64) int64 {
	if loc == time.UTC {
		return 0
	}
	_, o := time.Unix(u, 0).In(loc).Zone()
	return int64(o)
}

// civilAt returns the local wall time loc shows at instant u.
func civilAt(loc *time.Location, u int64) int64 {
	return u + offsetAt(loc, u)
}

// instants returns the instants at which loc shows the local time c: n is 0 when the clocks skip
// c, 1 normally, and 2 when they show it twice (first is then the earlier). pre is the offset in
// effect before a change near c, which RFC 5545 3.3.5 reads a skipped time with.
//
// It looks for a change within a day either side of c, which covers every UTC offset there is. Two
// changes within two days of each other are not looked for.
func instants(loc *time.Location, c int64) (first, second int64, n int, pre int64) {
	if loc == time.UTC {
		return c, 0, 1, 0
	}
	oa := offsetAt(loc, c-secondsPerDay)
	ob := offsetAt(loc, c+secondsPerDay)
	u1, u2 := c-oa, c-ob
	v1 := offsetAt(loc, u1) == oa
	v2 := oa != ob && offsetAt(loc, u2) == ob
	switch {
	case v1 && v2:
		return min(u1, u2), max(u1, u2), 2, oa
	case v1:
		return u1, 0, 1, oa
	case v2:
		return u2, 0, 1, oa
	}
	if oa == ob {
		// The offset two days apart is the same, yet c - oa does not show c: a change and its
		// reversal close together. Try the offset that instant has.
		if o := offsetAt(loc, u1); offsetAt(loc, c-o) == o {
			return c - o, 0, 1, oa
		}
	}
	return 0, 0, 0, oa
}

// resolveValue is the instant a DATE-TIME value naming the local time c means, by RFC 5545 3.3.5:
// a time the clocks show twice is the first of them, and a time they skip is read with the offset
// before the gap, which moves it forward by the length of the gap.
func resolveValue(loc *time.Location, c int64) int64 {
	first, _, n, pre := instants(loc, c)
	if n == 0 {
		return c - pre
	}
	return first
}

// firstAtOrAfter returns the earliest instant at which loc shows c or a later local time.
func firstAtOrAfter(loc *time.Location, c int64) int64 {
	first, _, n, pre := instants(loc, c)
	if n > 0 {
		return first
	}
	// c is in a gap. c - pre shows a time past the gap; the change itself, where the first local
	// time past c is shown, is at or before it. Find it.
	hi := c - pre
	lo := hi - secondsPerDay
	post := offsetAt(loc, hi)
	for lo+1 < hi {
		mid := lo + (hi-lo)/2
		if offsetAt(loc, mid) == post {
			hi = mid
		} else {
			lo = mid
		}
	}
	return hi
}

// changeAfter returns the first instant in (u, limit] at which loc's offset differs from its offset
// at u, or limit+1 when there is none at limit. It assumes at most one change in the range.
func changeAfter(loc *time.Location, u, limit int64) int64 {
	if loc == time.UTC {
		return limit + 1
	}
	o := offsetAt(loc, u)
	if offsetAt(loc, limit) == o {
		return limit + 1
	}
	lo, hi := u, limit
	for lo+1 < hi {
		mid := lo + (hi-lo)/2
		if offsetAt(loc, mid) == o {
			lo = mid
		} else {
			hi = mid
		}
	}
	return hi
}
