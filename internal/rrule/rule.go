package rrule

import (
	"errors"
	"fmt"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/dagimg-dot/abay/internal/cron"
)

// MaxSteps bounds the work of one query. A step is a period of the rule examined or skipped, a day
// examined in a period, or a candidate time judged. A query that needs more fails with
// ErrSearchLimit instead of running on. It is the counterpart of rrule-temporal's iteration
// ceiling, which pg-boss reports as "Maximum iterations exceeded".
const MaxSteps = 1_000_000

// horizon is how far past an instant Next looks, in seconds: a little over 400 years. The
// Gregorian calendar repeats every 400 years, so a rule with no occurrence in that span has none at
// all unless its INTERVAL spans centuries. A rule whose next occurrence is further away counts as
// spent.
const horizon int64 = 401 * 366 * secondsPerDay

// ErrSearchLimit is wrapped by the error a query returns when it gave up after MaxSteps steps,
// which takes a rule that is dense in candidates and sparse in occurrences without being provably
// empty (one whose steps meet its BYSECOND only in an offset its zone used long ago), or a COUNT
// so large that counting it from DTSTART costs more than that. A rule that is dense in candidates
// and has no occurrence at all (FREQ=SECONDLY with an INTERVAL whose phase no BYSECOND value
// meets) is proved empty instead and answers that it has none.
var ErrSearchLimit = errors.New("rrule evaluation gave up")

// ErrSpent is wrapped by the error CheckSends returns for a rule with nothing left to send.
var ErrSpent = errors.New("rrule expression has no occurrence left, so the schedule would never send a job")

// Rule is an Expression bound to a time zone: DTSTART's TZID when it names one, else the
// schedule's zone. It is immutable and safe for concurrent use.
type Rule struct {
	e   *Expression
	loc *time.Location

	start      int64 // DTSTART, an instant
	named      int64 // the local time DTSTART names
	until      int64 // the last instant UNTIL allows, when hasUntil
	hasUntil   bool
	dateValued bool // DTSTART is a DATE: an occurrence is the start of its day

	rdates  []int64 // sorted, distinct
	exdates map[int64]bool

	// The day filters, with pg-boss's (dateutil's) defaults filled in from DTSTART.
	months                  [13]bool
	monthDays, monthDaysNeg [32]bool
	yearDays, yearDaysNeg   [367]bool
	weekNos, weekNosNeg     [54]bool
	plainDays               [7]bool
	ordDays                 []weekdayNum
	hasMonth, hasMonthDay   bool
	hasYearDay, hasWeekNo   bool
	hasDay, yearScope       bool

	// Time of day filters, for the frequencies that limit by them.
	hours, minutes, seconds          [60]bool
	limitHour, limitMin, limitSecond bool

	// times are the seconds of the day a day of a DAILY or coarser rule has a candidate at, or the
	// offsets from a period's start an HOURLY, MINUTELY or SECONDLY one has a candidate at. Sorted.
	times []int64
	unit  int64 // HOURLY, MINUTELY, SECONDLY: the period's length in seconds
	step  int64 // HOURLY, MINUTELY, SECONDLY: seconds from one period's start to the next
	p0    int64 // HOURLY, MINUTELY, SECONDLY: the first period's start; else its index (day, week start, month, year)

	count struct {
		once sync.Once
		end  int64 // the COUNT-th occurrence
		any  bool  // false when the rule has no occurrence at all
		err  error
	}

	// empty caches never.
	empty emptiness
}

// New parses expr and binds it to tz, resolved with cron.LoadLocation as a cron schedule's zone is.
// A DTSTART with a TZID decides the zone instead and tz is not judged (pg-boss nextOccurrence,
// where rrule-temporal ignores the zone it is handed), so use Validate to judge both, as storing a
// schedule does.
func New(expr, tz string) (*Rule, error) {
	e, err := Parse(expr)
	if err != nil {
		return nil, err
	}
	loc := e.dtstart.loc
	if loc == nil {
		if loc, err = cron.LoadLocation(tz); err != nil {
			return nil, err
		}
	}
	return e.bind(loc), nil
}

// Location returns the zone the rule is evaluated in.
func (r *Rule) Location() *time.Location { return r.loc }

// Expression returns the parsed expression.
func (r *Rule) Expression() *Expression { return r.e }

func (e *Expression) bind(loc *time.Location) *Rule {
	r := &Rule{e: e, loc: loc, dateValued: e.dtstart.date}
	r.start = e.dtstart.instant(loc)
	r.named = e.dtstart.civil
	if e.dtstart.utc {
		r.named = civilAt(loc, r.start)
	}
	if e.until != nil {
		r.until, r.hasUntil = e.until.instant(loc), true
	}
	for _, v := range e.rdates {
		r.rdates = append(r.rdates, v.instant(loc))
	}
	slices.Sort(r.rdates)
	r.rdates = slices.Compact(r.rdates)
	r.exdates = map[int64]bool{}
	for _, v := range e.exdates {
		r.exdates[v.instant(loc)] = true
	}

	days := floorDiv(r.named, secondsPerDay)
	sod := r.named - days*secondsPerDay
	sy, sm, sd := civilFromDays(days)
	sh, smin, ss := int(sod/3600), int(sod%3600/60), int(sod%60)

	byMonth, byMonthDay, byDay := e.byMonth, e.byMonthDay, e.byDay
	if e.byWeekNo == nil && e.byYearDay == nil && e.byMonthDay == nil && e.byDay == nil {
		switch e.freq {
		case yearly:
			if byMonth == nil {
				byMonth = []int{sm}
			}
			byMonthDay = []int{sd}
		case monthly:
			byMonthDay = []int{sd}
		case weekly:
			byDay = []weekdayNum{{wd: weekday(days)}}
		}
	}
	for _, m := range byMonth {
		r.months[m], r.hasMonth = true, true
	}
	for _, d := range byMonthDay {
		r.hasMonthDay = true
		if d > 0 {
			r.monthDays[d] = true
		} else {
			r.monthDaysNeg[-d] = true
		}
	}
	for _, d := range e.byYearDay {
		r.hasYearDay = true
		if d > 0 {
			r.yearDays[d] = true
		} else {
			r.yearDaysNeg[-d] = true
		}
	}
	for _, w := range e.byWeekNo {
		r.hasWeekNo = true
		if w > 0 {
			r.weekNos[w] = true
		} else {
			r.weekNosNeg[-w] = true
		}
	}
	for _, d := range byDay {
		r.hasDay = true
		if d.ord == 0 {
			r.plainDays[d.wd] = true
		} else {
			r.ordDays = append(r.ordDays, d)
		}
	}
	r.yearScope = e.freq == yearly && !r.hasMonth

	hours := orDefault(e.byHour, sh)
	minutes := orDefault(e.byMinute, smin)
	seconds := orDefault(e.bySecond, ss)
	switch e.freq {
	case secondly, minutely, hourly:
		r.limitHour = e.byHour != nil
		r.limitMin = e.byMinute != nil && e.freq != hourly
		r.limitSecond = e.bySecond != nil && e.freq == secondly
		for _, h := range e.byHour {
			r.hours[h] = true
		}
		for _, m := range e.byMinute {
			r.minutes[m] = true
		}
		for _, s := range e.bySecond {
			r.seconds[s] = true
		}
		switch e.freq {
		case hourly:
			r.unit = 3600
			for _, m := range minutes {
				for _, s := range seconds {
					r.times = append(r.times, int64(m*60+s))
				}
			}
			r.p0 = r.start - int64(smin*60+ss)
		case minutely:
			r.unit = 60
			for _, s := range seconds {
				r.times = append(r.times, int64(s))
			}
			r.p0 = r.start - int64(ss)
		default:
			r.unit = 1
			r.times = []int64{0}
			r.p0 = r.start
		}
		r.step = r.unit * e.interval
	default:
		if r.dateValued {
			r.times = []int64{0}
		} else {
			for _, h := range hours {
				for _, m := range minutes {
					for _, s := range seconds {
						r.times = append(r.times, int64(h*3600+m*60+s))
					}
				}
			}
		}
		switch e.freq {
		case daily:
			r.p0 = days
		case weekly:
			r.p0 = days - int64((weekday(days)-e.wkst+7)%7)
		case monthly:
			r.p0 = sy*12 + int64(sm-1)
		case yearly:
			r.p0 = sy
		}
	}
	slices.Sort(r.times)
	return r
}

func orDefault(values []int, def int) []int {
	if values != nil {
		return values
	}
	return []int{def}
}

// dayOK reports whether the day z passes the rule's day filters.
func (r *Rule) dayOK(z int64) bool {
	y, m, d := civilFromDays(z)
	if r.hasMonth && !r.months[m] {
		return false
	}
	if r.hasMonthDay {
		if !r.monthDays[d] && !r.monthDaysNeg[daysInMonth(y, m)-d+1] {
			return false
		}
	}
	var yd, diy int
	if r.hasYearDay || (r.hasDay && r.yearScope) {
		yd = int(z-daysFromCivil(y, 1, 1)) + 1
		diy = daysInYear(y)
	}
	if r.hasYearDay && !r.yearDays[yd] && !r.yearDaysNeg[diy-yd+1] {
		return false
	}
	if r.hasWeekNo {
		n, weeks := r.weekNumber(z, y)
		if !r.weekNos[n] && !r.weekNosNeg[weeks-n+1] {
			return false
		}
	}
	if !r.hasDay {
		return true
	}
	wd := weekday(z)
	if r.plainDays[wd] {
		return true
	}
	for _, o := range r.ordDays {
		if o.wd != wd {
			continue
		}
		var nth, fromEnd int
		if r.yearScope {
			nth, fromEnd = (yd-1)/7+1, (diy-yd)/7+1
		} else {
			nth, fromEnd = (d-1)/7+1, (daysInMonth(y, m)-d)/7+1
		}
		if o.ord == nth || o.ord == -fromEnd {
			return true
		}
	}
	return false
}

// weekNumber returns the week of the year day z (in year y) falls in, and how many weeks that
// week's year has, by RFC 5545's rule: weeks start on WKST, and week 1 is the first one with at
// least four days of the year. A day early in January can be in the last week of the year before,
// and one late in December in week 1 of the next.
func (r *Rule) weekNumber(z, y int64) (int, int) {
	w0 := r.week1(y)
	if z < w0 {
		prev := r.week1(y - 1)
		return int((z-prev)/7) + 1, int((w0 - prev) / 7)
	}
	w1 := r.week1(y + 1)
	if z >= w1 {
		return 1, int((r.week1(y+2) - w1) / 7)
	}
	return int((z-w0)/7) + 1, int((w1 - w0) / 7)
}

// week1 returns the first day of week 1 of year y.
func (r *Rule) week1(y int64) int64 {
	jan1 := daysFromCivil(y, 1, 1)
	back := int64((weekday(jan1) - r.e.wkst + 7) % 7)
	start := jan1 - back
	if 7-back < 4 {
		start += 7
	}
	return start
}

// elapsed reports whether the rule steps in elapsed time (HOURLY, MINUTELY, SECONDLY) rather than
// on the calendar.
func (r *Rule) elapsed() bool { return r.e.freq <= hourly }

// cursor walks the occurrences the RRULE generates (RDATE and EXDATE aside) in [from, limit],
// oldest first, a period at a time.
type cursor struct {
	r           *Rule
	k           int64 // the next period to examine
	buf         []int64
	pos         int
	from, limit int64
	steps       *int64
	done        bool
}

// periodOf returns the first period that can hold an occurrence at or after instant x.
func (r *Rule) periodOf(x int64) int64 {
	if x <= r.start {
		return 0
	}
	var k int64
	if r.elapsed() {
		k = ceilDiv(x-r.p0-r.times[len(r.times)-1], r.step)
	} else {
		// A day early, since the local date of an instant can step back across midnight when the
		// clocks go back.
		z := floorDiv(civilAt(r.loc, x), secondsPerDay) - 1
		i := r.e.interval
		switch r.e.freq {
		case daily:
			k = floorDiv(z-r.p0, i)
		case weekly:
			k = floorDiv(z-r.p0, 7*i)
		case monthly:
			y, m, _ := civilFromDays(z)
			k = floorDiv(y*12+int64(m-1)-r.p0, i)
		case yearly:
			y, _, _ := civilFromDays(z)
			k = floorDiv(y-r.p0, i)
		}
	}
	return max(k, 0)
}

func (r *Rule) cursor(from, limit int64, steps *int64) *cursor {
	return &cursor{r: r, k: r.periodOf(from), from: from, limit: limit, steps: steps, done: r.knownNever()}
}

func (c *cursor) next() (int64, bool, error) {
	for {
		for c.pos < len(c.buf) {
			u := c.buf[c.pos]
			c.pos++
			if u < c.from {
				continue
			}
			if u > c.limit {
				c.done = true
				return 0, false, nil
			}
			return u, true, nil
		}
		if c.done {
			return 0, false, nil
		}
		if err := c.fill(); err != nil {
			return 0, false, err
		}
	}
}

// fill examines periods until one yields candidates, or the walk passes its limit.
func (c *cursor) fill() error {
	r := c.r
	for {
		if *c.steps >= MaxSteps {
			// A rule that is dense in candidates and has no occurrence at all reaches the limit
			// without an answer; one that provably generates nothing has none to find.
			if r.never() {
				c.done = true
				return nil
			}
			return fmt.Errorf("%w after %d steps without an answer", ErrSearchLimit, MaxSteps)
		}
		*c.steps++
		if r.periodLower(c.k) > c.limit {
			c.done = true
			return nil
		}
		var next int64
		c.buf, next = r.period(c.k, c.buf[:0], c.steps)
		c.pos = 0
		c.k = next
		if len(c.buf) > 0 {
			return nil
		}
	}
}

// periodLower returns an instant no later than any candidate of period k.
func (r *Rule) periodLower(k int64) int64 {
	if r.elapsed() {
		return r.p0 + k*r.step + r.times[0]
	}
	i := r.e.interval
	var z int64
	switch r.e.freq {
	case daily:
		z = r.p0 + k*i
	case weekly:
		z = r.p0 + 7*k*i
	case monthly:
		mi := r.p0 + k*i
		z = daysFromCivil(floorDiv(mi, 12), int(mi-floorDiv(mi, 12)*12)+1, 1)
	case yearly:
		z = daysFromCivil(r.p0+k*i, 1, 1)
	}
	// An instant is at most 26 hours before the local time it shows.
	return z*secondsPerDay - 2*secondsPerDay
}

// period appends the candidates of period k to buf, oldest first: BYSETPOS applied, local times
// the clocks skip left out, and nothing before DTSTART or past UNTIL. It returns the period to
// examine next, which is past k when a filter rules out a run of periods.
func (r *Rule) period(k int64, buf []int64, steps *int64) ([]int64, int64) {
	if r.elapsed() {
		return r.elapsedPeriod(k, buf, steps)
	}
	i := r.e.interval
	var lo, hi int64 // the period's days, [lo, hi)
	switch r.e.freq {
	case daily:
		lo = r.p0 + k*i
		hi = lo + 1
	case weekly:
		lo = r.p0 + 7*k*i
		hi = lo + 7
	case monthly:
		mi := r.p0 + k*i
		y, m := floorDiv(mi, 12), int(mi-floorDiv(mi, 12)*12)+1
		lo = daysFromCivil(y, m, 1)
		hi = lo + int64(daysInMonth(y, m))
	case yearly:
		y := r.p0 + k*i
		if r.hasMonth {
			for m := 1; m <= 12; m++ {
				if r.months[m] {
					first := daysFromCivil(y, m, 1)
					buf = r.days(first, first+int64(daysInMonth(y, m)), buf, steps)
				}
			}
			return r.finish(buf), k + 1
		}
		lo, hi = daysFromCivil(y, 1, 1), daysFromCivil(y+1, 1, 1)
	}
	return r.finish(r.days(lo, hi, buf, steps)), k + 1
}

// days appends the candidates of the days [lo, hi) that pass the day filters.
func (r *Rule) days(lo, hi int64, buf []int64, steps *int64) []int64 {
	for z := lo; z < hi; z++ {
		*steps++
		if !r.dayOK(z) {
			continue
		}
		for _, t := range r.times {
			*steps++
			c := z*secondsPerDay + t
			switch {
			case c == r.named:
				buf = append(buf, r.start)
			case r.dateValued:
				buf = append(buf, resolveValue(r.loc, c))
			default:
				// RFC 5545 3.3.10: a local time the clocks skip is no occurrence and is not
				// counted. One they show twice is its first instant (3.3.5).
				if u, _, n, _ := instants(r.loc, c); n > 0 {
					buf = append(buf, u)
				}
			}
		}
	}
	return buf
}

// elapsedPeriod is period for HOURLY, MINUTELY and SECONDLY, whose periods are spans of elapsed
// time from DTSTART. BYMONTH, BYYEARDAY, BYMONTHDAY, BYDAY and BYHOUR limit them, as do BYMINUTE
// (MINUTELY, SECONDLY) and BYSECOND (SECONDLY), each judged on the local time of the candidate.
// When the period's first candidate fails a filter, the walk skips to the first period that can
// reach the next local time that could pass it.
func (r *Rule) elapsedPeriod(k int64, buf []int64, steps *int64) ([]int64, int64) {
	base := r.p0 + k*r.step
	if next, skip := r.skip(k, base+r.times[0]); skip {
		return buf, next
	}
	for _, t := range r.times {
		*steps++
		u := base + t
		if r.timeOK(civilAt(r.loc, u)) {
			buf = append(buf, u)
		}
	}
	return r.finish(buf), k + 1
}

// timeOK judges a candidate of an elapsed-time rule by its local time c.
func (r *Rule) timeOK(c int64) bool {
	z := floorDiv(c, secondsPerDay)
	sod := c - z*secondsPerDay
	switch {
	case r.limitHour && !r.hours[sod/3600]:
		return false
	case r.limitMin && !r.minutes[sod%3600/60]:
		return false
	case r.limitSecond && !r.seconds[sod%60]:
		return false
	}
	return r.dayOK(z)
}

// skip reports the period to examine next when the candidate u, the first of period k, fails a
// filter that every instant up to some later local time fails as well.
func (r *Rule) skip(k, u int64) (int64, bool) {
	c := civilAt(r.loc, u)
	z := floorDiv(c, secondsPerDay)
	sod := c - z*secondsPerDay
	h, m, s := sod/3600, sod%3600/60, sod%60
	dayStart := z * secondsPerDay
	var boundary int64
	switch {
	case !r.dayOK(z):
		boundary = dayStart + secondsPerDay
	case r.limitHour && !r.hours[h]:
		boundary = dayStart + secondsPerDay
		if n := nextSet(r.hours[:24], int(h)); n >= 0 {
			boundary = dayStart + int64(n)*3600
		}
	case r.limitMin && !r.minutes[m]:
		boundary = dayStart + (h+1)*3600
		if n := nextSet(r.minutes[:], int(m)); n >= 0 {
			boundary = dayStart + h*3600 + int64(n)*60
		}
	case r.limitSecond && !r.seconds[s]:
		boundary = dayStart + h*3600 + (m+1)*60
		if n := nextSet(r.seconds[:], int(s)); n >= 0 {
			boundary = dayStart + h*3600 + m*60 + int64(n)
		}
	default:
		return 0, false
	}
	j := firstAtOrAfter(r.loc, boundary)
	// Only as far as the next change of offset, so every instant skipped shows a local time between
	// u's and the boundary, all of which fail the filter u failed.
	j = min(j, changeAfter(r.loc, u, j))
	if j <= u {
		return 0, false
	}
	next := ceilDiv(j-r.p0-r.times[len(r.times)-1], r.step)
	if next <= k {
		return 0, false
	}
	return next, true
}

// nextSet returns the first index after i that is set, or -1.
func nextSet(set []bool, i int) int {
	for j := i + 1; j < len(set); j++ {
		if set[j] {
			return j
		}
	}
	return -1
}

// finish sorts a period's candidates, applies BYSETPOS, and drops those before DTSTART and past
// UNTIL.
func (r *Rule) finish(buf []int64) []int64 {
	slices.Sort(buf)
	buf = slices.Compact(buf)
	if pos := r.e.bySetPos; pos != nil && len(buf) > 0 {
		var picked []int64
		for _, p := range pos {
			i := p - 1
			if p < 0 {
				i = len(buf) + p
			}
			if i >= 0 && i < len(buf) {
				picked = append(picked, buf[i])
			}
		}
		slices.Sort(picked)
		buf = append(buf[:0], slices.Compact(picked)...)
	}
	out := buf[:0]
	for _, u := range buf {
		if u >= r.start && (!r.hasUntil || u <= r.until) {
			out = append(out, u)
		}
	}
	return out
}

// countEnd returns the COUNT-th occurrence of the RRULE, found once by walking from DTSTART: COUNT
// counts from there (RFC 5545 3.3.10), before EXDATE removes anything. any is false when the rule
// has no occurrence at all.
func (r *Rule) countEnd() (end int64, any bool, err error) {
	r.count.once.Do(func() {
		var steps int64
		c := r.cursor(r.start, r.start+horizon, &steps)
		for n := int64(0); n < r.e.count; n++ {
			u, ok, err := c.next()
			if err != nil {
				r.count.err = fmt.Errorf("COUNT=%d could not be counted from DTSTART: %w", r.e.count, err)
				return
			}
			if !ok {
				return
			}
			r.count.end, r.count.any = u, true
			c.limit = u + horizon
		}
	})
	return r.count.end, r.count.any, r.count.err
}

// ruleEnd returns the last instant an RRULE occurrence can be at, and false when there is none.
func (r *Rule) ruleEnd() (end int64, bounded bool, err error) {
	switch {
	case r.e.hasCount:
		end, any, err := r.countEnd()
		if err != nil {
			return 0, true, err
		}
		if !any {
			return r.start - 1, true, nil
		}
		return end, true, nil
	case r.hasUntil:
		return r.until, true, nil
	}
	return 0, false, nil
}

// scan calls fn with every occurrence of the recurrence set in [from, upTo], oldest first, until fn
// returns false: the RRULE's occurrences and the RDATEs, each once, less the EXDATEs (RFC 5545
// 3.8.5.3).
func (r *Rule) scan(from, upTo int64, steps *int64, fn func(int64) bool) error {
	limit := upTo
	end, bounded, err := r.ruleEnd()
	if err != nil {
		return err
	}
	if bounded {
		limit = min(limit, end)
	}
	c := r.cursor(from, limit, steps)
	ri := sort.Search(len(r.rdates), func(i int) bool { return r.rdates[i] >= from })
	var ru int64
	var rok, fetched bool
	for {
		if !fetched {
			if ru, rok, err = c.next(); err != nil {
				return err
			}
			fetched = true
		}
		haveD := ri < len(r.rdates) && r.rdates[ri] <= upTo
		var u int64
		switch {
		case rok && haveD:
			d := r.rdates[ri]
			if ru <= d {
				u, fetched = ru, false
				if ru == d {
					ri++
				}
			} else {
				u = d
				ri++
			}
		case rok:
			u, fetched = ru, false
		case haveD:
			u = r.rdates[ri]
			ri++
		default:
			return nil
		}
		if r.exdates[u] {
			continue
		}
		if !fn(u) {
			return nil
		}
	}
}

func unix(t time.Time) int64 { return t.Unix() }

func utc(u int64) time.Time { return time.Unix(u, 0).UTC() }

// Next returns the first occurrence strictly after t, pg-boss nextOccurrence (rrule.ts). The bool
// is false when the rule has nothing left: a passed UNTIL, a spent COUNT, or no occurrence in the
// next 401 years.
func (r *Rule) Next(t time.Time) (time.Time, bool, error) {
	var steps int64
	var got int64
	found := false
	from := unix(t) + 1
	err := r.scan(from, from+horizon, &steps, func(u int64) bool {
		got, found = u, true
		return false
	})
	if err != nil || !found {
		return time.Time{}, false, err
	}
	return utc(got), true, nil
}

// Between returns every occurrence in (after, upTo], oldest first, pg-boss occurrencesInWindow
// (rrule.ts). The pass reads the 60-second due window with it.
func (r *Rule) Between(after, upTo time.Time) ([]time.Time, error) {
	var steps int64
	var out []time.Time
	err := r.scan(unix(after)+1, unix(upTo), &steps, func(u int64) bool {
		out = append(out, utc(u))
		return true
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// FirstInMinute returns the first occurrence in the UTC minute that holds t, pg-boss
// firstOccurrenceOfMinute for a rule (timekeeper.ts): the instant a minute-precision job of that
// minute is compared with the cursor by.
func (r *Rule) FirstInMinute(t time.Time) (time.Time, bool, error) {
	m := floorDiv(unix(t), 60) * 60
	var steps int64
	var got int64
	found := false
	err := r.scan(m, m+59, &steps, func(u int64) bool {
		got, found = u, true
		return false
	})
	if err != nil || !found {
		return time.Time{}, false, err
	}
	return utc(got), true, nil
}

// latestStep and latestGrowth are pg-boss STEP_SECONDS and STEP_GROWTH (rrule.ts): the first
// backwards step of Latest is an hour wide, and each one after it four times the last.
const (
	latestStep   = 3600
	latestGrowth = 4
)

// Latest returns the latest occurrence in (after, upTo], pg-boss latestOccurrenceBefore
// (rrule.ts), which a missed-run catch-up reads. It reads forwards over steps that widen backwards
// from upTo, so a dense rule answers from the first hour and a sparse one within a few steps,
// whatever the width of the range. A finite rule is read back from its last occurrence rather than
// from upTo, which is what pg-boss narrows its steps for: a per-second rule whose UNTIL passed
// days ago answers at once.
func (r *Rule) Latest(after, upTo time.Time) (time.Time, bool, error) {
	lo := unix(after) + 1
	hi := unix(upTo)
	end, bounded, err := r.ruleEnd()
	if err != nil {
		return time.Time{}, false, err
	}
	if bounded {
		last := end
		if i := sort.Search(len(r.rdates), func(i int) bool { return r.rdates[i] > hi }); i > 0 {
			last = max(last, r.rdates[i-1])
		}
		hi = min(hi, last)
	}
	var steps int64
	width := int64(latestStep)
	for hi >= lo {
		from := max(lo, hi-width+1)
		var got int64
		found := false
		err := r.scan(from, hi, &steps, func(u int64) bool {
			got, found = u, true
			return true
		})
		if err != nil {
			return time.Time{}, false, err
		}
		if found {
			return utc(got), true, nil
		}
		hi = from - 1
		width *= latestGrowth
	}
	return time.Time{}, false, nil
}

// CheckSends is pg-boss assertRruleSends (rrule.ts): it rejects a rule with no occurrence after
// from, which is the one failure a caller storing a schedule cannot see, since the row would sit in
// the table and never send a job. A spent COUNT, a passed UNTIL and a rule that provably generates
// nothing (never) all land here, and the error wraps ErrSpent. never is worked out first, so such a
// rule is refused at once rather than after MaxSteps steps. An evaluation that gives up returns its
// own error, wrapping ErrSearchLimit.
func (r *Rule) CheckSends(from time.Time) error {
	r.never()
	_, ok, err := r.Next(from)
	if err != nil {
		return err
	}
	if !ok {
		return ErrSpent
	}
	return nil
}
