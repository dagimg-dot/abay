package cron

import (
	"math/rand/v2"
	"slices"
	"testing"
	"time"
)

// oracle is pg-boss's cronMatches computed the way timekeeper.ts computes it, independently of
// the zone-period search the package uses: the local fields from time.Time, and the repeated span
// from repeatedSpan(tz, t - 3h, t), which compares the offset at both ends and bisects.
type oracle struct {
	e   *Expression
	loc *time.Location
}

func (o oracle) offset(u int64) int64 {
	_, off := time.Unix(u, 0).In(o.loc).Zone()
	return int64(off)
}

// span is timekeeper.ts repeatedSpan over (from, to].
func (o oracle) span(from, to int64) (start, end int64, ok bool) {
	before, after := o.offset(from), o.offset(to)
	if before <= after {
		return 0, 0, false
	}
	lo, hi := from, to
	for hi-lo > 1 {
		mid := lo + (hi-lo)/2
		if o.offset(mid) == before {
			lo = mid
		} else {
			hi = mid
		}
	}
	return hi, hi + (before - after), true
}

func (o oracle) fields(u int64) bool {
	lt := time.Unix(u, 0).In(o.loc)
	y, m, d := lt.Date()
	h, mi, s := lt.Clock()
	if o.e.month&(1<<int(m)) == 0 || o.e.hour&(1<<h) == 0 || o.e.minute&(1<<mi) == 0 || o.e.second&(1<<s) == 0 {
		return false
	}
	days := daysFromCivil(int64(y), int(m), d)
	if weekdayOfDays(days) != int(lt.Weekday()) {
		panic("weekday disagreement")
	}
	return o.e.dayMatches(int64(y), int(m), d, days)
}

func (o oracle) matches(u int64) bool {
	start, end, ok := o.span(u-repeatReach, u)
	if !ok || u < start || u >= end {
		return o.fields(u)
	}
	return o.e.KeepsRepeatedHour() && o.fields(u-(end-start))
}

// transitions returns the instants in [from, to) at which loc's offset changes.
func transitions(loc *time.Location, from, to time.Time) []time.Time {
	var out []time.Time
	for x := from.Unix(); x < to.Unix(); {
		p := periodAt(loc, x)
		if p.end >= to.Unix() {
			return out
		}
		if offsetAt(loc, p.end) != p.off {
			out = append(out, time.Unix(p.end, 0).UTC())
		}
		x = p.end
	}
	return out
}

var propertyZones = []string{
	"America/New_York",    // northern hemisphere, one hour
	"Australia/Sydney",    // southern hemisphere, one hour
	"Australia/Lord_Howe", // half an hour
	"Antarctica/Troll",    // two hours
	"America/Havana",      // changes at midnight
	"Europe/London",       // changes at 01:00 UTC
	"Asia/Kolkata",        // no changes, half-hour offset
	"UTC",
}

var minuteExpressions = []string{
	"* * * * *",
	"30 1 * * *",
	"0,30 1 * * *",
	"*/30 0-3 * * *",
	"30 * * * *",
	"0,30 1,13 * * *",
	"30 0-3 * * *",
	"30 2 * * *",
	"*/5 0-3 * * *",
	"45 1 * * *",
	"*/20 1-2 * * *",
	"0 */2 * * *",
	"59 23 * * *",
	"0,15,30,45 0 * * *",
	"10 0,2 * * SUN",
	"0 0 L * *",
}

var secondExpressions = []string{
	"*/10 30 1 * * *",
	"*/10 30 * * * *",
	"*/10 * 0-6 * * *",
	"30 45 1 * * *",
	"*/7 * * * * *",
	"15,45 */20 0-3 * * *",
	"59 59 1 * * *",
}

// checkSpan compares Matches, Next, Prev, Latest and Between with a brute-force scan of
// [from, to) in steps of step seconds, which must not skip any occurrence.
func checkSpan(t *testing.T, s *Schedule, from, to time.Time, step int64, rng *rand.Rand) {
	t.Helper()
	o := oracle{e: s.expr, loc: s.loc}
	lo, hi := from.Unix(), to.Unix()

	var occ []int64
	for u := lo; u < hi; u += step {
		want := o.matches(u)
		if got := s.Matches(time.Unix(u, 0)); got != want {
			t.Fatalf("%s in %s: Matches(%s) = %v, oracle %v", s.expr, s.loc, time.Unix(u, 0).UTC().Format(time.RFC3339), got, want)
		}
		if want {
			occ = append(occ, u)
		}
	}

	at := func(u int64) time.Time { return time.Unix(u, 0) }
	name := func(u int64) string { return at(u).UTC().Format(time.RFC3339) }

	for i := 0; i < 400; i++ {
		u := lo + rng.Int64N(hi-lo)
		if rng.IntN(4) == 0 && len(occ) > 0 {
			u = occ[rng.IntN(len(occ))] + int64(rng.IntN(3)-1)
		}
		ref := at(u).Add(time.Duration(rng.Int64N(int64(time.Second))))

		// Next: the first occurrence after u, if the scan holds one.
		idx, _ := slices.BinarySearch(occ, u+1)
		n, ok := s.Next(ref)
		if idx < len(occ) {
			if !ok || n.Unix() != occ[idx] {
				t.Fatalf("%s in %s: Next(%s) = %s %v, want %s", s.expr, s.loc, name(u), n.Format(time.RFC3339), ok, name(occ[idx]))
			}
		} else if ok && n.Unix() < hi {
			t.Fatalf("%s in %s: Next(%s) = %s, scan has none before %s", s.expr, s.loc, name(u), n.Format(time.RFC3339), name(hi))
		}

		// Prev: the last occurrence at or before u.
		idx, found := slices.BinarySearch(occ, u)
		if found {
			idx++
		}
		p, ok := s.Prev(ref)
		if idx > 0 {
			if !ok || p.Unix() != occ[idx-1] {
				t.Fatalf("%s in %s: Prev(%s) = %s %v, want %s", s.expr, s.loc, name(u), p.Format(time.RFC3339), ok, name(occ[idx-1]))
			}
		} else if ok && p.Unix() >= lo {
			t.Fatalf("%s in %s: Prev(%s) = %s, scan has none after %s", s.expr, s.loc, name(u), p.Format(time.RFC3339), name(lo))
		}

		// Between and Latest over a window inside the span.
		// (w, w+width] stays inside the scanned [lo, hi).
		w := lo + rng.Int64N(hi-lo-1)
		width := rng.Int64N(min(hi-1-w, 4*3600)) + 1
		var want []int64
		for _, v := range occ {
			if v > w && v <= w+width {
				want = append(want, v)
			}
		}
		var got []int64
		for _, b := range s.Between(at(w), at(w+width)) {
			if !s.Matches(b) {
				t.Fatalf("%s in %s: Between returned %s, which does not match", s.expr, s.loc, b.Format(time.RFC3339))
			}
			got = append(got, b.Unix())
		}
		if !slices.Equal(got, want) {
			t.Fatalf("%s in %s: Between(%s, %s] = %d occurrences, scan %d", s.expr, s.loc, name(w), name(w+width), len(got), len(want))
		}
		l, ok := s.Latest(at(w), at(w+width))
		if len(want) == 0 {
			if ok {
				t.Fatalf("%s in %s: Latest(%s, %s] = %s, scan has none", s.expr, s.loc, name(w), name(w+width), l.Format(time.RFC3339))
			}
		} else if !ok || l.Unix() != want[len(want)-1] {
			t.Fatalf("%s in %s: Latest(%s, %s] = %s %v, want %s", s.expr, s.loc, name(w), name(w+width), l.Format(time.RFC3339), ok, name(want[len(want)-1]))
		}
	}
}

// Around every 2026 offset change of each zone, the queries agree with a brute-force scan through
// the independent oracle. 5-field expressions are scanned a minute at a time (they can only match
// on :00), 6-field ones a second at a time over a shorter span.
func TestPropertyAroundTransitions(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	year := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	// 2045 is past every listed transition, where zones come from the TZ rule string.
	future := time.Date(2045, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, zone := range propertyZones {
		loc := mustLoad(t, zone)
		centers := transitions(loc, year, year.AddDate(1, 0, 0))
		if len(centers) == 0 {
			centers = []time.Time{time.Date(2026, 6, 10, 0, 0, 0, 0, time.UTC)}
		}
		for _, c := range centers {
			for _, expr := range minuteExpressions {
				checkSpan(t, NewIn(mustParse(t, expr), loc), c.Add(-30*time.Hour), c.Add(30*time.Hour), 60, rng)
			}
			for _, expr := range secondExpressions {
				checkSpan(t, NewIn(mustParse(t, expr), loc), c.Add(-3*time.Hour), c.Add(3*time.Hour), 1, rng)
			}
		}
		// Zone lookups are slower there, so fewer and shorter spans.
		for _, c := range transitions(loc, future, future.AddDate(1, 0, 0)) {
			for _, expr := range minuteExpressions {
				checkSpan(t, NewIn(mustParse(t, expr), loc), c.Add(-4*time.Hour), c.Add(4*time.Hour), 60, rng)
			}
			for _, expr := range []string{"*/10 * 0-6 * * *", "30 45 1 * * *"} {
				checkSpan(t, NewIn(mustParse(t, expr), loc), c.Add(-90*time.Minute), c.Add(150*time.Minute), 1, rng)
			}
		}
	}
}

// Day rules over a long span, a day at a time, in UTC and a zone with daily changes elsewhere in
// the year: every query agrees with the scan.
func TestPropertyDayRules(t *testing.T) {
	rng := rand.New(rand.NewPCG(3, 4))
	exprs := []string{
		"0 0 L * *", "0 0 LW * *", "0 0 15W * *", "0 0 1W * *", "0 0 31W * *",
		"0 0 * * 5L", "0 0 * * 1#2,3#5", "0 0 13 * FRI", "0 0 */2 * MON", "0 0 29 2 *", "0 0 1-7 * 0",
	}
	for _, zone := range []string{"UTC", "Europe/London"} {
		loc := mustLoad(t, zone)
		for _, expr := range exprs {
			from := time.Date(2026, 1, 1, 0, 0, 0, 0, loc)
			checkSpan(t, NewIn(mustParse(t, expr), loc), from, from.AddDate(3, 0, 0), 3600, rng)
		}
	}
}

// Next and Prev step through occurrences one by one without skipping or repeating any, and every
// result matches.
func TestPropertyWalk(t *testing.T) {
	for _, zone := range propertyZones {
		loc := mustLoad(t, zone)
		for _, expr := range append(slices.Clone(minuteExpressions), secondExpressions...) {
			s := NewIn(mustParse(t, expr), loc)
			from := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
			var forward []time.Time
			for t0 := from; len(forward) < 200; {
				n, ok := s.Next(t0)
				if !ok {
					break
				}
				if !n.After(t0) || !s.Matches(n) {
					t.Fatalf("%s in %s: Next(%s) = %s", expr, zone, t0, n)
				}
				forward = append(forward, n)
				t0 = n
			}
			if len(forward) < 2 {
				continue
			}
			last := forward[len(forward)-1]
			var backward []time.Time
			for t0 := last; len(backward) < len(forward); {
				p, ok := s.Prev(t0)
				if !ok {
					t.Fatalf("%s in %s: Prev(%s) found nothing", expr, zone, t0)
				}
				backward = append(backward, p)
				t0 = p.Add(-time.Second)
			}
			slices.Reverse(backward)
			if !slices.EqualFunc(forward, backward, time.Time.Equal) {
				t.Fatalf("%s in %s: forward and backward walks differ", expr, zone)
			}
			between := s.Between(from, last)
			if !slices.EqualFunc(forward, between, time.Time.Equal) {
				t.Fatalf("%s in %s: Between differs from the walk", expr, zone)
			}
		}
	}
}

// Preview equals the per-instant walk for an expression naming all 24 hours, and everywhere in a
// zone without changes.
func TestPropertyPreviewAgreesWithNext(t *testing.T) {
	check := func(s *Schedule, from time.Time, count int) {
		listed, err := s.Preview(from, count)
		if err != nil {
			t.Fatal(err)
		}
		t0 := from
		for i, l := range listed {
			n, ok := s.Next(t0)
			if !ok || !n.Equal(l) {
				t.Fatalf("%s in %s: preview[%d] = %s, Next = %s", s.expr, s.loc, i, l, n)
			}
			t0 = n
		}
	}
	year := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, zone := range propertyZones {
		loc := mustLoad(t, zone)
		for _, c := range append(transitions(loc, year, year.AddDate(1, 0, 0)), year) {
			for _, expr := range []string{"30 * * * *", "0 * * * *", "*/20 * * * *", "0 */1 * * *", "15 */10 * * * *"} {
				check(NewIn(mustParse(t, expr), loc), c.Add(-48*time.Hour), PreviewMaxCount)
			}
		}
	}
	for _, expr := range minuteExpressions {
		for _, zone := range []string{"UTC", "Asia/Kolkata"} {
			check(NewIn(mustParse(t, expr), mustLoad(t, zone)), year, PreviewMaxCount)
		}
	}
}

func mustParse(t testing.TB, expr string) *Expression {
	t.Helper()
	e, err := Parse(expr)
	if err != nil {
		t.Fatal(err)
	}
	return e
}
