package cron

import (
	"errors"
	"testing"
	"time"
)

func ts(t testing.TB, s string) time.Time {
	t.Helper()
	v, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func mustLoad(t testing.TB, name string) *time.Location {
	t.Helper()
	loc, err := LoadLocation(name)
	if err != nil {
		t.Fatal(err)
	}
	return loc
}

// Ported from scheduleTest.ts "schedule() still accepts the time zone spellings that already
// worked", "schedule() reads a falsy time zone as none given", "schedule() rejects a time zone
// postgres-style cron parsing does not validate", and scheduleReadTest.ts "should reject an
// unusable time zone".
func TestLoadLocation(t *testing.T) {
	ref := ts(t, "2026-07-01T12:00:00Z")
	accepted := []struct {
		name   string
		offset int // at ref
	}{
		{"", 0},
		{"UTC", 0},
		{"utc", 0},
		{"GMT", 0},
		{"America/New_York", -4 * 3600},
		{"EST5EDT", -4 * 3600},
		{"+05:30", 5*3600 + 1800},
		{"-0800", -8 * 3600},
		{"+09", 9 * 3600},
		{"UTC+3", 3 * 3600},
		{"utc-05:30", -(5*3600 + 1800)},
		{"Etc/GMT+3", -3 * 3600},
		{"Australia/Lord_Howe", 10*3600 + 1800},
		{"Antarctica/Troll", 2 * 3600},
	}
	for _, tt := range accepted {
		loc, err := LoadLocation(tt.name)
		if err != nil {
			t.Errorf("LoadLocation(%q): %v", tt.name, err)
			continue
		}
		if _, off := ref.In(loc).Zone(); off != tt.offset {
			t.Errorf("LoadLocation(%q) offset = %d, want %d", tt.name, off, tt.offset)
		}
	}

	for _, name := range []string{"America/New_Yrok", "Mars/Phobos", "Not/AZone", "Local", "local", "system", "+25:00", "UTC+24", "../etc/passwd"} {
		_, err := LoadLocation(name)
		if !errors.Is(err, ErrUnknownTimeZone) {
			t.Errorf("LoadLocation(%q) = %v, want ErrUnknownTimeZone", name, err)
		}
	}

	_, err := LoadLocation("Mars/Phobos")
	if err == nil || err.Error() != `Unknown or unsupported time zone: "Mars/Phobos"` {
		t.Errorf("message = %v", err)
	}
}

// Ported from scheduleTest.ts "schedule() reports a bad cron expression as a cron error even when the
// time zone is also bad": the expression is judged before the zone.
func TestNewChecksExpressionBeforeZone(t *testing.T) {
	_, err := New("not a cron", "Mars/Phobos")
	var pe *ParseError
	if !errors.As(err, &pe) {
		t.Errorf("New(bad, bad) = %v, want a ParseError", err)
	}
	_, err = New("* * * * *", "Mars/Phobos")
	if !errors.Is(err, ErrUnknownTimeZone) {
		t.Errorf("New(good, bad) = %v, want ErrUnknownTimeZone", err)
	}
}

func TestRepeatedSpan(t *testing.T) {
	tests := []struct {
		zone       string
		at         string // an instant inside the second copy
		start, end string
	}{
		// New York goes back from 02:00 EDT to 01:00 EST.
		{"America/New_York", "2026-11-01T06:30:00Z", "2026-11-01T06:00:00Z", "2026-11-01T07:00:00Z"},
		// Sydney goes back from 03:00 AEDT to 02:00 AEST.
		{"Australia/Sydney", "2026-04-04T16:59:59Z", "2026-04-04T16:00:00Z", "2026-04-04T17:00:00Z"},
		// Lord Howe goes back half an hour, from 02:00 to 01:30.
		{"Australia/Lord_Howe", "2026-04-04T15:20:00Z", "2026-04-04T15:00:00Z", "2026-04-04T15:30:00Z"},
		// Troll goes back two hours, from 03:00 +02 to 01:00 +00.
		{"Antarctica/Troll", "2026-10-25T02:30:00Z", "2026-10-25T01:00:00Z", "2026-10-25T03:00:00Z"},
	}
	for _, tt := range tests {
		loc := mustLoad(t, tt.zone)
		at := ts(t, tt.at).Unix()
		start, end, ok := repeatedSpan(loc, periodAt(loc, at))
		if !ok || start != ts(t, tt.start).Unix() || end != ts(t, tt.end).Unix() {
			t.Errorf("%s: span = [%s, %s) %v, want [%s, %s)", tt.zone,
				time.Unix(start, 0).UTC().Format(time.RFC3339), time.Unix(end, 0).UTC().Format(time.RFC3339), ok, tt.start, tt.end)
		}
		// The first second after the second copy is in the same period but past the span.
		if start, end, ok := repeatedSpan(loc, periodAt(loc, ts(t, tt.end).Unix())); ok && ts(t, tt.end).Unix() < end {
			t.Errorf("%s: %s is still reported inside [%d, %d)", tt.zone, tt.end, start, end)
		}
	}

	// Spring forward repeats nothing.
	for _, tt := range []struct{ zone, at string }{
		{"America/New_York", "2026-03-08T07:30:00Z"},
		{"Australia/Sydney", "2026-10-03T16:30:00Z"},
		{"Australia/Lord_Howe", "2026-10-03T15:40:00Z"},
		{"UTC", "2026-03-08T07:30:00Z"},
	} {
		loc := mustLoad(t, tt.zone)
		if _, _, ok := repeatedSpan(loc, periodAt(loc, ts(t, tt.at).Unix())); ok {
			t.Errorf("%s at %s: unexpected repeated span", tt.zone, tt.at)
		}
	}
}

// Past a zone's last listed transition Go computes zones from the TZ rule string, and from 2040 on
// its ZoneBounds can answer with an end at or before the instant asked about. periodAt must still
// return bounds around the instant, never skip an offset change, and keep periods months long.
func TestPeriodsPastListedTransitions(t *testing.T) {
	for _, zone := range []string{"America/New_York", "Australia/Lord_Howe", "Antarctica/Troll", "Europe/London"} {
		loc := mustLoad(t, zone)
		x := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC).Unix()
		stop := time.Date(2060, 1, 1, 0, 0, 0, 0, time.UTC).Unix()
		n := 0
		for x < stop {
			p := periodAt(loc, x)
			if p.start > x || p.end <= x {
				t.Fatalf("%s: bounds [%d, %d) do not hold %d", zone, p.start, p.end, x)
			}
			end := min(p.end, stop)
			for u := x; u < end; u += 1800 {
				if offsetAt(loc, u) != p.off {
					t.Fatalf("%s: period from %s skips the change before %s", zone, time.Unix(x, 0).UTC(), time.Unix(u, 0).UTC())
				}
			}
			if offsetAt(loc, end-1) != p.off {
				t.Fatalf("%s: period ends after a change", zone)
			}
			n++
			x = end
		}
		if n > 4*30 {
			t.Errorf("%s: %d periods in 30 years", zone, n)
		}
	}
}

func TestCivilDays(t *testing.T) {
	for _, d := range []string{"1970-01-01", "2000-02-29", "1900-03-01", "2026-03-08", "1969-12-31", "0001-01-01", "2400-02-29"} {
		tm, err := time.Parse("2006-01-02", d)
		if err != nil {
			t.Fatal(err)
		}
		days := floorDiv(tm.Unix(), secondsPerDay)
		if got := daysFromCivil(int64(tm.Year()), int(tm.Month()), tm.Day()); got != days {
			t.Errorf("daysFromCivil(%s) = %d, want %d", d, got, days)
		}
		y, m, dd := civilFromDays(days)
		if y != int64(tm.Year()) || m != int(tm.Month()) || dd != tm.Day() {
			t.Errorf("civilFromDays(%d) = %d-%d-%d, want %s", days, y, m, dd, d)
		}
		if weekdayOfDays(days) != int(tm.Weekday()) {
			t.Errorf("weekday of %s = %d, want %d", d, weekdayOfDays(days), tm.Weekday())
		}
	}
}
