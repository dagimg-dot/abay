package cron

import (
	"testing"
	"time"
)

func mustNew(t testing.TB, expr, tz string) *Schedule {
	t.Helper()
	s, err := New(expr, tz)
	if err != nil {
		t.Fatalf("New(%q, %q): %v", expr, tz, err)
	}
	return s
}

func TestMatches(t *testing.T) {
	tests := []struct {
		name, expr, zone, at string
		want                 bool
	}{
		{"every minute on the minute", "* * * * *", "UTC", "2026-06-10T12:34:00Z", true},
		{"every minute off the minute", "* * * * *", "UTC", "2026-06-10T12:34:01Z", false},
		{"sub-second part ignored", "* * * * *", "UTC", "2026-06-10T12:34:00.900Z", true},
		{"6-field seconds", "30 30 3 * * *", "UTC", "2026-06-10T03:30:30Z", true},
		{"zone applied", "0 3 * * *", "America/Chicago", "2026-03-01T09:00:00Z", true},
		{"zone applied, UTC 03:00 is not Chicago 03:00", "0 3 * * *", "America/Chicago", "2026-03-01T03:00:00Z", false},
		{"fixed offset zone", "30 9 * * *", "+05:30", "2026-06-10T04:00:00Z", true},

		// Day rules. 2026-06-10 is a Wednesday, 2026-06-30 a Tuesday, 2026-02-28 a Saturday.
		{"weekday name", "0 0 * * WED", "UTC", "2026-06-10T00:00:00Z", true},
		{"7 is Sunday", "0 0 * * 7", "UTC", "2026-06-14T00:00:00Z", true},
		{"both restricted: day of month matches", "0 0 10 * MON", "UTC", "2026-06-10T00:00:00Z", true},
		{"both restricted: weekday matches", "0 0 1 * WED", "UTC", "2026-06-10T00:00:00Z", true},
		{"both restricted: neither matches", "0 0 1 * MON", "UTC", "2026-06-10T00:00:00Z", false},
		{"day of week unrestricted: day of month decides", "0 0 1 * *", "UTC", "2026-06-10T00:00:00Z", false},
		{"? is unrestricted", "0 0 10 * ?", "UTC", "2026-06-10T00:00:00Z", true},
		// Only `*` and `?` leave a day field unrestricted, as in cron-parser. A range that covers every
		// day restricts it, so either field may match, and here one always does.
		{"1-31 is restricted", "0 0 1-31 * MON", "UTC", "2026-06-10T00:00:00Z", true},
		{"*/1 on day of month is restricted", "0 0 */1 * MON", "UTC", "2026-06-10T00:00:00Z", true},
		{"0-6 is restricted", "0 0 1 * 0-6", "UTC", "2026-06-10T00:00:00Z", true},
		{"0-7 is restricted", "0 0 1 * 0-7", "UTC", "2026-06-10T00:00:00Z", true},
		{"*/1 on day of week is restricted", "0 0 1 * */1", "UTC", "2026-06-10T00:00:00Z", true},
		{"* on day of month is unrestricted", "0 0 * * MON", "UTC", "2026-06-10T00:00:00Z", false},
		{"? on day of month is unrestricted", "0 0 ? * MON", "UTC", "2026-06-10T00:00:00Z", false},
		{"step on day of month is restricted", "0 0 */2 * MON", "UTC", "2026-06-10T00:00:00Z", false},
		{"step on day of month is restricted, odd day", "0 0 */2 * MON", "UTC", "2026-06-11T00:00:00Z", true},
		{"L last day", "0 0 L * *", "UTC", "2026-06-30T00:00:00Z", true},
		{"L not last day", "0 0 L * *", "UTC", "2026-06-29T00:00:00Z", false},
		{"L in February of a leap year", "0 0 L 2 *", "UTC", "2028-02-29T00:00:00Z", true},
		{"LW when last day is Saturday", "0 0 LW * *", "UTC", "2026-02-27T00:00:00Z", true},
		{"LW not on the Saturday", "0 0 LW * *", "UTC", "2026-02-28T00:00:00Z", false},
		{"15W on a Monday when 15th is Sunday", "0 0 15W * *", "UTC", "2026-03-16T00:00:00Z", true},
		{"1W when the 1st is Saturday goes to Monday the 3rd", "0 0 1W * *", "UTC", "2025-11-03T00:00:00Z", true},
		{"31W when the 31st is Sunday goes to Friday the 29th", "0 0 31W * *", "UTC", "2026-05-29T00:00:00Z", true},
		{"31W never fires in a 30-day month", "0 0 31W * *", "UTC", "2026-06-30T00:00:00Z", false},
		{"5L last Friday", "0 0 * * 5L", "UTC", "2026-06-26T00:00:00Z", true},
		{"5L not the last Friday", "0 0 * * 5L", "UTC", "2026-06-19T00:00:00Z", false},
		{"1#2 second Monday", "0 0 * * 1#2", "UTC", "2026-06-08T00:00:00Z", true},
		{"1#2 not the first Monday", "0 0 * * 1#2", "UTC", "2026-06-01T00:00:00Z", false},
		{"sun#1 first Sunday", "0 0 * * sun#1", "UTC", "2026-03-01T00:00:00Z", true},

		// New York springs forward at 02:00 EST on 2026-03-08: 02:00-02:59 local does not exist.
		{"NY spring: 01:59 EST exists", "59 1 * * *", "America/New_York", "2026-03-08T06:59:00Z", true},
		{"NY spring: 03:30 EDT is not 02:30", "30 2 * * *", "America/New_York", "2026-03-08T07:30:00Z", false},
		{"NY spring: 03:30 EDT matches 03:30", "30 3 * * *", "America/New_York", "2026-03-08T07:30:00Z", true},
		// New York goes back at 02:00 EDT on 2026-11-01: 01:00-01:59 local happens twice.
		{"NY fall: first 01:30, time of day", "30 1 * * *", "America/New_York", "2026-11-01T05:30:00Z", true},
		{"NY fall: second 01:30, time of day", "30 1 * * *", "America/New_York", "2026-11-01T06:30:00Z", false},
		{"NY fall: second 01:30, every hour", "30 * * * *", "America/New_York", "2026-11-01T06:30:00Z", true},
		{"NY fall: second 01:30, run of minutes over hours", "*/5 0-3 * * *", "America/New_York", "2026-11-01T06:30:00Z", true},
		{"NY fall: second 01:00, two minutes in two hours", "0,30 1,13 * * *", "America/New_York", "2026-11-01T06:00:00Z", true},
		{"NY fall: second 01:00, two minutes in one hour", "0,30 1 * * *", "America/New_York", "2026-11-01T06:00:00Z", false},
		{"NY fall: second 01:30, one minute in four hours", "30 0-3 * * *", "America/New_York", "2026-11-01T06:30:00Z", false},
		{"NY fall: 02:00 EST after the second copy", "0 2 * * *", "America/New_York", "2026-11-01T07:00:00Z", true},

		// Sydney (southern hemisphere) goes back at 03:00 AEDT on 2026-04-05 and springs forward at
		// 02:00 AEST on 2026-10-04.
		{"Sydney fall: first 02:30", "30 2 * * *", "Australia/Sydney", "2026-04-04T15:30:00Z", true},
		{"Sydney fall: second 02:30, time of day", "30 2 * * *", "Australia/Sydney", "2026-04-04T16:30:00Z", false},
		{"Sydney fall: second 02:30, every hour", "30 * * * *", "Australia/Sydney", "2026-04-04T16:30:00Z", true},
		{"Sydney spring: 03:30 AEDT is not 02:30", "30 2 * * *", "Australia/Sydney", "2026-10-03T16:30:00Z", false},
		{"Sydney spring: 03:30 AEDT", "30 3 * * *", "Australia/Sydney", "2026-10-03T16:30:00Z", true},

		// Lord Howe goes back half an hour at 02:00 on 2026-04-05 and forward half an hour at 02:00 on
		// 2026-10-04.
		{"Lord Howe fall: first 01:50", "50 1 * * *", "Australia/Lord_Howe", "2026-04-04T14:50:00Z", true},
		{"Lord Howe fall: second 01:50, time of day", "50 1 * * *", "Australia/Lord_Howe", "2026-04-04T15:20:00Z", false},
		{"Lord Howe fall: second 01:50, run", "*/10 0-3 * * *", "Australia/Lord_Howe", "2026-04-04T15:20:00Z", true},
		{"Lord Howe fall: 01:20 is only shown once", "20 1 * * *", "Australia/Lord_Howe", "2026-04-04T14:20:00Z", true},
		{"Lord Howe spring: 02:30 exists", "30 2 * * *", "Australia/Lord_Howe", "2026-10-03T15:30:00Z", true},
		{"Lord Howe spring: 02:15 skipped", "15 2 * * *", "Australia/Lord_Howe", "2026-10-03T15:15:00Z", false},

		// Troll goes back two hours at 01:00 UTC on 2026-10-25.
		{"Troll fall: first 02:30", "30 2 * * *", "Antarctica/Troll", "2026-10-25T00:30:00Z", true},
		{"Troll fall: second 02:30, time of day", "30 2 * * *", "Antarctica/Troll", "2026-10-25T02:30:00Z", false},
		{"Troll fall: second 02:30, run", "*/30 0-4 * * *", "Antarctica/Troll", "2026-10-25T02:30:00Z", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := mustNew(t, tt.expr, tt.zone)
			if got := s.Matches(ts(t, tt.at)); got != tt.want {
				t.Errorf("Matches(%s) = %v, want %v", tt.at, got, tt.want)
			}
		})
	}
}

func TestQueries(t *testing.T) {
	tests := []struct {
		name, expr, zone, at string
		next, prev           string // "" when none
	}{
		{"next is strictly after", "0 3 * * *", "UTC", "2026-03-01T03:00:00Z", "2026-03-02T03:00:00Z", "2026-03-01T03:00:00Z"},
		{"sub-second reference", "* * * * * *", "UTC", "2026-03-01T03:00:00.5Z", "2026-03-01T03:00:01Z", "2026-03-01T03:00:00Z"},
		{"month skip", "0 0 1 1 *", "UTC", "2026-03-01T00:00:00Z", "2027-01-01T00:00:00Z", "2026-01-01T00:00:00Z"},
		{"leap day", "0 0 29 2 *", "UTC", "2026-03-01T00:00:00Z", "2028-02-29T00:00:00Z", "2024-02-29T00:00:00Z"},
		{"leap day across a skipped century", "0 0 29 2 *", "UTC", "2097-01-01T00:00:00Z", "2104-02-29T00:00:00Z", "2096-02-29T00:00:00Z"},
		{"fifth Friday of February", "0 0 * 2 5#5", "UTC", "2026-01-01T00:00:00Z", "2036-02-29T00:00:00Z", "2008-02-29T00:00:00Z"},
		{"NY spring: 02:30 is skipped that night", "30 2 * * *", "America/New_York", "2026-03-07T08:00:00Z", "2026-03-09T06:30:00Z", "2026-03-07T07:30:00Z"},
		{"NY fall: second copy passed over", "30 1 * * *", "America/New_York", "2026-11-01T05:30:00Z", "2026-11-02T06:30:00Z", "2026-11-01T05:30:00Z"},
		{"NY fall: second copy kept", "30 * * * *", "America/New_York", "2026-11-01T05:30:00Z", "2026-11-01T06:30:00Z", "2026-11-01T05:30:00Z"},
		{"NY fall: prev from inside the second copy", "30 1 * * *", "America/New_York", "2026-11-01T06:45:00Z", "2026-11-02T06:30:00Z", "2026-11-01T05:30:00Z"},
		{"Havana: midnight hour skipped", "30 0 * * *", "America/Havana", "2026-03-07T06:00:00Z", "2026-03-09T04:30:00Z", "2026-03-07T05:30:00Z"},
		{"Lord Howe: half-hour second copy kept", "*/10 0-3 * * *", "Australia/Lord_Howe", "2026-04-04T14:55:00Z", "2026-04-04T15:00:00Z", "2026-04-04T14:50:00Z"},
		{"Troll: two-hour second copy passed over", "30 2 * * *", "Antarctica/Troll", "2026-10-25T00:30:00Z", "2026-10-26T02:30:00Z", "2026-10-25T00:30:00Z"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := mustNew(t, tt.expr, tt.zone)
			at := ts(t, tt.at)
			check := func(what string, got time.Time, ok bool, want string) {
				t.Helper()
				if want == "" {
					if ok {
						t.Errorf("%s = %s, want none", what, got.Format(time.RFC3339))
					}
					return
				}
				if !ok || !got.Equal(ts(t, want)) {
					t.Errorf("%s = %s %v, want %s", what, got.Format(time.RFC3339), ok, want)
				}
				if got.Location() != time.UTC {
					t.Errorf("%s not in UTC", what)
				}
			}
			n, ok := s.Next(at)
			check("Next", n, ok, tt.next)
			p, ok := s.Prev(at)
			check("Prev", p, ok, tt.prev)
		})
	}
}

func TestNeverAgain(t *testing.T) {
	// A weekday OR an impossible day: fires on February Mondays only.
	s := mustNew(t, "0 0 30 2 1", "UTC")
	n, ok := s.Next(ts(t, "2026-06-10T00:00:00Z"))
	if !ok || !n.Equal(ts(t, "2027-02-01T00:00:00Z")) {
		t.Errorf("Next = %v %v", n, ok)
	}
	// A search that finds nothing within its bound answers false rather than looping.
	s = mustNew(t, "0 0 29 2 *", "UTC")
	if _, ok := s.unix(s.nextFrom(ts(t, "2026-03-01T00:00:00Z").Unix(), ts(t, "2027-03-01T00:00:00Z").Unix())); ok {
		t.Error("nextFrom found a leap day in a year without one")
	}
	if _, ok := s.unix(s.prevFrom(ts(t, "2027-03-01T00:00:00Z").Unix(), ts(t, "2026-03-01T00:00:00Z").Unix())); ok {
		t.Error("prevFrom found a leap day in a year without one")
	}
}

func TestLatestBetweenFirstInMinute(t *testing.T) {
	s := mustNew(t, "0,59 1,2 * * * *", "UTC")

	got := s.Between(ts(t, "2026-01-01T12:01:00Z"), ts(t, "2026-01-01T12:02:59Z"))
	want := []string{"2026-01-01T12:01:59Z", "2026-01-01T12:02:00Z", "2026-01-01T12:02:59Z"}
	if len(got) != len(want) {
		t.Fatalf("Between = %v", got)
	}
	for i := range want {
		if !got[i].Equal(ts(t, want[i])) {
			t.Errorf("Between[%d] = %s, want %s", i, got[i], want[i])
		}
	}

	if l, ok := s.Latest(ts(t, "2026-01-01T12:01:00Z"), ts(t, "2026-01-01T12:02:30Z")); !ok || !l.Equal(ts(t, "2026-01-01T12:02:00Z")) {
		t.Errorf("Latest = %v %v", l, ok)
	}
	if _, ok := s.Latest(ts(t, "2026-01-01T12:02:00Z"), ts(t, "2026-01-01T12:02:30Z")); ok {
		t.Error("Latest must exclude its lower bound")
	}
	if f, ok := s.FirstInMinute(ts(t, "2026-01-01T12:02:59.5Z")); !ok || !f.Equal(ts(t, "2026-01-01T12:02:00Z")) {
		t.Errorf("FirstInMinute = %v %v", f, ok)
	}
	if _, ok := s.FirstInMinute(ts(t, "2026-01-01T12:03:10Z")); ok {
		t.Error("FirstInMinute found an occurrence in a minute without one")
	}

	// FirstInMinute works in UTC minutes even in a zone with a half-hour offset.
	ist := mustNew(t, "*/20 * * * * *", "Asia/Kolkata")
	if f, ok := ist.FirstInMinute(ts(t, "2026-01-01T12:02:45Z")); !ok || !f.Equal(ts(t, "2026-01-01T12:02:00Z")) {
		t.Errorf("FirstInMinute in Kolkata = %v %v", f, ok)
	}
}
