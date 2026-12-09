package rrule

// Evaluation beyond the RFC's own examples: daylight saving transitions, leap years, BYSETPOS,
// negative month days, the elapsed-time frequencies with filters, and agreement between the
// queries.

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

// listed returns every occurrence in (from, to] as RFC 3339 instants.
func listed(t *testing.T, r *Rule, from, to time.Time) []string {
	t.Helper()
	got, err := r.Between(from, to)
	if err != nil {
		t.Fatalf("Between: %v", err)
	}
	out := []string{}
	for _, u := range got {
		out = append(out, u.Format(time.RFC3339))
	}
	return out
}

func TestDaylightSaving(t *testing.T) {
	tests := []struct {
		name, expr, tz string
		from, to       string
		want           []string
	}{
		// RFC 5545 3.3.10: a generated local time the clocks skip is no occurrence. abay's cron does
		// the same with `30 2 * * *`.
		{"New York spring forward skips 02:30", "FREQ=DAILY;BYHOUR=2;BYMINUTE=30", "America/New_York",
			"2026-03-07T00:00:00Z", "2026-03-10T00:00:00Z",
			[]string{"2026-03-07T07:30:00Z", "2026-03-09T06:30:00Z"}},
		// RFC 5545 3.3.5: a DTSTART the clocks skip is read with the offset before the gap, so it
		// moves forward by the gap. The days after keep the time it names.
		{"New York DTSTART in the gap", "DTSTART;TZID=America/New_York:20260308T023000\nRRULE:FREQ=DAILY;COUNT=3", "UTC",
			"2026-03-01T00:00:00Z", "2026-03-31T00:00:00Z",
			[]string{"2026-03-08T07:30:00Z", "2026-03-09T06:30:00Z", "2026-03-10T06:30:00Z"}},
		// A local time the clocks show twice is its first instant (3.3.5), once.
		{"New York fall back keeps the first 01:30", "FREQ=DAILY;BYHOUR=1;BYMINUTE=30", "America/New_York",
			"2026-10-31T00:00:00Z", "2026-11-03T00:00:00Z",
			[]string{"2026-10-31T05:30:00Z", "2026-11-01T05:30:00Z", "2026-11-02T06:30:00Z"}},
		// HOURLY counts elapsed hours (pg-boss docs/api/scheduling.md), so the repeated hour is two
		// occurrences, both 01:00 by the clock.
		{"New York hourly through the fall back", "DTSTART;TZID=America/New_York:20261101T000000\nRRULE:FREQ=HOURLY;COUNT=4", "UTC",
			"2026-11-01T00:00:00Z", "2026-11-02T00:00:00Z",
			[]string{"2026-11-01T04:00:00Z", "2026-11-01T05:00:00Z", "2026-11-01T06:00:00Z", "2026-11-01T07:00:00Z"}},
		{"New York hourly limited to 01:00 matches both copies", "FREQ=HOURLY;BYHOUR=1", "America/New_York",
			"2026-11-01T00:00:00Z", "2026-11-02T12:00:00Z",
			[]string{"2026-11-01T05:00:00Z", "2026-11-01T06:00:00Z", "2026-11-02T06:00:00Z"}},
		{"New York hourly through the spring forward", "DTSTART;TZID=America/New_York:20260308T000000\nRRULE:FREQ=HOURLY;COUNT=4", "UTC",
			"2026-03-08T00:00:00Z", "2026-03-09T00:00:00Z",
			[]string{"2026-03-08T05:00:00Z", "2026-03-08T06:00:00Z", "2026-03-08T07:00:00Z", "2026-03-08T08:00:00Z"}},
		{"London spring forward skips 01:30", "FREQ=DAILY;BYHOUR=1;BYMINUTE=30", "Europe/London",
			"2026-03-28T00:00:00Z", "2026-03-31T00:00:00Z",
			[]string{"2026-03-28T01:30:00Z", "2026-03-30T00:30:00Z"}},
		{"London fall back keeps the first 01:30", "FREQ=DAILY;BYHOUR=1;BYMINUTE=30", "Europe/London",
			"2026-10-24T00:00:00Z", "2026-10-27T00:00:00Z",
			[]string{"2026-10-24T00:30:00Z", "2026-10-25T00:30:00Z", "2026-10-26T01:30:00Z"}},
		{"London daily at nine across both changes", "DTSTART;TZID=Europe/London:20260327T090000\nRRULE:FREQ=WEEKLY;BYDAY=FR,MO;COUNT=4", "UTC",
			"2026-03-01T00:00:00Z", "2026-12-31T00:00:00Z",
			[]string{"2026-03-27T09:00:00Z", "2026-03-30T08:00:00Z", "2026-04-03T08:00:00Z", "2026-04-06T08:00:00Z"}},
		// An RDATE or EXDATE in the gap is read as DTSTART is.
		{"New York RDATE in the gap", "DTSTART;TZID=America/New_York:20260301T120000\nRRULE:FREQ=MONTHLY;COUNT=1\nRDATE;TZID=America/New_York:20260308T023000", "UTC",
			"2026-03-01T00:00:00Z", "2026-03-31T00:00:00Z",
			[]string{"2026-03-01T17:00:00Z", "2026-03-08T07:30:00Z"}},
		{"New York EXDATE on the first 01:30", "DTSTART;TZID=America/New_York:20261030T013000\nRRULE:FREQ=DAILY;COUNT=4\nEXDATE;TZID=America/New_York:20261101T013000", "UTC",
			"2026-10-29T00:00:00Z", "2026-11-05T00:00:00Z",
			[]string{"2026-10-30T05:30:00Z", "2026-10-31T05:30:00Z", "2026-11-02T06:30:00Z"}},
		// A floating UNTIL is read in the rule's zone.
		{"floating UNTIL", "DTSTART:20260101T090000\nRRULE:FREQ=DAILY;UNTIL=20260103T090000", "America/New_York",
			"2025-12-31T00:00:00Z", "2026-01-31T00:00:00Z",
			[]string{"2026-01-01T14:00:00Z", "2026-01-02T14:00:00Z", "2026-01-03T14:00:00Z"}},
		// A UTC DTSTART names an instant; its local time in the schedule's zone is what repeats
		// (pg-boss docs: DTSTART decides the zone only when it names one).
		{"UTC DTSTART repeats its local time", "DTSTART:20260101T140000Z\nRRULE:FREQ=MONTHLY;COUNT=7", "America/New_York",
			"2025-12-31T00:00:00Z", "2026-12-31T00:00:00Z",
			[]string{"2026-01-01T14:00:00Z", "2026-02-01T14:00:00Z", "2026-03-01T14:00:00Z", "2026-04-01T13:00:00Z",
				"2026-05-01T13:00:00Z", "2026-06-01T13:00:00Z", "2026-07-01T13:00:00Z"}},
		// A DATE DTSTART: each occurrence is the start of its day.
		{"DATE DTSTART", "DTSTART;VALUE=DATE:20260307\nRRULE:FREQ=DAILY;COUNT=3", "America/New_York",
			"2026-03-01T00:00:00Z", "2026-03-31T00:00:00Z",
			[]string{"2026-03-07T05:00:00Z", "2026-03-08T05:00:00Z", "2026-03-09T04:00:00Z"}},
	}
	for _, tt := range tests {
		got := listed(t, mustNew(t, tt.expr, tt.tz), ts(tt.from), ts(tt.to))
		if strings.Join(got, " ") != strings.Join(tt.want, " ") {
			t.Errorf("%s:\n got %v\nwant %v", tt.name, got, tt.want)
		}
	}
}

func TestLeapYears(t *testing.T) {
	tests := []struct {
		name, expr string
		want       []string
	}{
		{"February 29 yearly", "DTSTART:20240229T120000Z\nRRULE:FREQ=YEARLY",
			[]string{"2024-02-29T12:00:00Z", "2028-02-29T12:00:00Z", "2032-02-29T12:00:00Z", "2036-02-29T12:00:00Z"}},
		{"February 29 by BYMONTHDAY", "DTSTART:20230101T120000Z\nRRULE:FREQ=YEARLY;BYMONTH=2;BYMONTHDAY=29",
			[]string{"2024-02-29T12:00:00Z", "2028-02-29T12:00:00Z", "2032-02-29T12:00:00Z", "2036-02-29T12:00:00Z"}},
		{"day 366", "DTSTART:20230101T120000Z\nRRULE:FREQ=YEARLY;BYYEARDAY=366",
			[]string{"2024-12-31T12:00:00Z", "2028-12-31T12:00:00Z", "2032-12-31T12:00:00Z", "2036-12-31T12:00:00Z"}},
		{"last day of the year", "DTSTART:20230101T120000Z\nRRULE:FREQ=YEARLY;BYYEARDAY=-1",
			[]string{"2023-12-31T12:00:00Z", "2024-12-31T12:00:00Z", "2025-12-31T12:00:00Z", "2026-12-31T12:00:00Z"}},
		{"last day of February", "DTSTART:20230101T120000Z\nRRULE:FREQ=MONTHLY;BYMONTH=2;BYMONTHDAY=-1",
			[]string{"2023-02-28T12:00:00Z", "2024-02-29T12:00:00Z", "2025-02-28T12:00:00Z", "2026-02-28T12:00:00Z"}},
		{"2100 is not a leap year", "DTSTART:20960229T120000Z\nRRULE:FREQ=YEARLY;INTERVAL=4",
			[]string{"2096-02-29T12:00:00Z", "2104-02-29T12:00:00Z", "2108-02-29T12:00:00Z", "2112-02-29T12:00:00Z"}},
		{"2000 is", "DTSTART:19960229T120000Z\nRRULE:FREQ=YEARLY;INTERVAL=4",
			[]string{"1996-02-29T12:00:00Z", "2000-02-29T12:00:00Z", "2004-02-29T12:00:00Z", "2008-02-29T12:00:00Z"}},
	}
	for _, tt := range tests {
		r := mustNew(t, tt.expr, "UTC")
		var got []string
		at := time.Unix(r.start-1, 0)
		for range tt.want {
			u, ok, err := r.Next(at)
			if err != nil || !ok {
				t.Fatalf("%s: Next(%v) = %v %v", tt.name, at, ok, err)
			}
			got = append(got, u.Format(time.RFC3339))
			at = u
		}
		if strings.Join(got, " ") != strings.Join(tt.want, " ") {
			t.Errorf("%s:\n got %v\nwant %v", tt.name, got, tt.want)
		}
	}
}

func TestMoreRules(t *testing.T) {
	tests := []struct {
		name, expr, tz string
		from           time.Time
		want           []string
	}{
		{"last workday of the month", "FREQ=MONTHLY;BYDAY=MO,TU,WE,TH,FR;BYSETPOS=-1;BYHOUR=17", "UTC", ts("2026-01-01T00:00:00Z"),
			[]string{"2026-01-30T17:00:00Z", "2026-02-27T17:00:00Z", "2026-03-31T17:00:00Z", "2026-04-30T17:00:00Z", "2026-05-29T17:00:00Z"}},
		{"first and last of three times a day", "FREQ=DAILY;BYHOUR=8,12,18;BYSETPOS=1,-1", "UTC", ts("2026-01-01T00:00:00Z"),
			[]string{"2026-01-01T08:00:00Z", "2026-01-01T18:00:00Z", "2026-01-02T08:00:00Z", "2026-01-02T18:00:00Z"}},
		{"BYSETPOS in an hour", "FREQ=HOURLY;BYMINUTE=0,15,30,45;BYSETPOS=-1", "UTC", ts("2026-01-01T00:00:00Z"),
			[]string{"2026-01-01T00:45:00Z", "2026-01-01T01:45:00Z", "2026-01-01T02:45:00Z"}},
		{"negative month days", "FREQ=MONTHLY;BYMONTHDAY=-1,-2", "UTC", ts("2026-01-01T00:00:00Z"),
			[]string{"2026-01-30T00:00:00Z", "2026-01-31T00:00:00Z", "2026-02-27T00:00:00Z", "2026-02-28T00:00:00Z"}},
		{"secondly on the first of the month", "FREQ=SECONDLY;BYMONTHDAY=1", "UTC", ts("2026-09-09T12:00:00Z"),
			[]string{"2026-10-01T00:00:00Z", "2026-10-01T00:00:01Z", "2026-10-01T00:00:02Z"}},
		{"minutely at nine and half past", "FREQ=MINUTELY;BYHOUR=9;BYMINUTE=0,30", "Europe/London", ts("2026-07-01T09:00:00Z"),
			[]string{"2026-07-02T08:00:00Z", "2026-07-02T08:30:00Z", "2026-07-03T08:00:00Z"}},
		{"secondly at second 30", "FREQ=SECONDLY;BYSECOND=30", "UTC", ts("2026-07-01T09:00:00Z"),
			[]string{"2026-07-01T09:00:30Z", "2026-07-01T09:01:30Z", "2026-07-01T09:02:30Z"}},
		{"weekdays by limit on HOURLY", "FREQ=HOURLY;INTERVAL=12;BYDAY=SA", "UTC", ts("2026-07-01T00:00:00Z"),
			[]string{"2026-07-04T00:00:00Z", "2026-07-04T12:00:00Z", "2026-07-11T00:00:00Z"}},
		{"week 1 reaches back into December", "DTSTART:20250101T000000Z\nRRULE:FREQ=YEARLY;BYWEEKNO=1;BYDAY=MO", "UTC", ts("2025-01-01T00:00:00Z"),
			[]string{"2025-12-29T00:00:00Z", "2027-01-04T00:00:00Z", "2028-01-03T00:00:00Z"}},
		{"week 53", "DTSTART:20200101T000000Z\nRRULE:FREQ=YEARLY;BYWEEKNO=53;BYDAY=TH", "UTC", ts("2020-01-01T00:00:00Z"),
			[]string{"2020-12-31T00:00:00Z", "2026-12-31T00:00:00Z", "2032-12-30T00:00:00Z"}},
		{"last week", "DTSTART:20200101T000000Z\nRRULE:FREQ=YEARLY;BYWEEKNO=-1;BYDAY=MO", "UTC", ts("2020-01-01T00:00:00Z"),
			[]string{"2020-12-28T00:00:00Z", "2021-12-27T00:00:00Z", "2022-12-26T00:00:00Z"}},
		{"RSCALE=GREGORIAN is plain RFC 5545", "FREQ=MONTHLY;RSCALE=GREGORIAN;SKIP=OMIT;BYMONTHDAY=31", "UTC", ts("2026-01-01T00:00:00Z"),
			[]string{"2026-01-31T00:00:00Z", "2026-03-31T00:00:00Z", "2026-05-31T00:00:00Z"}},
		{"an RDATE PERIOD stands for its start", "DTSTART:20260101T000000Z\nRRULE:FREQ=YEARLY\nRDATE;VALUE=PERIOD:20260301T100000Z/PT1H", "UTC", ts("2026-01-01T00:00:00Z"),
			[]string{"2026-03-01T10:00:00Z", "2027-01-01T00:00:00Z", "2028-01-01T00:00:00Z"}},
		{"an RDATE before DTSTART is in the set", "DTSTART:20260601T000000Z\nRRULE:FREQ=YEARLY\nRDATE:20260101T000000Z", "UTC", ts("2025-01-01T00:00:00Z"),
			[]string{"2026-01-01T00:00:00Z", "2026-06-01T00:00:00Z", "2027-06-01T00:00:00Z"}},
		{"an RDATE on an occurrence is one occurrence", "DTSTART:20260601T000000Z\nRRULE:FREQ=YEARLY\nRDATE:20270601T000000Z", "UTC", ts("2026-01-01T00:00:00Z"),
			[]string{"2026-06-01T00:00:00Z", "2027-06-01T00:00:00Z", "2028-06-01T00:00:00Z"}},
		// A DTSTART the rule does not produce is no occurrence, as rrule-temporal and
		// python-dateutil read it. RFC 5545 leaves that set undefined.
		{"an unsynchronized DTSTART is left out", "DTSTART:20260101T000000Z\nRRULE:FREQ=WEEKLY;BYDAY=MO;COUNT=2", "UTC", ts("2025-01-01T00:00:00Z"),
			[]string{"2026-01-05T00:00:00Z", "2026-01-12T00:00:00Z"}},
	}
	for _, tt := range tests {
		r := mustNew(t, tt.expr, tt.tz)
		var got []string
		at := tt.from
		for range tt.want {
			u, ok, err := r.Next(at)
			if err != nil {
				t.Fatalf("%s: Next(%v): %v", tt.name, at, err)
			}
			if !ok {
				break
			}
			got = append(got, u.Format(time.RFC3339))
			at = u
		}
		if strings.Join(got, " ") != strings.Join(tt.want, " ") {
			t.Errorf("%s:\n got %v\nwant %v", tt.name, got, tt.want)
		}
	}
}

// Rules with no occurrence at all, or none left, are spent, and the search that finds out stays
// within MaxSteps. The last ones are dense in candidates and empty of occurrences, which never
// proves before any search: their steps never land on a time of day BYHOUR, BYMINUTE or BYSECOND
// allows, or BYSETPOS asks for more candidates than a period holds. A search alone would give up.
func TestSpent(t *testing.T) {
	for _, expr := range []string{
		"FREQ=YEARLY;BYMONTH=2;BYMONTHDAY=30",
		"FREQ=DAILY;BYMONTH=4;BYMONTHDAY=31",
		"FREQ=HOURLY;BYMONTH=2;BYMONTHDAY=31",
		"FREQ=SECONDLY;BYMONTH=11;BYMONTHDAY=31;BYHOUR=3",
		"DTSTART:20250101T000000Z\nRRULE:FREQ=YEARLY;INTERVAL=4;BYMONTH=2;BYMONTHDAY=29",
		"DTSTART:20200101T000000Z\nRRULE:FREQ=MINUTELY;COUNT=0",
		"DTSTART:20260101T000000Z\nRRULE:FREQ=SECONDLY;INTERVAL=2;BYSECOND=1",
		"DTSTART:20250510T084500Z\nRRULE:FREQ=SECONDLY;BYSECOND=25,40,46;INTERVAL=96",
		"DTSTART:20010913T050000Z\nRRULE:FREQ=MINUTELY;INTERVAL=22;BYMINUTE=31,35",
		"DTSTART:20260101T000000Z\nRRULE:FREQ=HOURLY;INTERVAL=2;BYHOUR=1,3,5",
		"DTSTART:20140131T120000Z\nRRULE:FREQ=HOURLY;BYSETPOS=4;BYSECOND=35,40,43",
		"FREQ=SECONDLY;BYMONTH=1,7;BYSETPOS=2,-2",
		"DTSTART;TZID=America/New_York:20260101T000000\nRRULE:FREQ=MINUTELY;INTERVAL=2;BYMINUTE=1",
	} {
		r := mustNew(t, expr, "UTC")
		start := time.Now()
		if err := r.CheckSends(ts("2026-01-01T00:00:00Z")); !errors.Is(err, ErrSpent) {
			t.Errorf("CheckSends(%q) = %v, want ErrSpent", expr, err)
		}
		// The time is logged: under the race detector on a slow runner it varies widely. The bound
		// only catches a search that runs on.
		d := time.Since(start)
		t.Logf("CheckSends(%q) answered after %v", expr, d)
		if d > 10*time.Second {
			t.Errorf("CheckSends(%q) took %v", expr, d)
		}
	}
}

// never proves a rule empty only when it is: a step that misses BYHOUR in one offset from UTC
// can meet it in another. Every two hours from midnight New York time lands on even local hours
// in winter (UTC-5) and odd ones in summer (UTC-4), so BYHOUR=1 has occurrences, at 01:00 EDT.
// In UTC the same rule has none.
func TestNeverAcrossOffsets(t *testing.T) {
	ny := mustNew(t, "DTSTART;TZID=America/New_York:20260101T000000\nRRULE:FREQ=HOURLY;INTERVAL=2;BYHOUR=1", "UTC")
	got, ok, err := ny.Next(ts("2026-01-01T00:00:00Z"))
	if err != nil || !ok || got.In(ny.Location()).Format("2006-01-02T15:04:05-07:00") != "2026-03-09T01:00:00-04:00" {
		t.Fatalf("New York: Next = %v %v %v, want 2026-03-09T01:00:00-04:00", got.In(ny.Location()), ok, err)
	}
	if ny.never() {
		t.Error("New York rule proved empty")
	}
	utc := mustNew(t, "DTSTART:20260101T000000Z\nRRULE:FREQ=HOURLY;INTERVAL=2;BYHOUR=1", "UTC")
	if !utc.never() {
		t.Error("UTC rule not proved empty")
	}
	// BYSETPOS within what a period holds is no proof: three seconds an hour, the third of them.
	if r := mustNew(t, "DTSTART:20140131T120000Z\nRRULE:FREQ=HOURLY;BYSETPOS=3;BYSECOND=35,40,43", "UTC"); r.never() {
		t.Error("BYSETPOS=3 of three candidates proved empty")
	}
}

// A rule with occurrences that are too far apart for MaxSteps still gives up rather than running
// on: never cannot prove it empty, since it is not. Dublin kept local mean time, UTC-0:25:21,
// until 1916, so a step of two seconds from 00:00:01 lands on odd local seconds until then and on
// even ones after. Its occurrences end in 1916, and a search from 2026 walks a minute a step.
func TestSearchLimitWithOccurrences(t *testing.T) {
	r := mustNew(t, "DTSTART;TZID=Europe/Dublin:19100101T000001\nRRULE:FREQ=SECONDLY;INTERVAL=2;BYSECOND=1", "UTC")
	if got, ok, err := r.Next(ts("1909-01-01T00:00:00Z")); err != nil || !ok || !got.Equal(ts("1910-01-01T00:25:22Z")) {
		t.Fatalf("first occurrence %v %v %v", got, ok, err)
	}
	if err := r.CheckSends(ts("2026-01-01T00:00:00Z")); !errors.Is(err, ErrSearchLimit) {
		t.Errorf("CheckSends from 2026: %v, want ErrSearchLimit", err)
	}
}

// Next, Between, Latest and FirstInMinute describe one set: Between is repeated Next, Latest is
// Between's last, and FirstInMinute is the first of the minute.
func TestQueriesAgree(t *testing.T) {
	exprs := []string{
		"FREQ=SECONDLY;INTERVAL=67",
		"FREQ=MINUTELY;INTERVAL=13;BYSECOND=5,50",
		"FREQ=HOURLY;BYMINUTE=0,15;BYDAY=MO,TU",
		"FREQ=DAILY;BYHOUR=1,2,3;BYMINUTE=30",
		"FREQ=WEEKLY;INTERVAL=3;BYDAY=SU,WE;BYHOUR=0,23",
		"FREQ=MONTHLY;BYDAY=-1FR,1MO;BYHOUR=2",
		"FREQ=YEARLY;BYWEEKNO=10,-2;BYDAY=TU",
		"DTSTART;TZID=America/New_York:20260301T013000\nRRULE:FREQ=DAILY;INTERVAL=2\nRDATE;TZID=America/New_York:20260310T101010\nEXDATE;TZID=America/New_York:20260305T013000",
	}
	zones := []string{"UTC", "America/New_York", "Europe/London", "Australia/Lord_Howe"}
	// Around the changes of the four zones, and a window with none.
	windows := [][2]string{
		{"2026-03-06T00:00:00Z", "2026-03-10T00:00:00Z"},
		{"2026-03-27T00:00:00Z", "2026-03-31T00:00:00Z"},
		{"2026-04-03T00:00:00Z", "2026-04-07T00:00:00Z"},
		{"2026-10-02T00:00:00Z", "2026-10-06T00:00:00Z"},
		{"2026-10-23T00:00:00Z", "2026-11-03T00:00:00Z"},
		{"2026-06-10T00:00:00Z", "2026-06-12T00:00:00Z"},
	}
	for _, expr := range exprs {
		for _, zone := range zones {
			r := mustNew(t, expr, zone)
			for _, w := range windows {
				from, to := ts(w[0]), ts(w[1])
				between, err := r.Between(from, to)
				if err != nil {
					t.Fatalf("%q %s: Between: %v", expr, zone, err)
				}
				var walked []time.Time
				for at := from; ; {
					u, ok, err := r.Next(at)
					if err != nil {
						t.Fatalf("%q %s: Next: %v", expr, zone, err)
					}
					if !ok || u.After(to) {
						break
					}
					walked = append(walked, u)
					at = u
				}
				if fmt.Sprint(between) != fmt.Sprint(walked) {
					t.Errorf("%q %s: Between and Next disagree: %d and %d", expr, zone, len(between), len(walked))
					continue
				}
				latest, ok, err := r.Latest(from, to)
				if err != nil {
					t.Fatalf("%q %s: Latest: %v", expr, zone, err)
				}
				if ok != (len(between) > 0) || (ok && !latest.Equal(between[len(between)-1])) {
					t.Errorf("%q %s: Latest %v %v, Between ends %v", expr, zone, latest, ok, between)
				}
				for _, u := range between {
					first, ok, err := r.FirstInMinute(u)
					if err != nil || !ok || first.After(u) || first.Unix()/60 != u.Unix()/60 {
						t.Errorf("%q %s: FirstInMinute(%v) = %v %v %v", expr, zone, u, first, ok, err)
					}
				}
			}
		}
	}
}

// The occurrences are ordered and distinct, and a strictly later `after` never moves the answer
// earlier: properties the pass relies on, over a long walk in zones with changes.
func TestNextIsMonotonic(t *testing.T) {
	for _, zone := range []string{"America/New_York", "Australia/Lord_Howe", "Europe/London", "Asia/Kolkata"} {
		for _, expr := range []string{"FREQ=HOURLY;INTERVAL=5", "FREQ=DAILY;BYHOUR=0,1,2,3;BYMINUTE=0,30", "FREQ=MINUTELY;INTERVAL=37;BYHOUR=1,2"} {
			r := mustNew(t, expr, zone)
			at := ts("2026-01-01T00:00:00Z")
			for range 2000 {
				u, ok, err := r.Next(at)
				if err != nil || !ok || !u.After(at) {
					t.Fatalf("%s %q: Next(%v) = %v %v %v", zone, expr, at, u, ok, err)
				}
				at = u
			}
		}
	}
}

// FuzzParse: Parse never panics, and a rule it accepts can be evaluated without panicking.
func FuzzParse(f *testing.F) {
	for _, s := range []string{
		"FREQ=DAILY;BYHOUR=9",
		"DTSTART;TZID=Europe/Berlin:20260901T090000\nRRULE:FREQ=WEEKLY;BYDAY=MO,-1FR;BYSETPOS=1",
		"DTSTART;VALUE=DATE:20260901\nRRULE:FREQ=YEARLY;BYWEEKNO=-1;BYDAY=SU\nEXDATE;VALUE=DATE:20270101",
		"RRULE:FREQ=SECONDLY;INTERVAL=3;BYMONTHDAY=-31;BYYEARDAY=-366",
		"FREQ=MONTHLY;UNTIL=20301231T235959Z;BYMONTHDAY=31,-31",
		"RDATE:20260101T000000/PT1H",
		"* * * * *",
		"DTSTART:19700101T000000\r\n RRULE:FREQ=DAILY",
	} {
		f.Add(s)
	}
	from := ts("2026-01-01T00:00:00Z")
	f.Fuzz(func(t *testing.T, s string) {
		r, err := New(s, "America/New_York")
		if err != nil {
			return
		}
		_, _, _ = r.Next(from)
		_, _ = r.Between(from, from.Add(time.Hour))
		_, _, _ = r.Latest(from.Add(-24*time.Hour), from)
	})
}
