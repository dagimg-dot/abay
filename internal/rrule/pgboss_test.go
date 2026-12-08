package rrule

// Expectations ported from pg-boss 12.41's test/rruleTest.ts. Each case names the test it came
// from and keeps its expressions, zones and instants. The cases that drive a Timekeeper or a
// database are ported in internal/cron (MinuteSend) and internal/timekeeper.

import (
	"errors"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/dagimg-dot/abay/internal/cron"
)

// after is AFTER in rruleTest.ts.
var after = ts("2026-09-07T00:00:00Z")

func ts(s string) time.Time {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return t
}

func mustNew(t *testing.T, expr, tz string) *Rule {
	t.Helper()
	r, err := New(expr, tz)
	if err != nil {
		t.Fatalf("New(%q, %q): %v", expr, tz, err)
	}
	return r
}

// next is next() in rruleTest.ts: the first occurrence after `from`, as RFC 3339, or "null".
func next(t *testing.T, expr, tz string, from time.Time) string {
	t.Helper()
	got, ok, err := mustNew(t, expr, tz).Next(from)
	if err != nil {
		t.Fatalf("Next(%q, %q, %v): %v", expr, tz, from, err)
	}
	if !ok {
		return "null"
	}
	return got.Format(time.RFC3339)
}

// ical is ical() in rruleTest.ts: the iCalendar spelling of an instant.
func ical(t time.Time) string {
	return t.UTC().Format("20060102T150405Z")
}

// 'tells a recurrence rule from a cron expression'
func TestPgBossIsRule(t *testing.T) {
	for _, expr := range []string{
		"FREQ=DAILY;BYHOUR=9",
		"RRULE:FREQ=DAILY",
		"DTSTART:20260901T090000Z\nRRULE:FREQ=DAILY",
		"WKST=SU;FREQ=WEEKLY;BYDAY=TU",
		"BEGIN:VEVENT\nDTSTART:20260901T090000Z\nRRULE:FREQ=DAILY\nEND:VEVENT",
		"SUMMARY:standup\nRRULE:FREQ=DAILY",
	} {
		if !IsRule(expr) {
			t.Errorf("IsRule(%q) = false", expr)
		}
	}
	for _, expr := range []string{"* * * * *", "0 3 * * *", "30 30 3 * * *", "0 0 1 1 *", "*/2 * * * MON-FRI"} {
		if IsRule(expr) {
			t.Errorf("IsRule(%q) = true", expr)
		}
	}
}

// The cases that read an expression forwards: next() and nextOccurrence() in rruleTest.ts.
func TestPgBossNext(t *testing.T) {
	tests := []struct {
		name, expr, tz string
		from           time.Time
		want           string
	}{
		// 'reads a bare recurrence rule in the schedule time zone'
		{"bare", "FREQ=DAILY;BYHOUR=9", "UTC", after, "2026-09-07T09:00:00Z"},
		{"bare in Chicago", "FREQ=DAILY;BYHOUR=9", "America/Chicago", after, "2026-09-07T14:00:00Z"},
		{"RRULE property", "RRULE:FREQ=DAILY;BYHOUR=9", "UTC", after, "2026-09-07T09:00:00Z"},

		// 'anchors a rule with no DTSTART on the epoch, so every instance agrees on the phase'
		{"epoch hourly", "FREQ=HOURLY;INTERVAL=6", "UTC", after, "2026-09-07T06:00:00Z"},
		{"epoch minutely", "FREQ=MINUTELY;INTERVAL=30", "UTC", ts("2026-09-07T00:07:00Z"), "2026-09-07T00:30:00Z"},
		{"epoch daily", "FREQ=DAILY", "UTC", after, "2026-09-08T00:00:00Z"},

		// 'takes the zone from DTSTART when it names one'
		{"TZID wins", "DTSTART;TZID=Europe/Berlin:20260901T090000\nRRULE:FREQ=DAILY", "America/Chicago", after, "2026-09-07T07:00:00Z"},
		{"floating DTSTART", "DTSTART:20260901T090000\nRRULE:FREQ=DAILY", "America/Chicago", after, "2026-09-07T14:00:00Z"},

		// 'accepts the recurrence lines of a calendar entry'
		{"EXDATE", "DTSTART:20260907T090000Z\nRRULE:FREQ=DAILY\nEXDATE:20260907T090000Z", "UTC", after, "2026-09-08T09:00:00Z"},
		{"RDATE", "DTSTART:20260101T090000Z\nRRULE:FREQ=YEARLY\nRDATE:20260908T050000Z", "UTC", after, "2026-09-08T05:00:00Z"},
		{"lower case and CRLF", "dtstart:20260901T090000Z\r\nrrule:freq=daily", "UTC", after, "2026-09-07T09:00:00Z"},
		{"blank lines", "DTSTART:20260901T090000Z\n\nRRULE:FREQ=DAILY\n", "UTC", after, "2026-09-07T09:00:00Z"},
		{"folded line", "DTSTART:20260901T090000Z\r\nRRULE:FREQ=DAILY\r\nEXDATE:20260907T090000Z,\r\n 20260908T090000Z", "UTC", after, "2026-09-09T09:00:00Z"},

		// 'reports a finite rule with nothing left as having no further occurrence'
		{"passed UNTIL", "DTSTART:20200101T090000Z\nRRULE:FREQ=DAILY;UNTIL=20200201T090000Z", "UTC", after, "null"},
		{"spent COUNT", "DTSTART:20200101T090000Z\nRRULE:FREQ=DAILY;COUNT=3", "UTC", after, "null"},
		{"COUNT ahead", "DTSTART:20261001T090000Z\nRRULE:FREQ=DAILY;COUNT=3", "UTC", after, "2026-10-01T09:00:00Z"},

		// 'keeps the wall clock time across a daylight saving transition'
		{"Berlin before", "DTSTART:20260301T090000\nRRULE:FREQ=DAILY", "Europe/Berlin", ts("2026-03-27T12:00:00Z"), "2026-03-28T08:00:00Z"},
		{"Berlin after", "DTSTART:20260301T090000\nRRULE:FREQ=DAILY", "Europe/Berlin", ts("2026-03-28T12:00:00Z"), "2026-03-29T07:00:00Z"},

		// 'counts an hourly interval in elapsed hours and a BYHOUR list in wall clock hours'
		{"elapsed January", "FREQ=HOURLY;INTERVAL=6", "America/Chicago", ts("2026-01-15T12:00:00Z"), "2026-01-15T18:00:00Z"},
		{"elapsed July", "FREQ=HOURLY;INTERVAL=6", "America/Chicago", ts("2026-07-15T12:00:00Z"), "2026-07-15T18:00:00Z"},
		{"wall January", "FREQ=DAILY;BYHOUR=0,6,12,18", "America/Chicago", ts("2026-01-15T12:00:00Z"), "2026-01-15T18:00:00Z"},
		{"wall July", "FREQ=DAILY;BYHOUR=0,6,12,18", "America/Chicago", ts("2026-07-15T12:00:00Z"), "2026-07-15T17:00:00Z"},

		// 'reads one expression in two zones as two rules, forwards and back'
		{"two zones Berlin", "FREQ=WEEKLY;BYDAY=MO,WE,FR;BYHOUR=9;BYMINUTE=30", "Europe/Berlin", after, "2026-09-07T07:30:00Z"},
		{"two zones UTC", "FREQ=WEEKLY;BYDAY=MO,WE,FR;BYHOUR=9;BYMINUTE=30", "UTC", after, "2026-09-07T09:30:00Z"},
		{"two zones later", "FREQ=WEEKLY;BYDAY=MO,WE,FR;BYHOUR=9;BYMINUTE=30", "Europe/Berlin", ts("2026-09-07T08:00:00Z"), "2026-09-09T07:30:00Z"},
		{"two zones earlier again", "FREQ=WEEKLY;BYDAY=MO,WE,FR;BYHOUR=9;BYMINUTE=30", "Europe/Berlin", after, "2026-09-07T07:30:00Z"},

		// 'reads past an empty part, which a trailing separator leaves behind'
		{"doubled separator", "FREQ=DAILY;;BYHOUR=9", "UTC", after, "2026-09-07T09:00:00Z"},
	}
	for _, tt := range tests {
		if got := next(t, tt.expr, tt.tz, tt.from); got != tt.want {
			t.Errorf("%s: next(%q, %s, %s) = %s, want %s", tt.name, tt.expr, tt.tz, tt.from.Format(time.RFC3339), got, tt.want)
		}
	}
}

// 'answers with an occurrence strictly after the one it is given'
func TestPgBossNextIsStrictlyAfter(t *testing.T) {
	r := mustNew(t, "FREQ=DAILY;BYHOUR=9", "UTC")
	first, _, _ := r.Next(after)
	second, _, _ := r.Next(first)
	if !first.Equal(ts("2026-09-07T09:00:00Z")) || !second.Equal(ts("2026-09-08T09:00:00Z")) {
		t.Errorf("first %v, second %v", first, second)
	}
}

// The validation cases of rruleTest.ts (assertRrule, assertRruleSends). want is a regular
// expression the error must match, "" for no error.
func TestPgBossValidate(t *testing.T) {
	tests := []struct {
		name, expr, tz, want string
	}{
		// 'rejects COUNT without a DTSTART to count from'
		{"COUNT without DTSTART", "FREQ=DAILY;COUNT=3", "UTC", `COUNT`},
		{"COUNT with DTSTART", "DTSTART:20991001T090000Z\nRRULE:FREQ=DAILY;COUNT=3", "UTC", ""},

		// 'rejects a rule with nothing left to send': Validate takes all of these, since nothing
		// about them is unreadable.
		{"passed UNTIL is readable", "FREQ=DAILY;UNTIL=20200101T000000Z", "UTC", ""},

		// 'rejects a part no parser reads rather than evaluating the rest'
		{"unknown part", "FREQ=DAILY;BYHOURS=9", "UTC", `^Unsupported part "BYHOURS=9" in rrule expression$`},
		{"X- part", "FREQ=DAILY;X-FOO=1;BYHOUR=9", "UTC", ""},

		// 'rejects a part value the parser would drop, which would run the job at the anchor'
		{"BYHOUR=25", "FREQ=DAILY;BYHOUR=25", "UTC", `^Unsupported value in rrule part "BYHOUR=25"$`},
		{"BYMINUTE=90", "FREQ=DAILY;BYMINUTE=90", "UTC", `Unsupported value`},
		{"BYSECOND=99", "FREQ=DAILY;BYSECOND=99", "UTC", `Unsupported value`},
		{"BYMONTHDAY=32", "FREQ=MONTHLY;BYMONTHDAY=32", "UTC", `Unsupported value`},
		{"one of a list", "FREQ=DAILY;BYHOUR=9,25", "UTC", `^Unsupported value in rrule part "BYHOUR=9,25"$`},
		{"a repeat", "FREQ=DAILY;BYHOUR=9,9", "UTC", ""},

		// 'reads past an empty part, which a trailing separator leaves behind'
		{"trailing separator", "FREQ=DAILY;BYHOUR=9;", "UTC", ""},

		// 'rejects a part with no value, which the parser dies inside on'
		{"no value", "FREQ=DAILY;BYHOUR", "UTC", `^rrule part "BYHOUR" has no value$`},
		{"no value UNTIL", "FREQ=DAILY;BYHOUR=9;UNTIL", "UTC", `^rrule part "UNTIL" has no value$`},
		{"empty value", "FREQ=DAILY;BYHOUR=", "UTC", `^rrule part "BYHOUR=" has no value$`},

		// 'rejects a repeated part instead of evaluating the last one'
		{"repeated part", "FREQ=DAILY;BYHOUR=9;BYHOUR=17", "UTC", `^rrule expression has more than one BYHOUR part$`},
		{"repeated in two cases", "FREQ=DAILY;byhour=9;BYHOUR=17", "UTC", `more than one BYHOUR`},

		// 'rejects an expression with no RRULE to recur on'
		{"RDATE only", "DTSTART:20991001T090000Z\nRDATE:20991008T050000Z", "UTC", `^rrule expression has no RRULE to recur on$`},
		{"EXDATE only", "EXDATE:20991008T050000Z", "UTC", `no RRULE to recur on`},

		// 'rejects a property no parser reads, which would otherwise change the anchor'
		{"DTSRAT", "DTSRAT:20260901T090000Z\nRRULE:FREQ=DAILY", "UTC",
			`^Unsupported property "DTSRAT" in rrule expression\. Supported properties: DTSTART, RRULE, RDATE, EXDATE$`},
		{"SUMMARY", "SUMMARY:standup\nRRULE:FREQ=DAILY", "UTC", `Unsupported property`},

		// 'rejects a calendar entry with the lines wrapped around its recurrence'
		{"VEVENT", "BEGIN:VEVENT\nDTSTART:20260901T090000Z\nRRULE:FREQ=DAILY\nEND:VEVENT", "UTC",
			`^rrule expression should be the DTSTART, RRULE, RDATE and EXDATE lines of a calendar entry, without the BEGIN and END lines around them$`},
		{"VCALENDAR", "BEGIN:VCALENDAR\nRRULE:FREQ=DAILY\nEND:VCALENDAR", "UTC", `without the BEGIN and END lines`},

		// 'rejects a second DTSTART or RRULE instead of quietly dropping one'
		{"two RRULEs", "RRULE:FREQ=DAILY\nRRULE:FREQ=WEEKLY", "UTC", `^rrule expression has more than one RRULE$`},
		{"two DTSTARTs", "DTSTART:20260101T090000Z\nDTSTART:20260102T090000Z\nRRULE:FREQ=DAILY", "UTC", `^rrule expression has more than one DTSTART$`},

		// 'rejects an RDATE or EXDATE that does not carry the time of day DTSTART does'
		{"EXDATE VALUE=DATE", "DTSTART:20260901T090000Z\nRRULE:FREQ=DAILY\nEXDATE;VALUE=DATE:20991224", "UTC",
			`^rrule EXDATE "20991224" must have the same value type as DTSTART: a date time such as 20991224T090000$`},
		{"EXDATE date", "DTSTART:20260901T090000Z\nRRULE:FREQ=DAILY\nEXDATE:20991224", "UTC", `same value type as DTSTART`},
		{"RDATE date", "DTSTART:20260901T090000Z\nRRULE:FREQ=DAILY\nRDATE:20991224", "UTC",
			`^rrule RDATE "20991224" must have the same value type as DTSTART: a date time such as 20991224T090000$`},
		{"EXDATE date time", "DTSTART:20260901T090000Z\nRRULE:FREQ=DAILY\nEXDATE:20991224T090000Z", "UTC", ""},
		{"date and date", "DTSTART;VALUE=DATE:20260901\nRRULE:FREQ=DAILY\nEXDATE;VALUE=DATE:20991224", "UTC", ""},
		{"date and date time", "DTSTART;VALUE=DATE:20260901\nRRULE:FREQ=DAILY\nEXDATE:20991224T090000Z", "UTC",
			`^rrule EXDATE "20991224T090000Z" must have the same value type as DTSTART: a date such as 20991224$`},

		// 'rejects a rule RFC 5545 forbids, whose reading no two engines agree on'
		{"BYMONTHDAY weekly", "FREQ=WEEKLY;BYMONTHDAY=1", "UTC", `BYMONTHDAY MUST NOT be used when FREQ is WEEKLY`},
		{"ordinal daily", "FREQ=DAILY;BYDAY=1MO", "UTC", `MUST NOT`},
		{"bad FREQ", "FREQ=NOPE", "UTC", `Invalid FREQ value`},
		{"INTERVAL=0", "FREQ=DAILY;INTERVAL=0", "UTC", `interval must be greater than 0`},

		// 'rejects an unusable time zone in the same words a cron schedule does'
		{"bad zone", "FREQ=DAILY;BYHOUR=9", "America/New_Yrok", `^Unknown or unsupported time zone: "America/New_Yrok"$`},
		{"bad zone beside a TZID", "DTSTART;TZID=Europe/Berlin:20260901T090000\nRRULE:FREQ=DAILY", "Nowhere/Special",
			`^Unknown or unsupported time zone: "Nowhere/Special"$`},
		{"rule judged first", "FREQ=NOPE", "America/New_Yrok", `Invalid FREQ value`},
	}
	for _, tt := range tests {
		err := Validate(tt.expr, tt.tz)
		switch {
		case tt.want == "" && err != nil:
			t.Errorf("%s: Validate(%q, %q): %v", tt.name, tt.expr, tt.tz, err)
		case tt.want != "" && err == nil:
			t.Errorf("%s: Validate(%q, %q) accepted it, want %s", tt.name, tt.expr, tt.tz, tt.want)
		case tt.want != "" && !regexp.MustCompile(tt.want).MatchString(err.Error()):
			t.Errorf("%s: Validate(%q, %q) = %q, want %s", tt.name, tt.expr, tt.tz, err, tt.want)
		}
	}
	if err := Validate("FREQ=DAILY", "Nowhere/Special"); !errors.Is(err, cron.ErrUnknownTimeZone) {
		t.Errorf("a bad zone does not wrap cron.ErrUnknownTimeZone: %v", err)
	}
}

// 'rejects a rule with nothing left to send'
func TestPgBossCheckSends(t *testing.T) {
	now := time.Now()
	for _, expr := range []string{
		"FREQ=DAILY;UNTIL=20200101T000000Z",
		"DTSTART:20200101T000000Z\nRRULE:FREQ=DAILY;COUNT=3",
	} {
		err := mustNew(t, expr, "UTC").CheckSends(now)
		if !errors.Is(err, ErrSpent) || err.Error() != "rrule expression has no occurrence left, so the schedule would never send a job" {
			t.Errorf("CheckSends(%q) = %v", expr, err)
		}
	}
	if err := mustNew(t, "DTSTART:20200101T000000Z\nRRULE:FREQ=DAILY;UNTIL=20990101T000000Z", "UTC").CheckSends(now); err != nil {
		t.Errorf("CheckSends of a rule still running: %v", err)
	}
}

// 'reads a range backwards the way the due window reads it forwards'
func TestPgBossLatestAgreesWithBetween(t *testing.T) {
	hour := time.Date(2026, 9, 9, 0, 0, 0, 0, time.UTC)
	from := time.Date(2026, 9, 9, 8, 0, 0, 0, time.UTC)
	until := time.Date(2026, 9, 9, 12, 0, 0, 0, time.UTC)
	at := func(h, m, s int) string { return ical(time.Date(2026, 9, 9, h, m, s, 0, time.UTC)) }
	shapes := []struct {
		name  string
		extra []string
	}{
		{"no RDATE", nil},
		{"an RDATE between two occurrences", []string{"RDATE:" + at(10, 30, 12)}},
		{"an RDATE on an occurrence", []string{"RDATE:" + at(10, 0, 0)}},
		{"two RDATEs", []string{"RDATE:" + at(10, 30, 12), "RDATE:" + at(11, 30, 12)}},
		{"an RDATE before the range", []string{"RDATE:" + at(3, 30, 12)}},
		{"an RDATE after the range", []string{"RDATE:" + at(20, 30, 12)}},
		{"an RDATE past the upper bound", []string{"RDATE:" + at(11, 59, 59)}},
		{"an EXDATE", []string{"EXDATE:" + at(10, 0, 0)}},
		{"an EXDATE on the upper bound", []string{"EXDATE:" + at(12, 0, 0)}},
		{"an RDATE and an EXDATE", []string{"RDATE:" + at(10, 30, 12), "EXDATE:" + at(11, 0, 0)}},
	}
	for _, sh := range shapes {
		expr := strings.Join(append([]string{"DTSTART:" + ical(hour), "RRULE:FREQ=HOURLY"}, sh.extra...), "\n")
		r := mustNew(t, expr, "UTC")
		forwards, err := r.Between(from, until)
		if err != nil {
			t.Fatalf("%s: Between: %v", sh.name, err)
		}
		backwards, ok, err := r.Latest(from, until)
		if err != nil {
			t.Fatalf("%s: Latest: %v", sh.name, err)
		}
		if len(forwards) == 0 {
			if ok {
				t.Errorf("%s: Latest = %v, Between empty", sh.name, backwards)
			}
			continue
		}
		if !ok || !backwards.Equal(forwards[len(forwards)-1]) {
			t.Errorf("%s: Latest = %v %v, Between ends at %v", sh.name, backwards, ok, forwards[len(forwards)-1])
		}
	}
}

// 'reads a range backwards on the bounds the due window leaves off at'
func TestPgBossLatestBounds(t *testing.T) {
	noon := time.Date(2026, 9, 9, 12, 0, 0, 0, time.UTC)
	r := mustNew(t, "DTSTART:"+ical(time.Date(2026, 9, 9, 0, 0, 0, 0, time.UTC))+"\nRRULE:FREQ=HOURLY", "UTC")
	read := func(a, b time.Time) string {
		got, ok, err := r.Latest(a, b)
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			return "null"
		}
		return got.Format(time.RFC3339)
	}
	ms := time.Millisecond
	tests := []struct {
		a, b time.Time
		want string
	}{
		{noon.Add(-2 * time.Hour), noon, "2026-09-09T12:00:00Z"},
		{noon.Add(-2 * time.Hour), noon.Add(-ms), "2026-09-09T11:00:00Z"},
		{noon.Add(-time.Hour), noon.Add(-ms), "null"},
		{noon.Add(-90 * 24 * time.Hour), noon, "2026-09-09T12:00:00Z"},
		{noon.Add(-time.Minute), noon.Add(-30 * time.Second), "null"},
		{noon, noon, "null"},
	}
	for _, tt := range tests {
		if got := read(tt.a, tt.b); got != tt.want {
			t.Errorf("Latest(%v, %v) = %s, want %s", tt.a, tt.b, got, tt.want)
		}
	}
}

// 'reads backwards past a stretch the rule is empty over'
func TestPgBossLatestPastEmptyStretch(t *testing.T) {
	noon := time.Date(2026, 9, 9, 12, 0, 0, 0, time.UTC)
	day := 24 * time.Hour
	shapes := []struct {
		name, rule string
		want       time.Time
	}{
		{"minutely, still recurring", "FREQ=MINUTELY", noon},
		{"minutely, spent an hour back", "FREQ=MINUTELY;UNTIL=" + ical(noon.Add(-time.Hour)), noon.Add(-time.Hour)},
		{"minutely, spent a day back", "FREQ=MINUTELY;UNTIL=" + ical(noon.Add(-day)), noon.Add(-day)},
		{"minutely, spent three days back", "FREQ=MINUTELY;UNTIL=" + ical(noon.Add(-3*day)), noon.Add(-3 * day)},
		{"secondly, spent a day back", "FREQ=SECONDLY;UNTIL=" + ical(noon.Add(-day)), noon.Add(-day)},
		{"secondly, spent twenty days back", "FREQ=SECONDLY;UNTIL=" + ical(noon.Add(-20*day)), noon.Add(-20 * day)},
		{"daily at nine", "FREQ=DAILY;BYHOUR=9", time.Date(2026, 9, 9, 9, 0, 0, 0, time.UTC)},
		{"monthly on the last friday", "FREQ=MONTHLY;BYDAY=-1FR;BYHOUR=17", time.Date(2026, 8, 28, 17, 0, 0, 0, time.UTC)},
	}
	for _, sh := range shapes {
		expr := "DTSTART:" + ical(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)) + "\nRRULE:" + sh.rule
		got, ok, err := mustNew(t, expr, "UTC").Latest(noon.Add(-30*day), noon)
		if err != nil || !ok || !got.Equal(sh.want) {
			t.Errorf("%s: Latest = %v %v %v, want %v", sh.name, got, ok, err, sh.want)
		}
	}
}

// 'reports a rule it cannot read at its narrowest step rather than looping on it'. pg-boss's rule
// (FREQ=SECONDLY;COUNT=500000 from 2020) exceeds rrule-temporal's ceiling of 10,000 iterations; it
// is close to abay's MaxSteps, so the count here is larger to stay clear of it.
func TestPgBossSearchLimit(t *testing.T) {
	noon := time.Date(2026, 9, 9, 12, 0, 0, 0, time.UTC)
	r := mustNew(t, "DTSTART:"+ical(time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC))+"\nRRULE:FREQ=SECONDLY;COUNT=2000000", "UTC")
	if _, _, err := r.Latest(noon.Add(-30*24*time.Hour), noon); !errors.Is(err, ErrSearchLimit) {
		t.Errorf("Latest: %v, want ErrSearchLimit", err)
	}
	if _, err := r.Between(noon.Add(-time.Minute), noon); !errors.Is(err, ErrSearchLimit) {
		t.Errorf("Between: %v, want ErrSearchLimit", err)
	}
}
