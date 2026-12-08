package abay

import (
	"errors"
	"strings"
	"testing"
	"time"
)

// PreviewSchedule, ported from pg-boss 12.41.0's test/scheduleReadTest.ts (the previewSchedule,
// "previewSchedule of a recurrence rule" and "previewSchedule of a stored schedule" blocks), with
// abay's additions after them. Cases that need no database run on a client that was never started.

// previewClient is a client that is never started: PreviewSchedule needs no database.
func previewClient(t *testing.T) *Client {
	t.Helper()
	return newClient(t, testConfig(t))
}

func mustPreviewSchedule(t *testing.T, c *Client, expr string, opts PreviewScheduleOptions) []time.Time {
	t.Helper()
	out, err := c.PreviewSchedule(expr, opts)
	if err != nil {
		t.Fatalf("PreviewSchedule %q: %v", expr, err)
	}
	return out
}

func isoTimes(ts []time.Time) []string {
	out := make([]string, len(ts))
	for i, t := range ts {
		out[i] = t.UTC().Format(time.RFC3339)
	}
	return out
}

func wantTimes(t *testing.T, what string, got []time.Time, want ...string) {
	t.Helper()
	if g := isoTimes(got); strings.Join(g, " ") != strings.Join(want, " ") {
		t.Fatalf("%s: got %v, want %v", what, g, want)
	}
}

// wantInvalid checks that err wraps ErrInvalidArgument and its message holds each of subs.
func wantInvalid(t *testing.T, what string, err error, subs ...string) {
	t.Helper()
	if !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("%s: got %v, want ErrInvalidArgument", what, err)
	}
	for _, s := range subs {
		if !strings.Contains(err.Error(), s) {
			t.Fatalf("%s: %q does not contain %q", what, err, s)
		}
	}
}

var march1 = time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)

func TestPreviewSchedule(t *testing.T) {
	t.Parallel()
	c := previewClient(t)

	// 'should return the next occurrences after the reference date'
	t.Run("next occurrences", func(t *testing.T) {
		got := mustPreviewSchedule(t, c, "0 3 * * *", PreviewScheduleOptions{From: march1, Count: 3})
		wantTimes(t, "daily", got, "2026-03-01T03:00:00Z", "2026-03-02T03:00:00Z", "2026-03-03T03:00:00Z")
		for _, x := range got {
			if x.Location() != time.UTC {
				t.Fatalf("%v is not in UTC", x)
			}
		}
	})

	// 'should evaluate the expression in the supplied time zone': 3am US central on March 1 is
	// still standard time (UTC-6).
	t.Run("time zone", func(t *testing.T) {
		got := mustPreviewSchedule(t, c, "0 3 * * *", PreviewScheduleOptions{TimeZone: "America/Chicago", From: march1, Count: 1})
		wantTimes(t, "Chicago", got, "2026-03-01T09:00:00Z")
	})

	// 'should default to five occurrences', and the zero From of a client that was never started
	// is this process's clock (abay: Go's zero value stands for pg-boss's undefined).
	t.Run("defaults", func(t *testing.T) {
		before := time.Now()
		got := mustPreviewSchedule(t, c, "* * * * *", PreviewScheduleOptions{})
		after := time.Now()
		if len(got) != 5 {
			t.Fatalf("got %d occurrences, want 5", len(got))
		}
		first := got[0]
		if !first.After(before.Truncate(time.Minute)) || first.After(after.Truncate(time.Minute).Add(time.Minute)) {
			t.Fatalf("first occurrence %v is not the minute after the clock (%v to %v)", first, before, after)
		}
		for i := 1; i < len(got); i++ {
			if got[i].Sub(got[i-1]) != time.Minute {
				t.Fatalf("occurrences %v are not a minute apart", isoTimes(got))
			}
		}
	})

	// 'should exclude the reference date itself so pages do not overlap'
	t.Run("paging", func(t *testing.T) {
		first := mustPreviewSchedule(t, c, "0 3 * * *", PreviewScheduleOptions{From: time.Date(2026, 3, 1, 3, 0, 0, 0, time.UTC), Count: 1})
		wantTimes(t, "first page", first, "2026-03-02T03:00:00Z")
		next := mustPreviewSchedule(t, c, "0 3 * * *", PreviewScheduleOptions{From: first[0], Count: 1})
		wantTimes(t, "next page", next, "2026-03-03T03:00:00Z")
	})

	// 'should reject an expression schedule() would reject'
	t.Run("invalid expression", func(t *testing.T) {
		_, err := c.PreviewSchedule("bogus", PreviewScheduleOptions{})
		wantInvalid(t, "bogus", err)
	})

	// 'should reject an empty, blank or missing expression rather than read it as every minute'.
	// Go has no missing or non-string expression, so the blank ones are the cases.
	t.Run("blank expression", func(t *testing.T) {
		for _, expr := range []string{"", " ", "   ", "\t"} {
			_, err := c.PreviewSchedule(expr, PreviewScheduleOptions{})
			wantInvalid(t, "blank", err, "cron expression must be a non-empty string")
		}
	})

	// 'should report the expression rather than the count when both are wrong'
	t.Run("expression before count", func(t *testing.T) {
		_, err := c.PreviewSchedule("bogus", PreviewScheduleOptions{Count: -1})
		wantInvalid(t, "bogus with count -1", err)
		if strings.Contains(err.Error(), "count") {
			t.Fatalf("the count was reported before the expression: %v", err)
		}
	})

	// 'should reject an unusable time zone'
	t.Run("unusable zone", func(t *testing.T) {
		_, err := c.PreviewSchedule("* * * * *", PreviewScheduleOptions{TimeZone: "Mars/Phobos"})
		wantInvalid(t, "Mars/Phobos", err, "time zone")
	})

	// 'should read a falsy time zone as UTC rather than as the host zone'. Go's only falsy zone is
	// "", the zero value.
	t.Run("empty zone is UTC", func(t *testing.T) {
		utc := mustPreviewSchedule(t, c, "0 3 * * *", PreviewScheduleOptions{TimeZone: "UTC", From: march1, Count: 2})
		none := mustPreviewSchedule(t, c, "0 3 * * *", PreviewScheduleOptions{From: march1, Count: 2})
		wantTimes(t, "no zone", none, isoTimes(utc)...)
	})

	// 'should reject a count outside the supported range'. 0 is the default in Go, so the low
	// case is -1; there is no fractional count.
	t.Run("count range", func(t *testing.T) {
		for _, n := range []int{-1, PreviewScheduleMaxCount + 1} {
			_, err := c.PreviewSchedule("* * * * *", PreviewScheduleOptions{Count: n})
			wantInvalid(t, "count", err, "count must be an integer between 1 and 1000")
		}
		if PreviewScheduleMaxCount != 1000 {
			t.Fatalf("PreviewScheduleMaxCount = %d, want pg-boss's 1000", PreviewScheduleMaxCount)
		}
		got := mustPreviewSchedule(t, c, "* * * * * *", PreviewScheduleOptions{From: march1, Count: PreviewScheduleMaxCount})
		if len(got) != PreviewScheduleMaxCount || !got[999].Equal(march1.Add(1000*time.Second)) {
			t.Fatalf("count at the ceiling: %d occurrences, last %v", len(got), got[len(got)-1])
		}
	})

	// 'should reject an invalid reference date' has no Go form: the zero From is the default and any
	// other time.Time is valid. 'should give up on a walk that outruns its time budget' runs in
	// internal/timekeeper, whose Preview takes the budget's clock.
}

func TestPreviewScheduleRRule(t *testing.T) {
	t.Parallel()
	c := previewClient(t)

	// 'should walk a rule the same way it walks a cron expression': the last Friday of the month
	// at 5pm in Chicago, which no cron expression can say.
	t.Run("last Friday", func(t *testing.T) {
		got := mustPreviewSchedule(t, c, "FREQ=MONTHLY;BYDAY=-1FR;BYHOUR=17", PreviewScheduleOptions{TimeZone: "America/Chicago", From: march1, Count: 3})
		wantTimes(t, "last Friday", got, "2026-03-27T22:00:00Z", "2026-04-24T22:00:00Z", "2026-05-29T22:00:00Z")
	})

	// 'should page a rule on the occurrence handed back'
	t.Run("paging", func(t *testing.T) {
		first := mustPreviewSchedule(t, c, "FREQ=DAILY;BYHOUR=3", PreviewScheduleOptions{From: time.Date(2026, 3, 1, 3, 0, 0, 0, time.UTC), Count: 1})
		wantTimes(t, "first page", first, "2026-03-02T03:00:00Z")
		next := mustPreviewSchedule(t, c, "FREQ=DAILY;BYHOUR=3", PreviewScheduleOptions{From: first[0], Count: 1})
		wantTimes(t, "next page", next, "2026-03-03T03:00:00Z")
	})

	// 'should walk a rule to the count ceiling inside the time budget'
	t.Run("count ceiling", func(t *testing.T) {
		got := mustPreviewSchedule(t, c, "FREQ=MONTHLY;BYDAY=-1FR;BYHOUR=17", PreviewScheduleOptions{From: march1, Count: PreviewScheduleMaxCount})
		if len(got) != PreviewScheduleMaxCount {
			t.Fatalf("got %d occurrences, want %d", len(got), PreviewScheduleMaxCount)
		}
		wantTimes(t, "first", got[:1], "2026-03-27T17:00:00Z")
		for i := 1; i < len(got); i++ {
			if !got[i].After(got[i-1]) {
				t.Fatalf("occurrence %d (%v) is not after %v", i, got[i], got[i-1])
			}
		}
	})

	// 'should answer a finite rule with what is left of it'
	t.Run("finite rule", func(t *testing.T) {
		got := mustPreviewSchedule(t, c, "DTSTART:20260301T090000Z\nRRULE:FREQ=DAILY;COUNT=3", PreviewScheduleOptions{From: march1, Count: 5})
		wantTimes(t, "COUNT=3", got, "2026-03-01T09:00:00Z", "2026-03-02T09:00:00Z", "2026-03-03T09:00:00Z")
		spent := mustPreviewSchedule(t, c, "DTSTART:20200101T090000Z\nRRULE:FREQ=DAILY;UNTIL=20200201T000000Z", PreviewScheduleOptions{From: march1})
		if len(spent) != 0 {
			t.Fatalf("a spent rule listed %v", isoTimes(spent))
		}
	})

	// 'should reject a rule schedule() would reject'
	t.Run("invalid rule", func(t *testing.T) {
		_, err := c.PreviewSchedule("FREQ=DAILY;BYHOURS=9", PreviewScheduleOptions{})
		wantInvalid(t, "BYHOURS", err, "Unsupported part")
		_, err = c.PreviewSchedule("FREQ=DAILY;BYHOUR=25", PreviewScheduleOptions{})
		wantInvalid(t, "BYHOUR=25", err, "Unsupported value")
		_, err = c.PreviewSchedule("FREQ=DAILY", PreviewScheduleOptions{TimeZone: "Mars/Phobos"})
		wantInvalid(t, "Mars/Phobos", err, "time zone")
	})
}

// abay: the nights the clocks change in New York in 2026, through the public API. A cron
// expression lists cron-parser's walk (see internal/cron Preview), and an RRULE lists RFC 5545's
// reading, so the two formats of one time of day differ on the night the clocks go forward.
func TestPreviewScheduleDST(t *testing.T) {
	t.Parallel()
	c := previewClient(t)
	ny := PreviewScheduleOptions{TimeZone: "America/New_York"}
	at := func(from time.Time, count int) PreviewScheduleOptions {
		o := ny
		o.From, o.Count = from, count
		return o
	}
	spring := time.Date(2026, 3, 7, 0, 0, 0, 0, time.UTC)
	fall := time.Date(2026, 11, 1, 4, 0, 0, 0, time.UTC)

	// 02:30 does not exist on March 8. cron-parser lists it an hour later, at 03:30 EDT; the
	// scheduler sends nothing that night, and the rule drops it as RFC 5545 says.
	wantTimes(t, "cron spring", mustPreviewSchedule(t, c, "30 2 * * *", at(spring, 3)),
		"2026-03-07T07:30:00Z", "2026-03-08T07:30:00Z", "2026-03-09T06:30:00Z")
	wantTimes(t, "rule spring", mustPreviewSchedule(t, c, "FREQ=DAILY;BYHOUR=2;BYMINUTE=30", at(spring, 2)),
		"2026-03-07T07:30:00Z", "2026-03-09T06:30:00Z")

	// 01:30 happens twice on November 1. A time of day is listed once, at the first copy, in both
	// formats.
	wantTimes(t, "cron fall", mustPreviewSchedule(t, c, "30 1 * * *", at(fall, 2)),
		"2026-11-01T05:30:00Z", "2026-11-02T06:30:00Z")
	wantTimes(t, "rule fall", mustPreviewSchedule(t, c, "FREQ=DAILY;BYHOUR=1;BYMINUTE=30", at(fall, 2)),
		"2026-11-01T05:30:00Z", "2026-11-02T06:30:00Z")

	// A run over the repeated hour: cron-parser lists the first copy only, where the scheduler
	// sends both (TestPreviewAgreesWithSends in internal/timekeeper sees it send 06:00Z and
	// 06:30Z). An hourly expression names every hour and lists both copies.
	wantTimes(t, "cron run fall", mustPreviewSchedule(t, c, "*/30 0-3 * * *", at(fall, 4)),
		"2026-11-01T04:30:00Z", "2026-11-01T05:00:00Z", "2026-11-01T05:30:00Z", "2026-11-01T07:00:00Z")
	wantTimes(t, "cron hourly fall", mustPreviewSchedule(t, c, "0 * * * *", at(fall, 4)),
		"2026-11-01T05:00:00Z", "2026-11-01T06:00:00Z", "2026-11-01T07:00:00Z", "2026-11-01T08:00:00Z")
	// A MINUTELY or HOURLY rule recurs in elapsed time, so its repeated hour holds both copies.
	wantTimes(t, "rule hourly fall", mustPreviewSchedule(t, c, "FREQ=HOURLY;BYMINUTE=0", at(fall, 4)),
		"2026-11-01T05:00:00Z", "2026-11-01T06:00:00Z", "2026-11-01T07:00:00Z", "2026-11-01T08:00:00Z")

	// A DTSTART with a TZID decides the zone over TimeZone, as it does for a stored rule.
	wantTimes(t, "rule TZID", mustPreviewSchedule(t, c, "DTSTART;TZID=Europe/Berlin:20260301T090000\nRRULE:FREQ=DAILY", PreviewScheduleOptions{TimeZone: "Asia/Tokyo", From: march1, Count: 2}),
		"2026-03-01T08:00:00Z", "2026-03-02T08:00:00Z")
}

// abay addition: interval schedules list the multiples of the interval since the Unix epoch.
func TestPreviewScheduleEvery(t *testing.T) {
	t.Parallel()
	c := previewClient(t)
	from := time.Date(2026, 3, 1, 0, 0, 0, 100*int(time.Millisecond), time.UTC)
	got, err := c.PreviewScheduleEvery(250*time.Millisecond, PreviewScheduleOptions{From: from, Count: 3})
	if err != nil {
		t.Fatal(err)
	}
	want := []time.Time{from.Add(150 * time.Millisecond), from.Add(400 * time.Millisecond), from.Add(650 * time.Millisecond)}
	if !slicesEqualTimes(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	// 7s does not divide a day, so the grid is counted from the Unix epoch, not from midnight.
	got, err = c.PreviewScheduleEvery(7*time.Second, PreviewScheduleOptions{From: march1, Count: 1})
	if err != nil {
		t.Fatal(err)
	}
	if got[0].Unix()%7 != 0 || got[0].Sub(march1) <= 0 || got[0].Sub(march1) > 7*time.Second {
		t.Fatalf("7s grid: %v", got[0])
	}
	got, err = c.PreviewScheduleEvery(time.Second, PreviewScheduleOptions{})
	if err != nil || len(got) != 5 {
		t.Fatalf("defaults: %v, %v", got, err)
	}

	_, err = c.PreviewScheduleEvery(time.Second, PreviewScheduleOptions{TimeZone: "UTC"})
	wantInvalid(t, "zone", err, "takes no time zone")
	_, err = c.PreviewScheduleEvery(50*time.Millisecond, PreviewScheduleOptions{})
	wantInvalid(t, "50ms", err, "at least 100ms")
	_, err = c.PreviewScheduleEvery(100500*time.Microsecond, PreviewScheduleOptions{})
	wantInvalid(t, "100.5ms", err, "whole number of milliseconds")
	_, err = c.PreviewScheduleEvery(time.Second, PreviewScheduleOptions{Count: PreviewScheduleMaxCount + 1})
	wantInvalid(t, "count", err, "count")
}

func slicesEqualTimes(a, b []time.Time) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !a[i].Equal(b[i]) {
			return false
		}
	}
	return true
}

// 'previewSchedule of a stored schedule': a schedule read back with GetSchedules previews from its
// Cron and TimeZone, whatever its kind and whichever writer stored it.
func TestPreviewStoredSchedule(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "q", QueueOptions{})
	mustCreate(t, c, "legacy", QueueOptions{})
	stored := func(queue, key string) *Schedule {
		t.Helper()
		list := mustSchedules(t, c, GetSchedulesOptions{Queue: queue, Key: &key})
		if len(list) != 1 {
			t.Fatalf("GetSchedules %s/%s: %d schedules", queue, key, len(list))
		}
		return list[0]
	}

	// 'should agree with the expression the schedule was stored with'
	if err := c.Schedule(bg, "q", "0 3 * * *", nil, ScheduleOptions{Key: "daily", TimeZone: "America/Chicago"}); err != nil {
		t.Fatal(err)
	}
	s := stored("q", "daily")
	wantTimes(t, "stored cron", mustPreviewSchedule(t, c, s.Cron, PreviewScheduleOptions{TimeZone: s.TimeZone, From: march1, Count: 2}),
		"2026-03-01T09:00:00Z", "2026-03-02T09:00:00Z")

	// 'should preview a legacy row whose time zone was never stored': a row with a NULL zone reads
	// back as UTC.
	execSQL(t, c, `INSERT INTO `+c.Schema()+`.schedule (name, key, cron, timezone) VALUES ('legacy', '', '0 3 * * *', NULL)`)
	s = stored("legacy", "")
	if s.TimeZone != "UTC" {
		t.Fatalf("legacy row's zone %q, want UTC", s.TimeZone)
	}
	wantTimes(t, "legacy", mustPreviewSchedule(t, c, s.Cron, PreviewScheduleOptions{TimeZone: s.TimeZone, From: march1, Count: 1}),
		"2026-03-01T03:00:00Z")

	// 'should read a stored rule without being told which format it is in'
	if err := c.Schedule(bg, "q", "FREQ=DAILY;BYHOUR=3", nil, ScheduleOptions{Key: "rule", TimeZone: "America/Chicago"}); err != nil {
		t.Fatal(err)
	}
	s = stored("q", "rule")
	if s.Kind != ScheduleKindRRule {
		t.Fatalf("kind %q, want rrule", s.Kind)
	}
	wantTimes(t, "stored rule", mustPreviewSchedule(t, c, s.Cron, PreviewScheduleOptions{TimeZone: s.TimeZone, From: march1, Count: 2}),
		"2026-03-01T09:00:00Z", "2026-03-02T09:00:00Z")

	// abay: a stored interval schedule previews from its Every.
	if err := c.CreateQueue(bg, "tick", QueueOptions{Notify: true, Policy: PolicyShort}); err != nil {
		t.Fatal(err)
	}
	if err := c.ScheduleEvery(bg, "tick", 1500*time.Millisecond, nil, ScheduleOptions{}); err != nil {
		t.Fatal(err)
	}
	s = stored("tick", "")
	got, err := c.PreviewScheduleEvery(s.Every, PreviewScheduleOptions{From: march1, Count: 2})
	if err != nil || !slicesEqualTimes(got, []time.Time{march1.Add(1500 * time.Millisecond), march1.Add(3 * time.Second)}) {
		t.Fatalf("stored interval: %v, %v", got, err)
	}

	// Anything PreviewSchedule refuses, Schedule refuses too, with the same message.
	for _, tc := range []struct{ expr, tz string }{
		{"bogus", ""}, {" ", ""}, {"61 * * * *", ""}, {"* * * * *", "Mars/Phobos"},
		{"FREQ=DAILY;BYHOURS=9", ""}, {"FREQ=DAILY;BYHOUR=25", ""}, {"FREQ=DAILY", "Mars/Phobos"},
	} {
		_, perr := c.PreviewSchedule(tc.expr, PreviewScheduleOptions{TimeZone: tc.tz})
		serr := c.Schedule(bg, "q", tc.expr, nil, ScheduleOptions{Key: "refused", TimeZone: tc.tz})
		wantInvalid(t, "preview "+tc.expr, perr)
		wantInvalid(t, "schedule "+tc.expr, serr)
		if perr.Error() != serr.Error() {
			t.Errorf("%q in %q: PreviewSchedule says %q, Schedule says %q", tc.expr, tc.tz, perr, serr)
		}
	}
}

// 'should start from database time when no reference date is given': the default From of a client
// whose scheduler runs is database time as that scheduler reads it, its clock plus the skew it
// measured. Here job_now() runs an hour ahead, so an hourly expression's first occurrence moves by
// an hour against a client that measured no skew.
func TestPreviewScheduleFromDatabaseTime(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t) // scheduler off: no skew, the default is this process's clock
	local := startClient(t, cfg)
	execSQL(t, local, `CREATE OR REPLACE FUNCTION `+local.Schema()+`.job_now() RETURNS timestamp with time zone AS
	  $$ SELECT pg_catalog.now() + interval '1 hour' $$ LANGUAGE sql STABLE`)
	cfgS := cfg
	cfgS.Schedule = Ptr(true)
	skewed := startClient(t, cfgS) // its scheduler measures the skew at Start

	nextHour := func(t time.Time) time.Time { return t.Truncate(time.Hour).Add(time.Hour).UTC() }
	check := func(c *Client, skew time.Duration) {
		t.Helper()
		// The skew is measured over the network, so allow a few seconds either side; only near
		// the top of an hour does that admit two answers.
		before := time.Now().Add(skew - 5*time.Second)
		got := mustPreviewSchedule(t, c, "0 * * * *", PreviewScheduleOptions{Count: 1})
		after := time.Now().Add(skew + 5*time.Second)
		if !got[0].Equal(nextHour(before)) && !got[0].Equal(nextHour(after)) {
			t.Fatalf("skew %s: first occurrence %v, want %v or %v", skew, got[0], nextHour(before), nextHour(after))
		}
	}
	check(skewed, time.Hour)
	check(local, 0)
	// Explicit From wins over the default on either client.
	wantTimes(t, "explicit From", mustPreviewSchedule(t, skewed, "0 * * * *", PreviewScheduleOptions{From: march1, Count: 1}), "2026-03-01T01:00:00Z")
}
