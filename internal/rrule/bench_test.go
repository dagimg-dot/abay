package rrule

import (
	"testing"
	"time"
)

// The cost of the reads a pass makes, for representative rules. DESIGN.md quotes these.
//
//	go test -run '^$' -bench . -benchmem ./internal/rrule/

var benchRules = []struct {
	name, expr, tz string
}{
	{"DailyAtNine", "FREQ=DAILY;BYHOUR=9", "America/Chicago"},
	{"WeekdaysTwice", "FREQ=WEEKLY;BYDAY=MO,TU,WE,TH,FR;BYHOUR=9,17;BYMINUTE=30", "Europe/Berlin"},
	{"LastFridayMonthly", "FREQ=MONTHLY;BYDAY=-1FR;BYHOUR=17", "America/Chicago"},
	{"LastWorkdayBySetPos", "FREQ=MONTHLY;BYDAY=MO,TU,WE,TH,FR;BYSETPOS=-1;BYHOUR=17", "UTC"},
	{"YearlyWeekNo", "FREQ=YEARLY;BYWEEKNO=20;BYDAY=MO", "UTC"},
	{"Every15Seconds", "FREQ=SECONDLY;INTERVAL=15", "UTC"},
	{"SecondlyFirstOfMonth", "FREQ=SECONDLY;BYMONTHDAY=1", "UTC"},
	{"CalendarEntry", "DTSTART;TZID=Europe/Berlin:20260901T090000\nRRULE:FREQ=WEEKLY;BYDAY=MO,TU,WE,TH,FR\nEXDATE;TZID=Europe/Berlin:20261224T090000\nRDATE;TZID=Europe/Berlin:20261227T100000", "UTC"},
	{"Count1000Daily", "DTSTART:20250101T090000Z\nRRULE:FREQ=DAILY;COUNT=1000", "UTC"},
}

var benchNow = time.Date(2026, 9, 9, 12, 0, 30, 0, time.UTC)

// BenchmarkNew is the parse and bind a pass does once per rule schedule.
func BenchmarkNew(b *testing.B) {
	for _, br := range benchRules {
		b.Run(br.name, func(b *testing.B) {
			for b.Loop() {
				if _, err := New(br.expr, br.tz); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkNext is the read storing a schedule makes to refuse a spent rule.
func BenchmarkNext(b *testing.B) {
	for _, br := range benchRules {
		r, err := New(br.expr, br.tz)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(br.name, func(b *testing.B) {
			for b.Loop() {
				if _, ok, err := r.Next(benchNow); err != nil || !ok {
					b.Fatal(ok, err)
				}
			}
		})
	}
}

// BenchmarkDueWindow is the read a minute-precision pass makes: the 60-second due window.
func BenchmarkDueWindow(b *testing.B) {
	for _, br := range benchRules {
		r, err := New(br.expr, br.tz)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(br.name, func(b *testing.B) {
			for b.Loop() {
				if _, err := r.Between(benchNow.Add(-time.Minute), benchNow); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkLatest30Days is a `missed: once` catch-up over a 30-day outage.
func BenchmarkLatest30Days(b *testing.B) {
	for _, br := range benchRules {
		r, err := New(br.expr, br.tz)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(br.name, func(b *testing.B) {
			for b.Loop() {
				if _, _, err := r.Latest(benchNow.Add(-30*24*time.Hour), benchNow.Add(-time.Minute)); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkCountWalk is the first read of a COUNT rule, which counts from DTSTART once per Rule.
func BenchmarkCountWalk(b *testing.B) {
	for _, expr := range []string{
		"DTSTART:20250101T090000Z\nRRULE:FREQ=DAILY;COUNT=1000",
		"DTSTART:20260101T000000Z\nRRULE:FREQ=SECONDLY;COUNT=100000",
	} {
		b.Run(expr[len(expr)-11:], func(b *testing.B) {
			for b.Loop() {
				r, err := New(expr, "UTC")
				if err != nil {
					b.Fatal(err)
				}
				if _, _, err := r.Next(benchNow); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
