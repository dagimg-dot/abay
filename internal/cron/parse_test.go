package cron

import (
	"errors"
	"strings"
	"testing"
)

func bitsOf(values ...int) uint64 {
	var m uint64
	for _, v := range values {
		m |= 1 << v
	}
	return m
}

func TestParseValid(t *testing.T) {
	all60 := rangeMask(0, 59)
	tests := []struct {
		expr                       string
		second, minute, hour, dom  uint64
		month, dow                 uint64
		domAny, dowAny             bool
		keepsRepeated, nonZeroSecs bool
	}{
		{expr: "* * * * *", second: bitsOf(0), minute: all60, hour: rangeMask(0, 23), dom: rangeMask(1, 31),
			month: rangeMask(1, 12), dow: rangeMask(0, 6), domAny: true, dowAny: true, keepsRepeated: true},
		{expr: "* * * * * *", second: all60, minute: all60, hour: rangeMask(0, 23), dom: rangeMask(1, 31),
			month: rangeMask(1, 12), dow: rangeMask(0, 6), domAny: true, dowAny: true, keepsRepeated: true, nonZeroSecs: true},
		{expr: "  30   3 * * *  ", second: bitsOf(0), minute: bitsOf(30), hour: bitsOf(3), dom: rangeMask(1, 31),
			month: rangeMask(1, 12), dow: rangeMask(0, 6), domAny: true, dowAny: true},
		{expr: "30 30 3 * * *", second: bitsOf(30), minute: bitsOf(30), hour: bitsOf(3), dom: rangeMask(1, 31),
			month: rangeMask(1, 12), dow: rangeMask(0, 6), domAny: true, dowAny: true, nonZeroSecs: true},
		{expr: "*/15 * * * *", second: bitsOf(0), minute: bitsOf(0, 15, 30, 45), hour: rangeMask(0, 23), dom: rangeMask(1, 31),
			month: rangeMask(1, 12), dow: rangeMask(0, 6), domAny: true, dowAny: true, keepsRepeated: true},
		{expr: "*/17 * * * * *", second: bitsOf(0, 17, 34, 51), minute: all60, hour: rangeMask(0, 23), dom: rangeMask(1, 31),
			month: rangeMask(1, 12), dow: rangeMask(0, 6), domAny: true, dowAny: true, keepsRepeated: true, nonZeroSecs: true},
		{expr: "5/20 1-10/3 0,12 1-31 * 0-7", second: bitsOf(5, 25, 45), minute: bitsOf(1, 4, 7, 10), hour: bitsOf(0, 12),
			dom: rangeMask(1, 31), month: rangeMask(1, 12), dow: rangeMask(0, 6), domAny: true, dowAny: true, keepsRepeated: true, nonZeroSecs: true},
		{expr: "0 9 * JAN-mar,Dec MON-fri", second: bitsOf(0), minute: bitsOf(0), hour: bitsOf(9), dom: rangeMask(1, 31),
			month: bitsOf(1, 2, 3, 12), dow: bitsOf(1, 2, 3, 4, 5), domAny: true},
		{expr: "0 0 ? * 7", second: bitsOf(0), minute: bitsOf(0), hour: bitsOf(0), dom: rangeMask(1, 31),
			month: rangeMask(1, 12), dow: bitsOf(0), domAny: true},
		{expr: "0 0 1,15 * 5-7", second: bitsOf(0), minute: bitsOf(0), hour: bitsOf(0), dom: bitsOf(1, 15),
			month: rangeMask(1, 12), dow: bitsOf(0, 5, 6)},
		{expr: "0,30 1,13 * * *", second: bitsOf(0), minute: bitsOf(0, 30), hour: bitsOf(1, 13), dom: rangeMask(1, 31),
			month: rangeMask(1, 12), dow: rangeMask(0, 6), domAny: true, dowAny: true, keepsRepeated: true},
		{expr: "30 0-3 * * *", second: bitsOf(0), minute: bitsOf(30), hour: bitsOf(0, 1, 2, 3), dom: rangeMask(1, 31),
			month: rangeMask(1, 12), dow: rangeMask(0, 6), domAny: true, dowAny: true},
		{expr: "@secondly", second: all60, minute: all60, hour: rangeMask(0, 23), dom: rangeMask(1, 31),
			month: rangeMask(1, 12), dow: rangeMask(0, 6), domAny: true, dowAny: true, keepsRepeated: true, nonZeroSecs: true},
		{expr: "@Weekdays", second: bitsOf(0), minute: bitsOf(0), hour: bitsOf(0), dom: rangeMask(1, 31),
			month: rangeMask(1, 12), dow: rangeMask(1, 5), domAny: true},
		{expr: "@weekends", second: bitsOf(0), minute: bitsOf(0), hour: bitsOf(0), dom: rangeMask(1, 31),
			month: rangeMask(1, 12), dow: bitsOf(0, 6), domAny: true},
		{expr: "@yearly", second: bitsOf(0), minute: bitsOf(0), hour: bitsOf(0), dom: bitsOf(1),
			month: bitsOf(1), dow: rangeMask(0, 6), dowAny: true},
		{expr: "@hourly", second: bitsOf(0), minute: bitsOf(0), hour: rangeMask(0, 23), dom: rangeMask(1, 31),
			month: rangeMask(1, 12), dow: rangeMask(0, 6), domAny: true, dowAny: true, keepsRepeated: true},
		// `*/2` on day of week covers 0,2,4,6 and leaves the field restricted.
		{expr: "0 0 */2 * */2", second: bitsOf(0), minute: bitsOf(0), hour: bitsOf(0),
			dom: bitsOf(1, 3, 5, 7, 9, 11, 13, 15, 17, 19, 21, 23, 25, 27, 29, 31), month: rangeMask(1, 12), dow: bitsOf(0, 2, 4, 6)},
	}
	for _, tt := range tests {
		t.Run(tt.expr, func(t *testing.T) {
			e, err := Parse(tt.expr)
			if err != nil {
				t.Fatalf("Parse: %v", err)
			}
			check := func(name string, got, want uint64) {
				if got != want {
					t.Errorf("%s = %b, want %b", name, got, want)
				}
			}
			check("second", e.second, tt.second)
			check("minute", e.minute, tt.minute)
			check("hour", e.hour, tt.hour)
			check("dom", e.dom, tt.dom)
			check("month", e.month, tt.month)
			check("dow", e.dow, tt.dow)
			if e.domAny != tt.domAny || e.dowAny != tt.dowAny {
				t.Errorf("domAny, dowAny = %v, %v, want %v, %v", e.domAny, e.dowAny, tt.domAny, tt.dowAny)
			}
			if e.KeepsRepeatedHour() != tt.keepsRepeated {
				t.Errorf("KeepsRepeatedHour = %v, want %v", e.KeepsRepeatedHour(), tt.keepsRepeated)
			}
			if e.NamesNonZeroSecond() != tt.nonZeroSecs {
				t.Errorf("NamesNonZeroSecond = %v, want %v", e.NamesNonZeroSecond(), tt.nonZeroSecs)
			}
			if e.String() != tt.expr {
				t.Errorf("String = %q, want %q", e.String(), tt.expr)
			}
		})
	}
}

func TestParseExtended(t *testing.T) {
	e, err := Parse("0 0 L,LW,15W * 5L,1#2,fri#3,7#1")
	if err != nil {
		t.Fatal(err)
	}
	if !e.domLast || !e.domLastWeekday || e.domNearest != bitsOf(15) {
		t.Errorf("day of month specials = %v %v %b", e.domLast, e.domLastWeekday, e.domNearest)
	}
	if e.dowLast != bitsOf(5) || e.dowNth[1] != 1<<2 || e.dowNth[5] != 1<<3 || e.dowNth[0] != 1<<1 {
		t.Errorf("day of week specials = %b %v", e.dowLast, e.dowNth)
	}
	if e.domAny || e.dowAny {
		t.Error("fields with specials must count as restricted")
	}
}

func TestParseInvalid(t *testing.T) {
	tests := []struct {
		expr string
		want string // substring of the error
	}{
		{"not a cron", "expected 5 or 6 fields"},
		{"bogus", "expected 5 or 6 fields"},
		{"* * * *", "expected 5 or 6 fields"},
		{"* * * * * * *", "expected 5 or 6 fields"},
		{"60 * * * *", "minute field"},
		{"* 24 * * *", "hour field"},
		{"* * 0 * *", "day of month field"},
		{"* * 32 * *", "day of month field"},
		{"* * * 0 * ", "month field"},
		{"* * * 13 *", "month field"},
		{"* * * * 8", "day of week field"},
		{"60 * * * * *", "second field"},
		{"*/0 * * * *", "step must be at least 1"},
		{"*/x * * * *", "invalid step"},
		{"5-3 * * * *", "start is after end"},
		{"1-2-3 * * * *", "invalid characters"},
		{"a * * * *", "invalid characters"},
		{"-1 * * * *", "invalid characters"},
		{"1, * * * *", "empty list item"},
		{"? * * * *", "invalid characters"},
		{"* ? * * *", "invalid characters"},
		{"* * * ? *", "invalid characters"},
		{"* * ?/2 * *", "? cannot take a step"},
		{"* * W * *", "invalid characters"},
		{"* * 32W * *", "W needs a single day"},
		{"* * 1-5W * *", "W needs a single day"},
		{"* * L-2 * *", "invalid characters"},
		{"* * * * L", "L needs a weekday"},
		{"* * * * 8L", "invalid weekday before L"},
		{"* * * * 1#6", "from 1 to 5"},
		{"* * * * 1#0", "from 1 to 5"},
		{"* * * * 1#2#3", "expected weekday#k"},
		{"* * * * x#2", "invalid weekday before #"},
		{"* * * jan-foo *", "invalid characters"},
		{"0 0 30 2 *", "no day it names occurs"},
		{"0 0 31 4,6,9,11 *", "no day it names occurs"},
		{"0 0 30W 2 *", "no day it names occurs"},
		{"@midnight", "unknown alias"},
		{"@daily 5", "unknown alias"},
		{"H * * * *", "invalid characters"},
		{"1.5 * * * *", "invalid characters"},
		{"+5 * * * *", "invalid characters"},
	}
	for _, tt := range tests {
		t.Run(tt.expr, func(t *testing.T) {
			_, err := Parse(tt.expr)
			if err == nil {
				t.Fatal("Parse succeeded, want an error")
			}
			var pe *ParseError
			if !errors.As(err, &pe) {
				t.Fatalf("error %T is not a *ParseError: %v", err, err)
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error %q does not contain %q", err, tt.want)
			}
		})
	}
}

// Ported from scheduleTest.ts "schedule() rejects an empty, blank or missing cron expression rather
// than read it as every minute" and scheduleReadTest.ts "should reject an empty, blank or missing
// expression".
func TestParseEmpty(t *testing.T) {
	for _, expr := range []string{"", " ", "   ", "\t", "\n"} {
		if _, err := Parse(expr); !errors.Is(err, ErrEmptyExpression) {
			t.Errorf("Parse(%q) = %v, want ErrEmptyExpression", expr, err)
		}
		if _, err := New(expr, "UTC"); !errors.Is(err, ErrEmptyExpression) {
			t.Errorf("New(%q) = %v, want ErrEmptyExpression", expr, err)
		}
	}
	if ErrEmptyExpression.Error() != "cron expression must be a non-empty string" {
		t.Errorf("message %q differs from pg-boss", ErrEmptyExpression)
	}
}

// Day of month and day of week are restricted together: either one matching is enough. With one of
// them unrestricted the other decides alone.
func TestParseDayRuleAllowsImpossibleDayWithWeekday(t *testing.T) {
	if _, err := Parse("0 0 30 2 1"); err != nil {
		t.Errorf("an impossible day of month OR a weekday still fires on the weekday: %v", err)
	}
}

func TestRangeMask(t *testing.T) {
	if rangeMask(0, 59) != 1<<60-1 || rangeMask(1, 31) != (1<<32-1)&^1 || rangeMask(5, 4) != 0 || rangeMask(63, 63) != 1<<63 {
		t.Error("rangeMask")
	}
}
