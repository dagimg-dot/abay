package cron

import (
	"errors"
	"fmt"
	"math/bits"
	"strconv"
	"strings"
)

// ErrEmptyExpression is returned by Parse and New for an empty or all-whitespace expression.
// pg-boss refuses these rather than reading them as `* * * * *`, which is what cron-parser would
// do with one.
var ErrEmptyExpression = errors.New("cron expression must be a non-empty string")

// ParseError reports an expression Parse cannot read. Field is empty when the problem is the
// expression as a whole (field count, unknown alias).
type ParseError struct {
	Expr   string // the expression as given
	Field  string // "second", "minute", "hour", "day of month", "month", "day of week", or ""
	Value  string // the offending field text or list item, when there is one
	Reason string
}

func (e *ParseError) Error() string {
	if e.Field == "" {
		return fmt.Sprintf("invalid cron expression %q: %s", e.Expr, e.Reason)
	}
	return fmt.Sprintf("invalid cron expression %q: %s field %q: %s", e.Expr, e.Field, e.Value, e.Reason)
}

// Expression is a parsed cron expression. It is independent of any time zone: its fields describe
// local wall-clock times, and a Schedule binds it to a zone. It is immutable and safe for
// concurrent use.
type Expression struct {
	src string

	second uint64 // bits 0-59
	minute uint64 // bits 0-59
	hour   uint64 // bits 0-23
	dom    uint64 // bits 1-31, plain day-of-month values
	month  uint64 // bits 1-12
	dow    uint64 // bits 0-6, Sunday = 0 (7 is folded into 0)

	domLast        bool     // `L`: last day of the month
	domLastWeekday bool     // `LW`: last Monday-to-Friday day of the month
	domNearest     uint64   // `nW` bits 1-31: the Monday-to-Friday day nearest n, in the same month
	dowLast        uint64   // `nL` bits 0-6: the last such weekday of the month
	dowNth         [7]uint8 // `n#k`: per weekday n, bits 1-5 for k

	// Whether the day fields are unrestricted. cron-parser's day rule: when both day fields are
	// restricted a day matches if either does (the standard OR rule); when one is unrestricted the
	// other decides alone.
	domAny bool
	dowAny bool
}

// String returns the expression exactly as it was passed to Parse.
func (e *Expression) String() string { return e.src }

// KeepsRepeatedHour reports whether the expression sends at both copies of a local time the clocks
// went back over. pg-boss's rule (timekeeper.ts keepsRepeatedHour): true when the hour field names
// all 24 hours, or names more than one hour and the minute field names more than one minute. Any
// other expression is a time of day, which sends at the first copy only.
func (e *Expression) KeepsRepeatedHour() bool {
	h := bits.OnesCount64(e.hour)
	return h == 24 || (h > 1 && bits.OnesCount64(e.minute) > 1)
}

// NamesNonZeroSecond reports whether the seconds field names anything other than exactly {0}.
// pg-boss evaluates a `precision: 'second'` schedule every second only when this is true (see
// IsSecondCron). A 5-field expression always reports false.
func (e *Expression) NamesNonZeroSecond() bool { return e.second != 1 }

// fieldSpec describes one plain field: its range and the names it accepts.
type fieldSpec struct {
	name     string
	min, max int
	names    map[string]int
}

var (
	secondSpec = fieldSpec{name: "second", min: 0, max: 59}
	minuteSpec = fieldSpec{name: "minute", min: 0, max: 59}
	hourSpec   = fieldSpec{name: "hour", min: 0, max: 23}
	domSpec    = fieldSpec{name: "day of month", min: 1, max: 31}
	monthSpec  = fieldSpec{name: "month", min: 1, max: 12, names: map[string]int{
		"jan": 1, "feb": 2, "mar": 3, "apr": 4, "may": 5, "jun": 6,
		"jul": 7, "aug": 8, "sep": 9, "oct": 10, "nov": 11, "dec": 12,
	}}
	// Day of week accepts 0-7; 7 is Sunday and is folded into 0 after parsing.
	dowSpec = fieldSpec{name: "day of week", min: 0, max: 7, names: map[string]int{
		"sun": 0, "mon": 1, "tue": 2, "wed": 3, "thu": 4, "fri": 5, "sat": 6,
	}}
)

// aliases are the predefined expressions cron-parser 5 accepts, as 6-field expansions.
var aliases = map[string]string{
	"@yearly":   "0 0 0 1 1 *",
	"@annually": "0 0 0 1 1 *",
	"@monthly":  "0 0 0 1 * *",
	"@weekly":   "0 0 0 * * 0",
	"@daily":    "0 0 0 * * *",
	"@hourly":   "0 0 * * * *",
	"@minutely": "0 * * * * *",
	"@secondly": "* * * * * *",
	"@weekdays": "0 0 0 * * 1-5",
	"@weekends": "0 0 0 * * 0,6",
}

// maxDaysInMonth is the most days each month can have (February in a leap year).
var maxDaysInMonth = [13]int{0, 31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31}

// Parse reads a cron expression in the dialect pg-boss accepts through cron-parser:
//
//   - 5 fields `minute hour day-of-month month day-of-week` (seconds are 0), or 6 fields with
//     seconds first. Fields are separated by any run of whitespace; leading and trailing
//     whitespace is ignored. Any other field count is an error.
//   - In every field: `*`, a number, a range `a-b` (a <= b, no wrap-around), a step `*/n`,
//     `a-b/n` or `a/n` (from a to the field's maximum), and comma-separated lists of these.
//   - Months accept `jan`-`dec` and weekdays `sun`-`sat`, case-insensitively, wherever a number is
//     accepted. Day of week 0 and 7 are both Sunday.
//   - `?` is accepted in the day-of-month and day-of-week fields and means `*`.
//   - Day of month also accepts `L` (last day of the month), `LW` (last weekday of the month) and
//     `nW` (the Monday-to-Friday day nearest day n, never leaving the month; no match in a month
//     without day n).
//   - Day of week also accepts `nL` (the last weekday n of the month) and `n#k` (the k-th weekday n
//     of the month, k in 1-5).
//   - The aliases @yearly, @annually, @monthly, @weekly, @daily, @hourly, @minutely, @secondly,
//     @weekdays and @weekends (case-insensitive), as the whole expression.
//
// Day matching follows cron-parser's rule: when both day fields are restricted a day matches if
// either matches; when one of them is `*` or `?` the other one decides alone. A form that covers the
// whole range another way, such as `1-31`, `*/1` or `0-7`, counts as restricted, so `0 0 1-31 * 1`
// runs every day, not on Mondays.
//
// An expression whose day of month can never occur in the months it names (`0 0 30 2 *`) is an
// error, as cron-parser rejects it, unless the day of week can still match.
func Parse(expr string) (*Expression, error) {
	text := strings.TrimSpace(expr)
	if text == "" {
		return nil, ErrEmptyExpression
	}

	if strings.HasPrefix(text, "@") {
		expanded, ok := aliases[strings.ToLower(text)]
		if !ok {
			return nil, &ParseError{Expr: expr, Value: text, Reason: "unknown alias " + strconv.Quote(text)}
		}
		text = expanded
	}

	fields := strings.Fields(text)
	switch len(fields) {
	case 5:
		fields = append([]string{"0"}, fields...)
	case 6:
	default:
		return nil, &ParseError{Expr: expr, Reason: fmt.Sprintf("expected 5 or 6 fields, got %d", len(fields))}
	}

	e := &Expression{src: expr}
	var err error

	if e.second, err = parsePlain(expr, secondSpec, fields[0], false); err != nil {
		return nil, err
	}
	if e.minute, err = parsePlain(expr, minuteSpec, fields[1], false); err != nil {
		return nil, err
	}
	if e.hour, err = parsePlain(expr, hourSpec, fields[2], false); err != nil {
		return nil, err
	}
	if err = e.parseDayOfMonth(expr, fields[3]); err != nil {
		return nil, err
	}
	if e.month, err = parsePlain(expr, monthSpec, fields[4], false); err != nil {
		return nil, err
	}
	if err = e.parseDayOfWeek(expr, fields[5]); err != nil {
		return nil, err
	}

	// cron-parser goes by how the field is written, not by the days it covers (CronField
	// #isWildcardValue).
	e.domAny = fields[3] == "*" || fields[3] == "?"
	e.dowAny = fields[5] == "*" || fields[5] == "?"

	if e.dowAny && !e.domAny && !e.domLast && !e.domLastWeekday && !e.domDayCanOccur() {
		return nil, &ParseError{Expr: expr, Field: domSpec.name, Value: fields[3],
			Reason: "no day it names occurs in the months the expression names"}
	}

	return e, nil
}

// domDayCanOccur reports whether any plain or `nW` day of month exists in at least one named month.
func (e *Expression) domDayCanOccur() bool {
	days := e.dom | e.domNearest
	maxDays := 0
	for m := 1; m <= 12; m++ {
		if e.month&(1<<m) != 0 && maxDaysInMonth[m] > maxDays {
			maxDays = maxDaysInMonth[m]
		}
	}
	return days&rangeMask(1, maxDays) != 0
}

func (e *Expression) parseDayOfMonth(expr, field string) error {
	for _, item := range strings.Split(field, ",") {
		upper := strings.ToUpper(item)
		switch {
		case upper == "L":
			e.domLast = true
		case upper == "LW":
			e.domLastWeekday = true
		case strings.HasSuffix(upper, "W") && len(upper) > 1:
			n, ok := parseNumber(upper[:len(upper)-1])
			if !ok || n < 1 || n > 31 {
				return &ParseError{Expr: expr, Field: domSpec.name, Value: item, Reason: "W needs a single day from 1 to 31 before it"}
			}
			e.domNearest |= 1 << n
		default:
			mask, err := parseItem(expr, domSpec, item, true)
			if err != nil {
				return err
			}
			e.dom |= mask
		}
	}
	return nil
}

func (e *Expression) parseDayOfWeek(expr, field string) error {
	for _, item := range strings.Split(field, ",") {
		upper := strings.ToUpper(item)
		switch {
		case strings.Contains(item, "#"):
			parts := strings.Split(item, "#")
			if len(parts) != 2 {
				return &ParseError{Expr: expr, Field: dowSpec.name, Value: item, Reason: "expected weekday#k"}
			}
			day, ok := parseValue(dowSpec, parts[0])
			if !ok {
				return &ParseError{Expr: expr, Field: dowSpec.name, Value: item, Reason: "invalid weekday before #"}
			}
			k, ok := parseNumber(parts[1])
			if !ok || k < 1 || k > 5 {
				return &ParseError{Expr: expr, Field: dowSpec.name, Value: item, Reason: "the number after # must be from 1 to 5"}
			}
			e.dowNth[day%7] |= 1 << k
		case strings.HasSuffix(upper, "L"):
			if len(upper) == 1 {
				return &ParseError{Expr: expr, Field: dowSpec.name, Value: item, Reason: "L needs a weekday before it, such as 5L"}
			}
			day, ok := parseValue(dowSpec, item[:len(item)-1])
			if !ok {
				return &ParseError{Expr: expr, Field: dowSpec.name, Value: item, Reason: "invalid weekday before L"}
			}
			e.dowLast |= 1 << (day % 7)
		default:
			mask, err := parseItem(expr, dowSpec, item, true)
			if err != nil {
				return err
			}
			e.dow |= mask
		}
	}
	if e.dow&(1<<7) != 0 {
		e.dow = e.dow&^(1<<7) | 1
	}
	return nil
}

// parsePlain parses a field made only of numbers, names, ranges, steps and lists.
func parsePlain(expr string, spec fieldSpec, field string, question bool) (uint64, error) {
	var mask uint64
	for _, item := range strings.Split(field, ",") {
		m, err := parseItem(expr, spec, item, question)
		if err != nil {
			return 0, err
		}
		mask |= m
	}
	return mask, nil
}

// parseItem parses one list item: `*`, `?` (when allowed), `a`, `a-b`, each optionally `/step`.
func parseItem(expr string, spec fieldSpec, item string, question bool) (uint64, error) {
	fail := func(reason string) error {
		return &ParseError{Expr: expr, Field: spec.name, Value: item, Reason: reason}
	}

	if item == "" {
		return 0, fail("empty list item")
	}

	base, stepText, hasStep := strings.Cut(item, "/")
	step := 1
	if hasStep {
		n, ok := parseNumber(stepText)
		if !ok {
			return 0, fail("invalid step " + strconv.Quote(stepText))
		}
		if n < 1 {
			return 0, fail("step must be at least 1")
		}
		step = n
	}

	var lo, hi int
	switch {
	case base == "*" || (question && base == "?"):
		if base == "?" && hasStep {
			return 0, fail("? cannot take a step")
		}
		lo, hi = spec.min, spec.max
		if spec.name == dowSpec.name {
			hi = 6
		}
	case strings.Contains(base, "-"):
		from, to, _ := strings.Cut(base, "-")
		a, ok1 := parseValue(spec, from)
		b, ok2 := parseValue(spec, to)
		if !ok1 || !ok2 {
			return 0, fail("invalid characters")
		}
		if a > b {
			return 0, fail(fmt.Sprintf("invalid range %d-%d: start is after end", a, b))
		}
		lo, hi = a, b
	default:
		a, ok := parseValue(spec, base)
		if !ok {
			return 0, fail("invalid characters")
		}
		lo, hi = a, a
		if hasStep {
			hi = spec.max
		}
	}

	var mask uint64
	for v := lo; v <= hi; v += step {
		mask |= 1 << v
	}
	return mask, nil
}

// parseValue reads a number in the field's range, or one of the field's names.
func parseValue(spec fieldSpec, text string) (int, bool) {
	if v, ok := spec.names[strings.ToLower(text)]; ok {
		return v, true
	}
	n, ok := parseNumber(text)
	if !ok || n < spec.min || n > spec.max {
		return 0, false
	}
	return n, true
}

// parseNumber reads an unsigned decimal integer made only of ASCII digits.
func parseNumber(text string) (int, bool) {
	if text == "" || len(text) > 4 {
		return 0, false
	}
	n := 0
	for _, c := range text {
		if c < '0' || c > '9' {
			return 0, false
		}
		n = n*10 + int(c-'0')
	}
	return n, true
}

// rangeMask returns a mask with bits lo through hi set.
func rangeMask(lo, hi int) uint64 {
	if hi < lo {
		return 0
	}
	return (^uint64(0) >> (63 - hi)) &^ (1<<lo - 1)
}
