package rrule

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/dagimg-dot/abay/internal/cron"
)

// rruleShape is pg-boss RRULE_SHAPE (rrule.ts): an iCalendar property at the head of any line, or
// the FREQ part every RRULE carries. No cron field contains `=`, `:` or `;`.
var rruleShape = regexp.MustCompile(`(?im)^[ \t]*[a-z][a-z0-9-]*[;:]|(?:^|[\s;])FREQ=`)

// IsRule reports whether expr is a recurrence rule rather than a cron expression, pg-boss isRrule
// (rrule.ts). No cron expression matches. A schedule's kind is decided by this, once, when it is
// stored.
func IsRule(expr string) bool {
	return rruleShape.MatchString(expr)
}

// epochStart is the DTSTART a rule without one recurs from, pg-boss EPOCH_DTSTART (rrule.ts):
// midnight on 1970-01-01, floating, so the schedule's zone resolves it. Every instance and every
// release then agrees on the phase of an INTERVAL.
const epochStart = "19700101T000000"

// properties are the iCalendar properties an expression may hold, pg-boss PROPERTIES (rrule.ts).
var properties = []string{"DTSTART", "RRULE", "RDATE", "EXDATE"}

// partNames are the recur rule parts of RFC 5545 3.3.10 plus RSCALE and SKIP of RFC 7529, pg-boss
// PART_OPTIONS (rrule.ts).
var partNames = map[string]bool{
	"FREQ": true, "UNTIL": true, "COUNT": true, "INTERVAL": true,
	"BYSECOND": true, "BYMINUTE": true, "BYHOUR": true, "BYDAY": true,
	"BYMONTHDAY": true, "BYYEARDAY": true, "BYWEEKNO": true, "BYMONTH": true,
	"BYSETPOS": true, "WKST": true, "RSCALE": true, "SKIP": true,
}

var (
	property = regexp.MustCompile(`(?i)^([a-z][a-z0-9-]*)[;:]`)
	fold     = regexp.MustCompile(`\r?\n[ \t]`)
	newline  = regexp.MustCompile(`\r?\n`)
	hasCount = regexp.MustCompile(`(?i)(^|;)COUNT=`)
	integer  = regexp.MustCompile(`^[+-]?\d+$`)
	dayToken = regexp.MustCompile(`^([+-]?\d{1,2})?(MO|TU|WE|TH|FR|SA|SU)$`)
	dateText = regexp.MustCompile(`^(\d{4})(\d{2})(\d{2})$`)
	timeText = regexp.MustCompile(`^(\d{4})(\d{2})(\d{2})T(\d{2})(\d{2})(\d{2})(Z?)$`)
)

// freq is a rule's FREQ.
type freq int

const (
	secondly freq = iota
	minutely
	hourly
	daily
	weekly
	monthly
	yearly
)

var freqNames = []string{"SECONDLY", "MINUTELY", "HOURLY", "DAILY", "WEEKLY", "MONTHLY", "YEARLY"}

func (f freq) String() string { return freqNames[f] }

var weekdayNames = []string{"MO", "TU", "WE", "TH", "FR", "SA", "SU"}

// weekdayNum is one BYDAY entry: a weekday (Monday = 0) and its ordinal, 0 for none.
type weekdayNum struct {
	ord, wd int
}

// value is a DTSTART, UNTIL, RDATE or EXDATE value.
type value struct {
	text  string
	date  bool           // a DATE: no time of day
	utc   bool           // a UTC DATE-TIME, ending in Z
	civil int64          // the local time it names (for a DATE, its midnight), as Unix seconds in UTC
	loc   *time.Location // its TZID; nil when it names none
}

// instant is the instant v means when ruleLoc is the zone a floating value is read in.
func (v value) instant(ruleLoc *time.Location) int64 {
	if v.utc {
		return v.civil
	}
	loc := v.loc
	if loc == nil {
		loc = ruleLoc
	}
	return resolveValue(loc, v.civil)
}

// Expression is a parsed and validated recurrence, not yet bound to a time zone. It is immutable.
type Expression struct {
	src string

	freq     freq
	interval int64
	count    int64
	hasCount bool
	until    *value

	bySecond, byMinute, byHour []int
	byDay                      []weekdayNum
	byMonthDay, byYearDay      []int
	byWeekNo, byMonth          []int
	bySetPos                   []int
	wkst                       int

	dtstart       value
	explicitStart bool
	rdates        []value
	exdates       []value
}

// String returns the expression as given.
func (e *Expression) String() string { return e.src }

// line is one property line of an expression.
type line struct {
	name   string
	params map[string]string
	value  string
}

// Parse reads and validates a recurrence: the RRULE value on its own (`FREQ=DAILY;BYHOUR=9`) or the
// DTSTART, RRULE, RDATE and EXDATE lines of a calendar entry. It is pg-boss toIcs, assertParts,
// assertDates and assertValues (rrule.ts), with the parsing and the strict RFC 5545 checks that
// pg-boss leaves to rrule-temporal. The checks run in pg-boss's order, so an expression with two
// mistakes reports the one pg-boss reports. A TZID on any line must name a usable zone. The
// schedule's own zone is not judged here; see Validate.
func Parse(expr string) (*Expression, error) {
	e := &Expression{src: expr, interval: 1}

	var dtstart, rule *line
	var dates []*line
	for _, raw := range newline.Split(fold.ReplaceAllString(expr, ""), -1) {
		text := strings.TrimSpace(raw)
		if text == "" {
			continue
		}
		l := &line{name: "RRULE", value: text}
		if m := property.FindStringSubmatch(text); m != nil {
			l.name = strings.ToUpper(m[1])
			l.params, l.value = splitLine(text)
		}
		if l.name == "BEGIN" || l.name == "END" {
			return nil, errors.New("rrule expression should be the DTSTART, RRULE, RDATE and EXDATE lines of a calendar entry, without the BEGIN and END lines around them")
		}
		if !slices.Contains(properties, l.name) {
			return nil, fmt.Errorf("Unsupported property %q in rrule expression. Supported properties: %s", l.name, strings.Join(properties, ", "))
		}
		switch l.name {
		case "DTSTART":
			if dtstart != nil {
				return nil, errors.New("rrule expression has more than one DTSTART")
			}
			dtstart = l
		case "RRULE":
			if rule != nil {
				return nil, errors.New("rrule expression has more than one RRULE")
			}
			rule = l
			if err := checkParts(l.value); err != nil {
				return nil, err
			}
		default:
			dates = append(dates, l)
		}
	}
	if rule == nil {
		return nil, errors.New("rrule expression has no RRULE to recur on")
	}
	if dtstart == nil {
		if hasCount.MatchString(rule.value) {
			return nil, errors.New("rrule expression uses COUNT, which counts occurrences from DTSTART, so it needs a DTSTART of its own")
		}
		dtstart = &line{name: "DTSTART", value: epochStart}
	} else {
		e.explicitStart = true
	}
	if err := checkDates(dates, dtstart.value); err != nil {
		return nil, err
	}

	start, err := parseValue("DTSTART", dtstart.params, dtstart.value)
	if err != nil {
		return nil, err
	}
	e.dtstart = start
	if err := e.parseRule(rule.value); err != nil {
		return nil, err
	}
	for _, l := range dates {
		for _, text := range strings.Split(l.value, ",") {
			v, err := parseValue(l.name, l.params, text)
			if err != nil {
				return nil, err
			}
			if l.name == "RDATE" {
				e.rdates = append(e.rdates, v)
			} else {
				e.exdates = append(e.exdates, v)
			}
		}
	}
	return e, nil
}

// splitLine splits a property line into its parameters and its value: `DTSTART;TZID=X:VALUE`.
func splitLine(text string) (map[string]string, string) {
	colon := strings.Index(text, ":")
	if colon < 0 {
		return nil, ""
	}
	head, val := text[:colon], text[colon+1:]
	params := map[string]string{}
	for _, p := range strings.Split(head, ";")[1:] {
		k, v, ok := strings.Cut(p, "=")
		if !ok {
			continue
		}
		if len(v) >= 2 && strings.HasPrefix(v, `"`) && strings.HasSuffix(v, `"`) {
			v = v[1 : len(v)-1]
		}
		params[strings.ToUpper(k)] = v
	}
	return params, val
}

// checkParts is pg-boss assertParts (rrule.ts): every part has a value, a name some parser reads
// (or an X- name), and appears once.
func checkParts(rule string) error {
	named := map[string]bool{}
	for _, part := range strings.Split(rule, ";") {
		if part == "" {
			continue
		}
		name, val, _ := strings.Cut(strings.ToUpper(part), "=")
		if val == "" {
			return fmt.Errorf("rrule part %q has no value", part)
		}
		if !partNames[name] && !strings.HasPrefix(name, "X-") {
			return fmt.Errorf("Unsupported part %q in rrule expression", part)
		}
		if named[name] {
			return fmt.Errorf("rrule expression has more than one %s part", name)
		}
		named[name] = true
	}
	return nil
}

// checkDates is pg-boss assertDates (rrule.ts): an RDATE or EXDATE has DTSTART's value type, a date
// time where DTSTART is one and a date where it is a date (RFC 5545 3.8.5).
func checkDates(dates []*line, dtstart string) error {
	startIsDate := !strings.Contains(dtstart, "T")
	for _, l := range dates {
		for _, date := range strings.Split(l.value, ",") {
			if strings.Contains(date, "T") != startIsDate {
				continue
			}
			expected := "a date time such as " + date + "T090000"
			if startIsDate {
				expected = "a date such as " + date[:min(8, len(date))]
			}
			return fmt.Errorf("rrule %s %q must have the same value type as DTSTART: %s", l.name, date, expected)
		}
	}
	return nil
}

// parseValue reads a DATE or DATE-TIME value with its VALUE and TZID parameters. A PERIOD in an
// RDATE (`start/end` or `start/duration`) stands for its start, which is when the instance
// occurs (RFC 5545 3.8.5.2).
func parseValue(name string, params map[string]string, text string) (value, error) {
	v := value{text: text}
	invalid := fmt.Errorf("Invalid %s value: %s", name, text)
	t := strings.ToUpper(strings.TrimSpace(text))
	if name == "RDATE" {
		if start, _, ok := strings.Cut(t, "/"); ok {
			t = start
		}
	}
	kind := strings.ToUpper(params["VALUE"])
	if m := dateText.FindStringSubmatch(t); m != nil && kind != "DATE-TIME" && kind != "PERIOD" {
		y, mo, d := atoi(m[1]), atoi(m[2]), atoi(m[3])
		if mo < 1 || mo > 12 || d < 1 || d > daysInMonth(int64(y), mo) {
			return v, invalid
		}
		v.date = true
		v.civil = daysFromCivil(int64(y), mo, d) * secondsPerDay
	} else if m := timeText.FindStringSubmatch(t); m != nil && kind != "DATE" {
		y, mo, d := atoi(m[1]), atoi(m[2]), atoi(m[3])
		h, mi, s := atoi(m[4]), atoi(m[5]), atoi(m[6])
		if mo < 1 || mo > 12 || d < 1 || d > daysInMonth(int64(y), mo) || h > 23 || mi > 59 || s > 59 {
			return v, invalid
		}
		v.utc = m[7] == "Z"
		v.civil = daysFromCivil(int64(y), mo, d)*secondsPerDay + int64(h*3600+mi*60+s)
	} else {
		return v, invalid
	}
	if tz := params["TZID"]; tz != "" && !v.utc {
		loc, err := cron.LoadLocation(tz)
		if err != nil {
			return v, err
		}
		v.loc = loc
	}
	return v, nil
}

func atoi(s string) int {
	n, _ := strconv.Atoi(s)
	return n
}

// list is a numeric BYxxx part as given, with the values a reader keeps.
type list struct {
	part   string // NAME=VALUE as written, for the message
	values []int
	valid  []int // the values in range, distinct, sorted
	given  int   // the distinct values given
}

// parseRule reads the RRULE value into e. The order of the checks is rrule-temporal's, which pg-boss
// reports through: each part's syntax, FREQ and INTERVAL, then BYDAY, WKST and BYSETPOS, then the
// combinations RFC 5545 3.3.10 forbids (rrule-temporal enforceStrictRfc, which pg-boss turns on),
// then pg-boss assertValues: a value out of range is an error rather than dropped.
func (e *Expression) parseRule(rule string) error {
	lists := map[string]*list{}
	var freqText, rscale, skip string
	var byDay []string
	var byDayPart, wkstText string
	hasFreq, hasInterval := false, false

	startDate := e.dtstart.date
	startZoned := e.dtstart.loc != nil || e.dtstart.utc

	for _, part := range strings.Split(rule, ";") {
		if part == "" {
			continue
		}
		rawName, val, _ := strings.Cut(part, "=")
		name := strings.ToUpper(rawName)
		upper := strings.ToUpper(val)
		switch name {
		case "FREQ":
			freqText, hasFreq = upper, true
		case "INTERVAL":
			n, err := parseInt(name, val)
			if err != nil {
				return err
			}
			e.interval, hasInterval = n, true
		case "COUNT":
			n, err := parseInt(name, val)
			if err != nil {
				return err
			}
			e.count, e.hasCount = n, true
		case "UNTIL":
			hasT := strings.Contains(upper, "T")
			switch {
			case startDate && hasT, !startDate && !hasT:
				return errors.New("UNTIL rule part MUST have the same value type as DTSTART")
			case startZoned && !strings.HasSuffix(upper, "Z"):
				return errors.New("UNTIL rule part MUST always be specified as a date with UTC time")
			}
			v, err := parseValue("UNTIL", nil, upper)
			if err != nil {
				return err
			}
			e.until = &v
		case "BYSECOND", "BYMINUTE", "BYHOUR", "BYMONTHDAY", "BYYEARDAY", "BYWEEKNO", "BYMONTH", "BYSETPOS":
			l := &list{part: part}
			for _, s := range strings.Split(val, ",") {
				n, err := parseInt(name, s)
				if err != nil {
					return err
				}
				l.values = append(l.values, int(n))
			}
			lists[name] = l
		case "BYDAY":
			byDay, byDayPart = strings.Split(upper, ","), part
		case "WKST":
			wkstText = upper
		case "RSCALE":
			rscale = upper
		case "SKIP":
			skip = upper
			if skip != "OMIT" && skip != "BACKWARD" && skip != "FORWARD" {
				return fmt.Errorf("Invalid SKIP value: %s", val)
			}
		}
	}
	if !hasFreq {
		return errors.New("RRULE must include FREQ")
	}
	if hasInterval && e.interval <= 0 {
		return errors.New("Cannot create RRule: interval must be greater than 0")
	}
	f := slices.Index(freqNames, freqText)
	if f < 0 {
		return fmt.Errorf("Invalid FREQ value: %s", freqText)
	}
	e.freq = freq(f)

	var dayValid, dayGiven int
	seenDay := map[string]bool{}
	for _, tok := range byDay {
		m := dayToken.FindStringSubmatch(tok)
		if m == nil || (m[1] != "" && atoi(strings.TrimPrefix(m[1], "+")) == 0) {
			return fmt.Errorf("Invalid BYDAY value: %s", tok)
		}
		if seenDay[tok] {
			continue
		}
		seenDay[tok] = true
		dayGiven++
		ord := 0
		if m[1] != "" {
			ord, _ = strconv.Atoi(strings.TrimPrefix(m[1], "+"))
		}
		if ord < -53 || ord > 53 {
			continue
		}
		dayValid++
		e.byDay = append(e.byDay, weekdayNum{ord: ord, wd: slices.Index(weekdayNames, m[2])})
	}
	if wkstText != "" {
		e.wkst = slices.Index(weekdayNames, wkstText)
		if e.wkst < 0 {
			return fmt.Errorf("Invalid WKST value: %s", wkstText)
		}
	}
	if l := lists["BYSETPOS"]; l != nil && slices.Contains(l.values, 0) {
		return errors.New("BYSETPOS may not contain 0")
	}

	ranges := map[string][2]int{
		"BYSECOND": {0, 59}, "BYMINUTE": {0, 59}, "BYHOUR": {0, 23},
		"BYMONTHDAY": {-31, 31}, "BYYEARDAY": {-366, 366}, "BYWEEKNO": {-53, 53},
		"BYMONTH": {1, 12}, "BYSETPOS": {-366, 366},
	}
	for name, l := range lists {
		r := ranges[name]
		zeroOK := name == "BYSECOND" || name == "BYMINUTE" || name == "BYHOUR"
		given := map[int]bool{}
		for _, n := range l.values {
			if given[n] {
				continue
			}
			given[n] = true
			if n >= r[0] && n <= r[1] && (zeroOK || n != 0) {
				l.valid = append(l.valid, n)
			}
		}
		l.given = len(given)
		slices.Sort(l.valid)
	}
	valid := func(name string) []int {
		if l := lists[name]; l != nil {
			return l.valid
		}
		return nil
	}
	e.bySecond, e.byMinute, e.byHour = valid("BYSECOND"), valid("BYMINUTE"), valid("BYHOUR")
	e.byMonthDay, e.byYearDay, e.byWeekNo = valid("BYMONTHDAY"), valid("BYYEARDAY"), valid("BYWEEKNO")
	e.byMonth, e.bySetPos = valid("BYMONTH"), valid("BYSETPOS")

	if err := e.checkStrict(); err != nil {
		return err
	}

	// pg-boss assertValues, in the order the parts were written.
	for _, part := range strings.Split(rule, ";") {
		rawName, _, _ := strings.Cut(part, "=")
		name := strings.ToUpper(rawName)
		if l := lists[name]; l != nil && len(l.valid) != l.given {
			return fmt.Errorf("Unsupported value in rrule part %q", part)
		}
		if name == "BYDAY" && dayValid != dayGiven {
			return fmt.Errorf("Unsupported value in rrule part %q", byDayPart)
		}
	}

	// RFC 7529. rrule-temporal reads other calendars and the SKIP modes; abay evaluates the
	// Gregorian calendar and omits an invalid date, which is what RSCALE=GREGORIAN with the default
	// SKIP=OMIT asks for.
	if skip != "" && rscale == "" {
		return errors.New("SKIP MUST NOT be present unless RSCALE is present")
	}
	if rscale != "" && rscale != "GREGORIAN" {
		return fmt.Errorf("rrule part \"RSCALE=%s\" is not supported: abay evaluates the Gregorian calendar only", rscale)
	}
	if skip != "" && skip != "OMIT" {
		return fmt.Errorf("rrule part \"SKIP=%s\" is not supported: abay omits a date the calendar does not have, as SKIP=OMIT does", skip)
	}

	// RFC 5545 3.3.10: the time of day parts MUST NOT be given with a DATE DTSTART. abay addition:
	// rrule-temporal reads them anyway.
	if startDate && (e.bySecond != nil || e.byMinute != nil || e.byHour != nil) {
		return errors.New("BYSECOND, BYMINUTE and BYHOUR MUST NOT be used when DTSTART is a date")
	}
	return nil
}

// checkStrict is rrule-temporal enforceStrictRfc, which pg-boss turns on (buildRule, strict: true):
// the combinations RFC 5545 3.3.10 forbids outright.
func (e *Expression) checkStrict() error {
	f := e.freq
	ordinal := slices.ContainsFunc(e.byDay, func(d weekdayNum) bool { return d.ord != 0 })
	switch {
	case e.hasCount && e.until != nil:
		return errors.New("COUNT and UNTIL MUST NOT occur in the same recurrence rule")
	case e.byWeekNo != nil && f != yearly:
		return errors.New("BYWEEKNO MUST NOT be used unless FREQ=YEARLY")
	case e.byYearDay != nil && (f == daily || f == weekly || f == monthly):
		return errors.New("BYYEARDAY MUST NOT be used when FREQ is DAILY, WEEKLY, or MONTHLY")
	case e.byMonthDay != nil && f == weekly:
		return errors.New("BYMONTHDAY MUST NOT be used when FREQ is WEEKLY")
	case ordinal && f != monthly && f != yearly:
		return errors.New("BYDAY with numeric value MUST NOT be used unless FREQ is MONTHLY or YEARLY")
	case ordinal && f == yearly && e.byWeekNo != nil:
		return errors.New("BYDAY with numeric value MUST NOT be used with FREQ=YEARLY when BYWEEKNO is present")
	case e.bySetPos != nil && e.byDay == nil && e.byMonth == nil && e.byMonthDay == nil && e.byYearDay == nil &&
		e.byWeekNo == nil && e.byHour == nil && e.byMinute == nil && e.bySecond == nil:
		return errors.New("BYSETPOS MUST be used with another BYxxx rule part")
	}
	return nil
}

// parseInt reads an integer part value as rrule-temporal's strict mode does.
func parseInt(name, text string) (int64, error) {
	t := strings.TrimSpace(text)
	if !integer.MatchString(t) {
		return 0, fmt.Errorf("Invalid %s value: %s", name, text)
	}
	n, err := strconv.ParseInt(strings.TrimPrefix(t, "+"), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("Invalid %s value: %s", name, text)
	}
	return n, nil
}

// Validate is pg-boss assertRrule (rrule.ts): it rejects an expression or a time zone no pass could
// evaluate. The expression is judged first, so a caller who got both wrong hears about the rule.
// The zone is judged even when DTSTART names one of its own, which then decides the evaluation.
func Validate(expr, tz string) error {
	if _, err := Parse(expr); err != nil {
		return err
	}
	_, err := cron.LoadLocation(tz)
	return err
}
