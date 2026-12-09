package timekeeper

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dagimg-dot/abay/internal/cron"
	"github.com/dagimg-dot/abay/internal/plans"
	"github.com/dagimg-dot/abay/internal/rrule"
)

// The pure part of a pass over RRULE schedules, ported from pg-boss 12.41's test/rruleTest.ts,
// scheduleMissedTest.ts and scheduleSecondTest.ts. pg-boss's tests take the minute from Date.now();
// these fix it.

var ruleMinute = time.Date(2026, 9, 9, 12, 0, 0, 0, time.UTC)

const day = 24 * time.Hour

func ical(t time.Time) string { return t.UTC().Format("20060102T150405Z") }

func mustRule(t *testing.T, expr string) *rrule.Rule {
	t.Helper()
	r, err := rrule.New(expr, "UTC")
	if err != nil {
		t.Fatalf("rrule.New(%q): %v", expr, err)
	}
	return r
}

// slots lists the slots a send files its jobs under, "" when it sends nothing.
func slots(send cron.Send, ok bool) []string {
	if !ok {
		return nil
	}
	var out []string
	for _, j := range send.Jobs {
		out = append(out, j.Slot)
	}
	return out
}

func slotOf(t time.Time) string { return cron.MinuteSlot(t) }

func mustSend(t *testing.T, r *rrule.Rule, p cron.Pass, st cron.State) (cron.Send, bool) {
	t.Helper()
	send, ok, skip, missedErr := ruleSend(r, p, st)
	if skip != nil || missedErr != nil {
		t.Fatalf("ruleSend: skip %v, missed %v", skip, missedErr)
	}
	return send, ok
}

// rruleTest.ts 'fires a rule whose occurrence falls inside the window, measured on the database
// clock' and 'does not fire a rule with no occurrence in the window'. The pass clock is database
// time, so a skew is already in p.Now.
func TestRuleSendsWhatTheWindowHolds(t *testing.T) {
	for _, expr := range []string{"FREQ=MINUTELY", "FREQ=SECONDLY;INTERVAL=15"} {
		for _, now := range []time.Time{ruleMinute.Add(17 * time.Second), ruleMinute.Add(2*time.Minute + 59*time.Second)} {
			if _, ok := mustSend(t, mustRule(t, expr), cron.Pass{Now: now}, cron.State{}); !ok {
				t.Errorf("%s at %v sends nothing", expr, now)
			}
		}
	}
	for _, expr := range []string{
		"DTSTART:20200101T000000Z\nRRULE:FREQ=DAILY;UNTIL=20200201T000000Z",
		"DTSTART:20991231T000000Z\nRRULE:FREQ=DAILY",
	} {
		if send, ok := mustSend(t, mustRule(t, expr), cron.Pass{Now: ruleMinute}, cron.State{}); ok {
			t.Errorf("%q sends %+v", expr, send)
		}
	}
}

// rruleTest.ts 'files an occurrence in the throttle slot the occurrence falls in, not the one
// insert time does'. A pass five seconds after the occurrence files it in the occurrence's slot. A
// pass forty-five seconds after it, with the cursor hint the first left, sends nothing more.
func TestRuleFilesTheOccurrencesSlot(t *testing.T) {
	r := mustRule(t, "FREQ=MINUTELY;BYSECOND=30")
	occurrence := ruleMinute.Add(30 * time.Second)

	send, ok := mustSend(t, r, cron.Pass{Now: occurrence.Add(5 * time.Second)}, cron.State{})
	if got := slots(send, ok); !slices.Equal(got, []string{slotOf(occurrence)}) {
		t.Fatalf("first pass slots %v", got)
	}
	if !send.Jobs[0].Occurrence.Equal(occurrence) || !send.Through.Equal(occurrence) {
		t.Errorf("first pass %+v", send)
	}
	if send, ok := mustSend(t, r, cron.Pass{Now: occurrence.Add(45 * time.Second)}, cron.State{Hint: send.Through}); ok {
		t.Errorf("second pass sends %+v", send)
	}
}

// rruleTest.ts 'sends a job for each occurrence that falls inside one window': an hourly rule with
// an RDATE five seconds before one of its occurrences sends both, each in its own slot.
func TestRuleSendsEveryOccurrenceOfTheWindow(t *testing.T) {
	hour := ruleMinute
	rdate := hour.Add(-5 * time.Second)
	r := mustRule(t, "DTSTART:"+ical(hour.Add(-time.Hour))+"\nRRULE:FREQ=HOURLY\nRDATE:"+ical(rdate))

	send, ok := mustSend(t, r, cron.Pass{Now: hour.Add(time.Second)}, cron.State{})
	if got := slots(send, ok); !slices.Equal(got, []string{slotOf(rdate), slotOf(hour)}) {
		t.Fatalf("slots %v", got)
	}
	if !send.Jobs[0].Occurrence.Equal(rdate) || !send.Jobs[1].Occurrence.Equal(hour) || !send.Through.Equal(hour) {
		t.Errorf("send %+v", send)
	}
}

// rruleTest.ts 'sends at most one job for the minute an occurrence falls in': four occurrences a
// window, one job for each of the two minutes the window spans, each filed under its minute and
// compared with the cursor by the minute's first occurrence, which for 11:59 is before the window.
func TestRuleSendsOneJobAMinute(t *testing.T) {
	r := mustRule(t, "FREQ=SECONDLY;INTERVAL=15")
	send, ok := mustSend(t, r, cron.Pass{Now: ruleMinute.Add(30 * time.Second)}, cron.State{})
	if got := slots(send, ok); !slices.Equal(got, []string{slotOf(ruleMinute.Add(-time.Minute)), slotOf(ruleMinute)}) {
		t.Fatalf("slots %v", got)
	}
	if !send.Jobs[0].Occurrence.Equal(ruleMinute.Add(-time.Minute)) || !send.Jobs[1].Occurrence.Equal(ruleMinute) {
		t.Errorf("job occurrences %v, %v", send.Jobs[0].Occurrence, send.Jobs[1].Occurrence)
	}
	if !send.Through.Equal(ruleMinute.Add(30 * time.Second)) {
		t.Errorf("through %v", send.Through)
	}
}

// scheduleMissedTest.ts 'reads a recurrence rule backwards over the gap', 'catches up on a rule
// carrying an RDATE', 'catches up on a rule that stopped recurring partway through the gap', and
// 'files a missed occurrence and a due one that share a slot as one job'.
func TestRuleMissedOnce(t *testing.T) {
	now := ruleMinute.Add(30 * time.Second)
	once := cron.State{Missed: cron.MissedOnce}
	cases := []struct {
		name     string
		expr     string
		lastPass time.Time
		st       cron.State
		want     []string
	}{
		{"backwards over the gap", "FREQ=MINUTELY", now.Add(-3 * time.Minute), once,
			[]string{slotOf(ruleMinute)}},
		{"a rule carrying an RDATE",
			"DTSTART:" + ical(ruleMinute.Add(-10*time.Minute)) + "\nRRULE:FREQ=MINUTELY\nRDATE:" + ical(ruleMinute.Add(-3*time.Minute+12*time.Second)),
			now.Add(-5 * time.Minute), once, []string{slotOf(ruleMinute)}},
		{"stopped recurring partway through the gap",
			"DTSTART:" + ical(ruleMinute.Add(-400*day)) + "\nRRULE:FREQ=SECONDLY;UNTIL=" + ical(ruleMinute.Add(-3*day)),
			now.Add(-30 * day), cron.State{Missed: cron.MissedOnce, CreatedOn: ruleMinute.Add(-400 * day)},
			[]string{slotOf(ruleMinute.Add(-3 * day))}},
		{"a missed and a due occurrence share a slot",
			"DTSTART:" + ical(now.Add(-time.Minute)) + "\nRRULE:FREQ=SECONDLY;COUNT=2",
			now.Add(-10 * time.Minute), once, []string{slotOf(now.Add(-time.Minute))}},
		{"skip sends the due window only", "FREQ=MINUTELY", now.Add(-3 * time.Minute), cron.State{},
			[]string{slotOf(ruleMinute)}},
		{"skip sends nothing for a rule that only had the gap",
			"DTSTART:" + ical(ruleMinute.Add(-10*time.Minute)) + "\nRRULE:FREQ=MINUTELY;COUNT=3",
			now.Add(-20 * time.Minute), cron.State{}, nil},
		{"once sends the gap's latest for a rule that only had the gap",
			"DTSTART:" + ical(ruleMinute.Add(-10*time.Minute)) + "\nRRULE:FREQ=MINUTELY;COUNT=3",
			now.Add(-20 * time.Minute), once, []string{slotOf(ruleMinute.Add(-8 * time.Minute))}},
	}
	for _, c := range cases {
		send, ok := mustSend(t, mustRule(t, c.expr), cron.Pass{Now: now, LastPass: c.lastPass}, c.st)
		if got := slots(send, ok); !slices.Equal(got, c.want) {
			t.Errorf("%s: slots %v, want %v", c.name, got, c.want)
		}
	}

	// The case pg-boss hits once with a stopped rule: the occurrence sent is the minute's first, and
	// the cursor moves to it.
	r := mustRule(t, "DTSTART:"+ical(ruleMinute.Add(-400*day))+"\nRRULE:FREQ=SECONDLY;UNTIL="+ical(ruleMinute.Add(-3*day)))
	send, _ := mustSend(t, r, cron.Pass{Now: now, LastPass: now.Add(-30 * day)}, cron.State{Missed: cron.MissedOnce, CreatedOn: ruleMinute.Add(-400 * day)})
	if !send.Through.Equal(ruleMinute.Add(-3*day)) || !send.Jobs[0].Occurrence.Equal(ruleMinute.Add(-3*day)) {
		t.Errorf("stopped rule send %+v", send)
	}
}

// scheduleMissedTest.ts 'sends the due occurrence and warns when the catch-up read fails on its own': a
// catch-up that gives up costs the gap's job and not the one due now. abay's rule is one whose
// backwards read over three years exceeds rrule.MaxSteps while its due window reads at once: every
// two seconds on an odd local second, which in Dublin happened only under local mean time
// (UTC-0:25:21, until 1916), so the rule has occurrences and cannot be proved empty.
func TestRuleMissedReadFailureKeepsTheDueOccurrence(t *testing.T) {
	now := ruleMinute.Add(30 * time.Second)
	rdate := now.Add(-10 * time.Second)
	r := mustRule(t, "DTSTART;TZID=Europe/Dublin:19100101T000001\nRRULE:FREQ=SECONDLY;INTERVAL=2;BYSECOND=1\nRDATE:"+ical(rdate))
	p := cron.Pass{Now: now, LastPass: now.Add(-3 * 365 * day)}
	send, ok, skip, missedErr := ruleSend(r, p, cron.State{Missed: cron.MissedOnce})
	if skip != nil || !errors.Is(missedErr, rrule.ErrSearchLimit) {
		t.Fatalf("skip %v, missed %v", skip, missedErr)
	}
	if got := slots(send, ok); !slices.Equal(got, []string{slotOf(rdate)}) {
		t.Errorf("slots %v", got)
	}
}

// scheduleSecondTest.ts 'keeps an expression whose seconds field is only 0 with the pass, and reads an alias by what it expands to': "A
// rule stays with the pass whatever its seconds". A rule stored with precision second resolves to a
// minute-precision entry, and FREQ=SECONDLY sends one job for each minute the window spans.
func TestRuleWithSecondPrecisionStaysWithThePass(t *testing.T) {
	options := `{"precision": "second"}`
	e, err := resolve(row{name: "q", kind: plans.ScheduleKindRRule, cron: "FREQ=SECONDLY", timezone: "UTC", options: &options, table: "job_common"})
	if err != nil {
		t.Fatal(err)
	}
	if e.second || e.rule == nil || e.sched != nil || e.every != 0 {
		t.Fatalf("entry: second %v rule %v sched %v every %v", e.second, e.rule != nil, e.sched != nil, e.every)
	}
	now := ruleMinute.Add(30 * time.Second)
	send, ok := mustSend(t, e.rule, cron.Pass{Now: now}, cron.State{})
	if got := slots(send, ok); !slices.Equal(got, []string{slotOf(ruleMinute.Add(-time.Minute)), slotOf(ruleMinute)}) {
		t.Errorf("slots %v", got)
	}
}

// rruleTest.ts 'warns about an expression that cannot be read either way', for the rrule half: a
// row whose rule does not parse cannot be resolved, and the reason names the rule's problem. The
// timekeeper's tests check the warning itself.
func TestRuleRowThatDoesNotParse(t *testing.T) {
	for _, c := range []struct{ expr, tz, want string }{
		{"FREQ=NOPE", "UTC", "Invalid FREQ value"},
		{"FREQ=DAILY", "Mars/Phobos", "Mars/Phobos"},
		{"FREQ=DAILY;COUNT=3", "UTC", "needs a DTSTART"},
	} {
		_, err := resolve(row{name: "q", kind: plans.ScheduleKindRRule, cron: c.expr, timezone: c.tz, table: "job_common"})
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%q in %q: %v, want %q", c.expr, c.tz, err, c.want)
		}
	}
	// A TZID decides the zone, so a bad stored zone beside one is evaluated, as pg-boss's pass does.
	if _, err := resolve(row{name: "q", kind: plans.ScheduleKindRRule, cron: "DTSTART;TZID=Europe/Berlin:20260901T090000\nRRULE:FREQ=DAILY", timezone: "Mars/Phobos", table: "job_common"}); err != nil {
		t.Errorf("TZID beside a bad zone: %v", err)
	}
}
