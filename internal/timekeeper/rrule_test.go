package timekeeper_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/dagimg-dot/abay"
	"github.com/dagimg-dot/abay/internal/plans"
	"github.com/dagimg-dot/abay/internal/timekeeper"
)

// RRULE schedules on the real database, ported from pg-boss 12.41's test/rruleTest.ts and
// scheduleMissedTest.ts where pg-boss has the case.

func icalUTC(t time.Time) string { return t.UTC().Format("20060102T150405Z") }

// rruleTest.ts 'records which format a schedule is in, and rewrites it when the expression is
// replaced', and the read half of 'sends a job for a schedule created from a recurrence rule'.
func TestRRuleStoredAndRead(t *testing.T) {
	e := newEnv(t, t0)
	e.createQueue("q", abay.QueueOptions{})

	kindOf := func() string {
		t.Helper()
		s, err := timekeeper.Get(e.ctx, e.pool, e.schema, "q", "nightly")
		if err != nil || s == nil {
			t.Fatalf("Get: %v %v", s, err)
		}
		return s.Kind
	}
	e.store("q", "0 3 * * *", nil, timekeeper.Options{Key: "nightly"})
	if k := kindOf(); k != plans.ScheduleKindCron {
		t.Fatalf("cron stored as %q", k)
	}
	e.store("q", "FREQ=DAILY;BYHOUR=3", nil, timekeeper.Options{Key: "nightly"})
	if k := kindOf(); k != plans.ScheduleKindRRule {
		t.Fatalf("rule stored as %q", k)
	}
	e.store("q", "0 3 * * *", nil, timekeeper.Options{Key: "nightly"})
	if k := kindOf(); k != plans.ScheduleKindCron {
		t.Fatalf("cron again stored as %q", k)
	}

	calendar := "DTSTART;TZID=Europe/Berlin:20260901T090000\nRRULE:FREQ=WEEKLY;BYDAY=MO,TU,WE,TH,FR\nEXDATE;TZID=Europe/Berlin:20261224T090000"
	e.store("q", "FREQ=MINUTELY", nil, timekeeper.Options{})
	e.store("q", calendar, map[string]int{"n": 1}, timekeeper.Options{Key: "standup", TimeZone: "America/Chicago", Missed: "once", Precision: "second"})
	list, err := timekeeper.List(e.ctx, e.pool, e.schema, timekeeper.ListOptions{Queue: "q"})
	if err != nil || len(list) != 3 {
		t.Fatalf("List: %d %v", len(list), err)
	}
	byKey := map[string]timekeeper.Schedule{}
	for _, s := range list {
		byKey[s.Key] = s
	}
	if s := byKey[""]; s.Kind != plans.ScheduleKindRRule || s.Expression != "FREQ=MINUTELY" || s.TimeZone != "UTC" {
		t.Errorf("default key: %+v", s)
	}
	s := byKey["standup"]
	if s.Kind != plans.ScheduleKindRRule || s.Expression != calendar || s.TimeZone != "America/Chicago" || string(s.Data) != `{"n": 1}` {
		t.Errorf("standup: %+v", s)
	}
	if o, err := s.DecodeOptions(); err != nil || o.Missed != "once" || o.Precision != "second" || o.TimeZone != "America/Chicago" {
		t.Errorf("standup options: %+v %v", o, err)
	}
}

// rruleTest.ts 'sends a job for a schedule created from a recurrence rule': a minutely rule sends a
// job every minute, as `* * * * *` does, and owes nothing from before it was stored. A rule whose
// DTSTART names a TZID fires at that zone's time, and an hourly one at its BYMINUTE.
func TestRRuleRunsOnTime(t *testing.T) {
	T0 := time.Date(2026, 1, 1, 12, 0, 15, 0, time.UTC)
	e := newEnv(t, T0)
	for _, q := range []string{"minutely", "zoned", "hourly", "cron"} {
		e.createQueue(q, abay.QueueOptions{})
	}
	e.store("minutely", "FREQ=MINUTELY", nil, timekeeper.Options{})
	// 07:05 in New York in January is 12:05 UTC. The stored zone is not the one it is read in.
	e.store("zoned", "DTSTART;TZID=America/New_York:20251201T070500\nRRULE:FREQ=DAILY", nil, timekeeper.Options{TimeZone: "Asia/Tokyo"})
	e.store("hourly", "FREQ=HOURLY;BYMINUTE=7,9", nil, timekeeper.Options{})
	e.store("cron", "* * * * *", nil, timekeeper.Options{})
	e.start(e.newTK())

	e.advanceTo(T0.Add(10 * time.Minute))
	got := map[string]int{}
	for _, q := range []string{"minutely", "zoned", "hourly", "cron"} {
		got[q] = e.jobs(q)
	}
	if got["minutely"] != 10 || got["zoned"] != 1 || got["hourly"] != 2 || got["cron"] != 10 {
		t.Fatalf("jobs after ten minutes: %v, want minutely 10, zoned 1, hourly 2, cron 10", got)
	}
	want := map[string]time.Time{
		"minutely": time.Date(2026, 1, 1, 12, 10, 0, 0, time.UTC),
		"zoned":    time.Date(2026, 1, 1, 12, 5, 0, 0, time.UTC),
		"hourly":   time.Date(2026, 1, 1, 12, 9, 0, 0, time.UTC),
	}
	for q, w := range want {
		if c := e.sentOn(q, ""); !c.Equal(w) {
			t.Errorf("%s cursor %v, want %v", q, c, w)
		}
	}
	noErrors(t, e.rec)
	if ws := e.rec.warningsOf(timekeeper.WarningInvalidSchedule); len(ws) != 0 {
		t.Errorf("warnings %+v", ws)
	}
}

// scheduleMissedTest.ts 'reads a recurrence rule backwards over the gap', with the policy cases of
// TestMissedSkipVersusOnce: after an outage `skip` sends nothing, `once` sends the latest
// occurrence of the gap, and a rule stored during the outage owes nothing from before it existed.
func TestRRuleMissedSkipVersusOnce(t *testing.T) {
	T0 := time.Date(2026, 1, 1, 12, 0, 15, 0, time.UTC)
	e := newEnv(t, T0)
	for _, q := range []string{"skip", "once", "late"} {
		e.createQueue(q, abay.QueueOptions{})
	}
	const rule = "FREQ=DAILY;BYHOUR=12;BYMINUTE=5"
	x := e.newTK()
	e.start(x)
	e.store("skip", rule, nil, timekeeper.Options{})
	e.store("once", rule, nil, timekeeper.Options{Missed: "once"})
	e.advanceTo(T0.Add(60 * second))
	x.Stop()

	e.jump(time.Date(2026, 1, 1, 12, 7, 0, 0, time.UTC))
	e.store("late", rule, nil, timekeeper.Options{Missed: "once"})
	e.jump(time.Date(2026, 1, 1, 12, 10, 15, 0, time.UTC))
	e.start(e.newTK())
	if got := map[string]int{"skip": e.jobs("skip"), "once": e.jobs("once"), "late": e.jobs("late")}; got["skip"] != 0 || got["once"] != 1 || got["late"] != 0 {
		t.Fatalf("after the outage: %v, want skip 0, once 1, late 0", got)
	}
	if got := e.sentOn("once", ""); !got.Equal(time.Date(2026, 1, 1, 12, 5, 0, 0, time.UTC)) {
		t.Errorf("once cursor = %v", got)
	}
	e.advanceTo(time.Date(2026, 1, 1, 12, 13, 0, 0, time.UTC))
	if n := e.jobs("once"); n != 1 {
		t.Errorf("once after more passes: %d", n)
	}
	noErrors(t, e.rec)
}

// scheduleMissedTest.ts 'catches up on a rule carrying an RDATE': one job, for the occurrence due
// now rather than the RDATE behind it in the gap.
func TestRRuleMissedOnceWithRDATE(t *testing.T) {
	T0 := time.Date(2026, 1, 1, 12, 0, 15, 0, time.UTC)
	minute := time.Date(2026, 1, 1, 12, 20, 0, 0, time.UTC)
	e := newEnv(t, T0)
	e.createQueue("q", abay.QueueOptions{})
	x := e.newTK()
	e.start(x)
	e.store("q", "DTSTART:"+icalUTC(minute.Add(-10*time.Minute))+"\nRRULE:FREQ=MINUTELY\nRDATE:"+icalUTC(minute.Add(-3*time.Minute+12*time.Second)), nil, timekeeper.Options{Missed: "once"})
	e.advanceTo(T0.Add(30 * second))
	x.Stop()

	e.jump(minute.Add(30 * second))
	e.start(e.newTK())
	if n := e.jobs("q"); n != 1 {
		t.Fatalf("jobs %d, want 1", n)
	}
	if got := e.sentOn("q", ""); !got.Equal(minute) {
		t.Errorf("cursor %v, want %v", got, minute)
	}
}

// scheduleMissedTest.ts 'sends the due occurrence and warns when the catch-up read fails on its
// own'. The rule's backwards read over a three-year outage gives up (rrule.MaxSteps), its due
// window does not: the RDATE due now is sent, and the gap is warned about once. The rule has
// occurrences, so it is not proved empty: odd local seconds every two seconds, which Dublin's local
// mean time (UTC-0:25:21, until 1916) produced and no later offset does.
func TestRRuleMissedReadFailureWarnsAndSendsTheDueOccurrence(t *testing.T) {
	T0 := time.Date(2026, 1, 1, 12, 0, 15, 0, time.UTC)
	T1 := T0.AddDate(3, 0, 0)
	e := newEnv(t, T0)
	e.createQueue("q", abay.QueueOptions{})
	// Written straight into the table: storing refuses a rule whose forward read gives up.
	e.insertRow("q", "", "rrule", "DTSTART;TZID=Europe/Dublin:19100101T000001\nRRULE:FREQ=SECONDLY;INTERVAL=2;BYSECOND=1\nRDATE:"+icalUTC(T1.Add(-10*time.Second)), "UTC", `{"missed": "once"}`)
	e.exec(`UPDATE `+e.schema+`.schedule SET created_on = $1`, T0)
	x := e.newTK()
	e.start(x)
	x.Stop()

	e.jump(T1)
	e.start(e.newTK())
	e.advanceTo(T1.Add(3 * time.Minute))
	if n := e.jobs("q"); n != 1 {
		t.Fatalf("jobs %d, want 1", n)
	}
	ws := e.rec.warningsOf(timekeeper.WarningInvalidSchedule)
	if len(ws) != 1 || !strings.Contains(ws[0].msg, `schedule for queue "q" (key "") could not be caught up on the gap since the last cron pass: rrule evaluation gave up`) {
		t.Fatalf("warnings %+v", ws)
	}
	noErrors(t, e.rec)
}

// scheduleSecondTest.ts 'keeps an expression whose seconds field is only 0 with the pass, and reads
// an alias by what it expands to': a rule stays with the pass whatever its precision. Every 15
// seconds sends one job a minute, and the per-second tick sends nothing for it.
func TestRRuleSecondPrecisionIsSentByTheMinute(t *testing.T) {
	T0 := time.Date(2026, 1, 1, 12, 0, 15, 0, time.UTC)
	e := newEnv(t, T0)
	e.createQueue("q", abay.QueueOptions{})
	e.store("q", "FREQ=SECONDLY;INTERVAL=15", nil, timekeeper.Options{Precision: "second"})
	tk := e.newTK()
	e.start(tk)
	e.advanceTo(T0.Add(3 * time.Minute))
	// 12:00 is the minute the rule was stored in: its first occurrence, 12:00:00, is behind the
	// cursor, so the minute owes no job. 12:01, 12:02 and 12:03 each send one.
	if n := e.jobs("q"); n != 3 {
		t.Fatalf("jobs %d, want 3", n)
	}
	tk.ForceSecondTick(e.ctx)
	if n := e.jobs("q"); n != 3 {
		t.Errorf("a per-second tick sent %d jobs", n-3)
	}
	// The cursor is the newest occurrence the last pass read, not the minute's first.
	if got := e.sentOn("q", ""); !got.Equal(time.Date(2026, 1, 1, 12, 3, 15, 0, time.UTC)) {
		t.Errorf("cursor %v", got)
	}
	noErrors(t, e.rec)
}

// rruleTest.ts 'warns about an expression that cannot be read either way', for kind rrule, with the
// once-only rule of TestBrokenRowsWarnOnceAndOthersFire: an unusable rule row warns once and the
// other schedules keep firing.
func TestRRuleInvalidRowWarnsOnce(t *testing.T) {
	T0 := time.Date(2026, 1, 1, 12, 0, 15, 0, time.UTC)
	e := newEnv(t, T0)
	for _, q := range []string{"freq", "zone", "count", "healthy", "cron"} {
		e.createQueue(q, abay.QueueOptions{})
	}
	e.insertRow("freq", "", "rrule", "FREQ=NOPE", "UTC", `{}`)
	e.insertRow("zone", "", "rrule", "FREQ=MINUTELY", "Mars/Phobos", `{}`)
	e.insertRow("count", "", "rrule", "FREQ=MINUTELY;COUNT=3", "UTC", `{}`)
	e.store("healthy", "FREQ=MINUTELY", nil, timekeeper.Options{})
	e.store("cron", "* * * * *", nil, timekeeper.Options{})
	e.start(e.newTK())
	e.advanceTo(T0.Add(5 * time.Minute))

	want := map[string]string{"freq": "Invalid FREQ value: NOPE", "zone": "Mars/Phobos", "count": "needs a DTSTART"}
	warned := map[string]int{}
	for _, w := range e.rec.warningsOf(timekeeper.WarningInvalidSchedule) {
		q := w.data["queue"].(string)
		warned[q]++
		if !strings.Contains(w.msg, "could not be evaluated and was skipped") || !strings.Contains(w.msg, want[q]) {
			t.Errorf("%s warning: %s", q, w.msg)
		}
	}
	for q := range want {
		if warned[q] != 1 || e.jobs(q) != 0 {
			t.Errorf("%s warned %d times and sent %d jobs, want 1 and 0", q, warned[q], e.jobs(q))
		}
	}
	if warned["healthy"] != 0 || warned["cron"] != 0 || e.jobs("healthy") != 5 || e.jobs("cron") != 5 {
		t.Errorf("healthy warned %d sent %d, cron warned %d sent %d", warned["healthy"], e.jobs("healthy"), warned["cron"], e.jobs("cron"))
	}

	// Repaired at 12:05:15, it fires: 12:05:00 is still in the due window and after the cursor the
	// row was written with, then 12:06:00 and 12:07:00.
	e.exec(`UPDATE ` + e.schema + `.schedule SET cron = 'FREQ=MINUTELY' WHERE name = 'freq'`)
	e.advanceTo(T0.Add(7 * time.Minute))
	if n := e.jobs("freq"); n != 3 {
		t.Errorf("repaired rule sent %d jobs, want 3", n)
	}
	noErrors(t, e.rec)
}

// rruleTest.ts 'rejects a rule with nothing left to send', judged on the database's clock
// (timekeeper.ts:1766-1774); and a stored rule that runs out sends nothing more, with no warning,
// as pg-boss's empty due window does.
func TestRRuleSpent(t *testing.T) {
	// The database's clock is in 2030, past an UNTIL that this machine's clock is still short of.
	late := newEnv(t, time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC))
	late.createQueue("q", abay.QueueOptions{})
	err := timekeeper.Store(late.ctx, late.pool, late.schema, "q", "DTSTART:20260101T000000Z\nRRULE:FREQ=DAILY;UNTIL=20291231T000000Z", nil, timekeeper.Options{})
	if !errors.Is(err, timekeeper.ErrInvalidSchedule) || !strings.Contains(err.Error(), "rrule expression has no occurrence left, so the schedule would never send a job") {
		t.Fatalf("spent by the database clock: %v", err)
	}
	if list, _ := timekeeper.List(late.ctx, late.pool, late.schema, timekeeper.ListOptions{}); len(list) != 0 {
		t.Fatalf("a refused rule was stored: %+v", list)
	}

	// The database's clock is in January 2026, short of an UNTIL this machine's clock may be past.
	T0 := time.Date(2026, 1, 1, 12, 0, 15, 0, time.UTC)
	e := newEnv(t, T0)
	e.createQueue("q", abay.QueueOptions{})
	e.createQueue("ends", abay.QueueOptions{})
	e.store("q", "DTSTART:20260101T000000Z\nRRULE:FREQ=DAILY;UNTIL=20260601T000000Z", nil, timekeeper.Options{})
	e.store("ends", "FREQ=MINUTELY;UNTIL="+icalUTC(T0.Add(3*time.Minute)), nil, timekeeper.Options{})
	e.start(e.newTK())
	e.advanceTo(T0.Add(10 * time.Minute))
	if n := e.jobs("ends"); n != 3 {
		t.Errorf("a rule ending at 12:03:15 sent %d jobs, want 3", n)
	}
	if got := e.sentOn("ends", ""); !got.Equal(time.Date(2026, 1, 1, 12, 3, 0, 0, time.UTC)) {
		t.Errorf("cursor %v", got)
	}
	if ws := e.rec.warningsOf(timekeeper.WarningInvalidSchedule); len(ws) != 0 {
		t.Errorf("a spent rule warned: %+v", ws)
	}
	noErrors(t, e.rec)
}

// Cron, second-precision cron and interval schedules beside a rule send exactly what they sent
// before rules were evaluated.
func TestRRuleLeavesCronAndIntervalSchedulesAlone(t *testing.T) {
	e := newEnv(t, t0)
	e.createQueue("rule", abay.QueueOptions{})
	e.createQueue("cron", abay.QueueOptions{})
	e.createQueue("sec", abay.QueueOptions{})
	e.createQueue("tick", abay.QueueOptions{Notify: true})
	e.store("rule", "FREQ=MINUTELY", nil, timekeeper.Options{})
	e.store("cron", "* * * * *", nil, timekeeper.Options{})
	e.store("sec", "* * * * * *", nil, timekeeper.Options{Precision: "second"})
	e.storeEvery("tick", time.Second, nil, timekeeper.Options{AllowBacklog: true})
	e.start(e.newTK())
	e.advanceTo(t0.Add(70 * second))

	if got, want := e.createdOn("tick"), grid(t0, t0.Add(70*second), time.Second); !equalTimes(got, want) {
		t.Errorf("interval filed %s\nwant %s", fmtTimes(got), fmtTimes(want))
	}
	if n := e.jobs("sec"); n != 70 {
		t.Errorf("second-precision cron sent %d jobs, want 70", n)
	}
	if r, c := e.jobs("rule"), e.jobs("cron"); r != 1 || c != 1 {
		t.Errorf("rule %d, cron %d, want 1 and 1", r, c)
	}
	noErrors(t, e.rec)
}
