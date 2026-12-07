package cron

// Expectations ported from pg-boss 12.41's schedule tests (.reference/pg-boss/test/). Each case
// names the test it came from and keeps its expressions, zones and instants. The tests that drive
// a real database are reduced to their pure part: sim below stands in for the cron statement
// (the compare-and-set on schedule.sent_on and the occurrence filter on inserted jobs), as the
// mocks in scheduleSecondTest.ts makeTk and test/cursorManager.ts do.

import (
	"slices"
	"testing"
	"time"
)

// sim is one schedule as the cron statement sees it.
type sim struct {
	s      *Schedule
	st     State     // Missed and CreatedOn; Hint is this instance's cursorHint, kept by run
	cursor time.Time // schedule.sent_on; zero is NULL
	second bool      // evaluated with PlanSecond rather than PlanMinute
	jobs   []Job     // every job inserted so far
}

// run plans the schedule for one pass or tick and applies the plan as the send statement would.
// ran is false when the plan sends nothing, so no statement runs. inserted is what the statement
// inserted.
func (m *sim) run(p Pass) (inserted []Job, ran bool) {
	var send Send
	var ok bool
	if m.second {
		send, ok = m.s.PlanSecond(p, m.st)
	} else {
		send, ok = m.s.PlanMinute(p, m.st)
	}
	if !ok {
		return nil, false
	}
	prev := m.cursor
	claimed := prev.IsZero() || prev.Before(send.Through)
	if claimed {
		for _, j := range send.Jobs {
			if prev.IsZero() || j.Occurrence.After(prev) {
				inserted = append(inserted, j)
			}
		}
		m.cursor = send.Through
	}
	// timekeeper.ts sendCursorChunk: the hint moves when the row was claimed or was already past.
	if claimed || !prev.Before(send.Through) {
		if send.Through.After(m.st.Hint) {
			m.st.Hint = send.Through
		}
	}
	m.jobs = append(m.jobs, inserted...)
	return inserted, true
}

func slotTimes(jobs []Job) []string {
	out := []string{}
	for _, j := range jobs {
		out = append(out, j.Slot[11:])
	}
	return out
}

func occurrenceTimes(jobs []Job) []string {
	out := []string{}
	for _, j := range jobs {
		out = append(out, j.Occurrence.UTC().Format(time.RFC3339))
	}
	return out
}

func rfc(ts ...time.Time) []string {
	out := []string{}
	for _, t := range ts {
		out = append(out, t.UTC().Format(time.RFC3339))
	}
	return out
}

func equalStrings(t *testing.T, what string, got, want []string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("%s = %v, want %v", what, got, want)
	}
}

// secondsIn lists every whole second in (after, until], as scheduleSecondTest.ts secondsIn does.
func secondsIn(after, until time.Time) []string {
	var out []time.Time
	for s := after.Truncate(time.Second).Add(time.Second); !s.After(until); s = s.Add(time.Second) {
		out = append(out, s)
	}
	return rfc(out...)
}

// A fixed minute for the tests pg-boss runs relative to Date.now(). Any minute far from a zone
// change gives the same answers.
var minute = time.Date(2026, 6, 10, 12, 0, 0, 0, time.UTC)

const (
	second = time.Second
	min_   = time.Minute
	day    = 24 * time.Hour
)

// ---------------------------------------------------------------------------------------------
// scheduleSlotTest.ts

var slotT0 = time.Date(2026, 1, 1, 12, 0, 15, 0, time.UTC)

// passes runs a pass at each instant, each one's LastPass being the instant before it, and reports
// whether each ran a statement.
func passes(m *sim, last time.Time, at ...time.Time) []bool {
	var ran []bool
	for _, now := range at {
		_, r := m.run(Pass{Now: now, LastPass: last})
		ran = append(ran, r)
		last = now
	}
	return ran
}

// scheduleSlotTest.ts "files a cron occurrence under the minute it falls in, whichever minute the
// passes run in".
func TestPgBossSlotFilesUnderItsMinute(t *testing.T) {
	m := &sim{s: mustNew(t, "30 */2 * * * *", "UTC"), cursor: slotT0}
	ran := passes(m, slotT0, slotT0.Add(30*second), slotT0.Add(60*second), slotT0.Add(90*second), slotT0.Add(120*second), slotT0.Add(150*second))
	if !slices.Equal(ran, []bool{true, false, false, false, true}) {
		t.Errorf("statements ran = %v", ran)
	}
	equalStrings(t, "slots", slotTimes(m.jobs), []string{"12:00:00", "12:02:00"})
}

// scheduleSlotTest.ts "catches up on an occurrence in the middle of a minute". After the gap the
// pass runs either where the clock was set or at the next tick; both send the one job.
func TestPgBossSlotCatchesUpMidMinute(t *testing.T) {
	for _, gapPass := range []time.Duration{170 * second, 180 * second} {
		m := &sim{s: mustNew(t, "30 * * * * *", "UTC"), cursor: slotT0, st: State{Missed: MissedOnce, CreatedOn: slotT0}}
		passes(m, slotT0, slotT0.Add(30*second), slotT0.Add(60*second))
		equalStrings(t, "slots before the gap", slotTimes(m.jobs), []string{"12:00:00"})

		inserted, _ := m.run(Pass{Now: slotT0.Add(gapPass), LastPass: slotT0.Add(60 * second)})
		equalStrings(t, "slots after the gap", slotTimes(inserted), []string{"12:02:00"})
		equalStrings(t, "all slots", slotTimes(m.jobs), []string{"12:00:00", "12:02:00"})
	}
}

// scheduleSlotTest.ts "files each minute of an expression whose occurrences land either side of
// one".
func TestPgBossSlotEitherSideOfAMinute(t *testing.T) {
	m := &sim{s: mustNew(t, "0,59 1,2 * * * *", "UTC"), cursor: slotT0}
	ran := passes(m, slotT0, slotT0.Add(30*second), slotT0.Add(60*second), slotT0.Add(90*second),
		slotT0.Add(120*second), slotT0.Add(150*second), slotT0.Add(180*second))
	// The last pass reads 12:02:59, moves the cursor, and inserts nothing.
	if !slices.Equal(ran, []bool{false, true, false, true, false, true}) {
		t.Errorf("statements ran = %v", ran)
	}
	equalStrings(t, "slots", slotTimes(m.jobs), []string{"12:01:00", "12:02:00"})
	if !m.cursor.Equal(time.Date(2026, 1, 1, 12, 2, 59, 0, time.UTC)) {
		t.Errorf("cursor = %s", m.cursor)
	}
}

// scheduleSlotTest.ts "sends a daily occurrence once on the night the clocks go back" and "keeps
// sending through the repeated hour for an expression naming every hour" (slotsOverRepeatedHour).
func TestPgBossSlotOverRepeatedHour(t *testing.T) {
	start := ts(t, "2026-11-01T05:29:45Z")
	for _, tt := range []struct {
		expr        string
		sendsSecond bool
		want        []string
	}{
		{"30 1 * * *", false, []string{"05:30:00"}},
		{"30 * * * *", true, []string{"05:30:00", "06:30:00"}},
	} {
		m := &sim{s: mustNew(t, tt.expr, "America/New_York"), cursor: start}
		passes(m, start, start.Add(30*second))
		equalStrings(t, tt.expr+" first copy", slotTimes(m.jobs), []string{"05:30:00"})

		// The clock jumps an hour; the overdue timer runs a pass there, then the ticks run on.
		ran := passes(m, start.Add(30*second), start.Add(3600*second), start.Add(3630*second), start.Add(3660*second))
		if ran[1] != tt.sendsSecond || ran[2] {
			t.Errorf("%s: statements ran = %v", tt.expr, ran)
		}
		equalStrings(t, tt.expr+" slots", slotTimes(m.jobs), tt.want)
	}
}

// scheduleSlotTest.ts "sends nothing on the night the clocks skip the time a daily expression
// names" and "sends a daily occurrence after the clocks spring forward when its time exists".
func TestPgBossSlotOverSkippedHour(t *testing.T) {
	start := ts(t, "2026-03-08T06:59:45Z")
	for _, tt := range []struct {
		expr string
		want []string
	}{
		{"30 2 * * *", []string{}},
		{"30 3 * * *", []string{"07:30:00"}},
	} {
		m := &sim{s: mustNew(t, tt.expr, "America/New_York"), cursor: start}
		m.run(Pass{Now: ts(t, "2026-03-08T07:30:15Z"), LastPass: start})
		equalStrings(t, tt.expr, slotTimes(m.jobs), tt.want)
	}
}

// ---------------------------------------------------------------------------------------------
// scheduleSecondTest.ts. Its pass() starts an unset cursor at the last pass.

func secondSim(t *testing.T, expr, zone string, cursor time.Time) *sim {
	t.Helper()
	if !IsSecondCron(expr, "second") {
		t.Fatalf("%q is not a second cron", expr)
	}
	return &sim{s: mustNew(t, expr, zone), cursor: cursor, second: true}
}

// "files every occurrence of an expression with a seconds field in a slot of its own".
func TestPgBossSecondEveryOccurrence(t *testing.T) {
	now := minute.Add(30 * second)
	m := secondSim(t, "*/15 * * * * *", "UTC", now.Add(-30*second))
	inserted, _ := m.run(Pass{Now: now, LastPass: now.Add(-30 * second)})
	equalStrings(t, "occurrences", occurrenceTimes(inserted), rfc(minute.Add(15*second), minute.Add(30*second)))
}

// "files a seconds field by the minute unless the schedule asks for per-second precision" and
// "keeps an expression whose seconds field is only 0 with the pass, and reads an alias by what it
// expands to".
func TestPgBossSecondPrecisionSelection(t *testing.T) {
	now := minute.Add(30 * second)
	for _, precision := range []string{"", "minute", "unknown"} {
		for _, expr := range []string{"* * * * * *", "*/15 * * * * *", "@secondly"} {
			if IsSecondCron(expr, precision) {
				t.Errorf("IsSecondCron(%q, %q) = true", expr, precision)
			}
			m := &sim{s: mustNew(t, expr, "UTC")}
			m.run(Pass{Now: now})
			equalStrings(t, expr+" "+precision, slotTimes(m.jobs), []string{"12:00:00"})
		}
	}
	for _, expr := range []string{"0 * * * * *", "@minutely", "* * * * *", "not cron", "FREQ=SECONDLY"} {
		if IsSecondCron(expr, "second") {
			t.Errorf("IsSecondCron(%q, second) = true", expr)
		}
	}
	for _, expr := range []string{"0 * * * * *", "@minutely", "* * * * *"} {
		m := &sim{s: mustNew(t, expr, "UTC")}
		m.run(Pass{Now: now})
		equalStrings(t, expr, slotTimes(m.jobs), []string{"12:00:00"})
	}

	m := secondSim(t, "@secondly", "UTC", now.Add(-2*second))
	m.run(Pass{Now: now, LastPass: now.Add(-2 * second)})
	equalStrings(t, "@secondly", occurrenceTimes(m.jobs), rfc(now.Add(-second), now))

	m = secondSim(t, "0,30 * * * * *", "UTC", now.Add(-2*second))
	m.run(Pass{Now: now, LastPass: now.Add(-2 * second)})
	equalStrings(t, "0,30", occurrenceTimes(m.jobs), rfc(now))
}

// "does not reach back past the due window or the cursor".
func TestPgBossSecondWindowAndCursor(t *testing.T) {
	now := minute.Add(30 * second)
	stale := secondSim(t, "* * * * * *", "UTC", now.Add(-10*min_))
	stale.run(Pass{Now: now, LastPass: now.Add(-30 * second)})
	equalStrings(t, "stale cursor", occurrenceTimes(stale.jobs), secondsIn(now.Add(-min_), now))

	created := secondSim(t, "* * * * * *", "UTC", now.Add(-5*second))
	created.run(Pass{Now: now, LastPass: now.Add(-30 * second)})
	equalStrings(t, "new cursor", occurrenceTimes(created.jobs), secondsIn(now.Add(-5*second), now))
}

// "sends nothing for a gap under skip and moves the cursor to now".
func TestPgBossSecondGapSkip(t *testing.T) {
	now := minute.Add(30 * second)
	m := secondSim(t, "* * * * * *", "UTC", now.Add(-10*min_))
	inserted, ran := m.run(Pass{Now: now, LastPass: now.Add(-10 * min_)})
	if !ran || len(inserted) != 0 || !m.cursor.Equal(now) {
		t.Errorf("ran %v, inserted %v, cursor %s", ran, inserted, m.cursor)
	}
	// The tick after it reads on from there.
	m.run(Pass{Now: now.Add(2 * second)})
	equalStrings(t, "tick", occurrenceTimes(m.jobs), rfc(now.Add(second), now.Add(2*second)))
}

// "sends the latest occurrence of a twice-daily expression for a gap ending the day the clocks
// skipped its time".
func TestPgBossSecondGapOnceHavana(t *testing.T) {
	now := ts(t, "2026-03-08T06:45:40Z")
	prior := ts(t, "2026-03-07T06:00:00Z")
	m := secondSim(t, "30 30 0,12 * * *", "America/Havana", prior)
	m.st.Missed = MissedOnce
	m.run(Pass{Now: now, LastPass: prior})
	equalStrings(t, "occurrences", occurrenceTimes(m.jobs), []string{"2026-03-07T17:30:30Z"})
}

// "sends the latest occurrence for a gap under once, however many came due".
func TestPgBossSecondGapOnce(t *testing.T) {
	now := minute.Add(30 * second)
	pass := Pass{Now: now, LastPass: now.Add(-10 * min_)}

	m := secondSim(t, "* * * * * *", "UTC", pass.LastPass)
	m.st.Missed = MissedOnce
	m.run(pass)
	equalStrings(t, "every second", occurrenceTimes(m.jobs), rfc(now))

	at := now.Add(-5 * min_).Truncate(time.Minute).Add(15 * second)
	sparse := "15 " + at.Format("4") + " * * * *"
	m = secondSim(t, sparse, "UTC", pass.LastPass)
	m.st.Missed = MissedOnce
	m.run(pass)
	equalStrings(t, "sparse", occurrenceTimes(m.jobs), rfc(at))

	m = secondSim(t, sparse, "UTC", pass.LastPass)
	m.st = State{Missed: MissedOnce, CreatedOn: at.Add(second)}
	if _, ran := m.run(pass); ran || len(m.jobs) != 0 {
		t.Errorf("nothing from before the row was stored: ran %v, jobs %v", ran, m.jobs)
	}
}

// "reads on from where it last sent, and sends a range again when its send failed".
func TestPgBossSecondReadsOnFromHint(t *testing.T) {
	now := minute.Add(30 * second)
	m := secondSim(t, "* * * * * *", "UTC", now.Add(-3*second))

	inserted, _ := m.run(Pass{Now: now, LastPass: now.Add(-3 * second)})
	equalStrings(t, "first", occurrenceTimes(inserted), secondsIn(now.Add(-3*second), now))

	// The next pass of the same instance owes only what came due since, whatever its claim says.
	inserted, _ = m.run(Pass{Now: now.Add(2 * second), LastPass: now.Add(-10 * second)})
	equalStrings(t, "second", occurrenceTimes(inserted), secondsIn(now, now.Add(2*second)))

	// Sends at now+4s fail and change nothing; the evaluation after them sends the whole range.
	if send, ok := m.s.PlanSecond(Pass{Now: now.Add(4 * second), LastPass: now}, m.st); !ok || len(send.Jobs) != 2 {
		t.Errorf("plan at now+4s = %v %v", send, ok)
	}
	inserted, _ = m.run(Pass{Now: now.Add(5 * second), LastPass: now})
	equalStrings(t, "after failures", occurrenceTimes(inserted), secondsIn(now.Add(2*second), now.Add(5*second)))
}

// "counts a range from the first whole second after it opens".
func TestPgBossSecondCountsWholeSeconds(t *testing.T) {
	prior := minute.Add(1500 * time.Millisecond)
	m := secondSim(t, "* * * * * *", "UTC", prior)
	m.run(Pass{Now: minute.Add(3500 * time.Millisecond), LastPass: prior})
	equalStrings(t, "occurrences", occurrenceTimes(m.jobs), rfc(minute.Add(2*second), minute.Add(3*second)))
}

// "sends <cron> in <timezone> the day after the clocks skipped its time, from a pass and from a
// tick" (afterSkippedTime).
func TestPgBossSecondAfterSkippedTime(t *testing.T) {
	for _, tt := range []struct {
		zone, expr, now string
		want            []string
	}{
		{"America/Havana", "30 30 0 * * *", "2026-03-09T04:30:40Z", []string{"2026-03-09T04:30:30Z"}},
		{"America/Havana", "*/10 30 0 * * *", "2026-03-09T04:30:15Z", []string{"2026-03-09T04:30:00Z", "2026-03-09T04:30:10Z"}},
		{"Australia/Lord_Howe", "30 15 2 * * *", "2026-10-04T15:15:40Z", []string{"2026-10-04T15:15:30Z"}},
	} {
		now := ts(t, tt.now)
		m := secondSim(t, tt.expr, tt.zone, now.Add(-30*second))
		m.run(Pass{Now: now, LastPass: now.Add(-30 * second)})
		equalStrings(t, tt.zone+" "+tt.expr+" pass", occurrenceTimes(m.jobs), tt.want)

		tick := secondSim(t, tt.expr, tt.zone, now.Add(-30*second))
		tick.run(Pass{Now: now})
		equalStrings(t, tt.zone+" "+tt.expr+" tick", occurrenceTimes(tick.jobs), tt.want)
	}
}

// "does not warn about a schedule on the day the clocks skip the time it names".
func TestPgBossSecondOnSkippedDay(t *testing.T) {
	now := ts(t, "2026-03-08T12:00:00Z")
	m := secondSim(t, "30 30 0 * * *", "America/Havana", now.Add(-30*second))
	if _, ran := m.run(Pass{Now: now, LastPass: now.Add(-30 * second)}); ran {
		t.Error("sent on the day the time was skipped")
	}
}

// "sends a repeated local time once unless the expression keeps running through that hour" and
// "sends a run through the second copy of a repeated half hour and of two repeated hours".
func TestPgBossSecondRepeatedHour(t *testing.T) {
	first := ts(t, "2026-11-01T05:30:25Z")
	second_ := first.Add(60 * min_)
	for _, tt := range []struct {
		expr, zone string
		now        time.Time
		want       int
	}{
		{"*/10 30 1 * * *", "America/New_York", first, 3},
		{"*/10 30 1 * * *", "America/New_York", second_, 0},
		{"*/10 30 * * * *", "America/New_York", first, 3},
		{"*/10 30 * * * *", "America/New_York", second_, 3},
		{"*/10 * 0-6 * * *", "America/New_York", first, 3},
		{"*/10 * 0-6 * * *", "America/New_York", second_, 3},
		{"30 45 1 * * *", "Australia/Lord_Howe", ts(t, "2026-04-04T14:45:40Z"), 1},
		{"30 45 1 * * *", "Australia/Lord_Howe", ts(t, "2026-04-04T15:15:40Z"), 0},

		{"*/10 * 0-3 * * *", "Australia/Lord_Howe", ts(t, "2026-04-04T14:45:40Z"), 3},
		{"*/10 * 0-3 * * *", "Australia/Lord_Howe", ts(t, "2026-04-04T15:15:40Z"), 3},
		{"*/10 45 1 * * *", "Australia/Lord_Howe", ts(t, "2026-04-04T15:15:40Z"), 0},
		{"*/10 * 0-4 * * *", "Antarctica/Troll", ts(t, "2026-10-25T00:15:40Z"), 3},
		{"*/10 * 0-4 * * *", "Antarctica/Troll", ts(t, "2026-10-25T02:15:40Z"), 3},
		{"*/10 15 2 * * *", "Antarctica/Troll", ts(t, "2026-10-25T00:15:40Z"), 3},
		{"*/10 15 2 * * *", "Antarctica/Troll", ts(t, "2026-10-25T02:15:40Z"), 0},
	} {
		m := secondSim(t, tt.expr, tt.zone, tt.now.Add(-30*second))
		m.run(Pass{Now: tt.now, LastPass: tt.now.Add(-30 * second)})
		if len(m.jobs) != tt.want {
			t.Errorf("%s in %s at %s: sent %d, want %d", tt.expr, tt.zone, tt.now.Format(time.RFC3339), len(m.jobs), tt.want)
		}
	}
}

// "files a minute schedule's repeated local time once unless the expression keeps running through
// that hour", previewSchedule part included.
func TestPgBossMinuteRepeatedHourSlots(t *testing.T) {
	start := ts(t, "2026-11-01T05:29:45Z")
	slotsFiled := func(expr string) []string {
		s := mustNew(t, expr, "America/New_York")
		var slots []string
		for now := start.Add(30 * second); !now.After(start.Add(3660 * second)); now = now.Add(30 * second) {
			m := &sim{s: s, cursor: now.Add(-30 * second)}
			inserted, _ := m.run(Pass{Now: now, LastPass: now.Add(-30 * second)})
			for _, slot := range slotTimes(inserted) {
				if !slices.Contains(slots, slot) {
					slots = append(slots, slot)
				}
			}
		}
		return slots
	}
	equalStrings(t, "30 1", slotsFiled("30 1 * * *"), []string{"05:30:00"})
	equalStrings(t, "0,30 1", slotsFiled("0,30 1 * * *"), []string{"05:30:00"})
	equalStrings(t, "30 0-3", slotsFiled("30 0-3 * * *"), []string{"05:30:00"})
	equalStrings(t, "30 *", slotsFiled("30 * * * *"), []string{"05:30:00", "06:30:00"})
	equalStrings(t, "*/30 0-3", slotsFiled("*/30 0-3 * * *"), []string{"05:30:00", "06:00:00", "06:30:00"})

	listed, err := mustNew(t, "*/30 0-3 * * *", "America/New_York").Preview(start, 2)
	if err != nil {
		t.Fatal(err)
	}
	equalStrings(t, "preview", rfc(listed...), []string{"2026-11-01T05:30:00Z", "2026-11-01T07:00:00Z"})
}

// ---------------------------------------------------------------------------------------------
// scheduleMissedTest.ts. Its cursors start NULL.

// DAILY is twelve hours from the fixed minute, so neither the window nor a ten-minute gap holds it.
const daily = "0 0 * * *"

func minuteSim(t *testing.T, expr, zone string, missed MissedPolicy) *sim {
	t.Helper()
	return &sim{s: mustNew(t, expr, zone), st: State{Missed: missed}}
}

// "sends nothing for a gap by default", "sends one job for the whole gap under once", "reads a
// policy it does not recognize as skip", "reads a nullish policy as none given".
func TestPgBossMissedPolicies(t *testing.T) {
	now := minute.Add(30 * second)
	pass := Pass{Now: now, LastPass: now.Add(-10 * min_)}
	for _, tt := range []struct {
		expr   string
		missed MissedPolicy
		want   []string
	}{
		{"* * * * *", "", []string{"12:00:00"}},
		{"* * * * *", MissedOnce, []string{"12:00:00"}},
		{"* * * * *", "all", []string{"12:00:00"}},
		{daily, "", []string{}},
	} {
		m := minuteSim(t, tt.expr, "UTC", tt.missed)
		m.run(pass)
		equalStrings(t, tt.expr+" "+string(tt.missed), slotTimes(m.jobs), tt.want)
	}

	// Under skip a gap changes nothing; under once the missed occurrence is found, then dropped in
	// favour of the due one.
	s := mustNew(t, "* * * * *", "UTC")
	if _, ok := s.MissedOccurrence(pass, State{Missed: "all"}); ok {
		t.Error("an unknown policy caught up")
	}
	if got, ok := s.MissedOccurrence(pass, State{Missed: MissedOnce}); !ok || !got.Equal(minute.Add(-min_)) {
		t.Errorf("missed = %s %v", got, ok)
	}
}

// "catches up on the second instant of a repeated hour an expression keeps running through".
func TestPgBossMissedSecondInstantOfRepeatedHour(t *testing.T) {
	now := ts(t, "2026-11-01T06:45:30Z")
	m := minuteSim(t, "*/30 0-3 * * *", "America/New_York", MissedOnce)
	m.run(Pass{Now: now, LastPass: now.Add(-3 * time.Hour)})
	equalStrings(t, "slots", slotTimes(m.jobs), []string{"06:30:00"})
}

// missedAt is missedOccurrence(row, kind, lastPass, windowStart) as the tests call it.
func missedAt(t *testing.T, expr, zone, lastPass, windowStart string) string {
	t.Helper()
	s := mustNew(t, expr, zone)
	got, ok := s.MissedOccurrence(Pass{Now: ts(t, windowStart).Add(OccurrenceWindow), LastPass: ts(t, lastPass)}, State{Missed: MissedOnce})
	if !ok {
		return ""
	}
	return got.UTC().Format(time.RFC3339)
}

// "catches up on the second copy of a repeated half hour and of two repeated hours", "reads
// forwards through the second copy of a repeated hour when prev() cannot read back", "takes the
// first copy when prev() answers with the second copy and then skips the first", "reads on past a
// prev() answer the expression does not send at", "catches up across the day after the clocks
// skipped the time an expression names", "finds nothing to catch up on in a gap without an
// occurrence on the day the clocks skipped the time an expression names". The tests that stub
// cron-parser's prev() pin the answer the stubs must not change, which is the per-instant one.
func TestPgBossMissedOccurrence(t *testing.T) {
	for _, tt := range []struct {
		expr, zone, from, until, want string
	}{
		{"*/10 0-3 * * *", "Australia/Lord_Howe", "2026-04-04T14:00:00Z", "2026-04-04T15:24:30Z", "2026-04-04T15:20:00Z"},
		{"50 1 * * *", "Australia/Lord_Howe", "2026-04-04T14:00:00Z", "2026-04-04T15:24:30Z", "2026-04-04T14:50:00Z"},
		{"*/30 0-4 * * *", "Antarctica/Troll", "2026-10-24T22:00:00Z", "2026-10-25T02:45:00Z", "2026-10-25T02:30:00Z"},
		{"30 2 * * *", "Antarctica/Troll", "2026-10-24T22:00:00Z", "2026-10-25T02:45:00Z", "2026-10-25T00:30:00Z"},

		{"*/30 0-3 * * *", "America/New_York", "2026-11-01T04:00:00Z", "2026-11-01T06:45:00Z", "2026-11-01T06:30:00Z"},
		{"30 1 * * *", "America/New_York", "2026-11-01T04:00:00Z", "2026-11-01T06:45:00Z", "2026-11-01T05:30:00Z"},
		{"30 1 * * *", "America/New_York", "2026-11-01T06:00:00Z", "2026-11-01T06:45:00Z", ""},

		{"30 1 * * *", "America/New_York", "2026-06-10T04:00:00Z", "2026-06-10T12:00:00Z", "2026-06-10T05:30:00Z"},

		{"30 0 * * *", "America/Havana", "2026-03-06T12:00:00Z", "2026-03-09T04:29:40Z", "2026-03-07T05:30:00Z"},
		{"30 0 * * *", "America/Havana", "2026-03-08T12:00:00Z", "2026-03-08T13:00:00Z", ""},
	} {
		if got := missedAt(t, tt.expr, tt.zone, tt.from, tt.until); got != tt.want {
			t.Errorf("%s in %s over (%s, %s] = %q, want %q", tt.expr, tt.zone, tt.from, tt.until, got, tt.want)
		}
	}
}

// "catches up across the day after the clocks skipped the time an expression names": the pass.
func TestPgBossMissedHavanaPass(t *testing.T) {
	m := minuteSim(t, "30 0 * * *", "America/Havana", MissedOnce)
	m.run(Pass{Now: ts(t, "2026-03-09T04:30:40Z"), LastPass: ts(t, "2026-03-06T12:00:00Z")})
	equalStrings(t, "slots", slotTimes(m.jobs), []string{"04:30:00"})
	if m.jobs[0].Slot != "2026-03-09 04:30:00" {
		t.Errorf("slot = %q", m.jobs[0].Slot)
	}
}

// "sends nothing when the last pass is inside the due window".
func TestPgBossMissedNoGapInsideWindow(t *testing.T) {
	now := minute.Add(30 * second)
	for _, seconds := range []int{1, 30, 45, 60} {
		p := Pass{Now: now, LastPass: now.Add(-time.Duration(seconds) * second)}
		if _, gap := p.GapSince(); gap {
			t.Errorf("%ds: gap", seconds)
		}
		m := minuteSim(t, "* * * * *", "UTC", MissedOnce)
		m.run(p)
		equalStrings(t, "slots", slotTimes(m.jobs), []string{"12:00:00"})
	}
	if _, gap := (Pass{Now: now, LastPass: now.Add(-61 * second)}).GapSince(); !gap {
		t.Error("61s: no gap")
	}
}

// "does not reach back past the moment the schedule was created".
func TestPgBossMissedCreatedOn(t *testing.T) {
	now := minute.Add(30 * second)
	m := minuteSim(t, daily, "UTC", MissedOnce)
	m.st.CreatedOn = minute.Add(-2*min_ - 30*second)
	m.run(Pass{Now: now, LastPass: now.Add(-10 * min_)})
	equalStrings(t, "slots", slotTimes(m.jobs), []string{})

	// And a created_on older than the gap leaves the last pass as the bound.
	m = minuteSim(t, "* * * * *", "UTC", MissedOnce)
	m.st.CreatedOn = now.Add(-10*min_ - day)
	m.run(Pass{Now: now, LastPass: now.Add(-10 * min_)})
	equalStrings(t, "slots", slotTimes(m.jobs), []string{"12:00:00"})
}

// "reads a last pass it cannot make an instant of as no last pass at all".
func TestPgBossMissedNoLastPass(t *testing.T) {
	now := minute.Add(30 * second)
	m := minuteSim(t, "* * * * *", "UTC", MissedOnce)
	m.run(Pass{Now: now})
	equalStrings(t, "slots", slotTimes(m.jobs), []string{"12:00:00"})
}

// ---------------------------------------------------------------------------------------------
// scheduleTest.ts

// "shouldSendIt fires within the window even when the database clock is far ahead" and "shouldSendIt
// does not fire when the previous occurrence is well outside the window".
func TestPgBossShouldSendIt(t *testing.T) {
	now := ts(t, "2026-06-10T12:34:56.789Z")
	if _, ok := mustNew(t, "* * * * *", "UTC").Due(now); !ok {
		t.Error("every minute is not due")
	}
	if _, ok := mustNew(t, "0 0 1 1 *", "UTC").Due(now); ok {
		t.Error("yearly is due")
	}
	if _, ok := mustNew(t, "0 0 1 1 *", "UTC").Due(ts(t, "2027-01-01T00:00:59.999Z")); !ok {
		t.Error("yearly is not due a minute after new year")
	}
}

// "sends an occurrence landing exactly on the pass clock".
func TestPgBossOccurrenceOnThePassClock(t *testing.T) {
	boundary := ts(t, "2026-06-10T12:35:00Z")
	for _, offset := range []time.Duration{0, -time.Millisecond, time.Millisecond} {
		m := &sim{s: mustNew(t, "* * * * *", "UTC")}
		m.run(Pass{Now: boundary.Add(offset)})
		if len(m.jobs) != 1 {
			t.Errorf("offset %s: %d jobs", offset, len(m.jobs))
		}
	}
	// The window's lower bound is excluded: a pass a minute and a millisecond after an occurrence of
	// an hourly expression does not send it.
	if _, ok := mustNew(t, "35 * * * *", "UTC").Due(boundary.Add(min_)); ok {
		t.Error("an occurrence exactly 60s old is due")
	}
	if _, ok := mustNew(t, "35 * * * *", "UTC").Due(boundary.Add(min_ - time.Nanosecond)); !ok {
		t.Error("an occurrence just under 60s old is not due")
	}
}

// "should send job based on current minute in UTC" and "... in a specified time zone": an
// expression naming the current local minute is due.
func TestPgBossCurrentMinute(t *testing.T) {
	now := ts(t, "2026-06-10T19:07:30Z")
	for _, zone := range []string{"UTC", "America/Los_Angeles"} {
		local := now.In(mustLoad(t, zone))
		expr := local.Format("4") + " " + local.Format("15") + " * * *"
		if _, ok := mustNew(t, expr, zone).Due(now); !ok {
			t.Errorf("%s in %s is not due", expr, zone)
		}
	}
}

// ---------------------------------------------------------------------------------------------
// scheduleReadTest.ts

func TestPgBossPreview(t *testing.T) {
	from := ts(t, "2026-03-01T00:00:00Z")
	tests := []struct {
		name, expr, zone string
		from             time.Time
		count            int
		want             []string
	}{
		// "should return the next occurrences after the reference date"
		{"after the reference date", "0 3 * * *", "UTC", from, 3, []string{"2026-03-01T03:00:00Z", "2026-03-02T03:00:00Z", "2026-03-03T03:00:00Z"}},
		// "should evaluate the expression in the supplied time zone"
		{"time zone", "0 3 * * *", "America/Chicago", from, 1, []string{"2026-03-01T09:00:00Z"}},
		// "should exclude the reference date itself so pages do not overlap"
		{"excludes the reference", "0 3 * * *", "UTC", ts(t, "2026-03-01T03:00:00Z"), 1, []string{"2026-03-02T03:00:00Z"}},
		{"next page", "0 3 * * *", "UTC", ts(t, "2026-03-02T03:00:00Z"), 1, []string{"2026-03-03T03:00:00Z"}},
		// "should start from database time when no reference date is given": the reference is the
		// caller's; an hour of skew moves the first occurrence of an hourly expression.
		{"skewed reference", "0 * * * *", "UTC", ts(t, "2026-03-01T11:30:00Z"), 1, []string{"2026-03-01T12:00:00Z"}},
		{"local reference", "0 * * * *", "UTC", ts(t, "2026-03-01T10:30:00Z"), 1, []string{"2026-03-01T11:00:00Z"}},
		// "should read a falsy time zone as UTC rather than as the host zone"
		{"empty zone is UTC", "0 3 * * *", "", from, 2, []string{"2026-03-01T03:00:00Z", "2026-03-02T03:00:00Z"}},
		// "should agree with the expression the schedule was stored with"
		{"stored schedule", "0 3 * * *", "America/Chicago", from, 2, []string{"2026-03-01T09:00:00Z", "2026-03-02T09:00:00Z"}},
	}
	for _, tt := range tests {
		got, err := mustNew(t, tt.expr, tt.zone).Preview(tt.from, tt.count)
		if err != nil {
			t.Errorf("%s: %v", tt.name, err)
			continue
		}
		equalStrings(t, tt.name, rfc(got...), tt.want)
	}

	// "should default to five occurrences" and "should reject a count outside the supported range".
	s := mustNew(t, "* * * * *", "UTC")
	if got, _ := s.Preview(from, PreviewDefaultCount); len(got) != 5 {
		t.Errorf("default count gave %d", len(got))
	}
	for _, count := range []int{0, -1, 1001} {
		if _, err := s.Preview(from, count); err == nil {
			t.Errorf("count %d accepted", count)
		}
	}
	if got, err := mustNew(t, "0 0 1 1 *", "UTC").Preview(from, PreviewMaxCount); err != nil || len(got) != PreviewMaxCount {
		t.Errorf("count ceiling: %d %v", len(got), err)
	}
}

// The comment above scheduleSlotTest.ts slotsOverSkippedHour: previewSchedule() lists `30 2 * * *`
// at 03:30 EDT on the night New York springs forward, which the pass does not send.
func TestPgBossPreviewSkippedHour(t *testing.T) {
	s := mustNew(t, "30 2 * * *", "America/New_York")
	got, err := s.Preview(ts(t, "2026-03-07T12:00:00Z"), 2)
	if err != nil {
		t.Fatal(err)
	}
	equalStrings(t, "preview", rfc(got...), []string{"2026-03-08T07:30:00Z", "2026-03-09T06:30:00Z"})
	if s.Matches(ts(t, "2026-03-08T07:30:00Z")) {
		t.Error("the pass would send the shifted time")
	}
}

// The Preview rules beyond the two New York cases pg-boss pins. These pin this package's reading
// of cron-parser's walk (see Preview); they are not taken from pg-boss's tests.
func TestPreviewInferredRules(t *testing.T) {
	for _, tt := range []struct {
		name, expr, zone, from string
		count                  int
		want                   []string
	}{
		{"skipped hour shifted when the landing hour is not named", "30 1-2 * * *", "America/New_York", "2026-03-08T05:00:00Z", 2,
			[]string{"2026-03-08T06:30:00Z", "2026-03-08T07:30:00Z"}},
		{"skipped hour not shifted when the landing hour is named", "30 2-3 * * *", "America/New_York", "2026-03-08T05:00:00Z", 2,
			[]string{"2026-03-08T07:30:00Z", "2026-03-09T06:30:00Z"}},
		{"skipped hour not shifted for all 24 hours", "30 * * * *", "America/New_York", "2026-03-08T06:00:00Z", 2,
			[]string{"2026-03-08T06:30:00Z", "2026-03-08T07:30:00Z"}},
		{"walk started after the change does not shift", "30 2 * * *", "America/New_York", "2026-03-08T07:10:00Z", 1,
			[]string{"2026-03-09T06:30:00Z"}},
		{"Havana's midnight change does not shift", "30 0 * * *", "America/Havana", "2026-03-07T12:00:00Z", 1,
			[]string{"2026-03-09T04:30:00Z"}},
		{"Lord Howe's half-hour gap does not shift", "15 2 * * *", "Australia/Lord_Howe", "2026-10-03T12:00:00Z", 1,
			[]string{"2026-10-04T15:15:00Z"}},
		{"one-hour repeat: first copy only", "30 1 * * *", "America/New_York", "2026-11-01T04:00:00Z", 2,
			[]string{"2026-11-01T05:30:00Z", "2026-11-02T06:30:00Z"}},
		{"walk started in the second copy lists it", "30 1 * * *", "America/New_York", "2026-11-01T06:10:00Z", 1,
			[]string{"2026-11-01T06:30:00Z"}},
		{"Sydney one-hour repeat: first copy only", "30 2 * * *", "Australia/Sydney", "2026-04-04T12:00:00Z", 2,
			[]string{"2026-04-04T15:30:00Z", "2026-04-05T16:30:00Z"}},
		{"Lord Howe half-hour repeat: both copies", "50 1 * * *", "Australia/Lord_Howe", "2026-04-04T12:00:00Z", 2,
			[]string{"2026-04-04T14:50:00Z", "2026-04-04T15:20:00Z"}},
		{"Troll two-hour repeat: both copies", "30 2 * * *", "Antarctica/Troll", "2026-10-24T22:00:00Z", 2,
			[]string{"2026-10-25T00:30:00Z", "2026-10-25T02:30:00Z"}},
	} {
		got, err := mustNew(t, tt.expr, tt.zone).Preview(ts(t, tt.from), tt.count)
		if err != nil {
			t.Fatal(err)
		}
		equalStrings(t, tt.name, rfc(got...), tt.want)
	}
}
