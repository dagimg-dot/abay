package timekeeper_test

import (
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dagimg-dot/abay"
	"github.com/dagimg-dot/abay/internal/timekeeper"
)

// scheduleSlotTest.ts:146 'files a cron occurrence under the minute it falls in, whichever minute
// the passes run in', and scheduleTest.ts:30 'should send job based on every minute expression'.
func TestMinuteScheduleSendsOncePerOccurrence(t *testing.T) {
	T0 := time.Date(2026, 1, 1, 12, 0, 15, 0, time.UTC)
	e := newEnv(t, T0)
	e.createQueue("q", abay.QueueOptions{})
	tk := e.newTK()
	e.start(tk)
	if !e.lastPass().Equal(T0) {
		t.Fatalf("first pass stamped %v", e.lastPass())
	}
	e.store("q", "30 */2 * * * *", nil, timekeeper.Options{})

	// 12:00:45, a pass in the minute of the occurrence at 12:00:30.
	e.advanceTo(T0.Add(30 * second))
	if n := e.jobs("q"); n != 1 {
		t.Fatalf("after 12:00:45: %d jobs", n)
	}
	// 12:01:15, the occurrence is still in the window but the cursor has passed it.
	e.advanceTo(T0.Add(60 * second))
	if n := e.jobs("q"); n != 1 {
		t.Fatalf("after 12:01:15: %d jobs", n)
	}
	e.advanceTo(T0.Add(150 * second))
	if n := e.jobs("q"); n != 2 {
		t.Fatalf("after 12:02:45: %d jobs", n)
	}
	// Many more passes within and past the window send nothing more than one per occurrence.
	e.advanceTo(T0.Add(10 * minute))
	if n := e.jobs("q"); n != 5 {
		t.Fatalf("after 12:10:15: %d jobs, want 5", n)
	}
	if got := e.sentOn("q", ""); !got.Equal(time.Date(2026, 1, 1, 12, 8, 30, 0, time.UTC)) {
		t.Errorf("sent_on = %v", got)
	}
	noErrors(t, e.rec)
}

// scheduleSlotTest.ts:287 'files each minute of an expression whose occurrences land either side of
// one'.
func TestMinuteScheduleOccurrencesEitherSideOfAMinute(t *testing.T) {
	T0 := time.Date(2026, 1, 1, 12, 0, 15, 0, time.UTC)
	e := newEnv(t, T0)
	e.createQueue("q", abay.QueueOptions{})
	e.store("q", "0,59 1,2 * * * *", nil, timekeeper.Options{})
	e.start(e.newTK())
	e.advanceTo(T0.Add(60 * second))
	if n := e.jobs("q"); n != 1 {
		t.Fatalf("12:01:15: %d", n)
	}
	e.advanceTo(T0.Add(120 * second))
	if n := e.jobs("q"); n != 2 {
		t.Fatalf("12:02:15: %d", n)
	}
	e.advanceTo(T0.Add(180 * second))
	if n := e.jobs("q"); n != 2 {
		t.Fatalf("12:03:15: %d, want 2 (one per minute)", n)
	}
}

// scheduleTest.ts:44 'should set job metadata correctly' and scheduleTest.ts:965 'sends an
// occurrence landing exactly on the pass clock'.
func TestMinuteScheduleJobFieldsAndOccurrenceOnPassClock(t *testing.T) {
	T0 := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	e := newEnv(t, T0.Add(-time.Second))
	e.createQueue("q", abay.QueueOptions{})
	e.store("q", "* * * * *", map[string]string{"hello": "world"}, timekeeper.Options{Job: timekeeper.JobOptions{
		RetryLimit: ptr(42), SingletonSeconds: 5, Priority: 7, ExpireInSeconds: ptr(77), Group: &timekeeper.Group{ID: "g1"},
	}})
	e.setDB(T0)
	e.clock.Advance(time.Second)
	e.start(e.newTK())

	jobs, err := e.client.FindJobs(e.ctx, "q", abay.FindJobsOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != 1 {
		t.Fatalf("a pass on 12:00:00 sent %d jobs for the occurrence at 12:00:00", len(jobs))
	}
	var retryLimit, priority, expire int
	var singletonOn *time.Time
	var group, data string
	err = e.pool.QueryRow(e.ctx, `SELECT retry_limit, priority, expire_seconds, singleton_on, group_id, data::text FROM `+e.schema+`.job WHERE name = 'q'`).
		Scan(&retryLimit, &priority, &expire, &singletonOn, &group, &data)
	if err != nil {
		t.Fatal(err)
	}
	if retryLimit != 42 || priority != 7 || expire != 77 || singletonOn == nil || group != "g1" || data != `{"hello": "world"}` {
		t.Errorf("job fields: retry %d priority %d expire %d slot %v group %q data %s", retryLimit, priority, expire, singletonOn, group, data)
	}
}

// scheduleMissedTest.ts:566 'sends one job for an outage under once', 582 'sends nothing for an
// outage by default', 365 'does not reach back past the moment the schedule was created'.
func TestMissedSkipVersusOnce(t *testing.T) {
	T0 := time.Date(2026, 1, 1, 12, 0, 15, 0, time.UTC)
	e := newEnv(t, T0)
	for _, q := range []string{"skip", "once", "late"} {
		e.createQueue(q, abay.QueueOptions{})
	}
	x := e.newTK()
	e.start(x)
	e.store("skip", "5 12 * * *", nil, timekeeper.Options{})
	e.store("once", "5 12 * * *", nil, timekeeper.Options{Missed: "once"})
	e.advanceTo(T0.Add(60 * second))
	x.Stop()

	// Nothing runs until 12:10:15. A schedule written at 12:07, during the outage, owes nothing
	// from before it existed.
	e.jump(time.Date(2026, 1, 1, 12, 7, 0, 0, time.UTC))
	e.store("late", "5 12 * * *", nil, timekeeper.Options{Missed: "once"})
	e.jump(time.Date(2026, 1, 1, 12, 10, 15, 0, time.UTC))
	y := e.newTK()
	e.start(y)
	if got := map[string]int{"skip": e.jobs("skip"), "once": e.jobs("once"), "late": e.jobs("late")}; got["skip"] != 0 || got["once"] != 1 || got["late"] != 0 {
		t.Fatalf("after the outage: %v, want skip 0, once 1, late 0", got)
	}
	if got := e.sentOn("once", ""); !got.Equal(time.Date(2026, 1, 1, 12, 5, 0, 0, time.UTC)) {
		t.Errorf("once cursor = %v", got)
	}
	// Passes keep running: no second catch-up.
	e.advanceTo(time.Date(2026, 1, 1, 12, 13, 0, 0, time.UTC))
	if n := e.jobs("once"); n != 1 {
		t.Errorf("once after more passes: %d", n)
	}
}

// scheduleSlotTest.ts:366 and 370: the night New York goes back. 01:30 comes round twice, at 05:30
// and 06:30 UTC. A daily expression sends the first only; one naming every hour sends both.
func TestDSTRepeatedHourNewYork(t *testing.T) {
	start := time.Date(2026, 11, 1, 5, 29, 45, 0, time.UTC) // 01:29:45 EDT
	e := newEnv(t, start)
	e.createQueue("daily", abay.QueueOptions{})
	e.createQueue("hourly", abay.QueueOptions{})
	e.start(e.newTK())
	e.store("daily", "30 1 * * *", nil, timekeeper.Options{TimeZone: "America/New_York"})
	e.store("hourly", "30 * * * *", nil, timekeeper.Options{TimeZone: "America/New_York"})

	e.advanceTo(start.Add(30 * second)) // 01:30:15 EDT
	if d, h := e.jobs("daily"), e.jobs("hourly"); d != 1 || h != 1 {
		t.Fatalf("first 01:30: daily %d hourly %d", d, h)
	}
	e.jump(start.Add(3600 * second)) // 01:29:45 EST
	e.advanceTo(start.Add(3630 * second))
	e.advanceTo(start.Add(3660 * second))
	if d, h := e.jobs("daily"), e.jobs("hourly"); d != 1 || h != 2 {
		t.Fatalf("second 01:30: daily %d hourly %d, want 1 and 2", d, h)
	}
	got := e.createdOn("hourly")
	want := []time.Time{start.Add(30 * second), start.Add(3630 * second)}
	if !equalTimes(got, want) {
		t.Errorf("hourly jobs at %s", fmtTimes(got))
	}
}

// scheduleSlotTest.ts:398 and 402: the night New York springs forward, 02:30 does not exist.
func TestDSTSkippedHourNewYork(t *testing.T) {
	start := time.Date(2026, 3, 8, 6, 59, 45, 0, time.UTC) // 01:59:45 EST
	e := newEnv(t, start)
	e.createQueue("skipped", abay.QueueOptions{})
	e.createQueue("exists", abay.QueueOptions{})
	e.start(e.newTK())
	e.store("skipped", "30 2 * * *", nil, timekeeper.Options{TimeZone: "America/New_York"})
	e.store("exists", "30 3 * * *", nil, timekeeper.Options{TimeZone: "America/New_York"})

	e.jump(time.Date(2026, 3, 8, 7, 29, 45, 0, time.UTC))
	e.advanceTo(time.Date(2026, 3, 8, 7, 30, 15, 0, time.UTC))
	e.advanceTo(time.Date(2026, 3, 8, 7, 45, 0, 0, time.UTC))
	if s, x := e.jobs("skipped"), e.jobs("exists"); s != 0 || x != 1 {
		t.Fatalf("spring forward: skipped %d exists %d, want 0 and 1", s, x)
	}
}

// A broken row's warning reaches OnWarning after loadMu is released, from a pass and from a
// reload, so a hook or a warning write that blocks never holds up the reads that need it.
func TestBrokenRowWarnsOutsideLoadLock(t *testing.T) {
	t.Parallel()
	e := newEnv(t, time.Date(2026, 1, 1, 12, 0, 15, 0, time.UTC))
	e.createQueue("broken", abay.QueueOptions{})
	e.insertRow("broken", "", "cron", "* * * * *", "Mars/Phobos", `{}`)
	var (
		tk   *timekeeper.Timekeeper
		mu   sync.Mutex
		held []bool
	)
	tk = e.newTK(func(c *timekeeper.Config) {
		c.OnWarning = func(kind, msg string, data map[string]any) {
			mu.Lock()
			held = append(held, timekeeper.LoadLocked(tk))
			mu.Unlock()
			e.rec.onWarning(kind, msg, data)
		}
	})
	e.start(tk)
	e.exec(`UPDATE ` + e.schema + `.schedule SET timezone = 'Mars/Deimos' WHERE name = 'broken'`)
	tk.Reload()
	deadline := time.Now().Add(10 * time.Second)
	for len(e.rec.warningsOf(timekeeper.WarningInvalidSchedule)) < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("warnings %v", e.rec.warningsOf(timekeeper.WarningInvalidSchedule))
		}
		time.Sleep(10 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(held, []bool{false, false}) {
		t.Fatalf("loadMu held during the warnings: %v", held)
	}
}

// scheduleTest.ts:935 'one unusable schedule row does not stop every other schedule from firing',
// 1021 'an unusable schedule row warns once, not on every pass', 1045 'a stored schedule with an
// empty expression is skipped with a warning', 1066 'a repaired schedule row warns again if it
// breaks a second time', 1094 'editing an unusable schedule row into a different unusable state
// warns again'; scheduleSecondTest.ts:337 and 497 (job fields that cannot be resolved, a
// key_strict_fifo queue without a singletonKey).
func TestBrokenRowsWarnOnceAndOthersFire(t *testing.T) {
	T0 := time.Date(2026, 1, 1, 12, 0, 15, 0, time.UTC)
	e := newEnv(t, T0)
	for _, q := range []string{"broken", "empty", "blank", "options", "healthy"} {
		e.createQueue(q, abay.QueueOptions{})
	}
	e.createQueue("fifo", abay.QueueOptions{Policy: abay.PolicyKeyStrictFIFO})
	e.insertRow("broken", "", "cron", "* * * * *", "Mars/Phobos", `{}`)
	e.insertRow("empty", "", "cron", "", "UTC", `{}`)
	e.insertRow("blank", "", "cron", "  ", "UTC", `{}`)
	e.insertRow("options", "", "cron", "* * * * *", "UTC", `{"retryLimit": "many"}`)
	e.insertRow("fifo", "", "cron", "* * * * *", "UTC", `{}`)
	e.store("healthy", "* * * * *", nil, timekeeper.Options{})

	e.start(e.newTK())
	e.advanceTo(T0.Add(5 * minute))

	warned := map[string]int{}
	for _, w := range e.rec.warningsOf(timekeeper.WarningInvalidSchedule) {
		warned[w.data["queue"].(string)]++
	}
	for _, q := range []string{"broken", "empty", "blank", "options", "fifo"} {
		if warned[q] != 1 {
			t.Errorf("%s warned %d times over ten passes, want 1", q, warned[q])
		}
	}
	if warned["healthy"] != 0 {
		t.Errorf("healthy warned")
	}
	for _, w := range e.rec.warningsOf(timekeeper.WarningInvalidSchedule) {
		if w.data["queue"] == "empty" && !strings.Contains(w.msg, "non-empty") {
			t.Errorf("empty expression warning: %s", w.msg)
		}
		if w.data["queue"] == "broken" && !strings.Contains(w.msg, "Mars/Phobos") {
			t.Errorf("zone warning does not name the zone: %s", w.msg)
		}
	}
	if n := e.jobs("healthy"); n != 5 {
		t.Errorf("healthy sent %d jobs in five minutes", n)
	}
	for _, q := range []string{"broken", "empty", "blank", "options", "fifo"} {
		if n := e.jobs(q); n != 0 {
			t.Errorf("%s sent %d jobs", q, n)
		}
	}

	// Repaired, then broken again: warns again. Edited into another broken state: warns again.
	e.exec(`UPDATE ` + e.schema + `.schedule SET timezone = 'UTC' WHERE name = 'broken'`)
	e.advanceTo(T0.Add(6 * minute))
	e.exec(`UPDATE ` + e.schema + `.schedule SET timezone = 'Mars/Phobos' WHERE name = 'broken'`)
	e.advanceTo(T0.Add(7 * minute))
	e.exec(`UPDATE ` + e.schema + `.schedule SET timezone = 'Mars/Deimos' WHERE name = 'broken'`)
	e.advanceTo(T0.Add(8 * minute))
	n := 0
	for _, w := range e.rec.warningsOf(timekeeper.WarningInvalidSchedule) {
		if w.data["queue"] == "broken" {
			n++
		}
	}
	if n != 3 {
		t.Errorf("broken warned %d times after repair and two breaks, want 3", n)
	}
	noErrors(t, e.rec)
}

// RRULE is not ported: a row of kind rrule is skipped with one warning, and the others fire.
func TestRRuleRowSkippedWithOneWarning(t *testing.T) {
	T0 := time.Date(2026, 1, 1, 12, 0, 15, 0, time.UTC)
	e := newEnv(t, T0)
	e.createQueue("rule", abay.QueueOptions{})
	e.createQueue("cron", abay.QueueOptions{})
	e.insertRow("rule", "", "rrule", "FREQ=MINUTELY", "UTC", `{}`)
	e.store("cron", "* * * * *", nil, timekeeper.Options{})
	e.start(e.newTK())
	e.advanceTo(T0.Add(3 * minute))

	ws := e.rec.warningsOf(timekeeper.WarningInvalidSchedule)
	if len(ws) != 1 || ws[0].data["queue"] != "rule" || !strings.Contains(ws[0].msg, "RRULE") {
		t.Fatalf("warnings = %+v", ws)
	}
	if r, c := e.jobs("rule"), e.jobs("cron"); r != 0 || c != 3 {
		t.Errorf("rule %d cron %d", r, c)
	}
}

// scheduleLastJobTest.ts:74 'should record the job the schedule created', 90 'should record each
// key independently', 155 'leaves updatedOn alone when a schedule fires'; and Wake.
func TestLastJobIDAndWake(t *testing.T) {
	T0 := time.Date(2026, 1, 1, 12, 0, 15, 0, time.UTC)
	e := newEnv(t, T0)
	e.createQueue("q", abay.QueueOptions{})
	e.createQueue("later", abay.QueueOptions{})
	e.createQueue("quiet", abay.QueueOptions{})
	e.store("q", "* * * * *", nil, timekeeper.Options{Key: "a"})
	e.store("q", "*/2 * * * *", nil, timekeeper.Options{Key: "b"})
	e.store("later", "* * * * *", nil, timekeeper.Options{Job: timekeeper.JobOptions{StartAfterSeconds: 3600}})
	e.store("quiet", "0 0 1 1 *", nil, timekeeper.Options{})
	before, _ := timekeeper.Get(e.ctx, e.pool, e.schema, "q", "a")

	e.start(e.newTK())
	e.advanceTo(T0.Add(150 * second))

	a, _ := timekeeper.Get(e.ctx, e.pool, e.schema, "q", "a")
	b, _ := timekeeper.Get(e.ctx, e.pool, e.schema, "q", "b")
	// Both keys last fired in the pass at 12:02:15, each with a job of its own.
	newest := map[string]bool{}
	rows, err := e.pool.Query(e.ctx, `SELECT id::text FROM `+e.schema+`.job WHERE name = 'q' AND created_on = $1`, time.Date(2026, 1, 1, 12, 2, 15, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id string
		_ = rows.Scan(&id)
		newest[id] = true
	}
	rows.Close()
	if n := e.jobs("q"); n != 3 || len(newest) != 2 {
		t.Fatalf("q has %d jobs, %d from the last pass", n, len(newest))
	}
	if !newest[a.LastJobID] || !newest[b.LastJobID] || a.LastJobID == b.LastJobID {
		t.Errorf("last jobs a %q b %q, newest %v", a.LastJobID, b.LastJobID, newest)
	}
	if !a.UpdatedOn.Equal(before.UpdatedOn) {
		t.Errorf("firing moved updated_on from %v to %v", before.UpdatedOn, a.UpdatedOn)
	}

	woken := map[string]int{}
	for _, q := range e.rec.wokenQueues() {
		woken[q]++
	}
	if woken["q"] == 0 || woken["later"] != 0 || woken["quiet"] != 0 {
		t.Errorf("woken = %v: want q, not the deferred or the idle queue", woken)
	}
	if e.jobs("later") == 0 {
		t.Errorf("deferred queue got no job")
	}
}

// scheduleTest.ts:60 'should send a job whose throttle slot is taken to the next slot under
// singletonNextSlot'.
func TestSingletonNextSlot(t *testing.T) {
	T0 := time.Date(2026, 1, 1, 12, 0, 30, 0, time.UTC) // 30 seconds into a 10-minute slot
	e := newEnv(t, T0)
	e.createQueue("q", abay.QueueOptions{})
	if id, err := e.client.SendThrottled(e.ctx, "q", nil, 10*minute, "", abay.SendOptions{}); err != nil || id == "" {
		t.Fatalf("held job: %q %v", id, err)
	}
	e.store("q", "* * * * *", nil, timekeeper.Options{Job: timekeeper.JobOptions{SingletonSeconds: 600, SingletonNextSlot: true}})
	e.start(e.newTK())
	e.advanceTo(T0.Add(30 * second))

	rows, err := e.pool.Query(e.ctx, `SELECT singleton_on FROM `+e.schema+`.job WHERE name = 'q' ORDER BY singleton_on`)
	if err != nil {
		t.Fatal(err)
	}
	var slots []time.Time
	for rows.Next() {
		var s time.Time
		_ = rows.Scan(&s)
		slots = append(slots, s)
	}
	rows.Close()
	if len(slots) != 2 || slots[1].Sub(slots[0]) != 10*minute {
		t.Fatalf("slots %v, want two 10 minutes apart", slots)
	}
	s, _ := timekeeper.Get(e.ctx, e.pool, e.schema, "q", "")
	if s.LastJobID == "" {
		t.Errorf("the next-slot job was not recorded as the last job")
	}
	noErrors(t, e.rec)
}

// scheduleTest.ts:184 'should force a clock skew warning', 575 'names the direction a skewed
// database clock runs in', 559 'cacheClockSkew keeps the last-known-good skew when the time query
// fails'.
func TestClockSkewWarning(t *testing.T) {
	T0 := time.Date(2026, 1, 1, 12, 0, 15, 0, time.UTC)
	e := newEnv(t, T0)

	// The database runs 90 seconds ahead: this instance's clock is the slower one.
	e.setDB(T0.Add(90 * second))
	tk := e.newTK(func(c *timekeeper.Config) { c.ClockMonitorInterval = time.Second })
	if err := tk.Start(e.ctx); err != nil {
		t.Fatal(err)
	}
	e.settle()
	ws := e.rec.warningsOf(timekeeper.WarningClockSkew)
	if len(ws) != 1 || ws[0].data["direction"] != "slower" || ws[0].data["seconds"] != 90.0 {
		t.Fatalf("warnings = %+v", ws)
	}
	if tk.Skew() != 90*second {
		t.Errorf("skew = %s", tk.Skew())
	}
	// The pass evaluates at database time: the claim stamp is the database's.
	if !e.lastPass().Equal(T0.Add(90 * second)) {
		t.Errorf("cron_on = %v", e.lastPass())
	}

	// Now 90 seconds behind: faster. Under the threshold: no warning.
	e.setDB(T0.Add(-89 * second))
	e.clock.Advance(time.Second)
	e.settle()
	ws = e.rec.warningsOf(timekeeper.WarningClockSkew)
	if len(ws) != 2 || ws[1].data["direction"] != "faster" {
		t.Fatalf("warnings = %+v", ws)
	}
	e.setDB(T0.Add(2*second + 59*second))
	e.clock.Advance(time.Second)
	e.settle()
	if n := len(e.rec.warningsOf(timekeeper.WarningClockSkew)); n != 2 {
		t.Errorf("59s of skew warned")
	}

	// A failed reading keeps the last good skew.
	e.exec(`DROP TABLE ` + e.schema + `.test_clock`)
	e.clock.Advance(time.Second)
	e.settle()
	if tk.Skew() != 59*second {
		t.Errorf("skew after a failed reading = %s, want 59s", tk.Skew())
	}
	found := false
	for _, err := range e.rec.errors() {
		if strings.Contains(err.Error(), "clock skew") {
			found = true
		}
	}
	if !found {
		t.Errorf("failed skew reading not reported: %v", e.rec.errors())
	}
}
