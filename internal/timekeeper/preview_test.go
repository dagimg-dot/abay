package timekeeper_test

import (
	"errors"
	"regexp"
	"slices"
	"testing"
	"time"

	"github.com/dagimg-dot/abay"
	"github.com/dagimg-dot/abay/internal/timekeeper"
)

// Preview's time budget and its agreement with what the pass sends. The ported scheduleReadTest
// cases run on the public API, in the root package's schedule_preview_test.go.

// scheduleReadTest.ts 'should give up on a walk that outruns its time budget': the clock the budget
// reads moves a second at every reading, so the budget is spent within a couple of occurrences.
func TestPreviewTimeBudget(t *testing.T) {
	t.Parallel()
	clock := t0
	now := func() time.Time {
		clock = clock.Add(time.Second)
		return clock
	}
	_, err := timekeeper.Preview("* * * * *", "", t0, 100, now)
	if err == nil || !regexp.MustCompile(`gave up after 1s with \d+ of 100 occurrences of "\* \* \* \* \*"`).MatchString(err.Error()) {
		t.Fatalf("got %v, want the budget's error", err)
	}
	if errors.Is(err, timekeeper.ErrInvalidSchedule) {
		t.Fatalf("the budget's error is not about the expression: %v", err)
	}
	// One occurrence is never short of its count, so it never gives up.
	if got, err := timekeeper.Preview("* * * * *", "", t0, 1, now); err != nil || len(got) != 1 {
		t.Fatalf("count 1: %v, %v", got, err)
	}

	// The real clock: the sparsest expressions pg-boss names reach the ceiling well inside the
	// budget, since abay's walk does not step through each candidate date.
	for _, expr := range []string{"0 0 29 2 *", "0 0 1 1 *", "FREQ=YEARLY;BYMONTH=2;BYMONTHDAY=29"} {
		began := time.Now()
		got, err := timekeeper.Preview(expr, "", t0, timekeeper.PreviewMaxCount, time.Now)
		if err != nil || len(got) != timekeeper.PreviewMaxCount {
			t.Fatalf("%q: %d occurrences, %v", expr, len(got), err)
		}
		t.Logf("%q: %d occurrences in %s", expr, len(got), time.Since(began))
	}
}

// preview is Preview with the real budget, failing the test on error.
func preview(t *testing.T, expr, tz string, from time.Time, count int) []time.Time {
	t.Helper()
	got, err := timekeeper.Preview(expr, tz, from, count, time.Now)
	if err != nil {
		t.Fatalf("Preview %q: %v", expr, err)
	}
	return got
}

// upTo keeps the times at or before limit.
func upTo(ts []time.Time, limit time.Time) []time.Time {
	var out []time.Time
	for _, t := range ts {
		if !t.After(limit) {
			out = append(out, t)
		}
	}
	return out
}

func wantSame(t *testing.T, what string, sent, listed []time.Time) {
	t.Helper()
	if !equalTimes(sent, listed) {
		t.Errorf("%s: sent %s, preview %s", what, fmtUTC(sent), fmtUTC(listed))
	}
}

func fmtUTC(ts []time.Time) []string {
	out := make([]string, len(ts))
	for i, t := range ts {
		out[i] = t.UTC().Format("01-02T15:04:05Z")
	}
	return out
}

// abay: what the pass sends, run on the job_now() test clock, against what Preview lists from the
// instant the schedule was stored. Away from DST changes, and at a precision that sends every
// occurrence, they agree. Where they do not, the difference is the one PreviewSchedule documents.
func TestPreviewAgreesWithSends(t *testing.T) {
	t.Parallel()

	// Minute precision, UTC: a cron expression and RRULEs, one occurrence a minute at most. The
	// last pass is 30s after the end, so every occurrence up to the end is sent by then.
	t.Run("minute", func(t *testing.T) {
		t.Parallel()
		T0 := time.Date(2026, 1, 1, 12, 0, 15, 0, time.UTC)
		end := T0.Add(40 * time.Minute)
		e := newEnv(t, T0)
		cases := map[string]string{
			"cron7":    "*/7 * * * *",
			"cronlist": "3,4,30 12 * * *",
			"minutely": "FREQ=MINUTELY;INTERVAL=7",
			"hourly":   "FREQ=HOURLY;BYMINUTE=5,6,33",
		}
		for q, expr := range cases {
			e.createQueue(q, abay.QueueOptions{})
			e.store(q, expr, nil, timekeeper.Options{})
		}
		e.start(e.newTK())
		sent := map[string][]time.Time{}
		for q := range cases {
			sent[q] = nil
		}
		// One queue at a time would rerun the clock, so step once and read every queue's cursor.
		e.stepAll(end.Add(30*time.Second), sent)
		for q, expr := range cases {
			wantSame(t, expr, sent[q], upTo(preview(t, expr, "", T0, 100), end))
		}
		noErrors(t, e.rec)
	})

	// Second precision sends every occurrence of a 6-field expression; minute precision sends one
	// job per UTC minute, filed under the first occurrence of that minute.
	t.Run("second", func(t *testing.T) {
		t.Parallel()
		T0 := time.Date(2026, 1, 1, 12, 0, 0, 500*int(time.Millisecond), time.UTC)
		end := T0.Add(3 * time.Minute)
		e := newEnv(t, T0)
		const expr = "*/20 * * * * *"
		e.createQueue("sec", abay.QueueOptions{})
		e.createQueue("min", abay.QueueOptions{})
		e.store("sec", expr, nil, timekeeper.Options{Precision: "second"})
		e.store("min", expr, nil, timekeeper.Options{})
		e.start(e.newTK())
		sent := map[string][]time.Time{"sec": nil, "min": nil}
		e.stepAll(end.Add(30*time.Second), sent)
		listed := upTo(preview(t, expr, "", T0, 100), end)
		// The ticks run a second at a time to the last step, past the end.
		wantSame(t, "second precision", upTo(sent["sec"], end), listed)
		var firsts []time.Time
		for _, x := range listed {
			if x.Second() == 0 {
				firsts = append(firsts, x)
			}
		}
		wantSame(t, "minute precision against the first of each minute", sent["min"], firsts)
		noErrors(t, e.rec)
	})

	// The night New York's clocks go back. An expression that names every hour, and an HOURLY
	// rule, send and list both copies of 01:00-01:59. `*/30 0-3 * * *` keeps the repeated hour,
	// so the pass sends both copies too, where cron-parser's walk lists the first only.
	t.Run("fall back", func(t *testing.T) {
		t.Parallel()
		const tz = "America/New_York"
		T0 := time.Date(2026, 11, 1, 4, 10, 0, 0, time.UTC)  // 00:10 EDT
		end := time.Date(2026, 11, 1, 8, 20, 0, 0, time.UTC) // 03:20 EST
		e := newEnv(t, T0)
		cases := map[string]string{
			"hourly": "0 * * * *",
			"rule":   "FREQ=HOURLY;BYMINUTE=0,30",
			"run":    "*/30 0-3 * * *",
		}
		for q, expr := range cases {
			e.createQueue(q, abay.QueueOptions{})
			e.store(q, expr, nil, timekeeper.Options{TimeZone: tz})
		}
		e.start(e.newTK())
		sent := map[string][]time.Time{"hourly": nil, "rule": nil, "run": nil}
		e.stepAll(end.Add(30*time.Second), sent)
		wantSame(t, "hourly", sent["hourly"], upTo(preview(t, cases["hourly"], tz, T0, 100), end))
		wantSame(t, "rule", sent["rule"], upTo(preview(t, cases["rule"], tz, T0, 100), end))

		listed := upTo(preview(t, cases["run"], tz, T0, 100), end)
		second := []time.Time{time.Date(2026, 11, 1, 6, 0, 0, 0, time.UTC), time.Date(2026, 11, 1, 6, 30, 0, 0, time.UTC)}
		for _, x := range second {
			if slices.ContainsFunc(listed, x.Equal) {
				t.Fatalf("the walk lists the second copy %v: %v", x, fmtUTC(listed))
			}
		}
		want := append(slices.Clone(listed), second...)
		slices.SortFunc(want, time.Time.Compare)
		wantSame(t, "run: the walk plus the second copy", sent["run"], want)
		noErrors(t, e.rec)
	})

	// The night New York's clocks go forward: 02:30 does not exist. cron-parser lists it at 03:30
	// EDT, and the pass sends nothing that night. The RRULE drops it in both.
	t.Run("spring forward", func(t *testing.T) {
		t.Parallel()
		const tz = "America/New_York"
		T0 := time.Date(2026, 3, 8, 6, 0, 0, 0, time.UTC)  // 01:00 EST
		end := time.Date(2026, 3, 8, 8, 0, 0, 0, time.UTC) // 04:00 EDT
		e := newEnv(t, T0)
		e.createQueue("cron", abay.QueueOptions{})
		e.createQueue("rule", abay.QueueOptions{})
		e.store("cron", "30 2 * * *", nil, timekeeper.Options{TimeZone: tz})
		e.store("rule", "FREQ=DAILY;BYHOUR=2;BYMINUTE=30", nil, timekeeper.Options{TimeZone: tz})
		e.start(e.newTK())
		sent := map[string][]time.Time{"cron": nil, "rule": nil}
		e.stepAll(end.Add(30*time.Second), sent)
		wantSame(t, "cron sends", sent["cron"], nil)
		wantSame(t, "cron lists 03:30 EDT", upTo(preview(t, "30 2 * * *", tz, T0, 5), end), []time.Time{time.Date(2026, 3, 8, 7, 30, 0, 0, time.UTC)})
		wantSame(t, "rule", sent["rule"], upTo(preview(t, "FREQ=DAILY;BYHOUR=2;BYMINUTE=30", tz, T0, 5), end))
		noErrors(t, e.rec)
	})
}

// stepAll runs the timers up to `to` as advanceTo does, one at a time, and appends, for each queue
// in sent, the cursor (schedule.sent_on) of every step that sent it a job: the occurrence of that
// job. A step that sends a queue more than one job fails the test, since only the last would show.
// Each schedule has the default key.
func (e *env) stepAll(to time.Time, sent map[string][]time.Time) {
	e.t.Helper()
	counts := map[string]int{}
	for q := range sent {
		counts[q] = e.jobs(q)
	}
	for range 100000 {
		pending := e.clock.Pending()
		if len(pending) == 0 || pending[0].After(to) {
			return
		}
		next := pending[0]
		e.setDB(next)
		e.clock.Advance(next.Sub(e.clock.Now()))
		e.settle()
		for q := range sent {
			m := e.jobs(q)
			switch {
			case m == counts[q]+1:
				sent[q] = append(sent[q], e.sentOn(q, ""))
			case m != counts[q]:
				e.t.Fatalf("%s: one step sent %d jobs", q, m-counts[q])
			}
			counts[q] = m
		}
	}
}
