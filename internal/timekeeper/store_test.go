package timekeeper_test

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/dagimg-dot/abay"
	"github.com/dagimg-dot/abay/internal/plans"
	"github.com/dagimg-dot/abay/internal/timekeeper"
)

var t0 = time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)

func ptr[T any](v T) *T { return &v }

// scheduleTest.ts:283-450 (keys, update, remove, filters), scheduleReadTest.ts:14-60 (getSchedule),
// scheduleTest.ts:108 (remove).
func TestScheduleCRUD(t *testing.T) {
	e := newEnv(t, t0)
	e.createQueue("a", abay.QueueOptions{})
	e.createQueue("b", abay.QueueOptions{Notify: true, Policy: abay.PolicyShort})

	e.store("a", "* * * * *", map[string]int{"n": 1}, timekeeper.Options{})
	e.store("a", "0 * * * *", nil, timekeeper.Options{Key: "hourly", TimeZone: "Europe/Paris", Missed: "once", Job: timekeeper.JobOptions{RetryLimit: ptr(42), Priority: 3}})
	e.storeEvery("b", 250*time.Millisecond, nil, timekeeper.Options{Key: "tick"})

	all, err := timekeeper.List(e.ctx, e.pool, e.schema, timekeeper.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, s := range all {
		got = append(got, s.Name+"/"+s.Key+"/"+s.Kind+"/"+s.Expression+"/"+s.TimeZone)
	}
	want := []string{"a//cron/* * * * */UTC", "a/hourly/cron/0 * * * */Europe/Paris", "b/tick/every/250ms/UTC"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("List = %v, want %v", got, want)
	}
	if string(all[0].Data) != `{"n": 1}` || all[1].Data != nil {
		t.Errorf("data = %s / %s", all[0].Data, all[1].Data)
	}
	if all[0].CreatedOn.IsZero() || all[0].UpdatedOn.IsZero() || all[0].LastJobID != "" {
		t.Errorf("timestamps or last job: %+v", all[0])
	}
	opts, err := all[1].DecodeOptions()
	if err != nil || opts.Missed != "once" || opts.Key != "hourly" || opts.TimeZone != "Europe/Paris" || *opts.Job.RetryLimit != 42 || opts.Job.Priority != 3 {
		t.Errorf("DecodeOptions = %+v, %v", opts, err)
	}
	if d, err := all[2].Every(); err != nil || d != 250*time.Millisecond {
		t.Errorf("Every() = %s, %v", d, err)
	}

	// By queue, every key; by queue and key; the default key explicitly.
	byQueue, _ := timekeeper.List(e.ctx, e.pool, e.schema, timekeeper.ListOptions{Queue: "a"})
	if len(byQueue) != 2 {
		t.Errorf("by queue: %d", len(byQueue))
	}
	def, _ := timekeeper.List(e.ctx, e.pool, e.schema, timekeeper.ListOptions{Queue: "a", Key: ptr("")})
	if len(def) != 1 || def[0].Key != "" {
		t.Errorf("default key: %+v", def)
	}
	one, err := timekeeper.Get(e.ctx, e.pool, e.schema, "a", "hourly")
	if err != nil || one == nil || one.Expression != "0 * * * *" {
		t.Errorf("Get = %+v, %v", one, err)
	}
	none, err := timekeeper.Get(e.ctx, e.pool, e.schema, "a", "nope")
	if err != nil || none != nil {
		t.Errorf("Get missing = %+v, %v", none, err)
	}

	// Paging.
	page1, _ := timekeeper.List(e.ctx, e.pool, e.schema, timekeeper.ListOptions{Limit: 2})
	page2, _ := timekeeper.List(e.ctx, e.pool, e.schema, timekeeper.ListOptions{Limit: 2, After: &timekeeper.Ref{Queue: page1[1].Name, Key: page1[1].Key}})
	if len(page1) != 2 || len(page2) != 1 || page2[0].Name != "b" {
		t.Errorf("paging: %d then %+v", len(page1), page2)
	}
	if _, err := timekeeper.List(e.ctx, e.pool, e.schema, timekeeper.ListOptions{Limit: timekeeper.MaxListLimit + 1}); !errors.Is(err, timekeeper.ErrInvalidSchedule) {
		t.Errorf("limit over max: %v", err)
	}

	// Update with and without a key.
	e.store("a", "*/5 * * * *", nil, timekeeper.Options{})
	e.store("a", "30 * * * *", nil, timekeeper.Options{Key: "hourly"})
	a, _ := timekeeper.Get(e.ctx, e.pool, e.schema, "a", "")
	h, _ := timekeeper.Get(e.ctx, e.pool, e.schema, "a", "hourly")
	if a.Expression != "*/5 * * * *" || h.Expression != "30 * * * *" || h.TimeZone != "UTC" {
		t.Errorf("updates: %q, %q %q", a.Expression, h.Expression, h.TimeZone)
	}

	// Remove by key leaves the others; RemoveAll takes every key.
	if err := timekeeper.Remove(e.ctx, e.pool, e.schema, "a", "hourly"); err != nil {
		t.Fatal(err)
	}
	if left, _ := timekeeper.List(e.ctx, e.pool, e.schema, timekeeper.ListOptions{Queue: "a"}); len(left) != 1 || left[0].Key != "" {
		t.Errorf("after Remove: %+v", left)
	}
	e.store("a", "0 * * * *", nil, timekeeper.Options{Key: "x"})
	if err := timekeeper.RemoveAll(e.ctx, e.pool, e.schema, "a"); err != nil {
		t.Fatal(err)
	}
	if left, _ := timekeeper.List(e.ctx, e.pool, e.schema, timekeeper.ListOptions{Queue: "a"}); len(left) != 0 {
		t.Errorf("after RemoveAll: %+v", left)
	}
}

// Validation at write time, with pg-boss's messages where pg-boss has the check
// (timekeeper.ts:1742-1794, attorney.ts checkSendArgs, scheduleTest.ts:81, 871-913,
// scheduleSecondTest.ts:168, scheduleMissedTest.ts:498).
func TestStoreValidation(t *testing.T) {
	e := newEnv(t, t0)
	e.createQueue("q", abay.QueueOptions{})
	e.createQueue("fifo", abay.QueueOptions{Policy: abay.PolicyKeyStrictFIFO})

	cases := []struct {
		name, queue, expr string
		data              json.RawMessage
		opts              timekeeper.Options
		is                error
		msg               string
	}{
		{"empty expression", "q", "", nil, timekeeper.Options{}, timekeeper.ErrInvalidSchedule, "non-empty"},
		{"blank expression", "q", "   ", nil, timekeeper.Options{}, timekeeper.ErrInvalidSchedule, "non-empty"},
		// rruleTest.ts 'rejects a part name it does not know', 'rejects a value out of range',
		// 'rejects a property that is not a recurrence', 'rejects a calendar wrapper', the zone
		// cases, and assertRruleSends.
		{"rrule unknown part", "q", "FREQ=DAILY;BYHOURS=9", nil, timekeeper.Options{}, timekeeper.ErrInvalidSchedule, `Unsupported part "BYHOURS=9" in rrule expression`},
		{"rrule value out of range", "q", "FREQ=DAILY;BYHOUR=25", nil, timekeeper.Options{}, timekeeper.ErrInvalidSchedule, `Unsupported value in rrule part "BYHOUR=25"`},
		{"rrule SUMMARY", "q", "SUMMARY:standup\nRRULE:FREQ=DAILY", nil, timekeeper.Options{}, timekeeper.ErrInvalidSchedule, `Unsupported property "SUMMARY"`},
		{"rrule VEVENT", "q", "BEGIN:VEVENT\nRRULE:FREQ=DAILY\nEND:VEVENT", nil, timekeeper.Options{}, timekeeper.ErrInvalidSchedule, "without the BEGIN and END lines"},
		{"rrule bad zone", "q", "FREQ=DAILY", nil, timekeeper.Options{TimeZone: "Nowhere/Special"}, timekeeper.ErrInvalidSchedule, `Unknown or unsupported time zone: "Nowhere/Special"`},
		{"rrule bad zone beside a TZID", "q", "DTSTART;TZID=Europe/Berlin:20260901T090000\nRRULE:FREQ=DAILY", nil, timekeeper.Options{TimeZone: "Nowhere/Special"}, timekeeper.ErrInvalidSchedule, "time zone"},
		{"bad rrule reported before bad zone", "q", "FREQ=NOPE", nil, timekeeper.Options{TimeZone: "Mars/Phobos"}, timekeeper.ErrInvalidSchedule, "Invalid FREQ value"},
		{"rrule COUNT without DTSTART", "q", "FREQ=DAILY;COUNT=3", nil, timekeeper.Options{}, timekeeper.ErrInvalidSchedule, "needs a DTSTART"},
		{"rrule spent COUNT", "q", "DTSTART:20200101T000000Z\nRRULE:FREQ=DAILY;COUNT=3", nil, timekeeper.Options{}, timekeeper.ErrInvalidSchedule, "rrule expression has no occurrence left, so the schedule would never send a job"},
		{"rrule passed UNTIL", "q", "FREQ=DAILY;UNTIL=20251231T000000Z", nil, timekeeper.Options{}, timekeeper.ErrInvalidSchedule, "no occurrence left"},
		{"rrule spent reported before options", "q", "DTSTART:20200101T000000Z\nRRULE:FREQ=DAILY;COUNT=3", nil, timekeeper.Options{Missed: "all"}, timekeeper.ErrInvalidSchedule, "no occurrence left"},
		{"rrule bad missed", "q", "FREQ=DAILY", nil, timekeeper.Options{Missed: "all"}, timekeeper.ErrInvalidSchedule, "missed must be one of"},
		{"rrule second precision with singletonNextSlot", "q", "FREQ=SECONDLY", nil, timekeeper.Options{Precision: "second", Job: timekeeper.JobOptions{SingletonSeconds: 60, SingletonNextSlot: true}}, timekeeper.ErrInvalidSchedule, "singletonNextSlot is not supported with precision: 'second'"},
		{"rrule allowBacklog", "q", "FREQ=DAILY", nil, timekeeper.Options{AllowBacklog: true}, timekeeper.ErrInvalidSchedule, "interval"},
		{"rrule missing queue", "nope", "FREQ=DAILY", nil, timekeeper.Options{}, timekeeper.ErrQueueNotFound, "nope"},
		{"bad cron", "q", "61 * * * *", nil, timekeeper.Options{}, timekeeper.ErrInvalidSchedule, "minute"},
		{"bad zone", "q", "* * * * *", nil, timekeeper.Options{TimeZone: "America/New_Yrok"}, timekeeper.ErrInvalidSchedule, "time zone"},
		{"bad cron reported before bad zone", "q", "not cron", nil, timekeeper.Options{TimeZone: "Mars/Phobos"}, timekeeper.ErrInvalidSchedule, "not cron"},
		{"bad key", "q", "* * * * *", nil, timekeeper.Options{Key: "a key"}, timekeeper.ErrInvalidSchedule, "key"},
		{"bad missed", "q", "* * * * *", nil, timekeeper.Options{Missed: "all"}, timekeeper.ErrInvalidSchedule, "missed must be one of"},
		{"bad precision", "q", "* * * * *", nil, timekeeper.Options{Precision: "hour"}, timekeeper.ErrInvalidSchedule, "precision must be one of"},
		{"second precision with singletonNextSlot", "q", "* * * * * *", nil, timekeeper.Options{Precision: "second", Job: timekeeper.JobOptions{SingletonSeconds: 60, SingletonNextSlot: true}}, timekeeper.ErrInvalidSchedule, "singletonNextSlot is not supported with precision: 'second'"},
		{"singletonNextSlot without seconds", "q", "* * * * *", nil, timekeeper.Options{Job: timekeeper.JobOptions{SingletonNextSlot: true}}, timekeeper.ErrInvalidSchedule, "singletonSeconds"},
		{"retryDelayMax without backoff", "q", "* * * * *", nil, timekeeper.Options{Job: timekeeper.JobOptions{RetryDelayMax: ptr(5)}}, timekeeper.ErrInvalidSchedule, "retryBackoff"},
		{"expire under a second", "q", "* * * * *", nil, timekeeper.Options{Job: timekeeper.JobOptions{ExpireInSeconds: ptr(0)}}, timekeeper.ErrInvalidSchedule, "expireInSeconds"},
		{"group without id", "q", "* * * * *", nil, timekeeper.Options{Job: timekeeper.JobOptions{Group: &timekeeper.Group{}}}, timekeeper.ErrInvalidSchedule, "group.id"},
		{"bad dead letter", "q", "* * * * *", nil, timekeeper.Options{Job: timekeeper.JobOptions{DeadLetter: "no spaces"}}, timekeeper.ErrInvalidSchedule, "deadLetter"},
		{"data not JSON", "q", "* * * * *", json.RawMessage(`{`), timekeeper.Options{}, timekeeper.ErrInvalidSchedule, "JSON"},
		{"allowBacklog on cron", "q", "* * * * *", nil, timekeeper.Options{AllowBacklog: true}, timekeeper.ErrInvalidSchedule, "interval"},
		{"bad queue name", "a queue", "* * * * *", nil, timekeeper.Options{}, timekeeper.ErrInvalidSchedule, "queue name"},
		{"missing queue", "nope", "* * * * *", nil, timekeeper.Options{}, timekeeper.ErrQueueNotFound, "nope"},
		{"key_strict_fifo without singletonKey", "fifo", "* * * * *", nil, timekeeper.Options{}, timekeeper.ErrInvalidSchedule, "singletonKey"},
	}
	for _, c := range cases {
		err := timekeeper.Store(e.ctx, e.pool, e.schema, c.queue, c.expr, c.data, c.opts)
		if !errors.Is(err, c.is) || !strings.Contains(err.Error(), c.msg) {
			t.Errorf("%s: err = %v, want %v containing %q", c.name, err, c.is, c.msg)
		}
	}

	// Spellings that work: fixed offsets, UTC aliases, a falsy zone read as UTC
	// (scheduleTest.ts:902-930), a strict FIFO queue with a key, every option set.
	for _, tz := range []string{"", "UTC", "utc", "GMT", "+05:30", "UTC-3", "Asia/Tokyo"} {
		if err := timekeeper.Store(e.ctx, e.pool, e.schema, "q", "* * * * *", nil, timekeeper.Options{TimeZone: tz}); err != nil {
			t.Errorf("zone %q: %v", tz, err)
		}
	}
	if s, _ := timekeeper.Get(e.ctx, e.pool, e.schema, "q", ""); s.TimeZone != "Asia/Tokyo" {
		t.Errorf("stored zone %q", s.TimeZone)
	}
	e.store("q", "* * * * *", nil, timekeeper.Options{TimeZone: ""})
	if s, _ := timekeeper.Get(e.ctx, e.pool, e.schema, "q", ""); s.TimeZone != "UTC" {
		t.Errorf("falsy zone stored as %q", s.TimeZone)
	}
	e.store("fifo", "* * * * *", nil, timekeeper.Options{Job: timekeeper.JobOptions{SingletonKey: "k"}})
	e.store("q", "@hourly", map[string]any{"x": []int{1}}, timekeeper.Options{Key: "all", Missed: "skip", Precision: "minute", Job: timekeeper.JobOptions{
		Priority: 1, StartAfterSeconds: 5, SingletonKey: "k", SingletonSeconds: 60, SingletonNextSlot: true,
		Group: &timekeeper.Group{ID: "g", Tier: "t"}, DeadLetter: "q", RetryLimit: ptr(0), RetryDelay: ptr(1),
		RetryBackoff: ptr(true), RetryDelayMax: ptr(10), ExpireInSeconds: ptr(30), RetentionSeconds: ptr(60),
		DeleteAfterSeconds: ptr(0), HeartbeatSeconds: ptr(10),
	}})
}

// DESIGN D8: interval schedules.
func TestStoreEveryValidation(t *testing.T) {
	e := newEnv(t, t0)
	e.createQueue("plain", abay.QueueOptions{})
	e.createQueue("standard", abay.QueueOptions{Notify: true})
	e.createQueue("short", abay.QueueOptions{Notify: true, Policy: abay.PolicyShort})

	cases := []struct {
		name, queue string
		every       time.Duration
		opts        timekeeper.Options
		is          error
		msg         string
	}{
		{"below the floor", "short", 99 * time.Millisecond, timekeeper.Options{}, timekeeper.ErrInvalidSchedule, "at least 100ms"},
		{"zero", "short", 0, timekeeper.Options{}, timekeeper.ErrInvalidSchedule, "at least 100ms"},
		{"not whole milliseconds", "short", 250*time.Millisecond + 500*time.Microsecond, timekeeper.Options{}, timekeeper.ErrInvalidSchedule, "whole number of milliseconds"},
		{"time zone", "short", time.Second, timekeeper.Options{TimeZone: "Europe/Paris"}, timekeeper.ErrInvalidSchedule, "no time zone"},
		{"missed once", "short", time.Second, timekeeper.Options{Missed: "once"}, timekeeper.ErrInvalidSchedule, "always skips"},
		{"precision", "short", time.Second, timekeeper.Options{Precision: "second"}, timekeeper.ErrInvalidSchedule, "cron and RRULE schedules only"},
		{"singletonNextSlot", "short", time.Second, timekeeper.Options{Job: timekeeper.JobOptions{SingletonSeconds: 1, SingletonNextSlot: true}}, timekeeper.ErrInvalidSchedule, "singletonNextSlot"},
		{"queue without notify", "plain", time.Second, timekeeper.Options{AllowBacklog: true}, timekeeper.ErrInvalidSchedule, "notify"},
		{"standard policy", "standard", time.Second, timekeeper.Options{}, timekeeper.ErrInvalidSchedule, "AllowBacklog"},
		{"missing queue", "nope", time.Second, timekeeper.Options{}, timekeeper.ErrQueueNotFound, "nope"},
	}
	for _, c := range cases {
		err := timekeeper.StoreEvery(e.ctx, e.pool, e.schema, c.queue, c.every, nil, c.opts)
		if !errors.Is(err, c.is) || !strings.Contains(err.Error(), c.msg) {
			t.Errorf("%s: err = %v, want %v containing %q", c.name, err, c.is, c.msg)
		}
	}
	// The standard policy error says why.
	err := timekeeper.StoreEvery(e.ctx, e.pool, e.schema, "standard", time.Second, nil, timekeeper.Options{})
	if !strings.Contains(err.Error(), "pile up") || !strings.Contains(err.Error(), "short") {
		t.Errorf("standard policy error does not explain itself: %v", err)
	}
	err = timekeeper.StoreEvery(e.ctx, e.pool, e.schema, "plain", time.Second, nil, timekeeper.Options{AllowBacklog: true})
	if !strings.Contains(err.Error(), "NOTIFY") {
		t.Errorf("notify error does not explain itself: %v", err)
	}

	e.storeEvery("short", 100*time.Millisecond, nil, timekeeper.Options{})
	e.storeEvery("short", time.Second, nil, timekeeper.Options{Key: "slow", Missed: "skip"})
	e.storeEvery("standard", 250*time.Millisecond, nil, timekeeper.Options{AllowBacklog: true})
	s, _ := timekeeper.Get(e.ctx, e.pool, e.schema, "standard", "")
	if o, _ := s.DecodeOptions(); s.Kind != plans.ScheduleKindEvery || s.Expression != "250ms" || !o.AllowBacklog || o.TimeZone != "" {
		t.Errorf("stored %+v / %+v", s, o)
	}
}

// scheduleSecondTest.ts:967 'starts the cursor when a definition is stored or changed, and keeps it
// otherwise'.
func TestStoreCursorRule(t *testing.T) {
	e := newEnv(t, t0)
	e.createQueue("q", abay.QueueOptions{})
	e.createQueue("i", abay.QueueOptions{Notify: true, Policy: abay.PolicyShort})

	e.store("q", "* * * * * *", nil, timekeeper.Options{})
	if got := e.sentOn("q", ""); !got.Equal(t0) {
		t.Fatalf("sent_on = %v", got)
	}
	e.setDB(t0.Add(minute))
	e.store("q", "* * * * * *", map[string]string{"new": "data"}, timekeeper.Options{})
	e.store("q", "* * * * * *", nil, timekeeper.Options{Precision: "minute"})
	if got := e.sentOn("q", ""); !got.Equal(t0) {
		t.Errorf("data change or same definition moved the cursor to %v", got)
	}
	e.store("q", "* * * * * *", nil, timekeeper.Options{Precision: "second"})
	if got := e.sentOn("q", ""); !got.Equal(t0.Add(minute)) {
		t.Errorf("precision change: %v", got)
	}
	e.setDB(t0.Add(2 * minute))
	e.store("q", "*/5 * * * * *", nil, timekeeper.Options{Precision: "second"})
	if got := e.sentOn("q", ""); !got.Equal(t0.Add(2 * minute)) {
		t.Errorf("expression change: %v", got)
	}
	e.setDB(t0.Add(3 * minute))
	e.store("q", "*/5 * * * * *", nil, timekeeper.Options{Precision: "second", TimeZone: "Europe/Paris"})
	if got := e.sentOn("q", ""); !got.Equal(t0.Add(3 * minute)) {
		t.Errorf("zone change: %v", got)
	}

	e.storeEvery("i", time.Second, nil, timekeeper.Options{})
	e.setDB(t0.Add(4 * minute))
	e.storeEvery("i", time.Second, map[string]int{"v": 2}, timekeeper.Options{})
	if got := e.sentOn("i", ""); !got.Equal(t0.Add(3 * minute)) {
		t.Errorf("interval data change: %v", got)
	}
	e.storeEvery("i", 2*time.Second, nil, timekeeper.Options{})
	if got := e.sentOn("i", ""); !got.Equal(t0.Add(4 * minute)) {
		t.Errorf("interval change: %v", got)
	}
}

// Storing inside a caller's transaction commits and rolls back with it (scheduleDbTest.ts).
func TestStoreInCallerTransaction(t *testing.T) {
	e := newEnv(t, t0)
	e.createQueue("q", abay.QueueOptions{})
	tx, err := e.pool.Begin(e.ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := timekeeper.Store(e.ctx, tx, e.schema, "q", "* * * * *", nil, timekeeper.Options{}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(e.ctx); err != nil {
		t.Fatal(err)
	}
	if s, _ := timekeeper.Get(e.ctx, e.pool, e.schema, "q", ""); s != nil {
		t.Errorf("rolled back schedule is there: %+v", s)
	}
}
