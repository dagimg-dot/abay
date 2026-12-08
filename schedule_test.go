package abay

import (
	"context"
	"errors"
	"reflect"
	goruntime "runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// schedConfig is testConfig with the scheduler running and claiming every second.
func schedConfig(t *testing.T) Config {
	t.Helper()
	cfg := testConfig(t)
	cfg.Schedule = Ptr(true)
	cfg.CronMonitorInterval = time.Second
	return cfg
}

func mustSchedules(t *testing.T, c *Client, opts GetSchedulesOptions) []*Schedule {
	t.Helper()
	list, err := c.GetSchedules(bg, opts)
	if err != nil {
		t.Fatalf("GetSchedules: %v", err)
	}
	return list
}

func scheduleKeys(list []*Schedule) []string {
	out := make([]string, len(list))
	for i, s := range list {
		out[i] = s.Queue + "/" + s.Key
	}
	return out
}

// Schedules are stored, listed with their options decoded, paged, and removed by key or all at
// once, on a client whose scheduler is off.
func TestScheduleStoreListUnschedule(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "a", QueueOptions{})
	mustCreate(t, c, "b", QueueOptions{Policy: PolicyShort, Notify: true})

	data := map[string]any{"x": 1}
	opts := ScheduleOptions{
		Key: "nightly", TimeZone: "Europe/Berlin", Missed: MissedOnce,
		Job: SendOptions{Priority: 3, RetryLimit: Ptr(1), ExpireIn: time.Minute, Throttle: time.Hour, Debounce: true},
	}
	if err := c.Schedule(bg, "a", "0 3 * * *", data, opts); err != nil {
		t.Fatal(err)
	}
	if err := c.Schedule(bg, "a", "*/5 * * * * *", nil, ScheduleOptions{Precision: PrecisionSecond}); err != nil {
		t.Fatal(err)
	}
	if err := c.ScheduleEvery(bg, "b", 250*time.Millisecond, nil, ScheduleOptions{Key: "tick"}); err != nil {
		t.Fatal(err)
	}

	all := mustSchedules(t, c, GetSchedulesOptions{})
	if got := strings.Join(scheduleKeys(all), ","); got != "a/,a/nightly,b/tick" {
		t.Fatalf("schedules = %s", got)
	}
	n := all[1]
	if n.Kind != ScheduleKindCron || n.Cron != "0 3 * * *" || n.TimeZone != "Europe/Berlin" || n.Every != 0 ||
		string(n.Data) != `{"x": 1}` || n.LastJobID != "" || n.CreatedOn.IsZero() {
		t.Fatalf("nightly = %+v", n)
	}
	opts.DB = nil
	if !reflect.DeepEqual(n.Options, opts) {
		t.Fatalf("nightly options\n got %+v\nwant %+v", n.Options, opts)
	}
	if s := all[0]; s.Options.Precision != PrecisionSecond || s.Data != nil || s.TimeZone != "UTC" {
		t.Fatalf("default schedule = %+v", s)
	}
	if e := all[2]; e.Kind != ScheduleKindEvery || e.Every != 250*time.Millisecond || e.Cron != "" || e.TimeZone != "" || e.Options.Key != "tick" {
		t.Fatalf("interval schedule = %+v", e)
	}

	if got := scheduleKeys(mustSchedules(t, c, GetSchedulesOptions{Queue: "a"})); len(got) != 2 {
		t.Fatalf("queue a: %v", got)
	}
	if got := scheduleKeys(mustSchedules(t, c, GetSchedulesOptions{Queue: "a", Key: Ptr("nightly")})); len(got) != 1 || got[0] != "a/nightly" {
		t.Fatalf("a/nightly: %v", got)
	}
	page := mustSchedules(t, c, GetSchedulesOptions{Limit: 1, After: &ScheduleRef{Queue: "a", Key: "nightly"}})
	if got := scheduleKeys(page); len(got) != 1 || got[0] != "b/tick" {
		t.Fatalf("page after a/nightly: %v", got)
	}
	if _, err := c.GetSchedules(bg, GetSchedulesOptions{Key: Ptr("x")}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("key without queue: %v", err)
	}
	if _, err := c.GetSchedules(bg, GetSchedulesOptions{Limit: 100001}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("limit too high: %v", err)
	}

	// Storing again replaces.
	if err := c.Schedule(bg, "a", "0 4 * * *", data, ScheduleOptions{Key: "nightly"}); err != nil {
		t.Fatal(err)
	}
	if s := mustSchedules(t, c, GetSchedulesOptions{Queue: "a", Key: Ptr("nightly")}); s[0].Cron != "0 4 * * *" || s[0].TimeZone != "UTC" {
		t.Fatalf("replaced = %+v", s[0])
	}

	if err := c.Unschedule(bg, "a", UnscheduleOptions{Key: "nightly"}); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(scheduleKeys(mustSchedules(t, c, GetSchedulesOptions{})), ","); got != "a/,b/tick" {
		t.Fatalf("after unschedule nightly: %s", got)
	}
	if err := c.Unschedule(bg, "a", UnscheduleOptions{Key: "missing"}); err != nil {
		t.Fatalf("unschedule of nothing: %v", err)
	}
	if err := c.Unschedule(bg, "a", UnscheduleOptions{Key: "x", All: true}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("Key with All: %v", err)
	}
	if err := c.Schedule(bg, "b", "0 * * * *", nil, ScheduleOptions{Key: "hourly"}); err != nil {
		t.Fatal(err)
	}
	if err := c.Unschedule(bg, "b", UnscheduleOptions{All: true}); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(scheduleKeys(mustSchedules(t, c, GetSchedulesOptions{})), ","); got != "a/" {
		t.Fatalf("after unschedule all of b: %s", got)
	}
}

// A schedule stored or removed in a caller's transaction exists, or is gone, only if it commits.
func TestScheduleInTransaction(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "q", QueueOptions{Policy: PolicyShort, Notify: true})
	pool := poolOf(t, c)

	tx, err := pool.Begin(bg)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Schedule(bg, "q", "* * * * *", nil, ScheduleOptions{DB: tx, Key: "cron"}); err != nil {
		t.Fatal(err)
	}
	if err := c.ScheduleEvery(bg, "q", time.Second, nil, ScheduleOptions{DB: tx, Key: "every"}); err != nil {
		t.Fatal(err)
	}
	if got := mustSchedules(t, c, GetSchedulesOptions{DB: tx}); len(got) != 2 {
		t.Fatalf("inside the transaction: %v", scheduleKeys(got))
	}
	if got := mustSchedules(t, c, GetSchedulesOptions{}); len(got) != 0 {
		t.Fatalf("outside the uncommitted transaction: %v", scheduleKeys(got))
	}
	if err := tx.Rollback(bg); err != nil {
		t.Fatal(err)
	}
	if got := mustSchedules(t, c, GetSchedulesOptions{}); len(got) != 0 {
		t.Fatalf("after rollback: %v", scheduleKeys(got))
	}

	if err := c.Schedule(bg, "q", "* * * * *", nil, ScheduleOptions{}); err != nil {
		t.Fatal(err)
	}
	tx, err = pool.Begin(bg)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Unschedule(bg, "q", UnscheduleOptions{DB: tx, All: true}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(bg); err != nil {
		t.Fatal(err)
	}
	if got := mustSchedules(t, c, GetSchedulesOptions{}); len(got) != 1 {
		t.Fatalf("unschedule rolled back, but: %v", scheduleKeys(got))
	}
}

// recvJobs collects what a worker handler receives.
type recvJobs struct {
	mu   sync.Mutex
	ids  []string
	at   []time.Time
	data []string
}

func (r *recvJobs) handler(_ context.Context, jobs []*Job) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, j := range jobs {
		r.ids = append(r.ids, j.ID)
		r.at = append(r.at, time.Now())
		r.data = append(r.data, string(j.Data))
	}
	return nil
}

func (r *recvJobs) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.ids)
}

// A second-precision cron schedule creates jobs that a worker receives, end to end.
func TestScheduleSecondPrecisionWorked(t *testing.T) {
	t.Parallel()
	c := startClient(t, schedConfig(t))
	mustCreate(t, c, "sec", QueueOptions{})
	rec := &recvJobs{}
	if _, err := c.Work(bg, "sec", rec.handler, WorkOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := c.Schedule(bg, "sec", "* * * * * *", map[string]any{"tick": true}, ScheduleOptions{Precision: PrecisionSecond}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, eventually, "two scheduled jobs worked", func() bool { return rec.count() >= 2 })
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if rec.data[0] != `{"tick": true}` {
		t.Fatalf("job data = %s", rec.data[0])
	}
	if s := mustSchedules(t, c, GetSchedulesOptions{Queue: "sec"}); s[0].LastJobID == "" {
		t.Fatal("LastJobID not recorded")
	}
}

// rruleTest.ts 'sends a job for a schedule created from a recurrence rule': a minutely rule sends a
// job, and GetSchedules reports it as an RRULE. A schedule owes nothing from before it was stored,
// so its cursor goes back a minute for the first pass to send, as in pg-boss's test.
func TestScheduleRRuleWorked(t *testing.T) {
	t.Parallel()
	c := startClient(t, schedConfig(t))
	mustCreate(t, c, "rule", QueueOptions{})
	if err := c.Schedule(bg, "rule", "FREQ=MINUTELY", map[string]any{"rule": true}, ScheduleOptions{}); err != nil {
		t.Fatal(err)
	}
	rt, err := c.runtime()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rt.pool.Exec(bg, `UPDATE `+c.cfg.schema+`.schedule SET sent_on = sent_on - interval '1 minute'`); err != nil {
		t.Fatal(err)
	}
	waitFor(t, eventually, "the rule's job in the database", func() bool {
		jobs, err := c.FindJobs(bg, "rule", FindJobsOptions{})
		return err == nil && len(jobs) == 1
	})
	jobs, err := c.FindJobs(bg, "rule", FindJobsOptions{})
	if err != nil || len(jobs) != 1 || string(jobs[0].Data) != `{"rule": true}` {
		t.Fatalf("jobs %+v %v", jobs, err)
	}
	waitFor(t, eventually, "the rule's last job id", func() bool {
		s, err := c.GetSchedules(bg, GetSchedulesOptions{Queue: "rule"})
		return err == nil && len(s) == 1 && s[0].LastJobID != ""
	})
	s := mustSchedules(t, c, GetSchedulesOptions{Queue: "rule"})[0]
	if s.Kind != ScheduleKindRRule || s.Cron != "FREQ=MINUTELY" || s.TimeZone != "UTC" || s.Every != 0 || s.LastJobID != jobs[0].ID {
		t.Fatalf("schedule %+v", s)
	}
}

// A 250ms interval schedule on a short, notify queue is worked end to end at about four jobs a
// second, each once. The rate is read from created_on, the database's clock at each send, over the
// first three seconds: about 12, at most the first job and the 12 grid instants after it. A busy
// runner can make a tick late enough to skip an occurrence, so the floor is 7, still more than
// twice what a per-second pace would give.
func TestScheduleEveryWorked(t *testing.T) {
	t.Parallel()
	c := startClient(t, schedConfig(t))
	mustCreate(t, c, "tick", QueueOptions{Policy: PolicyShort, Notify: true})
	rec := &recvJobs{}
	if _, err := c.Work(bg, "tick", rec.handler, WorkOptions{PollingInterval: 100 * time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	if err := c.ScheduleEvery(bg, "tick", 250*time.Millisecond, nil, ScheduleOptions{}); err != nil {
		t.Fatal(err)
	}
	inWindow := func() int {
		return queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.job WHERE name = 'tick'
			AND created_on < (SELECT min(created_on) FROM `+c.Schema()+`.job WHERE name = 'tick') + interval '3 seconds'`)
	}
	created := func() int { return countJobs(t, c, "tick") }
	waitFor(t, eventually, "the first interval job", func() bool { return created() >= 1 })
	// The window is over once a job is created after it.
	waitFor(t, eventually, "three seconds of jobs", func() bool { return created() > inWindow() })
	if err := c.Unschedule(bg, "tick", UnscheduleOptions{}); err != nil {
		t.Fatal(err)
	}
	n := inWindow()
	t.Logf("interval 250ms: %d jobs created in 3s (%.1f/s)", n, float64(n)/3)
	if n < 7 || n > 14 {
		t.Fatalf("%d jobs created in 3s, want about 12", n)
	}

	// Every job sent is worked, once. A tick in flight at Unschedule may still send one more, which
	// the worker handles in turn.
	total := created()
	waitFor(t, eventually, "every job worked", func() bool { return rec.count() >= total })
	rec.mu.Lock()
	defer rec.mu.Unlock()
	seen := map[string]bool{}
	for _, id := range rec.ids {
		if seen[id] {
			t.Errorf("job %s received twice", id)
		}
		seen[id] = true
	}
	if len(seen) < total {
		t.Fatalf("%d jobs inserted, %d worked", total, len(seen))
	}
}

// The interval schedule's validation errors are ErrInvalidArgument and explain themselves.
func TestScheduleEveryValidation(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "plain", QueueOptions{Policy: PolicyShort})
	mustCreate(t, c, "std", QueueOptions{Notify: true})
	mustCreate(t, c, "ok", QueueOptions{Policy: PolicyShort, Notify: true})
	cases := []struct {
		name  string
		queue string
		every time.Duration
		opts  ScheduleOptions
		want  string
	}{
		{"no notify", "plain", time.Second, ScheduleOptions{}, "requires the queue to have notify set"},
		{"standard policy", "std", time.Second, ScheduleOptions{}, "set AllowBacklog"},
		{"below 100ms", "ok", 99 * time.Millisecond, ScheduleOptions{}, "at least 100ms"},
		{"not whole milliseconds", "ok", 250*time.Millisecond + time.Microsecond, ScheduleOptions{}, "whole number of milliseconds"},
		{"time zone", "ok", time.Second, ScheduleOptions{TimeZone: "UTC"}, "takes no time zone"},
		{"precision", "ok", time.Second, ScheduleOptions{Precision: PrecisionSecond}, "cron and RRULE schedules only"},
		{"missed once", "ok", time.Second, ScheduleOptions{Missed: MissedOnce}, "always skips missed ticks"},
		{"debounce", "ok", time.Second, ScheduleOptions{Job: SendOptions{Throttle: time.Second, Debounce: true}}, "singletonNextSlot"},
	}
	for _, tc := range cases {
		err := c.ScheduleEvery(bg, tc.queue, tc.every, nil, tc.opts)
		if !errors.Is(err, ErrInvalidArgument) || !strings.Contains(err.Error(), tc.want) || strings.Contains(err.Error(), "timekeeper") {
			t.Errorf("%s: %v, want ErrInvalidArgument saying %q", tc.name, err, tc.want)
		}
	}
	if err := c.ScheduleEvery(bg, "std", time.Second, nil, ScheduleOptions{AllowBacklog: true}); err != nil {
		t.Fatalf("standard queue with AllowBacklog: %v", err)
	}
	if got := mustSchedules(t, c, GetSchedulesOptions{}); len(got) != 1 || !got[0].Options.AllowBacklog {
		t.Fatalf("stored: %v", scheduleKeys(got))
	}
	if err := c.Schedule(bg, "ok", "* * * * *", nil, ScheduleOptions{AllowBacklog: true}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("AllowBacklog on a cron schedule: %v", err)
	}
}

// An unknown queue or dead letter queue is not found, invalid input (a broken or spent RRULE
// included) is an invalid argument, and nothing works before Start.
func TestScheduleErrors(t *testing.T) {
	t.Parallel()
	c, cfg := startNew(t)
	mustCreate(t, c, "q", QueueOptions{Policy: PolicyShort, Notify: true})

	err := c.Schedule(bg, "q", "FREQ=DAILY;BYHOURS=9", nil, ScheduleOptions{})
	if !errors.Is(err, ErrInvalidArgument) || !strings.Contains(err.Error(), `Unsupported part "BYHOURS=9"`) || strings.Contains(err.Error(), "timekeeper") {
		t.Fatalf("invalid RRULE: %v", err)
	}
	err = c.Schedule(bg, "q", "DTSTART:20200101T000000Z\nRRULE:FREQ=DAILY;COUNT=3", nil, ScheduleOptions{})
	if !errors.Is(err, ErrInvalidArgument) || !strings.Contains(err.Error(), "no occurrence left") {
		t.Fatalf("spent RRULE: %v", err)
	}
	if err := c.Schedule(bg, "nope", "* * * * *", nil, ScheduleOptions{}); !errors.Is(err, ErrQueueNotFound) || !strings.Contains(err.Error(), "nope") {
		t.Fatalf("unknown queue: %v", err)
	}
	if err := c.ScheduleEvery(bg, "nope", time.Second, nil, ScheduleOptions{}); !errors.Is(err, ErrQueueNotFound) {
		t.Fatalf("unknown queue (every): %v", err)
	}
	if err := c.Schedule(bg, "q", "* * * * *", nil, ScheduleOptions{Job: SendOptions{DeadLetter: "dlq"}}); !errors.Is(err, ErrQueueNotFound) || !strings.Contains(err.Error(), "dead letter") {
		t.Fatalf("unknown dead letter queue: %v", err)
	}
	for name, call := range map[string]func() error{
		"bad cron":      func() error { return c.Schedule(bg, "q", "61 * * * *", nil, ScheduleOptions{}) },
		"empty cron":    func() error { return c.Schedule(bg, "q", " ", nil, ScheduleOptions{}) },
		"bad zone":      func() error { return c.Schedule(bg, "q", "* * * * *", nil, ScheduleOptions{TimeZone: "Mars/Olympus"}) },
		"bad missed":    func() error { return c.Schedule(bg, "q", "* * * * *", nil, ScheduleOptions{Missed: "twice"}) },
		"bad precision": func() error { return c.Schedule(bg, "q", "* * * * *", nil, ScheduleOptions{Precision: "hour"}) },
		"bad key":       func() error { return c.Schedule(bg, "q", "* * * * *", nil, ScheduleOptions{Key: "a b"}) },
		"bad queue":     func() error { return c.Schedule(bg, "a b", "* * * * *", nil, ScheduleOptions{}) },
		"bad data":      func() error { return c.Schedule(bg, "q", "* * * * *", func() {}, ScheduleOptions{}) },
		"second debounce": func() error {
			return c.Schedule(bg, "q", "* * * * * *", nil, ScheduleOptions{Precision: PrecisionSecond, Job: SendOptions{Throttle: time.Minute, Debounce: true}})
		},
		"bad heartbeat": func() error {
			return c.Schedule(bg, "q", "* * * * *", nil, ScheduleOptions{Job: SendOptions{Heartbeat: time.Second}})
		},
	} {
		if err := call(); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%s: %v, want ErrInvalidArgument", name, err)
		}
	}

	idle := newClient(t, cfg)
	if err := idle.Schedule(bg, "q", "* * * * *", nil, ScheduleOptions{}); !errors.Is(err, ErrNotStarted) {
		t.Fatalf("Schedule before Start: %v", err)
	}
	if err := idle.ScheduleEvery(bg, "q", time.Second, nil, ScheduleOptions{}); !errors.Is(err, ErrNotStarted) {
		t.Fatalf("ScheduleEvery before Start: %v", err)
	}
	if err := idle.Unschedule(bg, "q", UnscheduleOptions{}); !errors.Is(err, ErrNotStarted) {
		t.Fatalf("Unschedule before Start: %v", err)
	}
	if _, err := idle.GetSchedules(bg, GetSchedulesOptions{}); !errors.Is(err, ErrNotStarted) {
		t.Fatalf("GetSchedules before Start: %v", err)
	}
}

// Config rejects a cron interval that is not whole seconds.
func TestScheduleConfig(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	cfg.CronMonitorInterval = 1500 * time.Millisecond
	if _, err := New(cfg); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("CronMonitorInterval 1.5s: %v", err)
	}
	cfg.CronMonitorInterval = 0
	cfg.ClockMonitorInterval = 500 * time.Millisecond
	if _, err := New(cfg); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("ClockMonitorInterval 500ms: %v", err)
	}
}

// Two started clients on one schema send each occurrence once: over four seconds a per-second
// schedule creates about four jobs, not eight.
func TestScheduleTwoClientsOnce(t *testing.T) {
	t.Parallel()
	cfg := schedConfig(t)
	a := startClient(t, cfg)
	startClient(t, cfg)
	mustCreate(t, a, "once", QueueOptions{})
	if err := a.Schedule(bg, "once", "* * * * * *", nil, ScheduleOptions{Precision: PrecisionSecond}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, eventually, "the first job", func() bool { return countJobs(t, a, "once") > 0 })
	inWindow := func() int {
		return queryInt(t, a, `SELECT count(*) FROM `+a.Schema()+`.job WHERE name = 'once'
		AND created_on < (SELECT min(created_on) FROM `+a.Schema()+`.job WHERE name = 'once') + interval '4 seconds'`)
	}
	// The window is over once a job is created after it.
	waitFor(t, eventually, "four seconds of jobs", func() bool { return countJobs(t, a, "once") > inWindow() })
	n := inWindow()
	t.Logf("two clients, per-second schedule: %d jobs in the first 4s", n)
	if n < 3 || n > 6 {
		t.Fatalf("%d jobs in 4s from two clients, want about 4 (duplicates would make it about 8)", n)
	}
}

// With Config.Schedule off a client stores schedules but sends nothing.
func TestScheduleOffSendsNothing(t *testing.T) {
	t.Parallel()
	cfg := schedConfig(t)
	cfg.Schedule = Ptr(false)
	c := startClient(t, cfg)
	mustCreate(t, c, "off", QueueOptions{})
	if err := c.Schedule(bg, "off", "* * * * * *", nil, ScheduleOptions{Precision: PrecisionSecond}); err != nil {
		t.Fatal(err)
	}
	if got := mustSchedules(t, c, GetSchedulesOptions{}); len(got) != 1 {
		t.Fatalf("stored: %v", scheduleKeys(got))
	}
	time.Sleep(3 * time.Second)
	if n := countJobs(t, c, "off"); n != 0 {
		t.Fatalf("%d jobs sent with the scheduler off", n)
	}
}

// Fields of SendOptions a schedule honours, and those it refuses. Every field must be in one list,
// so a new SendOptions field cannot be silently dropped by schedules.
var (
	scheduleSupported = []string{"Priority", "StartAfter", "SingletonKey", "Throttle", "Debounce", "Group", "DeadLetter",
		"RetryLimit", "RetryDelay", "RetryBackoff", "RetryDelayMax", "ExpireIn", "Retention", "DeleteAfter", "Heartbeat"}
	scheduleRefused = []string{"DB", "ID", "StartAt"}
)

// Every SendOptions field a schedule supports reaches the scheduled job as a direct Send with the
// same options sets it, column by column apart from id, queue name and timestamps; the options
// round-trip through GetSchedules; and the fields a schedule cannot support are refused.
func TestScheduleJobOptionsRoundTrip(t *testing.T) {
	t.Parallel()
	typ := reflect.TypeOf(SendOptions{})
	for i := range typ.NumField() {
		f := typ.Field(i).Name
		if !contains(scheduleSupported, f) && !contains(scheduleRefused, f) {
			t.Errorf("SendOptions.%s is neither supported nor refused by schedules", f)
		}
	}

	c := startClient(t, schedConfig(t))
	qopts := QueueOptions{RetryLimit: Ptr(1), ExpireIn: 10 * time.Minute}
	mustCreate(t, c, "rt.dlq", QueueOptions{})
	mustCreate(t, c, "rt.direct", qopts)
	mustCreate(t, c, "rt.sched", qopts)

	job := SendOptions{
		Priority: 7, StartAfter: 30 * time.Second, SingletonKey: "k", Throttle: time.Minute,
		Group: &Group{ID: "g", Tier: "gold"}, DeadLetter: "rt.dlq",
		RetryLimit: Ptr(4), RetryDelay: Ptr(3 * time.Second), RetryBackoff: Ptr(true), RetryDelayMax: Ptr(time.Minute),
		ExpireIn: 90 * time.Second, Retention: 2 * time.Hour, DeleteAfter: Ptr(3 * time.Hour), Heartbeat: 20 * time.Second,
	}
	data := map[string]any{"n": 1, "s": "x"}
	direct, err := c.Send(bg, "rt.direct", data, job)
	if err != nil || direct == "" {
		t.Fatalf("Send = %q, %v", direct, err)
	}
	if err := c.Schedule(bg, "rt.sched", "* * * * * *", data, ScheduleOptions{Precision: PrecisionSecond, Job: job}); err != nil {
		t.Fatal(err)
	}
	stored := mustSchedules(t, c, GetSchedulesOptions{Queue: "rt.sched"})[0]
	if !reflect.DeepEqual(stored.Options.Job, job) {
		t.Fatalf("job options round trip\n got %+v\nwant %+v", stored.Options.Job, job)
	}

	waitFor(t, eventually, "a scheduled job", func() bool { return countJobs(t, c, "rt.sched") > 0 })
	var sched string
	if err := poolOf(t, c).QueryRow(bg, `SELECT id::text FROM `+c.Schema()+`.job WHERE name = 'rt.sched' LIMIT 1`).Scan(&sched); err != nil {
		t.Fatal(err)
	}
	dRow, sRow := jobRow(t, c, "rt.direct", direct), jobRow(t, c, "rt.sched", sched)
	for _, col := range []string{"singleton_on", "start_after", "keep_until"} {
		if dRow[col] == nil || sRow[col] == nil {
			t.Errorf("%s: direct %v, scheduled %v; want both set", col, dRow[col], sRow[col])
		}
	}
	compareRows(t, "scheduled vs sent", dRow, sRow, "id", "name", "created_on", "start_after", "keep_until", "singleton_on", "started_on", "completed_on", "heartbeat_on")

	// Debounce is stored as singletonNextSlot on a minute-precision schedule.
	if err := c.Schedule(bg, "rt.direct", "* * * * *", nil, ScheduleOptions{Job: SendOptions{Throttle: time.Minute, Debounce: true}}); err != nil {
		t.Fatal(err)
	}
	if s := mustSchedules(t, c, GetSchedulesOptions{Queue: "rt.direct"})[0]; !s.Options.Job.Debounce || s.Options.Job.Throttle != time.Minute {
		t.Fatalf("debounce round trip: %+v", s.Options.Job)
	}

	pool := poolOf(t, c)
	for name, bad := range map[string]SendOptions{
		"DB":                        {DB: pool},
		"ID":                        {ID: caseID},
		"StartAt":                   {StartAt: time.Now().Add(time.Hour)},
		"fractional StartAfter":     {StartAfter: 1500 * time.Millisecond},
		"Debounce without Throttle": {Debounce: true},
	} {
		err := c.Schedule(bg, "rt.sched", "* * * * *", nil, ScheduleOptions{Key: "bad", Job: bad})
		if !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%s: %v, want ErrInvalidArgument", name, err)
		}
	}
	if got := mustSchedules(t, c, GetSchedulesOptions{Queue: "rt.sched", Key: Ptr("bad")}); len(got) != 0 {
		t.Fatal("a refused schedule was stored")
	}
}

// DeleteQueue removes the queue's schedules.
func TestScheduleDeleteQueueRemovesSchedules(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "gone", QueueOptions{Policy: PolicyShort, Notify: true})
	mustCreate(t, c, "kept", QueueOptions{})
	for _, key := range []string{"", "a"} {
		if err := c.Schedule(bg, "gone", "* * * * *", nil, ScheduleOptions{Key: key}); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.ScheduleEvery(bg, "gone", time.Second, nil, ScheduleOptions{Key: "every"}); err != nil {
		t.Fatal(err)
	}
	if err := c.Schedule(bg, "kept", "* * * * *", nil, ScheduleOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := c.DeleteQueue(bg, "gone"); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(scheduleKeys(mustSchedules(t, c, GetSchedulesOptions{})), ","); got != "kept/" {
		t.Fatalf("after DeleteQueue: %s", got)
	}
}

// schedulerGoroutines lists the goroutines running scheduler code.
func schedulerGoroutines() []string {
	buf := make([]byte, 1<<20)
	buf = buf[:goruntime.Stack(buf, true)]
	var out []string
	for _, g := range strings.Split(string(buf), "\n\n") {
		for _, marker := range []string{"timekeeper.(*Timekeeper)", "abay.(*scheduleComponent)"} {
			if strings.Contains(g, marker) {
				out = append(out, g)
				break
			}
		}
	}
	return out
}

// Stop is prompt while the scheduler ticks and leaves no scheduler goroutine. Not parallel, so no
// other test's scheduler runs.
func TestScheduleStopPrompt(t *testing.T) {
	c := startClient(t, schedConfig(t))
	mustCreate(t, c, "stop", QueueOptions{Policy: PolicyShort, Notify: true})
	if err := c.ScheduleEvery(bg, "stop", 100*time.Millisecond, nil, ScheduleOptions{}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, eventually, "an interval job", func() bool { return countJobs(t, c, "stop") > 0 })
	if len(schedulerGoroutines()) == 0 {
		t.Fatal("no scheduler goroutine while it ticks; the leak check would prove nothing")
	}
	ctx, cancel := context.WithTimeout(bg, 10*time.Second)
	defer cancel()
	start := time.Now()
	if err := c.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	// Nothing holds Stop up: a Stop that waited for the next claim, 30s away, would show here.
	if took := time.Since(start); took > reloadLimit {
		t.Fatalf("Stop took %s", took)
	}
	deadline := time.Now().Add(eventually)
	for left := schedulerGoroutines(); len(left) != 0; left = schedulerGoroutines() {
		if time.Now().After(deadline) {
			t.Fatalf("%d goroutines left after Stop:\n%s", len(left), strings.Join(left, "\n\n"))
		}
		time.Sleep(10 * time.Millisecond)
	}
}
