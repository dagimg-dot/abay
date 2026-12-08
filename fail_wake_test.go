package abay

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// slowPoll is a polling interval no test waits out. wakeLimit is a third of it: a pickup within
// wakeLimit came from a wake-up, not from the poll, however slow the runner. The pickup normally
// takes milliseconds; tests log it rather than bound it tighter.
const (
	slowPoll  = 30 * time.Second
	wakeLimit = slowPoll / 3
)

// handledAt starts one worker on queue that records when each job reaches its handler and completes
// it, and waits until the worker has made its first fetch and gone to sleep.
func handledAt(t *testing.T, c *Client, queue string, opts WorkOptions) <-chan time.Time {
	t.Helper()
	fetches := countFetchesOn(c, queue)
	h, ch := timingHandler()
	opts.PollingInterval = slowPoll
	mustWorkJob(t, c, queue, h, opts)
	waitFor(t, eventually, "first fetch", func() bool { return fetches.Load() >= 1 })
	return ch
}

// fetchCounters holds the counters countFetchesOn gave out on one client.
type fetchCounters struct {
	mu      sync.Mutex
	byQueue map[string][]*atomic.Int64
}

// fetchCountersOf maps each client to its fetchCounters.
var fetchCountersOf sync.Map

// countFetchesOn counts the worker fetches of one queue. The first call on a client installs its
// afterFetch hook, so it must come before the client's first worker starts. Later calls only add a
// counter: rewriting the hook would race with the workers already reading it.
func countFetchesOn(c *Client, queue string) *atomic.Int64 {
	n := &atomic.Int64{}
	v, loaded := fetchCountersOf.LoadOrStore(c, &fetchCounters{byQueue: map[string][]*atomic.Int64{}})
	fc := v.(*fetchCounters)
	fc.mu.Lock()
	fc.byQueue[queue] = append(fc.byQueue[queue], n)
	fc.mu.Unlock()
	if loaded {
		return n
	}
	prev := c.workers.hooks.afterFetch
	c.workers.hooks.afterFetch = func(q string, jobs []*Job) {
		if prev != nil {
			prev(q, jobs)
		}
		fc.mu.Lock()
		defer fc.mu.Unlock()
		for _, n := range fc.byQueue[q] {
			n.Add(1)
		}
	}
	return n
}

// pickedWithin waits for the next handler start on ch and fails unless it came within limit of
// begin. It returns the delay.
func pickedWithin(t *testing.T, ch <-chan time.Time, begin time.Time, limit time.Duration, what string) time.Duration {
	t.Helper()
	select {
	case at := <-ch:
		d := at.Sub(begin)
		if d > limit {
			t.Fatalf("%s picked up after %s, want within %s", what, d, limit)
		}
		t.Logf("%s picked up after %s", what, d)
		return d
	case <-time.After(limit + 2*time.Second):
		t.Fatalf("%s was not picked up within %s", what, limit)
		return 0
	}
}

// fetchJob claims the one job of queue on c.
func fetchJob(t *testing.T, c *Client, queue string) *Job {
	t.Helper()
	jobs, err := c.Fetch(bg, queue, FetchOptions{})
	if err != nil || len(jobs) != 1 {
		t.Fatalf("Fetch %s: %d jobs, %v", queue, len(jobs), err)
	}
	return jobs[0]
}

// failQueues creates "q" (one retry, no delay) and "q.dead", "dlq" (no retry, dead lettered to
// "q.dead"), all with notify set as asked.
func failQueues(t *testing.T, c *Client, notify bool) {
	t.Helper()
	mustCreate(t, c, "q.dead", QueueOptions{Notify: notify})
	mustCreate(t, c, "q", QueueOptions{Notify: notify, RetryLimit: Ptr(1)})
	mustCreate(t, c, "dlq", QueueOptions{Notify: notify, RetryLimit: Ptr(0), DeadLetter: "q.dead"})
}

// A failed job that is retried at once, and the dead letter copy of one that is out of retries,
// reach a sleeping worker in well under its 30s polling interval. Variants: Fail on the client's
// own pool with LISTEN off (local wake), the worker's own fail path, Fail from another client
// (NOTIFY), and the supervisor's expiry sweep on the client itself (local wake) and on another
// client (NOTIFY).
func TestFailWakesWorkers(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		remote bool // the fail runs on a second client; the worker's client listens
		expire bool // the supervisor fails the job after its ExpireIn, instead of Fail
	}{
		{"local fail", false, false},
		{"notify fail", true, false},
		{"local expiry", false, true},
		{"notify expiry", true, true},
	}
	for _, tc := range cases {
		for _, queue := range []string{"q", "dlq"} {
			t.Run(tc.name+"/"+queue, func(t *testing.T) {
				t.Parallel()
				e := newWorkEnv(t, func(cfg *Config) { cfg.ListenNotify = Ptr(tc.remote) })
				failQueues(t, e.c, tc.remote)
				actor := e.c
				if tc.remote {
					cfg := e.cfg
					cfg.ListenNotify = Ptr(false)
					actor = startClient(t, cfg)
					waitFor(t, eventually, "LISTEN", e.c.workers.listening.Load)
				}
				mustSend(t, actor, queue, nil, SendOptions{ExpireIn: time.Second})
				job := fetchJob(t, actor, queue)
				target := queue
				if queue == "dlq" {
					target = "q.dead"
				}
				ch := handledAt(t, e.c, target, WorkOptions{})
				if tc.expire {
					time.Sleep(1100 * time.Millisecond) // past the job's 1s ExpireIn
				}
				begin := time.Now()
				if tc.expire {
					if err := actor.Supervise(bg, queue); err != nil {
						t.Fatal(err)
					}
				} else if _, err := actor.Fail(bg, queue, []*Job{job}, "boom", SettleOptions{}); err != nil {
					t.Fatal(err)
				}
				pickedWithin(t, ch, begin, wakeLimit, "job of "+target)
			})
		}
	}
}

// A worker that fails its own job with retries left, in a batch that was not full, fetches the
// retry at once rather than sleeping out its polling interval.
func TestWorkerFailWakesItself(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, nil)
	mustCreate(t, e.c, "q", QueueOptions{RetryLimit: Ptr(1)})
	attempts := make(chan time.Time, 4)
	mustWork(t, e.c, "q", func(ctx context.Context, jobs []*Job) error {
		attempts <- time.Now()
		if jobs[0].RetryCount == 0 {
			return context.DeadlineExceeded
		}
		return nil
	}, WorkOptions{BatchSize: 2, PollingInterval: slowPoll})
	time.Sleep(100 * time.Millisecond)
	mustSend(t, e.c, "q", nil, SendOptions{})
	first := <-attempts
	pickedWithin(t, attempts, first, wakeLimit, "the retry")
}

// A retry with a 1 second delay is picked up about a second after the fail: the local wake makes
// the worker read the next due time.
func TestFailRetryDelayPickedUpWhenDue(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, nil)
	mustCreate(t, e.c, "q", QueueOptions{RetryLimit: Ptr(1), RetryDelay: time.Second})
	mustSend(t, e.c, "q", nil, SendOptions{})
	job := fetchJob(t, e.c, "q")
	ch := handledAt(t, e.c, "q", WorkOptions{})
	begin := time.Now()
	if _, err := e.c.Fail(bg, "q", []*Job{job}, nil, SettleOptions{}); err != nil {
		t.Fatal(err)
	}
	if d := pickedWithin(t, ch, begin, time.Second+wakeLimit, "the delayed retry"); d < 900*time.Millisecond {
		t.Fatalf("the delayed retry ran after %s, before its delay", d)
	}
}

// Retry and Resume on the client's own pool wake the queue's workers.
func TestRetryAndResumeWakeWorkers(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, nil)
	mustCreate(t, e.c, "q", QueueOptions{RetryLimit: Ptr(0)})
	failedID := mustSend(t, e.c, "q", nil, SendOptions{})
	if _, err := e.c.Fail(bg, "q", []*Job{fetchJob(t, e.c, "q")}, nil, SettleOptions{}); err != nil {
		t.Fatal(err)
	}
	cancelledID := mustSend(t, e.c, "q", nil, SendOptions{})
	if _, err := e.c.CancelByID(bg, "q", []string{cancelledID}, SettleOptions{}); err != nil {
		t.Fatal(err)
	}
	ch := handledAt(t, e.c, "q", WorkOptions{})

	begin := time.Now()
	if res, err := e.c.Retry(bg, "q", []string{failedID}, SettleOptions{}); err != nil || res.Affected != 1 {
		t.Fatalf("Retry: %+v, %v", res, err)
	}
	pickedWithin(t, ch, begin, wakeLimit, "the retried job")

	time.Sleep(100 * time.Millisecond)
	begin = time.Now()
	if res, err := e.c.Resume(bg, "q", []string{cancelledID}, SettleOptions{}); err != nil || res.Affected != 1 {
		t.Fatalf("Resume: %+v, %v", res, err)
	}
	pickedWithin(t, ch, begin, wakeLimit, "the resumed job")
}

// The fail statements notify only queues with notify set, once per queue, and only at commit: a
// fail in a caller's transaction that rolls back notifies nothing.
func TestFailNotify(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "quiet.dead", QueueOptions{})
	mustCreate(t, c, "quiet", QueueOptions{RetryLimit: Ptr(1)})
	mustCreate(t, c, "quiet.dlq", QueueOptions{RetryLimit: Ptr(0), DeadLetter: "quiet.dead"})
	mustCreate(t, c, "loud.dead", QueueOptions{Notify: true})
	mustCreate(t, c, "loud", QueueOptions{Notify: true, RetryLimit: Ptr(1)})
	mustCreate(t, c, "loud.delay", QueueOptions{Notify: true, RetryLimit: Ptr(1), RetryDelay: time.Minute})
	mustCreate(t, c, "loud.dlq", QueueOptions{RetryLimit: Ptr(0), DeadLetter: "loud.dead"})
	mustCreate(t, c, "loud.tx", QueueOptions{Notify: true, RetryLimit: Ptr(1)})
	wait := listenSchema(t, c)
	fail := func(queue string, db DB) {
		t.Helper()
		mustSend(t, c, queue, nil, SendOptions{})
		for {
			if _, ok := wait(100 * time.Millisecond); !ok {
				break // drop the send's own notification
			}
		}
		job := fetchJob(t, c, queue)
		if _, err := c.Fail(bg, queue, []*Job{job}, nil, SettleOptions{DB: db}); err != nil {
			t.Fatal(err)
		}
	}
	expect := func(what, want string) {
		t.Helper()
		p, ok := wait(500 * time.Millisecond)
		switch {
		case want == "" && ok:
			t.Fatalf("%s notified %q", what, p)
		case want != "" && (!ok || p != want):
			t.Fatalf("%s: notification %q (%v), want %q", what, p, ok, want)
		}
		if want != "" {
			if p, ok := wait(200 * time.Millisecond); ok {
				t.Fatalf("%s notified twice, then %q", what, p)
			}
		}
	}

	fail("quiet", nil)
	expect("a retry on a queue without notify", "")
	fail("quiet.dlq", nil)
	expect("a dead letter copy to a queue without notify", "")
	fail("loud.delay", nil)
	expect("a retry with a delay", "")
	fail("loud", nil)
	expect("a retry due at once", "loud")
	fail("loud.dlq", nil)
	expect("a dead letter copy", "loud.dead")

	rt, err := c.runtime()
	if err != nil {
		t.Fatal(err)
	}
	tx, err := rt.pool.Begin(bg)
	if err != nil {
		t.Fatal(err)
	}
	fail("loud.tx", tx)
	if err := tx.Rollback(bg); err != nil {
		t.Fatal(err)
	}
	expect("a rolled-back fail", "")
}
