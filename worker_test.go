package abay

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	goruntime "runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/dagimg-dot/abay/internal/plans"
)

// workEnv is a started client for worker tests, with its hooks recorded. LISTEN is off unless the
// test turns it on, so wake-ups come only from the path under test.
type workEnv struct {
	c   *Client
	rec *recorder
	cfg Config
}

func newWorkEnv(t *testing.T, mutate func(*Config)) *workEnv {
	t.Helper()
	rec := &recorder{}
	cfg := testConfig(t)
	cfg.ListenNotify = Ptr(false)
	cfg.OnError = rec.onError
	cfg.OnWarning = rec.onWarning
	if mutate != nil {
		mutate(&cfg)
	}
	return &workEnv{c: startClient(t, cfg), rec: rec, cfg: cfg}
}

// workErrs returns the errors the client reported so far.
func (r *recorder) workErrs() []error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]error(nil), r.errs...)
}

func waitFor(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", d, what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func mustWork(t *testing.T, c *Client, queue string, h WorkHandler, opts WorkOptions) string {
	t.Helper()
	id, err := c.Work(bg, queue, h, opts)
	if err != nil {
		t.Fatalf("Work %s: %v", queue, err)
	}
	return id
}

func mustWorkJob(t *testing.T, c *Client, queue string, h JobHandler, opts WorkOptions) string {
	t.Helper()
	id, err := c.WorkJob(bg, queue, h, opts)
	if err != nil {
		t.Fatalf("WorkJob %s: %v", queue, err)
	}
	return id
}

// countFetches counts the client's worker fetches.
func countFetches(c *Client) *atomic.Int64 {
	var n atomic.Int64
	c.workers.hooks.afterFetch = func(string, []*Job) { n.Add(1) }
	return &n
}

func outputMap(t *testing.T, j *Job) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(j.Output, &m); err != nil {
		t.Fatalf("job %s output %s: %v", j.ID, j.Output, err)
	}
	return m
}

func workerCount(c *Client) int {
	g := c.workers.current()
	if g == nil {
		return 0
	}
	return len(g.match(func(*worker) bool { return true }))
}

// A single-job handler completes its job with the output it recorded.
func TestWorkSingleJobOutput(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, nil)
	mustCreate(t, e.c, "q", QueueOptions{})
	id := mustSend(t, e.c, "q", map[string]int{"n": 7}, SendOptions{})
	mustWorkJob(t, e.c, "q", func(ctx context.Context, job *Job) error {
		var p struct{ N int }
		if err := job.Unmarshal(&p); err != nil {
			return err
		}
		return SetOutput(ctx, map[string]int{"double": p.N * 2})
	}, WorkOptions{PollingInterval: 100 * time.Millisecond})
	waitFor(t, eventually, "job completed", func() bool { return mustGetJob(t, e.c, "q", id).State == JobCompleted })
	if got := outputMap(t, mustGetJob(t, e.c, "q", id))["double"]; got != float64(14) {
		t.Fatalf("output double = %v, want 14", got)
	}
	if err := SetOutput(bg, 1); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("SetOutput outside a handler: %v", err)
	}
}

// A batch handler gets up to BatchSize jobs, and a full batch is followed by an
// immediate fetch, so a backlog drains well within one polling interval.
func TestWorkBatch(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, nil)
	mustCreate(t, e.c, "q", QueueOptions{})
	jobs := make([]JobInsert, 12)
	if _, err := e.c.Insert(bg, "q", jobs, InsertOptions{}); err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var sizes []int
	start := time.Now()
	mustWork(t, e.c, "q", func(ctx context.Context, jobs []*Job) error {
		mu.Lock()
		sizes = append(sizes, len(jobs))
		mu.Unlock()
		return nil
	}, WorkOptions{BatchSize: 5, PollingInterval: 30 * time.Second})
	waitFor(t, eventually, "12 jobs completed", func() bool {
		return queryInt(t, e.c, `SELECT count(*) FROM `+e.c.Schema()+`.job WHERE state = 'completed'`) == 12
	})
	d := time.Since(start)
	t.Logf("backlog of 12 drained in %s", d)
	if d > wakeLimit {
		t.Fatalf("backlog took %s with a 30s poll", d)
	}
	mu.Lock()
	defer mu.Unlock()
	total := 0
	for _, s := range sizes {
		if s > 5 || s < 1 {
			t.Fatalf("batch of %d jobs, want 1..5", s)
		}
		total += s
	}
	if total != 12 {
		t.Fatalf("handled %d jobs, want 12 (%v)", total, sizes)
	}
}

// A handler error fails the job, the queue's retries run, and the last failure copies the
// job to the dead letter queue.
func TestWorkRetryThenDeadLetter(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, nil)
	mustCreate(t, e.c, "dlq", QueueOptions{})
	mustCreate(t, e.c, "q", QueueOptions{RetryLimit: Ptr(1), DeadLetter: "dlq"})
	id := mustSend(t, e.c, "q", nil, SendOptions{})
	var calls atomic.Int32
	mustWorkJob(t, e.c, "q", func(ctx context.Context, job *Job) error {
		calls.Add(1)
		return fmt.Errorf("boom %d", job.RetryCount)
	}, WorkOptions{PollingInterval: 100 * time.Millisecond})
	waitFor(t, eventually, "job failed", func() bool { return mustGetJob(t, e.c, "q", id).State == JobFailed })
	j := mustGetJob(t, e.c, "q", id)
	if j.RetryCount != 1 || calls.Load() != 2 {
		t.Fatalf("retry count %d, handler calls %d; want 1 and 2", j.RetryCount, calls.Load())
	}
	if msg := outputMap(t, j)["message"]; msg != "boom 1" {
		t.Fatalf("output message %v, want boom 1", msg)
	}
	dead := queryInt(t, e.c, `SELECT count(*) FROM `+e.c.Schema()+`.job WHERE name = 'dlq' AND source_id = $1`, id)
	if dead != 1 {
		t.Fatalf("%d dead letter copies, want 1", dead)
	}
}

// A panic is recovered and fails the job with the panic text.
func TestWorkPanic(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, nil)
	mustCreate(t, e.c, "q", QueueOptions{RetryLimit: Ptr(0)})
	id := mustSend(t, e.c, "q", nil, SendOptions{})
	mustWorkJob(t, e.c, "q", func(ctx context.Context, job *Job) error {
		panic("kaboom")
	}, WorkOptions{PollingInterval: 100 * time.Millisecond})
	waitFor(t, eventually, "job failed", func() bool { return mustGetJob(t, e.c, "q", id).State == JobFailed })
	out := outputMap(t, mustGetJob(t, e.c, "q", id))
	if out["name"] != "panic" || !strings.Contains(fmt.Sprint(out["message"]), "kaboom") || out["stack"] == "" {
		t.Fatalf("output %v, want a panic with its text and stack", out)
	}
	if errs := e.rec.workErrs(); len(errs) != 0 {
		t.Fatalf("a handler panic was reported as an error: %v", errs)
	}
}

// The handler's context is cancelled with ErrHandlerTimeout when the job's ExpireIn
// passes, and the job is failed with pg-boss's message.
func TestWorkHandlerTimeout(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, nil)
	mustCreate(t, e.c, "q", QueueOptions{RetryLimit: Ptr(0)})
	id := mustSend(t, e.c, "q", nil, SendOptions{ExpireIn: time.Second})
	causes := make(chan error, 1)
	mustWorkJob(t, e.c, "q", func(ctx context.Context, job *Job) error {
		<-ctx.Done()
		causes <- context.Cause(ctx)
		return ctx.Err()
	}, WorkOptions{PollingInterval: 100 * time.Millisecond})
	select {
	case cause := <-causes:
		if !errors.Is(cause, ErrHandlerTimeout) {
			t.Fatalf("cause %v, want ErrHandlerTimeout", cause)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("handler context was not cancelled")
	}
	waitFor(t, eventually, "job failed", func() bool { return mustGetJob(t, e.c, "q", id).State == JobFailed })
	if msg := outputMap(t, mustGetJob(t, e.c, "q", id))["message"]; msg != "handler execution exceeded 1s" {
		t.Fatalf("output message %v", msg)
	}
	if w := e.rec.warningsOf(WarningHandlerOverrun); len(w) != 0 {
		t.Fatalf("a handler that returned on cancellation was reported as overrunning: %v", w)
	}
}

// pg-boss #555: a handler that ignores its cancellation holds its worker. The job is
// failed at the timeout and a warning is emitted, but the worker does not fetch the job's retry
// until the handler returns.
func TestWorkOverrun(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, nil)
	mustCreate(t, e.c, "q", QueueOptions{RetryLimit: Ptr(1)})
	id := mustSend(t, e.c, "q", nil, SendOptions{ExpireIn: time.Second})
	release := make(chan struct{})
	var running, maxRunning, calls atomic.Int32
	mustWorkJob(t, e.c, "q", func(ctx context.Context, job *Job) error {
		n := running.Add(1)
		defer running.Add(-1)
		if n > maxRunning.Load() {
			maxRunning.Store(n)
		}
		if calls.Add(1) == 1 {
			<-release // ignores ctx
		}
		return nil
	}, WorkOptions{PollingInterval: 100 * time.Millisecond})
	waitFor(t, eventually, "overrun warning", func() bool { return len(e.rec.warningsOf(WarningHandlerOverrun)) == 1 })
	wantState(t, e.c, "q", id, JobRetry)
	time.Sleep(300 * time.Millisecond) // several polling intervals
	if calls.Load() != 1 {
		t.Fatalf("worker fetched the retry while its handler overran (%d calls)", calls.Load())
	}
	close(release)
	waitFor(t, eventually, "retry completed", func() bool { return mustGetJob(t, e.c, "q", id).State == JobCompleted })
	if maxRunning.Load() != 1 {
		t.Fatalf("%d handlers ran at once in one worker", maxRunning.Load())
	}
	w := e.rec.warningsOf(WarningHandlerOverrun)[0]
	if w.Data["queue"] != "q" || w.Data["expireInSeconds"] != 1 || w.Data["instance"] != e.c.InstanceID() {
		t.Fatalf("overrun warning data %v", w.Data)
	}
}

// pg-boss #925: heartbeats keep a long job alive; once the supervisor's heartbeat sweep
// fails the job, the next touch finds the claim gone, cancels the handler with ErrClaimLost, and
// the worker does not settle the lost attempt.
func TestWorkHeartbeatClaimLost(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, nil)
	mustCreate(t, e.c, "q", QueueOptions{Heartbeat: 10 * time.Second})
	id := mustSend(t, e.c, "q", nil, SendOptions{})
	started := make(chan struct{})
	causes := make(chan error, 1)
	var calls atomic.Int32
	mustWorkJob(t, e.c, "q", func(ctx context.Context, job *Job) error {
		if calls.Add(1) > 1 {
			return nil
		}
		close(started)
		<-ctx.Done()
		causes <- context.Cause(ctx)
		return nil // returning nil must still not complete a lost claim
	}, WorkOptions{PollingInterval: 100 * time.Millisecond, HeartbeatRefresh: 100 * time.Millisecond})
	<-started
	heartbeatOn := func() time.Time { return *mustGetJob(t, e.c, "q", id).HeartbeatOn }
	first := heartbeatOn()
	waitFor(t, eventually, "heartbeat refreshed", func() bool { return heartbeatOn().After(first) })
	time.Sleep(300 * time.Millisecond) // several more touches
	select {
	case cause := <-causes:
		t.Fatalf("handler cancelled while its claim was held: %v", cause)
	default:
	}
	if calls.Load() != 1 {
		t.Fatalf("%d handler calls before the sweep", calls.Load())
	}

	// The supervisor's sweep, after the heartbeat went stale.
	rt, _ := e.c.runtime()
	tx, err := rt.pool.Begin(bg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(bg, `UPDATE `+e.c.Schema()+`.job SET heartbeat_on = heartbeat_on - interval '1 hour' WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(bg, plans.FailJobsByHeartbeat(e.c.Schema(), plans.CommonJobTable), []string{"q"}, 100); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(bg); err != nil {
		t.Fatal(err)
	}

	select {
	case cause := <-causes:
		if !errors.Is(cause, ErrClaimLost) {
			t.Fatalf("cause %v, want ErrClaimLost", cause)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("handler was not cancelled after its claim was lost")
	}
	waitFor(t, eventually, "retry completed", func() bool { return mustGetJob(t, e.c, "q", id).State == JobCompleted })
	if j := mustGetJob(t, e.c, "q", id); j.RetryCount != 1 {
		t.Fatalf("retry count %d, want 1", j.RetryCount)
	}
	if w := e.rec.warningsOf(WarningJobNotSettled); len(w) != 0 {
		t.Fatalf("the lost attempt was settled: %v", w)
	}
}

// A worker whose job was re-claimed while its handler ran settles nothing of the new
// attempt; the short settle is a warning.
func TestWorkFencedSettleAfterReclaim(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, nil)
	mustCreate(t, e.c, "q", QueueOptions{})
	id := mustSend(t, e.c, "q", nil, SendOptions{})
	started, release := make(chan struct{}), make(chan struct{})
	mustWorkJob(t, e.c, "q", func(ctx context.Context, job *Job) error {
		close(started)
		<-release
		return nil
	}, WorkOptions{PollingInterval: 30 * time.Second})
	<-started
	// The attempt expires and another worker claims the job (attempt 1).
	if _, err := e.c.FailByID(bg, "q", []string{id}, "expired", SettleOptions{}); err != nil {
		t.Fatal(err)
	}
	newer := fetchOne(t, e.c, "q", id)
	if newer.RetryCount != 1 {
		t.Fatalf("re-claimed at retry count %d", newer.RetryCount)
	}
	close(release)
	waitFor(t, eventually, "not-settled warning", func() bool { return len(e.rec.warningsOf(WarningJobNotSettled)) == 1 })
	j := wantState(t, e.c, "q", id, JobActive)
	if j.RetryCount != 1 {
		t.Fatalf("retry count %d after the stale settle", j.RetryCount)
	}
	if _, err := e.c.Complete(bg, "q", []*Job{newer}, nil, CompleteOptions{}); err != nil {
		t.Fatalf("completing the newer attempt: %v", err)
	}
	if w := e.rec.warningsOf(WarningJobNotSettled)[0]; w.Data["op"] != "complete" {
		t.Fatalf("warning data %v", w.Data)
	}
}

// transientErr is a connection failure as the server reports it (SQLSTATE class 08).
var transientErr = &pgconn.PgError{Code: "08006", Message: "connection failure"}

// A handler that returns while a heartbeat touch hangs is completed at once: stopping the heartbeat
// cancels the touch instead of waiting for the database to answer it.
func TestWorkHeartbeatStopCancelsTouch(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, nil)
	mustCreate(t, e.c, "q", QueueOptions{Heartbeat: 10 * time.Second})
	id := mustSend(t, e.c, "q", nil, SendOptions{})
	touching := make(chan struct{})
	var once sync.Once
	e.c.workers.hooks.beforeSettle = func(ctx context.Context, op string) error {
		if op != "touch" {
			return nil
		}
		once.Do(func() { close(touching) })
		// A touch the database does not answer: it ends only with its context.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(30 * time.Second):
			return nil
		}
	}
	returned := make(chan time.Time, 1)
	mustWorkJob(t, e.c, "q", func(context.Context, *Job) error {
		<-touching
		returned <- time.Now()
		return nil
	}, WorkOptions{PollingInterval: 30 * time.Second, HeartbeatRefresh: 50 * time.Millisecond})
	at := <-returned
	waitFor(t, 5*time.Second, "job completed behind a hanging touch", func() bool {
		return mustGetJob(t, e.c, "q", id).State == JobCompleted
	})
	t.Logf("completed %s after the handler returned", time.Since(at).Round(time.Millisecond))
	if errs := e.rec.workErrs(); len(errs) != 0 {
		t.Fatalf("errors reported: %v", errs)
	}
}

// pg-boss 12.40.0: a settle that lost its connection runs again, at most twice. A completion that
// still fails then fails the job, which is retried.
func TestWorkSettleRetryTransient(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		failures  int32
		completed bool
	}{{2, true}, {3, false}} {
		t.Run(fmt.Sprintf("%d failures", tc.failures), func(t *testing.T) {
			t.Parallel()
			e := newWorkEnv(t, nil)
			mustCreate(t, e.c, "q", QueueOptions{})
			id := mustSend(t, e.c, "q", nil, SendOptions{})
			var tries atomic.Int32
			e.c.workers.settleDelays = []time.Duration{10 * time.Millisecond, 20 * time.Millisecond}
			e.c.workers.hooks.beforeSettle = func(_ context.Context, op string) error {
				if op == "complete" && tries.Add(1) <= tc.failures {
					return transientErr
				}
				return nil
			}
			mustWorkJob(t, e.c, "q", func(ctx context.Context, job *Job) error { return nil },
				WorkOptions{PollingInterval: 30 * time.Second})
			if tc.completed {
				waitFor(t, eventually, "job completed", func() bool { return mustGetJob(t, e.c, "q", id).State == JobCompleted })
				if errs := e.rec.workErrs(); len(errs) != 0 {
					t.Fatalf("errors reported: %v", errs)
				}
				return
			}
			waitFor(t, eventually, "settle error reported", func() bool { return len(e.rec.workErrs()) == 1 })
			var op *OpError
			if err := e.rec.workErrs()[0]; !errors.As(err, &op) || op.Op != "work: complete" || !op.Transient {
				t.Fatalf("reported %v", err)
			}
			waitFor(t, eventually, "the retry completed", func() bool { return mustGetJob(t, e.c, "q", id).State == JobCompleted })
			if j := mustGetJob(t, e.c, "q", id); j.RetryCount != 1 || tries.Load() != 4 {
				t.Fatalf("retry count %d after %d completions, want 1 after 4", j.RetryCount, tries.Load())
			}
		})
	}
}

// A completion the database rejects fails the job, so it is retried and then failed under the
// queue's settings, as in pg-boss, instead of staying active until it expires. The output here is
// one jsonb cannot store.
func TestWorkCompletionRejected(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, nil)
	mustCreate(t, e.c, "q", QueueOptions{RetryLimit: Ptr(1)})
	id := mustSend(t, e.c, "q", nil, SendOptions{})
	var calls atomic.Int32
	mustWorkJob(t, e.c, "q", func(ctx context.Context, job *Job) error {
		calls.Add(1)
		return SetOutput(ctx, map[string]string{"text": "a\x00b"})
	}, WorkOptions{PollingInterval: 100 * time.Millisecond})
	waitFor(t, 10*time.Second, "the job to fail for good", func() bool { return mustGetJob(t, e.c, "q", id).State == JobFailed })
	if calls.Load() != 2 {
		t.Fatalf("%d handler calls, want the first and one retry", calls.Load())
	}
	if out := string(mustGetJob(t, e.c, "q", id).Output); !strings.Contains(out, "Unicode") {
		t.Fatalf("output %s, want the database's error", out)
	}
	errs := e.rec.workErrs()
	var op *OpError
	if len(errs) != 2 || !errors.As(errs[0], &op) || op.Op != "work: complete" {
		t.Fatalf("reported %v, want each rejected completion", errs)
	}
	if w := e.rec.warningsOf(WarningJobNotSettled); len(w) != 0 {
		t.Fatalf("warnings %v", w)
	}
}

// A handler may settle or delete its own jobs, as pg-boss's docs show. The worker then finds nothing
// left to settle, which is no lost claim: no warning. A job of the batch that was lost still warns.
func TestWorkHandlerSettlesItself(t *testing.T) {
	t.Parallel()
	one := func(err error, res SettleResult) error {
		if err == nil && res.Affected != 1 {
			return fmt.Errorf("affected %d", res.Affected)
		}
		return err
	}
	for name, tc := range map[string]struct {
		settle func(context.Context, *Client, *Job) error
		state  JobState // "": deleted
	}{
		"complete": {func(ctx context.Context, c *Client, j *Job) error {
			_, err := c.Complete(ctx, "q", []*Job{j}, nil, CompleteOptions{})
			return err
		}, JobCompleted},
		"complete by id": {func(ctx context.Context, c *Client, j *Job) error {
			res, err := c.CompleteByID(ctx, "q", []string{j.ID}, nil, CompleteOptions{})
			return one(err, res)
		}, JobCompleted},
		"fail": {func(ctx context.Context, c *Client, j *Job) error {
			_, err := c.Fail(ctx, "q", []*Job{j}, "no", SettleOptions{})
			return err
		}, JobFailed},
		"cancel": {func(ctx context.Context, c *Client, j *Job) error {
			_, err := c.Cancel(ctx, "q", []*Job{j}, SettleOptions{})
			return err
		}, JobCancelled},
		"delete": {func(ctx context.Context, c *Client, j *Job) error {
			_, err := c.DeleteJob(ctx, "q", []*Job{j}, SettleOptions{})
			return err
		}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newWorkEnv(t, nil)
			mustCreate(t, e.c, "q", QueueOptions{RetryLimit: Ptr(0)})
			id := mustSend(t, e.c, "q", nil, SendOptions{})
			errs := make(chan error, 1)
			mustWorkJob(t, e.c, "q", func(ctx context.Context, job *Job) error {
				errs <- tc.settle(ctx, e.c, job)
				return nil
			}, WorkOptions{})
			if err := <-errs; err != nil {
				t.Fatal(err)
			}
			waitFor(t, eventually, "the worker to finish the batch", func() bool { return e.c.WipData()[0].LastJobEndedOn != nil })
			if w := e.rec.warningsOf(WarningJobNotSettled); len(w) != 0 {
				t.Fatalf("warned: %s", w[0].Message)
			}
			if tc.state != "" {
				wantState(t, e.c, "q", id, tc.state)
			} else if j, err := e.c.GetJob(bg, "q", id, GetJobOptions{}); err != nil || j != nil {
				t.Fatalf("job %v, %v, want it deleted", j, err)
			}
		})
	}

	t.Run("another job of the batch lost", func(t *testing.T) {
		t.Parallel()
		e := newWorkEnv(t, nil)
		mustCreate(t, e.c, "q", QueueOptions{RetryLimit: Ptr(0)})
		insertJobs(t, e.c, "q", 3)
		lost := make(chan string, 1)
		mustWork(t, e.c, "q", func(ctx context.Context, jobs []*Job) error {
			if len(jobs) != 3 {
				return fmt.Errorf("batch of %d", len(jobs))
			}
			lost <- jobs[1].ID
			if _, err := e.c.Complete(ctx, "q", jobs[:1], nil, CompleteOptions{}); err != nil {
				return err
			}
			// Not the handler's ctx: this stands for a settle from outside, such as an operator's.
			_, err := e.c.CancelByID(bg, "q", []string{jobs[1].ID}, SettleOptions{})
			return err
		}, WorkOptions{BatchSize: 3})
		waitFor(t, eventually, "a warning", func() bool { return len(e.rec.warningsOf(WarningJobNotSettled)) == 1 })
		if got, want := fmt.Sprint(e.rec.warningsOf(WarningJobNotSettled)[0].Data["jobs"]), fmt.Sprint([]string{<-lost}); got != want {
			t.Fatalf("warned about %s, want only %s", got, want)
		}
	})
}

// Stop waits for a handler that finishes within StopTimeout, and is safe to call twice at
// once.
func TestWorkStopWaitsForHandler(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, func(cfg *Config) { cfg.StopTimeout = 10 * time.Second })
	mustCreate(t, e.c, "q", QueueOptions{})
	id := mustSend(t, e.c, "q", nil, SendOptions{})
	started := make(chan struct{})
	mustWorkJob(t, e.c, "q", func(ctx context.Context, job *Job) error {
		close(started)
		time.Sleep(300 * time.Millisecond)
		return nil
	}, WorkOptions{PollingInterval: 100 * time.Millisecond})
	<-started
	begin := time.Now()
	var wg sync.WaitGroup
	errs := make([]error, 2)
	for i := range errs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = e.c.Stop(bg)
		}()
	}
	wg.Wait()
	if errs[0] != nil || errs[1] != nil {
		t.Fatalf("Stop: %v", errs)
	}
	if d := time.Since(begin); d > 5*time.Second {
		t.Fatalf("Stop took %s", d)
	}
	check := startClient(t, e.cfg)
	if j := mustGetJob(t, check, "q", id); j.State != JobCompleted {
		t.Fatalf("job %s after Stop, want completed", j.State)
	}
}

// After StopTimeout, jobs still held are failed so they can be retried at once, and the
// handler is cancelled with ErrShutdown.
func TestWorkStopFailsLeftovers(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, func(cfg *Config) { cfg.StopTimeout = time.Second })
	mustCreate(t, e.c, "q", QueueOptions{})
	id := mustSend(t, e.c, "q", nil, SendOptions{})
	started := make(chan struct{})
	causes := make(chan error, 1)
	mustWorkJob(t, e.c, "q", func(ctx context.Context, job *Job) error {
		close(started)
		<-ctx.Done()
		causes <- context.Cause(ctx)
		return nil
	}, WorkOptions{PollingInterval: 100 * time.Millisecond})
	<-started
	begin := time.Now()
	if err := e.c.Stop(bg); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if d := time.Since(begin); d < time.Second || d > 5*time.Second {
		t.Fatalf("Stop took %s, want about StopTimeout", d)
	}
	if cause := <-causes; !errors.Is(cause, ErrShutdown) {
		t.Fatalf("cause %v, want ErrShutdown", cause)
	}
	other := startClient(t, e.cfg)
	j := mustGetJob(t, other, "q", id)
	if j.State != JobRetry || string(j.Output) != `{"value": "abay shut down while active"}` {
		t.Fatalf("job %s with output %s after Stop", j.State, j.Output)
	}
	fetchOne(t, other, "q", id) // retryable at once
}

// Stop with an already-cancelled context, as a signal handler might call it, skips the grace
// period but still fails the held job, and returns without waiting for a handler that ignores its
// cancellation.
func TestWorkStopCancelledContext(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, func(cfg *Config) { cfg.StopTimeout = 10 * time.Second })
	mustCreate(t, e.c, "q", QueueOptions{})
	id := mustSend(t, e.c, "q", nil, SendOptions{})
	started, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	mustWorkJob(t, e.c, "q", func(ctx context.Context, job *Job) error {
		close(started)
		<-release // ignores ctx
		return nil
	}, WorkOptions{PollingInterval: 100 * time.Millisecond})
	<-started
	ctx, cancel := context.WithCancel(bg)
	cancel()
	begin := time.Now()
	if err := e.c.Stop(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Stop: %v, want context.Canceled", err)
	}
	if d := time.Since(begin); d > 3*time.Second {
		t.Fatalf("Stop took %s", d)
	}
	if err := e.c.Stop(bg); err != nil {
		t.Fatalf("second Stop: %v", err)
	}
	j := mustGetJob(t, startClient(t, e.cfg), "q", id)
	if j.State != JobRetry || string(j.Output) != `{"value": "abay shut down while active"}` {
		t.Fatalf("job %s with output %s after Stop", j.State, j.Output)
	}
}

// pg-boss #951: a claim whose fetch was in flight when Stop's grace ended is failed, not
// left active until it expires.
func TestWorkStopFetchInFlight(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, func(cfg *Config) { cfg.StopTimeout = time.Second })
	mustCreate(t, e.c, "q", QueueOptions{})
	id := mustSend(t, e.c, "q", nil, SendOptions{})
	claimed, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	e.c.workers.hooks.afterFetch = func(_ string, jobs []*Job) {
		if len(jobs) > 0 {
			once.Do(func() {
				close(claimed)
				<-release
			})
		}
	}
	var calls atomic.Int32
	mustWorkJob(t, e.c, "q", func(ctx context.Context, job *Job) error {
		calls.Add(1)
		return nil
	}, WorkOptions{PollingInterval: 100 * time.Millisecond})
	<-claimed
	stopped := make(chan error, 1)
	go func() { stopped <- e.c.Stop(bg) }()
	time.Sleep(1300 * time.Millisecond) // past StopTimeout
	close(release)
	if err := <-stopped; err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if calls.Load() != 0 {
		t.Fatal("a claim landing after the grace period was handed to the handler")
	}
	j := mustGetJob(t, startClient(t, e.cfg), "q", id)
	if j.State != JobRetry || string(j.Output) != `{"value": "abay shut down before the handler started"}` {
		t.Fatalf("job %s with output %s after Stop", j.State, j.Output)
	}
}

// pickup sends through send (after the worker has done its first fetch) and returns how long the
// handler took to see the job.
func pickup(t *testing.T, fetches *atomic.Int64, handled <-chan time.Time, send func()) time.Duration {
	t.Helper()
	// A wake-up or hint sent after the first fetch began is kept for the sleep that follows it,
	// so the send need not wait for the worker to be asleep.
	waitFor(t, eventually, "first fetch", func() bool { return fetches.Load() >= 1 })
	begin := time.Now()
	send()
	select {
	case at := <-handled:
		return at.Sub(begin)
	case <-time.After(2 * wakeLimit): // still short of the 30s poll, which would hide a lost wake-up
		t.Fatal("job was not picked up")
		return 0
	}
}

func timingHandler() (JobHandler, <-chan time.Time) {
	ch := make(chan time.Time, 16)
	return func(ctx context.Context, job *Job) error {
		ch <- time.Now()
		return nil
	}, ch
}

// A Send on the client's own pool wakes its workers; polling is 30s and LISTEN is off.
func TestWorkLocalSendWake(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, nil)
	mustCreate(t, e.c, "q", QueueOptions{})
	fetches := countFetches(e.c)
	h, handled := timingHandler()
	mustWorkJob(t, e.c, "q", h, WorkOptions{PollingInterval: 30 * time.Second})
	d := pickup(t, fetches, handled, func() { mustSend(t, e.c, "q", nil, SendOptions{}) })
	t.Logf("local send wake latency: %s", d)
	if d > wakeLimit {
		t.Fatalf("pickup took %s", d)
	}

	// A send in a caller's transaction wakes nothing: the job waits for the poll. The batch of one
	// was full, so the worker fetches again at once; that third fetch must be over before the send,
	// or it would find the job.
	waitFor(t, eventually, "the fetch after the full batch", func() bool { return fetches.Load() >= 3 })
	rt, _ := e.c.runtime()
	tx, err := rt.pool.Begin(bg)
	if err != nil {
		t.Fatal(err)
	}
	mustSend(t, e.c, "q", nil, SendOptions{DB: tx})
	if err := tx.Commit(bg); err != nil {
		t.Fatal(err)
	}
	select {
	case <-handled:
		t.Fatal("a send in a caller's transaction woke the worker")
	case <-time.After(500 * time.Millisecond):
	}
}

// A NOTIFY from another client wakes the worker.
func TestWorkNotifyWake(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, func(cfg *Config) { cfg.ListenNotify = nil })
	mustCreate(t, e.c, "q", QueueOptions{Notify: true})
	producerCfg := e.cfg
	producerCfg.ListenNotify = Ptr(false)
	producer := startClient(t, producerCfg)
	waitFor(t, eventually, "LISTEN established", e.c.workers.listening.Load)
	fetches := countFetches(e.c)
	h, handled := timingHandler()
	mustWorkJob(t, e.c, "q", h, WorkOptions{PollingInterval: 30 * time.Second})
	d := pickup(t, fetches, handled, func() { mustSend(t, producer, "q", nil, SendOptions{}) })
	t.Logf("NOTIFY wake latency: %s", d)
	if d > wakeLimit {
		t.Fatalf("pickup took %s", d)
	}
	g := e.c.workers.current()
	w := g.match(func(*worker) bool { return true })[0]
	if got := w.interval(); got != DefaultNotifyPollingInterval {
		t.Fatalf("polling interval while NOTIFY is active: %s, want %s", got, DefaultNotifyPollingInterval)
	}
}

// A reconnect of the LISTEN connection wakes every worker, covering notifications missed
// while it was down.
func TestWorkReconnectWake(t *testing.T) {
	t.Parallel()
	var b [6]byte
	_, _ = rand.Read(b[:])
	app := "abaytest_" + hex.EncodeToString(b[:])
	e := newWorkEnv(t, func(cfg *Config) {
		cfg.ListenNotify = nil
		cfg.ConnString += "&application_name=" + app
	})
	mustCreate(t, e.c, "q", QueueOptions{})
	waitFor(t, eventually, "LISTEN established", e.c.workers.listening.Load)
	fetches := countFetches(e.c)
	h, handled := timingHandler()
	mustWorkJob(t, e.c, "q", h, WorkOptions{PollingInterval: 30 * time.Second})
	d := pickup(t, fetches, handled, func() {
		insertJobs(t, e.c, "q", 1) // plain INSERT: no NOTIFY, no local wake
		killed := queryInt(t, e.c, `SELECT count(pg_terminate_backend(pid))::int FROM pg_stat_activity
			WHERE application_name = $1 AND pid <> pg_backend_pid()
			  AND (query ILIKE 'listen %' OR query ILIKE '%pg_listening_channels%')`, app)
		if killed != 1 {
			t.Fatalf("terminated %d listener backends, want 1", killed)
		}
	})
	t.Logf("reconnect wake latency: %s", d)
	if d > wakeLimit {
		t.Fatalf("pickup took %s", d)
	}
}

// pg-boss #969: a job deferred by 1s is fetched when due, not at the 30s poll.
func TestWorkNextDueTimer(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, nil)
	mustCreate(t, e.c, "q", QueueOptions{})
	begin := time.Now()
	mustSend(t, e.c, "q", nil, SendOptions{StartAfter: time.Second})
	h, handled := timingHandler()
	mustWorkJob(t, e.c, "q", h, WorkOptions{PollingInterval: 30 * time.Second})
	select {
	case at := <-handled:
		d := at.Sub(begin)
		t.Logf("deferred job (1s) picked up after %s", d)
		if d < 900*time.Millisecond || d > time.Second+wakeLimit {
			t.Fatalf("picked up after %s, want about 1s and well before the 30s poll", d)
		}
	case <-time.After(time.Second + 2*wakeLimit):
		t.Fatal("deferred job was not picked up")
	}
}

// A deferred job sent locally while the worker sleeps arms its next-due timer.
func TestWorkDeferredLocalSendHint(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, nil)
	mustCreate(t, e.c, "q", QueueOptions{})
	fetches := countFetches(e.c)
	h, handled := timingHandler()
	mustWorkJob(t, e.c, "q", h, WorkOptions{PollingInterval: 30 * time.Second})
	d := pickup(t, fetches, handled, func() { mustSend(t, e.c, "q", nil, SendOptions{StartAfter: time.Second}) })
	t.Logf("deferred local send (1s) picked up after %s", d)
	if d < 900*time.Millisecond || d > time.Second+wakeLimit {
		t.Fatalf("picked up after %s, want about 1s and well before the 30s poll", d)
	}
}

// ResumeQueue wakes the queue's workers.
func TestWorkResumeQueueWake(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, nil)
	mustCreate(t, e.c, "q", QueueOptions{})
	if err := e.c.PauseQueue(bg, "q"); err != nil {
		t.Fatal(err)
	}
	fetches := countFetches(e.c)
	h, handled := timingHandler()
	mustWorkJob(t, e.c, "q", h, WorkOptions{PollingInterval: 30 * time.Second})
	waitFor(t, eventually, "first fetch", func() bool { return fetches.Load() >= 1 })
	mustSend(t, e.c, "q", nil, SendOptions{}) // wakes the worker, whose fetch finds the queue paused
	waitFor(t, eventually, "fetch after send", func() bool { return fetches.Load() >= 2 })
	select {
	case <-handled:
		t.Fatal("a paused queue's job was handled")
	case <-time.After(200 * time.Millisecond):
	}
	d := pickup(t, fetches, handled, func() {
		if err := e.c.ResumeQueue(bg, "q"); err != nil {
			t.Fatal(err)
		}
	})
	t.Logf("ResumeQueue wake latency: %s", d)
	if d > wakeLimit {
		t.Fatalf("pickup took %s", d)
	}
}

// LocalConcurrency N runs N handlers at once, never more.
func TestWorkLocalConcurrency(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, nil)
	mustCreate(t, e.c, "q", QueueOptions{})
	if _, err := e.c.Insert(bg, "q", make([]JobInsert, 9), InsertOptions{}); err != nil {
		t.Fatal(err)
	}
	var running, peak, done atomic.Int32
	mustWorkJob(t, e.c, "q", func(ctx context.Context, job *Job) error {
		n := running.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		time.Sleep(200 * time.Millisecond)
		running.Add(-1)
		done.Add(1)
		return nil
	}, WorkOptions{LocalConcurrency: 3, PollingInterval: 100 * time.Millisecond})
	waitFor(t, eventually, "9 jobs handled", func() bool { return done.Load() == 9 })
	if peak.Load() != 3 {
		t.Fatalf("peak concurrency %d, want 3", peak.Load())
	}
	if workerCount(e.c) != 3 {
		t.Fatalf("%d workers, want 3", workerCount(e.c))
	}
}

// OffWork stops one Work call's workers by id, or a queue's, and waits for in-flight handlers.
func TestOffWork(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, nil)
	mustCreate(t, e.c, "q", QueueOptions{})
	var bCalls atomic.Int32
	var bJobs sync.Map
	opts := WorkOptions{PollingInterval: 100 * time.Millisecond, LocalConcurrency: 2}
	mustWorkJob(t, e.c, "q", func(ctx context.Context, job *Job) error { return nil }, opts)
	bID := mustWorkJob(t, e.c, "q", func(ctx context.Context, job *Job) error {
		bJobs.Store(job.ID, true)
		bCalls.Add(1)
		time.Sleep(300 * time.Millisecond)
		return nil
	}, opts)
	if workerCount(e.c) != 4 {
		t.Fatalf("%d workers, want 4", workerCount(e.c))
	}

	// Get a job into one of B's handlers, then stop B: OffWork returns once it is completed.
	for bCalls.Load() == 0 {
		mustSend(t, e.c, "q", nil, SendOptions{})
		time.Sleep(20 * time.Millisecond)
	}
	if err := e.c.OffWork(bg, bID); err != nil {
		t.Fatal(err)
	}
	bJobs.Range(func(id, _ any) bool {
		wantState(t, e.c, "q", id.(string), JobCompleted)
		return true
	})
	if workerCount(e.c) != 2 {
		t.Fatalf("%d workers after OffWork by id, want 2", workerCount(e.c))
	}
	before := bCalls.Load()
	for range 4 {
		mustSend(t, e.c, "q", nil, SendOptions{})
	}
	waitFor(t, eventually, "A handles the rest", func() bool {
		return queryInt(t, e.c, `SELECT count(*) FROM `+e.c.Schema()+`.job WHERE state <> 'completed'`) == 0
	})
	if bCalls.Load() != before {
		t.Fatal("stopped workers handled jobs")
	}

	if err := e.c.OffWork(bg, "q"); err != nil {
		t.Fatal(err)
	}
	if workerCount(e.c) != 0 {
		t.Fatalf("%d workers after OffWork by queue", workerCount(e.c))
	}
	id := mustSend(t, e.c, "q", nil, SendOptions{})
	time.Sleep(300 * time.Millisecond)
	wantState(t, e.c, "q", id, JobCreated)
	if err := e.c.OffWork(bg, "nothing-here"); err != nil {
		t.Fatalf("OffWork of no workers: %v", err)
	}
}

// 200 jobs across 4 workers in two clients are each handled exactly once.
func TestWorkExactlyOnce(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, nil)
	other := startClient(t, e.cfg)
	mustCreate(t, e.c, "q", QueueOptions{})
	if _, err := e.c.Insert(bg, "q", make([]JobInsert, 200), InsertOptions{}); err != nil {
		t.Fatal(err)
	}
	var seen sync.Map
	var total atomic.Int32
	h := func(ctx context.Context, jobs []*Job) error {
		for _, j := range jobs {
			n, _ := seen.LoadOrStore(j.ID, new(atomic.Int32))
			n.(*atomic.Int32).Add(1)
			total.Add(1)
		}
		return nil
	}
	opts := WorkOptions{LocalConcurrency: 2, BatchSize: 3, PollingInterval: 100 * time.Millisecond}
	mustWork(t, e.c, "q", h, opts)
	mustWork(t, other, "q", h, opts)
	waitFor(t, eventually, "200 jobs completed", func() bool {
		return queryInt(t, e.c, `SELECT count(*) FROM `+e.c.Schema()+`.job WHERE state = 'completed'`) == 200
	})
	time.Sleep(200 * time.Millisecond)
	if total.Load() != 200 {
		t.Fatalf("%d handler deliveries, want 200", total.Load())
	}
	seen.Range(func(k, v any) bool {
		if n := v.(*atomic.Int32).Load(); n != 1 {
			t.Errorf("job %v handled %d times", k, n)
		}
		return true
	})
}

// A queue deleted under a worker stops it with a warning.
func TestWorkQueueDeleted(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, nil)
	mustCreate(t, e.c, "q", QueueOptions{})
	mustWorkJob(t, e.c, "q", func(ctx context.Context, job *Job) error { return nil },
		WorkOptions{PollingInterval: 30 * time.Second})
	if err := e.c.DeleteQueue(bg, "q"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, eventually, "worker stopped", func() bool { return workerCount(e.c) == 0 })
	w := e.rec.warningsOf(WarningWorkerQueueDeleted)
	if len(w) != 1 || w[0].Data["queue"] != "q" {
		t.Fatalf("warnings %v", w)
	}
}

// Fetch failures are reported, backed off, and the loop carries on.
func TestWorkFetchErrorBackoff(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, nil)
	mustCreate(t, e.c, "q", QueueOptions{})
	var failures atomic.Int32
	e.c.workers.hooks.beforeFetch = func(string) error {
		if failures.Add(1) <= 3 {
			return transientErr
		}
		return nil
	}
	id := mustSend(t, e.c, "q", nil, SendOptions{})
	begin := time.Now()
	mustWorkJob(t, e.c, "q", func(ctx context.Context, job *Job) error { return nil },
		WorkOptions{PollingInterval: 100 * time.Millisecond})
	waitFor(t, eventually, "job completed", func() bool { return mustGetJob(t, e.c, "q", id).State == JobCompleted })
	if d := time.Since(begin); d < 600*time.Millisecond {
		t.Fatalf("completed after %s; three failures should back off 100+200+400ms", d)
	}
	errs := e.rec.workErrs()
	if len(errs) != 3 {
		t.Fatalf("%d errors reported, want 3: %v", len(errs), errs)
	}
	var op *OpError
	if !errors.As(errs[0], &op) || op.Op != "work: fetch" || op.Queue != "q" || !op.Transient {
		t.Fatalf("reported %v", errs[0])
	}
	if got := errorBackoff(2*time.Second, 10); got != 30*time.Second {
		t.Fatalf("backoff cap %s", got)
	}
	if got := errorBackoff(time.Minute, 3); got != time.Minute {
		t.Fatalf("backoff with a long poll %s", got)
	}
}

// Option validation.
func TestWorkValidation(t *testing.T) {
	t.Parallel()
	h := func(ctx context.Context, jobs []*Job) error { return nil }
	cfg := testConfig(t)
	idle := newClient(t, cfg)
	if _, err := idle.Work(bg, "q", h, WorkOptions{}); !errors.Is(err, ErrNotStarted) {
		t.Fatalf("Work before Start: %v", err)
	}
	e := newWorkEnv(t, nil)
	mustCreate(t, e.c, "q", QueueOptions{})
	for name, opts := range map[string]WorkOptions{
		"batch":           {BatchSize: -1},
		"concurrency":     {LocalConcurrency: -1},
		"priorities":      {MinPriority: Ptr(5), MaxPriority: Ptr(1)},
		"polling floor":   {PollingInterval: 99 * time.Millisecond},
		"notify < poll":   {PollingInterval: 5 * time.Second, NotifyPollingInterval: time.Second},
		"heartbeat < 0":   {HeartbeatRefresh: -time.Second},
		"notify negative": {NotifyPollingInterval: -time.Second},
	} {
		if _, err := e.c.Work(bg, "q", h, opts); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%s: %v, want ErrInvalidArgument", name, err)
		}
	}
	if _, err := e.c.Work(bg, "q", nil, WorkOptions{}); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("nil handler: %v", err)
	}
	if _, err := e.c.WorkJob(bg, "q", func(context.Context, *Job) error { return nil }, WorkOptions{BatchSize: 2}); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("WorkJob batch 2: %v", err)
	}
	if _, err := e.c.Work(bg, "missing", h, WorkOptions{}); !errors.Is(err, ErrQueueNotFound) {
		t.Errorf("missing queue: %v", err)
	}
	if _, err := e.c.Work(bg, "bad name!", h, WorkOptions{}); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("bad queue name: %v", err)
	}
	if err := e.c.OffWork(bg, ""); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("OffWork empty: %v", err)
	}
	spec, err := WorkOptions{PollingInterval: 45 * time.Second}.resolve()
	if err != nil || spec.notifyPolling != 45*time.Second || spec.fetch.limit != 1 || spec.concurrency != 1 {
		t.Errorf("defaults %+v, %v", spec, err)
	}
	if spec, _ := (WorkOptions{}).resolve(); spec.polling != DefaultPollingInterval || spec.notifyPolling != DefaultNotifyPollingInterval {
		t.Errorf("default intervals %+v", spec)
	}
	bad := testConfig(t)
	bad.StopTimeout = 500 * time.Millisecond
	if _, err := New(bad); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("StopTimeout below 1s: %v", err)
	}
}

// NextDueDelay reads the earliest future start_after through job_i11, the fetch's index.
func TestNextDueDelay(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, nil)
	mustCreate(t, e.c, "q", QueueOptions{})
	rt, _ := e.c.runtime()
	sql := plans.NextDueDelay(e.c.Schema(), plans.CommonJobTable)
	read := func() *float64 {
		var ms *float64
		if err := rt.pool.QueryRow(bg, sql, "q").Scan(&ms); err != nil {
			t.Fatal(err)
		}
		return ms
	}
	mustSend(t, e.c, "q", nil, SendOptions{}) // due now: not counted
	if ms := read(); ms != nil {
		t.Fatalf("delay %v with no deferred job", *ms)
	}
	mustSend(t, e.c, "q", nil, SendOptions{StartAfter: 5 * time.Second})
	mustSend(t, e.c, "q", nil, SendOptions{StartAfter: time.Hour})
	if ms := read(); ms == nil || *ms < 4000 || *ms > 5000 {
		t.Fatalf("delay %v, want about 5000ms", ms)
	}

	tx, err := rt.pool.Begin(bg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(bg) }()
	if _, err := tx.Exec(bg, `SET LOCAL enable_seqscan = off`); err != nil {
		t.Fatal(err)
	}
	explain := func(sql string, args ...any) string {
		rows, err := tx.Query(bg, `EXPLAIN `+sql, args...)
		if err != nil {
			t.Fatal(err)
		}
		var plan strings.Builder
		for rows.Next() {
			var line string
			if err := rows.Scan(&line); err != nil {
				t.Fatal(err)
			}
			plan.WriteString(line + "\n")
		}
		return plan.String()
	}
	// job_i11 as created on the job_common partition.
	const index = "using job_common_i11 "
	if plan := explain(sql, "q"); !strings.Contains(plan, index) {
		t.Fatalf("NextDueDelay does not use job_i11:\n%s", plan)
	}
	fetch := plans.FetchNextJob(e.c.Schema(), plans.FetchOptions{Table: plans.CommonJobTable, Policy: plans.PolicyStandard, Limit: 1})
	if plan := explain(fetch, "q", 1); !strings.Contains(plan, index) {
		t.Fatalf("the fetch does not use job_i11 here, so the comparison means nothing:\n%s", plan)
	}
}

// workerGoroutines lists the goroutines running worker, heartbeat, listener or instance registry
// code.
func workerGoroutines() []string {
	buf := make([]byte, 1<<20)
	buf = buf[:goruntime.Stack(buf, true)]
	var out []string
	for _, g := range strings.Split(string(buf), "\n\n") {
		for _, marker := range []string{"abay.(*worker)", "abay.(*workerManager)", "abay.(*batch)", "listener.(*Listener)", "abay.(*registration)"} {
			if strings.Contains(g, marker) {
				out = append(out, g)
				break
			}
		}
	}
	return out
}

// After Stop no worker, heartbeat, handler, listener or registry goroutine is left. Not parallel,
// so no other test's workers are running.
func TestWorkNoGoroutineLeak(t *testing.T) {
	e := newWorkEnv(t, func(cfg *Config) {
		cfg.ListenNotify = nil
		cfg.StopTimeout = time.Second
		cfg.RegisterInstance = Ptr(true)
		cfg.InstanceHeartbeat = time.Second
	})
	mustCreate(t, e.c, "q", QueueOptions{Heartbeat: 10 * time.Second, Notify: true})
	if _, err := e.c.Insert(bg, "q", make([]JobInsert, 30), InsertOptions{}); err != nil {
		t.Fatal(err)
	}
	var handled atomic.Int32
	mustWorkJob(t, e.c, "q", func(ctx context.Context, job *Job) error {
		handled.Add(1)
		<-ctx.Done() // held until Stop's grace ends
		return nil
	}, WorkOptions{LocalConcurrency: 3, HeartbeatRefresh: 50 * time.Millisecond, PollingInterval: 100 * time.Millisecond})
	waitFor(t, eventually, "handlers running", func() bool { return handled.Load() >= 3 })
	// Started only once the three held handlers have their jobs: this worker completes jobs as fast
	// as it can fetch them, and started earlier it could drain the queue before they got one.
	mustWork(t, e.c, "q", func(ctx context.Context, jobs []*Job) error { return nil },
		WorkOptions{PollingInterval: 30 * time.Second})
	time.Sleep(200 * time.Millisecond) // several heartbeats
	if n := handled.Load(); n != 3 {
		t.Fatalf("%d handler calls, want 3 held ones (errors %v, warnings %v)", n, e.rec.workErrs(), e.rec.warnings)
	}
	waitFor(t, eventually, "LISTEN established", e.c.workers.listening.Load)
	if err := e.c.Stop(bg); err != nil {
		t.Fatal(err)
	}
	// A goroutine that has signalled its end may still be on its way out.
	deadline := time.Now().Add(2 * time.Second)
	for left := workerGoroutines(); len(left) != 0; left = workerGoroutines() {
		if time.Now().After(deadline) {
			t.Fatalf("%d goroutines left after Stop:\n%s", len(left), strings.Join(left, "\n\n"))
		}
		time.Sleep(10 * time.Millisecond)
	}
}
