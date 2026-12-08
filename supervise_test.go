package abay

import (
	"context"
	"errors"
	goruntime "runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/dagimg-dot/abay/internal/pgdb"
	"github.com/dagimg-dot/abay/internal/plans"
	"github.com/dagimg-dot/abay/internal/supervisor"
	"github.com/dagimg-dot/abay/internal/testdb"
)

// backgroundSupervise turns the background supervisor on with the shortest intervals Config
// allows, so a pass runs about every second and claims every queue each time.
func backgroundSupervise(cfg *Config) {
	cfg.Supervise = Ptr(true)
	cfg.SuperviseInterval = time.Second
	cfg.MonitorInterval = time.Second
	cfg.MaintenanceInterval = time.Second
	cfg.StopTimeout = time.Second
}

// backdateStart moves an active job's start two hours back, past any ExpireIn the tests use.
func backdateStart(t *testing.T, c *Client, queue string) {
	t.Helper()
	execSQL(t, c, `UPDATE `+c.Schema()+`.job SET started_on = started_on - interval '2 hours' WHERE name = $1 AND state = 'active'`, queue)
}

// holdAdvisoryLock holds the advisory lock key of c's schema in a transaction on a connection of
// its own (not the client's pool, which Stop closes), until release is closed. It returns once the
// lock is held; the returned channel is closed when the transaction has ended.
func holdAdvisoryLock(t *testing.T, c *Client, key string, release <-chan struct{}) <-chan struct{} {
	t.Helper()
	conn, err := pgx.Connect(bg, testdb.URL())
	if err != nil {
		t.Fatal(err)
	}
	locked, ended := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(ended)
		defer conn.Close(context.Background())
		err := pgdb.Locked(bg, conn, c.Schema(), key, func(pgx.Tx) error {
			close(locked)
			<-release
			return nil
		})
		if err != nil {
			t.Errorf("hold lock: %v", err)
		}
	}()
	select {
	case <-locked:
	case <-ended:
		t.FailNow()
	}
	return ended
}

func TestSuperviseConfig(t *testing.T) {
	t.Parallel()
	if WarningSlowQuery != supervisor.WarningSlowQuery {
		t.Fatalf("WarningSlowQuery = %q, supervisor emits %q", WarningSlowQuery, supervisor.WarningSlowQuery)
	}
	for _, d := range []time.Duration{-time.Second, 500 * time.Millisecond} {
		if _, err := New(Config{ConnString: testdb.URL(), SlowQueryWarning: d}); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("SlowQueryWarning %s: want ErrInvalidConfig, got %v", d, err)
		}
	}
	for d, want := range map[time.Duration]time.Duration{0: DefaultSlowQueryWarning, time.Second: time.Second, 48 * time.Hour: 48 * time.Hour} {
		c, err := New(Config{ConnString: testdb.URL(), SlowQueryWarning: d})
		if err != nil {
			t.Fatalf("SlowQueryWarning %s: %v", d, err)
		}
		if c.cfg.slowQueryWarning != want {
			t.Errorf("SlowQueryWarning %s resolved to %s, want %s", d, c.cfg.slowQueryWarning, want)
		}
	}
}

// End to end with the background supervisor: a handler that hangs past its job's expiry does not
// stop the job from running again. The supervisor fails the expired attempt, another worker fetches
// the retry, and the hung handler's late completion settles nothing.
func TestSuperviseBackgroundExpiryRetries(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, backgroundSupervise)
	// ExpireIn is the worker's own handler timeout too; an hour keeps the worker from failing the
	// job itself, and the test moves the job's start back instead of waiting.
	mustCreate(t, e.c, "q", QueueOptions{ExpireIn: time.Hour, RetryLimit: Ptr(1)})
	id := mustSend(t, e.c, "q", nil, SendOptions{})

	var calls atomic.Int32
	retryCounts := make(chan int, 4)
	firstStarted, secondDone := make(chan struct{}), make(chan struct{})
	var secondOnce sync.Once
	mustWorkJob(t, e.c, "q", func(ctx context.Context, job *Job) error {
		retryCounts <- job.RetryCount
		if calls.Add(1) == 1 {
			close(firstStarted)
			select { // hung until the retry has run
			case <-secondDone:
			case <-ctx.Done():
			}
			return nil
		}
		secondOnce.Do(func() { close(secondDone) })
		return nil
	}, WorkOptions{LocalConcurrency: 2, PollingInterval: 100 * time.Millisecond})

	<-firstStarted
	backdateStart(t, e.c, "q")
	select {
	case <-secondDone:
	case <-time.After(10 * time.Second):
		t.Fatalf("the expired job was not run again (errors %v)", e.rec.workErrs())
	}
	waitFor(t, eventually, "job completed", func() bool { return mustGetJob(t, e.c, "q", id).State == JobCompleted })
	if got := mustGetJob(t, e.c, "q", id).RetryCount; got != 1 {
		t.Fatalf("completed job RetryCount = %d, want 1", got)
	}
	// The hung handler's completion is fenced to its expired attempt.
	waitFor(t, eventually, "job_not_settled warning", func() bool { return len(e.rec.warningsOf(WarningJobNotSettled)) == 1 })
	if n := calls.Load(); n != 2 {
		t.Fatalf("handler ran %d times, want 2", n)
	}
	if first, second := <-retryCounts, <-retryCounts; first != 0 || second != 1 {
		t.Fatalf("handler RetryCounts %d, %d; want 0, 1", first, second)
	}
	if errs := e.rec.workErrs(); len(errs) != 0 {
		t.Fatalf("OnError: %v", errs)
	}
}

// A worker that died mid-job (fetched, never touched or settled) loses the job once its heartbeat
// is missed: the pass fails it and it is fetched again; the dead worker's late Complete settles
// nothing.
func TestSuperviseHeartbeatMissed(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{Heartbeat: MinHeartbeat, RetryLimit: Ptr(1)})
	id := mustSend(t, c, "q", nil, SendOptions{})
	dead := fetchOne(t, c, "q", id)
	if dead.Heartbeat == nil {
		t.Fatal("job has no heartbeat")
	}
	if err := c.Supervise(bg); err != nil {
		t.Fatal(err)
	}
	wantState(t, c, "q", id, JobActive) // heartbeat not missed yet

	execSQL(t, c, `UPDATE `+c.Schema()+`.queue SET monitor_claim_on = NULL, monitor_on = NULL WHERE name = 'q'`)
	execSQL(t, c, `UPDATE `+c.Schema()+`.job SET heartbeat_on = heartbeat_on - interval '1 minute' WHERE id = $1`, id)
	if err := c.Supervise(bg); err != nil {
		t.Fatal(err)
	}
	j := wantState(t, c, "q", id, JobRetry)
	if string(j.Output) != `{"value": {"message": "job heartbeat timeout"}}` {
		t.Fatalf("output %s", j.Output)
	}
	if again := fetchOne(t, c, "q", id); again.RetryCount != 1 {
		t.Fatalf("retry fetched with RetryCount %d, want 1", again.RetryCount)
	}
	if _, err := c.Complete(bg, "q", []*Job{dead}, nil, CompleteOptions{}); !errors.Is(err, ErrNotSettled) {
		t.Fatalf("dead worker's Complete: %v, want ErrNotSettled", err)
	}
}

// Retention: a completed job past DeleteAfter and a queued job past its retention are deleted by a
// pass; a recent completed job stays.
func TestSuperviseRetention(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})
	complete := func() string {
		id := mustSend(t, c, "q", nil, SendOptions{})
		j := fetchOne(t, c, "q", id)
		if _, err := c.Complete(bg, "q", []*Job{j}, nil, CompleteOptions{}); err != nil {
			t.Fatal(err)
		}
		return id
	}
	old, recent := complete(), complete()
	stale := mustSend(t, c, "q", nil, SendOptions{})
	execSQL(t, c, `UPDATE `+c.Schema()+`.job SET completed_on = completed_on - interval '8 days' WHERE id = $1`, old)
	execSQL(t, c, `UPDATE `+c.Schema()+`.job SET keep_until = `+c.Schema()+`.job_now() - interval '1 second' WHERE id = $1`, stale)

	if err := c.Supervise(bg); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{old, stale} {
		if j, err := c.GetJob(bg, "q", id, GetJobOptions{}); err != nil || j != nil {
			t.Fatalf("job %s after the pass: %+v, %v; want it deleted", id, j, err)
		}
	}
	wantState(t, c, "q", recent, JobCompleted)
}

// A manual pass works with the background supervisor off, over every queue or the named ones, and
// needs a started client and queues that exist.
func TestSuperviseManual(t *testing.T) {
	t.Parallel()
	c := newClient(t, testConfig(t))
	if err := c.Supervise(bg); !errors.Is(err, ErrNotStarted) {
		t.Fatalf("before Start: %v, want ErrNotStarted", err)
	}
	if err := c.Start(bg); err != nil {
		t.Fatal(err)
	}
	ids := map[string]string{}
	for _, name := range []string{"a", "b"} {
		mustCreate(t, c, name, QueueOptions{ExpireIn: time.Minute, RetryLimit: Ptr(1)})
		ids[name] = mustSend(t, c, name, nil, SendOptions{})
		fetchOne(t, c, name, ids[name])
		backdateStart(t, c, name)
	}

	if err := c.Supervise(bg, "a", "bad name"); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("invalid name: %v, want ErrInvalidArgument", err)
	}
	err := c.Supervise(bg, "a", "nope", "nope")
	if !errors.Is(err, ErrQueueNotFound) || !strings.Contains(err.Error(), "queue nope does not exist") {
		t.Fatalf("missing queue: %v, want ErrQueueNotFound naming nope once", err)
	}
	wantState(t, c, "a", ids["a"], JobActive) // nothing was supervised

	if err := c.Supervise(bg, "a"); err != nil {
		t.Fatal(err)
	}
	wantState(t, c, "a", ids["a"], JobRetry)
	wantState(t, c, "b", ids["b"], JobActive)
	if err := c.Supervise(bg); err != nil {
		t.Fatal(err)
	}
	wantState(t, c, "b", ids["b"], JobRetry)

	if err := c.Stop(bg); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{nil, {"a"}} {
		if err := c.Supervise(bg, args...); !errors.Is(err, ErrNotStarted) {
			t.Fatalf("after Stop, Supervise(%v): %v, want ErrNotStarted", args, err)
		}
	}
	// A restarted client gets a working supervisor again.
	if err := c.Start(bg); err != nil {
		t.Fatal(err)
	}
	if err := c.Supervise(bg, "b"); err != nil {
		t.Fatalf("after restart: %v", err)
	}
}

// dropQueueTable creates a queue with its own table and drops that table, so every sweep of the
// queue fails with undefined_table.
func dropQueueTable(t *testing.T, c *Client, name string) {
	t.Helper()
	mustCreate(t, c, name, QueueOptions{Partition: true})
	execSQL(t, c, `DROP TABLE `+c.Schema()+`.`+mustGet(t, c, name).Table)
}

func wantUndefinedTable(t *testing.T, err error) {
	t.Helper()
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "42P01" {
		t.Fatalf("%v: want the undefined_table cause in the chain", err)
	}
}

// Errors of the background pass reach OnError as *OpError; errors of a manual pass are returned,
// each an *OpError wrapping its cause.
func TestSuperviseErrors(t *testing.T) {
	t.Parallel()
	t.Run("background", func(t *testing.T) {
		t.Parallel()
		e := newWorkEnv(t, backgroundSupervise)
		dropQueueTable(t, e.c, "p")
		var op *OpError
		waitFor(t, eventually, "an OpError from the supervisor", func() bool {
			for _, err := range e.rec.workErrs() {
				if errors.As(err, &op) && op.Op == "supervise: expire by timeout" {
					return true
				}
			}
			return false
		})
		if op.Queue != "p" || op.Transient || IsTransient(op) {
			t.Fatalf("OpError %+v: want queue p, not transient", op)
		}
		wantUndefinedTable(t, op)
	})
	t.Run("manual", func(t *testing.T) {
		t.Parallel()
		e := newWorkEnv(t, nil)
		dropQueueTable(t, e.c, "p")
		mustCreate(t, e.c, "fine", QueueOptions{})
		err := e.c.Supervise(bg)
		if err == nil {
			t.Fatal("pass over a dropped table succeeded")
		}
		var op *OpError
		if !errors.As(err, &op) || !strings.HasPrefix(op.Op, "supervise: ") || op.Queue != "p" {
			t.Fatalf("%v: want an *OpError for queue p", err)
		}
		wantUndefinedTable(t, err)
		joined, ok := err.(interface{ Unwrap() []error })
		if !ok {
			t.Fatalf("%T: want the failed parts joined", err)
		}
		var ops []string
		for _, part := range joined.Unwrap() {
			if !errors.As(part, &op) {
				t.Fatalf("part %v is not an *OpError", part)
			}
			ops = append(ops, op.Op)
		}
		for _, want := range []string{"supervise: expire by timeout", "supervise: expire by heartbeat", "supervise: retention"} {
			if !strings.Contains(strings.Join(ops, "|"), want) {
				t.Fatalf("failed parts %v, want %q among them", ops, want)
			}
		}
		if errs := e.rec.workErrs(); len(errs) != 0 {
			t.Fatalf("a manual pass's errors went to OnError: %v", errs)
		}
		// The failure of one queue did not stop the pass: the other queue was claimed and swept.
		if n := queryInt(t, e.c, `SELECT count(*) FROM `+e.c.Schema()+`.queue WHERE name = 'fine' AND monitor_claim_on IS NOT NULL AND maintain_on IS NOT NULL`); n != 1 {
			t.Fatal("queue fine was not supervised")
		}
	})
}

// A statement slower than SlowQueryWarning reaches OnWarning as WarningSlowQuery.
func TestSuperviseSlowQueryWarning(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, func(cfg *Config) { cfg.SlowQueryWarning = time.Second })
	mustCreate(t, e.c, "q", QueueOptions{})
	release := make(chan struct{})
	ended := holdAdvisoryLock(t, e.c, plans.LockFailJobsByTimeout(mustGet(t, e.c, "q").Table), release)
	time.AfterFunc(1200*time.Millisecond, func() { close(release) })
	if err := e.c.Supervise(bg, "q"); err != nil {
		t.Fatal(err)
	}
	<-ended
	ws := e.rec.warningsOf(WarningSlowQuery)
	if len(ws) != 1 {
		t.Fatalf("%d slow query warnings, want 1: %+v", len(ws), e.rec.warnings)
	}
	if elapsed, _ := ws[0].Data["elapsed"].(float64); elapsed < 1 || ws[0].Message == "" || ws[0].Data["sql"] == "" {
		t.Fatalf("warning %+v", ws[0])
	}
}

// supervisorGoroutines lists the goroutines running supervisor or claim timer code.
func supervisorGoroutines() []string {
	buf := make([]byte, 1<<20)
	buf = buf[:goruntime.Stack(buf, true)]
	var out []string
	for _, g := range strings.Split(string(buf), "\n\n") {
		for _, marker := range []string{"supervisor.(*Supervisor)", "claimtimer.(*Timer)", "abay.(*superviseComponent)", "abay.(*Client).Supervise"} {
			if strings.Contains(g, marker) {
				out = append(out, g)
				break
			}
		}
	}
	return out
}

// Stop returns promptly while a pass is blocked in a statement, the manual pass returns
// ErrNotStarted, and no supervisor goroutine is left. Not parallel, so no other test's supervisor
// is running.
func TestSuperviseStopDuringPass(t *testing.T) {
	rec := &recorder{}
	cfg := testConfig(t)
	backgroundSupervise(&cfg)
	cfg.OnError = rec.onError
	c := startClient(t, cfg)
	mustCreate(t, c, "q", QueueOptions{})

	// The pass blocks on the timeout sweep's advisory lock, held elsewhere.
	release := make(chan struct{})
	ended := holdAdvisoryLock(t, c, plans.LockFailJobsByTimeout(mustGet(t, c, "q").Table), release)
	defer func() {
		close(release)
		<-ended
	}()
	passErr := make(chan error, 1)
	go func() { passErr <- c.Supervise(bg) }()
	waitFor(t, eventually, "a pass waiting on the lock", func() bool {
		return queryInt(t, c, `SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND wait_event = 'advisory' AND datname = current_database()`) > 0
	})

	if len(supervisorGoroutines()) == 0 {
		t.Fatal("no supervisor goroutine found while a pass runs; the leak check would prove nothing")
	}

	// The lock is released only after the test, so a Stop that waited for the pass would return
	// only when ctx ends, with its error.
	ctx, cancel := context.WithTimeout(bg, eventually)
	defer cancel()
	start := time.Now()
	if err := c.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	t.Logf("Stop returned after %s with a pass blocked", time.Since(start))
	select {
	case err := <-passErr:
		if !errors.Is(err, ErrNotStarted) {
			t.Fatalf("manual pass ended by Stop: %v, want ErrNotStarted", err)
		}
	case <-time.After(eventually):
		t.Fatal("manual pass still running after Stop")
	}
	deadline := time.Now().Add(eventually)
	for left := supervisorGoroutines(); len(left) != 0; left = supervisorGoroutines() {
		if time.Now().After(deadline) {
			t.Fatalf("%d goroutines left after Stop:\n%s", len(left), strings.Join(left, "\n\n"))
		}
		time.Sleep(10 * time.Millisecond)
	}
	if errs := rec.workErrs(); len(errs) != 0 {
		t.Fatalf("OnError after a stop: %v", errs)
	}
}

// Two clients on one schema, both supervising: every expired job is failed exactly once.
func TestSuperviseTwoClients(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	backgroundSupervise(&cfg)
	recs := []*recorder{{}, {}}
	clients := make([]*Client, 2)
	for i := range clients {
		cfg := cfg
		cfg.OnError = recs[i].onError
		clients[i] = startClient(t, cfg)
	}
	c := clients[0]
	mustCreate(t, c, "dlq", QueueOptions{})
	mustCreate(t, c, "q", QueueOptions{ExpireIn: time.Minute, RetryLimit: Ptr(0), DeadLetter: "dlq"})
	const n = 40
	if _, err := c.Insert(bg, "q", make([]JobInsert, n), InsertOptions{}); err != nil {
		t.Fatal(err)
	}
	if got := mustFetch(t, c, "q", FetchOptions{BatchSize: n}); len(got) != n {
		t.Fatalf("fetched %d jobs, want %d", len(got), n)
	}
	backdateStart(t, c, "q")
	waitFor(t, eventually, "every job failed", func() bool {
		return queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.job WHERE name = 'q' AND state = 'failed'`) == n
	})
	// Each failure copies the job into the dead letter queue once.
	time.Sleep(1500 * time.Millisecond) // both supervisors pass at least once more
	if got := queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.job WHERE name = 'dlq'`); got != n {
		t.Fatalf("%d dead letter jobs, want %d", got, n)
	}
	if got := queryInt(t, c, `SELECT count(DISTINCT source_id) FROM `+c.Schema()+`.job WHERE name = 'dlq'`); got != n {
		t.Fatalf("%d distinct dead letter sources, want %d", got, n)
	}
	for i, r := range recs {
		if errs := r.workErrs(); len(errs) != 0 {
			t.Fatalf("client %d OnError: %v", i, errs)
		}
	}
}
