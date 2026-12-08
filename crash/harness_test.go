package crash

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dagimg-dot/abay"
)

// eventually is how long a test waits for an outcome that must come (the repository's rule for timing
// tests). A wait returns as soon as the outcome is seen.
const eventually = 30 * time.Second

// Client settings shortened so a run stays short. Every time bound a test checks is derived from
// these.
const (
	expireIn       = 3 * time.Second // ExpireIn of the queues whose jobs must be taken over
	monitorEvery   = time.Second     // SuperviseInterval and MonitorInterval
	cronEvery      = 2 * time.Second // CronMonitorInterval: the scheduler's claim and lease
	instanceBeat   = time.Second     // InstanceHeartbeat
	leaseTTL       = 2 * time.Second // the Leaders' LeaseTTL
	stopTimeout    = 3 * time.Second // StopTimeout
	pollEvery      = 200 * time.Millisecond
	leaderInterval = 100 * time.Millisecond
)

// stopBound is how long Stop may take with context.Background(): the README promises StopTimeout
// plus StopHandlerWait plus a few seconds for statements in flight. The few seconds are the bounds
// of the steps that run one after another: a Leader's release (LeaseTTL), 5s each for the workers'
// flush, the supervisor's hand-back, the registry's stop mark and the warning writes, and
// pgxPoolClose for the pool.
const stopBound = leaseTTL + stopTimeout + abay.StopHandlerWait + 4*5*time.Second + pgxPoolClose

// pgxPoolClose is how long pgxpool's Close can wait for a connection to a server that does not
// answer: pgx v5 sends it a cancel request and drains it in the background with a 15s deadline, and
// Close waits for that.
const pgxPoolClose = 15 * time.Second

// frozenStopBound is stopBound while the server does not answer at all. pgxpool's Acquire pings a
// connection that sat idle for a second, and the ping does not end when the Acquire's context is
// cancelled: it runs to that context's deadline, at most abay's one-minute bound on a worker
// statement, or a minute when there is none. The connection stays checked out meanwhile and Close
// waits for it, then for pgxPoolClose.
const frozenStopBound = stopBound + pgxAbandonedPing

// pgxAbandonedPing is how long pgxpool lets a ping of an abandoned Acquire run.
const pgxAbandonedPing = time.Minute

// env is one scenario's world: a server, the schema, the clients and what they did.
type env struct {
	t      *testing.T
	p      *pg
	schema string
	// pool is the test's own pool, for setup and for reading the tables; it never waits for the
	// commit trap.
	pool *pgxpool.Pool

	runs  *ledger
	ticks *tickLog
	log   *eventLog

	mu      sync.Mutex
	clients map[string]*abay.Client
	stopped map[string]bool

	// bg runs the test's own load goroutines until stopLoad.
	bgCtx    context.Context
	stopLoad context.CancelFunc
	bg       sync.WaitGroup
	finished bool
}

func newEnv(t *testing.T, p *pg) *env {
	t.Helper()
	pool, err := pgxpool.New(context.Background(), p.url("synchronous_commit=local", "connect_timeout=5", "application_name=crash-test", "pool_max_conns=8"))
	if err != nil {
		t.Fatal(err)
	}
	e := &env{
		t: t, p: p, schema: "abay", pool: pool,
		runs: newLedger(), ticks: &tickLog{}, log: &eventLog{},
		clients: map[string]*abay.Client{}, stopped: map[string]bool{},
	}
	e.bgCtx, e.stopLoad = context.WithCancel(context.Background())
	t.Cleanup(func() {
		if !e.finished {
			e.stopLoad()
			e.bg.Wait()
			for _, name := range e.clientNames() {
				ctx, cancel := context.WithTimeout(context.Background(), stopBound)
				_ = e.client(name).Stop(ctx)
				cancel()
			}
			e.pool.Close()
		}
	})
	return e
}

// app is the application_name of a client's connections, which the killer matches on.
func app(name string) string { return "crash-" + name }

// config is a client named name with the short settings. mod changes it.
func (e *env) config(name string, mod func(*abay.Config)) abay.Config {
	cfg := abay.Config{
		ConnString:          e.p.url("application_name="+app(name), "synchronous_commit=local", "pool_max_conns=12"),
		Schema:              e.schema,
		InstanceName:        name,
		SuperviseInterval:   monitorEvery,
		MonitorInterval:     monitorEvery,
		CronMonitorInterval: cronEvery,
		InstanceHeartbeat:   instanceBeat,
		StopTimeout:         stopTimeout,
		StartAttempts:       10,
		OnError:             func(err error) { e.log.err(name, err) },
		OnWarning:           func(w abay.Warning) { e.log.warn(name, w) },
	}
	if mod != nil {
		mod(&cfg)
	}
	return cfg
}

// start creates and starts a client.
func (e *env) start(name string, cfg abay.Config) *abay.Client {
	e.t.Helper()
	c, err := abay.New(cfg)
	if err != nil {
		e.t.Fatalf("New %s: %v", name, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*eventually)
	defer cancel()
	if err := c.Start(ctx); err != nil {
		e.t.Fatalf("Start %s: %v", name, err)
	}
	e.mu.Lock()
	e.clients[name] = c
	e.mu.Unlock()
	return c
}

func (e *env) client(name string) *abay.Client {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.clients[name]
}

func (e *env) clientNames() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	var out []string
	for n := range e.clients {
		if !e.stopped[n] {
			out = append(out, n)
		}
	}
	sort.Strings(out)
	return out
}

// stopClient stops one client with context.Background() and checks Stop returns nil within
// stopBound.
func (e *env) stopClient(name string) time.Duration {
	e.t.Helper()
	c := e.client(name)
	done := make(chan error, 1)
	start := time.Now()
	go func() { done <- c.Stop(context.Background()) }()
	select {
	case err := <-done:
		if err != nil {
			e.t.Errorf("Stop %s: %v", name, err)
		}
	case <-time.After(stopBound):
		e.t.Errorf("Stop %s with context.Background() still running after %s", name, stopBound)
		if err := <-done; err != nil {
			e.t.Errorf("Stop %s: %v", name, err)
		}
	}
	e.mu.Lock()
	e.stopped[name] = true
	e.mu.Unlock()
	return time.Since(start)
}

// load runs fn in a goroutine until stopLoad.
func (e *env) load(fn func(ctx context.Context)) {
	e.bg.Add(1)
	go func() {
		defer e.bg.Done()
		fn(e.bgCtx)
	}()
}

// finish stops the load, then every client, closes the test's pool and checks that no goroutine
// of abay or pgx is left.
func (e *env) finish() {
	e.t.Helper()
	e.stopLoad()
	e.bg.Wait()
	var times []string
	for _, name := range e.clientNames() {
		d := e.stopClient(name)
		times = append(times, fmt.Sprintf("%s %s", name, d.Round(time.Millisecond)))
	}
	e.pool.Close()
	e.finished = true
	e.t.Logf("Stop took: %s", strings.Join(times, ", "))
	checkLeaks(e.t)
}

// waitFor polls cond every 20ms until it holds and returns how long that took. It fails the test
// after timeout.
func (e *env) waitFor(what string, timeout time.Duration, cond func() bool) time.Duration {
	e.t.Helper()
	start := time.Now()
	for !cond() {
		if time.Since(start) > timeout {
			e.t.Fatalf("%s: not within %s", what, timeout)
		}
		time.Sleep(20 * time.Millisecond)
	}
	return time.Since(start)
}

// retry runs fn until it succeeds or eventually passes, and returns its last error. The test's
// pool holds connections a crash has killed; a read on one fails once and the next gets a fresh one.
func (e *env) retry(fn func(ctx context.Context) error) error {
	deadline := time.Now().Add(eventually)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := fn(ctx)
		cancel()
		if err == nil || time.Now().After(deadline) {
			return err
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// queryInt runs a query that returns one integer; -1 when it fails (the server may be down).
func (e *env) queryInt(sql string, args ...any) int {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var n int
	if err := e.pool.QueryRow(ctx, sql, args...).Scan(&n); err != nil {
		// A lost connection is expected while the server is away; a mistake in the query is not.
		var pe *pgconn.PgError
		if errors.As(err, &pe) && strings.HasPrefix(pe.Code, "42") {
			e.t.Errorf("query %q: %v", sql, err)
		}
		return -1
	}
	return n
}

// mustInt runs a query that returns one integer, retrying while the server is away.
func (e *env) mustInt(sql string, args ...any) int {
	e.t.Helper()
	var n int
	if err := e.retry(func(ctx context.Context) error { return e.pool.QueryRow(ctx, sql, args...).Scan(&n) }); err != nil {
		e.t.Fatalf("%s: %v", sql, err)
	}
	return n
}

// mustExec runs a statement on the test's pool.
func (e *env) mustExec(sql string, args ...any) {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), eventually)
	defer cancel()
	if _, err := e.pool.Exec(ctx, sql, args...); err != nil {
		e.t.Fatalf("%s: %v", sql, err)
	}
}

// dbNow is the database's clock.
func (e *env) dbNow() time.Time {
	e.t.Helper()
	var now time.Time
	if err := e.retry(func(ctx context.Context) error { return e.pool.QueryRow(ctx, "SELECT now()").Scan(&now) }); err != nil {
		e.t.Fatalf("now: %v", err)
	}
	return now
}

// createQueue creates a queue on client c.
func (e *env) createQueue(c *abay.Client, name string, o abay.QueueOptions) {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), eventually)
	defer cancel()
	if err := c.CreateQueue(ctx, name, o); err != nil {
		e.t.Fatalf("CreateQueue %s: %v", name, err)
	}
}

// work starts a batch handler on client c.
func (e *env) work(c *abay.Client, queue string, h abay.WorkHandler, o abay.WorkOptions) {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), eventually)
	defer cancel()
	if _, err := c.Work(ctx, queue, h, o); err != nil {
		e.t.Fatalf("Work %s: %v", queue, err)
	}
}

// counts reads how many jobs of each queue are in each state, and the sum of their retry counts.
type stateCount struct {
	n, retries int
}

func (e *env) counts() map[string]map[abay.JobState]stateCount {
	e.t.Helper()
	var out map[string]map[abay.JobState]stateCount
	err := e.retry(func(ctx context.Context) error {
		out = map[string]map[abay.JobState]stateCount{}
		rows, err := e.pool.Query(ctx, `SELECT name, state::text, count(*)::int, COALESCE(sum(retry_count), 0)::int
			FROM `+e.schema+`.job GROUP BY 1, 2`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var q, s string
			var c stateCount
			if err := rows.Scan(&q, &s, &c.n, &c.retries); err != nil {
				return err
			}
			if out[q] == nil {
				out[q] = map[abay.JobState]stateCount{}
			}
			out[q][abay.JobState(s)] = c
		}
		return rows.Err()
	})
	if err != nil {
		e.t.Fatalf("counts: %v", err)
	}
	return out
}

// unfinished is how many jobs of queues are created, retry or active; -1 when the read failed.
func (e *env) unfinished(queues ...string) int {
	return e.queryInt(`SELECT count(*)::int FROM `+e.schema+`.job WHERE name = ANY($1) AND state < 'completed'`, queues)
}

// describeUnfinished lists the unfinished jobs of queues with their rows and every run the ledger
// holds for them, times relative to ref, for a failure message.
func (e *env) describeUnfinished(ref time.Time, queues ...string) string {
	var b strings.Builder
	err := e.retry(func(ctx context.Context) error {
		b.Reset()
		rows, err := e.pool.Query(ctx, `SELECT name, id::text, state::text, retry_count, started_on, start_after, `+e.schema+`.job_now()
      FROM `+e.schema+`.job WHERE name = ANY($1) AND state < 'completed' ORDER BY name, id LIMIT 20`, queues)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var name, id, state string
			var retry int
			var started *time.Time
			var after, now time.Time
			if err := rows.Scan(&name, &id, &state, &retry, &started, &after, &now); err != nil {
				return err
			}
			since := "never"
			if started != nil {
				since = now.Sub(*started).Round(time.Millisecond).String() + " ago"
			}
			fmt.Fprintf(&b, "%s %s: %s, retry %d, started %s, start after in %s\n", name, id, state, retry, since, after.Sub(now).Round(time.Millisecond))
			for _, r := range e.runs.of(id) {
				end := "running"
				if !r.end.IsZero() {
					end = fmt.Sprintf("ended %+.3fs err %v cause %v", r.end.Sub(ref).Seconds(), r.err, r.cause)
				}
				fmt.Fprintf(&b, "    run on %s retry %d started %+.3fs, %s\n", r.client, r.retry, r.start.Sub(ref).Seconds(), end)
			}
		}
		return rows.Err()
	})
	if err != nil {
		return err.Error()
	}
	return b.String()
}

// ledger records every handler run, by job id.
type ledger struct {
	mu   sync.Mutex
	runs map[string][]*run
}

// run is one handler call for one job.
type run struct {
	queue, id, client string
	retry             int
	start, end        time.Time
	// deadline is the handler context's deadline, when the test recorded it.
	deadline time.Time
	// err is what the handler returned for the job, cause the context's cause when it ended early.
	err, cause error
}

func (l *ledger) setDeadline(r *run, d time.Time) {
	l.mu.Lock()
	r.deadline = d
	l.mu.Unlock()
}

func newLedger() *ledger { return &ledger{runs: map[string][]*run{}} }

func (l *ledger) begin(client string, j *abay.Job) *run {
	r := &run{queue: j.Name, id: j.ID, client: client, retry: j.RetryCount, start: time.Now()}
	l.mu.Lock()
	l.runs[j.ID] = append(l.runs[j.ID], r)
	l.mu.Unlock()
	return r
}

func (l *ledger) end(r *run, ctx context.Context, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	r.end, r.err = time.Now(), err
	if ctx.Err() != nil {
		r.cause = context.Cause(ctx)
	}
}

// of returns the runs of a job, in start order.
func (l *ledger) of(id string) []run {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]run, len(l.runs[id]))
	for i, r := range l.runs[id] {
		out[i] = *r
	}
	return out
}

// all returns every job's runs.
func (l *ledger) all() map[string][]run {
	l.mu.Lock()
	ids := slices.Collect(maps.Keys(l.runs))
	l.mu.Unlock()
	out := map[string][]run{}
	for _, id := range ids {
		out[id] = l.of(id)
	}
	return out
}

// started reports whether a run of the job started after t.
func (l *ledger) startedAfter(id string, t time.Time) bool {
	for _, r := range l.of(id) {
		if r.start.After(t) {
			return true
		}
	}
	return false
}

// tickLog records the Leaders' runs.
type tickLog struct {
	mu    sync.Mutex
	ticks []tick
}

type tick struct {
	client     string
	start, end time.Time
}

func (l *tickLog) fn(client string) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		l.mu.Lock()
		i := len(l.ticks)
		l.ticks = append(l.ticks, tick{client: client, start: time.Now()})
		l.mu.Unlock()
		// A short piece of work that honours its context.
		select {
		case <-time.After(20 * time.Millisecond):
		case <-ctx.Done():
		}
		l.mu.Lock()
		l.ticks[i].end = time.Now()
		l.mu.Unlock()
		return nil
	}
}

// after returns the first tick that started after t, and whether there is one.
func (l *tickLog) after(t time.Time) (tick, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, tk := range l.ticks {
		if tk.start.After(t) {
			return tk, true
		}
	}
	return tick{}, false
}

// overlaps returns how many ticks of different clients ran at the same time, and the longest
// such overlap.
func (l *tickLog) overlaps() (int, time.Duration) {
	l.mu.Lock()
	ticks := slices.Clone(l.ticks)
	l.mu.Unlock()
	n, longest := 0, time.Duration(0)
	for i := range ticks {
		for j := i + 1; j < len(ticks); j++ {
			a, b := ticks[i], ticks[j]
			if a.client == b.client || a.end.IsZero() || b.end.IsZero() {
				continue
			}
			lo, hi := max(a.start.UnixNano(), b.start.UnixNano()), min(a.end.UnixNano(), b.end.UnixNano())
			if hi > lo {
				n++
				longest = max(longest, time.Duration(hi-lo))
			}
		}
	}
	return n, longest
}

func (l *tickLog) count() map[string]int {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := map[string]int{}
	for _, tk := range l.ticks {
		out[tk.client]++
	}
	return out
}

// eventLog collects what the clients reported through OnError and OnWarning.
type eventLog struct {
	mu       sync.Mutex
	errors   []loggedError
	warnings map[string]int
}

type loggedError struct {
	client, op string
	transient  bool
	msg        string
	at         time.Time
}

func (l *eventLog) err(client string, err error) {
	le := loggedError{client: client, msg: err.Error(), at: time.Now()}
	var op *abay.OpError
	if errors.As(err, &op) {
		le.op, le.transient = op.Op, op.Transient
	}
	l.mu.Lock()
	l.errors = append(l.errors, le)
	l.mu.Unlock()
}

func (l *eventLog) warn(client string, w abay.Warning) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.warnings == nil {
		l.warnings = map[string]int{}
	}
	l.warnings[w.Type]++
}

// summary counts the errors by op and whether they were transient, and the warnings by type, and
// returns the errors that report a recovered panic.
func (l *eventLog) summary() (string, []loggedError) {
	l.mu.Lock()
	defer l.mu.Unlock()
	byOp := map[string]int{}
	var panics []loggedError
	for _, e := range l.errors {
		kind := "other"
		if e.transient {
			kind = "transient"
		}
		byOp[e.op+" ("+kind+")"]++
		if strings.Contains(e.msg, "panic") {
			panics = append(panics, e)
		}
	}
	var b strings.Builder
	fmt.Fprintf(&b, "OnError %d:", len(l.errors))
	for _, k := range slices.Sorted(maps.Keys(byOp)) {
		fmt.Fprintf(&b, " %s=%d", k, byOp[k])
	}
	fmt.Fprintf(&b, "; OnWarning:")
	for _, k := range slices.Sorted(maps.Keys(l.warnings)) {
		fmt.Fprintf(&b, " %s=%d", k, l.warnings[k])
	}
	return b.String(), panics
}

// report logs the event summary and fails on a recovered panic.
func (e *env) reportEvents() {
	e.t.Helper()
	s, panics := e.log.summary()
	e.t.Log(s)
	for _, p := range panics {
		e.t.Errorf("%s reported a recovered panic through OnError (%s): %s", p.client, p.op, p.msg)
	}
}

// checkLeaks waits until no goroutine runs abay's or pgx's code, and fails with their stacks if
// some are still there after eventually. It runs after every client and pool is closed.
func checkLeaks(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(eventually)
	for {
		left := libraryGoroutines()
		if len(left) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Errorf("%d goroutines of abay or pgx still running after every client stopped:\n\n%s", len(left), strings.Join(left, "\n\n"))
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func libraryGoroutines() []string {
	buf := make([]byte, 1<<22)
	n := runtime.Stack(buf, true)
	var out []string
	for _, g := range strings.Split(string(buf[:n]), "\n\n") {
		if strings.Contains(g, "github.com/dagimg-dot/abay.") || strings.Contains(g, "github.com/dagimg-dot/abay/internal/") ||
			strings.Contains(g, "github.com/jackc/") {
			out = append(out, g)
		}
	}
	return out
}

// stopSteps samples, every 100ms until done is closed, which step a Client.Stop in this process is
// in: the function Client.shutdown called, read from the goroutine stacks. Only one Stop may run
// meanwhile. The returned function waits for done and lists each step with how long it lasted.
func stopSteps(done <-chan struct{}) func() string {
	type step struct {
		name  string
		start time.Time
	}
	var steps []step
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		tick := time.NewTicker(100 * time.Millisecond)
		defer tick.Stop()
		buf := make([]byte, 1<<22)
		for {
			n := runtime.Stack(buf, true)
			for _, g := range strings.Split(string(buf[:n]), "\n\n") {
				lines := strings.Split(g, "\n")
				for i, l := range lines {
					if !strings.HasPrefix(l, "github.com/dagimg-dot/abay.(*Client).shutdown(") || i < 2 {
						continue
					}
					name := lines[i-2]
					if j := strings.LastIndex(name, "("); j > 0 {
						name = name[:j]
					}
					name = strings.TrimPrefix(name, "github.com/dagimg-dot/abay.")
					if len(steps) == 0 || steps[len(steps)-1].name != name {
						steps = append(steps, step{name, time.Now()})
					}
				}
			}
			select {
			case <-done:
				steps = append(steps, step{"returned", time.Now()})
				return
			case <-tick.C:
			}
		}
	}()
	return func() string {
		<-finished
		var b strings.Builder
		for i := 0; i+1 < len(steps); i++ {
			fmt.Fprintf(&b, "%s %s; ", steps[i].name, steps[i+1].start.Sub(steps[i].start).Round(100*time.Millisecond))
		}
		return b.String()
	}
}

// maxDuration is the largest of ds.
func maxDuration(ds []time.Duration) time.Duration {
	var m time.Duration
	for _, d := range ds {
		m = max(m, d)
	}
	return m
}
