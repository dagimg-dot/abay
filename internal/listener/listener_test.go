package listener

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dagimg-dot/abay/internal/schema"
	"github.com/dagimg-dot/abay/internal/testdb"
)

// Tests in this package do not call t.Parallel: each one checks that its listener's goroutines
// are gone after Stop by counting goroutines, which other running listeners would disturb.

// waitFor bounds a wait for a callback or a Stop that must come. A passing test returns as soon as
// it comes; the bound is long so that a slow, shared runner does not fail a test that is only
// slow.
const waitFor = 30 * time.Second

// recorder collects callback invocations on channels so tests can wait on them.
type recorder struct {
	notify    chan string
	reconnect chan struct{}
	warning   chan warning
	stopped   atomic.Bool  // set after Stop returns
	late      atomic.Int32 // callbacks that fired after stopped was set
}

type warning struct {
	err error
	msg string
}

func newRecorder() *recorder {
	return &recorder{
		notify:    make(chan string, 256),
		reconnect: make(chan struct{}, 256),
		warning:   make(chan warning, 256),
	}
}

func (r *recorder) config(connConfig *pgx.ConnConfig, schemaName string) Config {
	return Config{
		ConnConfig:        connConfig,
		Schema:            schemaName,
		HeartbeatInterval: 100 * time.Millisecond,
		// The default timeout: a heartbeat that a busy runner slows must not drop the connection
		// in tests that expect no warning. TestHeartbeatTimeout sets its own.
		HeartbeatTimeout: DefaultHeartbeatTimeout,
		OnNotify: func(q string) {
			r.checkLate()
			offer(r.notify, q)
		},
		OnReconnect: func() {
			r.checkLate()
			offer(r.reconnect, struct{}{})
		},
		OnWarning: func(err error, msg string) {
			r.checkLate()
			offer(r.warning, warning{err, msg})
		},
	}
}

// offer sends without blocking, as callbacks must not block the listener.
func offer[T any](ch chan<- T, v T) {
	select {
	case ch <- v:
	default:
	}
}

func (r *recorder) checkLate() {
	if r.stopped.Load() {
		r.late.Add(1)
	}
}

func recv[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(waitFor):
		t.Fatalf("timed out waiting for %s", what)
		panic("unreachable")
	}
}

func expectNone[T any](t *testing.T, ch <-chan T, d time.Duration, what string) {
	t.Helper()
	select {
	case v := <-ch:
		t.Fatalf("unexpected %s: %v", what, v)
	case <-time.After(d):
	}
}

// fastListener builds a listener with test timings: short heartbeat and a 20ms backoff.
func fastListener(t *testing.T, cfg Config) *Listener {
	t.Helper()
	l, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	l.backoff = func(int) time.Duration { return 20 * time.Millisecond }
	l.setupTimeout = 5 * time.Second
	return l
}

// startChecked starts l and registers a cleanup that stops it and fails the test if goroutines
// outlive Stop. Register it after the pool so the check runs while the pool is still open.
func startChecked(t *testing.T, ls ...*Listener) {
	t.Helper()
	baseline := runtime.NumGoroutine()
	for _, l := range ls {
		if err := l.Start(context.Background()); err != nil {
			t.Fatalf("Start: %v", err)
		}
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), waitFor)
		defer cancel()
		for _, l := range ls {
			if err := l.Stop(ctx); err != nil {
				t.Errorf("Stop: %v", err)
			}
		}
		checkNoLeak(t, baseline)
	})
}

// checkNoLeak waits for the goroutine count to fall back to baseline and for no listener goroutine
// to remain, then dumps the stacks if either does not happen.
func checkNoLeak(t *testing.T, baseline int) {
	t.Helper()
	deadline := time.Now().Add(waitFor)
	for {
		buf := make([]byte, 1<<20)
		stacks := string(buf[:runtime.Stack(buf, true)])
		running := strings.Contains(stacks, "internal/listener.(*Listener).run")
		if !running && runtime.NumGoroutine() <= baseline {
			return
		}
		if time.Now().After(deadline) {
			t.Errorf("goroutines leaked: %d now, %d before Start, listener running=%v\n%s",
				runtime.NumGoroutine(), baseline, running, stacks)
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func notify(t *testing.T, pool *pgxpool.Pool, schemaName, payload string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	if _, err := pool.Exec(ctx, "SELECT pg_notify("+schema.NotifyChannelSQL(schemaName)+", $1)", payload); err != nil {
		t.Fatalf("pg_notify: %v", err)
	}
}

func setup(t *testing.T) (*pgxpool.Pool, *pgx.ConnConfig) {
	t.Helper()
	pool := testdb.Pool(t, 4)
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	// Warm the pool so its connection goroutines exist before any goroutine baseline is taken.
	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("ping: %v", err)
	}
	// The listener connects to ABAY_TEST_LISTEN_URL when it is set: the database itself, while the
	// pool goes through a pooler that cannot hold LISTEN.
	if u := testdb.ListenURL(); u != "" {
		cc, err := pgx.ParseConfig(u)
		if err != nil {
			t.Fatalf("parse %s: %v", testdb.EnvListenURL, err)
		}
		return pool, cc
	}
	return pool, pool.Config().ConnConfig
}

func TestRetryDelay(t *testing.T) {
	want := []time.Duration{1, 2, 4, 8, 16, 30, 30, 30}
	for retry, w := range want {
		if got := RetryDelay(retry); got != w*time.Second {
			t.Errorf("RetryDelay(%d) = %s, want %s", retry, got, w*time.Second)
		}
	}
	if got := RetryDelay(1000); got != 30*time.Second {
		t.Errorf("RetryDelay(1000) = %s, want 30s", got)
	}
}

func TestNewValidates(t *testing.T) {
	cc, err := pgx.ParseConfig(testdb.URL())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := New(Config{Schema: "pgboss"}); err == nil {
		t.Error("missing ConnConfig: want error")
	}
	if _, err := New(Config{ConnConfig: cc, Schema: "bad-name"}); !errors.Is(err, schema.ErrInvalidName) {
		t.Errorf("invalid schema: want ErrInvalidName, got %v", err)
	}
	if _, err := New(Config{ConnConfig: cc, Schema: "pgboss", HeartbeatInterval: -1}); err == nil {
		t.Error("negative interval: want error")
	}
	l, err := New(Config{ConnConfig: cc, Schema: "pgboss"})
	if err != nil {
		t.Fatal(err)
	}
	if l.interval != DefaultHeartbeatInterval || l.timeout != DefaultHeartbeatTimeout {
		t.Errorf("defaults: interval %s timeout %s", l.interval, l.timeout)
	}
	if l.connConfig == cc {
		t.Error("New must copy ConnConfig")
	}
}

// The channel resolved from SQL is the channel formula applied to the normalized schema name.
func TestChannelName(t *testing.T) {
	pool, cc := setup(t)
	ctx := context.Background()
	// Configured schema string, and the text that is hashed for it.
	cases := map[string]string{
		"pgboss":        "pgboss",
		`"pgboss"`:      "pgboss",
		"PgBoss":        "pgboss",
		`"My-Schema"`:   `"My-Schema"`,
		"abay_t_abc123": "abay_t_abc123",
	}
	for configured, hashed := range cases {
		var fromHelper, fromFormula string
		if err := pool.QueryRow(ctx, "SELECT "+schema.NotifyChannelSQL(configured)).Scan(&fromHelper); err != nil {
			t.Fatal(err)
		}
		if err := pool.QueryRow(ctx, `SELECT 'abay_' || left(encode(sha224($1::text::bytea), 'hex'), 24)`, hashed).Scan(&fromFormula); err != nil {
			t.Fatal(err)
		}
		if fromHelper != fromFormula || !channelRE.MatchString(fromHelper) {
			t.Errorf("%s: helper %q, formula %q", configured, fromHelper, fromFormula)
		}
	}

	r := newRecorder()
	name := testdb.Schema(t)
	l := fastListener(t, r.config(cc, name))
	startChecked(t, l)
	recv(t, r.reconnect, "first subscribe")
	var want string
	if err := pool.QueryRow(ctx, `SELECT 'abay_' || left(encode(sha224($1::text::bytea), 'hex'), 24)`, name).Scan(&want); err != nil {
		t.Fatal(err)
	}
	if got := l.channelName(); got != want {
		t.Errorf("listener channel %q, want %q", got, want)
	}
}

func TestNotifyDeliversQueueName(t *testing.T) {
	pool, cc := setup(t)
	r := newRecorder()
	name := testdb.Schema(t)
	l := fastListener(t, r.config(cc, name))
	startChecked(t, l)
	recv(t, r.reconnect, "first subscribe")

	notify(t, pool, name, "email.send")
	if q := recv(t, r.notify, "notification"); q != "email.send" {
		t.Errorf("queue %q, want email.send", q)
	}
	// Several heartbeats pass while waiting; the listener must stay subscribed through them.
	time.Sleep(350 * time.Millisecond)
	notify(t, pool, name, "a/b-c_d.e")
	if q := recv(t, r.notify, "notification after heartbeats"); q != "a/b-c_d.e" {
		t.Errorf("queue %q, want a/b-c_d.e", q)
	}
	expectNone(t, r.warning, 50*time.Millisecond, "warning")
	expectNone(t, r.reconnect, 0, "reconnect")
}

func TestInvalidPayloadIgnored(t *testing.T) {
	pool, cc := setup(t)
	r := newRecorder()
	name := testdb.Schema(t)
	l := fastListener(t, r.config(cc, name))
	startChecked(t, l)
	recv(t, r.reconnect, "first subscribe")

	notify(t, pool, name, "")
	notify(t, pool, name, "not a queue!")
	notify(t, pool, name, "x'; DROP TABLE y")
	notify(t, pool, name, "good")
	// Notifications arrive in order, so the invalid ones were seen and dropped before this one.
	if q := recv(t, r.notify, "valid notification"); q != "good" {
		t.Errorf("queue %q, want good", q)
	}
	expectNone(t, r.notify, 100*time.Millisecond, "notification")
	expectNone(t, r.warning, 0, "warning")
}

// The schedule payload reaches OnSchedule and never OnNotify; a payload that only resembles it is
// dropped like any other invalid payload.
func TestSchedulePayload(t *testing.T) {
	pool, cc := setup(t)
	r := newRecorder()
	schedules := make(chan struct{}, 16)
	name := testdb.Schema(t)
	cfg := r.config(cc, name)
	cfg.OnSchedule = func() { offer(schedules, struct{}{}) }
	l := fastListener(t, cfg)
	startChecked(t, l)
	recv(t, r.reconnect, "first subscribe")

	notify(t, pool, name, schema.ScheduleNotifyPayload)
	notify(t, pool, name, "schedules:other")
	notify(t, pool, name, "good")
	recv(t, schedules, "schedule notification")
	if q := recv(t, r.notify, "valid notification"); q != "good" {
		t.Errorf("queue %q, want good", q)
	}
	expectNone(t, r.notify, 100*time.Millisecond, "notification")
	expectNone(t, schedules, 0, "second schedule notification")
}

// A flow payload reaches OnFlow with its queue name and never OnNotify; one whose queue part is not
// a valid queue name is dropped.
func TestFlowPayload(t *testing.T) {
	pool, cc := setup(t)
	r := newRecorder()
	flows := make(chan string, 16)
	name := testdb.Schema(t)
	cfg := r.config(cc, name)
	cfg.OnFlow = func(queue string) { offer(flows, queue) }
	l := fastListener(t, cfg)
	startChecked(t, l)
	recv(t, r.reconnect, "first subscribe")

	notify(t, pool, name, schema.FlowNotifyPrefix+"bad queue")
	notify(t, pool, name, schema.FlowNotifyPrefix+"extract.v2")
	notify(t, pool, name, "good")
	if q := recv(t, flows, "flow notification"); q != "extract.v2" {
		t.Errorf("flow queue %q, want extract.v2", q)
	}
	if q := recv(t, r.notify, "valid notification"); q != "good" {
		t.Errorf("queue %q, want good", q)
	}
	expectNone(t, r.notify, 100*time.Millisecond, "notification")
	expectNone(t, flows, 0, "second flow notification")
}

func TestSchemasAreIsolated(t *testing.T) {
	pool, cc := setup(t)
	ra, rb := newRecorder(), newRecorder()
	sa, sb := testdb.Schema(t), testdb.Schema(t)
	la := fastListener(t, ra.config(cc, sa))
	lb := fastListener(t, rb.config(cc, sb))
	startChecked(t, la, lb)
	recv(t, ra.reconnect, "subscribe a")
	recv(t, rb.reconnect, "subscribe b")

	notify(t, pool, sa, "only_a")
	notify(t, pool, sb, "only_b")
	if q := recv(t, ra.notify, "a"); q != "only_a" {
		t.Errorf("listener a got %q", q)
	}
	if q := recv(t, rb.notify, "b"); q != "only_b" {
		t.Errorf("listener b got %q", q)
	}
	expectNone(t, ra.notify, 100*time.Millisecond, "notification on a")
	expectNone(t, rb.notify, 0, "notification on b")
}

func TestReconnectAfterTerminate(t *testing.T) {
	pool, cc := setup(t)
	r := newRecorder()
	name := testdb.Schema(t)
	l := fastListener(t, r.config(cc, name))
	startChecked(t, l)
	recv(t, r.reconnect, "first subscribe")

	pid := l.backendPID()
	if pid == 0 {
		t.Fatal("no backend pid while subscribed")
	}
	var terminated bool
	if err := pool.QueryRow(context.Background(), "SELECT pg_terminate_backend($1)", int32(pid)).Scan(&terminated); err != nil || !terminated {
		t.Fatalf("pg_terminate_backend(%d) = %v, %v", pid, terminated, err)
	}
	w := recv(t, r.warning, "connection-lost warning")
	if w.msg != MsgConnectionLost || w.err == nil {
		t.Errorf("warning = %q, %v", w.msg, w.err)
	}
	recv(t, r.reconnect, "OnReconnect after terminate")
	if got := l.backendPID(); got == 0 || got == pid {
		t.Errorf("pid after reconnect = %d, old %d", got, pid)
	}

	notify(t, pool, name, "after_reconnect")
	if q := recv(t, r.notify, "notification after reconnect"); q != "after_reconnect" {
		t.Errorf("queue %q", q)
	}
}

// UNLISTEN cannot be issued from another session, so the hook runs it on the listener's own
// connection just before a heartbeat, which must then find the channel missing and reconnect.
func TestReconnectAfterLostRegistration(t *testing.T) {
	pool, cc := setup(t)
	r := newRecorder()
	name := testdb.Schema(t)
	l := fastListener(t, r.config(cc, name))
	var once sync.Once
	l.beforeHeartbeat = func(ctx context.Context, conn *pgx.Conn) error {
		var err error
		once.Do(func() { _, err = conn.Exec(ctx, "UNLISTEN *") })
		return err
	}
	startChecked(t, l)
	recv(t, r.reconnect, "first subscribe")

	w := recv(t, r.warning, "registration-lost warning")
	if !errors.Is(w.err, ErrRegistrationLost) || w.msg != MsgConnectionLost {
		t.Errorf("warning = %q, %v; want ErrRegistrationLost", w.msg, w.err)
	}
	recv(t, r.reconnect, "OnReconnect after lost registration")
	notify(t, pool, name, "back")
	if q := recv(t, r.notify, "notification after re-subscribe"); q != "back" {
		t.Errorf("queue %q", q)
	}
}

// A heartbeat that does not answer within the timeout drops the connection.
func TestHeartbeatTimeout(t *testing.T) {
	pool, cc := setup(t)
	r := newRecorder()
	name := testdb.Schema(t)
	cfg := r.config(cc, name)
	cfg.HeartbeatTimeout = 100 * time.Millisecond
	l := fastListener(t, cfg)
	var once sync.Once
	l.beforeHeartbeat = func(ctx context.Context, conn *pgx.Conn) error {
		var err error
		once.Do(func() { _, err = conn.Exec(ctx, "SELECT pg_sleep(2)") })
		return err
	}
	startChecked(t, l)
	recv(t, r.reconnect, "first subscribe")
	w := recv(t, r.warning, "heartbeat warning")
	if w.msg != MsgConnectionLost || w.err == nil {
		t.Errorf("warning = %q, %v", w.msg, w.err)
	}
	recv(t, r.reconnect, "OnReconnect after heartbeat timeout")
	notify(t, pool, name, "q")
	recv(t, r.notify, "notification after heartbeat timeout")
}

func badPortConfig(t *testing.T, cc *pgx.ConnConfig) *pgx.ConnConfig {
	t.Helper()
	bad := cc.Copy()
	bad.Host = "127.0.0.1"
	bad.Port = 1
	bad.Fallbacks = nil
	return bad
}

func TestFirstConnectFailureWarnsAndRetries(t *testing.T) {
	_, cc := setup(t)
	r := newRecorder()
	l := fastListener(t, r.config(badPortConfig(t, cc), testdb.Schema(t)))
	var attempts atomic.Int32
	l.backoff = func(retry int) time.Duration {
		attempts.Add(1)
		return 10 * time.Millisecond
	}
	baseline := runtime.NumGoroutine()
	if err := l.Start(context.Background()); err != nil {
		t.Fatalf("Start returned %v, want nil when the database is unreachable", err)
	}
	w := recv(t, r.warning, "start-failed warning")
	if w.msg != MsgStartFailed || w.err == nil {
		t.Errorf("warning = %q, %v", w.msg, w.err)
	}
	// Retries continue, and are not reported again.
	deadline := time.Now().Add(waitFor)
	for attempts.Load() < 5 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if attempts.Load() < 5 {
		t.Fatalf("only %d retries", attempts.Load())
	}
	expectNone(t, r.warning, 0, "second warning")
	expectNone(t, r.reconnect, 0, "reconnect")

	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	if err := l.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	// A connect to a closed port fails at once, so Stop has no attempt to wait out; a Stop that
	// waited for the setup timeout of one would take 5s.
	if d := time.Since(start); d > l.setupTimeout/2 {
		t.Errorf("Stop took %s", d)
	}
	checkNoLeak(t, baseline)
}

func TestStopDuringBackoff(t *testing.T) {
	_, cc := setup(t)
	r := newRecorder()
	l := fastListener(t, r.config(badPortConfig(t, cc), testdb.Schema(t)))
	const backoff = time.Minute
	l.backoff = func(int) time.Duration { return backoff } // plenty to stop inside
	baseline := runtime.NumGoroutine()
	if err := l.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	recv(t, r.warning, "start-failed warning")
	start := time.Now()
	if err := l.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Logf("Stop during a %s backoff took %s", backoff, time.Since(start))
	if d := time.Since(start); d > backoff/3 {
		t.Errorf("Stop during backoff took %s, want well under the %s backoff", d, backoff)
	}
	checkNoLeak(t, baseline)
}

func TestNoCallbacksAfterStop(t *testing.T) {
	pool, cc := setup(t)
	r := newRecorder()
	name := testdb.Schema(t)
	l := fastListener(t, r.config(cc, name))
	baseline := runtime.NumGoroutine()
	if err := l.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	recv(t, r.reconnect, "first subscribe")
	// Keep notifications in flight while stopping.
	stopSend := make(chan struct{})
	sent := make(chan struct{})
	go func() {
		defer close(sent)
		for {
			select {
			case <-stopSend:
				return
			default:
			}
			_, _ = pool.Exec(context.Background(), "SELECT pg_notify("+schema.NotifyChannelSQL(name)+", $1)", "busy")
		}
	}()
	time.Sleep(50 * time.Millisecond)
	if err := l.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	r.stopped.Store(true)
	time.Sleep(200 * time.Millisecond)
	close(stopSend)
	<-sent
	if n := r.late.Load(); n != 0 {
		t.Errorf("%d callbacks fired after Stop returned", n)
	}
	if l.backendPID() != 0 {
		t.Error("backend pid still set after Stop")
	}
	checkNoLeak(t, baseline)
}

func TestRestartAndConcurrentStartStop(t *testing.T) {
	pool, cc := setup(t)
	r := newRecorder()
	name := testdb.Schema(t)
	l := fastListener(t, r.config(cc, name))
	baseline := runtime.NumGoroutine()
	ctx := context.Background()

	for round := range 3 {
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() {
				if err := l.Start(ctx); err != nil {
					t.Errorf("Start: %v", err)
				}
			})
		}
		wg.Wait()
		recv(t, r.reconnect, "subscribe")
		expectNone(t, r.reconnect, 100*time.Millisecond, "second subscribe from a duplicate Start")
		notify(t, pool, name, "round")
		if q := recv(t, r.notify, "notification"); q != "round" {
			t.Errorf("round %d: queue %q", round, q)
		}
		for range 4 {
			wg.Go(func() {
				if err := l.Stop(ctx); err != nil {
					t.Errorf("Stop: %v", err)
				}
			})
		}
		wg.Wait()
		if err := l.Stop(ctx); err != nil {
			t.Errorf("repeated Stop: %v", err)
		}
		checkNoLeak(t, baseline)
	}
}

func TestStartWithDoneContext(t *testing.T) {
	_, cc := setup(t)
	l := fastListener(t, newRecorder().config(cc, "pgboss"))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := l.Start(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("Start(done ctx) = %v, want context.Canceled", err)
	}
	if err := l.Stop(context.Background()); err != nil {
		t.Errorf("Stop of never-started listener: %v", err)
	}
}

// The listener outlives the context passed to Start.
func TestStartContextDoesNotBoundRun(t *testing.T) {
	pool, cc := setup(t)
	r := newRecorder()
	name := testdb.Schema(t)
	l := fastListener(t, r.config(cc, name))
	ctx, cancel := context.WithCancel(context.Background())
	baseline := runtime.NumGoroutine()
	if err := l.Start(ctx); err != nil {
		t.Fatal(err)
	}
	recv(t, r.reconnect, "first subscribe")
	cancel()
	notify(t, pool, name, "still_here")
	recv(t, r.notify, "notification after Start's ctx ended")
	if err := l.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	checkNoLeak(t, baseline)
}
