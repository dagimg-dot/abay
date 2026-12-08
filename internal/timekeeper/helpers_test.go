package timekeeper_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dagimg-dot/abay"
	"github.com/dagimg-dot/abay/internal/claimtimer"
	"github.com/dagimg-dot/abay/internal/claimtimer/clocktest"
	"github.com/dagimg-dot/abay/internal/testdb"
	"github.com/dagimg-dot/abay/internal/timekeeper"
)

const (
	second = time.Second
	minute = time.Minute
)

// recorder collects what a timekeeper reports through its hooks.
type recorder struct {
	mu       sync.Mutex
	errs     []error
	warnings []warning
	woken    []string
}

type warning struct {
	kind, msg string
	data      map[string]any
}

func (r *recorder) onError(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.errs = append(r.errs, err)
}

func (r *recorder) onWarning(kind, msg string, data map[string]any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.warnings = append(r.warnings, warning{kind, msg, data})
}

func (r *recorder) onWake(queue string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.woken = append(r.woken, queue)
}

func (r *recorder) warningsOf(kind string) []warning {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []warning
	for _, w := range r.warnings {
		if w.kind == kind {
			out = append(out, w)
		}
	}
	return out
}

func (r *recorder) errors() []error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]error(nil), r.errs...)
}

func (r *recorder) wokenQueues() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.woken...)
}

// env is one test's database: a throwaway schema installed by a real abay client, a job_now()
// driven by a test clock table, and a fake clock the timekeepers run on.
type env struct {
	t      *testing.T
	ctx    context.Context
	pool   *pgxpool.Pool
	schema string
	client *abay.Client
	clock  *clocktest.Clock
	rec    *recorder
	tks    []*timekeeper.Timekeeper
}

// newEnv installs a schema and moves its job_now() onto a test clock reading start.
//
// The seam is pg-boss's TestClock (src/clock.ts attach, plans.ts clockOverrideBody): job_now() is
// replaced, in this test's own schema only, by a function reading a one-row clock table, and the
// test moves that row. Production SQL is unchanged; every statement already reads job_now().
func newEnv(t *testing.T, start time.Time) *env {
	t.Helper()
	ctx := context.Background()
	pool := testdb.Pool(t, 5)
	s := testdb.Schema(t)
	client, err := abay.New(abay.Config{Pool: pool, Schema: s, Supervise: abay.Ptr(false), Schedule: abay.Ptr(false), ResolveFlows: abay.Ptr(false)})
	if err != nil {
		t.Fatalf("abay.New: %v", err)
	}
	if err := client.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		sctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = client.Stop(sctx)
	})
	e := &env{t: t, ctx: ctx, pool: pool, schema: s, client: client, clock: clocktest.New(start), rec: &recorder{}}
	if !start.IsZero() {
		e.exec(`CREATE TABLE ` + s + `.test_clock (now timestamptz NOT NULL)`)
		e.exec(`INSERT INTO `+s+`.test_clock (now) VALUES ($1)`, start)
		e.exec(`CREATE OR REPLACE FUNCTION ` + s + `.job_now() RETURNS timestamp with time zone AS
      $$ SELECT COALESCE((SELECT c.now FROM ` + s + `.test_clock c LIMIT 1), pg_catalog.now()); $$
      LANGUAGE sql STABLE`)
	}
	return e
}

func (e *env) exec(sql string, args ...any) {
	e.t.Helper()
	if _, err := e.pool.Exec(e.ctx, sql, args...); err != nil {
		e.t.Fatalf("exec %q: %v", sql, err)
	}
}

// setDB moves job_now() to t.
func (e *env) setDB(t time.Time) {
	e.t.Helper()
	e.exec(`UPDATE `+e.schema+`.test_clock SET now = $1`, t)
}

type tkOption func(*timekeeper.Config)

func withInterval(d time.Duration) tkOption {
	return func(c *timekeeper.Config) { c.CronInterval = d }
}

func withRecorder(r *recorder) tkOption {
	return func(c *timekeeper.Config) {
		c.OnError, c.OnWarning, c.Wake = r.onError, r.onWarning, r.onWake
	}
}

func withClock(c claimtimer.Clock) tkOption {
	return func(cfg *timekeeper.Config) { cfg.Clock = c }
}

func withWake(f func(string)) tkOption {
	return func(c *timekeeper.Config) { c.Wake = f }
}

// newTK builds a timekeeper on the env's fake clock, stopped when the test ends.
func (e *env) newTK(opts ...tkOption) *timekeeper.Timekeeper {
	e.t.Helper()
	cfg := timekeeper.Config{
		DB:           e.pool,
		Schema:       e.schema,
		Clock:        e.clock,
		CronInterval: 30 * second,
		OnError:      e.rec.onError,
		OnWarning:    e.rec.onWarning,
		Wake:         e.rec.onWake,
	}
	for _, o := range opts {
		o(&cfg)
	}
	tk, err := timekeeper.New(cfg)
	if err != nil {
		e.t.Fatalf("timekeeper.New: %v", err)
	}
	e.t.Cleanup(tk.Stop)
	e.tks = append(e.tks, tk)
	return tk
}

// start starts tk and waits for its first pass.
func (e *env) start(tk *timekeeper.Timekeeper) {
	e.t.Helper()
	if err := tk.Start(e.ctx); err != nil {
		e.t.Fatalf("Start: %v", err)
	}
	e.settle()
}

// settle waits until every fired timer of every timekeeper has been handled: nothing is busy and
// the fake clock holds exactly the timers the running loops keep armed.
func (e *env) settle() {
	e.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	stable := 0
	for {
		p1 := len(e.clock.Pending())
		busy, timers := 0, 0
		for _, tk := range e.tks {
			b, n := tk.Quiet()
			busy, timers = busy+b, timers+n
		}
		p2 := len(e.clock.Pending())
		if busy == 0 && p1 == timers && p2 == timers {
			stable++
			if stable >= 3 {
				return
			}
		} else {
			stable = 0
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("settle: busy %d, timers expected %d, pending %d", busy, timers, p2)
		}
		time.Sleep(200 * time.Microsecond)
	}
}

// advanceTo moves database time and the fake clock to `to`, firing each pending timer at its own
// due time and letting it finish before the next, as pg-boss's TestClock.tick does.
func (e *env) advanceTo(to time.Time) {
	e.t.Helper()
	for range 100000 {
		pending := e.clock.Pending()
		if len(pending) == 0 || pending[0].After(to) {
			break
		}
		next := pending[0]
		e.setDB(next)
		e.clock.Advance(next.Sub(e.clock.Now()))
		e.settle()
	}
	if to.After(e.clock.Now()) {
		e.setDB(to)
		e.clock.Advance(to.Sub(e.clock.Now()))
		e.settle()
	}
}

// jump moves database time and the fake clock straight to `to`. Timers that came due on the way
// fire once, at `to`, as after pg-boss's TestClock.setTime and one tick.
func (e *env) jump(to time.Time) {
	e.t.Helper()
	e.setDB(to)
	e.clock.Advance(to.Sub(e.clock.Now()))
	e.settle()
}

func (e *env) createQueue(name string, opts abay.QueueOptions) {
	e.t.Helper()
	if err := e.client.CreateQueue(e.ctx, name, opts); err != nil {
		e.t.Fatalf("CreateQueue %s: %v", name, err)
	}
}

func (e *env) store(queue, expr string, data any, opts timekeeper.Options) {
	e.t.Helper()
	if err := timekeeper.Store(e.ctx, e.pool, e.schema, queue, expr, rawJSON(e.t, data), opts); err != nil {
		e.t.Fatalf("Store %s %q: %v", queue, expr, err)
	}
}

func (e *env) storeEvery(queue string, every time.Duration, data any, opts timekeeper.Options) {
	e.t.Helper()
	if err := timekeeper.StoreEvery(e.ctx, e.pool, e.schema, queue, every, rawJSON(e.t, data), opts); err != nil {
		e.t.Fatalf("StoreEvery %s %s: %v", queue, every, err)
	}
}

func rawJSON(t *testing.T, v any) json.RawMessage {
	t.Helper()
	if v == nil {
		return nil
	}
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// jobs counts a queue's jobs.
func (e *env) jobs(queue string) int {
	e.t.Helper()
	var n int
	if err := e.pool.QueryRow(e.ctx, `SELECT count(*)::int FROM `+e.schema+`.job WHERE name = $1`, queue).Scan(&n); err != nil {
		e.t.Fatalf("count jobs: %v", err)
	}
	return n
}

// createdOn lists a queue's jobs' created_on, oldest first.
func (e *env) createdOn(queue string) []time.Time {
	e.t.Helper()
	rows, err := e.pool.Query(e.ctx, `SELECT created_on FROM `+e.schema+`.job WHERE name = $1 ORDER BY created_on`, queue)
	if err != nil {
		e.t.Fatalf("created_on: %v", err)
	}
	defer rows.Close()
	var out []time.Time
	for rows.Next() {
		var t time.Time
		if err := rows.Scan(&t); err != nil {
			e.t.Fatal(err)
		}
		out = append(out, t.UTC())
	}
	return out
}

// sentOn reads a schedule's cursor.
func (e *env) sentOn(queue, key string) time.Time {
	e.t.Helper()
	var t *time.Time
	if err := e.pool.QueryRow(e.ctx, `SELECT sent_on FROM `+e.schema+`.schedule WHERE name = $1 AND key = $2`, queue, key).Scan(&t); err != nil {
		e.t.Fatalf("sent_on: %v", err)
	}
	if t == nil {
		return time.Time{}
	}
	return t.UTC()
}

// lastPass reads version.cron_on.
func (e *env) lastPass() time.Time {
	e.t.Helper()
	var t *time.Time
	if err := e.pool.QueryRow(e.ctx, `SELECT cron_on FROM `+e.schema+`.version`).Scan(&t); err != nil {
		e.t.Fatalf("cron_on: %v", err)
	}
	if t == nil {
		return time.Time{}
	}
	return t.UTC()
}

// insertRow writes a schedule row straight into the table, as a row written by hand or by an
// older writer would be.
func (e *env) insertRow(queue, key, kind, expr, tz string, options string) {
	e.t.Helper()
	e.exec(`INSERT INTO `+e.schema+`.schedule (name, key, kind, cron, timezone, options, sent_on) VALUES ($1, $2, $3, $4, $5, $6::text::jsonb, `+e.schema+`.job_now())`,
		queue, key, kind, expr, tz, options)
}

// grid lists the multiples of step in (after, upTo].
func grid(after, upTo time.Time, step time.Duration) []time.Time {
	var out []time.Time
	for t := after.Truncate(step).Add(step); !t.After(upTo); t = t.Add(step) {
		if t.After(after) {
			out = append(out, t.UTC())
		}
	}
	return out
}

func equalTimes(a, b []time.Time) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !a[i].Equal(b[i]) {
			return false
		}
	}
	return true
}

func fmtTimes(ts []time.Time) string {
	var s []string
	for _, t := range ts {
		s = append(s, t.Format("15:04:05.000"))
	}
	return fmt.Sprintf("%d [%s]", len(ts), strings.Join(s, " "))
}

func noErrors(t *testing.T, r *recorder) {
	t.Helper()
	if errs := r.errors(); len(errs) > 0 {
		t.Fatalf("unexpected errors: %v", errs)
	}
}
