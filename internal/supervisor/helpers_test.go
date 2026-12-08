package supervisor_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dagimg-dot/abay"
	"github.com/dagimg-dot/abay/internal/supervisor"
	"github.com/dagimg-dot/abay/internal/testdb"
)

var bg = context.Background()

// env is one test's database: a pool, a throwaway schema and a started abay client that runs no
// background work of its own.
type env struct {
	t      *testing.T
	pool   *pgxpool.Pool
	schema string
	c      *abay.Client
}

func newEnv(t *testing.T) *env {
	t.Helper()
	pool := testdb.Pool(t, 6)
	s := testdb.Schema(t)
	c, err := abay.New(abay.Config{Pool: pool, Schema: s, Supervise: abay.Ptr(false), Schedule: abay.Ptr(false), ResolveFlows: abay.Ptr(false)})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Start(bg); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { _ = c.Stop(context.Background()) })
	return &env{t: t, pool: pool, schema: s, c: c}
}

// errorLog collects what OnError and OnWarning receive.
type errorLog struct {
	mu       sync.Mutex
	errs     []error
	warnings []warning
}

type warning struct {
	kind, msg string
	data      map[string]any
}

func (l *errorLog) onError(err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.errs = append(l.errs, err)
}

func (l *errorLog) onWarning(kind, msg string, data map[string]any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.warnings = append(l.warnings, warning{kind, msg, data})
}

func (l *errorLog) errors() []error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.errs)
}

// sup returns a Supervisor on the env's schema, stopped when the test ends. cfg's Pool and Schema
// are filled in; its hooks, when nil, go to the returned log.
func (e *env) sup(cfg supervisor.Config) (*supervisor.Supervisor, *errorLog) {
	e.t.Helper()
	log := &errorLog{}
	if cfg.Pool == nil {
		cfg.Pool = e.pool
	}
	cfg.Schema = e.schema
	if cfg.OnError == nil {
		cfg.OnError = log.onError
	}
	if cfg.OnWarning == nil {
		cfg.OnWarning = log.onWarning
	}
	s, err := supervisor.New(cfg)
	if err != nil {
		e.t.Fatal(err)
	}
	e.t.Cleanup(s.Stop)
	return s, log
}

func (e *env) queue(name string, opts abay.QueueOptions) {
	e.t.Helper()
	if err := e.c.CreateQueue(bg, name, opts); err != nil {
		e.t.Fatalf("create queue %s: %v", name, err)
	}
}

func (e *env) table(queue string) string {
	e.t.Helper()
	var table string
	if err := e.pool.QueryRow(bg, `SELECT table_name FROM `+e.schema+`.queue WHERE name = $1`, queue).Scan(&table); err != nil {
		e.t.Fatal(err)
	}
	return table
}

func (e *env) send(queue string, opts abay.SendOptions) string {
	e.t.Helper()
	id, err := e.c.Send(bg, queue, nil, opts)
	if err != nil || id == "" {
		e.t.Fatalf("send to %s = %q, %v", queue, id, err)
	}
	return id
}

// insert creates n jobs in queue with the queue's settings.
func (e *env) insert(queue string, n int) []string {
	e.t.Helper()
	ids, err := e.c.Insert(bg, queue, make([]abay.JobInsert, n), abay.InsertOptions{})
	if err != nil || len(ids) != n {
		e.t.Fatalf("insert %d into %s = %d ids, %v", n, queue, len(ids), err)
	}
	return ids
}

// fetch claims exactly n jobs of queue and returns their ids.
func (e *env) fetch(queue string, n int) []string {
	e.t.Helper()
	jobs, err := e.c.Fetch(bg, queue, abay.FetchOptions{BatchSize: n})
	if err != nil || len(jobs) != n {
		e.t.Fatalf("fetch %d from %s = %d jobs, %v", n, queue, len(jobs), err)
	}
	ids := make([]string, len(jobs))
	for i, j := range jobs {
		ids[i] = j.ID
	}
	return ids
}

// active sends and fetches one job.
func (e *env) active(queue string, opts abay.SendOptions) string {
	e.t.Helper()
	id := e.send(queue, opts)
	if got := e.fetch(queue, 1); got[0] != id {
		e.t.Fatalf("fetched %s, want %s", got[0], id)
	}
	return id
}

// completed inserts, fetches and completes n jobs of queue.
func (e *env) completed(queue string, n int) []string {
	e.t.Helper()
	e.insert(queue, n)
	ids := e.fetch(queue, n)
	if res, err := e.c.CompleteByID(bg, queue, ids, nil, abay.CompleteOptions{}); err != nil || res.Affected != n {
		e.t.Fatalf("complete = %+v, %v", res, err)
	}
	return ids
}

func (e *env) exec(sql string, args ...any) {
	e.t.Helper()
	if _, err := e.pool.Exec(bg, sql, args...); err != nil {
		e.t.Fatalf("%s: %v", sql, err)
	}
}

func (e *env) int(sql string, args ...any) int {
	e.t.Helper()
	var n int
	if err := e.pool.QueryRow(bg, sql, args...).Scan(&n); err != nil {
		e.t.Fatalf("%s: %v", sql, err)
	}
	return n
}

// state returns a job's state, or "" when the job does not exist.
func (e *env) state(id string) string {
	e.t.Helper()
	var state string
	err := e.pool.QueryRow(bg, `SELECT state::text FROM `+e.schema+`.job WHERE id = $1`, id).Scan(&state)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		e.t.Fatal(err)
	}
	return state
}

func (e *env) wantState(want string, ids ...string) {
	e.t.Helper()
	for _, id := range ids {
		if got := e.state(id); got != want {
			e.t.Fatalf("job %s is %q, want %q", id, got, want)
		}
	}
}

func (e *env) output(id string) string {
	e.t.Helper()
	var out string
	if err := e.pool.QueryRow(bg, `SELECT output::text FROM `+e.schema+`.job WHERE id = $1`, id).Scan(&out); err != nil {
		e.t.Fatal(err)
	}
	return out
}

// expireActive moves the start of queue's active jobs two hours back, past the default expiry.
func (e *env) expireActive(queue string) {
	e.t.Helper()
	e.exec(`UPDATE `+e.schema+`.job SET started_on = started_on - interval '2 hours' WHERE name = $1 AND state = 'active'`, queue)
}

// ageFinished moves the completion of queue's finished jobs eight days back, past the default
// deleteAfter of seven days.
func (e *env) ageFinished(ids ...string) {
	e.t.Helper()
	e.exec(`UPDATE `+e.schema+`.job SET completed_on = completed_on - interval '8 days' WHERE id = ANY($1::uuid[])`, ids)
}

// dueMonitor and dueMaintain make queues' claims due again, as if their interval had passed.
func (e *env) dueMonitor(queues ...string) {
	e.t.Helper()
	e.exec(`UPDATE `+e.schema+`.queue SET monitor_claim_on = NULL, monitor_on = NULL WHERE name = ANY($1::text[])`, queues)
}

func (e *env) dueMaintain(queues ...string) {
	e.t.Helper()
	e.exec(`UPDATE `+e.schema+`.queue SET maintain_on = NULL WHERE name = ANY($1::text[])`, queues)
}

func (e *env) claimed(column, queue string) bool {
	e.t.Helper()
	return e.int(`SELECT count(*) FROM `+e.schema+`.queue WHERE name = $1 AND `+column+` IS NOT NULL`, queue) == 1
}

func supervise(t *testing.T, s *supervisor.Supervisor, queues ...string) {
	t.Helper()
	if err := s.Supervise(bg, queues...); err != nil {
		t.Fatalf("Supervise(%v): %v", queues, err)
	}
}

func wait[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(30 * time.Second):
		t.Fatal("timed out waiting")
		var zero T
		return zero
	}
}

const timedOut = `{"value": {"message": "job timed out"}}`
const heartbeatTimeout = `{"value": {"message": "job heartbeat timeout"}}`

func sharedOrPartitioned(t *testing.T, fn func(t *testing.T, partition bool)) {
	for _, partition := range []bool{false, true} {
		t.Run(map[bool]string{false: "shared", true: "partitioned"}[partition], func(t *testing.T) {
			t.Parallel()
			fn(t, partition)
		})
	}
}
