package abay

import (
	"context"
	"encoding/json"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dagimg-dot/abay/internal/plans"
	"github.com/dagimg-dot/abay/internal/testdb"
)

// persistEnv is a started client with Config.PersistWarnings, its hooks recorded, and a pool of its
// own on the test database that outlives the client's.
type persistEnv struct {
	c    *Client
	rec  *recorder
	cfg  Config
	pool *pgxpool.Pool
}

func newPersistEnv(t *testing.T, mutate func(*Config)) *persistEnv {
	t.Helper()
	rec := &recorder{}
	cfg := testConfig(t)
	cfg.ListenNotify = Ptr(false)
	cfg.PersistWarnings = true
	cfg.OnError = rec.onError
	cfg.OnWarning = rec.onWarning
	if mutate != nil {
		mutate(&cfg)
	}
	return &persistEnv{c: startClient(t, cfg), rec: rec, cfg: cfg, pool: testdb.Pool(t, 2)}
}

// storedWarning is one row of the warning table as the test reads it.
type storedWarning struct {
	typ, message string
	data         map[string]any
	createdOn    time.Time
}

// stored reads the warning table's rows of typ ("" for every type), oldest first, straight from the
// database, so it works before Start and after Stop.
func stored(t *testing.T, pool *pgxpool.Pool, schema, typ string) []storedWarning {
	t.Helper()
	rows, err := pool.Query(bg, `SELECT type, message, data::text, created_on FROM `+schema+`.warning
		WHERE $1 = '' OR type = $1 ORDER BY created_on, id`, typ)
	if err != nil {
		t.Fatal(err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (storedWarning, error) {
		var w storedWarning
		var data *string
		if err := row.Scan(&w.typ, &w.message, &data, &w.createdOn); err != nil {
			return w, err
		}
		if data != nil {
			if err := json.Unmarshal([]byte(*data), &w.data); err != nil {
				return w, err
			}
		}
		return w, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// waitStored waits until the warning table holds at least n rows of typ and returns them.
func waitStored(t *testing.T, pool *pgxpool.Pool, schema, typ string, n int) []storedWarning {
	t.Helper()
	var rows []storedWarning
	waitFor(t, eventually, "stored "+typ+" warnings", func() bool {
		rows = stored(t, pool, schema, typ)
		return len(rows) >= n
	})
	return rows
}

// persistErrors returns the OnError reports of failed warning writes.
func (r *recorder) persistErrors() []*OpError {
	var out []*OpError
	for _, err := range r.workErrs() {
		var op *OpError
		if errors.As(err, &op) && op.Op == "persist warning" {
			out = append(out, op)
		}
	}
	return out
}

// shiftJobNow makes the schema's job_now() read the real time plus d.
func shiftJobNow(t *testing.T, pool *pgxpool.Pool, schema string, d time.Duration) {
	t.Helper()
	if _, err := pool.Exec(bg, `CREATE OR REPLACE FUNCTION `+schema+`.job_now() RETURNS timestamp with time zone AS $$
		SELECT pg_catalog.now() + `+jsonNumber(d.Seconds())+` * interval '1 second' $$ LANGUAGE sql STABLE`); err != nil {
		t.Fatal(err)
	}
}

func jsonNumber(f float64) string {
	b, _ := json.Marshal(f)
	return string(b)
}

// warningConstants reads the names of the Warning* string constants the package declares, from its
// non-test sources.
func warningConstants(t *testing.T) []string {
	t.Helper()
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	var names []string
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, file, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range f.Decls {
			gd, ok := d.(*ast.GenDecl)
			if !ok || gd.Tok != token.CONST {
				continue
			}
			for _, spec := range gd.Specs {
				for _, n := range spec.(*ast.ValueSpec).Names {
					if strings.HasPrefix(n.Name, "Warning") {
						names = append(names, n.Name)
					}
				}
			}
		}
	}
	slices.Sort(names)
	return names
}

// Which types reach the table (events.md "Warning Types" and "Startup and configuration
// warnings"): every Warning* constant is accounted for, the startup ones are emitted only, and the
// rest are written through the one funnel every source uses.
func TestWarningPersistenceByType(t *testing.T) {
	t.Parallel()
	want := map[string]persistence{
		"WarningStartRetry":              persistNone,
		"WarningJobIndexes":              persistNone,
		"WarningSlowQuery":               persistEach,
		"WarningClockSkew":               persistEach,
		"WarningInvalidSchedule":         persistEach,
		"WarningQueueBacklog":            persistEach,
		"WarningQueuePaused":             persistEach,
		"WarningMonitorBackoff":          persistEach,
		"WarningXminHorizon":             persistEach,
		"WarningAutovacuumDisabled":      persistEach,
		"WarningIndexBloat":              persistEach,
		"WarningListenNotifyUnavailable": persistEach,
		"WarningWorkerQueueDeleted":      persistEach,
		"WarningHandlerOverrun":          persistTallied,
		"WarningJobNotSettled":           persistTallied,
	}
	values := map[string]string{
		"WarningStartRetry": WarningStartRetry, "WarningJobIndexes": WarningJobIndexes,
		"WarningSlowQuery": WarningSlowQuery, "WarningClockSkew": WarningClockSkew,
		"WarningInvalidSchedule": WarningInvalidSchedule, "WarningQueueBacklog": WarningQueueBacklog,
		"WarningQueuePaused": WarningQueuePaused, "WarningMonitorBackoff": WarningMonitorBackoff,
		"WarningXminHorizon": WarningXminHorizon, "WarningAutovacuumDisabled": WarningAutovacuumDisabled,
		"WarningIndexBloat": WarningIndexBloat, "WarningListenNotifyUnavailable": WarningListenNotifyUnavailable,
		"WarningWorkerQueueDeleted": WarningWorkerQueueDeleted, "WarningHandlerOverrun": WarningHandlerOverrun,
		"WarningJobNotSettled": WarningJobNotSettled,
	}
	names := warningConstants(t)
	if got := slices.Sorted(func(yield func(string) bool) {
		for n := range want {
			if !yield(n) {
				return
			}
		}
	}); !slices.Equal(got, names) {
		t.Fatalf("the package declares %v, the test covers %v", names, got)
	}

	emitAll := func(c *Client) {
		for _, n := range names {
			c.warn(Warning{Type: values[n], Message: "message of " + n, Data: map[string]any{
				"queue": "q", "op": "complete", "jobs": []string{"j1"}, "expireInSeconds": 1,
			}})
		}
	}

	t.Run("on", func(t *testing.T) {
		t.Parallel()
		e := newPersistEnv(t, nil)
		emitAll(e.c)
		wantRows := 0
		for _, mode := range want {
			if mode != persistNone {
				wantRows++
			}
		}
		rows := waitStored(t, e.pool, e.c.Schema(), "", wantRows)
		got := map[string]int{}
		for _, r := range rows {
			got[r.typ]++
		}
		for n, mode := range want {
			if wantN := map[persistence]int{persistNone: 0, persistEach: 1, persistTallied: 1}[mode]; got[values[n]] != wantN {
				t.Errorf("%s: %d rows, want %d", n, got[values[n]], wantN)
			}
		}
		if len(rows) != wantRows {
			t.Errorf("%d rows, want %d", len(rows), wantRows)
		}
		if len(e.rec.warnings) != len(names) || len(e.rec.workErrs()) != 0 {
			t.Errorf("%d warnings emitted, errors %v", len(e.rec.warnings), e.rec.workErrs())
		}
	})

	t.Run("off", func(t *testing.T) {
		t.Parallel()
		e := newPersistEnv(t, func(cfg *Config) { cfg.PersistWarnings = false })
		emitAll(e.c)
		// A real source too: a backlog counted by a pass.
		mustCreate(t, e.c, "q", QueueOptions{WarningQueueSize: 1})
		insertJobs(t, e.c, "q", 2)
		if err := e.c.Supervise(bg, "q"); err != nil {
			t.Fatal(err)
		}
		if len(e.rec.warningsOf(WarningQueueBacklog)) != 2 {
			t.Fatalf("backlog warnings %v", e.rec.warningsOf(WarningQueueBacklog))
		}
		if e.c.warnings.Load() != nil {
			t.Fatal("a sink exists without PersistWarnings")
		}
		if rows := stored(t, e.pool, e.c.Schema(), ""); len(rows) != 0 {
			t.Fatalf("rows written without PersistWarnings: %v", rows)
		}
	})
}

// Each source abay can trigger cheaply writes its warning through the same funnel. xmin_horizon
// and monitor_backoff need a pinned transaction horizon or a slow aggregate; their emission is
// tested in internal/supervisor, and the type test above covers their write.
func TestWarningSourcesPersist(t *testing.T) {
	t.Parallel()

	t.Run("backlog and paused", func(t *testing.T) {
		t.Parallel()
		e := newPersistEnv(t, nil)
		mustCreate(t, e.c, "q", QueueOptions{WarningQueueSize: 1})
		insertJobs(t, e.c, "q", 2)
		if err := e.c.PauseQueue(bg, "q"); err != nil {
			t.Fatal(err)
		}
		if err := e.c.Supervise(bg, "q"); err != nil {
			t.Fatal(err)
		}
		backlog := waitStored(t, e.pool, e.c.Schema(), WarningQueueBacklog, 1)
		if d := backlog[0].data; d["name"] != "q" || d["queuedCount"] != 2.0 || d["threshold"] != 1.0 {
			t.Fatalf("backlog data %v", d)
		}
		paused := waitStored(t, e.pool, e.c.Schema(), WarningQueuePaused, 1)
		if d := paused[0].data; d["name"] != "q" || d["queuedCount"] != 2.0 {
			t.Fatalf("paused data %v", d)
		}
		// pausedOn is a time.Time in the event and RFC 3339 text in the row.
		if _, err := time.Parse(time.RFC3339Nano, paused[0].data["pausedOn"].(string)); err != nil {
			t.Fatalf("pausedOn %v: %v", paused[0].data["pausedOn"], err)
		}
		if paused[0].message != e.rec.warningsOf(WarningQueuePaused)[0].Message {
			t.Fatalf("message %q", paused[0].message)
		}
	})

	t.Run("slow query", func(t *testing.T) {
		t.Parallel()
		e := newPersistEnv(t, func(cfg *Config) { cfg.SlowQueryWarning = time.Second })
		mustCreate(t, e.c, "q", QueueOptions{})
		release := make(chan struct{})
		ended := holdAdvisoryLock(t, e.c, plans.LockFailJobsByTimeout(mustGet(t, e.c, "q").Table), release)
		time.AfterFunc(1200*time.Millisecond, func() { close(release) })
		if err := e.c.Supervise(bg, "q"); err != nil {
			t.Fatal(err)
		}
		<-ended
		// Written before the pass went on, as pg-boss awaits it.
		rows := stored(t, e.pool, e.c.Schema(), WarningSlowQuery)
		if len(rows) != 1 {
			t.Fatalf("%d slow query rows", len(rows))
		}
		if d := rows[0].data; d["elapsed"].(float64) < 1 || d["sql"] == "" {
			t.Fatalf("slow query data %v", d)
		}
	})

	t.Run("index bloat", func(t *testing.T) {
		t.Parallel()
		e := newPersistEnv(t, func(cfg *Config) { cfg.ReindexOptions = ReindexOptions{MinPages: Ptr(16)} })
		mustCreate(t, e.c, "churn", QueueOptions{})
		fillAndDrain(t, e.c, "churn", 10000)
		if err := e.c.SuperviseWith(bg, SuperviseOptions{Reindex: Ptr(false)}); err != nil {
			t.Fatal(err)
		}
		rows := waitStored(t, e.pool, e.c.Schema(), WarningIndexBloat, 1)
		if d := rows[0].data; d["table"] != "job_common" || d["owned"] != true || d["pages"].(float64) <= 16 {
			t.Fatalf("index bloat data %v", d)
		}
	})

	t.Run("autovacuum disabled", func(t *testing.T) {
		t.Parallel()
		e := newPersistEnv(t, nil)
		mustCreate(t, e.c, "garbage", QueueOptions{})
		execSQL(t, e.c, `ALTER TABLE `+e.c.Schema()+`.job_common SET (autovacuum_enabled = false, autovacuum_vacuum_scale_factor = 0.01)`)
		churnCommon(t, e.c)
		if err := e.c.Supervise(bg); err != nil {
			t.Fatal(err)
		}
		churnCommon(t, e.c)
		if err := e.c.Supervise(bg); err != nil {
			t.Fatal(err)
		}
		rows := waitStored(t, e.pool, e.c.Schema(), WarningAutovacuumDisabled, 1)
		if d := rows[0].data; d["table"] != "job_common" || d["deadTuples"].(float64) <= 0 {
			t.Fatalf("autovacuum data %v", d)
		}
	})

	t.Run("clock skew", func(t *testing.T) {
		t.Parallel()
		rec := &recorder{}
		cfg := testConfig(t)
		cfg.ListenNotify = Ptr(false)
		cfg.PersistWarnings = true
		cfg.Schedule = Ptr(true)
		cfg.OnWarning = rec.onWarning
		pool := testdb.Pool(t, 2)
		// Install the schema, then move the database's clock two minutes ahead.
		c := startClient(t, cfg)
		if err := c.Stop(bg); err != nil {
			t.Fatal(err)
		}
		shiftJobNow(t, pool, cfg.Schema, 2*time.Minute)
		if err := c.Start(bg); err != nil {
			t.Fatal(err)
		}
		rows := waitStored(t, pool, cfg.Schema, WarningClockSkew, 1)
		if d := rows[0].data; d["direction"] != "slower" || d["seconds"].(float64) < 110 {
			t.Fatalf("clock skew data %v", d)
		}
	})

	t.Run("invalid schedule", func(t *testing.T) {
		t.Parallel()
		e := newPersistEnv(t, nil)
		mustCreate(t, e.c, "q", QueueOptions{})
		if err := e.c.Schedule(bg, "q", "* * * * *", nil, ScheduleOptions{}); err != nil {
			t.Fatal(err)
		}
		execSQL(t, e.c, `UPDATE `+e.c.Schema()+`.schedule SET timezone = 'Mars/Phobos' WHERE name = 'q'`)
		// A second client on the schema runs the scheduler, whose first pass reads the row.
		cfg := e.cfg
		cfg.Schedule = Ptr(true)
		startClient(t, cfg)
		rows := waitStored(t, e.pool, e.c.Schema(), WarningInvalidSchedule, 1)
		if d := rows[0].data; d["queue"] != "q" || d["timezone"] != "Mars/Phobos" || !strings.Contains(rows[0].message, "Mars/Phobos") {
			t.Fatalf("invalid schedule row %+v", rows[0])
		}
	})

	t.Run("listen notify unavailable", func(t *testing.T) {
		t.Parallel()
		e := newPersistEnv(t, func(cfg *Config) { cfg.ListenNotify = nil })
		waitFor(t, eventually, "LISTEN established", e.c.workers.listening.Load)
		killed := queryInt(t, e.c, `SELECT count(pg_terminate_backend(pid))::int FROM pg_stat_activity
			WHERE application_name = $1 AND pid <> pg_backend_pid()
			  AND (query ILIKE 'listen %' OR query ILIKE '%pg_listening_channels%')`, "abay:"+e.c.InstanceID()[:8])
		if killed != 1 {
			t.Fatalf("terminated %d listener backends, want 1", killed)
		}
		rows := waitStored(t, e.pool, e.c.Schema(), WarningListenNotifyUnavailable, 1)
		if d := rows[0].data; d["instance"] != e.c.InstanceID() || d["error"] == "" {
			t.Fatalf("listen data %v", d)
		}
	})

	t.Run("worker queue deleted", func(t *testing.T) {
		t.Parallel()
		e := newPersistEnv(t, nil)
		mustCreate(t, e.c, "q", QueueOptions{})
		mustWorkJob(t, e.c, "q", func(ctx context.Context, job *Job) error { return nil }, WorkOptions{PollingInterval: 30 * time.Second})
		if err := e.c.DeleteQueue(bg, "q"); err != nil {
			t.Fatal(err)
		}
		rows := waitStored(t, e.pool, e.c.Schema(), WarningWorkerQueueDeleted, 1)
		if d := rows[0].data; d["queue"] != "q" || d["worker"] == "" {
			t.Fatalf("queue deleted data %v", d)
		}
	})

	t.Run("job not settled", func(t *testing.T) {
		t.Parallel()
		e := newPersistEnv(t, nil)
		mustCreate(t, e.c, "q", QueueOptions{})
		id := mustSend(t, e.c, "q", nil, SendOptions{})
		started, release := make(chan struct{}), make(chan struct{})
		mustWorkJob(t, e.c, "q", func(ctx context.Context, job *Job) error {
			close(started)
			<-release
			return nil
		}, WorkOptions{PollingInterval: 30 * time.Second})
		<-started
		if _, err := e.c.FailByID(bg, "q", []string{id}, "expired", SettleOptions{}); err != nil {
			t.Fatal(err)
		}
		fetchOne(t, e.c, "q", id)
		close(release)
		rows := waitStored(t, e.pool, e.c.Schema(), WarningJobNotSettled, 1)
		d := rows[0].data
		if d["queue"] != "q" || d["op"] != "complete" || d["count"] != 1.0 || d["instance"] != e.c.InstanceID() ||
			d["since"] != d["until"] || !reflect.DeepEqual(d["jobs"], []any{id}) {
			t.Fatalf("not settled data %v", d)
		}
		if rows[0].message != e.rec.warningsOf(WarningJobNotSettled)[0].Message {
			t.Fatalf("message %q", rows[0].message)
		}
	})
}

// churnCommon inserts and updates 100 jobs of queue garbage in job_common, as the supervisor's
// vacuum tests do, and waits for pg_stat_user_tables to show the writes.
func churnCommon(t *testing.T, c *Client) {
	t.Helper()
	writes := func() int {
		return queryInt(t, c, `SELECT (n_tup_ins + n_tup_upd)::int FROM pg_stat_user_tables WHERE schemaname = $1 AND relname = 'job_common'`, c.Schema())
	}
	before := writes()
	conn, err := pgx.Connect(bg, testdb.URL())
	if err != nil {
		t.Fatal(err)
	}
	table := c.Schema() + ".job_common"
	if _, err := conn.Exec(bg, `INSERT INTO `+table+` (name, policy) SELECT 'garbage', 'standard' FROM generate_series(1, 100)`); err != nil {
		t.Fatal(err)
	}
	tag, err := conn.Exec(bg, `UPDATE `+table+` SET data = jsonb_build_object('churn', clock_timestamp()) WHERE name = 'garbage'`)
	if err != nil {
		t.Fatal(err)
	}
	// The statistics are flushed when the backend ends.
	if err := conn.Close(bg); err != nil {
		t.Fatal(err)
	}
	want := before + 100 + int(tag.RowsAffected())
	waitFor(t, eventually, "the churn in pg_stat_user_tables", func() bool { return writes() >= want })
}

// The first overrun of a queue is written at once; the rest are counted and Stop writes the count
// (handlerOverrunTest.ts "writes the first overrun to the warning table and counts the rest until
// stop()").
func TestWarningOverrunCountedUntilStop(t *testing.T) {
	t.Parallel()
	e := newPersistEnv(t, nil)
	mustCreate(t, e.c, "q", QueueOptions{RetryLimit: Ptr(0)})
	var ids []string
	for range 3 {
		ids = append(ids, mustSend(t, e.c, "q", nil, SendOptions{ExpireIn: time.Second}))
	}
	release := make(chan struct{})
	mustWorkJob(t, e.c, "q", func(ctx context.Context, job *Job) error {
		<-release // ignores ctx
		return nil
	}, WorkOptions{LocalConcurrency: 3, PollingInterval: 100 * time.Millisecond})
	waitFor(t, eventually, "three overruns emitted", func() bool { return len(e.rec.warningsOf(WarningHandlerOverrun)) == 3 })
	first := waitStored(t, e.pool, e.c.Schema(), WarningHandlerOverrun, 1)
	// Nothing more is written while the window lasts.
	time.Sleep(200 * time.Millisecond)
	if rows := stored(t, e.pool, e.c.Schema(), WarningHandlerOverrun); len(rows) != 1 {
		t.Fatalf("%d rows before Stop, want 1", len(rows))
	}
	emitted := e.rec.warningsOf(WarningHandlerOverrun)
	d := first[0].data
	if d["count"] != 1.0 || d["since"] != d["until"] || d["queue"] != "q" || d["expireInSeconds"] != 1.0 ||
		d["instance"] != e.c.InstanceID() || !reflect.DeepEqual(d["jobs"], []any{emitted[0].Data["jobs"].([]string)[0]}) {
		t.Fatalf("first row %v", d)
	}
	if first[0].message != emitted[0].Message {
		t.Fatalf("first row message %q, emitted %q", first[0].message, emitted[0].Message)
	}

	// The handlers return; nothing more overruns, and Stop writes the count.
	close(release)
	if err := e.c.Stop(bg); err != nil {
		t.Fatal(err)
	}
	rows := stored(t, e.pool, e.c.Schema(), WarningHandlerOverrun)
	if len(rows) != 2 {
		t.Fatalf("%d rows after Stop, want 2", len(rows))
	}
	d = rows[1].data
	wantJobs := []any{emitted[1].Data["jobs"].([]string)[0], emitted[2].Data["jobs"].([]string)[0]}
	if d["count"] != 2.0 || d["since"] != rows[0].data["since"] || d["until"] == d["since"] || !reflect.DeepEqual(d["jobs"], wantJobs) {
		t.Fatalf("counted row %v", d)
	}
	if !strings.HasPrefix(rows[1].message, "2 handlers on queue q kept running") {
		t.Fatalf("counted row message %q", rows[1].message)
	}
	all := append([]any{}, wantJobs...)
	all = append(all, first[0].data["jobs"].([]any)...)
	for _, id := range ids {
		if !slices.Contains(all, any(id)) {
			t.Fatalf("job %s in no row", id)
		}
	}
}

// A window's end writes its count, and a window that counted none ends the tally, so the next
// overrun is written at once again (handlerOverrunTest.ts "writes a window's count when the window
// ends", "writes an overrun at once again after a window with none").
func TestWarningOverrunWindows(t *testing.T) {
	t.Parallel()
	rec := &recorder{}
	cfg := testConfig(t)
	cfg.ListenNotify = Ptr(false)
	cfg.PersistWarnings = true
	cfg.OnWarning = rec.onWarning
	c := newClient(t, cfg)
	c.tallyWindow = 1500 * time.Millisecond
	if err := c.Start(bg); err != nil {
		t.Fatal(err)
	}
	pool := testdb.Pool(t, 2)
	mustCreate(t, c, "q", QueueOptions{RetryLimit: Ptr(0)})
	for range 3 {
		mustSend(t, c, "q", nil, SendOptions{ExpireIn: time.Second})
	}
	mustWorkJob(t, c, "q", func(ctx context.Context, job *Job) error {
		<-ctx.Done()
		time.Sleep(500 * time.Millisecond) // past the fail of its batch
		return nil
	}, WorkOptions{LocalConcurrency: 3, PollingInterval: 100 * time.Millisecond})

	// The first row at once, then the window's count of the other two.
	rows := waitStored(t, pool, c.Schema(), WarningHandlerOverrun, 2)
	if rows[0].data["count"] != 1.0 || rows[1].data["count"] != 2.0 || rows[1].data["since"] != rows[0].data["since"] {
		t.Fatalf("rows %v, %v", rows[0].data, rows[1].data)
	}
	// A window with none: the tally ends.
	waitFor(t, eventually, "the tally to end", func() bool {
		s := c.warnings.Load()
		s.mu.Lock()
		defer s.mu.Unlock()
		return len(s.tallies) == 0
	})
	mustSend(t, c, "q", nil, SendOptions{ExpireIn: time.Second})
	rows = waitStored(t, pool, c.Schema(), WarningHandlerOverrun, 3)
	if d := rows[2].data; d["count"] != 1.0 || d["since"] != d["until"] {
		t.Fatalf("overrun after a window with none %v", d)
	}
	if len(rows) != 3 {
		t.Fatalf("%d rows, want 3", len(rows))
	}
}

// Without PersistWarnings an overrun is emitted and not written (handlerOverrunTest.ts "emits but
// does not write without persistWarnings"), and an overrun once Stop has begun is emitted only.
func TestWarningOverrunNotWritten(t *testing.T) {
	t.Parallel()
	e := newPersistEnv(t, func(cfg *Config) { cfg.PersistWarnings = false })
	mustCreate(t, e.c, "q", QueueOptions{RetryLimit: Ptr(0)})
	mustSend(t, e.c, "q", nil, SendOptions{ExpireIn: time.Second})
	release := make(chan struct{})
	mustWorkJob(t, e.c, "q", func(ctx context.Context, job *Job) error {
		<-release
		return nil
	}, WorkOptions{PollingInterval: 100 * time.Millisecond})
	waitFor(t, eventually, "overrun emitted", func() bool { return len(e.rec.warningsOf(WarningHandlerOverrun)) == 1 })
	close(release)
	if err := e.c.Stop(bg); err != nil {
		t.Fatal(err)
	}
	if rows := stored(t, e.pool, e.c.Schema(), ""); len(rows) != 0 {
		t.Fatalf("rows %v", rows)
	}

	// A sink that is stopping records nothing new.
	s := &warningSink{c: e.c, tallies: map[tallyKey]*tally{}, window: time.Hour}
	s.beginStop()
	s.record(Warning{Type: WarningHandlerOverrun, Data: map[string]any{"queue": "q"}})
	if len(s.tallies) != 0 {
		t.Fatal("a stopping sink opened a tally")
	}
}

// The data written is the event's data through JSON, and created_on is job_now().
func TestWarningDataRoundTrip(t *testing.T) {
	t.Parallel()
	e := newPersistEnv(t, nil)
	at := time.Date(2026, 12, 8, 10, 30, 0, 123456789, time.UTC)
	data := map[string]any{
		"elapsed": 1.25, "count": 3, "big": int64(1 << 40), "sql": "SELECT 'quote''d' -- é",
		"values": []any{1, "a", nil, true}, "at": at, "nested": map[string]any{"jobs": []string{"x", "y"}},
	}
	e.c.warn(Warning{Type: WarningSlowQuery, Message: "round trip", Data: data})
	got, err := e.c.GetWarnings(bg, GetWarningsOptions{})
	if err != nil || len(got) != 1 {
		t.Fatalf("GetWarnings: %v %v", got, err)
	}
	b, _ := json.Marshal(data)
	var want map[string]any
	if err := json.Unmarshal(b, &want); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got[0].Data, want) {
		t.Fatalf("data\n got %v\nwant %v", got[0].Data, want)
	}
	if got[0].Data["at"] != "2026-12-08T10:30:00.123456789Z" {
		t.Fatalf("time %v", got[0].Data["at"])
	}
	if got[0].Type != WarningSlowQuery || got[0].Message != "round trip" {
		t.Fatalf("row %+v", got[0])
	}
	if d := dbNow(t, e.c).Sub(got[0].CreatedOn); d < 0 || d > time.Minute {
		t.Fatalf("created_on %v", got[0].CreatedOn)
	}
	if _, ok := plans.CanonicalUUID(got[0].ID); !ok {
		t.Fatalf("id %q", got[0].ID)
	}
}

// A failed write goes to OnError once and never back to OnWarning; the code that warned and the
// pass go on (monitoringTest.ts "should emit error when warning persistence fails"). The pass then
// reports the failed retention and runs its remaining steps; in pg-boss it rejects.
func TestWarningWriteFailure(t *testing.T) {
	t.Parallel()
	e := newPersistEnv(t, nil)
	mustCreate(t, e.c, "q", QueueOptions{WarningQueueSize: 1})
	insertJobs(t, e.c, "q", 2)
	insertLife(t, e.c, "old", 9*86400, 8*86400, true, 1)
	execSQL(t, e.c, `DROP TABLE `+e.c.Schema()+`.warning`)

	e.c.warn(Warning{Type: WarningClockSkew, Message: "m", Data: map[string]any{"seconds": 61.0}})
	if errs := e.rec.persistErrors(); len(errs) != 1 || errs[0].Queue != "" || !strings.Contains(errs[0].Error(), "clock_skew") {
		t.Fatalf("persist errors %v", errs)
	}
	err := e.c.Supervise(bg, "q")
	var op *OpError
	if !errors.As(err, &op) || op.Op != "supervise: warning retention" {
		t.Fatalf("Supervise: %v", err)
	}
	errs := e.rec.persistErrors()
	if len(errs) != 2 || errs[1].Queue != "" || !strings.Contains(errs[1].Error(), "queue_backlog") {
		t.Fatalf("persist errors %v", errs)
	}
	if n := len(e.rec.warnings); n != 2 {
		t.Fatalf("%d warnings, want the 2 emitted: %+v", n, e.rec.warnings)
	}
	// The steps after the retention ran: the instance row quiet for 8 days is gone.
	if n := queryInt(t, e.c, `SELECT count(*)::int FROM `+e.c.Schema()+`.instance WHERE name = 'old'`); n != 0 {
		t.Fatal("the pass stopped at the failed retention")
	}
	// A tallied write fails the same way, from its own goroutine.
	e.c.warn(Warning{Type: WarningHandlerOverrun, Message: "m", Data: map[string]any{"queue": "q", "jobs": []string{"j"}, "expireInSeconds": 1}})
	waitFor(t, eventually, "the tallied write's error", func() bool { return len(e.rec.persistErrors()) == 3 })
	if errs := e.rec.persistErrors(); errs[2].Queue != "q" {
		t.Fatalf("tallied error %v", errs[2])
	}
	time.Sleep(100 * time.Millisecond)
	if len(e.rec.persistErrors()) != 3 || len(e.rec.warnings) != 3 {
		t.Fatalf("errors %v, warnings %d", e.rec.persistErrors(), len(e.rec.warnings))
	}
}

// The pass deletes warnings older than WarningRetentionDays, by job_now(), and only with
// PersistWarnings (monitoringTest.ts "should maintain warnings by deleting old ones", "should keep
// warnings for 365 days when warningRetentionDays is not set").
func TestWarningRetention(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		persist bool
		days    int
		old     time.Duration // how far job_now() moves after the first write
		deleted bool
	}{
		{"configured", true, 2, 49 * time.Hour, true},
		{"within configured", true, 2, 47 * time.Hour, false},
		{"default", true, 0, 366 * 24 * time.Hour, true},
		{"within default", true, 0, 364 * 24 * time.Hour, false},
		{"off", false, 2, 49 * time.Hour, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newPersistEnv(t, func(cfg *Config) {
				cfg.PersistWarnings = tc.persist
				cfg.WarningRetentionDays = tc.days
			})
			execSQL(t, e.c, `INSERT INTO `+e.c.Schema()+`.warning (type, message, data, created_on)
				VALUES ('slow_query', 'old', '{}', `+e.c.Schema()+`.job_now())`)
			shiftJobNow(t, e.pool, e.c.Schema(), tc.old)
			e.c.warn(Warning{Type: WarningSlowQuery, Message: "new", Data: map[string]any{}})
			if err := e.c.Supervise(bg); err != nil {
				t.Fatal(err)
			}
			var msgs []string
			for _, r := range stored(t, e.pool, e.c.Schema(), "") {
				msgs = append(msgs, r.message)
			}
			want := []string{"old", "new"}
			if !tc.persist {
				want = []string{"old"}
			}
			if tc.deleted {
				want = []string{"new"}
			}
			if !slices.Equal(msgs, want) {
				t.Fatalf("rows %v, want %v", msgs, want)
			}
		})
	}
}

// getWarningsTest.ts: newest first, the type filter, the limit, paging through rows that share a
// created_on, and the validation.
func TestGetWarnings(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	cfg.ListenNotify = Ptr(false)
	c := newClient(t, cfg)
	if _, err := c.GetWarnings(bg, GetWarningsOptions{}); !errors.Is(err, ErrNotStarted) {
		t.Fatalf("before Start: %v", err)
	}
	if err := c.Start(bg); err != nil {
		t.Fatal(err)
	}
	if got, err := c.GetWarnings(bg, GetWarningsOptions{}); err != nil || got == nil || len(got) != 0 {
		t.Fatalf("empty table: %v %v", got, err)
	}
	execSQL(t, c, `INSERT INTO `+c.Schema()+`.warning (type, message, data, created_on)
		VALUES ('slow_query', 'oldest', '{"n":1}', now() - interval '3 hours'),
		       ('queue_backlog', 'tied', '{"n":2}', now() - interval '2 hours'),
		       ('slow_query', 'tied', '{"n":3}', now() - interval '2 hours'),
		       ('slow_query', 'newest', '{"n":4}', now() - interval '1 hour'),
		       ('clock_skew', 'no data', NULL, now() - interval '4 hours')`)

	all, err := c.GetWarnings(bg, GetWarningsOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var msgs []string
	for _, w := range all {
		msgs = append(msgs, w.Message)
	}
	if !slices.Equal(msgs, []string{"newest", "tied", "tied", "oldest", "no data"}) {
		t.Fatalf("order %v", msgs)
	}
	if all[0].Type != "slow_query" || all[0].Data["n"] != 4.0 || all[4].Data != nil || all[0].CreatedOn.Before(all[1].CreatedOn) {
		t.Fatalf("rows %+v", all)
	}
	slow, err := c.GetWarnings(bg, GetWarningsOptions{Type: WarningSlowQuery})
	if err != nil || len(slow) != 3 || slow[0].Data["n"] != 4.0 || slow[2].Data["n"] != 1.0 {
		t.Fatalf("slow_query %+v %v", slow, err)
	}
	if none, err := c.GetWarnings(bg, GetWarningsOptions{Type: WarningIndexBloat}); err != nil || len(none) != 0 {
		t.Fatalf("index_bloat %v %v", none, err)
	}
	if two, err := c.GetWarnings(bg, GetWarningsOptions{Limit: 2}); err != nil || len(two) != 2 || two[1].ID != all[1].ID {
		t.Fatalf("limit 2 %v %v", two, err)
	}

	for _, typ := range []string{"", WarningSlowQuery} {
		var want, paged []string
		for _, w := range all {
			if typ == "" || w.Type == typ {
				want = append(want, w.ID)
			}
		}
		after := ""
		for {
			page, err := c.GetWarnings(bg, GetWarningsOptions{Type: typ, Limit: 1, After: after})
			if err != nil {
				t.Fatal(err)
			}
			if len(page) == 0 {
				break
			}
			paged = append(paged, page[0].ID)
			after = strings.ToUpper(page[0].ID) // any spelling of the uuid
		}
		if !slices.Equal(paged, want) {
			t.Fatalf("type %q: paged %v, want %v", typ, paged, want)
		}
	}

	for name, opts := range map[string]GetWarningsOptions{
		"limit negative": {Limit: -1},
		"limit too big":  {Limit: 100001},
		"after":          {After: "not-a-uuid"},
		"after deleted":  {After: "00000000-0000-4000-8000-000000000000"},
	} {
		if _, err := c.GetWarnings(bg, opts); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%s: %v, want ErrInvalidArgument", name, err)
		}
	}
	// An After whose row was deleted after the previous page.
	execSQL(t, c, `DELETE FROM `+c.Schema()+`.warning WHERE id = $1`, all[0].ID)
	if _, err := c.GetWarnings(bg, GetWarningsOptions{After: all[0].ID}); !errors.Is(err, ErrInvalidArgument) || !strings.Contains(err.Error(), "no longer exists") {
		t.Fatalf("deleted after: %v", err)
	}
	if _, err := c.GetWarnings(bg, GetWarningsOptions{Limit: 100000, After: all[1].ID}); err != nil {
		t.Fatalf("limit 100000: %v", err)
	}
}

// The configuration bounds (attorney.ts:598-604) and the registry's record of the settings
// (registrar.ts:24, 204).
func TestWarningConfig(t *testing.T) {
	t.Parallel()
	for _, days := range []int{-1, 366} {
		if _, err := New(Config{ConnString: testdb.URL(), WarningRetentionDays: days}); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("WarningRetentionDays %d: %v", days, err)
		}
	}
	c, err := New(Config{ConnString: testdb.URL()})
	if err != nil {
		t.Fatal(err)
	}
	if c.cfg.persistWarnings || c.cfg.warningRetentionDays != DefaultWarningRetentionDays || DefaultWarningRetentionDays != 365 {
		t.Fatalf("defaults %v %d", c.cfg.persistWarnings, c.cfg.warningRetentionDays)
	}

	for _, persist := range []bool{false, true} {
		cfg := registryConfig(t)
		cfg.ListenNotify = Ptr(false)
		cfg.PersistWarnings = persist
		cfg.WarningRetentionDays = 30
		in := onlyInstance(t, startClient(t, cfg))
		if in.PersistWarnings != persist || in.Config["persistWarnings"] != persist || in.Config["warningRetentionDays"] != 30.0 {
			t.Fatalf("persist %v: instance %v, config %v %v", persist, in.PersistWarnings, in.Config["persistWarnings"], in.Config["warningRetentionDays"])
		}
	}
}

// The listener's warning is written in the background: a write the database does not answer holds
// neither the listener's goroutine nor Stop, which waits for it within its final budget only.
// Before, the listener wrote it on its own goroutine, and Stop waited for that goroutine until the
// write timed out.
func TestWarningListenerWriteDoesNotBlock(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	cfg.ListenNotify = Ptr(false)
	setup := startClient(t, cfg)
	s := setup.Schema()
	execSQL(t, setup, `CREATE FUNCTION `+s+`.hang() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(60); RETURN NEW; END $$`)
	execSQL(t, setup, `CREATE TRIGGER hang BEFORE INSERT ON `+s+`.warning FOR EACH ROW EXECUTE FUNCTION `+s+`.hang()`)

	rec := &recorder{}
	cfg.ListenNotify = nil
	cfg.ListenConnString = "postgres://abay:abay@127.0.0.1:1/abay?sslmode=disable&connect_timeout=2"
	cfg.PersistWarnings = true
	cfg.OnError = rec.onError
	cfg.OnWarning = rec.onWarning
	c := newClient(t, cfg)
	c.writeTimeout = 30 * time.Second
	if err := c.Start(bg); err != nil {
		t.Fatal(err)
	}
	waitFor(t, eventually, "the listener warning", func() bool {
		return len(rec.warningsOf(WarningListenNotifyUnavailable)) > 0
	})
	began := time.Now()
	if err := c.Stop(bg); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(began); took > stopFinalTimeout+2*time.Second {
		t.Fatalf("Stop took %s behind a hanging listener warning write, want within its final budget %s", took.Round(time.Millisecond), stopFinalTimeout)
	}
}

// A write that cannot finish gives up after the write timeout, is reported to OnError once, and
// the code that warned goes on: a supervise pass whose backlog write hangs on a trigger finishes
// its later steps, and a direct warning behind a table lock returns.
func TestWarningWriteTimeout(t *testing.T) {
	t.Parallel()
	const timeout = 500 * time.Millisecond
	start := func(t *testing.T) (*Client, *recorder) {
		t.Helper()
		rec := &recorder{}
		cfg := testConfig(t)
		cfg.ListenNotify = Ptr(false)
		cfg.PersistWarnings = true
		cfg.OnError = rec.onError
		cfg.OnWarning = rec.onWarning
		c := newClient(t, cfg)
		c.writeTimeout = timeout
		if err := c.Start(bg); err != nil {
			t.Fatal(err)
		}
		return c, rec
	}
	timedOut := func(t *testing.T, rec *recorder, elapsed time.Duration) {
		t.Helper()
		if elapsed < timeout*9/10 || elapsed > timeout+3*time.Second {
			t.Fatalf("the warning held its caller %v, timeout %v", elapsed, timeout)
		}
		errs := rec.persistErrors()
		if len(errs) != 1 || !errors.Is(errs[0], context.DeadlineExceeded) {
			t.Fatalf("persist errors %v", errs)
		}
	}

	t.Run("pass", func(t *testing.T) {
		t.Parallel()
		c, rec := start(t)
		s := c.Schema()
		execSQL(t, c, `CREATE FUNCTION `+s+`.hang() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN PERFORM pg_sleep(30); RETURN NEW; END $$`)
		execSQL(t, c, `CREATE TRIGGER hang BEFORE INSERT ON `+s+`.warning FOR EACH ROW EXECUTE FUNCTION `+s+`.hang()`)
		mustCreate(t, c, "q", QueueOptions{WarningQueueSize: 1})
		insertJobs(t, c, "q", 2)
		insertLife(t, c, "old", 9*86400, 8*86400, true, 1)
		began := time.Now()
		if err := c.Supervise(bg, "q"); err != nil {
			t.Fatal(err)
		}
		timedOut(t, rec, time.Since(began))
		if n := len(rec.warningsOf(WarningQueueBacklog)); n != 1 {
			t.Fatalf("%d backlog warnings", n)
		}
		// The steps after the warning ran: the instance row quiet for 8 days is gone.
		if n := queryInt(t, c, `SELECT count(*)::int FROM `+s+`.instance WHERE name = 'old'`); n != 0 {
			t.Fatal("the pass stopped at the hung write")
		}
		if n := queryInt(t, c, `SELECT count(*)::int FROM `+s+`.warning`); n != 0 {
			t.Fatalf("%d rows written", n)
		}
	})

	t.Run("locked table", func(t *testing.T) {
		t.Parallel()
		c, rec := start(t)
		conn, err := pgx.Connect(bg, testdb.URL())
		if err != nil {
			t.Fatal(err)
		}
		tx, err := conn.Begin(bg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_ = tx.Rollback(bg)
			_ = conn.Close(bg)
		})
		if _, err := tx.Exec(bg, `LOCK TABLE `+c.Schema()+`.warning IN ACCESS EXCLUSIVE MODE`); err != nil {
			t.Fatal(err)
		}
		began := time.Now()
		c.warn(Warning{Type: WarningClockSkew, Message: "m", Data: map[string]any{"seconds": 61.0}})
		timedOut(t, rec, time.Since(began))
		// pgx sends the server its cancel of the timed-out INSERT in the background, so the INSERT
		// can still be waiting on the lock for a few milliseconds after warn returned. With
		// default_query_exec_mode exec or simple_protocol the server holds the whole statement, and
		// a lock released in that window lets it commit. Releasing the lock only once the server
		// dropped it checks what abay promises: the write gives up and is cancelled at the server.
		reader := testdb.Pool(t, 1)
		waitFor(t, eventually, "the server to cancel the timed-out INSERT", func() bool {
			var n int
			if err := reader.QueryRow(bg, `SELECT count(*)::int FROM pg_stat_activity
      WHERE wait_event_type = 'Lock' AND query LIKE '%INSERT INTO%' AND query LIKE '%' || $1 || '%warning%'`, c.Schema()).Scan(&n); err != nil {
				t.Fatal(err)
			}
			return n == 0
		})
		if err := tx.Rollback(bg); err != nil {
			t.Fatal(err)
		}
		// The pool is usable again once the lock is gone.
		c.warn(Warning{Type: WarningClockSkew, Message: "after", Data: map[string]any{}})
		if rows := stored(t, testdb.Pool(t, 1), c.Schema(), WarningClockSkew); len(rows) != 1 || rows[0].message != "after" {
			t.Fatalf("rows %v", rows)
		}
		if len(rec.persistErrors()) != 1 {
			t.Fatalf("errors %v", rec.persistErrors())
		}
	})
}
