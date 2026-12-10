package abay

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/dagimg-dot/abay/internal/schema"
	"github.com/dagimg-dot/abay/internal/testdb"
)

func TestNewValidatesConfig(t *testing.T) {
	t.Parallel()
	pool := testdb.Pool(t, 1)
	base := func() Config { return Config{ConnString: testdb.URL()} }
	cases := map[string]Config{
		"no connection":             {},
		"conn string and pool":      {ConnString: testdb.URL(), Pool: pool},
		"bad conn string":           {ConnString: "postgres://%%%"},
		"bad listen conn string":    {ConnString: testdb.URL(), ListenConnString: "postgres://%%%"},
		"bad schema":                func() Config { c := base(); c.Schema = "1abc"; return c }(),
		"quoted schema with period": func() Config { c := base(); c.Schema = `"a.b"`; return c }(),
		"supervise too short":       func() Config { c := base(); c.SuperviseInterval = time.Millisecond; return c }(),
		"maintenance too long":      func() Config { c := base(); c.MaintenanceInterval = 25 * time.Hour; return c }(),
		"queue cache negative":      func() Config { c := base(); c.QueueCacheInterval = -time.Second; return c }(),
		"cron monitor too long":     func() Config { c := base(); c.CronMonitorInterval = 46 * time.Second; return c }(),
		"clock monitor too long":    func() Config { c := base(); c.ClockMonitorInterval = 11 * time.Minute; return c }(),
		"negative attempts":         func() Config { c := base(); c.StartAttempts = -1; return c }(),
		"flow interval too short":   func() Config { c := base(); c.FlowInterval = 999 * time.Millisecond; return c }(),
		"flow interval too long":    func() Config { c := base(); c.FlowInterval = 25 * time.Hour; return c }(),
		"flow interval negative":    func() Config { c := base(); c.FlowInterval = -time.Second; return c }(),
		"stat retention negative":   func() Config { c := base(); c.QueueStatRetentionDays = -1; return c }(),
		"stat retention too long":   func() Config { c := base(); c.QueueStatRetentionDays = 366; return c }(),
		"reindex interval short":    func() Config { c := base(); c.ReindexInterval = 999 * time.Millisecond; return c }(),
		"reindex interval long":     func() Config { c := base(); c.ReindexInterval = 25 * time.Hour; return c }(),
		"reindex force":             func() Config { c := base(); c.ReindexOptions.Force = true; return c }(),
		"reindex min pages":         func() Config { c := base(); c.ReindexOptions.MinPages = Ptr(-1); return c }(),
		"reindex entries negative":  func() Config { c := base(); c.ReindexOptions.MaxEntriesPerPage = -1; return c }(),
		"reindex ratio negative":    func() Config { c := base(); c.ReindexOptions.MinSizeRatio = Ptr(-1.0); return c }(),
		"reindex bytes negative":    func() Config { c := base(); c.ReindexOptions.MaxIndexBytes = -1; return c }(),
	}
	for name, cfg := range cases {
		if _, err := New(cfg); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("%s: want ErrInvalidConfig, got %v", name, err)
		}
	}

	c, err := New(Config{Pool: pool, Schema: `"My-Schema"`})
	if err != nil {
		t.Fatal(err)
	}
	s := c.cfg
	if !s.migrate || !s.createSchema || !s.supervise || !s.schedule || !s.resolveFlows || s.startAttempts != 1 ||
		s.flowInterval != DefaultFlowInterval || DefaultFlowInterval != 5*time.Second ||
		s.superviseInterval != DefaultSuperviseInterval || s.monitorInterval != DefaultMonitorInterval ||
		s.maintenanceInterval != DefaultMaintenanceInterval || s.queueCacheInterval != DefaultQueueCacheInterval ||
		s.cronMonitorInterval != DefaultCronMonitorInterval || s.clockMonitorInterval != DefaultClockMonitorInterval ||
		s.persistQueueStats || s.queueStatRetentionDays != DefaultQueueStatRetentionDays || DefaultQueueStatRetentionDays != 7 ||
		!s.reindex || s.reindexInterval != DefaultReindexInterval || DefaultReindexInterval != 24*time.Hour {
		t.Errorf("defaults not applied: %+v", s)
	}
	if c.Schema() != `"My-Schema"` {
		t.Errorf("schema %q", c.Schema())
	}
	if c2, _ := New(Config{Pool: pool}); c2.Schema() != schema.DefaultName {
		t.Errorf("default schema %q", c2.Schema())
	}
}

func TestMethodsNeedStart(t *testing.T) {
	t.Parallel()
	c := newClient(t, testConfig(t))
	ctx := context.Background()
	if err := c.CreateQueue(ctx, "q", QueueOptions{}); !errors.Is(err, ErrNotStarted) {
		t.Errorf("CreateQueue before Start: %v", err)
	}
	if _, err := c.GetQueues(ctx, GetQueuesOptions{}); !errors.Is(err, ErrNotStarted) {
		t.Errorf("GetQueues before Start: %v", err)
	}
	if err := c.Stop(ctx); err != nil {
		t.Errorf("Stop before Start: %v", err)
	}
}

func TestStartStopRestart(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	c := startClient(t, testConfig(t))

	if err := c.Start(ctx); err != nil {
		t.Fatalf("second Start: %v", err)
	}
	mustCreate(t, c, "q", QueueOptions{})

	rt := c.rt.Load()
	if err := c.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.Stop(ctx); err != nil {
		t.Fatalf("second Stop: %v", err)
	}
	if _, err := c.GetQueue(ctx, "q"); !errors.Is(err, ErrNotStarted) {
		t.Errorf("GetQueue after Stop: %v", err)
	}
	// abay opened this pool, so Stop closed it.
	if _, err := rt.pool.Acquire(ctx); err == nil {
		t.Error("owned pool still open after Stop")
	}

	if err := c.Start(ctx); err != nil {
		t.Fatalf("restart: %v", err)
	}
	if q := mustGet(t, c, "q"); q.Name != "q" {
		t.Errorf("queue after restart: %+v", q)
	}
}

func TestCallerPoolStaysOpen(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := testdb.Pool(t, 4)
	c := startClient(t, Config{Pool: pool, Schema: testdb.Schema(t), Supervise: Ptr(false), Schedule: Ptr(false)})
	if err := c.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("caller pool closed by Stop: %v", err)
	}
}

func TestConcurrentStartStop(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	c := newClient(t, testConfig(t))

	var wg sync.WaitGroup
	errs := make(chan error, 64)
	for i := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if i%4 == 3 {
				if err := c.Stop(ctx); err != nil {
					errs <- err
				}
				return
			}
			if err := c.Start(ctx); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("concurrent Start/Stop: %v", err)
	}

	// Whatever the interleaving, the client ends in a consistent state and can be started.
	if err := c.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := c.GetQueues(ctx, GetQueuesOptions{}); err != nil {
		t.Fatal(err)
	}
}

func TestConcurrentStartersOneSchema(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cfg := testConfig(t)
	cfg.ConnString = strings.Replace(smallPoolURL(), "pool_max_conns=4", "pool_max_conns=2", 1)

	const n = 10
	clients := make([]*Client, n)
	for i := range clients {
		clients[i] = newClient(t, cfg)
	}
	var wg sync.WaitGroup
	errs := make([]error, n)
	for i, c := range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = c.Start(ctx)
		}()
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Errorf("client %d: %v", i, err)
		}
	}
	if n := queryInt(t, clients[0], `SELECT count(*) FROM `+cfg.Schema+`.version`); n != 1 {
		t.Errorf("version rows: %d", n)
	}
}

func TestStartMigrateFalse(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cfg := testConfig(t)
	cfg.Migrate = Ptr(false)
	c := newClient(t, cfg)
	if err := c.Start(ctx); !errors.Is(err, ErrSchemaNotInstalled) {
		t.Fatalf("want ErrSchemaNotInstalled, got %v", err)
	}

	// Installed by another client, the check-only client starts and works.
	installer := cfg
	installer.Migrate = nil
	startClient(t, installer)
	if err := c.Start(ctx); err != nil {
		t.Fatal(err)
	}
	mustCreate(t, c, "q", QueueOptions{})
}

// The start behaviour for older and newer schema versions is tested in schema_version_test.go.

func TestStartRetries(t *testing.T) {
	t.Parallel()
	rec := &recorder{}
	cfg := testConfig(t)
	cfg.Migrate = Ptr(false)
	cfg.StartAttempts = 2
	cfg.OnWarning = rec.onWarning
	c := newClient(t, cfg)

	began := time.Now()
	err := c.Start(context.Background())
	if !errors.Is(err, ErrSchemaNotInstalled) {
		t.Fatalf("want ErrSchemaNotInstalled, got %v", err)
	}
	if elapsed := time.Since(began); elapsed < time.Second {
		t.Errorf("second attempt did not wait: %s", elapsed)
	}
	if ws := rec.warningsOf(WarningStartRetry); len(ws) != 1 || ws[0].Data["attempts"] != 2 {
		t.Errorf("start_retry warnings: %+v", ws)
	}
}

// The wait between Start attempts doubles from 1s to maxStartRetryDelay and stays there, however
// many attempts are configured: the shift must not overflow into a negative or zero wait.
func TestStartRetryDelay(t *testing.T) {
	t.Parallel()
	for attempt, want := range map[int]time.Duration{
		1: time.Second, 2: 2 * time.Second, 5: 16 * time.Second, 6: maxStartRetryDelay,
		35: maxStartRetryDelay, 64: maxStartRetryDelay, 65: maxStartRetryDelay, 1 << 20: maxStartRetryDelay,
	} {
		if got := startRetryDelay(attempt); got != want {
			t.Errorf("startRetryDelay(%d) = %s, want %s", attempt, got, want)
		}
	}
}

func TestStopAbandonsStartRetry(t *testing.T) {
	t.Parallel()
	retrying := make(chan struct{}, 1)
	cfg := testConfig(t)
	cfg.Migrate = Ptr(false)
	cfg.StartAttempts = 10
	cfg.OnWarning = func(w Warning) {
		if w.Type == WarningStartRetry {
			retrying <- struct{}{}
		}
	}
	c := newClient(t, cfg)

	done := make(chan error, 1)
	go func() { done <- c.Start(context.Background()) }()
	<-retrying
	if err := c.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, ErrSchemaNotInstalled) {
			t.Errorf("Start returned %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Stop did not abandon the retry wait")
	}
}

func TestStartContextCancelled(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	cfg.Migrate = Ptr(false)
	cfg.StartAttempts = 10
	c := newClient(t, cfg)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	began := time.Now()
	if err := c.Start(ctx); err == nil {
		t.Fatal("Start succeeded")
	}
	if time.Since(began) > 3*time.Second {
		t.Error("cancelled context did not end the retries")
	}
}

func TestStartCaseVariant(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cfg := testConfig(t)
	upper := cfg
	upper.Schema = `"` + upperASCII(cfg.Schema) + `"`
	t.Cleanup(func() { testdb.Drop(t, upper.Schema) })
	startClient(t, upper)

	// The conflict fails every attempt the same way, so it is not retried.
	rec := &recorder{}
	retried := cfg
	retried.StartAttempts = 3
	retried.OnWarning = rec.onWarning
	c := newClient(t, retried)
	began := time.Now()
	if err := c.Start(ctx); !errors.Is(err, ErrSchemaCaseVariant) {
		t.Fatalf("want ErrSchemaCaseVariant, got %v", err)
	}
	if elapsed := time.Since(began); elapsed >= time.Second {
		t.Errorf("Start waited %s before returning ErrSchemaCaseVariant", elapsed)
	}
	if ws := rec.warningsOf(WarningStartRetry); len(ws) != 0 {
		t.Errorf("ErrSchemaCaseVariant was retried: %+v", ws)
	}
	cfg.AllowSchemaCaseVariant = true
	startClient(t, cfg)
}

func upperASCII(s string) string {
	b := []byte(s)
	for i, ch := range b {
		if ch >= 'a' && ch <= 'z' {
			b[i] = ch - 'a' + 'A'
		}
	}
	return string(b)
}

func TestStartWarnsAboutJobIndexes(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cfg := testConfig(t)
	rec := &recorder{}
	cfg.OnWarning = rec.onWarning
	c := startClient(t, cfg)
	if ws := rec.warningsOf(WarningJobIndexes); len(ws) != 0 {
		t.Fatalf("fresh install warned: %+v", ws)
	}
	mustCreate(t, c, "own", QueueOptions{Partition: true, Policy: PolicySingleton})
	table := mustGet(t, c, "own").Table
	if err := c.Stop(ctx); err != nil {
		t.Fatal(err)
	}

	// A healthy existing schema starts without the warning.
	if err := c.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if ws := rec.warningsOf(WarningJobIndexes); len(ws) != 0 {
		t.Fatalf("healthy schema warned: %+v", ws)
	}
	if err := c.Stop(ctx); err != nil {
		t.Fatal(err)
	}

	testdb.Exec(t, `DROP INDEX `+cfg.Schema+`.job_common_i11`)
	testdb.Exec(t, `DROP INDEX `+cfg.Schema+`.`+table+`_i2`)
	// An index left invalid, as by a failed or running concurrent build.
	testdb.Exec(t, `UPDATE pg_index SET indisvalid = false WHERE indexrelid = to_regclass($1)`, cfg.Schema+".job_common_i14")

	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start must not fail on index problems: %v", err)
	}
	ws := rec.warningsOf(WarningJobIndexes)
	if len(ws) != 1 {
		t.Fatalf("%d job_indexes warnings", len(ws))
	}
	missing, _ := ws[0].Data["missing"].([]string)
	invalid, _ := ws[0].Data["invalid"].([]string)
	// Tables are checked in name order, and a j<hash> table sorts before job_common.
	if strings.Join(missing, ",") != table+"_i2,job_common_i11" || strings.Join(invalid, ",") != "job_common_i14" {
		t.Errorf("missing %v invalid %v", missing, invalid)
	}
}

func TestOpError(t *testing.T) {
	t.Parallel()
	base := errors.New("boom")
	e := opError("refresh queue cache", "q", base)
	if !errors.Is(e, base) || e.Transient || IsTransient(e) {
		t.Errorf("%+v", e)
	}
	if !strings.Contains(e.Error(), "refresh queue cache") || !strings.Contains(e.Error(), "queue q") {
		t.Errorf("message %q", e.Error())
	}
	for _, code := range []string{"40P01", "40001", "57P01", "08006"} {
		err := opError("x", "", &pgconn.PgError{Code: code})
		if !err.Transient || !IsTransient(err) {
			t.Errorf("%s not transient", code)
		}
	}
	if IsTransient(&pgconn.PgError{Code: "23505"}) {
		t.Error("unique violation is transient")
	}
}

func TestRefreshErrorReachesOnError(t *testing.T) {
	t.Parallel()
	rec := &recorder{}
	cfg := testConfig(t)
	cfg.OnError = rec.onError
	c := startClient(t, cfg)
	rt := c.rt.Load()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	// A cancelled run is shutdown, not an error.
	c.refreshQueueCache(ctx, rt)
	testdb.Exec(t, `ALTER TABLE `+cfg.Schema+`.queue RENAME TO queue_gone`)
	c.refreshQueueCache(context.Background(), rt)
	testdb.Exec(t, `ALTER TABLE `+cfg.Schema+`.queue_gone RENAME TO queue`)
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if len(rec.errs) != 1 {
		t.Fatalf("%d errors: %v", len(rec.errs), rec.errs)
	}
	var op *OpError
	if !errors.As(rec.errs[0], &op) || op.Op != "refresh queue cache" || op.Transient {
		t.Errorf("%#v", rec.errs[0])
	}
}

func TestLoopSurvivesPanic(t *testing.T) {
	t.Parallel()
	rec := &recorder{}
	cfg := testConfig(t)
	cfg.OnError = rec.onError
	c := newClient(t, cfg)
	runs := make(chan struct{}, 8)
	c.components = append(c.components, &loop{name: "panicky", interval: 20 * time.Millisecond,
		run: func(*Client, context.Context, *runtime) {
			select {
			case runs <- struct{}{}:
			default:
			}
			panic("boom")
		}})
	if err := c.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		select {
		case <-runs:
		case <-time.After(5 * time.Second):
			t.Fatal("loop stopped after a panic")
		}
	}
}

func TestHookPanicIsRecovered(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	cfg.OnWarning = func(Warning) { panic("boom") }
	cfg.OnError = func(error) { panic("boom") }
	c := newClient(t, cfg)
	c.warn(Warning{Type: "x"})
	c.reportError(errors.New("x"))
}
