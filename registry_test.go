package abay

import (
	"context"
	"errors"
	"os"
	"regexp"
	goruntime "runtime"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dagimg-dot/abay/internal/plans"
	"github.com/dagimg-dot/abay/internal/testdb"
)

// Tests of the instance registry, after pg-boss's test/instanceTest.ts and test/registrarTest.ts.
// They assert on the instance table, read through GetInstances or a pool of their own.

// regRow is an instance row as the database holds it.
type regRow struct {
	startedOn, heartbeatOn time.Time
	stoppedOn              *time.Time
	live                   bool
}

// readReg reads instance id's row on pool, and reports whether there is one.
func readReg(t *testing.T, pool *pgxpool.Pool, schema, id string) (regRow, bool) {
	t.Helper()
	var r regRow
	err := pool.QueryRow(bg, `
    SELECT started_on, heartbeat_on, stopped_on,
      stopped_on IS NULL AND heartbeat_on >= `+schema+`.job_now() - heartbeat_seconds * 3 * interval '1 second'
    FROM `+schema+`.instance WHERE id = $1`, id).Scan(&r.startedOn, &r.heartbeatOn, &r.stoppedOn, &r.live)
	if err != nil {
		if strings.Contains(err.Error(), "no rows") {
			return r, false
		}
		t.Fatal(err)
	}
	return r, true
}

// onlyInstance returns the one registered instance.
func onlyInstance(t *testing.T, c *Client) Instance {
	t.Helper()
	rows, err := c.GetInstances(bg, GetInstancesOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 {
		t.Fatalf("%d instances, want 1: %+v", len(rows), rows)
	}
	return rows[0]
}

// registryConfig is testConfig with the registry on.
func registryConfig(t *testing.T) Config {
	cfg := testConfig(t)
	cfg.RegisterInstance = Ptr(true)
	return cfg
}

// instanceTest.ts "registers at start() with who it is and what it does".
func TestInstanceRegisters(t *testing.T) {
	t.Parallel()
	cfg := registryConfig(t)
	cfg.InstanceName = "billing-worker"
	cfg.PersistQueueStats = true
	cfg.MonitorInterval = 45 * time.Second
	cfg.WarningQueueSize = 500
	c := startClient(t, cfg)

	in := onlyInstance(t, c)
	if in.ID != c.InstanceID() || !regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`).MatchString(in.ID) {
		t.Fatalf("id %q, client %q", in.ID, c.InstanceID())
	}
	host, _ := os.Hostname()
	if in.Name != "billing-worker" || in.Host != host || in.PID != os.Getpid() || in.Version != abayVersion() || in.GoVersion != goruntime.Version() {
		t.Fatalf("identity %+v", in)
	}
	if in.Heartbeat != DefaultInstanceHeartbeat || in.Supervise || in.Schedule || !in.Migrate || !in.PersistQueueStats || in.PersistWarnings {
		t.Fatalf("settings %+v", in)
	}
	if len(in.Workers) != 0 || in.StoppedOn != nil || !in.Live || in.StartedOn.IsZero() || in.CrashRestarts != 0 || in.CrashRestartsSince != nil {
		t.Fatalf("state %+v", in)
	}
	if in.ApplicationName != "abay:"+in.ID[:8] {
		t.Fatalf("application_name %q", in.ApplicationName)
	}
	if in.PoolMax == nil || *in.PoolMax != 4 || in.PoolTotal == nil || *in.PoolTotal < 1 || in.PoolIdle == nil || in.PoolWaiting != nil {
		t.Fatalf("pool %v %v %v %v", in.PoolMax, in.PoolTotal, in.PoolIdle, in.PoolWaiting)
	}
	// Rates need two samples, so the first carries limits and memory but no CPU yet.
	m := in.Metrics
	if m == nil || m.CPU != nil || m.SchedLatency != nil || m.CPULimit <= 0 || m.HeapUsed == nil || *m.HeapUsed <= 0 || m.Goroutines <= 0 {
		t.Fatalf("metrics %+v", m)
	}
	if goruntime.GOOS == "linux" && (m.RSS == nil || *m.RSS <= 0) {
		t.Fatalf("rss %v", m.RSS)
	}
	// instanceTest.ts "records the options it runs with, and nothing that connects to the database".
	cf := in.Config
	if cf["adapter"] != "abay" || cf["supervise"] != false || cf["monitorIntervalSeconds"] != 45.0 || cf["warningQueueSize"] != 500.0 ||
		cf["poolMaxConns"] != 4.0 || cf["instanceHeartbeatSeconds"] != 30.0 {
		t.Fatalf("config %v", cf)
	}
	for _, key := range []string{"connString", "pool", "password", "host", "database", "user", "onError", "onWarning", "applicationName", "startAttempt"} {
		if _, ok := cf[key]; ok {
			t.Fatalf("config records %q: %v", key, cf)
		}
	}
	// index.ts:102-111: the connections carry the name, so pg_stat_activity joins to the row.
	if n := queryInt(t, c, `SELECT count(*) FROM pg_stat_activity WHERE application_name = $1`, in.ApplicationName); n < 1 {
		t.Fatalf("%d backends named %s", n, in.ApplicationName)
	}
}

// instanceTest.ts "marks a stopped instance stopped, and a restart live again under the same id".
// Stop marks the row after every component has stopped, and a Stop whose context has already
// ended still marks it.
func TestInstanceStopAndRestart(t *testing.T) {
	t.Parallel()
	cfg := registryConfig(t)
	c := startClient(t, cfg)
	id := c.InstanceID()
	reader := testdb.Pool(t, 2)
	first, ok := readReg(t, reader, cfg.Schema, id)
	if !ok || !first.live {
		t.Fatalf("registered row %+v, %v", first, ok)
	}
	if err := c.Stop(bg); err != nil {
		t.Fatal(err)
	}
	stopped, _ := readReg(t, reader, cfg.Schema, id)
	if stopped.stoppedOn == nil || stopped.live {
		t.Fatalf("stopped row %+v", stopped)
	}

	if err := c.Start(bg); err != nil {
		t.Fatal(err)
	}
	if c.InstanceID() != id {
		t.Fatalf("id changed across Stop and Start: %s, %s", id, c.InstanceID())
	}
	again, _ := readReg(t, reader, cfg.Schema, id)
	if again.stoppedOn != nil || !again.live || !again.startedOn.After(first.startedOn) {
		t.Fatalf("restarted row %+v, first %+v", again, first)
	}

	done, cancel := context.WithCancel(bg)
	cancel()
	_ = c.Stop(done)
	if r, _ := readReg(t, reader, cfg.Schema, id); r.stoppedOn == nil {
		t.Fatalf("a Stop with an ended context left the row live: %+v", r)
	}
}

// instanceTest.ts "records each work() call on the heartbeat, its workers folded into one entry".
func TestInstanceHeartbeat(t *testing.T) {
	t.Parallel()
	cfg := registryConfig(t)
	cfg.InstanceHeartbeat = time.Second
	c := startClient(t, cfg)
	first := onlyInstance(t, c)
	mustCreate(t, c, "q", QueueOptions{})
	workID := mustWork(t, c, "q", func(context.Context, []*Job) error { return nil }, WorkOptions{
		LocalConcurrency: 2, BatchSize: 3, PollingInterval: 500 * time.Millisecond, IncludeMetadata: true, MaxPriority: Ptr(5),
	})
	mustSend(t, c, "q", nil, SendOptions{})

	var in Instance
	waitFor(t, eventually, "a heartbeat recording the finished batch", func() bool {
		in = onlyInstance(t, c)
		return len(in.Workers) == 1 && in.Workers[0].LastJobEndedOn != nil
	})
	w := in.Workers[0]
	if w.ID != workID || w.Queue != "q" || w.LocalConcurrency != 2 || w.BatchSize != 3 || w.PollingInterval != 500*time.Millisecond || w.Active != 0 {
		t.Fatalf("worker %+v", w)
	}
	if len(w.Options) != 2 || w.Options["includeMetadata"] != true || w.Options["maxPriority"] != 5.0 {
		t.Fatalf("options %v", w.Options)
	}
	if w.LastFetchedOn == nil || w.LastErrorOn != nil {
		t.Fatalf("times %+v", w)
	}
	if !in.HeartbeatOn.After(first.HeartbeatOn) || !in.StartedOn.Equal(first.StartedOn) {
		t.Fatalf("heartbeat %v after %v, started %v and %v", in.HeartbeatOn, first.HeartbeatOn, in.StartedOn, first.StartedOn)
	}
	if in.Metrics == nil || in.Metrics.CPU == nil || *in.Metrics.CPU < 0 {
		t.Fatalf("metrics after a heartbeat %+v", in.Metrics)
	}
}

// instanceTest.ts "reads as quiet once three heartbeats are missed".
func TestInstanceQuietAfterThreeBeats(t *testing.T) {
	t.Parallel()
	cfg := registryConfig(t)
	cfg.InstanceHeartbeat = time.Minute
	c := startClient(t, cfg)
	id := c.InstanceID()
	execSQL(t, c, `UPDATE `+cfg.Schema+`.instance SET heartbeat_on = heartbeat_on - interval '179 seconds' WHERE id = $1`, id)
	if !onlyInstance(t, c).Live {
		t.Fatal("dead before three missed beats")
	}
	execSQL(t, c, `UPDATE `+cfg.Schema+`.instance SET heartbeat_on = heartbeat_on - interval '2 seconds' WHERE id = $1`, id)
	if onlyInstance(t, c).Live {
		t.Fatal("live after three missed beats")
	}
}

// instanceTest.ts "puts a missing row back on the next heartbeat, with the start it registered".
func TestInstanceRowRestored(t *testing.T) {
	t.Parallel()
	cfg := registryConfig(t)
	cfg.InstanceHeartbeat = time.Second
	c := startClient(t, cfg)
	registered := onlyInstance(t, c)
	execSQL(t, c, `DELETE FROM `+cfg.Schema+`.instance`)
	reader := testdb.Pool(t, 1)
	var row regRow
	waitFor(t, eventually, "the row back", func() bool {
		var ok bool
		row, ok = readReg(t, reader, cfg.Schema, registered.ID)
		return ok
	})
	if !row.startedOn.Equal(registered.StartedOn) || !row.live {
		t.Fatalf("restored row %+v, registered %v", row, registered.StartedOn)
	}
}

// registrarTest.ts "emits a failed registration, registers again on the next beat": a heartbeat
// that fails is reported through OnError, never stops the client, and the next one succeeds.
func TestInstanceHeartbeatFailureRecovers(t *testing.T) {
	t.Parallel()
	rec := &recorder{}
	cfg := registryConfig(t)
	cfg.InstanceHeartbeat = time.Second
	cfg.OnError = rec.onError
	c := startClient(t, cfg)
	id := c.InstanceID()
	reader := testdb.Pool(t, 1)
	execSQL(t, c, `ALTER TABLE `+cfg.Schema+`.instance RENAME TO instance_gone`)
	failed := func() bool {
		rec.mu.Lock()
		defer rec.mu.Unlock()
		for _, err := range rec.errs {
			var op *OpError
			if errors.As(err, &op) && op.Op == "instance heartbeat" {
				return true
			}
		}
		return false
	}
	waitFor(t, eventually, "a failed heartbeat reported", failed)
	var before time.Time
	if err := reader.QueryRow(bg, `SELECT heartbeat_on FROM `+cfg.Schema+`.instance_gone WHERE id = $1`, id).Scan(&before); err != nil {
		t.Fatal(err)
	}
	execSQL(t, c, `ALTER TABLE `+cfg.Schema+`.instance_gone RENAME TO instance`)
	waitFor(t, eventually, "a heartbeat after the failure", func() bool {
		r, ok := readReg(t, reader, cfg.Schema, id)
		return ok && r.heartbeatOn.After(before)
	})
	if _, err := c.GetQueues(bg, GetQueuesOptions{}); err != nil {
		t.Fatalf("client unusable after a failed heartbeat: %v", err)
	}
}

// Stop with context.Background() does not wait for a heartbeat that gets no answer: the beat in
// flight is cancelled, and only the stop mark, bounded by stopFinalTimeout, is waited for. Here
// both wait on a row lock that the test holds.
func TestInstanceStopCancelsStuckHeartbeat(t *testing.T) {
	t.Parallel()
	cfg := registryConfig(t)
	cfg.InstanceHeartbeat = time.Second
	c := startClient(t, cfg)
	id := c.InstanceID()
	reader := testdb.Pool(t, 2)
	tx, err := reader.Begin(bg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(bg) }()
	if _, err := tx.Exec(bg, `SELECT 1 FROM `+cfg.Schema+`.instance WHERE id = $1 FOR UPDATE`, id); err != nil {
		t.Fatal(err)
	}
	// Matched on the statement's start: pg_stat_activity keeps the first track_activity_query_size
	// bytes (1 kB by default), and with simple_protocol the heartbeat's JSON parameters are written
	// into the text before its ON CONFLICT clause.
	waitFor(t, eventually, "a heartbeat waiting on the row lock", func() bool {
		var n int
		err := reader.QueryRow(bg, `SELECT count(*)::int FROM pg_stat_activity
      WHERE wait_event_type = 'Lock' AND query LIKE '%INSERT INTO%' || $1 || '%instance (id, name%'`, cfg.Schema).Scan(&n)
		if err != nil {
			t.Fatal(err)
		}
		return n > 0
	})
	start := time.Now()
	stopped := make(chan error, 1)
	go func() { stopped <- c.Stop(bg) }()
	// Waiting for the beat would take until registryOpTimeout ends it; the stop mark alone takes
	// stopFinalTimeout.
	limit := registryOpTimeout / 2
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatalf("Stop: %v", err)
		}
		t.Logf("Stop returned after %s with a heartbeat stuck on a lock", time.Since(start).Round(time.Millisecond))
	case <-time.After(limit):
		_ = tx.Rollback(bg)
		<-stopped
		t.Fatalf("Stop(context.Background()) took %s, want under %s: it waited for the stuck heartbeat", time.Since(start).Round(time.Millisecond), limit)
	}
}

// Two clients on one schema are listed oldest first with their own fields; GetInstances pages by
// Limit and After and validates both (index.ts getInstances, attorney.ts assertListLimit and
// assertListAfter; registrar.ts getInstances on a deleted After).
func TestGetInstancesPages(t *testing.T) {
	t.Parallel()
	cfg := registryConfig(t)
	cfg.InstanceName = "api"
	a := startClient(t, cfg)
	cfg.InstanceName = "worker"
	cfg.Supervise = Ptr(true)
	b := startClient(t, cfg)

	all, err := a.GetInstances(bg, GetInstancesOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 2 || all[0].ID != a.InstanceID() || all[1].ID != b.InstanceID() {
		t.Fatalf("instances %+v", all)
	}
	if all[0].Name != "api" || all[0].Supervise || all[1].Name != "worker" || !all[1].Supervise || !all[0].Live || !all[1].Live {
		t.Fatalf("fields %+v", all)
	}
	if all[0].ApplicationName == all[1].ApplicationName {
		t.Fatalf("both named %q", all[0].ApplicationName)
	}

	page, err := b.GetInstances(bg, GetInstancesOptions{Limit: 1})
	if err != nil || len(page) != 1 || page[0].ID != a.InstanceID() {
		t.Fatalf("first page %+v, %v", page, err)
	}
	page, err = b.GetInstances(bg, GetInstancesOptions{Limit: 1, After: strings.ToUpper(page[0].ID)})
	if err != nil || len(page) != 1 || page[0].ID != b.InstanceID() {
		t.Fatalf("second page %+v, %v", page, err)
	}
	page, err = b.GetInstances(bg, GetInstancesOptions{After: b.InstanceID()})
	if err != nil || len(page) != 0 {
		t.Fatalf("past the end %+v, %v", page, err)
	}
	if _, err := b.GetInstances(bg, GetInstancesOptions{After: "00000000-0000-4000-8000-000000000001"}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("After a deleted instance: %v", err)
	}
	for _, bad := range []GetInstancesOptions{{Limit: -1}, {Limit: listLimitMax + 1}, {After: "x"}} {
		if _, err := b.GetInstances(bg, bad); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("%+v: %v", bad, err)
		}
	}
	if _, err := b.GetInstances(bg, GetInstancesOptions{Limit: listLimitMax}); err != nil {
		t.Fatal(err)
	}
	stopped, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stopped.GetInstances(bg, GetInstancesOptions{}); !errors.Is(err, ErrNotStarted) {
		t.Fatalf("before Start: %v", err)
	}
}

// instanceTest.ts "does not register with registerInstance off, and leaves the connections their
// default name", "keeps a name the caller gave the connections", and a caller's pool, which abay
// never renames. The supervise pass maintains the registry with the registry off.
func TestInstanceApplicationName(t *testing.T) {
	t.Parallel()
	appName := func(t *testing.T, c *Client) string {
		rt, err := c.runtime()
		if err != nil {
			t.Fatal(err)
		}
		var name string
		if err := rt.pool.QueryRow(bg, `SELECT current_setting('application_name')`).Scan(&name); err != nil {
			t.Fatal(err)
		}
		return name
	}
	t.Run("off", func(t *testing.T) {
		t.Parallel()
		cfg := registryConfig(t)
		cfg.RegisterInstance = Ptr(false)
		c := startClient(t, cfg)
		if got := appName(t, c); got != "" {
			t.Fatalf("application_name %q", got)
		}
		// The pass maintains the registry even so (boss.ts #maintainInstances).
		execSQL(t, c, `
      INSERT INTO `+cfg.Schema+`.instance (id, host, pid, version, go_version, heartbeat_seconds,
        supervise, schedule, migrate, persist_queue_stats, persist_warnings, started_on, heartbeat_on)
      VALUES ('00000000-0000-4000-8000-000000000001', 'gone', 1, 'v0.0.0', 'go1.25.0', 30, true, true, true, false, false,
        now() - interval '8 days', now() - interval '8 days')`)
		if err := c.Supervise(bg); err != nil {
			t.Fatal(err)
		}
		if rows, err := c.GetInstances(bg, GetInstancesOptions{}); err != nil || len(rows) != 0 {
			t.Fatalf("instances %+v, %v", rows, err)
		}
	})
	t.Run("named by the caller", func(t *testing.T) {
		t.Parallel()
		cfg := registryConfig(t)
		cfg.ConnString += "&application_name=billing"
		c := startClient(t, cfg)
		if got := appName(t, c); got != "billing" {
			t.Fatalf("application_name %q", got)
		}
		if in := onlyInstance(t, c); in.ApplicationName != "billing" {
			t.Fatalf("recorded %q", in.ApplicationName)
		}
	})
	t.Run("caller pool", func(t *testing.T) {
		t.Parallel()
		cfg := registryConfig(t)
		cfg.ConnString = ""
		cfg.Pool = testdb.Pool(t, 3)
		c := startClient(t, cfg)
		if got := appName(t, c); got != "" {
			t.Fatalf("application_name %q on the caller's pool", got)
		}
		in := onlyInstance(t, c)
		if in.ApplicationName != "" || in.Config["adapter"] != "caller" || in.PoolMax == nil || *in.PoolMax != 3 {
			t.Fatalf("instance %+v", in)
		}
	})
}

// The registry's Config fields are validated (attorney.ts applyInstanceConfig).
func TestInstanceConfigValidation(t *testing.T) {
	t.Parallel()
	for _, d := range []time.Duration{500 * time.Millisecond, 1500 * time.Millisecond, time.Hour + time.Second, -time.Second} {
		if _, err := New(Config{ConnString: testdb.URL(), InstanceHeartbeat: d}); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("InstanceHeartbeat %s: %v", d, err)
		}
	}
	for _, d := range []time.Duration{time.Second, time.Hour} {
		if _, err := New(Config{ConnString: testdb.URL(), InstanceHeartbeat: d}); err != nil {
			t.Fatalf("InstanceHeartbeat %s: %v", d, err)
		}
	}
}

// insertLives inserts rows for other lives on this host's registry, as instanceTest.ts's life
// helper does: started and last heard from startedAgo and beatAgo seconds ago.
func insertLife(t *testing.T, c *Client, name string, startedAgo, beatAgo float64, stopped bool, pid int) {
	t.Helper()
	host, _ := os.Hostname()
	execSQL(t, c, `
    INSERT INTO `+c.Schema()+`.instance (id, name, host, pid, version, go_version, heartbeat_seconds,
      supervise, schedule, migrate, persist_queue_stats, persist_warnings, started_on, heartbeat_on, stopped_on)
    VALUES (gen_random_uuid(), $1, $2, $3, 'v0.0.0', 'go1.25.0', 30, false, false, false, false, false,
      now() - $4::float * interval '1 second', now() - $5::float * interval '1 second',
      CASE WHEN $6::bool THEN now() - $5::float * interval '1 second' END)`,
		name, host, pid, startedAgo, beatAgo, stopped)
}

// mine is the newest row of name that is not stopped: the life the test started.
func mine(t *testing.T, c *Client, name string) Instance {
	t.Helper()
	rows, err := c.GetInstances(bg, GetInstancesOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var out Instance
	for _, r := range rows {
		if r.Name == name && r.StoppedOn == nil && !r.StartedOn.Before(out.StartedOn) {
			out = r
		}
	}
	return out
}

// A seeding client: registry off, so it writes no row of its own.
func seedClient(t *testing.T) (*Client, Config) {
	cfg := registryConfig(t)
	cfg.RegisterInstance = Ptr(false)
	return startClient(t, cfg), cfg
}

// instanceTest.ts "counts the lives that crashed in a row before this one, back to the last clean
// stop", "counts an earlier process that reused this pid at once" and "keeps counting past the
// rows the pruning removes".
func TestInstanceCrashRestarts(t *testing.T) {
	t.Parallel()
	t.Run("streak", func(t *testing.T) {
		t.Parallel()
		seed, cfg := seedClient(t)
		insertLife(t, seed, "billing-worker", 3600, 3000, false, 1)
		insertLife(t, seed, "billing-worker", 2400, 1800, true, 1)
		for _, ago := range []float64{1500, 900, 300} {
			insertLife(t, seed, "billing-worker", ago+300, ago, false, 1)
		}
		insertLife(t, seed, "other", 200, 100, false, 1)
		cfg.RegisterInstance, cfg.InstanceName = Ptr(true), "billing-worker"
		c := startClient(t, cfg)
		row := mine(t, c, "billing-worker")
		if row.ID != c.InstanceID() || row.CrashRestarts != 3 || row.CrashRestartsSince == nil {
			t.Fatalf("row %+v", row)
		}
		if since := time.Since(*row.CrashRestartsSince); since < 1400*time.Second || since > 1600*time.Second {
			t.Fatalf("since %s ago", since)
		}
		// Each crashed life carries the count before it, so the earliest kept row can stand for
		// pruned ones.
		rows, _ := c.GetInstances(bg, GetInstancesOptions{})
		var counts []int
		for _, r := range rows {
			if r.Name == "billing-worker" && !r.Live && r.StoppedOn == nil {
				counts = append(counts, r.CrashRestarts)
			}
		}
		if len(counts) != 4 || counts[0] != 0 || counts[1] != 0 || counts[2] != 1 || counts[3] != 2 {
			t.Fatalf("counts %v", counts)
		}
	})
	t.Run("pid reused", func(t *testing.T) {
		t.Parallel()
		seed, cfg := seedClient(t)
		uptime := time.Since(processStart).Seconds()
		insertLife(t, seed, "pid-one", uptime+600, uptime+5, false, os.Getpid())
		cfg.RegisterInstance, cfg.InstanceName = Ptr(true), "pid-one"
		c := startClient(t, cfg)
		if n := mine(t, c, "pid-one").CrashRestarts; n != 1 {
			t.Fatalf("%d crash restarts, want 1", n)
		}
	})
	t.Run("past the pruning", func(t *testing.T) {
		t.Parallel()
		kept := plans.InstanceDeadKeptPerName
		seed, cfg := seedClient(t)
		for k := kept + 5; k >= 1; k-- {
			insertLife(t, seed, "looping", float64(k*600+300), float64(k*600), false, 1)
		}
		cfg.RegisterInstance, cfg.InstanceName = Ptr(true), "looping"
		first := startClient(t, cfg)
		if n := mine(t, first, "looping").CrashRestarts; n != kept+5 {
			t.Fatalf("%d crash restarts, want %d", n, kept+5)
		}
		// It crashes too: quiet by now, and never stopped.
		if err := first.Stop(bg); err != nil {
			t.Fatal(err)
		}
		execSQL(t, seed, `UPDATE `+cfg.Schema+`.instance SET stopped_on = NULL, heartbeat_on = now() - interval '5 minutes',
      started_on = now() - interval '6 minutes', pid = 1 WHERE id = $1`, first.InstanceID())
		second := startClient(t, cfg)
		if n := mine(t, second, "looping").CrashRestarts; n != kept+6 {
			t.Fatalf("%d crash restarts, want %d", n, kept+6)
		}
		if n := queryInt(t, seed, `SELECT count(*) FROM `+cfg.Schema+`.instance WHERE name = 'looping' AND stopped_on IS NULL`); n != kept+1 {
			t.Fatalf("%d rows of the name, want %d", n, kept+1)
		}
	})
	// instanceTest.ts "does not count a sibling process that keeps beating".
	t.Run("sibling", func(t *testing.T) {
		t.Parallel()
		seed, cfg := seedClient(t)
		host, _ := os.Hostname()
		execSQL(t, seed, `
      INSERT INTO `+cfg.Schema+`.instance (id, name, host, pid, version, go_version, heartbeat_seconds,
        supervise, schedule, migrate, persist_queue_stats, persist_warnings, started_on, heartbeat_on)
      VALUES (gen_random_uuid(), 'cluster', $1, 4242, 'v0.0.0', 'go1.25.0', 1, false, false, false, false, false,
        now() - interval '60 seconds', now() - interval '0.5 seconds')`, host)
		cfg.RegisterInstance, cfg.InstanceName = Ptr(true), "cluster"
		c := startClient(t, cfg)
		// Past the moment it would have gone quiet, and the recount that follows.
		for until := time.Now().Add(6 * time.Second); time.Now().Before(until); time.Sleep(300 * time.Millisecond) {
			execSQL(t, seed, `UPDATE `+cfg.Schema+`.instance SET heartbeat_on = now() WHERE pid = 4242`)
		}
		if n := mine(t, c, "cluster").CrashRestarts; n != 0 {
			t.Fatalf("%d crash restarts for a live sibling", n)
		}
	})
	// instanceTest.ts "counts a life that crashed moments ago once it would have gone quiet": the
	// registry counts again when the row would go quiet.
	t.Run("recount", func(t *testing.T) {
		t.Parallel()
		seed, cfg := seedClient(t)
		host, _ := os.Hostname()
		execSQL(t, seed, `
      INSERT INTO `+cfg.Schema+`.instance (id, name, host, pid, version, go_version, heartbeat_seconds,
        supervise, schedule, migrate, persist_queue_stats, persist_warnings, started_on, heartbeat_on)
      VALUES (gen_random_uuid(), 'fast-loop', $1, 1, 'v0.0.0', 'go1.25.0', 1, false, false, false, false, false,
        now() - interval '60 seconds', now() - interval '0.5 seconds')`, host)
		cfg.RegisterInstance, cfg.InstanceName = Ptr(true), "fast-loop"
		c := startClient(t, cfg)
		if n := mine(t, c, "fast-loop").CrashRestarts; n != 0 {
			t.Fatalf("%d crash restarts before the row went quiet", n)
		}
		reader := testdb.Pool(t, 1)
		waitFor(t, eventually, "the recount", func() bool {
			var n int
			if err := reader.QueryRow(bg, `SELECT crash_restarts FROM `+cfg.Schema+`.instance WHERE id = $1`, c.InstanceID()).Scan(&n); err != nil {
				t.Fatal(err)
			}
			return n == 1
		})
	})
}

// instanceTest.ts "registering keeps the newest 20 dead rows for its name, and leaves live rows and
// other names alone" and "an unnamed instance keeps the newest dead rows for its host".
func TestInstancePrunesLives(t *testing.T) {
	t.Parallel()
	kept := plans.InstanceDeadKeptPerName
	lives := func(t *testing.T, c *Client, n int, name any, host, state string, from int) {
		execSQL(t, c, `
      INSERT INTO `+c.Schema()+`.instance (id, name, host, pid, version, go_version, heartbeat_seconds,
        supervise, schedule, migrate, persist_queue_stats, persist_warnings, started_on, heartbeat_on, stopped_on)
      SELECT gen_random_uuid(), $1, $2, 1000 + i, 'v0.0.0', 'go1.25.0', 30, false, false, false, false, false,
        now() - (i + 10) * interval '1 minute',
        CASE WHEN $3 = 'live' THEN now() - interval '1 second' ELSE now() - (i + 10) * interval '1 minute' + interval '30 seconds' END,
        CASE WHEN $3 = 'stopped' THEN now() - (i + 10) * interval '1 minute' + interval '30 seconds' END
      FROM generate_series($4::int, $4::int + $5::int - 1) i`, name, host, state, from, n)
	}
	t.Run("named", func(t *testing.T) {
		t.Parallel()
		seed, cfg := seedClient(t)
		lives(t, seed, kept+5, "billing-worker", "jobs-03", "quiet", 0)
		lives(t, seed, 1, "billing-worker", "jobs-03", "stopped", kept+5)
		lives(t, seed, 2, "billing-worker", "jobs-04", "live", 0)
		lives(t, seed, 3, "other", "jobs-03", "quiet", 0)
		newest := queryInt(t, seed, `SELECT count(*) FROM `+cfg.Schema+`.instance WHERE name = 'billing-worker' AND started_on > now() - $1::int * interval '1 minute'`, 10+kept)
		cfg.RegisterInstance, cfg.InstanceName = Ptr(true), "billing-worker"
		c := startClient(t, cfg)
		count := func(where string, args ...any) int {
			return queryInt(t, c, `SELECT count(*) FROM `+cfg.Schema+`.instance WHERE `+where, args...)
		}
		if n := count(`name = 'billing-worker' AND pid >= 1000 AND host = 'jobs-03'`); n != kept {
			t.Fatalf("%d dead rows kept, want %d", n, kept)
		}
		// The ones kept are the newest: every dead row that started within the kept window is still
		// there, and the new row is one more.
		if n := count(`name = 'billing-worker' AND started_on > now() - $1::int * interval '1 minute'`, 10+kept); n != newest+1 {
			t.Fatalf("%d newest rows, want %d", n, newest+1)
		}
		if count(`host = 'jobs-04'`) != 2 || count(`name = 'other'`) != 3 {
			t.Fatal("pruned a live row or another name")
		}
	})
	t.Run("unnamed", func(t *testing.T) {
		t.Parallel()
		seed, cfg := seedClient(t)
		host, _ := os.Hostname()
		lives(t, seed, kept+2, nil, host, "quiet", 0)
		lives(t, seed, kept+2, nil, "elsewhere", "quiet", 0)
		lives(t, seed, kept+2, "named", host, "quiet", 0)
		cfg.RegisterInstance = Ptr(true)
		c := startClient(t, cfg)
		count := func(where string, args ...any) int {
			return queryInt(t, c, `SELECT count(*) FROM `+cfg.Schema+`.instance WHERE `+where, args...)
		}
		if n := count(`name IS NULL AND host = $1 AND id <> $2`, host, c.InstanceID()); n != kept {
			t.Fatalf("%d dead rows of this host kept, want %d", n, kept)
		}
		if count(`name IS NULL AND host = 'elsewhere'`) != kept+2 || count(`name = 'named'`) != kept+2 {
			t.Fatal("pruned another host or a named row")
		}
	})
}

// The warnings pg-boss tags with its instance carry the instance id (notifier.ts:111): here the
// listener's, after its connection, found by the registry's application_name, is terminated.
func TestInstanceWarningData(t *testing.T) {
	t.Parallel()
	rec := &recorder{}
	cfg := registryConfig(t)
	cfg.ListenNotify = nil
	cfg.OnWarning = rec.onWarning
	c := startClient(t, cfg)
	waitFor(t, eventually, "LISTEN established", c.workers.listening.Load)
	killed := queryInt(t, c, `SELECT count(pg_terminate_backend(pid))::int FROM pg_stat_activity
		WHERE application_name = $1 AND pid <> pg_backend_pid()
		  AND (query ILIKE 'listen %' OR query ILIKE '%pg_listening_channels%')`, "abay:"+c.InstanceID()[:8])
	if killed != 1 {
		t.Fatalf("terminated %d listener backends, want 1", killed)
	}
	waitFor(t, eventually, "the listener warning", func() bool {
		return len(rec.warningsOf(WarningListenNotifyUnavailable)) > 0
	})
	if w := rec.warningsOf(WarningListenNotifyUnavailable)[0]; w.Data["instance"] != c.InstanceID() {
		t.Fatalf("warning data %v", w.Data)
	}
}

// A name from PGAPPNAME is the connection settings' choice too, so abay keeps it. Not parallel:
// it sets the environment.
func TestInstanceKeepsPGAPPNAME(t *testing.T) {
	t.Setenv("PGAPPNAME", "from-env")
	c, err := New(Config{ConnString: testdb.URL()})
	if err != nil {
		t.Fatal(err)
	}
	if got := c.cfg.poolConfig.ConnConfig.RuntimeParams["application_name"]; got != "from-env" {
		t.Fatalf("application_name %q", got)
	}
	_ = os.Unsetenv("PGAPPNAME") // t.Setenv restores it when the test ends
	c, err = New(Config{ConnString: testdb.URL()})
	if err != nil {
		t.Fatal(err)
	}
	if got := c.cfg.poolConfig.ConnConfig.RuntimeParams["application_name"]; got != "abay:"+c.InstanceID()[:8] {
		t.Fatalf("application_name %q", got)
	}
	c, err = New(Config{ConnString: testdb.URL(), RegisterInstance: Ptr(false)})
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := c.cfg.poolConfig.ConnConfig.RuntimeParams["application_name"]; ok {
		t.Fatalf("application_name %q without the registry", got)
	}
}
