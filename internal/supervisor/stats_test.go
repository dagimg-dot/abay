package supervisor_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dagimg-dot/abay"
	"github.com/dagimg-dot/abay/internal/claimtimer/clocktest"
	"github.com/dagimg-dot/abay/internal/pgdb"
	"github.com/dagimg-dot/abay/internal/plans"
	"github.com/dagimg-dot/abay/internal/supervisor"
	"github.com/dagimg-dot/abay/internal/testdb"
)

// gauges is a queue row's cached statistics.
type gauges struct {
	deferred, blocked, queued, ready, active, failed, total int
	retained                                                *int
	singletons                                              []string
	readyHistory                                            []int32
	monitorOn, claimOn                                      *time.Time
}

func (e *env) gauges(queue string) gauges {
	e.t.Helper()
	var g gauges
	err := e.pool.QueryRow(bg, `
    SELECT deferred_count, blocked_count, queued_count, ready_count, active_count, failed_count,
      total_count, retained_count, singletons_active, ready_history, monitor_on, monitor_claim_on
    FROM `+e.schema+`.queue WHERE name = $1`, queue).Scan(
		&g.deferred, &g.blocked, &g.queued, &g.ready, &g.active, &g.failed, &g.total, &g.retained,
		&g.singletons, &g.readyHistory, &g.monitorOn, &g.claimOn)
	if err != nil {
		e.t.Fatal(err)
	}
	return g
}

// warningsOf returns the warnings of one kind the log received.
func (l *errorLog) warningsOf(kind string) []warning {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []warning
	for _, w := range l.warnings {
		if w.kind == kind {
			out = append(out, w)
		}
	}
	return out
}

// holdStatsLock holds the stats try-lock of e's schema on a connection of its own until the test
// ends or release is called.
func (e *env) holdStatsLock() (release func()) {
	e.t.Helper()
	conn, err := pgx.Connect(bg, testdb.URL())
	if err != nil {
		e.t.Fatal(err)
	}
	tx, err := conn.Begin(bg)
	if err != nil {
		e.t.Fatal(err)
	}
	if _, err := tx.Exec(bg, `SELECT pg_advisory_xact_lock(`+pgdb.AdvisoryLockKeySQL("$1")+`)`, pgdb.AdvisoryLockName(e.schema, plans.LockQueueStats)); err != nil {
		e.t.Fatal(err)
	}
	var once sync.Once
	release = func() {
		once.Do(func() {
			_ = tx.Rollback(bg)
			_ = conn.Close(bg)
		})
	}
	e.t.Cleanup(release)
	return release
}

// Every gauge after one pass, on the shared table and on a queue's own table (cacheQueueStats and
// getQueueStats, plans.ts:4873-5145): deferred, blocked (a flow child), ready including a retry,
// queued, active, failed, total with the completed and cancelled jobs, the retained count once the
// maintenance pass has walked the queue, singletons_active and ready_history. A queue in the same
// table that the pass was not asked about is not counted.
func TestStatsGauges(t *testing.T) {
	t.Parallel()
	sharedOrPartitioned(t, func(t *testing.T, partition bool) {
		e := newEnv(t)
		e.queue("parent", abay.QueueOptions{})
		e.queue("q", abay.QueueOptions{Partition: partition, RetryLimit: abay.Ptr(1)})
		e.queue("single", abay.QueueOptions{Partition: partition, Policy: abay.PolicySingleton})
		e.queue("other", abay.QueueOptions{Partition: partition})
		s, log := e.sup(supervisor.Config{})

		// Built in this order so each fetch takes the job meant for it.
		done := e.completed("q", 2)
		cancelled := e.send("q", abay.SendOptions{})
		if res, err := e.c.CancelByID(bg, "q", []string{cancelled}, abay.SettleOptions{}); err != nil || res.Affected != 1 {
			t.Fatalf("cancel = %+v, %v", res, err)
		}
		failed := e.active("q", abay.SendOptions{RetryLimit: abay.Ptr(0)})
		if res, err := e.c.FailByID(bg, "q", []string{failed}, nil, abay.SettleOptions{}); err != nil || res.Affected != 1 {
			t.Fatalf("fail = %+v, %v", res, err)
		}
		e.active("q", abay.SendOptions{})
		retry := e.active("q", abay.SendOptions{})
		if res, err := e.c.FailByID(bg, "q", []string{retry}, nil, abay.SettleOptions{}); err != nil || res.Affected != 1 {
			t.Fatalf("fail = %+v, %v", res, err)
		}
		e.wantState("retry", retry)
		e.send("q", abay.SendOptions{StartAfter: time.Hour})
		e.insert("q", 2)
		if _, err := e.c.Flow(bg, []abay.FlowJob{
			{Key: "p", Queue: "parent"},
			{Key: "c", Queue: "q", DependsOn: []string{"p"}},
		}, abay.FlowOptions{}); err != nil {
			t.Fatal(err)
		}
		e.send("single", abay.SendOptions{SingletonKey: "k"})
		if got := e.fetch("single", 1); len(got) != 1 {
			t.Fatal("no singleton fetched")
		}
		e.insert("other", 3)
		// One completion before the retention watermark, so the maintenance pass counts it.
		e.exec(`UPDATE `+e.schema+`.job SET completed_on = completed_on - interval '1 minute' WHERE id = $1`, done[0])

		supervise(t, s, "q", "single")
		if errs := log.errors(); len(errs) != 0 {
			t.Fatalf("OnError got %v", errs)
		}
		g := e.gauges("q")
		if g.deferred != 1 || g.blocked != 1 || g.ready != 3 || g.queued != 5 || g.active != 1 || g.failed != 1 {
			t.Fatalf("gauges %+v; want deferred 1, blocked 1, ready 3, queued 5, active 1, failed 1", g)
		}
		// Live 7 (5 queued, 1 active, 1 failed) plus 2 completed and 1 cancelled.
		if g.total != 10 || g.retained == nil || *g.retained != 1 {
			t.Fatalf("total %d, retained %v; want 10 and 1", g.total, g.retained)
		}
		if g.monitorOn == nil || g.claimOn == nil {
			t.Fatalf("monitor_on %v, monitor_claim_on %v; want both stamped", g.monitorOn, g.claimOn)
		}
		if !slices.Equal(g.readyHistory, []int32{3}) {
			t.Fatalf("ready_history %v", g.readyHistory)
		}
		if g.singletons != nil {
			t.Fatalf("singletons_active %v on a standard queue", g.singletons)
		}
		sg := e.gauges("single")
		if !slices.Equal(sg.singletons, []string{"k"}) || sg.active != 1 || sg.total != 1 {
			t.Fatalf("single: %+v", sg)
		}
		if og := e.gauges("other"); og.queued != 0 || og.monitorOn != nil {
			t.Fatalf("other was counted: %+v", og)
		}

		// A second monitor pass counts the finished jobs from the watermark the maintenance pass
		// left, and prepends its ready count to the history.
		e.insert("q", 1)
		e.dueMonitor("q")
		supervise(t, s, "q")
		g = e.gauges("q")
		if g.ready != 4 || g.queued != 6 || g.total != 11 || *g.retained != 1 {
			t.Fatalf("second pass %+v; want ready 4, queued 6, total 11, retained 1", g)
		}
		if !slices.Equal(g.readyHistory, []int32{4, 3}) {
			t.Fatalf("ready_history %v", g.readyHistory)
		}
	})
}

// ready_history keeps the newest READY_HISTORY_SIZE samples, newest first (plans.ts:5038, 5105-5120).
func TestStatsReadyHistoryCap(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("q", abay.QueueOptions{})
	s, _ := e.sup(supervisor.Config{})
	history := make([]int32, plans.ReadyHistorySize)
	for i := range history {
		history[i] = int32(100 + i)
	}
	e.exec(`UPDATE `+e.schema+`.queue SET ready_history = $1 WHERE name = 'q'`, history)
	e.insert("q", 2)
	supervise(t, s, "q")
	got := e.gauges("q").readyHistory
	want := append([]int32{2}, history[:plans.ReadyHistorySize-1]...)
	if !slices.Equal(got, want) {
		t.Fatalf("ready_history %v, want %v", got, want)
	}
}

// monitor_on is written only by a pass that wrote counts; monitor_claim_on by every claim. A pass
// that loses the stats try-lock to another instance counts nothing, writes no count and hands its
// claim back, so the queue is due again at once (cacheQueueStats' released CTE, plans.ts:5053-5068).
// Under the monitor backoff the claim is stamped, the counts and monitor_on are left as they were,
// and the expiry sweep still runs (boss.ts:442-446).
func TestStatsMonitorOnAndClaim(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("q", abay.QueueOptions{RetryLimit: abay.Ptr(0)})
	s, log := e.sup(supervisor.Config{})
	e.insert("q", 2)

	release := e.holdStatsLock()
	supervise(t, s, "q")
	g := e.gauges("q")
	if g.queued != 0 || g.monitorOn != nil || g.claimOn != nil {
		t.Fatalf("pass that lost the lock: %+v; want no counts, no monitor_on, claim handed back", g)
	}
	release()

	supervise(t, s, "q")
	g = e.gauges("q")
	if g.queued != 2 || g.monitorOn == nil || g.claimOn == nil || g.monitorOn.Before(*g.claimOn) {
		t.Fatalf("pass that won the lock: %+v", g)
	}
	counted := *g.monitorOn

	// Under the backoff: claim stamped, counts and monitor_on unchanged, expiry runs.
	e.exec(`UPDATE ` + e.schema + `.version SET monitor_backoff_on = now() + interval '1 hour'`)
	e.exec(`UPDATE ` + e.schema + `.queue SET monitor_claim_on = monitor_claim_on - interval '2 minutes', monitor_on = monitor_on - interval '2 minutes'`)
	counted = counted.Add(-2 * time.Minute)
	// The counts stay those of the last count: one of the two jobs goes active, then fails.
	expired := e.fetch("q", 1)
	e.expireActive("q")
	supervise(t, s, "q")
	g = e.gauges("q")
	if g.queued != 2 || g.active != 0 || !g.monitorOn.Equal(counted) || !g.claimOn.After(counted.Add(time.Minute)) {
		t.Fatalf("pass under backoff: %+v (counted at %s)", g, counted)
	}
	e.wantState("failed", expired...)
	if errs := log.errors(); len(errs) != 0 {
		t.Fatalf("OnError got %v", errs)
	}
}

// Two instances monitoring the same queues at once: each queue is counted exactly once per
// interval. The claim keeps a second instance out of a queue another holds, and an instance that
// loses the stats try-lock hands its claims back, so a following pass counts those queues
// (cacheQueueStats' released CTE). The counts are right after every round.
func TestStatsConcurrentPasses(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	names := []string{"a", "b", "c", "d", "e", "f"}
	for _, n := range names {
		e.queue(n, abay.QueueOptions{})
	}
	var mu sync.Mutex
	writes := map[string]int{}
	record := func(written []string) {
		mu.Lock()
		defer mu.Unlock()
		for _, n := range written {
			writes[n]++
		}
	}
	s1, log1 := e.sup(supervisor.Config{})
	s2, log2 := e.sup(supervisor.Config{Pool: testdb.Pool(t, 4)})
	supervisor.SetAfterCacheStats(s1, record)
	supervisor.SetAfterCacheStats(s2, record)

	for round := 1; round <= 5; round++ {
		for _, n := range names {
			e.insert(n, 1)
		}
		e.dueMonitor(names...)
		mu.Lock()
		clear(writes)
		mu.Unlock()
		var wg sync.WaitGroup
		for _, s := range []*supervisor.Supervisor{s1, s2} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := s.Supervise(bg); err != nil {
					t.Errorf("round %d: %v", round, err)
				}
			}()
		}
		wg.Wait()
		// Counts the queues a lost try-lock handed back; claims nothing else.
		supervise(t, s1)
		mu.Lock()
		for _, n := range names {
			if writes[n] != 1 {
				t.Errorf("round %d: queue %s counted %d times, want 1 (%v)", round, n, writes[n], writes)
			}
		}
		mu.Unlock()
		for _, n := range names {
			if g := e.gauges(n); g.queued != round || g.total != round || g.monitorOn == nil {
				t.Fatalf("round %d: queue %s %+v", round, n, g)
			}
		}
	}
	if errs := append(log1.errors(), log2.errors()...); len(errs) != 0 {
		t.Fatalf("OnError got %v", errs)
	}
}

// A failed aggregate is reported, and the paused-queue warning and the expiry sweep of its chunk
// still run (abay: pg-boss rejects the whole pass).
func TestStatsFailureKeepsSweeps(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("q", abay.QueueOptions{RetryLimit: abay.Ptr(0)})
	s, log := e.sup(supervisor.Config{})
	boom := errors.New("boom")
	supervisor.SetBeforeStatement(s, func(_ context.Context, op, _ string, _ []string) error {
		if op == supervisor.OpCacheStats {
			return boom
		}
		return nil
	})
	id := e.active("q", abay.SendOptions{})
	e.expireActive("q")
	err := s.Supervise(bg, "q")
	var se *supervisor.Error
	if !errors.As(err, &se) || se.Op != supervisor.OpCacheStats || !errors.Is(err, boom) {
		t.Fatalf("Supervise = %v", err)
	}
	e.wantState("failed", id)
	if len(log.errors()) != 0 {
		t.Fatalf("a manual pass reported through OnError: %v", log.errors())
	}
}

// monitor_backoff (#applyMonitorBackoff, setMonitorBackoff): a pass whose aggregates pinned the
// horizon past a tenth of autovacuum_naptime writes a deadline of max(2 naptimes, the pin capped at
// 600 s) and warns; the next pass's claim then skips the aggregate. A pin under the budget writes
// nothing. The deadline only moves outward. NoMonitorVacuum turns it off.
func TestMonitorBackoff(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("q", abay.QueueOptions{})
	var naptime float64
	if err := e.pool.QueryRow(bg, `SELECT EXTRACT(EPOCH FROM current_setting('autovacuum_naptime')::interval)::float8`).Scan(&naptime); err != nil {
		t.Fatal(err)
	}
	backoffOn := func() *time.Time {
		t.Helper()
		var on *time.Time
		if err := e.pool.QueryRow(bg, `SELECT monitor_backoff_on FROM `+e.schema+`.version`).Scan(&on); err != nil {
			t.Fatal(err)
		}
		return on
	}

	t.Run("under budget", func(t *testing.T) {
		s, log := e.sup(supervisor.Config{})
		supervisor.SetMonitorStatsSeconds(s, naptime*0.1)
		supervise(t, s, "q")
		if on := backoffOn(); on != nil || len(log.warningsOf(supervisor.WarningMonitorBackoff)) != 0 {
			t.Fatalf("backoff %v, warnings %v", on, log.warningsOf(supervisor.WarningMonitorBackoff))
		}
	})

	t.Run("off", func(t *testing.T) {
		s, log := e.sup(supervisor.Config{NoMonitorVacuum: true})
		supervisor.SetMonitorStatsSeconds(s, 1000)
		e.dueMonitor("q")
		supervise(t, s, "q")
		if on := backoffOn(); on != nil || len(log.warningsOf(supervisor.WarningMonitorBackoff)) != 0 {
			t.Fatal("NoMonitorVacuum engaged the backoff")
		}
	})

	t.Run("engaged", func(t *testing.T) {
		s, log := e.sup(supervisor.Config{})
		supervisor.SetMonitorStatsSeconds(s, 1000)
		e.dueMonitor("q")
		supervise(t, s, "q")
		ws := log.warningsOf(supervisor.WarningMonitorBackoff)
		if len(ws) != 1 {
			t.Fatalf("warnings %v", ws)
		}
		d := ws[0].data
		wantBackoff := min(max(2*naptime, 600), 3600)
		if d["elapsedSeconds"] != 1000.0 || d["naptimeSeconds"] != naptime {
			t.Fatalf("data %v", d)
		}
		if b := d["backoffSeconds"].(float64); b < wantBackoff-5 || b > wantBackoff {
			t.Fatalf("backoffSeconds %v, want about %v", b, wantBackoff)
		}
		until, ok := d["backoffUntil"].(time.Time)
		if on := backoffOn(); on == nil || !ok || !on.Equal(until) {
			t.Fatalf("monitor_backoff_on %v, backoffUntil %v", on, d["backoffUntil"])
		}
		if !strings.HasPrefix(ws[0].msg, "Warning: queue monitoring spent long enough") || !strings.Contains(ws[0].msg, "1000.0s of aggregate") {
			t.Fatalf("message %q", ws[0].msg)
		}

		// The next pass does not count: refreshStats is false.
		var aggregates atomic.Int32
		supervisor.SetBeforeStatement(s, func(_ context.Context, op, _ string, _ []string) error {
			if op == supervisor.OpCacheStats {
				aggregates.Add(1)
			}
			return nil
		})
		e.insert("q", 1)
		e.dueMonitor("q")
		supervise(t, s, "q")
		if aggregates.Load() != 0 || e.gauges("q").queued != 0 {
			t.Fatal("a pass under the backoff counted")
		}

		// A longer deadline already in force is kept: the deadline only moves outward.
		e.exec(`UPDATE ` + e.schema + `.version SET monitor_backoff_on = ` + e.schema + `.job_now() + interval '2 hours'`)
		before := backoffOn()
		supervise(t, s, "q")
		if after := backoffOn(); !after.Equal(*before) {
			t.Fatalf("deadline moved from %s to %s", before, after)
		}
		ws = log.warningsOf(supervisor.WarningMonitorBackoff)
		if b := ws[len(ws)-1].data["backoffSeconds"].(float64); b < 7000 {
			t.Fatalf("backoffSeconds %v, want the 2 hours in force", b)
		}
	})
}

// queue_backlog (boss.ts:500-514): a counted queue with more queued jobs than its own threshold,
// else the Config threshold, warns, on every pass that counts it.
func TestBacklogWarning(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("own", abay.QueueOptions{WarningQueueSize: 1})
	e.queue("default", abay.QueueOptions{})
	s, log := e.sup(supervisor.Config{WarningQueueSize: 3})
	e.insert("own", 2)
	e.insert("default", 3)

	supervise(t, s, "own", "default")
	ws := log.warningsOf(supervisor.WarningQueueBacklog)
	if len(ws) != 1 || ws[0].data["name"] != "own" || ws[0].data["queuedCount"] != 2 || ws[0].data["threshold"] != 1 || ws[0].data["warningQueueSize"] != 1 {
		t.Fatalf("warnings %v", ws)
	}
	want := `Warning: large queue backlog: queue "own" has 2 jobs in the created or retry state, over its warning threshold of 1. Your queue should be reviewed`
	if ws[0].msg != want {
		t.Fatalf("message %q", ws[0].msg)
	}

	// At the threshold is not over it; one more is. Each counting pass warns again.
	e.insert("default", 1)
	e.dueMonitor("own", "default")
	supervise(t, s, "own", "default")
	ws = log.warningsOf(supervisor.WarningQueueBacklog)
	if len(ws) != 3 {
		t.Fatalf("%d warnings after the second pass, want 3: %v", len(ws), ws)
	}
	i := slices.IndexFunc(ws[1:], func(w warning) bool { return w.data["name"] == "default" })
	if i < 0 {
		t.Fatalf("no warning for default: %v", ws)
	}
	if d := ws[1+i].data; d["queuedCount"] != 4 || d["threshold"] != 3 || d["warningQueueSize"] != 0 {
		t.Fatalf("data %v", d)
	}

	// Under the backoff nothing is counted, so nothing warns.
	e.exec(`UPDATE ` + e.schema + `.version SET monitor_backoff_on = now() + interval '1 hour'`)
	e.dueMonitor("own", "default")
	supervise(t, s, "own", "default")
	if n := len(log.warningsOf(supervisor.WarningQueueBacklog)); n != 3 {
		t.Fatalf("%d warnings under the backoff, want 3", n)
	}
}

// The default threshold is WARNINGS.LARGE_QUEUE.size, 10000.
func TestBacklogWarningDefault(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("q", abay.QueueOptions{})
	s, log := e.sup(supervisor.Config{})
	e.exec(`INSERT INTO ` + e.schema + `.job_common (name, policy) SELECT 'q', 'standard' FROM generate_series(1, 10000)`)
	supervise(t, s, "q")
	if ws := log.warningsOf(supervisor.WarningQueueBacklog); len(ws) != 0 {
		t.Fatalf("warned at the threshold: %v", ws)
	}
	e.insert("q", 1)
	e.dueMonitor("q")
	supervise(t, s, "q")
	ws := log.warningsOf(supervisor.WarningQueueBacklog)
	if len(ws) != 1 || ws[0].data["threshold"] != supervisor.DefaultWarningQueueSize || ws[0].data["queuedCount"] != 10001 {
		t.Fatalf("warnings %v", ws)
	}
}

// queue_paused (#warnPaused, boss.ts:543-572): a paused queue holding jobs warns on the first pass,
// then at most once an hour on this instance while it stays paused; a new pause warns at once; an
// empty paused queue and a running queue do not warn. Under the backoff the previous pass's count
// is used.
func TestPausedWarning(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("q", abay.QueueOptions{})
	e.queue("empty", abay.QueueOptions{})
	e.queue("running", abay.QueueOptions{})
	clock := clocktest.New(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	s, log := e.sup(supervisor.Config{Clock: clock})
	e.insert("q", 2)
	e.insert("running", 1)
	for _, n := range []string{"q", "empty"} {
		if err := e.c.PauseQueue(bg, n); err != nil {
			t.Fatal(err)
		}
	}
	all := []string{"q", "empty", "running"}
	pass := func() {
		t.Helper()
		e.dueMonitor(all...)
		supervise(t, s, all...)
	}
	paused := func() []warning { return log.warningsOf(supervisor.WarningQueuePaused) }

	pass()
	ws := paused()
	if len(ws) != 1 || ws[0].data["name"] != "q" || ws[0].data["queuedCount"] != 2 {
		t.Fatalf("warnings %v", ws)
	}
	pausedOn, ok := ws[0].data["pausedOn"].(time.Time)
	if !ok || !strings.Contains(ws[0].msg, `queue "q" has been paused since `+pausedOn.UTC().Format("2006-01-02T15:04:05.000Z")+` and has 2 jobs`) {
		t.Fatalf("message %q, pausedOn %v", ws[0].msg, ws[0].data["pausedOn"])
	}

	pass()
	clock.Advance(59 * time.Minute)
	pass()
	if n := len(paused()); n != 1 {
		t.Fatalf("%d warnings within the hour, want 1", n)
	}
	clock.Advance(time.Minute)
	pass()
	if n := len(paused()); n != 2 {
		t.Fatalf("%d warnings after the hour, want 2", n)
	}

	// A new pause warns at once.
	if err := e.c.ResumeQueue(bg, "q"); err != nil {
		t.Fatal(err)
	}
	pass()
	if err := e.c.PauseQueue(bg, "q"); err != nil {
		t.Fatal(err)
	}
	pass()
	if n := len(paused()); n != 3 {
		t.Fatalf("%d warnings after a new pause, want 3", n)
	}

	// Under the backoff the count is the previous pass's: 2, although 3 are queued now.
	e.insert("q", 1)
	e.exec(`UPDATE ` + e.schema + `.version SET monitor_backoff_on = now() + interval '1 hour'`)
	clock.Advance(time.Hour)
	pass()
	ws = paused()
	if len(ws) != 4 || ws[3].data["queuedCount"] != 2 {
		t.Fatalf("warnings %v", ws)
	}
}

// holdHorizon pins the MVCC horizon with a REPEATABLE READ snapshot on a connection of its own until
// the test ends (monitorVacuumTest.ts holdHorizon).
func holdHorizon(t *testing.T, app string) {
	t.Helper()
	cfg, err := pgx.ParseConfig(testdb.URL())
	if err != nil {
		t.Fatal(err)
	}
	cfg.RuntimeParams["application_name"] = app
	conn, err := pgx.ConnectConfig(bg, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(bg) })
	tx, err := conn.BeginTx(bg, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(bg, `SELECT 1`); err != nil {
		t.Fatal(err)
	}
}

// churn leaves dead rows in job_common: on its own connection it inserts 100 garbage jobs and
// rewrites every garbage job, so each churn leaves more dead rows than the last. The connection's
// table counters reach pg_stat_user_tables only when the backend flushes them, so it closes the
// connection and waits until they show. Jobs written through the client would leave counters in
// pooled backends that flush whenever they go idle, possibly after a vacuum resets the counts. With
// vacuum it then runs a plain VACUUM, which reports live and dead rows directly, and waits for it.
// VACUUM (ANALYZE) is not used: its ANALYZE replaces the dead rows with an estimate.
func (e *env) churn(vacuum bool) {
	e.t.Helper()
	table := e.schema + `.job_common`
	stat := func() (writes int, lastVacuum time.Time) {
		if err := e.pool.QueryRow(bg, `SELECT n_tup_ins + n_tup_upd, COALESCE(last_vacuum, 'epoch') FROM pg_stat_user_tables WHERE schemaname = $1 AND relname = 'job_common'`, e.schema).Scan(&writes, &lastVacuum); err != nil {
			e.t.Fatal(err)
		}
		return writes, lastVacuum
	}
	wait := func(what string, done func() bool) {
		deadline := time.Now().Add(15 * time.Second)
		for !done() {
			if time.Now().After(deadline) {
				e.t.Fatalf("pg_stat_user_tables does not show the %s", what)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}

	before, _ := stat()
	conn, err := pgx.Connect(bg, testdb.URL())
	if err != nil {
		e.t.Fatal(err)
	}
	if _, err := conn.Exec(bg, `INSERT INTO `+table+` (name, policy) SELECT 'garbage', 'standard' FROM generate_series(1, 100)`); err != nil {
		e.t.Fatal(err)
	}
	tag, err := conn.Exec(bg, `UPDATE `+table+` SET data = jsonb_build_object('churn', clock_timestamp()) WHERE name = 'garbage'`)
	if err != nil {
		e.t.Fatal(err)
	}
	// A backend flushes its counters as it exits.
	if err := conn.Close(bg); err != nil {
		e.t.Fatal(err)
	}
	want := before + 100 + int(tag.RowsAffected())
	wait("churn", func() bool { n, _ := stat(); return n >= want })
	if !vacuum {
		return
	}
	_, beforeVacuum := stat()
	e.exec(`VACUUM ` + table)
	wait("vacuum", func() bool { _, v := stat(); return v.After(beforeVacuum) })
}

func (e *env) setStorage(params string) {
	e.t.Helper()
	e.exec(`ALTER TABLE ` + e.schema + `.job_common SET (` + params + `)`)
}

// xmin_horizon (#checkVacuum, #warnXminHorizon; monitorVacuumTest.ts): with the horizon pinned, a
// job table over its autovacuum budget whose vacuum reclaimed nothing warns on the second pass that
// sees it, once per episode, naming a backend holder. The first observation and passes with no
// vacuum in between add no evidence. A table under its budget never warns. Once vacuum catches up
// the episode ends, and a later pin warns again.
func TestXminHorizonWarning(t *testing.T) {
	t.Parallel()
	t.Run("under budget", func(t *testing.T) {
		t.Parallel()
		e := newEnv(t)
		e.queue("garbage", abay.QueueOptions{})
		e.setStorage("autovacuum_vacuum_scale_factor = 100")
		s, log := e.sup(supervisor.Config{})
		holdHorizon(t, "abay-test-holder")
		e.churn(true)
		supervise(t, s)
		e.churn(true)
		supervise(t, s)
		if ws := log.warningsOf(supervisor.WarningXminHorizon); len(ws) != 0 {
			t.Fatalf("warnings %v", ws)
		}
	})

	t.Run("pinned", func(t *testing.T) {
		t.Parallel()
		e := newEnv(t)
		e.queue("garbage", abay.QueueOptions{})
		// Keeps the budget under the dead rows of one churn however many completed jobs pile up.
		e.setStorage("autovacuum_vacuum_scale_factor = 0.01")
		s, log := e.sup(supervisor.Config{})
		holdHorizon(t, "abay-test-holder")
		xmin := func() []warning { return log.warningsOf(supervisor.WarningXminHorizon) }
		autovacuums := func() int {
			return e.int(`SELECT autovacuum_count FROM pg_stat_user_tables WHERE schemaname = $1 AND relname = 'job_common'`, e.schema)
		}

		e.churn(true)
		before := autovacuums()
		supervise(t, s)
		// Over budget, but one observation; then passes with no vacuum between them. An autovacuum
		// in between is a failed vacuum too, so the check only holds when none ran.
		supervise(t, s)
		supervise(t, s)
		if n := len(xmin()); n != 0 && autovacuums() == before {
			t.Fatalf("%d warnings without a failed vacuum", n)
		}

		e.churn(true)
		supervise(t, s)
		ws := xmin()
		if len(ws) != 1 {
			t.Fatalf("warnings %v", ws)
		}
		t.Logf("message: %s", ws[0].msg)
		d := ws[0].data
		if d["source"] != "backends" || d["table"] != "job_common" || d["holderPid"] == nil || d["transactions"].(int64) <= 0 {
			t.Fatalf("data %v", d)
		}
		if !slices.Equal(d["tables"].([]string), []string{"job_common"}) || len(d["unreadableSources"].([]string)) != 0 {
			t.Fatalf("data %v", d)
		}
		if !strings.HasPrefix(ws[0].msg, "Warning: the database transaction horizon is pinned, so completed jobs cannot be cleaned up: ") ||
			!strings.Contains(ws[0].msg, "job_common has ") {
			t.Fatalf("message %q", ws[0].msg)
		}

		// Latched for the episode.
		e.churn(true)
		supervise(t, s)
		if n := len(xmin()); n != 1 {
			t.Fatalf("%d warnings in one episode, want 1", n)
		}

		// The episode ends when the table is back under its budget. Parallel tests pin the horizon
		// too, so a raised budget stands in for a vacuum that reclaims the rows. Over budget again,
		// it warns again.
		e.setStorage("autovacuum_vacuum_scale_factor = 100")
		supervise(t, s)
		e.setStorage("autovacuum_vacuum_scale_factor = 0.01")
		e.churn(true)
		supervise(t, s)
		e.churn(true)
		supervise(t, s)
		if n := len(xmin()); n != 2 {
			t.Fatalf("%d warnings after a second episode, want 2", n)
		}
	})

	t.Run("off", func(t *testing.T) {
		t.Parallel()
		e := newEnv(t)
		e.queue("garbage", abay.QueueOptions{})
		var garbage atomic.Int32
		s, log := e.sup(supervisor.Config{NoMonitorVacuum: true})
		supervisor.SetBeforeStatement(s, func(_ context.Context, op, _ string, _ []string) error {
			if op == supervisor.OpJobTableGarbage {
				garbage.Add(1)
			}
			return nil
		})
		holdHorizon(t, "abay-test-holder")
		e.churn(true)
		supervise(t, s)
		e.churn(true)
		supervise(t, s)
		if ws := log.warningsOf(supervisor.WarningXminHorizon); len(ws) != 0 || garbage.Load() != 0 {
			t.Fatalf("NoMonitorVacuum: warnings %v, %d garbage reads", ws, garbage.Load())
		}
	})
}

// A role that cannot read a horizon source fails the combined read; the pass narrows to the
// readable sources and names the others in the next warning. With none readable it says once that
// the check is off and stops reading (#readXminHorizon, #narrowXminHorizonSources).
func TestXminHorizonUnreadableSources(t *testing.T) {
	t.Parallel()
	t.Run("some", func(t *testing.T) {
		t.Parallel()
		e := newEnv(t)
		e.queue("garbage", abay.QueueOptions{})
		s, log := e.sup(supervisor.Config{})
		supervisor.SetBeforeXmin(s, func(sources []plans.XminSource) error {
			if slices.Contains(sources, plans.XminPrepared) {
				return errors.New("permission denied for view pg_prepared_xacts")
			}
			return nil
		})
		holdHorizon(t, "abay-test-holder")
		e.churn(true)
		supervise(t, s)
		e.churn(true)
		supervise(t, s) // fails, narrows, does not warn
		if ws := log.warningsOf(supervisor.WarningXminHorizon); len(ws) != 0 {
			t.Fatalf("warnings %v", ws)
		}
		e.churn(true)
		supervise(t, s)
		ws := log.warningsOf(supervisor.WarningXminHorizon)
		if len(ws) != 1 || !slices.Equal(ws[0].data["unreadableSources"].([]string), []string{"prepared"}) {
			t.Fatalf("warnings %v", ws)
		}
	})

	t.Run("none", func(t *testing.T) {
		t.Parallel()
		e := newEnv(t)
		e.queue("garbage", abay.QueueOptions{})
		s, log := e.sup(supervisor.Config{InstanceID: "00000000-0000-4000-8000-0000000000aa"})
		var reads atomic.Int32
		supervisor.SetBeforeXmin(s, func([]plans.XminSource) error {
			reads.Add(1)
			return errors.New("permission denied")
		})
		holdHorizon(t, "abay-test-holder")
		e.churn(true)
		supervise(t, s)
		e.churn(true)
		supervise(t, s)
		ws := log.warningsOf(supervisor.WarningXminHorizon)
		if len(ws) != 1 || !strings.Contains(ws[0].msg, "check is disabled") || ws[0].data["type"] != supervisor.WarningXminHorizon {
			t.Fatalf("warnings %v", ws)
		}
		// boss.ts:1015: tagged with the instance, as pg-boss tags it.
		if ws[0].data["instance"] != "00000000-0000-4000-8000-0000000000aa" {
			t.Fatalf("instance %v", ws[0].data["instance"])
		}
		// One combined read and one probe per source.
		if n := reads.Load(); n != int32(1+len(plans.XminSources)) {
			t.Fatalf("%d reads", n)
		}
		e.churn(true)
		supervise(t, s)
		if n := reads.Load(); n != int32(1+len(plans.XminSources)) || len(log.warningsOf(supervisor.WarningXminHorizon)) != 1 {
			t.Fatalf("the disabled check read again or warned again: %d reads", n)
		}
	})
}

// autovacuum_disabled (#warnAutovacuumDisabled; monitorVacuumTest.ts): a job table with autovacuum
// off, over its budget, whose dead rows grew with no vacuum between two passes warns once per
// episode, and never as xmin_horizon. Garbage that does not grow stays quiet.
func TestAutovacuumDisabledWarning(t *testing.T) {
	t.Parallel()
	t.Run("growing", func(t *testing.T) {
		t.Parallel()
		e := newEnv(t)
		e.queue("garbage", abay.QueueOptions{})
		e.setStorage("autovacuum_enabled = false, autovacuum_vacuum_scale_factor = 0.01")
		s, log := e.sup(supervisor.Config{})
		e.churn(false)
		supervise(t, s)
		e.churn(false)
		supervise(t, s)
		ws := log.warningsOf(supervisor.WarningAutovacuumDisabled)
		if len(ws) != 1 {
			t.Fatalf("warnings %v", ws)
		}
		d := ws[0].data
		if d["table"] != "job_common" || d["vacuumAgeSeconds"] != nil || d["deadTuples"].(int64) <= 0 {
			t.Fatalf("data %v", d)
		}
		if !strings.Contains(ws[0].msg, "job_common has autovacuum_enabled = false") || !strings.Contains(ws[0].msg, "has never been vacuumed") {
			t.Fatalf("message %q", ws[0].msg)
		}
		e.churn(false)
		supervise(t, s)
		if n := len(log.warningsOf(supervisor.WarningAutovacuumDisabled)); n != 1 {
			t.Fatalf("%d warnings in one episode", n)
		}
		if ws := log.warningsOf(supervisor.WarningXminHorizon); len(ws) != 0 {
			t.Fatalf("xmin warnings %v", ws)
		}
	})

	t.Run("not growing", func(t *testing.T) {
		t.Parallel()
		e := newEnv(t)
		e.queue("garbage", abay.QueueOptions{})
		e.setStorage("autovacuum_enabled = false, autovacuum_vacuum_scale_factor = 0.01")
		s, log := e.sup(supervisor.Config{})
		e.churn(false)
		supervise(t, s)
		supervise(t, s)
		if ws := log.warningsOf(supervisor.WarningAutovacuumDisabled); len(ws) != 0 {
			t.Fatalf("warnings %v", ws)
		}
	})
}

// supervisor.New checks WarningQueueSize.
func TestStatsConfig(t *testing.T) {
	t.Parallel()
	pool := testdb.Pool(t, 1)
	if _, err := supervisor.New(supervisor.Config{Pool: pool, Schema: "abay", WarningQueueSize: -1}); err == nil || !strings.Contains(err.Error(), "WarningQueueSize") {
		t.Fatalf("WarningQueueSize -1: %v", err)
	}
	if _, err := supervisor.New(supervisor.Config{Pool: pool, Schema: "abay", WarningQueueSize: 1}); err != nil {
		t.Fatal(err)
	}
	// attorney.ts:598-604: warningRetentionDays from 1 to POLICY.MAX_RETENTION_DAYS.
	for _, days := range []int{-1, supervisor.MaxWarningRetentionDays + 1} {
		if _, err := supervisor.New(supervisor.Config{Pool: pool, Schema: "abay", WarningRetentionDays: days}); err == nil || !strings.Contains(err.Error(), "WarningRetentionDays") {
			t.Fatalf("WarningRetentionDays %d: %v", days, err)
		}
	}
	for _, days := range []int{1, supervisor.MaxWarningRetentionDays} {
		if _, err := supervisor.New(supervisor.Config{Pool: pool, Schema: "abay", WarningRetentionDays: days}); err != nil {
			t.Fatalf("WarningRetentionDays %d: %v", days, err)
		}
	}
}
