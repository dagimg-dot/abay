package abay

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/dagimg-dot/abay/internal/plans"
	"github.com/dagimg-dot/abay/internal/supervisor"
	"github.com/dagimg-dot/abay/internal/testdb"
)

// statsOf calls GetQueueStats and checks it returns one snapshot of the queue.
func statsOf(t *testing.T, c *Client, name string, opts QueueStatsOptions) QueueStats {
	t.Helper()
	st, err := c.GetQueueStats(bg, name, opts)
	if err != nil {
		t.Fatalf("GetQueueStats %s: %v", name, err)
	}
	if len(st) != 1 || st[0].Name != name {
		t.Fatalf("GetQueueStats %s: %+v, want one snapshot of the queue", name, st)
	}
	return st[0]
}

// ageStats moves a queue's monitor_on back by d, as if its counts were taken d ago.
func ageStats(t *testing.T, c *Client, name string, d time.Duration) {
	t.Helper()
	execSQL(t, c, `UPDATE `+c.Schema()+`.queue SET monitor_on = monitor_on - make_interval(secs => $2) WHERE name = $1`, name, d.Seconds())
}

// neverCounted reports whether the monitor or a recount has written counts for the queue.
func neverCounted(t *testing.T, c *Client, name string) bool {
	t.Helper()
	return queryInt(t, c, `SELECT (monitor_on IS NULL)::int FROM `+c.Schema()+`.queue WHERE name = $1`, name) == 1
}

// GetQueueStats checks its name before anything else, needs a started client and a queue that
// exists.
func TestGetQueueStatsErrors(t *testing.T) {
	t.Parallel()
	c := newClient(t, testConfig(t))
	if _, err := c.GetQueueStats(bg, "bad name", QueueStatsOptions{}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("invalid name: %v, want ErrInvalidArgument", err)
	}
	if _, err := c.GetQueueStats(bg, "q", QueueStatsOptions{}); !errors.Is(err, ErrNotStarted) {
		t.Fatalf("before Start: %v, want ErrNotStarted", err)
	}
	if err := c.Start(bg); err != nil {
		t.Fatal(err)
	}
	if _, err := c.GetQueueStats(bg, "nope", QueueStatsOptions{}); !errors.Is(err, ErrQueueNotFound) {
		t.Fatalf("missing queue: %v, want ErrQueueNotFound", err)
	}
}

// A queue never counted is counted on the first read, which writes the cache GetQueue reads too.
// Later reads serve the cache within its budget: an hour, or a minute with Force (manager.ts
// getQueueStats, QUEUE_STATS_CACHE_TTL and the force budget).
func TestGetQueueStatsBudget(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})
	mustSend(t, c, "q", nil, SendOptions{})
	mustSend(t, c, "q", nil, SendOptions{StartAfter: time.Hour})
	fetchOne(t, c, "q", "")
	mustSend(t, c, "q", nil, SendOptions{})

	before := time.Now()
	st := statsOf(t, c, "q", QueueStatsOptions{})
	if st.QueuedCount != 2 || st.DeferredCount != 1 || st.ReadyCount != 1 || st.ActiveCount != 1 || st.TotalCount != 3 {
		t.Fatalf("first read: %+v", st)
	}
	if d := st.CapturedOn.Sub(before); d < -5*time.Second || d > 5*time.Second {
		t.Fatalf("CapturedOn %s, read at %s", st.CapturedOn, before)
	}
	if neverCounted(t, c, "q") {
		t.Fatal("the first read did not write the cache")
	}
	q := mustGet(t, c, "q")
	if q.QueuedCount != 2 || q.DeferredCount != 1 || q.ReadyCount != 1 || q.ActiveCount != 1 || q.TotalCount != 3 {
		t.Fatalf("GetQueue after the count: %+v", q)
	}

	// A new job is not seen while the cache is within its budget, with Force or without.
	mustSend(t, c, "q", nil, SendOptions{})
	for _, force := range []bool{false, true} {
		if got := statsOf(t, c, "q", QueueStatsOptions{Force: force}); got.QueuedCount != 2 || !got.CapturedOn.Equal(st.CapturedOn) {
			t.Fatalf("Force %v within a minute: %+v, want the cache", force, got)
		}
	}

	// Two minutes old: within the hour, outside Force's minute.
	ageStats(t, c, "q", 2*time.Minute)
	if got := statsOf(t, c, "q", QueueStatsOptions{}); got.QueuedCount != 2 {
		t.Fatalf("two minutes old: %+v, want the cache", got)
	}
	if got := statsOf(t, c, "q", QueueStatsOptions{Force: true}); got.QueuedCount != 3 || !got.CapturedOn.After(st.CapturedOn) {
		t.Fatalf("Force on two-minute-old counts: %+v, want a recount", got)
	}

	// Over the hour, a plain read recounts too.
	mustSend(t, c, "q", nil, SendOptions{})
	ageStats(t, c, "q", 61*time.Minute)
	if got := statsOf(t, c, "q", QueueStatsOptions{}); got.QueuedCount != 4 {
		t.Fatalf("an hour old: %+v, want a recount", got)
	}
}

// The plain budget is raised to MonitorInterval or SuperviseInterval when either is longer than an
// hour, since a supervising instance counts no more often than that (manager.ts:205-215).
func TestGetQueueStatsBudgetIntervals(t *testing.T) {
	t.Parallel()
	for _, set := range []func(*Config){
		func(cfg *Config) { cfg.MonitorInterval = 2 * time.Hour },
		func(cfg *Config) { cfg.SuperviseInterval = 2 * time.Hour },
	} {
		cfg := testConfig(t)
		set(&cfg)
		c := startClient(t, cfg)
		mustCreate(t, c, "q", QueueOptions{})
		statsOf(t, c, "q", QueueStatsOptions{})
		mustSend(t, c, "q", nil, SendOptions{})
		ageStats(t, c, "q", 90*time.Minute)
		if got := statsOf(t, c, "q", QueueStatsOptions{}); got.QueuedCount != 0 {
			t.Fatalf("90 minutes old with a 2h interval: %+v, want the cache", got)
		}
		ageStats(t, c, "q", time.Hour)
		if got := statsOf(t, c, "q", QueueStatsOptions{}); got.QueuedCount != 1 {
			t.Fatalf("150 minutes old with a 2h interval: %+v, want a recount", got)
		}
	}
}

// While the monitor backoff is in force the cache is served however old, even with Force, since a
// recount is the scan the backoff defers. A queue never counted is counted anyway.
func TestGetQueueStatsBackoff(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})
	mustCreate(t, c, "fresh", QueueOptions{})
	statsOf(t, c, "q", QueueStatsOptions{})
	mustSend(t, c, "q", nil, SendOptions{})
	mustSend(t, c, "fresh", nil, SendOptions{})
	ageStats(t, c, "q", 2*time.Hour)
	execSQL(t, c, `UPDATE `+c.Schema()+`.version SET monitor_backoff_on = now() + interval '1 hour'`)

	for _, force := range []bool{false, true} {
		if got := statsOf(t, c, "q", QueueStatsOptions{Force: force}); got.QueuedCount != 0 {
			t.Fatalf("Force %v under the backoff: %+v, want the cache", force, got)
		}
	}
	if got := statsOf(t, c, "fresh", QueueStatsOptions{}); got.QueuedCount != 1 || neverCounted(t, c, "fresh") {
		t.Fatalf("never counted, under the backoff: %+v, want a count", got)
	}

	// A deadline in the past is no backoff.
	execSQL(t, c, `UPDATE `+c.Schema()+`.version SET monitor_backoff_on = now() - interval '1 second'`)
	if got := statsOf(t, c, "q", QueueStatsOptions{}); got.QueuedCount != 1 {
		t.Fatalf("after the backoff: %+v, want a recount", got)
	}
}

// A recount that finds the stats try-lock held serves the cache rather than wait (cacheQueueStats'
// try-lock). The first count of a queue takes no lock, so it runs anyway.
func TestGetQueueStatsLockHeld(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})
	mustCreate(t, c, "fresh", QueueOptions{})
	statsOf(t, c, "q", QueueStatsOptions{})
	mustSend(t, c, "q", nil, SendOptions{})
	mustSend(t, c, "fresh", nil, SendOptions{})
	ageStats(t, c, "q", 2*time.Hour)

	release := make(chan struct{})
	ended := holdAdvisoryLock(t, c, plans.LockQueueStats, release)
	got := statsOf(t, c, "q", QueueStatsOptions{Force: true})
	fresh := statsOf(t, c, "fresh", QueueStatsOptions{})
	close(release)
	<-ended
	if got.QueuedCount != 0 {
		t.Fatalf("lock held: %+v, want the cache", got)
	}
	if fresh.QueuedCount != 1 {
		t.Fatalf("first count with the lock held: %+v, want a count", fresh)
	}
	if got := statsOf(t, c, "q", QueueStatsOptions{Force: true}); got.QueuedCount != 1 {
		t.Fatalf("lock released: %+v, want a recount", got)
	}
}

// With Supervise on, the background monitor counts each queue into its row and emits the backlog
// warning through Config.OnWarning. With Supervise off no pass runs, so nothing is counted.
func TestSuperviseStats(t *testing.T) {
	t.Parallel()
	t.Run("on", func(t *testing.T) {
		t.Parallel()
		var rec recorder
		cfg := testConfig(t)
		backgroundSupervise(&cfg)
		cfg.OnWarning = rec.onWarning
		c := startClient(t, cfg)
		mustCreate(t, c, "q", QueueOptions{WarningQueueSize: 1})
		mustSend(t, c, "q", nil, SendOptions{})
		mustSend(t, c, "q", nil, SendOptions{})
		deadline := time.Now().Add(10 * time.Second)
		for len(rec.warningsOf(WarningQueueBacklog)) == 0 {
			if time.Now().After(deadline) {
				t.Fatal("no WarningQueueBacklog from the background monitor")
			}
			time.Sleep(20 * time.Millisecond)
		}
		w := rec.warningsOf(WarningQueueBacklog)[0]
		if w.Data["name"] != "q" || w.Data["queuedCount"] != 2 || w.Data["threshold"] != 1 {
			t.Fatalf("warning %+v", w)
		}
		if q := mustGet(t, c, "q"); q.QueuedCount != 2 || q.TotalCount != 2 {
			t.Fatalf("GetQueue after the monitor: %+v", q)
		}
	})

	t.Run("off", func(t *testing.T) {
		t.Parallel()
		cfg := testConfig(t)
		cfg.SuperviseInterval = time.Second
		cfg.MonitorInterval = time.Second
		c := startClient(t, cfg)
		mustCreate(t, c, "q", QueueOptions{})
		mustSend(t, c, "q", nil, SendOptions{})
		time.Sleep(2500 * time.Millisecond)
		if !neverCounted(t, c, "q") {
			t.Fatal("Supervise off, but the queue was counted")
		}
		// A manual pass still counts.
		if err := c.Supervise(bg, "q"); err != nil {
			t.Fatal(err)
		}
		if q := mustGet(t, c, "q"); q.QueuedCount != 1 || neverCounted(t, c, "q") {
			t.Fatalf("after a manual pass: %+v", q)
		}
	})
}

// Config.WarningQueueSize is at least 1, with 0 selecting the default; MonitorVacuum defaults to
// true. The warning types are the ones the supervisor emits.
func TestStatsConfig(t *testing.T) {
	t.Parallel()
	for got, want := range map[string]string{
		WarningQueueBacklog:       supervisor.WarningQueueBacklog,
		WarningQueuePaused:        supervisor.WarningQueuePaused,
		WarningMonitorBackoff:     supervisor.WarningMonitorBackoff,
		WarningXminHorizon:        supervisor.WarningXminHorizon,
		WarningAutovacuumDisabled: supervisor.WarningAutovacuumDisabled,
	} {
		if got != want {
			t.Errorf("warning type %q, supervisor emits %q", got, want)
		}
	}
	if DefaultWarningQueueSize != 10000 {
		t.Errorf("DefaultWarningQueueSize = %d, want 10000", DefaultWarningQueueSize)
	}
	if _, err := New(Config{ConnString: testdb.URL(), WarningQueueSize: -1}); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("WarningQueueSize -1: want ErrInvalidConfig, got %v", err)
	}
	for n, want := range map[int]int{0: DefaultWarningQueueSize, 1: 1, 50: 50} {
		c, err := New(Config{ConnString: testdb.URL(), WarningQueueSize: n})
		if err != nil {
			t.Fatalf("WarningQueueSize %d: %v", n, err)
		}
		if c.cfg.warningQueueSize != want {
			t.Errorf("WarningQueueSize %d resolved to %d, want %d", n, c.cfg.warningQueueSize, want)
		}
	}
	for v, want := range map[*bool]bool{nil: true, Ptr(true): true, Ptr(false): false} {
		c, err := New(Config{ConnString: testdb.URL(), MonitorVacuum: v})
		if err != nil {
			t.Fatal(err)
		}
		if c.cfg.monitorVacuum != want {
			t.Errorf("MonitorVacuum %v resolved to %v, want %v", v, c.cfg.monitorVacuum, want)
		}
	}
}

// A queue's WarningQueueSize is 0 or more, and fits the column (an abay addition: pg-boss does not
// check it).
func TestQueueWarningQueueSize(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	for _, n := range []int{-1, 1 << 31} {
		if err := c.CreateQueue(bg, "q", QueueOptions{WarningQueueSize: n}); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("CreateQueue WarningQueueSize %d: %v, want ErrInvalidArgument", n, err)
		}
	}
	mustCreate(t, c, "q", QueueOptions{})
	if err := c.UpdateQueue(bg, "q", UpdateQueueOptions{WarningQueueSize: Ptr(-1)}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("UpdateQueue WarningQueueSize -1: %v, want ErrInvalidArgument", err)
	}
	if err := c.UpdateQueue(bg, "q", UpdateQueueOptions{WarningQueueSize: Ptr(0)}); err != nil {
		t.Fatalf("UpdateQueue WarningQueueSize 0: %v", err)
	}
}

// An active job without a singleton key in a singleton or stately queue counts in
// singletons_active as a NULL element. Reading the queue back gives it as "".
func TestSingletonsActiveWithoutKey(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{Policy: PolicySingleton})
	mustSend(t, c, "q", nil, SendOptions{})
	mustSend(t, c, "q", nil, SendOptions{SingletonKey: "k"})
	if jobs := mustFetch(t, c, "q", FetchOptions{BatchSize: 2}); len(jobs) != 2 {
		t.Fatalf("fetched %d jobs, want 2", len(jobs))
	}
	if err := c.Supervise(bg, "q"); err != nil {
		t.Fatal(err)
	}
	q, err := c.GetQueue(bg, "q")
	if err != nil {
		t.Fatalf("GetQueue: %v", err)
	}
	got := slices.Sorted(slices.Values(q.SingletonsActive))
	if !slices.Equal(got, []string{"", "k"}) {
		t.Fatalf("SingletonsActive %q, want \"\" and \"k\"", q.SingletonsActive)
	}
}
