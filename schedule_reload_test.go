package abay

import (
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dagimg-dot/abay/internal/schema"
	"github.com/dagimg-dot/abay/internal/testdb"
)

// holderConfig is testConfig with the scheduler running at the default 30s claim interval, so a
// schedule change that waited for the next claim would take up to 30 seconds.
func holderConfig(t *testing.T, listen bool) Config {
	t.Helper()
	cfg := testConfig(t)
	cfg.Schedule = Ptr(true)
	cfg.ListenNotify = Ptr(listen)
	return cfg
}

// waitHolder waits until a scheduler on the schema has won its first claim, and, with listen, until
// c's LISTEN connection is subscribed.
func waitHolder(t *testing.T, c *Client, listen bool) {
	t.Helper()
	waitFor(t, 5*time.Second, "the first cron claim", func() bool {
		return queryInt(t, c, `SELECT (cron_on IS NOT NULL)::int FROM `+c.Schema()+`.version`) == 1
	})
	if listen {
		waitFor(t, 5*time.Second, "LISTEN", c.workers.listening.Load)
	}
}

// writerConfig is a second client on cfg's schema that stores schedules and takes no part in
// scheduling.
func writerConfig(cfg Config) Config {
	w := cfg
	w.Schedule = Ptr(false)
	w.ListenNotify = Ptr(false)
	return w
}

// firstJobAfter runs write and returns how long it took until the queue held a job.
func firstJobAfter(t *testing.T, c *Client, queue string, limit time.Duration, write func()) time.Duration {
	t.Helper()
	if n := countJobs(t, c, queue); n != 0 {
		t.Fatalf("%d jobs before the schedule was stored", n)
	}
	begin := time.Now()
	write()
	waitFor(t, limit, "the schedule's first job", func() bool { return countJobs(t, c, queue) > 0 })
	return time.Since(begin)
}

// stopsAfter runs remove on a schedule that is sending, then checks that no job arrives between one
// and two seconds later.
func stopsAfter(t *testing.T, c *Client, queue string, remove func()) {
	t.Helper()
	waitFor(t, 3*time.Second, "jobs from the schedule", func() bool { return countJobs(t, c, queue) > 1 })
	remove()
	time.Sleep(time.Second)
	n := countJobs(t, c, queue)
	time.Sleep(time.Second)
	if m := countJobs(t, c, queue); m != n {
		t.Fatalf("the removed schedule sent %d jobs more than a second after it was removed", m-n)
	}
}

// A ScheduleEvery stored after the client started sends its first job within about a second, not
// at the next claim 30 seconds later, and Unschedule stops it as fast: on the client's own pool
// with LISTEN off (the local reload), from another client (NOTIFY), and in a caller's transaction
// (NOTIFY at commit, nothing before it).
func TestScheduleChangeTakesEffectAtOnce(t *testing.T) {
	t.Parallel()
	const limit = time.Second

	t.Run("local", func(t *testing.T) {
		t.Parallel()
		c := startClient(t, holderConfig(t, false))
		mustCreate(t, c, "tick", QueueOptions{Notify: true})
		waitHolder(t, c, false)
		d := firstJobAfter(t, c, "tick", limit, func() {
			if err := c.ScheduleEvery(bg, "tick", 250*time.Millisecond, nil, ScheduleOptions{AllowBacklog: true}); err != nil {
				t.Fatal(err)
			}
		})
		t.Logf("first job %s after ScheduleEvery", d)
		stopsAfter(t, c, "tick", func() {
			if err := c.Unschedule(bg, "tick", UnscheduleOptions{}); err != nil {
				t.Fatal(err)
			}
		})
	})

	t.Run("notify", func(t *testing.T) {
		t.Parallel()
		cfg := holderConfig(t, true)
		c := startClient(t, cfg)
		w := startClient(t, writerConfig(cfg))
		mustCreate(t, c, "tick", QueueOptions{Notify: true})
		waitHolder(t, c, true)
		d := firstJobAfter(t, c, "tick", limit, func() {
			if err := w.ScheduleEvery(bg, "tick", 250*time.Millisecond, nil, ScheduleOptions{AllowBacklog: true}); err != nil {
				t.Fatal(err)
			}
		})
		t.Logf("first job %s after another client's ScheduleEvery", d)
		stopsAfter(t, c, "tick", func() {
			if err := w.Unschedule(bg, "tick", UnscheduleOptions{All: true}); err != nil {
				t.Fatal(err)
			}
		})
	})

	t.Run("transaction", func(t *testing.T) {
		t.Parallel()
		c := startClient(t, holderConfig(t, true))
		mustCreate(t, c, "tick", QueueOptions{Notify: true})
		waitHolder(t, c, true)
		rt, err := c.runtime()
		if err != nil {
			t.Fatal(err)
		}
		tx, err := rt.pool.Begin(bg)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(bg) }()
		if err := c.ScheduleEvery(bg, "tick", 250*time.Millisecond, nil, ScheduleOptions{DB: tx, AllowBacklog: true}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		if n := countJobs(t, c, "tick"); n != 0 {
			t.Fatalf("%d jobs before the transaction committed", n)
		}
		d := firstJobAfter(t, c, "tick", limit, func() {
			if err := tx.Commit(bg); err != nil {
				t.Fatal(err)
			}
		})
		t.Logf("first job %s after commit", d)
		stopsAfter(t, c, "tick", func() {
			tx, err := rt.pool.Begin(bg)
			if err != nil {
				t.Fatal(err)
			}
			if err := c.Unschedule(bg, "tick", UnscheduleOptions{DB: tx}); err != nil {
				t.Fatal(err)
			}
			if err := tx.Commit(bg); err != nil {
				t.Fatal(err)
			}
		})
	})
}

// An edit that changes a schedule's interval takes effect at once: the old interval stops and the
// new one ticks, without waiting for the next claim.
func TestScheduleEveryIntervalEditAtOnce(t *testing.T) {
	t.Parallel()
	c := startClient(t, holderConfig(t, false))
	mustCreate(t, c, "tick", QueueOptions{Notify: true})
	waitHolder(t, c, false)
	if err := c.ScheduleEvery(bg, "tick", 5*time.Second, nil, ScheduleOptions{AllowBacklog: true}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	n := countJobs(t, c, "tick")
	if err := c.ScheduleEvery(bg, "tick", 200*time.Millisecond, nil, ScheduleOptions{AllowBacklog: true}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, time.Second, "a job on the new interval", func() bool { return countJobs(t, c, "tick") > n })
}

// With LISTEN off, a schedule stored by another client is not seen until the holder's next claim,
// and is then sent as usual.
func TestScheduleRemoteChangeWithoutListenAtNextClaim(t *testing.T) {
	t.Parallel()
	cfg := holderConfig(t, false)
	cfg.CronMonitorInterval = 2 * time.Second
	c := startClient(t, cfg)
	w := startClient(t, writerConfig(cfg))
	mustCreate(t, c, "tick", QueueOptions{Notify: true})
	waitHolder(t, c, false)
	d := firstJobAfter(t, c, "tick", 4*time.Second, func() {
		if err := w.ScheduleEvery(bg, "tick", 250*time.Millisecond, nil, ScheduleOptions{AllowBacklog: true}); err != nil {
			t.Fatal(err)
		}
	})
	t.Logf("first job %s after another client's ScheduleEvery, LISTEN off, 2s claim interval", d)
}

// listenSchema LISTENs on c's schema channel on a connection of its own and returns a function that
// waits up to d for the next notification's payload.
func listenSchema(t *testing.T, c *Client) func(d time.Duration) (string, bool) {
	t.Helper()
	conn, err := pgx.Connect(bg, testdb.ListenOrURL())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(bg) })
	var channel string
	if err := conn.QueryRow(bg, `SELECT `+schema.NotifyChannelSQL(c.Schema())).Scan(&channel); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(bg, `LISTEN `+pgx.Identifier{channel}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	return func(d time.Duration) (string, bool) {
		ctx, cancel := contextWithTimeout(d)
		defer cancel()
		n, err := conn.WaitForNotification(ctx)
		if err != nil {
			return "", false
		}
		return n.Payload, true
	}
}

// Storing and removing a schedule notify with the schedule payload, at commit; a rolled-back
// transaction notifies nothing, and neither does removing a schedule that does not exist.
func TestScheduleNotifyTransactional(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "tick", QueueOptions{Notify: true})
	wait := listenSchema(t, c)
	rt, err := c.runtime()
	if err != nil {
		t.Fatal(err)
	}

	tx, err := rt.pool.Begin(bg)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.ScheduleEvery(bg, "tick", time.Second, nil, ScheduleOptions{DB: tx, AllowBacklog: true}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(bg); err != nil {
		t.Fatal(err)
	}
	if p, ok := wait(500 * time.Millisecond); ok {
		t.Fatalf("a rolled-back schedule notified %q", p)
	}
	if err := c.Unschedule(bg, "tick", UnscheduleOptions{}); err != nil {
		t.Fatal(err)
	}
	if p, ok := wait(300 * time.Millisecond); ok {
		t.Fatalf("removing no schedule notified %q", p)
	}

	if err := c.ScheduleEvery(bg, "tick", time.Second, nil, ScheduleOptions{AllowBacklog: true}); err != nil {
		t.Fatal(err)
	}
	if p, ok := wait(2 * time.Second); !ok || p != schema.ScheduleNotifyPayload {
		t.Fatalf("store: notification %q, %v", p, ok)
	}
	if err := c.Schedule(bg, "tick", "* * * * *", nil, ScheduleOptions{Key: "cron"}); err != nil {
		t.Fatal(err)
	}
	if p, ok := wait(2 * time.Second); !ok || p != schema.ScheduleNotifyPayload {
		t.Fatalf("store cron: notification %q, %v", p, ok)
	}
	if err := c.Unschedule(bg, "tick", UnscheduleOptions{All: true}); err != nil {
		t.Fatal(err)
	}
	if p, ok := wait(2 * time.Second); !ok || p != schema.ScheduleNotifyPayload {
		t.Fatalf("unschedule: notification %q, %v", p, ok)
	}
}

// DeleteQueue on the lease holder drops the queue's schedules from its cache at once; a queue
// deleted by another client leaves it at the holder's next tick or claim.
func TestScheduleDeleteQueueLeavesCache(t *testing.T) {
	t.Parallel()
	cfg := holderConfig(t, false)
	cfg.CronMonitorInterval = 2 * time.Second
	c := startClient(t, cfg)
	w := startClient(t, writerConfig(cfg))
	for _, q := range []string{"local", "remote"} {
		mustCreate(t, c, q, QueueOptions{Notify: true, Partition: true})
	}
	waitHolder(t, c, false)
	for _, q := range []string{"local", "remote"} {
		if err := c.ScheduleEvery(bg, q, time.Second, nil, ScheduleOptions{AllowBacklog: true}); err != nil {
			t.Fatal(err)
		}
	}
	cached := func() int {
		c.scheduler.mu.Lock()
		tk := c.scheduler.tk
		c.scheduler.mu.Unlock()
		return tk.Cached()
	}
	waitFor(t, time.Second, "two cached schedules", func() bool { return cached() == 2 })
	if err := c.DeleteQueue(bg, "local"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 200*time.Millisecond, "the local delete to leave the cache", func() bool { return cached() == 1 })
	if err := w.DeleteQueue(bg, "remote"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 4*time.Second, "the remote delete to leave the cache", func() bool { return cached() == 0 })
}
