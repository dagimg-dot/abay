package abay

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// WipData has one entry per worker, not per Work call, and follows each through a batch.
func TestWipData(t *testing.T) {
	t.Parallel()
	idle := newClient(t, testConfig(t))
	if got := idle.WipData(); got == nil || len(got) != 0 {
		t.Fatalf("before Start: %v, want an empty list", got)
	}

	e := newWorkEnv(t, nil)
	mustCreate(t, e.c, "a", QueueOptions{})
	mustCreate(t, e.c, "b", QueueOptions{})
	before := time.Now()
	release := make(chan struct{})
	b := mustWorkJob(t, e.c, "b", func(context.Context, *Job) error { return nil }, WorkOptions{})
	a := mustWorkJob(t, e.c, "a", func(context.Context, *Job) error { <-release; return nil },
		WorkOptions{LocalConcurrency: 3, MinPriority: Ptr(0)})

	waitFor(t, eventually, "every worker's first fetch", func() bool {
		for _, w := range e.c.WipData() {
			if w.LastFetchedOn == nil {
				return false
			}
		}
		return true
	})
	got := e.c.WipData()
	if len(got) != 4 || got[3].Queue != "b" || got[3].WorkID != b || got[3].ID != b {
		t.Fatalf("workers %+v, want three on a, then one on b", got)
	}
	ids := map[string]bool{}
	for _, w := range got[:3] {
		ids[w.ID] = true
		if w.Queue != "a" || w.WorkID != a || w.State != WorkerActive || w.Active != 0 || w.CreatedOn.Before(before) ||
			w.LastFetchedOn.Before(w.CreatedOn) || w.LastErrorOn != nil || w.LastJobStartedOn != nil ||
			w.LastJobEndedOn != nil || w.LastJobDuration != 0 || w.Options.LocalConcurrency != 3 || *w.Options.MinPriority != 0 {
			t.Fatalf("idle worker %+v", w)
		}
	}
	if len(ids) != 3 || !ids[a] {
		t.Fatalf("worker ids %v, want three with %s among them", ids, a)
	}

	// One job: exactly one of the three workers holds it.
	mustSend(t, e.c, "a", nil, SendOptions{})
	busy := func() (out []WipData) {
		for _, w := range e.c.WipData() {
			if w.Active > 0 {
				out = append(out, w)
			}
		}
		return out
	}
	waitFor(t, eventually, "a worker to take the job", func() bool { return len(busy()) > 0 })
	held := busy()
	if len(held) != 1 || held[0].Active != 1 || held[0].LastJobStartedOn == nil || held[0].LastJobEndedOn != nil {
		t.Fatalf("busy workers %+v", held)
	}

	// OffWork while the handler runs: the worker holding the job is stopping until it is done.
	off := make(chan error, 1)
	go func() { off <- e.c.OffWork(bg, "a") }()
	waitFor(t, eventually, "only the busy worker left, stopping", func() bool {
		ws := e.c.WipData()
		return len(ws) == 2 && ws[0].ID == held[0].ID && ws[0].State == WorkerStopping && ws[0].Active == 1
	})
	close(release)
	if err := <-off; err != nil {
		t.Fatal(err)
	}
	if ws := e.c.WipData(); len(ws) != 1 || ws[0].Queue != "b" {
		t.Fatalf("after OffWork: %+v", ws)
	}

	mustSend(t, e.c, "b", nil, SendOptions{})
	waitFor(t, eventually, "the job on b to end", func() bool { return e.c.WipData()[0].LastJobEndedOn != nil })
	w := e.c.WipData()[0]
	if w.Active != 0 || w.LastJobStartedOn == nil || w.LastJobEndedOn.Before(*w.LastJobStartedOn) || w.LastJobDuration <= 0 {
		t.Fatalf("after a job: %+v", w)
	}
	if err := e.c.Stop(bg); err != nil {
		t.Fatal(err)
	}
	if ws := e.c.WipData(); len(ws) != 0 {
		t.Fatalf("after Stop: %+v", ws)
	}
}

// WipData answers while the database does not, and shows that the loop still turns: its failed
// fetches move LastErrorOn on. GetInstances cannot be read then.
func TestWipDataWithoutDatabase(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	pool, err := pgxpool.New(bg, cfg.ConnString)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	setup := startClient(t, cfg)
	mustCreate(t, setup, "q", QueueOptions{})

	cfg.ConnString, cfg.Pool = "", pool
	cfg.ListenNotify = Ptr(false)
	c := newClient(t, cfg)
	if err := c.Start(bg); err != nil {
		t.Fatal(err)
	}
	mustWorkJob(t, c, "q", func(context.Context, *Job) error { return nil }, WorkOptions{PollingInterval: 500 * time.Millisecond})
	waitFor(t, eventually, "a fetch", func() bool { return c.WipData()[0].LastFetchedOn != nil })

	pool.Close() // every statement fails from here on
	waitFor(t, eventually, "a failed fetch", func() bool { return c.WipData()[0].LastErrorOn != nil })
	first := c.WipData()[0]
	waitFor(t, eventually, "another failed fetch", func() bool { return c.WipData()[0].LastErrorOn.After(*first.LastErrorOn) })
	w := c.WipData()[0]
	if w.State != WorkerActive || !w.LastFetchedOn.Equal(*first.LastFetchedOn) {
		t.Fatalf("worker %+v, want it active with its last fetch at %s", w, first.LastFetchedOn)
	}
	if _, err := c.GetInstances(bg, GetInstancesOptions{}); err == nil {
		t.Fatal("GetInstances answered without a database")
	}
}

// A worker waiting for a handler that outran its timeout holds no job: it was failed, and its retry
// may be another worker's.
func TestWipDataOverrun(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, nil)
	mustCreate(t, e.c, "q", QueueOptions{RetryLimit: Ptr(0)})
	mustSend(t, e.c, "q", nil, SendOptions{ExpireIn: time.Second})
	release := make(chan struct{})
	mustWorkJob(t, e.c, "q", func(context.Context, *Job) error { <-release; return nil }, WorkOptions{})
	waitFor(t, eventually, "overrun warning", func() bool { return len(e.rec.warningsOf(WarningHandlerOverrun)) == 1 })
	if w := e.c.WipData()[0]; w.State != WorkerActive || w.Active != 0 || w.LastJobStartedOn == nil || w.LastJobEndedOn != nil {
		t.Fatalf("overrun worker %+v", w)
	}
	close(release)
	waitFor(t, eventually, "the batch to end", func() bool { return e.c.WipData()[0].LastJobEndedOn != nil })
}

// A worker that is seen to drop its jobs has already recorded when their batch ended. A health check
// would otherwise take a worker fresh from a long job, its last fetch long ago, for a stuck one.
func TestWipDataEndBeforeIdle(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, nil)
	mustCreate(t, e.c, "q", QueueOptions{})
	const jobs = 300
	insertJobs(t, e.c, "q", jobs)
	var handled atomic.Int64
	mustWorkJob(t, e.c, "q", func(context.Context, *Job) error {
		handled.Add(1)
		time.Sleep(time.Millisecond) // long enough for the loop below to see the job held
		return nil
	}, WorkOptions{})
	stats := &e.c.workers.current().match(func(*worker) bool { return true })[0].stats

	var held int64 // when the batch last seen held started; 0 for none
	seen := 0
	for deadline := time.Now().Add(eventually); handled.Load() < jobs; {
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d jobs handled after %s", handled.Load(), jobs, eventually)
		}
		started := stats.startedOn.Load()
		if stats.active.Load() > 0 {
			held = started
			continue
		}
		if held == 0 {
			continue
		}
		if ended := stats.endedOn.Load(); ended < held {
			t.Fatalf("batch %d: no jobs held, but its end is not recorded (started %d, last end %d)", seen, held, ended)
		}
		held = 0
		seen++
	}
	if seen < jobs/10 {
		t.Fatalf("saw only %d of %d batches end", seen, jobs)
	}
}
