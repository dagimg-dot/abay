package abay

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// waitCompleted waits until queue holds n completed jobs. A handler that has returned has not
// committed its completion yet, so tests that read the database afterwards wait on this instead.
func waitCompleted(t *testing.T, c *Client, queue string, n int) {
	t.Helper()
	waitFor(t, eventually, fmt.Sprintf("%d completed jobs", n), func() bool {
		return queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.job WHERE name = $1 AND state = 'completed'`, queue) == n
	})
}

// groupOf sends n jobs of group id with tier and returns their ids in send order.
func groupOf(t *testing.T, c *Client, queue, id, tier string, n int) []string {
	t.Helper()
	ids := make([]string, n)
	for i := range ids {
		ids[i] = mustSend(t, c, queue, nil, SendOptions{Group: &Group{ID: id, Tier: tier}})
	}
	return ids
}

// perGroup counts the jobs of each group, "" for jobs without one.
func perGroup(jobs []*Job) map[string]int {
	out := map[string]int{}
	for _, j := range jobs {
		out[j.GroupID]++
	}
	return out
}

func wantGroups(t *testing.T, what string, jobs []*Job, want map[string]int) {
	t.Helper()
	got := perGroup(jobs)
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("%s: jobs per group %v, want %v", what, got, want)
	}
}

// A default limit holds across fetches, jobs without a group are not limited, and a completed job
// frees its slot. A fetch in a caller's transaction applies the limit too.
func TestGroupConcurrencyDefault(t *testing.T) {
	t.Parallel()
	eachPartition(t, QueueOptions{}, func(t *testing.T, c *Client) {
		groupOf(t, c, "q", "a", "", 3)
		groupOf(t, c, "q", "b", "", 2)
		for range 2 {
			mustSend(t, c, "q", nil, SendOptions{})
		}
		limit := &GroupLimit{Default: 2}
		first := mustFetch(t, c, "q", FetchOptions{BatchSize: 10, GroupConcurrency: limit})
		wantGroups(t, "first fetch", first, map[string]int{"": 2, "a": 2, "b": 2})
		fetchNone(t, c, "q", FetchOptions{BatchSize: 10, GroupConcurrency: limit})

		var a *Job
		for _, j := range first {
			if j.GroupID == "a" {
				a = j
			}
		}
		complete(t, c, a)
		rt, _ := c.runtime()
		tx, err := rt.pool.Begin(bg)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback(bg)
		got, err := c.Fetch(bg, "q", FetchOptions{BatchSize: 10, GroupConcurrency: limit, DB: tx})
		if err != nil {
			t.Fatal(err)
		}
		wantGroups(t, "fetch in a transaction after a completion", got, map[string]int{"a": 1})
		if err := tx.Commit(bg); err != nil {
			t.Fatal(err)
		}
		fetchNone(t, c, "q", FetchOptions{BatchSize: 10, GroupConcurrency: limit})
	})
}

// A tier's limit applies to the jobs of that tier; a job with no tier, or a tier the limit does not
// name, gets the default. A batch of jobs without groups fills to BatchSize.
func TestGroupConcurrencyTiers(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})
	groupOf(t, c, "q", "p", "pro", 4)
	groupOf(t, c, "q", "f", "", 3)
	groupOf(t, c, "q", "u", "unknown", 3)
	limit := &GroupLimit{Default: 1, Tiers: map[string]int{"pro": 3}}
	got := mustFetch(t, c, "q", FetchOptions{BatchSize: 20, GroupConcurrency: limit})
	wantGroups(t, "tiered fetch", got, map[string]int{"p": 3, "f": 1, "u": 1})
	fetchNone(t, c, "q", FetchOptions{BatchSize: 20, GroupConcurrency: limit})

	d := jobsClient(t, QueueOptions{})
	for range 5 {
		mustSend(t, d, "q", nil, SendOptions{})
	}
	if got := mustFetch(t, d, "q", FetchOptions{BatchSize: 4, GroupConcurrency: limit}); len(got) != 4 {
		t.Fatalf("fetched %d jobs without groups, want 4", len(got))
	}
}

// A default limit of 1 without tiers takes the live probe instead of the count map, and keeps a
// group to one active job, one fetch at a time and across a batch.
func TestGroupConcurrencyLimitOne(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})
	ids := groupOf(t, c, "q", "a", "", 3)
	groupOf(t, c, "q", "b", "", 1)
	limit := &GroupLimit{Default: 1}
	got := mustFetch(t, c, "q", FetchOptions{BatchSize: 10, GroupConcurrency: limit})
	wantGroups(t, "first fetch", got, map[string]int{"a": 1, "b": 1})
	for _, j := range got {
		if j.GroupID == "a" && j.ID != ids[0] {
			t.Fatalf("group a gave job %s, want its oldest %s", j.ID, ids[0])
		}
	}
	fetchNone(t, c, "q", FetchOptions{GroupConcurrency: limit})
	complete(t, c, got...)
	fetchOne(t, c, "q", ids[1])
}

// Every combination of the fetch's optional parameters binds in the order the statement numbers
// them, on every policy.
func TestFetchGroupOptionCombinations(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	policies := []Policy{PolicyStandard, PolicyShort, PolicySingleton, PolicyStately, PolicyExclusive, PolicyKeyStrictFIFO}
	limits := []*GroupLimit{nil, {Default: 1}, {Default: 2}, {Default: 1, Tiers: map[string]int{"pro": 2}}}
	for _, p := range policies {
		name := "q." + string(p)
		mustCreate(t, c, name, QueueOptions{Policy: p})
		for i := range 6 {
			// Some of these are refused by the queue's policy, which is fine.
			_, _ = c.Send(bg, name, nil, SendOptions{
				SingletonKey: fmt.Sprintf("k%d", i%3),
				Priority:     i,
				Group:        &Group{ID: fmt.Sprintf("g%d", i%2), Tier: "pro"},
			})
		}
	}
	rt, _ := c.runtime()
	for _, p := range policies {
		name := "q." + string(p)
		q := mustGet(t, c, name)
		for _, limit := range limits {
			for _, batch := range []int{1, 3} {
				for _, ignore := range [][]string{nil, {"g1"}} {
					for _, bounds := range []bool{false, true} {
						spec := fetchSpec{limit: batch, ignoreGroups: ignore}
						if limit != nil {
							spec.group, _ = resolveGroupLimit("GroupConcurrency", limit)
						}
						if bounds {
							spec.minPriority, spec.maxPriority = Ptr(1), Ptr(4)
						}
						tx, err := rt.pool.Begin(bg)
						if err != nil {
							t.Fatal(err)
						}
						jobs, err := rt.fetchers.get(name).fetch(bg, c, rt, tx, q, spec)
						_ = tx.Rollback(bg)
						if err != nil {
							t.Fatalf("%s limit %+v batch %d ignore %v bounds %v: %v", p, limit, batch, ignore, bounds, err)
						}
						for _, j := range jobs {
							if ignore != nil && j.GroupID == "g1" {
								t.Fatalf("%s: fetched job of ignored group g1", p)
							}
						}
					}
				}
			}
		}
	}
}

// A job a group limit holds back is not given to a singleton key's ranking survivor in its place,
// and the key ranking and the group ranking combine: one job per key, then no more per group than
// its limit, on the probe and on the count map, and with key_strict_fifo heads.
func TestGroupConcurrencyWithPolicies(t *testing.T) {
	t.Parallel()
	for _, limit := range []*GroupLimit{{Default: 1}, {Default: 1, Tiers: map[string]int{"wide": 5}}} {
		for _, p := range []Policy{PolicySingleton, PolicyStately, PolicyKeyStrictFIFO} {
			t.Run(fmt.Sprintf("%s/tiers=%d", p, len(limit.Tiers)), func(t *testing.T) {
				t.Parallel()
				c := jobsClient(t, QueueOptions{Policy: p})
				send := func(key, group string) string {
					return mustSend(t, c, "q", nil, SendOptions{SingletonKey: key, Group: &Group{ID: group}})
				}
				k1 := send("k1", "g")
				if p != PolicyStately {
					send("k1", "g") // stately holds one created job per key
				}
				send("k2", "g")
				k3 := send("k3", "h")
				got := mustFetch(t, c, "q", FetchOptions{BatchSize: 10, GroupConcurrency: limit})
				wantGroups(t, "batch", got, map[string]int{"g": 1, "h": 1})
				for _, j := range got {
					if j.GroupID == "g" && j.ID != k1 || j.GroupID == "h" && j.ID != k3 {
						t.Fatalf("fetched %s of group %s, want %s and %s", j.ID, j.GroupID, k1, k3)
					}
				}
				fetchNone(t, c, "q", FetchOptions{BatchSize: 10, GroupConcurrency: limit})
				complete(t, c, got...)
				next := mustFetch(t, c, "q", FetchOptions{BatchSize: 10, GroupConcurrency: limit})
				wantGroups(t, "after completing", next, map[string]int{"g": 1})
			})
		}
	}
}

// A fetch that claimed past a limit, because another claim committed after its statement read the
// counts, gives the excess back once it counts again: the job returns to created with started_on
// cleared, the next claim of it does not spend an attempt, and a fetch whose whole batch went back
// tries again. A job the queue's policy refuses to take back is kept and returned.
func TestGroupConcurrencyGiveBack(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})
	other := groupOf(t, c, "q", "g", "", 1)[0]
	mine := groupOf(t, c, "q", "g", "", 1)[0]
	execSQL(t, c, `UPDATE `+c.Schema()+`.job SET priority = 1 WHERE id = $1`, mine)
	var attempts []int
	c.workers.hooks.afterClaim = func(_ string, attempt int, jobs []*Job) {
		attempts = append(attempts, attempt)
		if attempt == 1 {
			// Another fetch claims "other" and commits after this claim read the counts.
			execSQL(t, c, `UPDATE `+c.Schema()+`.job SET state = 'active', started_on = now() WHERE id = $1`, other)
		}
	}
	got := mustFetch(t, c, "q", FetchOptions{GroupConcurrency: &GroupLimit{Default: 1}})
	if len(got) != 0 || fmt.Sprint(attempts) != "[1 2]" {
		t.Fatalf("fetch returned %d jobs after %v attempts, want none after [1 2]", len(got), attempts)
	}
	r := wantState(t, c, "q", mine, JobCreated)
	if r.StartedOn != nil || r.RetryCount != 0 {
		t.Fatalf("given-back job: started_on %v, retry count %d", r.StartedOn, r.RetryCount)
	}
	c.workers.hooks.afterClaim = nil
	if _, err := c.CompleteByID(bg, "q", []string{other}, nil, CompleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if j := fetchOne(t, c, "q", mine); j.RetryCount != 0 {
		t.Fatalf("claim after a give-back RetryCount = %d, want 0", j.RetryCount)
	}

	// A stately queue refuses to take a job back into a created slot that filled after the claim.
	// Of a batch of two past the limit, the refused job is kept and the other goes back.
	s := jobsClient(t, QueueOptions{Policy: PolicyStately})
	send := func(key string) string {
		return mustSend(t, s, "q", nil, SendOptions{SingletonKey: key, Group: &Group{ID: "g"}})
	}
	refused, back := send("k"), send("b")
	x, y := send("x"), send("y")
	execSQL(t, s, `UPDATE `+s.Schema()+`.job SET priority = 1 WHERE id = ANY($1::uuid[])`, []string{refused, back})
	s.workers.hooks.afterClaim = func(_ string, attempt int, jobs []*Job) {
		if attempt == 1 {
			execSQL(t, s, `UPDATE `+s.Schema()+`.job SET state = 'active', started_on = now() WHERE id = ANY($1::uuid[])`, []string{x, y})
			send("k")
		}
	}
	got = mustFetch(t, s, "q", FetchOptions{BatchSize: 2, GroupConcurrency: &GroupLimit{Default: 2}})
	if len(got) != 1 || got[0].ID != refused {
		t.Fatalf("fetch returned %v, want only the refused job %s", jobIDs(got), refused)
	}
	wantState(t, s, "q", refused, JobActive)
	wantState(t, s, "q", back, JobCreated)
}

// A fetch with group concurrency on abay's pool whose count fails after the claim committed, here
// because its context ended, gives the claimed jobs back instead of leaving them active until they
// expire.
func TestGroupConcurrencyFailedCountGivesBack(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})
	ids := groupOf(t, c, "q", "g", "", 2)
	ctx, cancel := context.WithCancel(bg)
	defer cancel()
	c.workers.hooks.afterClaim = func(_ string, _ int, jobs []*Job) {
		if len(jobs) != 2 {
			t.Errorf("claimed %d jobs, want 2", len(jobs))
		}
		cancel()
	}
	if jobs, err := c.Fetch(ctx, "q", FetchOptions{BatchSize: 2, GroupConcurrency: &GroupLimit{Default: 2}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Fetch = %d jobs, %v; want context.Canceled", len(jobs), err)
	}
	c.workers.hooks.afterClaim = nil
	for _, id := range ids {
		if j := wantState(t, c, "q", id, JobCreated); j.StartedOn != nil || j.RetryCount != 0 {
			t.Fatalf("released job: started_on %v, retry count %d", j.StartedOn, j.RetryCount)
		}
	}
}

// The jobs a failed fetch gives back are announced as a give-back is: the queue's NOTIFY wakes a
// worker in another process that would otherwise wait out its 30s polling interval.
func TestGroupConcurrencyReleaseNotifies(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	cfg.ListenNotify = nil // on
	worker := startClient(t, cfg)
	mustCreate(t, worker, "q", QueueOptions{Notify: true})
	waitListening(t, worker)
	done := make(chan string, 2)
	mustWorkJob(t, worker, "q", func(_ context.Context, j *Job) error {
		done <- j.ID
		return nil
	}, WorkOptions{PollingInterval: 30 * time.Second})
	time.Sleep(300 * time.Millisecond) // the worker's first fetch finds nothing; it then waits

	fcfg := cfg
	fcfg.ListenNotify = Ptr(false)
	fetcher := startClient(t, fcfg)
	// Inserted without a NOTIFY, so only the release can wake the worker.
	execSQL(t, fetcher, `INSERT INTO `+fetcher.Schema()+`.job (name, group_id) SELECT 'q', 'g' FROM generate_series(1, 2)`)
	ctx, cancel := context.WithCancel(bg)
	defer cancel()
	fetcher.workers.hooks.afterClaim = func(string, int, []*Job) { cancel() }
	if _, err := fetcher.Fetch(ctx, "q", FetchOptions{BatchSize: 2, GroupConcurrency: &GroupLimit{Default: 2}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Fetch: %v, want context.Canceled", err)
	}
	for range 2 {
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("the released jobs did not wake the other process's worker")
		}
	}
}

// A job settled by id between the claim and the give-back stays settled: the give-back only takes
// back jobs that are still active, and the fetch does not return them.
func TestGroupConcurrencyGiveBackSkipsSettledJobs(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})
	others := groupOf(t, c, "q", "g", "", 4)
	mine := groupOf(t, c, "q", "g", "", 2)
	execSQL(t, c, `UPDATE `+c.Schema()+`.job SET priority = 1 WHERE id = ANY($1::uuid[])`, mine)
	c.workers.hooks.afterClaim = func(_ string, attempt int, jobs []*Job) {
		if attempt != 1 {
			return
		}
		if len(jobs) != 2 {
			t.Errorf("claimed %d jobs, want both of mine", len(jobs))
		}
		// Other fetches claim the four other jobs of the group, and both claimed jobs are settled
		// by id, all after this claim read the counts. The group then has four active jobs against
		// a limit of two, so both claimed jobs are past it.
		execSQL(t, c, `UPDATE `+c.Schema()+`.job SET state = 'active', started_on = now() WHERE id = ANY($1::uuid[])`, others)
		if _, err := c.CancelByID(bg, "q", mine[:1], SettleOptions{}); err != nil {
			t.Error(err)
		}
		if _, err := c.CompleteByID(bg, "q", mine[1:], nil, CompleteOptions{}); err != nil {
			t.Error(err)
		}
	}
	got := mustFetch(t, c, "q", FetchOptions{BatchSize: 2, GroupConcurrency: &GroupLimit{Default: 2}})
	if len(got) != 0 {
		t.Fatalf("fetch returned %v, want none", jobIDs(got))
	}
	wantState(t, c, "q", mine[0], JobCancelled)
	wantState(t, c, "q", mine[1], JobCompleted)
}

// A group concurrency give-back restores only the attempt its fetch claimed. Here, after the claim,
// one claimed job is failed by id and claimed again by another fetch (simulated in SQL, raising
// retry_count as a claim does). The give-back must leave that newer claim active: restoring it
// would hand the job out a second time while its new holder runs it.
func TestGroupConcurrencyGiveBackSkipsReclaimedJobs(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{RetryLimit: Ptr(3)})
	others := groupOf(t, c, "q", "g", "", 4)
	mine := groupOf(t, c, "q", "g", "", 1)
	execSQL(t, c, `UPDATE `+c.Schema()+`.job SET priority = 1 WHERE id = ANY($1::uuid[])`, mine)
	c.workers.hooks.afterClaim = func(_ string, attempt int, jobs []*Job) {
		if attempt != 1 {
			return
		}
		if len(jobs) != 1 || jobs[0].RetryCount != 0 {
			t.Errorf("claimed %v, want my job at its first attempt", jobs)
		}
		execSQL(t, c, `UPDATE `+c.Schema()+`.job SET state = 'active', started_on = now() WHERE id = ANY($1::uuid[])`, others)
		if _, err := c.FailByID(bg, "q", mine, nil, SettleOptions{}); err != nil {
			t.Error(err)
		}
		execSQL(t, c, `UPDATE `+c.Schema()+`.job SET state = 'active', retry_count = retry_count + 1, started_on = now()
      WHERE id = ANY($1::uuid[]) AND state = 'retry'`, mine)
	}
	got := mustFetch(t, c, "q", FetchOptions{BatchSize: 1, GroupConcurrency: &GroupLimit{Default: 2}})
	if len(got) != 0 {
		t.Fatalf("fetch returned %v, want none", jobIDs(got))
	}
	j := wantState(t, c, "q", mine[0], JobActive)
	if j.RetryCount != 1 || j.StartedOn == nil {
		t.Fatalf("the newer claim was changed: RetryCount %d, StartedOn %v", j.RetryCount, j.StartedOn)
	}
}

// Fetches racing from two clients never hand out more jobs of a group than its limit at once, and
// every job is worked off. The count of jobs held is raised after a fetch returns and lowered
// before the job is completed, so it never exceeds the jobs active in the database.
func TestGroupConcurrencyRacingFetches(t *testing.T) {
	t.Parallel()
	a, cfg := startNew(t)
	b := startClient(t, cfg)
	mustCreate(t, a, "q", QueueOptions{})
	const groups, perGroupJobs, limit = 3, 12, 2
	for g := range groups {
		groupOf(t, a, "q", fmt.Sprintf("g%d", g), "", perGroupJobs)
	}
	var mu sync.Mutex
	held := map[string]int{}
	var worst atomic.Int64
	var claimed, returned atomic.Int64
	for _, c := range []*Client{a, b} {
		c.workers.hooks.afterClaim = func(_ string, _ int, jobs []*Job) { claimed.Add(int64(len(jobs))) }
	}
	var done atomic.Int64
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for i := range 8 {
		c := []*Client{a, b}[i%2]
		wg.Go(func() {
			deadline := time.Now().Add(30 * time.Second)
			for done.Load() < groups*perGroupJobs && time.Now().Before(deadline) {
				jobs, err := c.Fetch(bg, "q", FetchOptions{BatchSize: 3, GroupConcurrency: &GroupLimit{Default: limit}})
				if err != nil {
					errs <- err
					return
				}
				returned.Add(int64(len(jobs)))
				mu.Lock()
				for _, j := range jobs {
					held[j.GroupID]++
					if n := int64(held[j.GroupID]); n > worst.Load() {
						worst.Store(n)
					}
				}
				mu.Unlock()
				time.Sleep(2 * time.Millisecond)
				mu.Lock()
				for _, j := range jobs {
					held[j.GroupID]--
				}
				mu.Unlock()
				if len(jobs) > 0 {
					if _, err := c.Complete(bg, "q", jobs, nil, CompleteOptions{}); err != nil {
						errs <- err
						return
					}
					done.Add(int64(len(jobs)))
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if n := done.Load(); n != groups*perGroupJobs {
		t.Fatalf("completed %d jobs, want %d", n, groups*perGroupJobs)
	}
	if w := worst.Load(); w > limit {
		t.Fatalf("a group had %d jobs out at once, limit %d", w, limit)
	}
	t.Logf("claimed %d jobs, returned %d (%d given back); most of one group out at once: %d",
		claimed.Load(), returned.Load(), claimed.Load()-returned.Load(), worst.Load())
}

// Workers on two clients with GroupConcurrency never run more jobs of a group at once than its
// limit, and a completion wakes the workers it unblocks in both clients: polling is 30s.
func TestWorkGroupConcurrency(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, func(cfg *Config) { cfg.ListenNotify = nil })
	other := startClient(t, e.cfg)
	mustCreate(t, e.c, "q", QueueOptions{Notify: true})
	waitFor(t, eventually, "LISTEN", func() bool {
		return e.c.workers.listening.Load() && other.workers.listening.Load()
	})
	var mu sync.Mutex
	running := map[string]int{}
	worst := 0
	h := func(ctx context.Context, job *Job) error {
		mu.Lock()
		running[job.GroupID]++
		worst = max(worst, running[job.GroupID])
		mu.Unlock()
		time.Sleep(20 * time.Millisecond)
		mu.Lock()
		running[job.GroupID]--
		mu.Unlock()
		return nil
	}
	opts := WorkOptions{LocalConcurrency: 3, GroupConcurrency: &GroupLimit{Default: 1}, PollingInterval: slowPoll}
	mustWorkJob(t, e.c, "q", h, opts)
	mustWorkJob(t, other, "q", h, opts)
	for g := range 3 {
		groupOf(t, e.c, "q", fmt.Sprintf("g%d", g), "", 4)
	}
	waitCompleted(t, e.c, "q", 12)
	mu.Lock()
	defer mu.Unlock()
	if worst > 1 {
		t.Fatalf("a group ran %d jobs at once, limit 1", worst)
	}
}

// LocalGroupConcurrency bounds the handlers of one Work call per group and tier. A job claimed past
// its group's limit goes back without spending an attempt, and a freed slot wakes the call's
// workers: polling is 30s.
func TestWorkLocalGroupConcurrency(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, nil)
	mustCreate(t, e.c, "q", QueueOptions{})
	var mu sync.Mutex
	running := map[string]int{}
	worst := map[string]int{}
	total, worstTotal := 0, 0
	mustWorkJob(t, e.c, "q", func(ctx context.Context, job *Job) error {
		mu.Lock()
		running[job.GroupID]++
		total++
		worst[job.GroupID] = max(worst[job.GroupID], running[job.GroupID])
		worstTotal = max(worstTotal, total)
		mu.Unlock()
		time.Sleep(50 * time.Millisecond)
		mu.Lock()
		running[job.GroupID]--
		total--
		mu.Unlock()
		return nil
	}, WorkOptions{
		LocalConcurrency:      4,
		LocalGroupConcurrency: &GroupLimit{Default: 1, Tiers: map[string]int{"pro": 2}},
		PollingInterval:       slowPoll,
	})
	groupOf(t, e.c, "q", "a", "pro", 5)
	groupOf(t, e.c, "q", "b", "", 5)
	for range 2 {
		mustSend(t, e.c, "q", nil, SendOptions{})
	}
	waitCompleted(t, e.c, "q", 12)
	mu.Lock()
	defer mu.Unlock()
	if worst["a"] > 2 || worst["b"] > 1 {
		t.Fatalf("most running at once per group: %v, want a <= 2 and b <= 1", worst)
	}
	if worstTotal < 2 {
		t.Fatalf("at most %d handlers ran at once; groups should run side by side", worstTotal)
	}
	if n := queryInt(t, e.c, `SELECT count(*) FROM `+e.c.Schema()+`.job WHERE name = 'q' AND retry_count <> 0`); n != 0 {
		t.Fatalf("%d jobs spent an attempt", n)
	}
	if errs := e.rec.workErrs(); len(errs) > 0 {
		t.Fatalf("errors: %v", errs)
	}
}

func TestGroupConcurrencyValidation(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})
	h := func(context.Context, *Job) error { return nil }
	fetches := []FetchOptions{
		{GroupConcurrency: &GroupLimit{}},
		{GroupConcurrency: &GroupLimit{Default: -1}},
		{GroupConcurrency: &GroupLimit{Default: 1, Tiers: map[string]int{"": 2}}},
		{GroupConcurrency: &GroupLimit{Default: 1, Tiers: map[string]int{"pro": 0}}},
	}
	for _, o := range fetches {
		if _, err := c.Fetch(bg, "q", o); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("Fetch with %+v: %v, want ErrInvalidArgument", o.GroupConcurrency, err)
		}
	}
	works := []WorkOptions{
		{GroupConcurrency: &GroupLimit{}},
		{LocalGroupConcurrency: &GroupLimit{Default: 0}},
		{LocalGroupConcurrency: &GroupLimit{Default: 1, Tiers: map[string]int{"": 1}}},
		{GroupConcurrency: &GroupLimit{Default: 1}, LocalGroupConcurrency: &GroupLimit{Default: 1}},
		{LocalGroupConcurrency: &GroupLimit{Default: 2}},
		{LocalConcurrency: 3, LocalGroupConcurrency: &GroupLimit{Default: 4}},
		{LocalConcurrency: 3, LocalGroupConcurrency: &GroupLimit{Default: 1, Tiers: map[string]int{"pro": 4}}},
	}
	for _, o := range works {
		if _, err := c.WorkJob(bg, "q", h, o); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("WorkJob with %+v / %+v: %v, want ErrInvalidArgument", o.GroupConcurrency, o.LocalGroupConcurrency, err)
		}
	}
	if n := workerCount(c); n != 0 {
		t.Fatalf("%d workers started by invalid calls", n)
	}
	ok := []WorkOptions{
		{GroupConcurrency: &GroupLimit{Default: 10}},
		{LocalConcurrency: 3, LocalGroupConcurrency: &GroupLimit{Default: 1, Tiers: map[string]int{"pro": 3}}},
	}
	for _, o := range ok {
		if _, err := c.WorkJob(bg, "q", h, o); err != nil {
			t.Errorf("WorkJob with %+v / %+v: %v", o.GroupConcurrency, o.LocalGroupConcurrency, err)
		}
	}
}

// A settle that frees a group slot, or a singleton slot, wakes a worker waiting for it, well inside
// its 30s polling interval: on the client's own pool with LISTEN off (local wake), and from another
// client through NOTIFY.
func TestGroupSlotWake(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		remote bool
		policy Policy
		settle string
	}{
		{"local complete", false, PolicyStandard, "complete"},
		{"local cancel", false, PolicyStandard, "cancel"},
		{"local delete", false, PolicyStandard, "delete"},
		{"local fail", false, PolicyStandard, "fail"},
		{"notify complete", true, PolicyStandard, "complete"},
		{"notify cancel", true, PolicyStandard, "cancel"},
		{"notify delete", true, PolicyStandard, "delete"},
		{"notify fail", true, PolicyStandard, "fail"},
		{"notify expiry", true, PolicyStandard, "expire"},
		{"singleton local complete", false, PolicySingleton, "complete"},
		{"singleton notify complete", true, PolicySingleton, "complete"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newWorkEnv(t, func(cfg *Config) { cfg.ListenNotify = Ptr(tc.remote) })
			mustCreate(t, e.c, "q", QueueOptions{Policy: tc.policy, Notify: true, RetryLimit: Ptr(0)})
			actor := e.c
			if tc.remote {
				cfg := e.cfg
				cfg.ListenNotify = Ptr(false)
				actor = startClient(t, cfg)
				waitFor(t, eventually, "LISTEN", e.c.workers.listening.Load)
			}
			// A singleton queue's jobs have no group, so only the policy frees the slot.
			opts := SendOptions{SingletonKey: "k", ExpireIn: time.Second}
			var work WorkOptions
			if tc.policy == PolicyStandard {
				opts.Group = &Group{ID: "g"}
				work.GroupConcurrency = &GroupLimit{Default: 1}
			}
			mustSend(t, actor, "q", nil, opts)
			first := fetchJob(t, actor, "q")
			mustSend(t, actor, "q", nil, opts)
			ch := handledAt(t, e.c, "q", work)
			if tc.settle == "expire" {
				time.Sleep(1100 * time.Millisecond)
			}
			begin := time.Now()
			var err error
			switch tc.settle {
			case "complete":
				_, err = actor.Complete(bg, "q", []*Job{first}, nil, CompleteOptions{})
			case "cancel":
				_, err = actor.Cancel(bg, "q", []*Job{first}, SettleOptions{})
			case "delete":
				_, err = actor.DeleteJob(bg, "q", []*Job{first}, SettleOptions{})
			case "fail":
				_, err = actor.Fail(bg, "q", []*Job{first}, "boom", SettleOptions{})
			case "expire":
				err = actor.Supervise(bg, "q")
			}
			if err != nil {
				t.Fatal(err)
			}
			pickedWithin(t, ch, begin, wakeLimit, "job held back by "+tc.name)
		})
	}
}

// A worker whose due jobs are all held back by a group limit sleeps until its polling interval
// instead of fetching in a loop: there is no future start time to set a timer for. The same holds
// for local group limits, where the worker gives a claimed job back.
func TestGroupBlockedNoBusyLoop(t *testing.T) {
	t.Parallel()
	t.Run("global", func(t *testing.T) {
		t.Parallel()
		e := newWorkEnv(t, nil)
		mustCreate(t, e.c, "q", QueueOptions{})
		groupOf(t, e.c, "q", "g", "", 5)
		fetchJob(t, e.c, "q") // holds the group's only slot
		fetches := countFetchesOn(e.c, "q")
		began := time.Now()
		mustWorkJob(t, e.c, "q", func(context.Context, *Job) error { return nil },
			WorkOptions{LocalConcurrency: 2, GroupConcurrency: &GroupLimit{Default: 1}, PollingInterval: time.Second})
		time.Sleep(2500 * time.Millisecond)
		// Two workers: a first fetch each and a poll each second, with room for timing. The window
		// is measured, since a busy runner can stretch the sleep; a busy loop would fetch hundreds
		// of times.
		n, polls := fetches.Load(), int64(time.Since(began)/time.Second)
		t.Logf("%d fetches in %s with 1s polling", n, time.Since(began).Round(time.Millisecond))
		if most := 2 * (polls + 2); n > most {
			t.Fatalf("%d fetches in %s with 1s polling, want at most %d", n, time.Since(began), most)
		}
		if n := queryInt(t, e.c, `SELECT count(*) FROM `+e.c.Schema()+`.job WHERE state = 'active'`); n != 1 {
			t.Fatalf("%d active jobs, want the one held", n)
		}
	})
	t.Run("local", func(t *testing.T) {
		t.Parallel()
		e := newWorkEnv(t, nil)
		mustCreate(t, e.c, "q", QueueOptions{})
		groupOf(t, e.c, "q", "g", "", 5)
		release := make(chan struct{})
		// Released after the checks below, so no job settles while they read the database.
		defer close(release)
		var started atomic.Int64
		fetches := countFetchesOn(e.c, "q")
		mustWorkJob(t, e.c, "q", func(context.Context, *Job) error {
			started.Add(1)
			<-release
			return nil
		}, WorkOptions{
			LocalConcurrency: 2,
			// The group is below the largest tier limit, so the fetch does not skip it: the idle
			// worker claims a job and gives it back.
			LocalGroupConcurrency: &GroupLimit{Default: 1, Tiers: map[string]int{"pro": 2}},
			PollingInterval:       time.Second,
		})
		waitFor(t, eventually, "a handler running", func() bool { return started.Load() == 1 })
		base, began := fetches.Load(), time.Now()
		time.Sleep(2500 * time.Millisecond)
		// The idle worker polls each second, with room for timing; the window is measured, since a
		// busy runner can stretch the sleep.
		n, polls := fetches.Load()-base, int64(time.Since(began)/time.Second)
		t.Logf("%d fetches in %s with 1s polling", n, time.Since(began).Round(time.Millisecond))
		if most := 2 * (polls + 1); n > most {
			t.Fatalf("%d fetches in %s with 1s polling, want at most %d", n, time.Since(began), most)
		}
		if s := started.Load(); s != 1 {
			t.Fatalf("%d handlers started for a group limited to 1", s)
		}
		if n := queryInt(t, e.c, `SELECT count(*) FROM `+e.c.Schema()+`.job WHERE retry_count <> 0`); n != 0 {
			t.Fatalf("%d jobs spent an attempt on a give-back", n)
		}
	})
}

// plainDB hides a DB's Begin, as a caller's DB that cannot begin a savepoint would.
type plainDB struct{ DB }

// A give-back inside a caller's transaction runs each restore in a savepoint: a restore the queue's
// policy refuses rolls back only its savepoint, the other job still goes back, and the transaction
// can run statements and commit. A caller's DB that cannot begin a savepoint gets the refusal as an
// error, since its transaction is aborted.
func TestGroupGiveBackInCallerTransaction(t *testing.T) {
	t.Parallel()
	for _, savepoints := range []bool{true, false} {
		t.Run(fmt.Sprintf("savepoints=%v", savepoints), func(t *testing.T) {
			t.Parallel()
			c := jobsClient(t, QueueOptions{Policy: PolicyStately})
			send := func(db DB, key string) string {
				id, err := c.Send(bg, "q", nil, SendOptions{SingletonKey: key, Group: &Group{ID: "g"}, DB: db})
				if err != nil || id == "" {
					t.Fatalf("Send %s: %q, %v", key, id, err)
				}
				return id
			}
			refused, back := send(nil, "k"), send(nil, "b")
			x, y := send(nil, "x"), send(nil, "y")
			execSQL(t, c, `UPDATE `+c.Schema()+`.job SET priority = 1 WHERE id = ANY($1::uuid[])`, []string{refused, back})
			rt, _ := c.runtime()
			tx, err := rt.pool.Begin(bg)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback(bg)
			var db DB = tx
			if !savepoints {
				db = plainDB{tx}
			}
			var newK string
			c.workers.hooks.afterClaim = func(_ string, attempt int, jobs []*Job) {
				// Inside the transaction, two more jobs of the group become active and a new job takes
				// the created slot of key k, which the claimed job of key k would need to go back.
				if _, err := tx.Exec(bg, `UPDATE `+c.Schema()+`.job SET state = 'active', started_on = now() WHERE id = ANY($1::uuid[])`, []string{x, y}); err != nil {
					t.Error(err)
				}
				newK = send(tx, "k")
			}
			got, err := c.Fetch(bg, "q", FetchOptions{BatchSize: 2, GroupConcurrency: &GroupLimit{Default: 2}, DB: db})
			if !savepoints {
				if err == nil || !strings.Contains(err.Error(), "aborted") {
					t.Fatalf("Fetch on a DB without savepoints: %v jobs, err %v; want the refusal as an error", jobIDs(got), err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != 1 || got[0].ID != refused {
				t.Fatalf("fetch returned %v, want only the refused job %s", jobIDs(got), refused)
			}
			var one int
			if err := tx.QueryRow(bg, `SELECT 1`).Scan(&one); err != nil {
				t.Fatalf("transaction unusable after the give-back: %v", err)
			}
			if err := tx.Commit(bg); err != nil {
				t.Fatalf("commit: %v", err)
			}
			wantState(t, c, "q", refused, JobActive)
			wantState(t, c, "q", back, JobCreated)
			wantState(t, c, "q", newK, JobCreated)
			wantState(t, c, "q", x, JobActive)
			wantState(t, c, "q", y, JobActive)
		})
	}
}
