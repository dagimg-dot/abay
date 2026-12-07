package abay

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dagimg-dot/abay/internal/pgdb"
	"github.com/dagimg-dot/abay/internal/testdb"
)

// concurrentClient starts a client whose pool has room for conns concurrent statements, and
// creates queue "q" with opts.
func concurrentClient(t *testing.T, conns int, opts QueueOptions) *Client {
	t.Helper()
	cfg := testConfig(t)
	sep := "?"
	if strings.Contains(testdb.URL(), "?") {
		sep = "&"
	}
	cfg.ConnString = testdb.URL() + sep + fmt.Sprintf("pool_max_conns=%d", conns)
	c := startClient(t, cfg)
	mustCreate(t, c, "q", opts)
	return c
}

// Concurrent fetches never hand out one job twice.
func TestConcurrentFetchNoDuplicates(t *testing.T) {
	t.Parallel()
	const jobs, workers = 200, 20
	c := concurrentClient(t, 10, QueueOptions{})
	recs := make([]JobInsert, jobs)
	if ids, err := c.Insert(bg, "q", recs, InsertOptions{}); err != nil || len(ids) != jobs {
		t.Fatalf("Insert = %d ids, %v", len(ids), err)
	}

	var mu sync.Mutex
	seen := map[string]int{}
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				got, err := c.Fetch(bg, "q", FetchOptions{BatchSize: 1 + w%5})
				if err != nil {
					t.Errorf("Fetch: %v", err)
					return
				}
				// Empty means every job left is claimed, or locked by a fetch that will claim it.
				if len(got) == 0 {
					return
				}
				mu.Lock()
				for _, j := range got {
					seen[j.ID]++
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if len(seen) != jobs {
		t.Fatalf("claimed %d distinct jobs, want %d", len(seen), jobs)
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("job %s handed out %d times", id, n)
		}
	}
	if n := queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.job WHERE name = 'q' AND state = 'active'`); n != jobs {
		t.Fatalf("%d active jobs, want %d", n, jobs)
	}
}

// Workers on a singleton queue never hold two jobs of one key at once.
func TestConcurrentSingletonOneActivePerKey(t *testing.T) {
	t.Parallel()
	const keys, perKey, workers = 5, 12, 10
	c := concurrentClient(t, 10, QueueOptions{Policy: PolicySingleton})
	var recs []JobInsert
	for k := range keys {
		for range perKey {
			recs = append(recs, JobInsert{SingletonKey: fmt.Sprintf("k%d", k)})
		}
	}
	if ids, err := c.Insert(bg, "q", recs, InsertOptions{}); err != nil || len(ids) != len(recs) {
		t.Fatalf("Insert = %d ids, %v", len(ids), err)
	}

	ctx, cancel := context.WithTimeout(bg, time.Minute)
	defer cancel()
	var mu sync.Mutex
	active := map[string]int{}
	var done atomic.Int64
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for done.Load() < int64(len(recs)) && ctx.Err() == nil {
				got, err := c.Fetch(ctx, "q", FetchOptions{BatchSize: 1 + w%3, IncludeMetadata: true})
				if err != nil {
					t.Errorf("Fetch: %v", err)
					return
				}
				if len(got) == 0 {
					time.Sleep(2 * time.Millisecond)
					continue
				}
				mu.Lock()
				for _, j := range got {
					active[j.SingletonKey]++
					if active[j.SingletonKey] > 1 {
						t.Errorf("key %s has %d jobs active", j.SingletonKey, active[j.SingletonKey])
					}
				}
				mu.Unlock()
				time.Sleep(time.Millisecond)
				// Release the key in memory before the completion commits: once it does, another
				// worker may rightly claim the key's next job.
				mu.Lock()
				for _, j := range got {
					active[j.SingletonKey]--
				}
				mu.Unlock()
				res, err := c.Complete(ctx, "q", got, nil, CompleteOptions{})
				if err != nil {
					t.Errorf("Complete: %v", err)
					return
				}
				done.Add(int64(res.Affected))
			}
		}()
	}
	wg.Wait()
	if n := done.Load(); n != int64(len(recs)) {
		t.Fatalf("completed %d of %d jobs", n, len(recs))
	}
}

// Two transactions inserting the same keys in opposite orders do not deadlock: the insert takes
// rows in key order, so the second waits for the first and then skips the keys it took.
func TestConcurrentBulkInsertNoDeadlock(t *testing.T) {
	t.Parallel()
	const rounds, keys = 15, 40
	c := concurrentClient(t, 4, QueueOptions{Policy: PolicyExclusive})
	rt, err := c.runtime()
	if err != nil {
		t.Fatal(err)
	}
	for r := range rounds {
		var forward []JobInsert
		for k := range keys {
			forward = append(forward, JobInsert{SingletonKey: fmt.Sprintf("r%d-k%02d", r, k)})
		}
		backward := slices.Clone(forward)
		slices.Reverse(backward)

		var wg sync.WaitGroup
		start := make(chan struct{})
		counts := make([]int, 2)
		for i, recs := range [][]JobInsert{forward, backward} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				err := pgdb.InTx(bg, rt.pool, func(tx pgx.Tx) error {
					ids, err := c.Insert(bg, "q", recs, InsertOptions{DB: tx})
					counts[i] = len(ids)
					if err == nil {
						time.Sleep(5 * time.Millisecond) // hold the rows so the other insert meets them
					}
					return err
				})
				if err != nil {
					t.Errorf("round %d insert %d: %v (SQLSTATE %s)", r, i, err, pgdb.SQLState(err))
				}
			}()
		}
		close(start)
		wg.Wait()
		if t.Failed() {
			return
		}
		if counts[0]+counts[1] != keys {
			t.Fatalf("round %d inserted %d + %d jobs, want %d in all", r, counts[0], counts[1], keys)
		}
	}
}
