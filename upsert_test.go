package abay

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dagimg-dot/abay/internal/pgdb"
)

// Tests of Upsert, after pg-boss 12.41.0 test/upsertTest.ts.

func mustUpsert(t *testing.T, c *Client, queue string, data any, opts UpdateOptions) UpsertResult {
	t.Helper()
	res, err := c.Upsert(bg, queue, data, opts)
	if err != nil {
		t.Fatalf("Upsert %s %+v: %v", queue, opts, err)
	}
	if res.Updated+res.Inserted != len(res.Jobs) || (res.Updated > 0 && res.Inserted > 0) || res.Inserted > 1 {
		t.Fatalf("Upsert %s: inconsistent result %+v", queue, res)
	}
	return res
}

// queuedWithKey counts the created and retry jobs of queue with key.
func queuedWithKey(t *testing.T, c *Client, queue, key string) int {
	t.Helper()
	return queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.job WHERE name = $1 AND singleton_key = $2 AND state < 'active'`, queue, key)
}

// An upsert by key inserts the first time, marked upsert_by_key, and edits that job in place after,
// keeping its id; by id it inserts a job with that id, and its options apply to the insert as Send
// would apply them.
func TestUpsertInsertsThenUpdates(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{RetryLimit: Ptr(4)})

	first := mustUpsert(t, c, "q", map[string]int{"v": 1}, UpdateOptions{SingletonKey: "k", Priority: Ptr(3)})
	if first.Inserted != 1 || first.Updated != 0 || len(first.Jobs) != 1 {
		t.Fatalf("first upsert: %+v", first)
	}
	id := first.Jobs[0]
	j := mustGetJob(t, c, "q", id)
	if dataOf(t, j) != `{"v":1}` || j.Priority != 3 || j.SingletonKey != "k" || j.RetryLimit != 4 {
		t.Errorf("inserted job: %+v", j)
	}
	if n := queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.job WHERE id = $1 AND upsert_by_key`, id); n != 1 {
		t.Error("a job upserted by key is not marked upsert_by_key")
	}
	second := mustUpsert(t, c, "q", map[string]int{"v": 2}, UpdateOptions{SingletonKey: "k"})
	if second.Inserted != 0 || second.Updated != 1 || !slices.Equal(second.Jobs, []string{id}) {
		t.Fatalf("second upsert: %+v", second)
	}
	if j := mustGetJob(t, c, "q", id); dataOf(t, j) != `{"v":2}` || j.Priority != 3 {
		t.Errorf("updated job: %+v", j)
	}

	const byID = "0b8d6c2e-8f1a-4c7e-9a52-6f3e1d0c9b7a"
	res := mustUpsert(t, c, "q", map[string]int{"i": 1}, UpdateOptions{ID: byID, StartAfter: Ptr(time.Hour), Heartbeat: Ptr(time.Duration(0))})
	if res.Inserted != 1 || !slices.Equal(res.Jobs, []string{byID}) {
		t.Fatalf("upsert by id: %+v", res)
	}
	j = mustGetJob(t, c, "q", byID)
	if d := time.Until(j.StartAfter); d < 59*time.Minute || d > 61*time.Minute || j.Heartbeat != nil {
		t.Errorf("inserted by id: start after %s, heartbeat %v", d, j.Heartbeat)
	}
	if n := queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.job WHERE id = $1 AND upsert_by_key IS NULL`, byID); n != 1 {
		t.Error("a job upserted by id is marked upsert_by_key")
	}
	if res := mustUpsert(t, c, "q", map[string]int{"i": 2}, UpdateOptions{ID: byID}); res.Updated != 1 || res.Jobs[0] != byID {
		t.Fatalf("second upsert by id: %+v", res)
	}
	if n := countJobs(t, c, "q"); n != 2 {
		t.Errorf("%d jobs, want 2", n)
	}
}

// An active job is not edited: the upsert inserts a fresh job beside it. On an exclusive queue the
// active job holds the key, so the insert is refused and the upsert does nothing. A job with the
// id that is no longer queued refuses the insert by id the same way.
func TestUpsertBesideActiveJob(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})
	mustCreate(t, c, "x", QueueOptions{Policy: PolicyExclusive})

	id := mustSend(t, c, "q", map[string]int{"v": 1}, SendOptions{SingletonKey: "k"})
	fetchOne(t, c, "q", id)
	res := mustUpsert(t, c, "q", map[string]int{"v": 2}, UpdateOptions{SingletonKey: "k"})
	if res.Inserted != 1 || res.Jobs[0] == id {
		t.Fatalf("upsert beside an active job: %+v", res)
	}
	if j := wantState(t, c, "q", id, JobActive); dataOf(t, j) != `{"v":1}` {
		t.Errorf("the active job changed: %s", j.Data)
	}

	xid := mustSend(t, c, "x", map[string]int{"v": 1}, SendOptions{SingletonKey: "k"})
	fetchOne(t, c, "x", xid)
	if res := mustUpsert(t, c, "x", map[string]int{"v": 2}, UpdateOptions{SingletonKey: "k"}); res.Inserted != 0 || res.Updated != 0 || res.Jobs != nil {
		t.Fatalf("upsert on an exclusive queue with an active key: %+v", res)
	}
	if res := mustUpsert(t, c, "x", nil, UpdateOptions{ID: xid}); res.Inserted != 0 || res.Updated != 0 {
		t.Fatalf("upsert by the id of an active job: %+v", res)
	}
	if n := countJobs(t, c, "x"); n != 1 {
		t.Errorf("%d jobs in x, want 1", n)
	}
}

// job_i13 holds only created jobs inserted by an upsert by key: Send keeps queueing jobs with the
// key on a standard queue, a failed upserted job goes back to retry beside a newer upserted job,
// and a cancelled one resumes beside it (pg-boss test/upsertTest.ts).
func TestUpsertByKeyIndex(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{RetryLimit: Ptr(1)})
	mustSend(t, c, "q", nil, SendOptions{SingletonKey: "s"})
	mustSend(t, c, "q", nil, SendOptions{SingletonKey: "s"})
	if res := mustUpsert(t, c, "q", nil, UpdateOptions{SingletonKey: "s", Priority: Ptr(1)}); res.Updated != 1 {
		t.Fatalf("upsert over sent jobs: %+v", res)
	}
	mustSend(t, c, "q", nil, SendOptions{SingletonKey: "s"})
	if n := queuedWithKey(t, c, "q", "s"); n != 3 {
		t.Errorf("%d queued jobs with key s, want 3", n)
	}

	first := mustUpsert(t, c, "q", map[string]int{"v": 1}, UpdateOptions{SingletonKey: "f"}).Jobs[0]
	execSQL(t, c, `UPDATE `+c.Schema()+`.job SET priority = 100 WHERE id = $1`, first)
	fetched := fetchOne(t, c, "q", first)
	if res := mustUpsert(t, c, "q", map[string]int{"v": 2}, UpdateOptions{SingletonKey: "f"}); res.Inserted != 1 {
		t.Fatalf("upsert while the first is active: %+v", res)
	}
	if _, err := c.Fail(bg, "q", []*Job{fetched}, nil, SettleOptions{}); err != nil {
		t.Fatal(err)
	}
	wantState(t, c, "q", first, JobRetry)
	if n := queuedWithKey(t, c, "q", "f"); n != 2 {
		t.Errorf("%d queued jobs with key f, want 2", n)
	}

	cancelled := mustUpsert(t, c, "q", map[string]int{"v": 1}, UpdateOptions{SingletonKey: "c"}).Jobs[0]
	if _, err := c.CancelByID(bg, "q", []string{cancelled}, SettleOptions{}); err != nil {
		t.Fatal(err)
	}
	if res := mustUpsert(t, c, "q", map[string]int{"v": 2}, UpdateOptions{SingletonKey: "c"}); res.Inserted != 1 {
		t.Fatalf("upsert after a cancel: %+v", res)
	}
	if res, err := c.Resume(bg, "q", []string{cancelled}, SettleOptions{}); err != nil || res.Affected != 1 {
		t.Fatalf("Resume: %+v %v", res, err)
	}
	if n := queuedWithKey(t, c, "q", "c"); n != 2 {
		t.Errorf("%d queued jobs with key c, want 2", n)
	}
}

// policyQueues creates one queue per policy on the shared table and a standard and a short queue
// with their own tables, and returns their names.
func policyQueues(t *testing.T, c *Client) []string {
	t.Helper()
	var names []string
	for _, p := range []Policy{PolicyStandard, PolicyShort, PolicySingleton, PolicyStately, PolicyExclusive, PolicyKeyStrictFIFO} {
		mustCreate(t, c, string(p), QueueOptions{Policy: p})
		names = append(names, string(p))
	}
	mustCreate(t, c, "standard.own", QueueOptions{Partition: true})
	mustCreate(t, c, "short.own", QueueOptions{Partition: true, Policy: PolicyShort})
	return append(names, "standard.own", "short.own")
}

// On every policy, and on queues with their own table, two upserts of a key that run at once agree
// on one job: one inserts, the other edits that job (pg-boss #942, 20 keys as its test).
func TestUpsertEveryPolicy(t *testing.T) {
	t.Parallel()
	c, cfg := startNew(t)
	other := startClient(t, cfg)
	for _, q := range policyQueues(t, c) {
		t.Run(q, func(t *testing.T) {
			res := mustUpsert(t, c, q, map[string]int{"v": 1}, UpdateOptions{SingletonKey: "seq"})
			again := mustUpsert(t, c, q, map[string]int{"v": 2}, UpdateOptions{SingletonKey: "seq"})
			if res.Inserted != 1 || again.Updated != 1 || again.Jobs[0] != res.Jobs[0] {
				t.Fatalf("insert then update: %+v %+v", res, again)
			}
			for i := range 20 {
				key := "k" + strconv.Itoa(i)
				var wg sync.WaitGroup
				results := make([]UpsertResult, 2)
				errs := make([]error, 2)
				for n, cl := range []*Client{c, other} {
					wg.Go(func() {
						results[n], errs[n] = cl.Upsert(bg, q, map[string]int{"n": n}, UpdateOptions{SingletonKey: key})
					})
				}
				wg.Wait()
				if errs[0] != nil || errs[1] != nil {
					t.Fatalf("%s: %v %v", key, errs[0], errs[1])
				}
				inserted := []int{results[0].Inserted, results[1].Inserted}
				slices.Sort(inserted)
				if !slices.Equal(inserted, []int{0, 1}) || results[0].Jobs[0] != results[1].Jobs[0] {
					t.Fatalf("%s: %+v %+v", key, results[0], results[1])
				}
			}
			if n := queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.job WHERE name = $1 AND state < 'active'`, q); n != 21 {
				t.Errorf("%d queued jobs, want 21", n)
			}
		})
	}
}

// Many upserts of one key from two clients at once converge on one job: no error, no second job,
// exactly one insert, and the job holds the data of the upsert that committed last. On abay's own
// pool the commit order is unknown, so the data is checked to be one that was sent. In caller
// transactions each upsert reads its transaction id, and the job's xmin, the id of the transaction
// that wrote its current version, names the last one; the job holds that upsert's data.
func TestUpsertConcurrentConverges(t *testing.T) {
	t.Parallel()
	// Three workers per client: each caller transaction holds one of the client's four pooled
	// connections.
	const workers, rounds = 6, 20
	for _, inTx := range []bool{false, true} {
		t.Run(map[bool]string{false: "own pool", true: "caller transactions"}[inTx], func(t *testing.T) {
			t.Parallel()
			c, cfg := startNew(t)
			other := startClient(t, cfg)
			mustCreate(t, c, "q", QueueOptions{Notify: true})
			pools := []*Client{c, other}
			// Both clients cache the queue first, so no upsert needs a second connection to read it.
			for _, cl := range pools {
				mustUpdate(t, cl, "q", nil, UpdateOptions{SingletonKey: "none", Priority: Ptr(0)})
			}

			var mu sync.Mutex
			inserted, updated := 0, 0
			sent := map[string]bool{}
			byTx := map[string]string{}
			var errs []error
			var wg sync.WaitGroup
			for w := range workers {
				cl := pools[w%2]
				wg.Go(func() {
					for r := range rounds {
						data := map[string]int{"w": w, "r": r}
						label := fmt.Sprintf(`{"r": %d, "w": %d}`, r, w)
						var res UpsertResult
						var xid string
						var err error
						if inTx {
							err = pgx.BeginFunc(bg, poolOf(t, cl), func(tx pgx.Tx) error {
								var uerr error
								if res, uerr = cl.Upsert(bg, "q", data, UpdateOptions{DB: tx, SingletonKey: "k"}); uerr != nil {
									return uerr
								}
								return tx.QueryRow(bg, `SELECT (txid_current() % 4294967296)::text`).Scan(&xid)
							})
						} else {
							res, err = cl.Upsert(bg, "q", data, UpdateOptions{SingletonKey: "k"})
						}
						mu.Lock()
						if err != nil {
							errs = append(errs, err)
						} else {
							inserted += res.Inserted
							updated += res.Updated
							sent[label] = true
							byTx[xid] = label
						}
						mu.Unlock()
					}
				})
			}
			wg.Wait()
			if len(errs) > 0 {
				t.Fatalf("%d upserts failed, first: %v", len(errs), errs[0])
			}
			if inserted != 1 || updated != workers*rounds-1 {
				t.Errorf("inserted %d, updated %d, want 1 and %d", inserted, updated, workers*rounds-1)
			}
			if n := countJobs(t, c, "q"); n != 1 {
				t.Fatalf("%d jobs, want 1", n)
			}
			var data, xmin string
			if err := poolOf(t, c).QueryRow(bg, `SELECT data::text, xmin::text FROM `+c.Schema()+`.job WHERE name = 'q'`).Scan(&data, &xmin); err != nil {
				t.Fatal(err)
			}
			// jsonb renders keys in its own order; the labels use the same.
			if !sent[data] {
				t.Errorf("the job holds %s, which no upsert sent", data)
			}
			if inTx {
				if byTx[xmin] != data {
					t.Errorf("the job holds %s, the last commit (xid %s) sent %q", data, xmin, byTx[xmin])
				}
			}
			t.Logf("%d upserts from two clients: 1 insert, %d updates, last data %s", workers*rounds, updated, data)
		})
	}
}

// xactID reads tx's transaction id as pg_locks shows it.
func xactID(t *testing.T, tx pgx.Tx) string {
	t.Helper()
	var xid string
	if err := tx.QueryRow(bg, `SELECT (txid_current() % 4294967296)::text`).Scan(&xid); err != nil {
		t.Fatal(err)
	}
	return xid
}

// waitOnXact waits until some backend waits for the transaction xid to end.
func waitOnXact(t *testing.T, c *Client, xid string) {
	t.Helper()
	waitFor(t, 10*time.Second, "a wait on transaction "+xid, func() bool {
		return queryInt(t, c, `SELECT count(*) FROM pg_locks WHERE locktype = 'transactionid' AND transactionid::text = $1 AND NOT granted`, xid) > 0
	})
}

// waitBlocked waits until the backend pid waits on a lock.
func waitBlocked(t *testing.T, c *Client, pid uint32) {
	t.Helper()
	waitFor(t, 10*time.Second, "the upsert to wait on a lock", func() bool {
		return queryInt(t, c, `SELECT count(*) FROM pg_locks WHERE pid = $1 AND NOT granted`, int(pid)) > 0
	})
}

// In a caller's transaction the job exists only if it commits, and nothing wakes before then. An
// upsert whose insert meets another transaction's uncommitted job of the key waits for it, then
// edits that job, and the caller's transaction is still usable: the conflict did not abort it.
func TestUpsertCallerTransaction(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{Notify: true})
	pool := poolOf(t, c)
	wait := listenSchema(t, c)

	for _, commit := range []bool{false, true} {
		tx, err := pool.Begin(bg)
		if err != nil {
			t.Fatal(err)
		}
		res, err := c.Upsert(bg, "q", map[string]bool{"commit": commit}, UpdateOptions{DB: tx, SingletonKey: "t"})
		if err != nil || res.Inserted != 1 {
			t.Fatalf("Upsert in a transaction: %+v %v", res, err)
		}
		if n := countJobs(t, c, "q"); n != 0 {
			t.Fatalf("%d jobs visible before the commit", n)
		}
		if got := listenAll(wait, 200*time.Millisecond); len(got) != 0 {
			t.Errorf("an uncommitted upsert notified %v", got)
		}
		end := tx.Rollback
		if commit {
			end = tx.Commit
		}
		if err := end(bg); err != nil {
			t.Fatal(err)
		}
		want, n := []string(nil), 0
		if commit {
			want, n = []string{"q"}, 1
		}
		if got := listenAll(wait, 300*time.Millisecond); !slices.Equal(got, want) {
			t.Errorf("commit %v: notified %v, want %v", commit, got, want)
		}
		if got := countJobs(t, c, "q"); got != n {
			t.Errorf("commit %v: %d jobs, want %d", commit, got, n)
		}
	}

	// The conflict: a holds an uncommitted upserted job of key c; b's update finds nothing, its
	// insert waits on job_i13, a commits, the insert is skipped and the update again edits a's job.
	a, err := pool.Begin(bg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.Rollback(bg) }()
	if res, err := c.Upsert(bg, "q", map[string]string{"by": "a"}, UpdateOptions{DB: a, SingletonKey: "c"}); err != nil || res.Inserted != 1 {
		t.Fatalf("a: %+v %v", res, err)
	}
	b, err := pool.Begin(bg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = b.Rollback(bg) }()
	done := make(chan error, 1)
	var res UpsertResult
	go func() {
		var err error
		res, err = c.Upsert(bg, "q", map[string]string{"by": "b"}, UpdateOptions{DB: b, SingletonKey: "c"})
		done <- err
	}()
	waitBlocked(t, c, b.Conn().PgConn().PID())
	if err := a.Commit(bg); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil || res.Updated != 1 || res.Inserted != 0 {
		t.Fatalf("b after the conflict: %+v %v", res, err)
	}
	if _, err := b.Exec(bg, `SELECT 1`); err != nil {
		t.Fatalf("the caller's transaction is unusable after the conflict: %v", err)
	}
	if err := b.Commit(bg); err != nil {
		t.Fatal(err)
	}
	if n := queuedWithKey(t, c, "q", "c"); n != 1 {
		t.Errorf("%d jobs with key c, want 1", n)
	}
	if got := queryText(t, c, `SELECT data->>'by' FROM `+c.Schema()+`.job WHERE singleton_key = 'c'`); got != "b" {
		t.Errorf("the job holds b's data? got %q", got)
	}
}

// Where transactions are SERIALIZABLE, the upsert whose insert meets a concurrent upsert's job
// fails with 40001 instead of waiting and skipping. On abay's own pool Upsert runs again and edits
// that job; in a caller's transaction the error reaches the caller.
func TestUpsertSerializationFailure(t *testing.T) {
	t.Parallel()
	c, cfg := startNew(t)
	mustCreate(t, c, "q", QueueOptions{})
	serial := cfg
	serial.ConnString = smallPoolURL() + "&default_transaction_isolation=serializable"
	sc := startClient(t, serial)
	pool := poolOf(t, c)

	for _, own := range []bool{true, false} {
		key := map[bool]string{true: "own", false: "caller"}[own]
		a, err := pool.Begin(bg)
		if err != nil {
			t.Fatal(err)
		}
		if res, err := c.Upsert(bg, "q", map[string]string{"by": "a"}, UpdateOptions{DB: a, SingletonKey: key}); err != nil || res.Inserted != 1 {
			t.Fatalf("a: %+v %v", res, err)
		}
		xid := xactID(t, a)
		var res UpsertResult
		done := make(chan error, 1)
		if own {
			go func() {
				var err error
				res, err = sc.Upsert(bg, "q", map[string]string{"by": "b"}, UpdateOptions{SingletonKey: key})
				done <- err
			}()
		} else {
			b, err := poolOf(t, sc).Begin(bg)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = b.Rollback(bg) }()
			go func() {
				var err error
				res, err = sc.Upsert(bg, "q", map[string]string{"by": "b"}, UpdateOptions{DB: b, SingletonKey: key})
				done <- err
			}()
		}
		// The insert waits for a's job; its snapshot is older than a's commit, so it must fail with
		// 40001 once a commits, and only a second attempt can succeed.
		waitOnXact(t, c, xid)
		if err := a.Commit(bg); err != nil {
			t.Fatal(err)
		}
		err = <-done
		if own {
			if err != nil || res.Updated != 1 {
				t.Errorf("own pool after a serialization failure: %+v %v", res, err)
			}
			if got := queryText(t, c, `SELECT data->>'by' FROM `+c.Schema()+`.job WHERE singleton_key = $1`, key); got != "b" {
				t.Errorf("own pool: the job holds %q's data", got)
			}
		} else if pgdb.SQLState(err) != pgdb.CodeSerialization {
			t.Errorf("caller transaction: got %v, want SQLSTATE 40001", err)
		}
		if n := queuedWithKey(t, c, "q", key); n != 1 {
			t.Errorf("%s: %d jobs, want 1", key, n)
		}
	}
}

// A key_strict_fifo queue needs a key to insert, so an upsert there must target one.
func TestUpsertKeyStrictFIFO(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{Policy: PolicyKeyStrictFIFO})
	id := mustSend(t, c, "q", nil, SendOptions{SingletonKey: "k"})
	if _, err := c.Upsert(bg, "q", nil, UpdateOptions{ID: id}); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("Upsert by id on key_strict_fifo: %v", err)
	}
	if res := mustUpdate(t, c, "q", map[string]int{"v": 1}, UpdateOptions{ID: id}); res.Updated != 1 {
		t.Errorf("Update by id on key_strict_fifo: %+v", res)
	}
	if res := mustUpsert(t, c, "q", nil, UpdateOptions{SingletonKey: "k2"}); res.Inserted != 1 {
		t.Errorf("Upsert by key on key_strict_fifo: %+v", res)
	}
}

// An upsert that inserts reaches a sleeping worker as a Send does, and one that edits a deferred job
// to due now as an Update does: on the same client through the local wake (LISTEN off), and from
// another client through NOTIFY, well within the 30s polling interval. An upsert that inserts a job
// due in 1s, on the same client, has it picked up when it is due.
func TestUpsertWakesWorkers(t *testing.T) {
	t.Parallel()
	for _, remote := range []bool{false, true} {
		t.Run(map[bool]string{false: "local", true: "notify"}[remote], func(t *testing.T) {
			t.Parallel()
			e := newWorkEnv(t, func(cfg *Config) { cfg.ListenNotify = Ptr(remote) })
			mustCreate(t, e.c, "q", QueueOptions{Notify: remote})
			mustCreate(t, e.c, "own", QueueOptions{Notify: remote, Partition: true})
			actor := e.c
			if remote {
				cfg := e.cfg
				cfg.ListenNotify = Ptr(false)
				actor = startClient(t, cfg)
				waitFor(t, 5*time.Second, "LISTEN", e.c.workers.listening.Load)
			}
			for _, q := range []string{"q", "own"} {
				ch := handledAt(t, e.c, q, WorkOptions{})
				begin := time.Now()
				if res := mustUpsert(t, actor, q, nil, UpdateOptions{SingletonKey: "new"}); res.Inserted != 1 {
					t.Fatalf("Upsert: %+v", res)
				}
				pickedWithin(t, ch, begin, wakeLimit, "the job upserted into "+q+" ("+t.Name()+")")

				mustSend(t, e.c, q, nil, SendOptions{SingletonKey: "old", StartAfter: time.Hour})
				time.Sleep(100 * time.Millisecond) // the worker's hint for the deferred job is set
				begin = time.Now()
				if res := mustUpsert(t, actor, q, nil, UpdateOptions{SingletonKey: "old", StartAfter: Ptr(time.Duration(0))}); res.Updated != 1 {
					t.Fatalf("Upsert: %+v", res)
				}
				pickedWithin(t, ch, begin, wakeLimit, "the job an upsert made due in "+q+" ("+t.Name()+")")
			}
		})
	}
	t.Run("deferred", func(t *testing.T) {
		t.Parallel()
		e := newWorkEnv(t, nil)
		mustCreate(t, e.c, "q", QueueOptions{})
		ch := handledAt(t, e.c, "q", WorkOptions{})
		begin := time.Now()
		mustUpsert(t, e.c, "q", nil, UpdateOptions{SingletonKey: "k", StartAfter: Ptr(time.Second)})
		if d := pickedWithin(t, ch, begin, time.Second+wakeLimit, "the job upserted with a 1s delay"); d < time.Second {
			t.Fatalf("picked up after %s, before it was due", d)
		}
	})
}
