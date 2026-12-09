package abay

import (
	"errors"
	"slices"
	"testing"

	"github.com/dagimg-dot/abay/internal/pgdb"
)

// fetchTest.
func TestFetchBatchAndMetadata(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})
	if _, err := c.Insert(bg, "q", []JobInsert{{}, {}, {}, {}}, InsertOptions{}); err != nil {
		t.Fatal(err)
	}
	batch := mustFetch(t, c, "q", FetchOptions{BatchSize: 3})
	if len(batch) != 3 {
		t.Fatalf("batch of %d, want 3", len(batch))
	}
	meta := mustFetch(t, c, "q", FetchOptions{BatchSize: 3, IncludeMetadata: true})
	if len(meta) != 1 {
		t.Fatalf("second batch of %d, want the 1 left", len(meta))
	}
	j := meta[0]
	if !j.HasMetadata || j.State != JobActive || j.StartedOn == nil || j.HeartbeatOn == nil || j.Policy != PolicyStandard ||
		j.CreatedOn.IsZero() || j.KeepUntil.IsZero() || j.CompletedOn != nil {
		t.Fatalf("metadata = %+v", j)
	}
	if _, err := c.Fetch(bg, "q", FetchOptions{BatchSize: -1}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("BatchSize -1: %v", err)
	}
	if _, err := c.Fetch(bg, "q", FetchOptions{MinPriority: Ptr(2), MaxPriority: Ptr(1)}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("MinPriority > MaxPriority: %v", err)
	}
}

// retryCount counts claims after the first: the first claim leaves it 0, a claim after a failure
// raises it, and a claim after a restore (which clears started_on) does not.
func TestFetchRetryCountRule(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{RetryLimit: Ptr(5)})
	id := mustSend(t, c, "q", nil, SendOptions{})

	if j := fetchOne(t, c, "q", id); j.RetryCount != 0 {
		t.Fatalf("first claim RetryCount = %d", j.RetryCount)
	}
	if _, err := c.FailByID(bg, "q", []string{id}, nil, SettleOptions{}); err != nil {
		t.Fatal(err)
	}
	wantState(t, c, "q", id, JobRetry)
	j := fetchOne(t, c, "q", id)
	if j.RetryCount != 1 {
		t.Fatalf("claim after a failure RetryCount = %d, want 1", j.RetryCount)
	}
	if err := c.restore(bg, "q", []string{id}, nil); err != nil {
		t.Fatal(err)
	}
	r := wantState(t, c, "q", id, JobCreated)
	if r.StartedOn != nil || r.HeartbeatOn != nil {
		t.Fatalf("restored job keeps started_on %v heartbeat_on %v", r.StartedOn, r.HeartbeatOn)
	}
	if j := fetchOne(t, c, "q", id); j.RetryCount != 1 {
		t.Fatalf("claim after a restore RetryCount = %d, want still 1", j.RetryCount)
	}
}

// priorityTest.
func TestFetchPriority(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})
	low := mustSend(t, c, "q", nil, SendOptions{Priority: 1})
	mid := mustSend(t, c, "q", nil, SendOptions{Priority: 5})
	high := mustSend(t, c, "q", nil, SendOptions{Priority: 10})
	neg := mustSend(t, c, "q", nil, SendOptions{Priority: -3})

	if j := mustFetch(t, c, "q", FetchOptions{MinPriority: Ptr(11)}); len(j) != 0 {
		t.Fatalf("MinPriority above every job fetched %v", jobIDs(j))
	}
	if j := mustFetch(t, c, "q", FetchOptions{MaxPriority: Ptr(-4)}); len(j) != 0 {
		t.Fatalf("MaxPriority below every job fetched %v", jobIDs(j))
	}
	inRange := mustFetch(t, c, "q", FetchOptions{MinPriority: Ptr(2), MaxPriority: Ptr(9), BatchSize: 10})
	if !slices.Equal(jobIDs(inRange), []string{mid}) {
		t.Fatalf("priority 2..9 fetched %v, want only %s", jobIDs(inRange), mid)
	}
	// A batch is claimed in priority order but comes back in no particular order, so order is
	// checked one fetch at a time.
	if j := mustFetch(t, c, "q", FetchOptions{MaxPriority: Ptr(1)}); !slices.Equal(jobIDs(j), []string{low}) {
		t.Fatalf("MaxPriority 1 fetched %v, want %s first", jobIDs(j), low)
	}
	if j := mustFetch(t, c, "q", FetchOptions{MaxPriority: Ptr(1), BatchSize: 10}); !slices.Equal(jobIDs(j), []string{neg}) {
		t.Fatalf("MaxPriority 1 fetched %v, want %s", jobIDs(j), neg)
	}
	fetchOne(t, c, "q", high)

	// Without bounds: descending priority, then oldest first.
	a := mustSend(t, c, "q", nil, SendOptions{Priority: 1})
	b := mustSend(t, c, "q", nil, SendOptions{Priority: 2})
	d := mustSend(t, c, "q", nil, SendOptions{Priority: 1})
	fetchOne(t, c, "q", b)
	fetchOne(t, c, "q", a)
	fetchOne(t, c, "q", d)
}

// A paused queue hands out nothing; sends carry on, and resuming hands out the backlog.
func TestFetchPausedQueue(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})
	if err := c.PauseQueue(bg, "q"); err != nil {
		t.Fatal(err)
	}
	id := mustSend(t, c, "q", nil, SendOptions{})
	fetchNone(t, c, "q", FetchOptions{})
	if err := c.ResumeQueue(bg, "q"); err != nil {
		t.Fatal(err)
	}
	fetchOne(t, c, "q", id)
}

// A flow child marked blocked is never fetched until it is unblocked.
func TestFetchSkipsBlocked(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})
	id := mustSend(t, c, "q", nil, SendOptions{})
	execSQL(t, c, `UPDATE `+c.Schema()+`.job SET blocked = true, pending_dependencies = 1 WHERE id = $1`, id)
	fetchNone(t, c, "q", FetchOptions{IgnoreStartAfter: true})

	// Completing with IncludeQueued completes and unblocks it.
	res, err := c.CompleteByID(bg, "q", []string{id}, nil, CompleteOptions{IncludeQueued: true})
	if err != nil || res.Affected != 1 {
		t.Fatalf("CompleteByID IncludeQueued = %+v, %v", res, err)
	}
	j := wantState(t, c, "q", id, JobCompleted)
	if j.Blocked || j.PendingDependencies != 0 {
		t.Fatalf("completed child still blocked=%v pending=%d", j.Blocked, j.PendingDependencies)
	}
}

// The fetch reads the queue's own table: a partitioned queue works the same way.
func TestFetchPartitionedQueue(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{Partition: true})
	if q := mustGet(t, c, "q"); q.Table == "job_common" {
		t.Fatal("partitioned queue in job_common")
	}
	id := mustSend(t, c, "q", map[string]int{"x": 1}, SendOptions{})
	j := fetchOne(t, c, "q", id)
	if _, err := c.Complete(bg, "q", []*Job{j}, map[string]string{"ok": "yes"}, CompleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if got := wantState(t, c, "q", id, JobCompleted); string(got.Output) != `{"ok": "yes"}` {
		t.Fatalf("output %s", got.Output)
	}
}

// Two fetches that claim jobs of several policy keys can deadlock on the policy's unique index. A
// trigger stands in for the other fetch: it raises a deadlock (40P01) for each job that turns active
// until a sequence, which a rollback does not reset, passes deadlock_limit. On abay's own pool the
// fetch claims again, fetchDeadlockAttempts times in all, and one that keeps deadlocking is empty,
// not an error. In a caller's transaction the deadlock aborted the transaction, so Fetch returns it.
func TestFetchDeadlockClaimsAgain(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})
	q, err := c.GetQueue(bg, "q")
	if err != nil {
		t.Fatal(err)
	}
	s, pool := c.Schema(), poolOf(t, c)
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(bg, sql, args...); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	exec(`CREATE SEQUENCE ` + s + `.deadlock_seq`)
	exec(`CREATE TABLE ` + s + `.deadlock_limit (n bigint NOT NULL)`)
	exec(`INSERT INTO ` + s + `.deadlock_limit VALUES (0)`)
	exec(`CREATE FUNCTION ` + s + `.deadlock() RETURNS trigger LANGUAGE plpgsql AS $$
	  BEGIN
	    IF NEW.state = 'active' AND OLD.state <> 'active'
	      AND nextval('` + s + `.deadlock_seq') <= (SELECT n FROM ` + s + `.deadlock_limit) THEN
	      RAISE EXCEPTION 'deadlock stand-in' USING ERRCODE = '40P01';
	    END IF;
	    RETURN NEW;
	  END $$`)
	exec(`CREATE TRIGGER deadlock BEFORE UPDATE ON ` + s + `.` + q.Table + ` FOR EACH ROW EXECUTE FUNCTION ` + s + `.deadlock()`)
	// deadlocks makes the next n claims deadlock and returns how many claims ran since.
	deadlocks := func(n int) func() int {
		exec(`SELECT setval('` + s + `.deadlock_seq', 1, false)`)
		exec(`UPDATE `+s+`.deadlock_limit SET n = $1`, n)
		return func() int {
			return queryInt(t, c, `SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM `+s+`.deadlock_seq`)
		}
	}

	t.Run("claims again", func(t *testing.T) {
		id := mustSend(t, c, "q", nil, SendOptions{})
		claims := deadlocks(fetchDeadlockAttempts - 1)
		jobs := mustFetch(t, c, "q", FetchOptions{})
		if len(jobs) != 1 || jobs[0].ID != id {
			t.Fatalf("fetched %v, want job %s", jobs, id)
		}
		if n := claims(); n != fetchDeadlockAttempts {
			t.Fatalf("%d claims, want %d", n, fetchDeadlockAttempts)
		}
	})
	t.Run("empty after the last attempt", func(t *testing.T) {
		id := mustSend(t, c, "q", nil, SendOptions{})
		claims := deadlocks(fetchDeadlockAttempts)
		if jobs := mustFetch(t, c, "q", FetchOptions{}); len(jobs) != 0 {
			t.Fatalf("fetched %d jobs, want an empty fetch", len(jobs))
		}
		if n := claims(); n != fetchDeadlockAttempts {
			t.Fatalf("%d claims, want %d", n, fetchDeadlockAttempts)
		}
		wantState(t, c, "q", id, JobCreated)
		deadlocks(0)
		fetchOne(t, c, "q", id)
	})
	t.Run("caller transaction", func(t *testing.T) {
		mustSend(t, c, "q", nil, SendOptions{})
		claims := deadlocks(1)
		tx, err := pool.Begin(bg)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(bg) }()
		if _, err := c.Fetch(bg, "q", FetchOptions{DB: tx}); pgdb.SQLState(err) != pgdb.CodeDeadlockDetected {
			t.Fatalf("Fetch in a transaction: %v, want the deadlock", err)
		}
		if n := claims(); n != 1 {
			t.Fatalf("%d claims, want 1", n)
		}
	})
}
