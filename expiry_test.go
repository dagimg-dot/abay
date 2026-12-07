package abay

import (
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dagimg-dot/abay/internal/pgdb"
	"github.com/dagimg-dot/abay/internal/plans"
)

// expire runs one batch of the supervisor's timeout (or heartbeat) sweep over a queue's table, as
// the supervisor will: under the sweep's advisory lock, in its own transaction.
func expire(t *testing.T, c *Client, queue string, heartbeat bool, limit int, queues ...string) int {
	t.Helper()
	rt, err := c.runtime()
	if err != nil {
		t.Fatal(err)
	}
	table := mustGet(t, c, queue).Table
	lock, sql := plans.LockFailJobsByTimeout(table), plans.FailJobsByTimeout(c.cfg.schema, table)
	if heartbeat {
		lock, sql = plans.LockFailJobsByHeartbeat(table), plans.FailJobsByHeartbeat(c.cfg.schema, table)
	}
	var picked int
	err = pgdb.Locked(bg, rt.pool, c.cfg.schema, lock, func(tx pgx.Tx) error {
		return tx.QueryRow(bg, sql, queues, limit).Scan(&picked)
	})
	if err != nil {
		t.Fatalf("expiry sweep: %v", err)
	}
	return picked
}

// expireTest: an active job past its expireIn is failed with "job timed out", retried while it has
// retries left, and dead lettered when it has none; jobs within their time and other queues are
// left alone. Batches pick at most the limit.
func TestFailJobsByTimeout(t *testing.T) {
	t.Parallel()
	for _, partition := range []bool{false, true} {
		t.Run(map[bool]string{false: "shared", true: "partitioned"}[partition], func(t *testing.T) {
			t.Parallel()
			c, _ := startNew(t)
			mustCreate(t, c, "dlq", QueueOptions{})
			mustCreate(t, c, "q", QueueOptions{Partition: partition, RetryLimit: Ptr(1), ExpireIn: time.Minute, DeadLetter: "dlq"})
			mustCreate(t, c, "other", QueueOptions{Partition: partition, RetryLimit: Ptr(0), ExpireIn: time.Minute})
			backdate := func(queue string) {
				execSQL(t, c, `UPDATE `+c.Schema()+`.job SET started_on = started_on - interval '2 minutes' WHERE name = $1 AND state = 'active'`, queue)
			}

			id := mustSend(t, c, "q", map[string]int{"n": 1}, SendOptions{})
			fetchOne(t, c, "q", id)
			fresh := mustSend(t, c, "q", nil, SendOptions{ExpireIn: time.Hour})
			fetchOne(t, c, "q", fresh)
			otherID := mustSend(t, c, "other", nil, SendOptions{})
			fetchOne(t, c, "other", otherID)
			backdate("q")
			backdate("other")

			if n := expire(t, c, "q", false, plans.ExpiryBatchSize, "q"); n != 1 {
				t.Fatalf("picked %d, want 1", n)
			}
			j := wantState(t, c, "q", id, JobRetry)
			if string(j.Output) != `{"value": {"message": "job timed out"}}` {
				t.Fatalf("output %s", j.Output)
			}
			wantState(t, c, "q", fresh, JobActive)
			if !partition {
				wantState(t, c, "other", otherID, JobActive) // same table, not in $1
			}
			if n := expire(t, c, "q", false, plans.ExpiryBatchSize, "q"); n != 0 {
				t.Fatalf("second sweep picked %d", n)
			}

			// Out of retries: failed, with a dead letter copy.
			fetchOne(t, c, "q", id)
			backdate("q")
			if n := expire(t, c, "q", false, plans.ExpiryBatchSize, "q"); n != 1 {
				t.Fatalf("picked %d, want 1", n)
			}
			wantState(t, c, "q", id, JobFailed)
			if dl := mustFetch(t, c, "dlq", FetchOptions{IncludeMetadata: true}); len(dl) != 1 || dl[0].SourceID != id {
				t.Fatalf("dead letter = %+v", dl)
			}

			// Batches pick at most the limit.
			ids, err := c.Insert(bg, "other", []JobInsert{{}, {}}, InsertOptions{})
			if err != nil || len(ids) != 2 {
				t.Fatalf("Insert = %v, %v", ids, err)
			}
			mustFetch(t, c, "other", FetchOptions{BatchSize: 2})
			backdate("other")
			if n := expire(t, c, "other", false, 2, "other"); n != 2 {
				t.Fatalf("first batch picked %d, want 2", n)
			}
			if n := expire(t, c, "other", false, 2, "other"); n != 1 {
				t.Fatalf("second batch picked %d, want 1", n)
			}
			if n := expire(t, c, "other", false, 2, "other"); n != 0 {
				t.Fatalf("third batch picked %d, want 0", n)
			}
			if n := queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.job WHERE name = 'other' AND state = 'failed'`); n != 3 {
				t.Fatalf("%d failed jobs in other, want 3", n)
			}
		})
	}
}

// heartbeatTest: an active job whose heartbeat is older than its heartbeat interval is failed with
// "job heartbeat timeout"; a touched job and a job without a heartbeat are left alone.
func TestFailJobsByHeartbeat(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{RetryLimit: Ptr(0), Heartbeat: 30 * time.Second})
	lost := mustSend(t, c, "q", nil, SendOptions{})
	jl := fetchOne(t, c, "q", lost)
	alive := mustSend(t, c, "q", nil, SendOptions{})
	ja := fetchOne(t, c, "q", alive)
	none := mustSend(t, c, "q", nil, SendOptions{Heartbeat: 0})
	execSQL(t, c, `UPDATE `+c.Schema()+`.job SET heartbeat_seconds = NULL WHERE id = $1`, none)
	fetchOne(t, c, "q", none)
	if jl.Heartbeat == nil {
		t.Fatal("job has no heartbeat")
	}
	execSQL(t, c, `UPDATE `+c.Schema()+`.job SET heartbeat_on = heartbeat_on - interval '1 minute' WHERE name = 'q'`)
	if res, err := c.Touch(bg, "q", []*Job{ja}, SettleOptions{}); err != nil || res.Affected != 1 {
		t.Fatalf("Touch = %+v, %v", res, err)
	}

	// The timeout sweep does not look at heartbeats.
	if n := expire(t, c, "q", false, plans.ExpiryBatchSize, "q"); n != 0 {
		t.Fatalf("timeout sweep picked %d", n)
	}
	if n := expire(t, c, "q", true, plans.ExpiryBatchSize, "q"); n != 1 {
		t.Fatalf("heartbeat sweep picked %d, want 1", n)
	}
	j := wantState(t, c, "q", lost, JobFailed)
	if string(j.Output) != `{"value": {"message": "job heartbeat timeout"}}` {
		t.Fatalf("output %s", j.Output)
	}
	wantState(t, c, "q", alive, JobActive)
	wantState(t, c, "q", none, JobActive)
}
