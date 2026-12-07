package supervisor_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dagimg-dot/abay"
	"github.com/dagimg-dot/abay/internal/supervisor"
)

// expireTest: "should expire a job", "should expire a job - cascaded config" and "should expire a job
// through the standard (non-distributed) path". An active job past its expiry is failed with "job
// timed out" by a pass: retried while it has retries left, then failed with a dead letter copy. A
// job within its expiry is left alone, and so is a job of a queue the pass was not asked about.
func TestExpireAJob(t *testing.T) {
	t.Parallel()
	sharedOrPartitioned(t, func(t *testing.T, partition bool) {
		e := newEnv(t)
		e.queue("dlq", abay.QueueOptions{})
		e.queue("q", abay.QueueOptions{Partition: partition, RetryLimit: abay.Ptr(1), ExpireIn: time.Minute, DeadLetter: "dlq"})
		e.queue("other", abay.QueueOptions{RetryLimit: abay.Ptr(0), ExpireIn: time.Minute})
		s, log := e.sup(supervisor.Config{})

		id := e.active("q", abay.SendOptions{})
		fresh := e.active("q", abay.SendOptions{ExpireIn: time.Hour})
		other := e.active("other", abay.SendOptions{})
		e.expireActive("q")
		e.expireActive("other")
		e.exec(`UPDATE `+e.schema+`.job SET started_on = now() WHERE id = $1`, fresh)

		supervise(t, s, "q", "dlq")
		e.wantState("retry", id)
		if out := e.output(id); out != timedOut {
			t.Fatalf("output %s", out)
		}
		e.wantState("active", fresh, other)

		// Out of retries: failed, with a dead letter copy.
		if got := e.fetch("q", 1); got[0] != id {
			t.Fatalf("fetched %s", got[0])
		}
		e.expireActive("q")
		e.exec(`UPDATE `+e.schema+`.job SET started_on = now() WHERE id = $1`, fresh)
		e.dueMonitor("q")
		supervise(t, s, "q")
		e.wantState("failed", id)
		e.wantState("active", fresh)
		if n := e.int(`SELECT count(*) FROM `+e.schema+`.job WHERE name = 'dlq' AND source_id = $1`, id); n != 1 {
			t.Fatalf("%d dead letter copies, want 1", n)
		}
		if errs := log.errors(); len(errs) != 0 {
			t.Fatalf("OnError got %v", errs)
		}
	})
}

// expireTest: "should expire every timed out job when the sweep spans several batches". With a
// batch size of 2, five timed-out jobs take three batches, each its own transaction, and a running
// job is untouched.
func TestExpireBatches(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("q", abay.QueueOptions{RetryLimit: abay.Ptr(0)})
	s, _ := e.sup(supervisor.Config{ExpiryBatchSize: 2})
	var batches atomic.Int32
	supervisor.SetBeforeStatement(s, func(_ context.Context, op, _ string, _ []string) error {
		if op == supervisor.OpExpireTimeout {
			batches.Add(1)
		}
		return nil
	})

	e.insert("q", 5)
	ids := e.fetch("q", 5)
	running := e.active("q", abay.SendOptions{})
	e.expireActive("q")
	e.exec(`UPDATE `+e.schema+`.job SET started_on = now() WHERE id = $1`, running)

	supervise(t, s, "q")
	e.wantState("failed", ids...)
	e.wantState("active", running)
	if n := batches.Load(); n != 3 {
		t.Fatalf("%d timeout batches, want 3 (2 + 2 + 1)", n)
	}
}

// heartbeatTest: "should fail job by heartbeat timeout when no heartbeat is sent", "should not
// affect jobs without heartbeat config", "should extend heartbeat via manual touch" and "should
// retry job on heartbeat timeout and preserve heartbeat config".
func TestHeartbeat(t *testing.T) {
	t.Parallel()
	sharedOrPartitioned(t, func(t *testing.T, partition bool) {
		e := newEnv(t)
		e.queue("q", abay.QueueOptions{Partition: partition, RetryLimit: abay.Ptr(0), Heartbeat: 30 * time.Second})
		e.queue("r", abay.QueueOptions{Partition: partition, RetryLimit: abay.Ptr(1), Heartbeat: 30 * time.Second})
		s, _ := e.sup(supervisor.Config{})

		lost := e.active("q", abay.SendOptions{})
		touched := e.active("q", abay.SendOptions{})
		none := e.send("q", abay.SendOptions{})
		e.exec(`UPDATE `+e.schema+`.job SET heartbeat_seconds = NULL WHERE id = $1`, none)
		if got := e.fetch("q", 1); got[0] != none {
			t.Fatalf("fetched %s", got[0])
		}
		retried := e.active("r", abay.SendOptions{})
		e.exec(`UPDATE ` + e.schema + `.job SET heartbeat_on = heartbeat_on - interval '1 minute' WHERE state = 'active'`)
		if res, err := e.c.TouchByID(bg, "q", []string{touched}, abay.SettleOptions{}); err != nil || res.Affected != 1 {
			t.Fatalf("Touch = %+v, %v", res, err)
		}

		supervise(t, s)
		e.wantState("failed", lost)
		if out := e.output(lost); out != heartbeatTimeout {
			t.Fatalf("output %s", out)
		}
		e.wantState("active", touched, none)
		e.wantState("retry", retried)
		if n := e.int(`SELECT heartbeat_seconds FROM `+e.schema+`.job WHERE id = $1`, retried); n != 30 {
			t.Fatalf("retried job heartbeat_seconds = %d", n)
		}
	})
}

// A queue whose monitor interval has not passed since its last claim is skipped by every pass,
// manual or not, until it comes due; the same for maintenance.
func TestUnclaimedQueueIsSkipped(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("q", abay.QueueOptions{RetryLimit: abay.Ptr(0)})
	s, _ := e.sup(supervisor.Config{})

	supervise(t, s) // claims both intervals
	if !e.claimed("monitor_claim_on", "q") || !e.claimed("maintain_on", "q") {
		t.Fatal("first pass did not claim q")
	}

	id := e.active("q", abay.SendOptions{})
	e.expireActive("q")
	done := e.completed("q", 1)
	e.ageFinished(done...)

	supervise(t, s)
	e.wantState("active", id)
	e.wantState("completed", done...)

	// Monitor interval passed, maintenance interval not.
	e.exec(`UPDATE ` + e.schema + `.queue SET monitor_claim_on = monitor_claim_on - interval '61 seconds'`)
	supervise(t, s)
	e.wantState("failed", id)
	e.wantState("completed", done...)

	e.exec(`UPDATE ` + e.schema + `.queue SET maintain_on = maintain_on - interval '1 day'`)
	supervise(t, s)
	e.wantState("", done...)
}
