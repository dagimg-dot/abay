package abay

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dagimg-dot/abay/internal/schema"
)

var allPolicies = []Policy{PolicyStandard, PolicyShort, PolicySingleton, PolicyStately, PolicyExclusive, PolicyKeyStrictFIFO}

// partitionTable is the name create_queue gives a partition: true queue's table.
func partitionTable(name string) string {
	sum := sha256.Sum224([]byte(name))
	return "j" + hex.EncodeToString(sum[:])
}

// jobIndexSuffixes lists the numbers N of the <table>_iN indexes on a job table, sorted.
func jobIndexSuffixes(t *testing.T, c *Client, table string) []string {
	t.Helper()
	rt, err := c.runtime()
	if err != nil {
		t.Fatal(err)
	}
	rows, err := rt.pool.Query(context.Background(),
		`SELECT indexname FROM pg_indexes WHERE schemaname = $1 AND tablename = $2`, schema.Resolve(c.Schema()), table)
	if err != nil {
		t.Fatal(err)
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, n := range names {
		if s, ok := strings.CutPrefix(n, table+"_i"); ok {
			out = append(out, s)
		}
	}
	sort.Slice(out, func(i, j int) bool { return len(out[i]) < len(out[j]) || len(out[i]) == len(out[j]) && out[i] < out[j] })
	return out
}

func TestCreateQueueDefaults(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "q", QueueOptions{})
	q := mustGet(t, c, "q")
	if q.Policy != PolicyStandard || q.RetryLimit != DefaultRetryLimit || q.RetryDelay != 0 || q.RetryBackoff ||
		q.RetryDelayMax != nil || q.ExpireIn != DefaultExpireIn || q.Retention != DefaultRetention ||
		q.DeleteAfter != DefaultDeleteAfter || q.Partition || q.Heartbeat != nil || q.Notify || q.Paused ||
		q.PausedOn != nil || q.DeadLetter != "" || q.WarningQueueSize != 0 || q.Table != "job_common" {
		t.Errorf("defaults: %+v", q)
	}
	if q.CreatedOn.IsZero() || q.UpdatedOn.IsZero() {
		t.Error("timestamps not set")
	}
}

func TestCreateQueueAllOptions(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "dlq", QueueOptions{})
	mustCreate(t, c, "q", QueueOptions{
		Policy:           PolicyStately,
		DeadLetter:       "dlq",
		RetryLimit:       Ptr(5),
		RetryDelay:       3 * time.Second,
		RetryBackoff:     true,
		RetryDelayMax:    Ptr(time.Minute),
		ExpireIn:         time.Hour,
		Retention:        48 * time.Hour,
		DeleteAfter:      Ptr(time.Duration(0)),
		Heartbeat:        30 * time.Second,
		WarningQueueSize: 100,
		Notify:           true,
	})
	q := mustGet(t, c, "q")
	if q.Policy != PolicyStately || q.DeadLetter != "dlq" || q.RetryLimit != 5 || q.RetryDelay != 3*time.Second ||
		!q.RetryBackoff || q.RetryDelayMax == nil || *q.RetryDelayMax != time.Minute || q.ExpireIn != time.Hour ||
		q.Retention != 48*time.Hour || q.DeleteAfter != 0 || q.Heartbeat == nil || *q.Heartbeat != 30*time.Second ||
		q.WarningQueueSize != 100 || !q.Notify {
		t.Errorf("options not stored: %+v", q)
	}
	if n := queryInt(t, c, `SELECT retry_limit FROM `+c.Schema()+`.queue WHERE name = 'q'`); n != 5 {
		t.Errorf("retry_limit column %d", n)
	}
}

func TestCreateQueueEveryPolicy(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	extra := map[Policy][]string{
		PolicyStandard:      nil,
		PolicyShort:         {"1"},
		PolicySingleton:     {"2"},
		PolicyStately:       {"3"},
		PolicyExclusive:     {"6"},
		PolicyKeyStrictFIFO: {"8", "10"},
	}
	base := []string{"4", "7", "9", "11", "12", "13", "14", "15", "16", "17"}
	for _, p := range allPolicies {
		shared := "shared-" + string(p)
		mustCreate(t, c, shared, QueueOptions{Policy: p})
		if q := mustGet(t, c, shared); q.Policy != p || q.Table != "job_common" || q.Partition {
			t.Errorf("%s: %+v", shared, q)
		}

		own := "own-" + string(p)
		mustCreate(t, c, own, QueueOptions{Policy: p, Partition: true})
		q := mustGet(t, c, own)
		if q.Policy != p || !q.Partition || q.Table != partitionTable(own) {
			t.Errorf("%s: policy %s partition %v table %s", own, q.Policy, q.Partition, q.Table)
			continue
		}
		want := append(slices.Clone(base), extra[p]...)
		sort.Slice(want, func(i, j int) bool {
			return len(want[i]) < len(want[j]) || len(want[i]) == len(want[j]) && want[i] < want[j]
		})
		if got := jobIndexSuffixes(t, c, q.Table); !slices.Equal(got, want) {
			t.Errorf("%s: indexes %v, want %v", own, got, want)
		}
		fifoCheck := queryInt(t, c, `SELECT count(*) FROM pg_constraint WHERE conrelid = to_regclass($1) AND conname = 'job_key_strict_fifo_singleton_key_check'`,
			c.Schema()+"."+q.Table)
		if (p == PolicyKeyStrictFIFO) != (fifoCheck == 1) {
			t.Errorf("%s: key_strict_fifo check constraints %d", own, fifoCheck)
		}
		if n := queryInt(t, c, `SELECT count(*) FROM pg_inherits WHERE inhrelid = to_regclass($1)`, c.Schema()+"."+q.Table); n != 1 {
			t.Errorf("%s: table not attached to job", own)
		}
	}
}

func TestCreateQueueExistingIsNoOp(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "q", QueueOptions{RetryLimit: Ptr(7)})
	before := mustGet(t, c, "q")
	mustCreate(t, c, "q", QueueOptions{RetryLimit: Ptr(1), Policy: PolicyShort, Partition: true})
	after := mustGet(t, c, "q")
	if after.RetryLimit != 7 || after.Policy != PolicyStandard || after.Partition || !after.UpdatedOn.Equal(before.UpdatedOn) {
		t.Errorf("existing queue changed: %+v", after)
	}
}

func TestCreateQueueConcurrent(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	errs := make(chan error, 8)
	for range 8 {
		go func() { errs <- c.CreateQueue(context.Background(), "q", QueueOptions{Partition: true}) }()
	}
	for range 8 {
		if err := <-errs; err != nil {
			t.Error(err)
		}
	}
	if !tableExists(t, c, partitionTable("q")) {
		t.Error("partition table missing")
	}
}

func TestCreateQueueInvalid(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	ctx := context.Background()
	for _, name := range []string{"", "*x", "a b", "a'b", "é"} {
		if err := c.CreateQueue(ctx, name, QueueOptions{}); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("name %q: %v", name, err)
		}
	}
	bad := map[string]QueueOptions{
		"policy":               {Policy: "something"},
		"negative retry limit": {RetryLimit: Ptr(-1)},
		"fractional delay":     {RetryDelay: 1500 * time.Millisecond},
		"negative delay":       {RetryDelay: -time.Second},
		"delay max no backoff": {RetryDelayMax: Ptr(time.Minute)},
		"expire too long":      {ExpireIn: MaxExpireIn + time.Second},
		"expire negative":      {ExpireIn: -time.Second},
		"retention negative":   {Retention: -time.Second},
		"delete after < 0":     {DeleteAfter: Ptr(-time.Second)},
		"heartbeat too short":  {Heartbeat: 5 * time.Second},
		"dead letter itself":   {DeadLetter: "q"},
		"dead letter invalid":  {DeadLetter: "a b"},
	}
	for what, opts := range bad {
		if err := c.CreateQueue(ctx, "q", opts); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%s: want ErrInvalidArgument, got %v", what, err)
		}
	}
	if err := c.CreateQueue(ctx, "q", QueueOptions{DeadLetter: "missing"}); !errors.Is(err, ErrQueueNotFound) {
		t.Errorf("missing dead letter queue: %v", err)
	}
	if q, err := c.GetQueue(ctx, "q"); err != nil || q != nil {
		t.Errorf("a rejected queue was created: %v %v", q, err)
	}
	// The limits themselves are accepted.
	mustCreate(t, c, "edge", QueueOptions{ExpireIn: MaxExpireIn, Heartbeat: MinHeartbeat, RetryLimit: Ptr(0)})
}

func TestUpdateQueue(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	ctx := context.Background()
	mustCreate(t, c, "dlq", QueueOptions{})
	mustCreate(t, c, "dlq2", QueueOptions{})
	mustCreate(t, c, "q", QueueOptions{Policy: PolicyShort, RetryBackoff: true, RetryDelayMax: Ptr(time.Minute), Heartbeat: time.Minute, DeadLetter: "dlq"})
	before := mustGet(t, c, "q")

	err := c.UpdateQueue(ctx, "q", UpdateQueueOptions{
		RetryLimit:       Ptr(9),
		RetryDelay:       Ptr(2 * time.Second),
		ExpireIn:         Ptr(time.Hour),
		Retention:        Ptr(time.Hour),
		DeleteAfter:      Ptr(time.Duration(0)),
		WarningQueueSize: Ptr(10),
		Notify:           Ptr(true),
		DeadLetter:       Ptr("dlq2"),
	})
	if err != nil {
		t.Fatal(err)
	}
	q := mustGet(t, c, "q")
	if q.RetryLimit != 9 || q.RetryDelay != 2*time.Second || q.ExpireIn != time.Hour || q.Retention != time.Hour ||
		q.DeleteAfter != 0 || q.WarningQueueSize != 10 || !q.Notify || q.DeadLetter != "dlq2" {
		t.Errorf("update not applied: %+v", q)
	}
	// What the update left out is unchanged.
	if q.Policy != PolicyShort || !q.RetryBackoff || q.RetryDelayMax == nil || *q.RetryDelayMax != time.Minute ||
		q.Heartbeat == nil || *q.Heartbeat != time.Minute {
		t.Errorf("untouched settings changed: %+v", q)
	}
	if !q.UpdatedOn.After(before.UpdatedOn) && !q.UpdatedOn.Equal(before.UpdatedOn) {
		t.Errorf("updated_on went back")
	}
	if cached, _ := c.rt.Load().queues.get("q"); cached == nil || cached.RetryLimit != 9 {
		t.Errorf("cache not refreshed after update: %+v", cached)
	}

	if err := c.UpdateQueue(ctx, "q", UpdateQueueOptions{ClearRetryDelayMax: true, ClearHeartbeat: true, ClearDeadLetter: true}); err != nil {
		t.Fatal(err)
	}
	q = mustGet(t, c, "q")
	if q.RetryDelayMax != nil || q.Heartbeat != nil || q.DeadLetter != "" {
		t.Errorf("clear not applied: %+v", q)
	}

	if err := c.UpdateQueue(ctx, "q", UpdateQueueOptions{RetryBackoff: Ptr(true), RetryDelayMax: Ptr(2 * time.Minute), Heartbeat: Ptr(20 * time.Second)}); err != nil {
		t.Fatal(err)
	}
	q = mustGet(t, c, "q")
	if q.RetryDelayMax == nil || *q.RetryDelayMax != 2*time.Minute || q.Heartbeat == nil || *q.Heartbeat != 20*time.Second {
		t.Errorf("set after clear: %+v", q)
	}
}

func TestUpdateQueueInvalid(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	ctx := context.Background()
	mustCreate(t, c, "q", QueueOptions{RetryBackoff: true})
	bad := map[string]UpdateQueueOptions{
		"no properties":           {},
		"negative retry limit":    {RetryLimit: Ptr(-1)},
		"fractional delay":        {RetryDelay: Ptr(time.Millisecond)},
		"delay max no backoff":    {RetryDelayMax: Ptr(time.Minute)},
		"delay max backoff false": {RetryBackoff: Ptr(false), RetryDelayMax: Ptr(time.Minute)},
		"delay max and clear":     {RetryBackoff: Ptr(true), RetryDelayMax: Ptr(time.Minute), ClearRetryDelayMax: true},
		"expire too long":         {ExpireIn: Ptr(MaxExpireIn + time.Second)},
		"expire zero":             {ExpireIn: Ptr(time.Duration(0))},
		"retention zero":          {Retention: Ptr(time.Duration(0))},
		"heartbeat too short":     {Heartbeat: Ptr(time.Second)},
		"heartbeat and clear":     {Heartbeat: Ptr(time.Minute), ClearHeartbeat: true},
		"dead letter itself":      {DeadLetter: Ptr("q")},
		"dead letter and clear":   {DeadLetter: Ptr("x"), ClearDeadLetter: true},
	}
	for what, opts := range bad {
		if err := c.UpdateQueue(ctx, "q", opts); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%s: want ErrInvalidArgument, got %v", what, err)
		}
	}
	if err := c.UpdateQueue(ctx, "a b", UpdateQueueOptions{Notify: Ptr(true)}); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("invalid name: %v", err)
	}
	if err := c.UpdateQueue(ctx, "q", UpdateQueueOptions{DeadLetter: Ptr("missing")}); err == nil {
		t.Error("a missing dead letter queue was accepted")
	}
	// As in pg-boss, updating a queue that does not exist changes nothing.
	if err := c.UpdateQueue(ctx, "missing", UpdateQueueOptions{Notify: Ptr(true)}); err != nil {
		t.Errorf("update of missing queue: %v", err)
	}
}

func TestPauseResume(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	ctx := context.Background()
	mustCreate(t, c, "q", QueueOptions{})

	if err := c.PauseQueue(ctx, "q"); err != nil {
		t.Fatal(err)
	}
	q := mustGet(t, c, "q")
	if !q.Paused || q.PausedOn == nil {
		t.Fatalf("not paused: %+v", q)
	}
	first := *q.PausedOn

	time.Sleep(20 * time.Millisecond)
	if err := c.PauseQueue(ctx, "q"); err != nil {
		t.Fatal(err)
	}
	if q := mustGet(t, c, "q"); !q.PausedOn.Equal(first) {
		t.Errorf("second pause moved paused_on from %s to %s", first, q.PausedOn)
	}

	if err := c.ResumeQueue(ctx, "q"); err != nil {
		t.Fatal(err)
	}
	if q := mustGet(t, c, "q"); q.Paused || q.PausedOn != nil {
		t.Errorf("not resumed: %+v", q)
	}
	if err := c.ResumeQueue(ctx, "q"); err != nil {
		t.Errorf("resume of running queue: %v", err)
	}

	for _, f := range []func(context.Context, string) error{c.PauseQueue, c.ResumeQueue} {
		if err := f(ctx, "missing"); !errors.Is(err, ErrQueueNotFound) {
			t.Errorf("missing queue: %v", err)
		}
		if err := f(ctx, "a b"); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("invalid name: %v", err)
		}
	}
}

func TestResumeNotifies(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	mustCreate(t, c, "quiet", QueueOptions{})
	mustCreate(t, c, "loud", QueueOptions{Notify: true})

	conn, err := c.rt.Load().pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	var channel string
	if err := conn.QueryRow(ctx, `SELECT `+schema.NotifyChannelSQL(c.Schema())).Scan(&channel); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `LISTEN `+pgx.Identifier{channel}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = conn.Exec(context.Background(), `UNLISTEN *`) }()

	for _, name := range []string{"quiet", "loud"} {
		if err := c.PauseQueue(ctx, name); err != nil {
			t.Fatal(err)
		}
		if err := c.ResumeQueue(ctx, name); err != nil {
			t.Fatal(err)
		}
	}
	n, err := conn.Conn().WaitForNotification(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if n.Payload != "loud" || n.Channel != channel {
		t.Errorf("notification %q on %q", n.Payload, n.Channel)
	}
	short, cancelShort := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancelShort()
	if n, err := conn.Conn().WaitForNotification(short); err == nil {
		t.Errorf("unexpected second notification %q", n.Payload)
	}
}

func TestDeleteQueueShared(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	c.deleteBatchSize = 2
	ctx := context.Background()
	mustCreate(t, c, "q", QueueOptions{})
	mustCreate(t, c, "other", QueueOptions{})
	insertJobs(t, c, "q", 7)
	insertJobs(t, c, "other", 3)

	if err := c.DeleteQueue(ctx, "q"); err != nil {
		t.Fatal(err)
	}
	if q, err := c.GetQueue(ctx, "q"); err != nil || q != nil {
		t.Errorf("queue still there: %v %v", q, err)
	}
	if n := countJobs(t, c, "q"); n != 0 {
		t.Errorf("%d jobs left", n)
	}
	if n := countJobs(t, c, "other"); n != 3 {
		t.Errorf("other queue lost jobs: %d left", n)
	}
	if _, ok := c.rt.Load().queues.get("q"); ok {
		t.Error("deleted queue still cached")
	}
	if err := c.DeleteQueue(ctx, "q"); err != nil {
		t.Errorf("delete of missing queue: %v", err)
	}
	if err := c.DeleteQueue(ctx, "a b"); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("invalid name: %v", err)
	}
	// The name is free again.
	mustCreate(t, c, "q", QueueOptions{Policy: PolicyShort})
	if q := mustGet(t, c, "q"); q.Policy != PolicyShort {
		t.Errorf("recreated queue: %+v", q)
	}
}

func TestDeleteQueueDeadLetterInUse(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	ctx := context.Background()
	mustCreate(t, c, "dlq", QueueOptions{})
	mustCreate(t, c, "q", QueueOptions{DeadLetter: "dlq"})
	insertJobs(t, c, "dlq", 2)

	if err := c.DeleteQueue(ctx, "dlq"); !errors.Is(err, ErrQueueInUse) {
		t.Fatalf("queue referrer: want ErrQueueInUse, got %v", err)
	}
	if n := countJobs(t, c, "dlq"); n != 2 {
		t.Errorf("a refused delete removed jobs: %d left", n)
	}

	// A job of another queue naming it is a referrer too, even once the queue no longer does.
	if err := c.UpdateQueue(ctx, "q", UpdateQueueOptions{ClearDeadLetter: true}); err != nil {
		t.Fatal(err)
	}
	rt := c.rt.Load()
	if _, err := rt.pool.Exec(ctx, `INSERT INTO `+c.Schema()+`.job (name, dead_letter) VALUES ('q', 'dlq')`); err != nil {
		t.Fatal(err)
	}
	if err := c.DeleteQueue(ctx, "dlq"); !errors.Is(err, ErrQueueInUse) {
		t.Fatalf("job referrer: want ErrQueueInUse, got %v", err)
	}

	if _, err := rt.pool.Exec(ctx, `DELETE FROM `+c.Schema()+`.job WHERE name = 'q'`); err != nil {
		t.Fatal(err)
	}
	if err := c.DeleteQueue(ctx, "dlq"); err != nil {
		t.Fatalf("delete once unreferenced: %v", err)
	}
	if n := countJobs(t, c, "dlq"); n != 0 {
		t.Errorf("%d jobs left", n)
	}
}

func TestDeleteQueuePartitioned(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	ctx := context.Background()
	mustCreate(t, c, "q", QueueOptions{Partition: true, Policy: PolicyKeyStrictFIFO})
	table := mustGet(t, c, "q").Table
	insertJobsKeyed(t, c, "q", 5)
	rt := c.rt.Load()
	if _, err := rt.pool.Exec(ctx, `INSERT INTO `+c.Schema()+`.bam (name, version, status, queue, table_name, command)
		VALUES ('a', 48, 'pending', 'q', $1, 'x'), ('b', 48, 'failed', 'q', $1, 'x'), ('c', 48, 'completed', 'q', $1, 'x'),
		       ('d', 48, 'pending', 'other', 'job_common', 'x')`, table); err != nil {
		t.Fatal(err)
	}

	if err := c.DeleteQueue(ctx, "q"); err != nil {
		t.Fatal(err)
	}
	if tableExists(t, c, table) {
		t.Error("queue table not dropped")
	}
	if q, _ := c.GetQueue(ctx, "q"); q != nil {
		t.Error("queue row not deleted")
	}
	if n := queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.bam WHERE table_name = $1 AND status <> 'completed'`, table); n != 0 {
		t.Errorf("%d unfinished bam commands left for the dropped table", n)
	}
	if n := queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.bam`); n != 2 {
		t.Errorf("bam rows left %d, want the completed one and the other table's", n)
	}

	// Recreated in the shared table, it uses job_common.
	mustCreate(t, c, "q", QueueOptions{})
	if q := mustGet(t, c, "q"); q.Table != "job_common" {
		t.Errorf("recreated queue table %s", q.Table)
	}
}

// insertJobsKeyed inserts jobs with distinct singleton keys, which key_strict_fifo requires.
func insertJobsKeyed(t *testing.T, c *Client, queue string, n int) {
	t.Helper()
	_, err := c.rt.Load().pool.Exec(context.Background(),
		`INSERT INTO `+c.Schema()+`.job (name, policy, singleton_key) SELECT $1, 'key_strict_fifo', 'k' || i FROM generate_series(1, $2) i`, queue, n)
	if err != nil {
		t.Fatalf("insert keyed jobs: %v", err)
	}
}

// holdLock takes mode on a job table in its own transaction and releases it after hold.
func holdLock(t *testing.T, c *Client, table, mode string, hold time.Duration) <-chan struct{} {
	t.Helper()
	ctx := context.Background()
	tx, err := c.rt.Load().pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, fmt.Sprintf(`LOCK TABLE %s.%s IN %s MODE`, c.Schema(), table, mode)); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatal(err)
	}
	released := make(chan struct{})
	go func() {
		defer close(released)
		time.Sleep(hold)
		_ = tx.Rollback(ctx)
	}()
	t.Cleanup(func() { <-released })
	return released
}

func TestDeleteQueuePartitionedWaitsOutLock(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "q", QueueOptions{Partition: true})
	table := mustGet(t, c, "q").Table

	holdLock(t, c, "job_common", "ROW EXCLUSIVE", 300*time.Millisecond)
	began := time.Now()
	if err := c.DeleteQueue(context.Background(), "q"); err != nil {
		t.Fatal(err)
	}
	if time.Since(began) < 250*time.Millisecond {
		t.Errorf("delete did not wait for the lock: %s", time.Since(began))
	}
	if tableExists(t, c, table) {
		t.Error("table not dropped")
	}
}

func TestDeleteQueuePartitionedBusy(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "q", QueueOptions{Partition: true})
	table := mustGet(t, c, "q").Table

	holdLock(t, c, table, "ACCESS SHARE", 10*time.Second)
	began := time.Now()
	err := c.DeleteQueue(context.Background(), "q")
	if !errors.Is(err, ErrQueueBusy) {
		t.Fatalf("want ErrQueueBusy, got %v", err)
	}
	if elapsed := time.Since(began); elapsed > 8*time.Second {
		t.Errorf("gave up after %s", elapsed)
	}
	if !tableExists(t, c, table) || mustGet(t, c, "q") == nil {
		t.Error("a busy delete removed the queue")
	}
}

func TestGetQueues(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	ctx := context.Background()
	names := []string{"d", "a", "c", "e", "b"}
	for _, n := range names {
		mustCreate(t, c, n, QueueOptions{})
	}
	list := func(opts GetQueuesOptions) []string {
		t.Helper()
		qs, err := c.GetQueues(ctx, opts)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, q := range qs {
			out = append(out, q.Name)
		}
		return out
	}
	if got := list(GetQueuesOptions{}); !slices.Equal(got, []string{"a", "b", "c", "d", "e"}) {
		t.Errorf("all: %v", got)
	}
	if got := list(GetQueuesOptions{Names: []string{"e", "a", "missing"}}); !slices.Equal(got, []string{"a", "e"}) {
		t.Errorf("by names: %v", got)
	}
	var pages [][]string
	after := ""
	for {
		page := list(GetQueuesOptions{Limit: 2, After: after})
		if len(page) == 0 {
			break
		}
		pages = append(pages, page)
		after = page[len(page)-1]
	}
	if fmt.Sprint(pages) != "[[a b] [c d] [e]]" {
		t.Errorf("pages: %v", pages)
	}
	if got := list(GetQueuesOptions{Names: []string{"a", "b", "d"}, After: "a", Limit: 1}); !slices.Equal(got, []string{"b"}) {
		t.Errorf("names+after+limit: %v", got)
	}
	for _, bad := range []GetQueuesOptions{{Limit: -1}, {Limit: listLimitMax + 1}, {Names: []string{"a b"}}} {
		if _, err := c.GetQueues(ctx, bad); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%+v: %v", bad, err)
		}
	}
	if q, err := c.GetQueue(ctx, "missing"); err != nil || q != nil {
		t.Errorf("GetQueue missing: %v %v", q, err)
	}
}

func TestQueueCacheAcrossInstances(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	a, cfg := startNew(t)
	cfg.QueueCacheInterval = time.Second
	b := startClient(t, cfg)

	// A queue another instance created resolves at once through a cache miss.
	mustCreate(t, a, "q", QueueOptions{Policy: PolicyShort})
	rtB := b.rt.Load()
	q, err := b.resolveQueue(ctx, rtB, "q")
	if err != nil || q.Policy != PolicyShort {
		t.Fatalf("resolve through miss: %+v %v", q, err)
	}
	if _, err := b.resolveQueue(ctx, rtB, "missing"); !errors.Is(err, ErrQueueNotFound) {
		t.Errorf("missing queue: %v", err)
	}

	// Deleted by another instance, the entry goes at the next refresh.
	if err := a.DeleteQueue(ctx, "q"); err != nil {
		t.Fatal(err)
	}
	if _, ok := rtB.queues.get("q"); !ok {
		t.Fatal("entry gone before any refresh")
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, ok := rtB.queues.get("q"); !ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("refresh did not evict the deleted queue")
		}
		time.Sleep(50 * time.Millisecond)
	}

	// An update elsewhere shows up at the next refresh too.
	mustCreate(t, a, "r", QueueOptions{})
	if _, err := b.resolveQueue(ctx, rtB, "r"); err != nil {
		t.Fatal(err)
	}
	if err := a.UpdateQueue(ctx, "r", UpdateQueueOptions{Notify: Ptr(true)}); err != nil {
		t.Fatal(err)
	}
	deadline = time.Now().Add(5 * time.Second)
	for {
		if q, _ := rtB.queues.get("r"); q != nil && q.Notify {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("refresh did not pick up the update")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestUpdateEvictsQueueDeletedElsewhere(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	a, cfg := startNew(t)
	b := startClient(t, cfg)
	mustCreate(t, a, "q", QueueOptions{})
	rtB := b.rt.Load()
	if _, err := b.resolveQueue(ctx, rtB, "q"); err != nil {
		t.Fatal(err)
	}
	if err := a.DeleteQueue(ctx, "q"); err != nil {
		t.Fatal(err)
	}
	if err := b.UpdateQueue(ctx, "q", UpdateQueueOptions{Notify: Ptr(true)}); err != nil {
		t.Fatal(err)
	}
	if _, ok := rtB.queues.get("q"); ok {
		t.Error("stale entry kept after an update found no queue")
	}
	// A stale entry does not break DeleteQueue either.
	mustCreate(t, a, "s", QueueOptions{Partition: true})
	if _, err := b.resolveQueue(ctx, rtB, "s"); err != nil {
		t.Fatal(err)
	}
	if err := a.DeleteQueue(ctx, "s"); err != nil {
		t.Fatal(err)
	}
	if err := b.DeleteQueue(ctx, "s"); err != nil {
		t.Errorf("delete through stale entry: %v", err)
	}
}

func TestQueueNotFoundError(t *testing.T) {
	t.Parallel()
	err := queueNotFound("x")
	if !errors.Is(err, ErrQueueNotFound) || !strings.Contains(err.Error(), "x") {
		t.Errorf("%v", err)
	}
}
