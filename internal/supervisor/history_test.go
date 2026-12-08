package supervisor_test

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/dagimg-dot/abay"
	"github.com/dagimg-dot/abay/internal/plans"
	"github.com/dagimg-dot/abay/internal/supervisor"
)

// snapshot is one queue_stats row.
type snapshot struct {
	queued, active, total               int
	created, completed, failed, seconds *int
	deltaOn                             *time.Time
	waitBins, runBins                   []*int32
	readyOldest                         *int
	capturedOn                          time.Time
	partition                           string
}

// snapshots returns the queue's queue_stats rows, oldest first, with the partition each is in.
func (e *env) snapshots(queue string) []snapshot {
	e.t.Helper()
	rows, err := e.pool.Query(bg, `
    SELECT s.queued_count, s.active_count, s.total_count, s.created_delta, s.completed_delta,
      s.failed_delta, s.delta_seconds, s.delta_on, s.wait_bins, s.run_bins, s.ready_oldest_seconds,
      s.captured_on, c.relname
    FROM `+e.schema+`.queue_stats s JOIN pg_class c ON c.oid = s.tableoid
    WHERE s.name = $1 ORDER BY s.captured_on, s.delta_on NULLS FIRST`, queue)
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()
	var out []snapshot
	for rows.Next() {
		var r snapshot
		if err := rows.Scan(&r.queued, &r.active, &r.total, &r.created, &r.completed, &r.failed,
			&r.seconds, &r.deltaOn, &r.waitBins, &r.runBins, &r.readyOldest, &r.capturedOn, &r.partition); err != nil {
			e.t.Fatal(err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		e.t.Fatal(err)
	}
	return out
}

// freezeClock pins the schema's job_now() to at.
func (e *env) freezeClock(at time.Time) {
	e.t.Helper()
	e.exec(`CREATE OR REPLACE FUNCTION ` + e.schema + `.job_now() RETURNS timestamp with time zone AS $$ SELECT '` +
		at.UTC().Format(time.RFC3339Nano) + `'::timestamptz $$ LANGUAGE sql STABLE`)
}

// shiftClock makes the schema's job_now() read the real time plus d.
func (e *env) shiftClock(d time.Duration) {
	e.t.Helper()
	e.exec(`CREATE OR REPLACE FUNCTION ` + e.schema + `.job_now() RETURNS timestamp with time zone AS $$ SELECT pg_catalog.now() + interval '` +
		strconv.FormatFloat(d.Seconds(), 'f', -1, 64) + ` seconds' $$ LANGUAGE sql STABLE`)
}

// partitions returns the names of queue_stats's partitions, sorted.
func (e *env) partitions() []string {
	e.t.Helper()
	rows, err := e.pool.Query(bg, `
    SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
    WHERE i.inhparent = to_regclass($1) ORDER BY 1`, e.schema+".queue_stats")
	if err != nil {
		e.t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			e.t.Fatal(err)
		}
		out = append(out, name)
	}
	return out
}

func deref(p *int) int {
	if p == nil {
		return -1
	}
	return *p
}

// slotCounts returns a histogram's non-empty slots.
func slotCounts(b []*int32) map[int]int {
	out := map[int]int{}
	for i, v := range b {
		if v != nil {
			out[i] = int(*v)
		}
	}
	return out
}

// A pass with PersistQueueStats records one snapshot per queue it counted, copied from the row it
// wrote, and a pass within the monitor interval records none (boss.ts:476-485, insertQueueStats,
// plans.ts:2296-2310).
func TestHistoryOncePerCount(t *testing.T) {
	t.Parallel()
	sharedOrPartitioned(t, func(t *testing.T, partition bool) {
		e := newEnv(t)
		e.queue("a", abay.QueueOptions{Partition: partition})
		e.queue("b", abay.QueueOptions{Partition: partition})
		e.insert("a", 3)
		e.active("b", abay.SendOptions{})
		s, log := e.sup(supervisor.Config{PersistQueueStats: true})

		supervise(t, s)
		supervise(t, s)
		if errs := log.errors(); len(errs) != 0 {
			t.Fatalf("OnError got %v", errs)
		}
		for _, q := range []struct {
			name           string
			queued, active int
		}{{"a", 3, 0}, {"b", 0, 1}} {
			got := e.snapshots(q.name)
			if len(got) != 1 {
				t.Fatalf("%s: %d snapshots after two passes within the interval, want 1", q.name, len(got))
			}
			if got[0].queued != q.queued || got[0].active != q.active || got[0].total != q.queued+q.active {
				t.Fatalf("%s: snapshot %+v, want queued %d, active %d", q.name, got[0], q.queued, q.active)
			}
			g := e.gauges(q.name)
			if g.queued != got[0].queued || g.total != got[0].total {
				t.Fatalf("%s: snapshot %+v differs from the row %+v", q.name, got[0], g)
			}
			// The first counted pass opens the window: zero deltas over no seconds.
			if deref(got[0].created) != 0 || got[0].seconds != nil || got[0].deltaOn == nil || len(got[0].waitBins) != plans.LatencySlots {
				t.Fatalf("%s: first snapshot %+v, want zero deltas, nil seconds, a window end and %d slots", q.name, got[0], plans.LatencySlots)
			}
		}

		e.dueMonitor("a", "b")
		e.insert("a", 2)
		supervise(t, s)
		if got := e.snapshots("a"); len(got) != 2 || got[1].queued != 5 {
			t.Fatalf("a after a due pass: %+v, want a second snapshot with 5 queued", got)
		}
		if got := e.snapshots("b"); len(got) != 2 {
			t.Fatalf("b after a due pass: %d snapshots, want 2", len(got))
		}
	})
}

// With PersistQueueStats off, the pass writes no snapshot, no throughput column and no partition,
// and drops none.
func TestHistoryOff(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("q", abay.QueueOptions{})
	e.completed("q", 2)
	before := e.partitions()
	e.freezeClock(time.Date(2031, 2, 3, 12, 0, 0, 0, time.UTC))
	s, log := e.sup(supervisor.Config{})
	supervise(t, s)
	e.dueMonitor("q")
	supervise(t, s)
	if errs := log.errors(); len(errs) != 0 {
		t.Fatalf("OnError got %v", errs)
	}
	if n := e.int(`SELECT count(*) FROM ` + e.schema + `.queue_stats`); n != 0 {
		t.Fatalf("%d snapshots, want none", n)
	}
	if n := e.int(`SELECT count(*) FROM ` + e.schema + `.queue WHERE delta_on IS NOT NULL OR wait_bins IS NOT NULL OR created_delta <> 0`); n != 0 {
		t.Fatal("the count wrote throughput columns")
	}
	if got := e.partitions(); !slices.Equal(got, before) {
		t.Fatalf("partitions %v, want %v as installed", got, before)
	}
}

// The pass creates today's and tomorrow's partitions by job_now()'s UTC date before it inserts, so a
// pass after midnight writes into the new day's partition and makes the next one
// (ensureQueueStatsPartitions, plans.ts:2196-2224, boss.ts:370-377).
func TestHistoryPartitionsAcrossMidnight(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("q", abay.QueueOptions{})
	s, log := e.sup(supervisor.Config{PersistQueueStats: true})

	e.freezeClock(time.Date(2030, 3, 14, 23, 59, 50, 0, time.UTC))
	supervise(t, s)
	parts := e.partitions()
	if !slices.Contains(parts, "queue_stats_20300314") || !slices.Contains(parts, "queue_stats_20300315") || slices.Contains(parts, "queue_stats_20300316") {
		t.Fatalf("partitions before midnight %v, want 20300314 and 20300315 only for 2030", parts)
	}

	e.freezeClock(time.Date(2030, 3, 15, 0, 0, 10, 0, time.UTC))
	e.dueMonitor("q")
	supervise(t, s)
	if errs := log.errors(); len(errs) != 0 {
		t.Fatalf("OnError got %v", errs)
	}
	if parts := e.partitions(); !slices.Contains(parts, "queue_stats_20300316") {
		t.Fatalf("partitions after midnight %v, want 20300316 too", parts)
	}
	got := e.snapshots("q")
	if len(got) != 2 || got[0].partition != "queue_stats_20300314" || got[1].partition != "queue_stats_20300315" {
		t.Fatalf("snapshots %+v, want one in each day's partition", got)
	}
}

// The pass's tail drops the partitions whose UTC day is more than QueueStatRetentionDays before
// today, with their snapshots, and keeps the rest and any partition not named by day
// (dropOldQueueStatsPartitions, plans.ts:2226-2254, boss.ts:325-338).
func TestHistoryRetention(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("q", abay.QueueOptions{})
	keep, _ := e.sup(supervisor.Config{PersistQueueStats: true, QueueStatRetentionDays: supervisor.MaxQueueStatRetentionDays})
	today := time.Date(2030, 5, 20, 12, 0, 0, 0, time.UTC)
	for i := 6; i >= 0; i-- {
		e.freezeClock(today.AddDate(0, 0, -i))
		e.dueMonitor("q")
		supervise(t, keep)
	}
	if got := e.snapshots("q"); len(got) != 7 {
		t.Fatalf("%d snapshots over seven days, want 7", len(got))
	}
	e.exec(`CREATE TABLE ` + e.schema + `.queue_stats_archive PARTITION OF ` + e.schema + `.queue_stats FOR VALUES FROM ('2001-01-01 00:00:00+00') TO ('2001-01-02 00:00:00+00')`)

	s, log := e.sup(supervisor.Config{PersistQueueStats: true, QueueStatRetentionDays: 3})
	supervise(t, s) // the monitor claim is not due: only the tail runs
	if errs := log.errors(); len(errs) != 0 {
		t.Fatalf("OnError got %v", errs)
	}
	parts := e.partitions()
	for _, day := range []string{"20300514", "20300515", "20300516"} {
		if slices.Contains(parts, "queue_stats_"+day) {
			t.Fatalf("partition %s kept past three days: %v", day, parts)
		}
	}
	for _, name := range []string{"queue_stats_20300517", "queue_stats_20300520", "queue_stats_20300521", "queue_stats_archive"} {
		if !slices.Contains(parts, name) {
			t.Fatalf("partition %s dropped: %v", name, parts)
		}
	}
	got := e.snapshots("q")
	if len(got) != 4 || got[0].partition != "queue_stats_20300517" {
		t.Fatalf("snapshots after retention %+v, want the four of 17 to 20 May", got)
	}
}

// The throughput counters of a known workload: the jobs created, completed and failed in the window
// since the previous count, the seconds it covers, the wait and run histograms of the finished jobs
// and the age of the oldest ready job, on the queue row and in its snapshot (getQueueStats and
// throughputAssignments, plans.ts:4598-4615, 4873-5018). A pass with nothing new records zeros and
// an empty histogram.
func TestHistoryThroughput(t *testing.T) {
	t.Parallel()
	sharedOrPartitioned(t, func(t *testing.T, partition bool) {
		e := newEnv(t)
		e.queue("q", abay.QueueOptions{Partition: partition, RetryLimit: abay.Ptr(0)})
		s, log := e.sup(supervisor.Config{PersistQueueStats: true})
		supervise(t, s) // opens the window

		e.insert("q", 5)
		fetched := e.fetch("q", 4)
		if res, err := e.c.CompleteByID(bg, "q", fetched[:3], nil, abay.CompleteOptions{}); err != nil || res.Affected != 3 {
			t.Fatalf("complete = %+v, %v", res, err)
		}
		if res, err := e.c.FailByID(bg, "q", fetched[3:], nil, abay.SettleOptions{}); err != nil || res.Affected != 1 {
			t.Fatalf("fail = %+v, %v", res, err)
		}
		// Known times: completed jobs waited 1 s (slot 14) and ran 0.5 s (slot 12); the failed one
		// waited 4 s (slot 18) and ran 5 ms (slot 0).
		e.exec(`UPDATE `+e.schema+`.job SET started_on = created_on + interval '1 second',
      completed_on = created_on + interval '1.5 seconds' WHERE id = ANY($1::uuid[])`, fetched[:3])
		e.exec(`UPDATE `+e.schema+`.job SET started_on = created_on + interval '4 seconds',
      completed_on = created_on + interval '4.005 seconds' WHERE id = ANY($1::uuid[])`, fetched[3:])

		e.shiftClock(2 * time.Minute)
		e.dueMonitor("q")
		supervise(t, s)
		if errs := log.errors(); len(errs) != 0 {
			t.Fatalf("OnError got %v", errs)
		}
		got := e.snapshots("q")
		if len(got) != 2 {
			t.Fatalf("%d snapshots, want 2", len(got))
		}
		w := got[1]
		if deref(w.created) != 5 || deref(w.completed) != 3 || deref(w.failed) != 1 {
			t.Fatalf("deltas created %d, completed %d, failed %d; want 5, 3, 1", deref(w.created), deref(w.completed), deref(w.failed))
		}
		if sec := deref(w.seconds); sec < 120 || sec > 125 {
			t.Fatalf("delta_seconds %d, want about 120", sec)
		}
		if d := w.capturedOn.Sub(*w.deltaOn); d < 9*time.Second || d > 11*time.Second {
			t.Fatalf("delta_on %s is %s behind captured_on, want 10s", w.deltaOn, d)
		}
		if wait := slotCounts(w.waitBins); len(wait) != 2 || wait[14] != 3 || wait[18] != 1 {
			t.Fatalf("wait bins %v, want slot 14: 3, slot 18: 1", wait)
		}
		if run := slotCounts(w.runBins); len(run) != 2 || run[12] != 3 || run[0] != 1 {
			t.Fatalf("run bins %v, want slot 12: 3, slot 0: 1", run)
		}
		if old := deref(w.readyOldest); old < 120 || old > 125 {
			t.Fatalf("ready_oldest_seconds %d, want about 120", old)
		}

		q, err := e.c.GetQueue(bg, "q")
		if err != nil {
			t.Fatal(err)
		}
		if q.CreatedDelta != 5 || q.CompletedDelta != 3 || q.FailedDelta != 1 || q.DeltaSeconds == nil || *q.DeltaSeconds != deref(w.seconds) ||
			q.DeltaOn == nil || !q.DeltaOn.Equal(*w.deltaOn) || q.ReadyOldestSeconds == nil || len(q.WaitBins) != plans.LatencySlots ||
			q.WaitBins[14] != 3 || q.RunBins[12] != 3 {
			t.Fatalf("GetQueue throughput %+v, want the snapshot's", q)
		}

		e.shiftClock(4 * time.Minute)
		e.dueMonitor("q")
		supervise(t, s)
		got = e.snapshots("q")
		if len(got) != 3 {
			t.Fatalf("%d snapshots, want 3", len(got))
		}
		idle := got[2]
		if deref(idle.created) != 0 || deref(idle.completed) != 0 || deref(idle.failed) != 0 || len(slotCounts(idle.waitBins)) != 0 || len(idle.waitBins) != plans.LatencySlots {
			t.Fatalf("idle pass %+v, want zero deltas and an empty histogram of %d slots", idle, plans.LatencySlots)
		}
		if sec := deref(idle.seconds); sec < 120 || sec > 125 {
			t.Fatalf("idle delta_seconds %d, want about 120", sec)
		}
	})
}

// A job that commits after the pass that counted its window is added to that window's snapshot by
// a later pass: the count flags the queue, and the true-up raises the snapshot that fell short and
// leaves the others (trueUpQueueStats, plans.ts:4720-4793, boss.ts:487-497).
func TestHistoryTrueUp(t *testing.T) {
	t.Parallel()
	sharedOrPartitioned(t, func(t *testing.T, partition bool) {
		e := newEnv(t)
		e.queue("q", abay.QueueOptions{Partition: partition})
		s, log := e.sup(supervisor.Config{PersistQueueStats: true})
		var mu sync.Mutex
		trueUps := 0
		supervisor.SetBeforeStatement(s, func(_ context.Context, op, _ string, _ []string) error {
			if op == supervisor.OpTrueUpStats {
				mu.Lock()
				trueUps++
				mu.Unlock()
			}
			return nil
		})
		trued := func() int {
			mu.Lock()
			defer mu.Unlock()
			return trueUps
		}

		supervise(t, s)
		e.insert("q", 2)
		e.shiftClock(time.Minute)
		e.dueMonitor("q")
		supervise(t, s)
		if trued() != 0 {
			t.Fatal("a pass with nothing late ran the true-up")
		}
		got := e.snapshots("q")
		if len(got) != 2 || deref(got[1].created) != 2 {
			t.Fatalf("snapshots %+v, want the second with 2 created", got)
		}

		// A job stamped inside the second window that became visible only now.
		late := e.send("q", abay.SendOptions{})
		e.exec(`UPDATE `+e.schema+`.job SET created_on = $2::timestamptz - interval '1 second' WHERE id = $1`, late, *got[1].deltaOn)
		e.shiftClock(2 * time.Minute)
		e.dueMonitor("q")
		supervise(t, s)
		if errs := log.errors(); len(errs) != 0 {
			t.Fatalf("OnError got %v", errs)
		}
		if trued() != 1 {
			t.Fatalf("true-up ran %d times, want once", trued())
		}
		got = e.snapshots("q")
		if len(got) != 3 || deref(got[0].created) != 0 || deref(got[1].created) != 3 || deref(got[2].created) != 0 {
			t.Fatalf("created deltas %d, %d, %d; want 0, 3, 0", deref(got[0].created), deref(got[1].created), deref(got[2].created))
		}

		// Settled now: the next pass flags nothing.
		e.shiftClock(3 * time.Minute)
		e.dueMonitor("q")
		supervise(t, s)
		if trued() != 1 {
			t.Fatalf("true-up ran %d times after the snapshots were settled, want once", trued())
		}
	})
}

// A failed insert is reported, and the backlog warning of the count still goes out. The true-up is
// skipped with it.
func TestHistoryInsertFailure(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("q", abay.QueueOptions{WarningQueueSize: 1})
	e.insert("q", 2)
	s, log := e.sup(supervisor.Config{PersistQueueStats: true})
	boom := errors.New("boom")
	supervisor.SetBeforeStatement(s, func(_ context.Context, op, _ string, _ []string) error {
		if op == supervisor.OpInsertStats {
			return boom
		}
		return nil
	})
	err := s.Supervise(bg)
	var se *supervisor.Error
	if !errors.As(err, &se) || se.Op != supervisor.OpInsertStats || !errors.Is(err, boom) || !slices.Equal(se.Queues, []string{"q"}) {
		t.Fatalf("Supervise = %v, want the insert's failure for q", err)
	}
	if n := len(log.warningsOf(supervisor.WarningQueueBacklog)); n != 1 {
		t.Fatalf("%d backlog warnings, want 1", n)
	}
	if n := e.int(`SELECT count(*) FROM ` + e.schema + `.queue_stats`); n != 0 {
		t.Fatalf("%d snapshots, want none", n)
	}
}

// Two instances supervising the same queues at once record exactly one snapshot per count either
// of them wrote, never one for a count that lost the stats lock or a queue the other claimed.
func TestHistoryTwoInstances(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	names := []string{"a", "b", "c"}
	for _, n := range names {
		e.queue(n, abay.QueueOptions{})
		e.insert(n, 1)
	}
	var mu sync.Mutex
	writes := map[string]int{}
	record := func(written []string) {
		mu.Lock()
		defer mu.Unlock()
		for _, n := range written {
			writes[n]++
		}
	}
	var sups []*supervisor.Supervisor
	var logs []*errorLog
	for range 2 {
		s, log := e.sup(supervisor.Config{PersistQueueStats: true})
		supervisor.SetAfterCacheStats(s, record)
		sups, logs = append(sups, s), append(logs, log)
	}
	const rounds = 8
	for range rounds {
		e.dueMonitor(names...)
		var wg sync.WaitGroup
		errs := make([]error, len(sups))
		for i, s := range sups {
			wg.Add(1)
			go func() {
				defer wg.Done()
				errs[i] = s.Supervise(bg)
			}()
		}
		wg.Wait()
		for _, err := range errs {
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, l := range logs {
		if errs := l.errors(); len(errs) != 0 {
			t.Fatalf("OnError got %v", errs)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	for _, n := range names {
		rows := len(e.snapshots(n))
		if rows != writes[n] || rows == 0 || rows > rounds {
			t.Fatalf("%s: %d snapshots for %d counts over %d rounds", n, rows, writes[n], rounds)
		}
	}
}

// QueueStatRetentionDays is 1 to 365, and 0 selects 7 (attorney.ts:872-879).
func TestHistoryConfig(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	for _, days := range []int{-1, 366} {
		if _, err := supervisor.New(supervisor.Config{Pool: e.pool, Schema: e.schema, QueueStatRetentionDays: days}); err == nil {
			t.Fatalf("QueueStatRetentionDays %d accepted", days)
		}
	}
	for _, days := range []int{0, 1, 365} {
		if _, err := supervisor.New(supervisor.Config{Pool: e.pool, Schema: e.schema, QueueStatRetentionDays: days}); err != nil {
			t.Fatalf("QueueStatRetentionDays %d: %v", days, err)
		}
	}
}
