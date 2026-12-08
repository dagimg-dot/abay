package supervisor_test

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/dagimg-dot/abay"
	"github.com/dagimg-dot/abay/internal/supervisor"
	"github.com/dagimg-dot/abay/internal/testdb"
)

// Several instances whose passes cross UTC midnight together. Each pass creates today's and
// tomorrow's partitions at its start, inserts its snapshots under the queue-stats-insert lock, and
// drops the partitions past retention at its tail. Passes of four instances run at once through
// four midnights, and each midnight puts one more old partition past the default seven days of
// retention, so creates, inserts, drops and a reader of every partition overlap. No pass fails,
// every count leaves exactly one snapshot, and the partitions are exactly the ones retention keeps.
//
// job_now() reads now() plus an offset, so it is stable within a transaction, as in production,
// and real time carries it across each midnight while the passes run.
func TestHistoryInstancesAcrossMidnight(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	names := []string{"a", "b", "c", "d"}
	for i, n := range names {
		e.queue(n, abay.QueueOptions{Partition: i%2 == 1})
		e.insert(n, 1)
	}

	const crossings = 4
	first := time.Date(2030, 6, 1, 0, 0, 0, 0, time.UTC) // the first midnight crossed
	day := func(d int) time.Time { return first.AddDate(0, 0, d) }
	part := func(d int) string { return "queue_stats_" + day(d).Format("20060102") }

	// Old partitions, one snapshot each. The passes before the first midnight drop days -12 to -9;
	// each midnight k then drops day k-8, and day -4 stays.
	for d := -12; d <= -4; d++ {
		e.exec(fmt.Sprintf(`CREATE TABLE %s.%s PARTITION OF %s.queue_stats FOR VALUES FROM ('%s') TO ('%s')`,
			e.schema, part(d), e.schema, day(d).Format(time.RFC3339), day(d+1).Format(time.RFC3339)))
		e.exec(`INSERT INTO `+e.schema+`.queue_stats (name, captured_on) VALUES ('a', $1)`, day(d).Add(12*time.Hour))
	}

	var mu sync.Mutex
	round := map[string]int{}
	var dup []string
	writes := map[string]int{}
	record := func(written []string) {
		mu.Lock()
		defer mu.Unlock()
		for _, n := range written {
			writes[n]++
			if round[n]++; round[n] > 1 {
				dup = append(dup, n)
			}
		}
	}
	var sups []*supervisor.Supervisor
	var logs []*errorLog
	for range 4 {
		s, log := e.sup(supervisor.Config{Pool: testdb.Pool(t, 3), PersistQueueStats: true})
		supervisor.SetAfterCacheStats(s, record)
		sups, logs = append(sups, s), append(logs, log)
	}

	// pass runs one round: every queue due, then a pass on every instance at once.
	pass := func() {
		t.Helper()
		mu.Lock()
		clear(round)
		mu.Unlock()
		e.dueMonitor(names...)
		errs := make([]error, len(sups))
		var wg sync.WaitGroup
		for i, s := range sups {
			wg.Add(1)
			go func() {
				defer wg.Done()
				ctx, cancel := context.WithTimeout(bg, 60*time.Second)
				defer cancel()
				errs[i] = s.Supervise(ctx)
			}()
		}
		wg.Wait()
		for i, err := range errs {
			if err != nil {
				t.Fatalf("instance %d: %v", i, err)
			}
		}
	}

	// A reader with no bound on captured_on locks every partition, as an unbounded history read
	// does, while the passes create and drop them.
	readCtx, stopRead := context.WithCancel(bg)
	readDone := make(chan error, 1)
	go func() {
		for readCtx.Err() == nil {
			var n int
			err := e.pool.QueryRow(readCtx, `SELECT count(*) FROM `+e.schema+`.queue_stats WHERE name = 'a'`).Scan(&n)
			if err != nil && readCtx.Err() == nil {
				readDone <- err
				return
			}
		}
		readDone <- nil
	}()
	defer stopRead()

	// lead is how far before and after each midnight the rounds run: at least four rounds' time,
	// so rounds run wholly on both sides.
	e.setNow(day(-1).Add(12 * time.Hour))
	started := time.Now()
	pass()
	lead := max(400*time.Millisecond, 4*time.Since(started))

	for k := range crossings {
		mid := day(k)
		e.setNow(mid.Add(-lead))
		for {
			start := e.jobNow()
			pass()
			if start.After(mid) && !e.jobNow().Before(mid.Add(lead)) {
				break
			}
		}
	}
	stopRead()
	if err := <-readDone; err != nil {
		t.Fatalf("reader: %v", err)
	}

	for i, l := range logs {
		if errs := l.errors(); len(errs) != 0 {
			t.Fatalf("instance %d OnError: %v", i, errs)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(dup) != 0 {
		t.Fatalf("queues counted twice in one round: %v", dup)
	}
	for _, n := range names {
		got := e.int(`SELECT count(*)::int FROM `+e.schema+`.queue_stats WHERE name = $1 AND captured_on >= $2`, n, day(-1))
		if got != writes[n] || got == 0 {
			t.Fatalf("%s: %d snapshots for %d counts", n, got, writes[n])
		}
	}
	// Rounds ran on both sides of every midnight.
	for k := range crossings {
		for _, d := range []int{k - 1, k} {
			if n := e.int(`SELECT count(*)::int FROM `+e.schema+`.`+part(d)+` WHERE captured_on >= $1`, day(k).Add(-lead)); n == 0 {
				t.Fatalf("no snapshot in %s around midnight %d", part(d), k)
			}
		}
	}
	want := []string{part(-4)}
	for d := -1; d <= crossings; d++ {
		want = append(want, part(d))
	}
	if got := e.partitions(); !slices.Equal(got, want) {
		t.Fatalf("partitions %v, want %v", got, want)
	}
	if n := e.int(`SELECT count(*)::int FROM ` + e.schema + `.` + part(-4)); n != 1 {
		t.Fatalf("%s holds %d snapshots, want its one", part(-4), n)
	}
}

// setNow makes the schema's job_now() read the real time moved so that it reads at now.
func (e *env) setNow(at time.Time) {
	e.t.Helper()
	var dbNow time.Time
	if err := e.pool.QueryRow(bg, `SELECT now()`).Scan(&dbNow); err != nil {
		e.t.Fatal(err)
	}
	e.shiftClock(at.Sub(dbNow))
}

// jobNow reads the schema's job_now().
func (e *env) jobNow() time.Time {
	e.t.Helper()
	var at time.Time
	if err := e.pool.QueryRow(bg, `SELECT `+e.schema+`.job_now()`).Scan(&at); err != nil {
		e.t.Fatal(err)
	}
	return at
}
