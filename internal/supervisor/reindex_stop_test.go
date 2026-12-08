package supervisor_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dagimg-dot/abay"
	"github.com/dagimg-dot/abay/internal/supervisor"
)

// stopBound is how long Stop may take to return while a rebuild is in flight.
const stopBound = 5 * time.Second

// Stop in the middle of a REINDEX INDEX CONCURRENTLY returns at once and cancels the rebuild on the
// server too. The rebuild leaves its invalid _ccnew stub. While a rebuild is still running, another
// instance's leftover sweep skips its table and drops a dead stub elsewhere. The next pass drops the
// stub and rebuilds.
//
// A transaction holding ROW EXCLUSIVE on job_common stalls the rebuild in a known place: REINDEX
// CONCURRENTLY commits the stub, then waits for every transaction that could write the table.
func TestStopDuringReindex(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("common", abay.QueueOptions{})
	e.queue("churn", abay.QueueOptions{Partition: true})
	churn := e.table("churn")
	if e.table("common") != "job_common" {
		t.Fatal("queue common is not in job_common")
	}
	e.fillAndDrain("churn", bloatRows)
	dead := churn + "_ccnew" // 63 bytes, as PostgreSQL would truncate it
	e.stub(churn, dead)

	a, logA := e.sup(supervisor.Config{Reindex: lowMinPages})
	opsA := countOps(a)
	force := supervisor.PassOptions{ReindexOptions: &supervisor.ReindexOptions{Force: true}}

	conn, err := e.pool.Acquire(bg)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	blocker, err := conn.Begin(bg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = blocker.Rollback(bg) }()
	if _, err := blocker.Exec(bg, `LOCK TABLE `+e.schema+`.job_common IN ROW EXCLUSIVE MODE`); err != nil {
		t.Fatal(err)
	}

	// A forces a rebuild of job_common's indexes, which is not bloated, and stalls on the first.
	passA := make(chan error, 1)
	go func() { passA <- a.SuperviseWith(bg, force, "common") }()
	pid := e.stalledReindex()
	stub := e.liveStub()

	// B's pass is unscoped, so its sweep covers job_common. It must leave the stub of the build in
	// progress, drop the dead one on churn's table, and rebuild churn's bloated indexes.
	b, logB := e.sup(supervisor.Config{Reindex: lowMinPages})
	opsB := countOps(b)
	ctx, cancel := context.WithTimeout(bg, 30*time.Second)
	defer cancel()
	if err := b.Supervise(ctx); err != nil {
		t.Fatalf("B's pass: %v", err)
	}
	if opsB.get(supervisor.OpDropLeftover) != 1 || e.indexBytes(dead) != -1 {
		t.Fatalf("B's sweep ran %d drops and left %s: %d bytes, want one drop and it gone",
			opsB.get(supervisor.OpDropLeftover), dead, e.indexBytes(dead))
	}
	if e.indexBytes(stub) == -1 {
		t.Fatalf("B's sweep dropped %s, the stub of a rebuild still running", stub)
	}
	if !e.valid(churn+"_i11") || e.indexBytes(churn+"_i11") >= 64*1024 {
		t.Fatalf("B did not rebuild %s_i11", churn)
	}
	if errs := logB.errors(); len(errs) != 0 {
		t.Fatalf("B's errors: %v", errs)
	}

	stopped := make(chan struct{})
	go func() {
		a.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(stopBound):
		t.Fatal("Stop did not return with a rebuild in flight")
	}
	select {
	case err := <-passA:
		if !errors.Is(err, supervisor.ErrStopped) {
			t.Fatalf("A's pass = %v, want ErrStopped", err)
		}
	case <-time.After(stopBound):
		t.Fatal("A's pass did not return after Stop")
	}

	// The server cancelled the statement, rather than running it on once the lock frees up.
	e.waitGone(pid)
	if e.indexBytes(stub) == -1 || e.valid(stub) {
		t.Fatalf("%s after Stop: %d bytes, valid %v; want an invalid stub", stub, e.indexBytes(stub), e.valid(stub))
	}
	if err := blocker.Rollback(bg); err != nil {
		t.Fatal(err)
	}

	// The next pass on A drops the stub before it rebuilds.
	drops := opsA.get(supervisor.OpDropLeftover)
	a.Start(bg)
	if err := a.SuperviseWith(bg, force, "common"); err != nil {
		t.Fatalf("A's next pass: %v", err)
	}
	if got := opsA.get(supervisor.OpDropLeftover) - drops; got != 1 {
		t.Fatalf("A's next pass ran %d drops, want 1", got)
	}
	if e.indexBytes(stub) != -1 {
		t.Fatalf("%s is still there after the next pass", stub)
	}
	if n := e.int(`SELECT count(*)::int FROM pg_index x JOIN pg_class i ON i.oid = x.indexrelid
		JOIN pg_namespace n ON n.oid = i.relnamespace WHERE n.nspname = $1 AND NOT x.indisvalid`, e.schema); n != 0 {
		t.Fatalf("%d invalid indexes left in the schema", n)
	}
	if !e.valid("job_common_i11") || !e.valid("job_common_pkey") {
		t.Fatal("job_common's indexes are not valid after the next pass")
	}
	if errs := logA.errors(); len(errs) != 0 {
		t.Fatalf("A's errors: %v", errs)
	}
}

// stalledReindex waits until a REINDEX CONCURRENTLY on this schema is waiting for a lock and returns
// its backend's pid.
func (e *env) stalledReindex() int {
	e.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		var pids []int
		rows, err := e.pool.Query(bg, `SELECT pid FROM pg_stat_activity
			WHERE state = 'active' AND wait_event_type = 'Lock'
			  AND query LIKE 'REINDEX INDEX CONCURRENTLY ' || $1::text || '.%'`, e.schema)
		if err != nil {
			e.t.Fatal(err)
		}
		for rows.Next() {
			var pid int
			if err := rows.Scan(&pid); err != nil {
				e.t.Fatal(err)
			}
			pids = append(pids, pid)
		}
		if err := rows.Err(); err != nil {
			e.t.Fatal(err)
		}
		if len(pids) == 1 {
			return pids[0]
		}
		if len(pids) > 1 || time.Now().After(deadline) {
			e.t.Fatalf("stalled rebuilds on the schema: %v, want one", pids)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// liveStub returns the one invalid _ccnew index on job_common.
func (e *env) liveStub() string {
	e.t.Helper()
	var name string
	if err := e.pool.QueryRow(bg, `SELECT i.relname FROM pg_index x JOIN pg_class i ON i.oid = x.indexrelid
		WHERE x.indrelid = to_regclass($1) AND NOT x.indisvalid AND i.relname ~ '_ccnew[0-9]*$'`,
		e.schema+".job_common").Scan(&name); err != nil {
		e.t.Fatalf("the stub of the stalled rebuild: %v", err)
	}
	return name
}

// waitGone waits until backend pid has ended.
func (e *env) waitGone(pid int) {
	e.t.Helper()
	deadline := time.Now().Add(stopBound)
	for e.int(`SELECT count(*)::int FROM pg_stat_activity WHERE pid = $1`, pid) != 0 {
		if time.Now().After(deadline) {
			e.t.Fatalf("backend %d still runs %s after Stop", pid,
				e.str(`SELECT coalesce(state, '') || ' ' || coalesce(wait_event, '') || ': ' || query FROM pg_stat_activity WHERE pid = $1`, pid))
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (e *env) str(sql string, args ...any) string {
	e.t.Helper()
	var s string
	if err := e.pool.QueryRow(bg, sql, args...).Scan(&s); err != nil {
		e.t.Fatalf("%s: %v", sql, err)
	}
	return s
}
