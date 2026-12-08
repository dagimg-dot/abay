package crash

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dagimg-dot/abay"
)

// Patterns of abay's statements in pg_stat_activity.query.
const (
	fetchPattern    = "%retry_count = CASE WHEN started_on IS NOT NULL%"
	completePattern = "%SET completed_on =%state = 'completed',%output = $3%"
	failPattern     = "%id = ANY($2::uuid[]) AND state < 'completed'%"
	expirePattern   = `%"expiryPicked"%`
	resolvePattern  = "%locked_parents AS%"
	cronPattern     = `%"priorCronOn"%`
	leaderPattern   = `%"remainingMs"%`
	// eitherClient matches the application_name of a and of c.
	eitherClient = "crash-_"
)

// TestBackendCrash kills one backend with SIGKILL at chosen points of abay's statements while the
// world's load runs. The postmaster then ends every connection and runs crash recovery, which here
// takes milliseconds: every client loses every connection at once, mid-statement. After each crash
// the test waits until every part of both full clients works again, and at the end until every job
// is finished, and checks each queue's end state.
func TestBackendCrash(t *testing.T) {
	requireCrash(t)
	for _, tc := range []struct {
		name, image string
		port        int
	}{{"pg18", image18, 5520}, {"pg13", image13, 5525}} {
		t.Run(tc.name, func(t *testing.T) { backendCrash(t, tc.name, tc.image, tc.port) })
	}
}

func backendCrash(t *testing.T, name, image string, port int) {
	start := time.Now()
	p := startPG(t, pgOptions{name: "kill_" + name, image: image, port: port})
	e := newEnv(t, p)
	w := newWorld(e)
	t.Logf("%s: server and clients started in %s", image, time.Since(start).Round(time.Millisecond))
	w.recovered("start", time.Now(), 0)

	s := e.schema
	var recs []recovery
	crash := func(label string, tg target, arm func()) crashed {
		t.Helper()
		c, err := p.crash(label, tg, arm)
		if err != nil {
			t.Fatalf("%s: %v", label, err)
		}
		short := c.query
		if i := strings.IndexByte(strings.TrimSpace(short), '\n'); i > 0 {
			short = strings.TrimSpace(short)[:i]
		}
		t.Logf("%s: killed pid %d running %q; server back after %s", label, c.pid, strings.TrimSpace(short), c.down().Round(time.Millisecond))
		return c
	}
	after := func(c crashed) {
		t.Helper()
		recs = append(recs, w.recovered(c.label, c.back, c.down()))
	}

	// In the middle of statements: the statement waits for a lock the killer holds on a victim
	// queue's own table. a's worker there fetches every 200ms; its handler holds the job until the
	// lock is in place, and then completes or fails it.
	victimOK, victimBad := w.table("victim.ok"), w.table("victim.bad")
	after(crash("fetch", target{app: app("a"), pattern: fetchPattern, wait: "Lock", lock: victimOK}, nil))
	release := w.holdVictim("victim.ok")
	after(crash("complete batch", target{app: app("a"), pattern: completePattern, wait: "Lock", lock: victimOK}, release))
	release = w.holdVictim("victim.bad")
	after(crash("fail batch", target{app: app("a"), pattern: failPattern, wait: "Lock", lock: victimBad}, release))
	after(crash("supervise pass (expiry)", target{app: eitherClient, pattern: expirePattern, wait: "Lock", lock: victimOK}, nil))
	flowRelease(t, w, crash, after)
	after(crash("schedule claim", target{app: eitherClient, pattern: cronPattern, wait: "Lock", lock: s + ".version"}, nil))
	after(crash("leader renewal", target{app: eitherClient, pattern: leaderPattern, wait: "Lock", lock: s + ".leader"}, nil))

	// Committed but unacknowledged: b's commit is durable and the crash takes its answer.
	trappedFetch(t, w, crash, after)
	trappedComplete(t, w, crash, after)

	// A send in a caller's transaction: killed while the transaction is open, and while its commit
	// is durable but unacknowledged.
	callerTxOpen(t, w, crash, after)
	callerTxCommit(t, w, crash, after)

	// Whatever a client happens to be running.
	for _, label := range []string{"any statement 1", "any statement 2"} {
		after(crash(label, target{app: eitherClient, pattern: "%", active: true}, nil))
	}

	t.Logf("recovery after each crash, from the server accepting connections again:")
	for _, r := range recs {
		t.Logf("  %s", r)
	}
	w.drain()
	e.reportEvents()
	e.finish()
	t.Logf("%s: wall time %s", image, time.Since(start).Round(time.Millisecond))
}

type crashFunc func(label string, tg target, arm func()) crashed

// sendSQL sends n jobs to queue through abay.send on the test's pool, so no client wakes for them
// locally, and returns their ids.
func (e *env) sendSQL(queue string, n int) []string {
	e.t.Helper()
	var ids []string
	for range n {
		var id string
		err := e.retry(func(ctx context.Context) error {
			return e.pool.QueryRow(ctx, `SELECT `+e.schema+`.send($1)::text`, queue).Scan(&id)
		})
		if err != nil {
			e.t.Fatalf("send %s: %v", queue, err)
		}
		ids = append(ids, id)
	}
	return ids
}

// jobStates reads the state and retry count of jobs of queue by id.
func (e *env) jobStates(queue string, ids []string) map[string]string {
	e.t.Helper()
	var out map[string]string
	err := e.retry(func(ctx context.Context) error {
		out = map[string]string{}
		rows, err := e.pool.Query(ctx, `SELECT id::text, state::text FROM `+e.schema+`.job WHERE name = $1 AND id = ANY($2::uuid[])`, queue, ids)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var id, s string
			if err := rows.Scan(&id, &s); err != nil {
				return err
			}
			out[id] = s
		}
		return rows.Err()
	})
	if err != nil {
		e.t.Fatal(err)
	}
	return out
}

// flowRelease kills the resolver's statement while it passes a completed parent on: the killer
// holds the child's row FOR UPDATE, so the statement waits on it after it locked the parent. The
// parent starts a second later, so the lock is in place before it completes. After the crash the
// child must still be released (by the pass every listener asks for when it subscribes again, or
// the interval pass) and handled.
func flowRelease(t *testing.T, w *world, crash crashFunc, after func(crashed)) {
	ctx, cancel := context.WithTimeout(context.Background(), eventually)
	defer cancel()
	ids, err := w.c.Flow(ctx, []abay.FlowJob{
		{Key: "parent", Queue: "flow.parent", StartAfter: time.Second},
		{Key: "child", Queue: "flow.child", DependsOn: []string{"parent"}},
	}, abay.FlowOptions{})
	if err != nil {
		t.Fatalf("Flow: %v", err)
	}
	c := crash("flow release", target{app: eitherClient, pattern: resolvePattern, wait: "Lock",
		lockSQL:  `SELECT 1 FROM ` + w.schema + `.job WHERE name = 'flow.child' AND id = $1 FOR UPDATE`,
		lockArgs: []any{ids["child"]}}, nil)
	after(c)
	w.waitFor("the child of the flow whose release was killed is handled", eventually, func() bool {
		return len(w.runs.of(ids["child"])) > 0
	})
	t.Logf("flow release: the child ran %s after the server came back", w.runs.of(ids["child"])[0].start.Sub(c.back).Round(time.Millisecond))
}

// trappedFetch: b's fetch commits its claim, and the crash takes the answer, so b never sees the
// jobs it claimed. They are active with nobody holding them: the supervisor must fail them once
// they expire, and a later fetch gets them as their second attempt.
func trappedFetch(t *testing.T, w *world, crash crashFunc, after func(crashed)) {
	ids := w.sendSQL("trapped", 5)
	var fetchErr error
	done := make(chan struct{})
	c := crash("fetch, commit unacknowledged", target{app: app("b"), pattern: fetchPattern, wait: "SyncRep", trap: true}, func() {
		go func() {
			defer close(done)
			ctx, cancel := context.WithTimeout(context.Background(), eventually)
			defer cancel()
			_, fetchErr = w.b.Fetch(ctx, "trapped", abay.FetchOptions{BatchSize: len(ids)})
		}()
	})
	<-done
	if fetchErr == nil {
		t.Fatalf("b's Fetch returned no error although the server crashed under its commit")
	}
	if st := w.jobStates("trapped", ids); len(st) != len(ids) || slices.ContainsFunc(slices.Collect(maps.Values(st)), func(s string) bool { return s != string(abay.JobActive) && s != string(abay.JobRetry) }) {
		t.Fatalf("after the crash the jobs b's fetch claimed should be active (or already failed back to retry): %v", st)
	}
	after(c)
	// Take them over on a: they come back once expired, as their second attempt.
	var got []*abay.Job
	took := w.waitFor("the claimed jobs expire and are fetched again", expireIn+2*monitorEvery+eventually, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		jobs, err := w.a.Fetch(ctx, "trapped", abay.FetchOptions{BatchSize: len(ids)})
		if err == nil {
			got = append(got, jobs...)
		}
		return len(got) >= len(ids)
	})
	for _, j := range got {
		if !slices.Contains(ids, j.ID) || j.RetryCount != 1 {
			t.Errorf("fetched again %s at attempt %d, want one of the claimed jobs at attempt 1", j.ID, j.RetryCount)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), eventually)
	defer cancel()
	if _, err := w.a.Complete(ctx, "trapped", got, nil, abay.CompleteOptions{}); err != nil {
		t.Fatalf("Complete the taken over jobs: %v", err)
	}
	t.Logf("fetch, commit unacknowledged: the %d claimed jobs were fetched again %s after the server came back (expiry %s)",
		len(ids), took.Round(time.Millisecond), expireIn)
}

// trappedComplete: b's complete commits and the crash takes the answer. The jobs must stay
// completed: a second Complete settles nothing, and no expiry brings them back.
func trappedComplete(t *testing.T, w *world, crash crashFunc, after func(crashed)) {
	ids := w.sendSQL("trapped", 3)
	ctx, cancel := context.WithTimeout(context.Background(), eventually)
	defer cancel()
	jobs, err := w.b.Fetch(ctx, "trapped", abay.FetchOptions{BatchSize: len(ids)})
	if err != nil || len(jobs) != len(ids) {
		t.Fatalf("b fetches %d trapped jobs: got %d, %v", len(ids), len(jobs), err)
	}
	var completeErr error
	done := make(chan struct{})
	c := crash("complete, commit unacknowledged", target{app: app("b"), pattern: completePattern, wait: "SyncRep", trap: true}, func() {
		go func() {
			defer close(done)
			ctx, cancel := context.WithTimeout(context.Background(), eventually)
			defer cancel()
			_, completeErr = w.b.Complete(ctx, "trapped", jobs, nil, abay.CompleteOptions{})
		}()
	})
	<-done
	if completeErr == nil {
		t.Fatalf("b's Complete returned no error although the server crashed under its commit")
	}
	after(c)
	check := func(when string) {
		t.Helper()
		for id, s := range w.jobStates("trapped", ids) {
			if s != string(abay.JobCompleted) {
				t.Errorf("%s: job %s is %s, want completed: its complete committed before the crash", when, id, s)
			}
		}
	}
	check("after the crash")
	_, err = w.b.Complete(ctx, "trapped", jobs, nil, abay.CompleteOptions{})
	if !errors.Is(err, abay.ErrNotSettled) {
		t.Errorf("a second Complete of jobs whose first commit landed: %v, want ErrNotSettled", err)
	}
	// Past the expiry and two monitor passes the jobs are still completed.
	time.Sleep(expireIn + 2*monitorEvery)
	check("past the expiry")
}

// callerTxOpen kills the backend of a caller's transaction that sent a job and wrote an order but
// has not committed: neither may exist afterwards.
func callerTxOpen(t *testing.T, w *world, crash crashFunc, after func(crashed)) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*eventually)
	defer cancel()
	tx, err := w.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	id, err := w.c.Send(ctx, "ok", map[string]string{"lane": "tx"}, abay.SendOptions{DB: tx})
	if err != nil || id == "" {
		t.Fatalf("Send in a transaction: %q, %v", id, err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO app.orders (job_id) VALUES ($1)`, id); err != nil {
		t.Fatal(err)
	}
	var pid int
	if err := tx.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
		t.Fatal(err)
	}
	c := crash("caller transaction, open", target{pid: pid}, nil)
	if err := tx.Commit(ctx); err == nil {
		t.Fatalf("Commit of a transaction whose backend was killed returned no error")
	}
	w.recordTx(id, outcomeRolledBack)
	after(c)
}

// callerTxCommit traps the commit of a caller's transaction that sent a job and wrote an order:
// the commit is durable, the answer lost, and both must exist afterwards.
func callerTxCommit(t *testing.T, w *world, crash crashFunc, after func(crashed)) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*eventually)
	defer cancel()
	conn, err := pgx.Connect(ctx, w.p.url("application_name=crash-tx", "connect_timeout=5"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	id, err := w.c.Send(ctx, "ok", map[string]string{"lane": "tx"}, abay.SendOptions{DB: tx})
	if err != nil || id == "" {
		t.Fatalf("Send in a transaction: %q, %v", id, err)
	}
	if _, err := tx.Exec(ctx, `INSERT INTO app.orders (job_id) VALUES ($1)`, id); err != nil {
		t.Fatal(err)
	}
	var commitErr error
	done := make(chan struct{})
	c := crash("caller transaction, commit unacknowledged", target{app: "crash-tx", pattern: "%", wait: "SyncRep", trap: true}, func() {
		go func() {
			defer close(done)
			commitErr = tx.Commit(ctx)
		}()
	})
	<-done
	if commitErr == nil {
		t.Fatalf("Commit returned no error although the server crashed under it")
	}
	w.recordTx(id, outcomeUnknown)
	after(c)
	if job, order := w.mustInt(`SELECT count(*)::int FROM `+w.schema+`.job WHERE name = 'ok' AND id = $1`, id),
		w.mustInt(`SELECT count(*)::int FROM app.orders WHERE job_id = $1`, id); job != 1 || order != 1 {
		t.Errorf("a durable commit whose answer was lost: job %d, order %d, want both", job, order)
	}
}
