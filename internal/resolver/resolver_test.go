package resolver_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dagimg-dot/abay"
	"github.com/dagimg-dot/abay/internal/claimtimer/clocktest"
	"github.com/dagimg-dot/abay/internal/resolver"
	"github.com/dagimg-dot/abay/internal/testdb"
)

var (
	bg = context.Background()
	t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
)

// env is one test's database: a pool, a throwaway schema and a started abay client that runs no
// background work of its own, flows included.
type env struct {
	t      *testing.T
	pool   *pgxpool.Pool
	schema string
	c      *abay.Client
}

func newEnv(t *testing.T) *env {
	t.Helper()
	pool := testdb.Pool(t, 8)
	s := testdb.Schema(t)
	c, err := abay.New(abay.Config{Pool: pool, Schema: s, Supervise: abay.Ptr(false), Schedule: abay.Ptr(false), ResolveFlows: abay.Ptr(false)})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Start(bg); err != nil {
		t.Fatalf("start: %v", err)
	}
	t.Cleanup(func() { _ = c.Stop(context.Background()) })
	return &env{t: t, pool: pool, schema: s, c: c}
}

// errorLog collects what OnError receives.
type errorLog struct {
	mu   sync.Mutex
	errs []error
}

func (l *errorLog) onError(err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.errs = append(l.errs, err)
}

func (l *errorLog) errors() []error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.errs)
}

// resolver returns a Resolver on the env's schema, stopped when the test ends.
func (e *env) resolver(cfg resolver.Config) (*resolver.Resolver, *errorLog) {
	e.t.Helper()
	log := &errorLog{}
	cfg.Pool, cfg.Schema = e.pool, e.schema
	if cfg.OnError == nil {
		cfg.OnError = log.onError
	}
	r, err := resolver.New(cfg)
	if err != nil {
		e.t.Fatal(err)
	}
	e.t.Cleanup(r.Stop)
	return r, log
}

func (e *env) queue(name string, opts abay.QueueOptions) {
	e.t.Helper()
	if err := e.c.CreateQueue(bg, name, opts); err != nil {
		e.t.Fatalf("create queue %s: %v", name, err)
	}
}

// flow creates jobs, each "queue/key" with "queue/key" parents, and returns their ids by key.
func (e *env) flow(jobs map[string][]string) map[string]string {
	e.t.Helper()
	var fj []abay.FlowJob
	for _, k := range slices.Sorted(func(yield func(string) bool) {
		for k := range jobs {
			if !yield(k) {
				return
			}
		}
	}) {
		queue, _, _ := strings.Cut(k, "/")
		fj = append(fj, abay.FlowJob{Key: k, Queue: queue, DependsOn: jobs[k]})
	}
	ids, err := e.c.Flow(bg, fj, abay.FlowOptions{})
	if err != nil {
		e.t.Fatalf("flow: %v", err)
	}
	return ids
}

// complete completes the job id of queue, which is not blocked, without fetching it.
func (e *env) complete(queue, id string) {
	e.t.Helper()
	if res, err := e.c.CompleteByID(bg, queue, []string{id}, nil, abay.CompleteOptions{IncludeQueued: true}); err != nil || res.Affected != 1 {
		e.t.Fatalf("complete %s = %+v, %v", id, res, err)
	}
}

func (e *env) int(sql string, args ...any) int {
	e.t.Helper()
	var n int
	if err := e.pool.QueryRow(bg, sql, args...).Scan(&n); err != nil {
		e.t.Fatalf("%s: %v", sql, err)
	}
	return n
}

func (e *env) blocked(id string) bool {
	e.t.Helper()
	return e.int(`SELECT blocked::int FROM `+e.schema+`.job WHERE id = $1`, id) == 1
}

// waitFor polls the database through cond until it holds.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// The interval claim on version.flow_on lets one instance per interval run the pass: the first
// attempt runs at Start and claims, a second resolver's attempt inside the interval is refused and
// runs no pass, an attempt while the stamp is younger than the interval by the database's clock is
// refused too, and the next attempt after the stamp has aged resolves the completed parent.
func TestIntervalClaim(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("p", abay.QueueOptions{})
	e.queue("c", abay.QueueOptions{})
	ids := e.flow(map[string][]string{"p/a": nil, "c/b": {"p/a"}})

	type counts struct{ claims, reads atomic.Int32 }
	hook := func(r *resolver.Resolver, n *counts) {
		resolver.SetBeforeStatement(r, func(_ context.Context, op string) error {
			switch op {
			case resolver.OpClaim:
				n.claims.Add(1)
			case resolver.OpReadQueues:
				n.reads.Add(1)
			}
			return nil
		})
	}
	clockA, clockB := clocktest.New(t0), clocktest.New(t0)
	a, logA := e.resolver(resolver.Config{Clock: clockA})
	b, logB := e.resolver(resolver.Config{Clock: clockB})
	var na, nb counts
	hook(a, &na)
	hook(b, &nb)

	a.Start(bg)
	// The attempt at Start anchors (a second timer) once its claim returned.
	if _, err := clockA.WaitArmed(bg, 2); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "a's pass", func() bool { return na.reads.Load() == 1 && !resolver.TimerRunning(a) })
	if e.int(`SELECT (flow_on IS NOT NULL)::int FROM `+e.schema+`.version`) != 1 {
		t.Fatal("flow_on was not stamped")
	}

	b.Start(bg)
	if _, err := clockB.WaitArmed(bg, 2); err != nil {
		t.Fatal(err)
	}
	b.Stop() // waits for the attempt in flight
	if nb.claims.Load() != 1 || nb.reads.Load() != 0 {
		t.Fatalf("b: %d claims, %d passes; want 1 refused claim and no pass", nb.claims.Load(), nb.reads.Load())
	}

	e.complete("p", ids["p/a"])
	clockA.Advance(5 * time.Second)
	waitFor(t, "a's second claim", func() bool { return na.claims.Load() == 2 })
	if _, err := clockA.WaitArmed(bg, 3); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "a's refused attempt to return", func() bool { return !resolver.TimerRunning(a) })
	if na.reads.Load() != 1 || !e.blocked(ids["c/b"]) {
		t.Fatalf("a ran a pass inside the interval: %d passes, child blocked %v", na.reads.Load(), e.blocked(ids["c/b"]))
	}

	// Once the stamp is an interval old by the database's clock, the next attempt claims it.
	if _, err := e.pool.Exec(bg, `UPDATE `+e.schema+`.version SET flow_on = flow_on - interval '10 seconds'`); err != nil {
		t.Fatal(err)
	}
	clockA.Advance(5 * time.Second)
	waitFor(t, "the child's release", func() bool { return !e.blocked(ids["c/b"]) })
	if n := e.int(`SELECT blocking::int FROM `+e.schema+`.job WHERE id = $1`, ids["p/a"]); n != 0 {
		t.Fatal("the parent kept blocking")
	}
	if errs := append(logA.errors(), logB.errors()...); len(errs) != 0 {
		t.Fatalf("OnError got %v", errs)
	}
}

// A hint runs a pass over the hinted queue without the claim, and reports the released child's
// queue. Hints that arrive while a pass runs are folded into one more pass after it. A stopped
// resolver ignores hints.
func TestHint(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("p", abay.QueueOptions{})
	e.queue("c", abay.QueueOptions{Partition: true})
	ids := e.flow(map[string][]string{
		"p/1": nil, "c/1": {"p/1"},
		"p/2": nil, "c/2": {"p/2"},
		"p/3": nil, "c/3": {"p/3"},
	})

	released := make(chan map[string]time.Duration, 10)
	var passes atomic.Int32
	gate := make(chan struct{})
	entered := make(chan struct{}, 10)
	r, log := e.resolver(resolver.Config{Interval: time.Hour, OnReleased: func(due map[string]time.Duration) { released <- due }})
	resolver.SetBeforeStatement(r, func(ctx context.Context, op string) error {
		switch op {
		case resolver.OpClaim:
			return errors.New("no claim in this test")
		case resolver.OpReadQueues:
			passes.Add(1)
		case resolver.OpResolve:
			entered <- struct{}{}
			select {
			case <-gate:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	})
	r.Hint("p") // not started: ignored
	r.Start(bg)

	e.complete("p", ids["p/1"])
	r.Hint("p")
	<-entered
	// While that pass waits, two more parents complete and are hinted twice.
	e.complete("p", ids["p/2"])
	r.Hint("p")
	e.complete("p", ids["p/3"])
	r.Hint("p", "c")
	close(gate)
	waitFor(t, "every child's release", func() bool {
		return !e.blocked(ids["c/1"]) && !e.blocked(ids["c/2"]) && !e.blocked(ids["c/3"])
	})
	// The claim at Start runs on the timer's goroutine, so the hinted passes can finish before it
	// reports; Stop before then would cancel it unreported.
	waitFor(t, "the claim's failure", func() bool { return len(log.errors()) > 0 })
	// The first pass can release every child, since its statement runs after the gate opens. The pass
	// for the later hints may not have begun by then, and Stop would drop it.
	waitFor(t, "the pass for the later hints", func() bool { return passes.Load() >= 2 })
	r.Stop()
	// The claim at Start failed (reported), the first hinted pass, and one pass for the rest.
	if n := passes.Load(); n != 2 {
		t.Fatalf("%d passes, want 2", n)
	}
	due := <-released
	if d, ok := due["c"]; !ok || d > 0 || len(due) != 1 {
		t.Fatalf("released %v, want queue c due now", due)
	}
	if errs := log.errors(); len(errs) != 1 || !strings.Contains(errs[0].Error(), "no claim in this test") {
		t.Fatalf("OnError got %v, want the claim's failure", errs)
	}

	r.Hint("p")
	if _, err := r.Resolve(bg); !errors.Is(err, resolver.ErrStopped) {
		t.Fatalf("Resolve after Stop: %v", err)
	}
}

// A Resolver whose Start context ends without Stop is no longer started: a later Start arms it
// again, and its hints are served.
func TestStartAfterContextEnds(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("p", abay.QueueOptions{})
	e.queue("c", abay.QueueOptions{})
	ids := e.flow(map[string][]string{"p/1": nil, "c/1": {"p/1"}})
	r, _ := e.resolver(resolver.Config{Interval: time.Hour})
	resolver.SetBeforeStatement(r, func(_ context.Context, op string) error {
		if op == resolver.OpClaim {
			return errors.New("no claim in this test")
		}
		return nil
	})
	t.Cleanup(r.Stop)

	ctx, cancel := context.WithCancel(bg)
	r.Start(ctx)
	cancel()
	r.Start(bg)
	e.complete("p", ids["p/1"])
	r.Hint("p")
	waitFor(t, "the child's release after a restart", func() bool { return !e.blocked(ids["c/1"]) })
}

// HintAll asks for a pass over every queue, coalesced with Hint: a pass over the hinted queue p
// leaves queue q's child blocked, and HintAll and a Hint that arrive during that pass make one
// more pass, over every queue, which releases it. HintAll before Start and after Stop does nothing.
func TestHintAll(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("p", abay.QueueOptions{})
	e.queue("q", abay.QueueOptions{})
	e.queue("c", abay.QueueOptions{Partition: true})
	ids := e.flow(map[string][]string{
		"p/1": nil, "c/1": {"p/1"},
		"q/1": nil, "c/2": {"q/1"},
	})

	var passes atomic.Int32
	reading := make(chan int32, 10)
	gate := make(chan struct{})
	r, _ := e.resolver(resolver.Config{Interval: time.Hour})
	resolver.SetBeforeStatement(r, func(ctx context.Context, op string) error {
		switch op {
		case resolver.OpClaim:
			return errors.New("no claim in this test")
		case resolver.OpReadQueues:
			n := passes.Add(1)
			reading <- n
			if n == 2 {
				select {
				case <-gate:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
		}
		return nil
	})
	r.HintAll() // not started: ignored
	r.Start(bg)

	e.complete("p", ids["p/1"])
	e.complete("q", ids["q/1"])
	r.Hint("p")
	if n := <-reading; n != 1 {
		t.Fatalf("pass %d, want 1", n)
	}
	// The first pass took its hints before reading the queues; these make the next pass.
	r.HintAll()
	r.Hint("p")
	if n := <-reading; n != 2 {
		t.Fatalf("pass %d, want 2", n)
	}
	// The second pass is waiting, so the first, over p only, has finished.
	if e.blocked(ids["c/1"]) || !e.blocked(ids["c/2"]) {
		t.Fatalf("after the pass over p: c/1 blocked %v, c/2 blocked %v; want false, true",
			e.blocked(ids["c/1"]), e.blocked(ids["c/2"]))
	}
	close(gate)
	waitFor(t, "c/2's release", func() bool { return !e.blocked(ids["c/2"]) })
	r.Stop()
	r.HintAll() // stopped: ignored
	if n := passes.Load(); n != 2 {
		t.Fatalf("%d passes, want 2", n)
	}
}

// Passes from several resolvers at once, over chains and diamonds of shared parents across a shared
// and a partitioned table, in small batches: every completed parent is passed on exactly once (the
// passes' counts add up to the parents completed), every child's pending count is exactly the
// number of its parents not completed yet, and a child is blocked exactly while that is above zero.
func TestConcurrentResolvers(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("p", abay.QueueOptions{})
	e.queue("pp", abay.QueueOptions{Partition: true})
	e.queue("c", abay.QueueOptions{})
	e.queue("cp", abay.QueueOptions{Partition: true})

	rng := rand.New(rand.NewPCG(1, 2))
	jobs := map[string][]string{}
	var parents, children []string
	for i := range 30 {
		k := fmt.Sprintf("%s/%d", []string{"p", "pp"}[i%2], i)
		jobs[k] = nil
		parents = append(parents, k)
	}
	parentsOf := map[string][]string{}
	for i := range 40 {
		k := fmt.Sprintf("%s/%d", []string{"c", "cp"}[i%2], i)
		var deps []string
		for _, j := range rng.Perm(len(parents))[:1+i%4] {
			deps = append(deps, parents[j])
		}
		jobs[k], parentsOf[k] = deps, deps
		children = append(children, k)
	}
	ids := e.flow(jobs)

	var rs []*resolver.Resolver
	for range 3 {
		r, _ := e.resolver(resolver.Config{BatchSize: 4})
		rs = append(rs, r)
	}
	completed := map[string]bool{}
	total := 0
	order := rng.Perm(len(parents))
	for len(order) > 0 {
		n := min(len(order), 1+rng.IntN(9))
		for _, i := range order[:n] {
			k := parents[i]
			queue, _, _ := strings.Cut(k, "/")
			e.complete(queue, ids[k])
			completed[k] = true
		}
		order = order[n:]

		var wg sync.WaitGroup
		var mu sync.Mutex
		for _, r := range rs {
			for range 2 {
				wg.Go(func() {
					n, err := r.Resolve(bg)
					if err != nil {
						t.Error(err)
					}
					mu.Lock()
					total += n
					mu.Unlock()
				})
			}
		}
		wg.Wait()

		for _, k := range children {
			want := 0
			for _, p := range parentsOf[k] {
				if !completed[p] {
					want++
				}
			}
			var pending int
			var blocked bool
			if err := e.pool.QueryRow(bg, `SELECT pending_dependencies, blocked FROM `+e.schema+`.job WHERE id = $1`, ids[k]).
				Scan(&pending, &blocked); err != nil {
				t.Fatal(err)
			}
			if pending != want || blocked != (want > 0) {
				t.Fatalf("child %s: pending %d, blocked %v; want %d parents left", k, pending, blocked, want)
			}
		}
		if total != len(completed) {
			t.Fatalf("passes resolved %d parents, %d completed", total, len(completed))
		}
		if n := e.int(`SELECT count(*) FROM ` + e.schema + `.job WHERE blocking AND state = 'completed'`); n != 0 {
			t.Fatalf("%d completed parents still blocking", n)
		}
	}
}

// Stop cancels a pass in flight and waits for it; Resolve then returns ErrStopped until Start.
func TestStopDuringPass(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("p", abay.QueueOptions{})
	r, log := e.resolver(resolver.Config{Interval: time.Hour})
	entered := make(chan struct{})
	var once sync.Once
	resolver.SetBeforeStatement(r, func(ctx context.Context, op string) error {
		if op != resolver.OpReadQueues {
			return nil
		}
		once.Do(func() { close(entered) })
		<-ctx.Done()
		return ctx.Err()
	})
	r.Start(bg)
	<-entered // the attempt at Start claimed and is reading the queues
	done := make(chan struct{})
	go func() {
		r.Stop()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Stop did not return")
	}
	if _, err := r.Resolve(bg); !errors.Is(err, resolver.ErrStopped) {
		t.Fatalf("Resolve after Stop: %v", err)
	}
	if errs := log.errors(); len(errs) != 0 {
		t.Fatalf("the cancellation was reported: %v", errs)
	}
	resolver.SetBeforeStatement(r, nil)
	r.Start(bg)
	if _, err := r.Resolve(bg); err != nil {
		t.Fatalf("Resolve after Start again: %v", err)
	}
}

// A full batch is followed by another until one comes back short, so one pass resolves more than
// a batch.
func TestBatches(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("p", abay.QueueOptions{})
	e.queue("c", abay.QueueOptions{})
	jobs := map[string][]string{}
	for i := range 10 {
		jobs[fmt.Sprintf("p/%d", i)] = nil
		jobs[fmt.Sprintf("c/%d", i)] = []string{fmt.Sprintf("p/%d", i)}
	}
	ids := e.flow(jobs)
	for i := range 10 {
		e.complete("p", ids[fmt.Sprintf("p/%d", i)])
	}
	r, _ := e.resolver(resolver.Config{BatchSize: 3})
	var statements atomic.Int32
	resolver.SetBeforeStatement(r, func(_ context.Context, op string) error {
		if op == resolver.OpResolve {
			statements.Add(1)
		}
		return nil
	})
	n, err := r.Resolve(bg)
	if err != nil || n != 10 {
		t.Fatalf("Resolve = %d, %v; want 10", n, err)
	}
	if s := statements.Load(); s != 4 {
		t.Fatalf("%d statements, want 4 (3, 3, 3, 1)", s)
	}
	if n := e.int(`SELECT count(*) FROM ` + e.schema + `.job WHERE blocked`); n != 0 {
		t.Fatalf("%d children still blocked", n)
	}
}

func TestConfig(t *testing.T) {
	t.Parallel()
	pool := testdb.Pool(t, 1)
	for _, cfg := range []resolver.Config{
		{Schema: "abay"},
		{Pool: pool, Schema: "bad schema"},
		{Pool: pool, Schema: "abay", Interval: time.Second / 2},
		{Pool: pool, Schema: "abay", Interval: 25 * time.Hour},
		{Pool: pool, Schema: "abay", BatchSize: -1},
	} {
		if _, err := resolver.New(cfg); err == nil {
			t.Errorf("New(%+v) succeeded", cfg)
		}
	}
	if _, err := resolver.New(resolver.Config{Pool: pool, Schema: "abay"}); err != nil {
		t.Fatal(err)
	}
}

// A flow that names a completed parent not yet passed on can commit its new child and edge while a
// resolver statement is between its snapshot and its lock on that parent. The statement must still
// pass the parent on to the new child, or clear nothing.
//
// The resolver runs as a role without superuser rights, so a row level security policy applies to
// it: on the parent that sorts first, the policy waits for an advisory lock the test holds. That
// holds the statement after its snapshot and before it reaches the flow's parent; the flow commits
// meanwhile.
func TestFlowCommitsDuringResolverStatement(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("q", abay.QueueOptions{})
	ids := e.flow(map[string][]string{"q/a": nil, "q/b": nil, "q/x": {"q/a"}, "q/y": {"q/b"}})
	first, second := ids["q/a"], ids["q/b"]
	if second < first {
		first, second = second, first
	}
	e.complete("q", first)
	e.complete("q", second)

	role := fmt.Sprintf("abay_t_role_%d", rand.Uint64())
	var table string
	if err := e.pool.QueryRow(bg, `SELECT table_name FROM `+e.schema+`.queue WHERE name = 'q'`).Scan(&table); err != nil {
		t.Fatal(err)
	}
	const key = 7_340_518
	for _, sql := range []string{
		`CREATE ROLE ` + role + ` NOLOGIN`,
		`GRANT USAGE ON SCHEMA ` + e.schema + ` TO ` + role,
		`GRANT ALL ON ALL TABLES IN SCHEMA ` + e.schema + ` TO ` + role,
		`GRANT ALL ON ALL SEQUENCES IN SCHEMA ` + e.schema + ` TO ` + role,
		`CREATE FUNCTION ` + e.schema + `.hold(id uuid) RETURNS bool LANGUAGE plpgsql AS $$
		  BEGIN
		    IF id = '` + first + `' THEN PERFORM pg_advisory_xact_lock_shared(` + fmt.Sprint(key) + `); END IF;
		    RETURN true;
		  END $$`,
		`ALTER TABLE ` + e.schema + `.` + table + ` ENABLE ROW LEVEL SECURITY`,
		`CREATE POLICY hold ON ` + e.schema + `.` + table + ` TO ` + role + ` USING (` + e.schema + `.hold(id)) WITH CHECK (true)`,
	} {
		if _, err := e.pool.Exec(bg, sql); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	t.Cleanup(func() {
		_, _ = e.pool.Exec(context.Background(), `DROP OWNED BY `+role)
		_, _ = e.pool.Exec(context.Background(), `DROP ROLE `+role)
	})

	pc, err := pgxpool.ParseConfig(testdb.URL())
	if err != nil {
		t.Fatal(err)
	}
	pc.MaxConns = 2
	pc.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, `SET ROLE `+role)
		return err
	}
	rpool, err := pgxpool.NewWithConfig(bg, pc)
	if err != nil {
		t.Fatal(err)
	}
	defer rpool.Close()
	log := &errorLog{}
	r, err := resolver.New(resolver.Config{Pool: rpool, Schema: e.schema, OnError: log.onError})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Stop()

	hold, err := e.pool.Begin(bg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hold.Rollback(bg) }()
	if _, err := hold.Exec(bg, `SELECT pg_advisory_xact_lock($1)`, key); err != nil {
		t.Fatal(err)
	}
	// The flow locks the second parent and adds its child and edge, uncommitted.
	tx, err := e.pool.Begin(bg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(bg) }()
	child, err := e.c.Flow(bg, []abay.FlowJob{{Key: "c", Queue: "q", DependsOnJobs: []abay.JobRef{{Queue: "q", ID: second}}}},
		abay.FlowOptions{DB: tx})
	if err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() {
		_, err := r.Resolve(bg)
		done <- err
	}()
	waitFor(t, "the resolver statement waiting on the first parent", func() bool {
		// The statement that locks the parents, before the fix or after it.
		return e.int(`SELECT count(*)::int FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND wait_event = 'advisory'
			AND query LIKE '%j.blocking%' AND query LIKE '%SKIP LOCKED%'`) > 0
	})
	if err := tx.Commit(bg); err != nil {
		t.Fatal(err)
	}
	if err := hold.Rollback(bg); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	// Later passes pass on whatever the first left.
	for range 3 {
		if _, err := r.Resolve(bg); err != nil {
			t.Fatal(err)
		}
	}
	if errs := log.errors(); len(errs) > 0 {
		t.Fatalf("OnError: %v", errs)
	}
	for _, k := range []string{"q/x", "q/y"} {
		if e.blocked(ids[k]) {
			t.Fatalf("child %s is still blocked", k)
		}
	}
	if e.blocked(child["c"]) {
		t.Fatalf("the flow's child of %s is still blocked; the parent's blocking is %d", second,
			e.int(`SELECT blocking::int FROM `+e.schema+`.job WHERE id = $1`, second))
	}
}
