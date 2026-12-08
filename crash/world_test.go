package crash

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dagimg-dot/abay"
)

// world is the workload TestBackendCrash and TestServerRestart run their crashes under: two full
// clients, a and c, that work every queue, supervise, schedule and lead, and a third, b, whose
// commits wait for synchronous replication so the killer can trap them. b runs no background work.
//
// Queues:
//   - ok: jobs that succeed, retried up to 50 times; the main load, with jobs sent in callers'
//     transactions beside an order row.
//   - bad: jobs that always fail, one retry, then copied to dead, whose workers complete them.
//   - txlane: worked by hand: fetch, then in one transaction of the test's pool an effect row and a
//     fenced Complete. Some batches take longer than the expiry, so stale attempts are common.
//   - flow.parent (its own partition) and flow.child: a parent and a child per flow.
//   - tick: an interval schedule every 500ms (policy short).
//   - listen.a, listen.c: one job per crash, worked only by a or c, whose workers poll every 10
//     minutes, each on its own partition so that no expiry sweep of another queue wakes them: the
//     job is handled within the wait only through the listener's reconnect.
//   - trapped: jobs the trap steps fetch or complete on b; no workers.
//   - orphan: jobs fetched by hand and never settled, so the supervisor has jobs to expire.
type world struct {
	*env
	a, b, c *abay.Client

	sending atomic.Bool

	txMu    sync.Mutex
	txSends map[string]string // job id -> committed, rolledback or unknown

	lanes struct {
		staleRollbacks atomic.Int64 // fenced Completes that settled nothing, rolled back
		committed      atomic.Int64
	}

	// holds keeps the handler of a victim queue waiting until its channel is closed.
	holdMu sync.Mutex
	holds  map[string]chan struct{}
}

const (
	outcomeCommitted  = "committed"
	outcomeRolledBack = "rolledback"
	outcomeUnknown    = "unknown" // the commit's answer was lost
)

// worldQueues are drained at the end.
var worldQueues = []string{"ok", "bad", "dead", "txlane", "flow.parent", "flow.child", "tick", "listen.a", "listen.c", "trapped", "orphan", "victim.ok", "victim.bad"}

func newWorld(e *env) *world {
	w := &world{env: e, txSends: map[string]string{}, holds: map[string]chan struct{}{}}
	t := e.t
	w.a = e.start("a", e.config("a", nil))
	w.c = e.start("c", e.config("c", nil))
	// b keeps the default synchronous_commit, so the trap holds its commits, and runs nothing in
	// the background whose statements could be trapped instead.
	w.b = e.start("b", e.config("b", func(cfg *abay.Config) {
		cfg.ConnString = e.p.url("application_name="+app("b"), "pool_max_conns=4")
		cfg.Supervise, cfg.Schedule, cfg.ResolveFlows = abay.Ptr(false), abay.Ptr(false), abay.Ptr(false)
		cfg.ListenNotify, cfg.RegisterInstance = abay.Ptr(false), abay.Ptr(false)
	}))

	e.mustExec(`CREATE SCHEMA app`)
	e.mustExec(`CREATE TABLE app.orders (job_id uuid PRIMARY KEY)`)
	e.mustExec(`CREATE TABLE app.effects (job_id uuid NOT NULL, attempt int NOT NULL, client text NOT NULL)`)

	retries := abay.Ptr(50)
	e.createQueue(w.a, "dead", abay.QueueOptions{ExpireIn: expireIn})
	e.createQueue(w.a, "ok", abay.QueueOptions{RetryLimit: retries, ExpireIn: expireIn, Notify: true})
	e.createQueue(w.a, "bad", abay.QueueOptions{RetryLimit: abay.Ptr(1), ExpireIn: expireIn, DeadLetter: "dead"})
	e.createQueue(w.a, "txlane", abay.QueueOptions{RetryLimit: retries, ExpireIn: expireIn})
	e.createQueue(w.a, "flow.parent", abay.QueueOptions{RetryLimit: retries, ExpireIn: expireIn, Notify: true, Partition: true})
	e.createQueue(w.a, "flow.child", abay.QueueOptions{RetryLimit: retries, ExpireIn: expireIn, Notify: true})
	e.createQueue(w.a, "tick", abay.QueueOptions{RetryLimit: retries, ExpireIn: expireIn, Notify: true, Policy: abay.PolicyShort})
	e.createQueue(w.a, "listen.a", abay.QueueOptions{RetryLimit: retries, ExpireIn: expireIn, Notify: true, Partition: true})
	e.createQueue(w.a, "listen.c", abay.QueueOptions{RetryLimit: retries, ExpireIn: expireIn, Notify: true, Partition: true})
	e.createQueue(w.a, "trapped", abay.QueueOptions{RetryLimit: retries, ExpireIn: expireIn})
	e.createQueue(w.a, "orphan", abay.QueueOptions{RetryLimit: retries, ExpireIn: expireIn})
	// Worked by a alone, each on its own table, so the killer can lock that table without
	// stopping the rest of the load.
	e.createQueue(w.a, "victim.ok", abay.QueueOptions{RetryLimit: retries, ExpireIn: expireIn, Partition: true})
	e.createQueue(w.a, "victim.bad", abay.QueueOptions{RetryLimit: retries, ExpireIn: expireIn, Partition: true})
	for _, q := range []string{"victim.ok", "victim.bad"} {
		e.work(w.a, q, w.victim("a"), abay.WorkOptions{PollingInterval: pollEvery})
	}

	for _, c := range []struct {
		name string
		cl   *abay.Client
	}{{"a", w.a}, {"c", w.c}} {
		fast := abay.WorkOptions{BatchSize: 5, LocalConcurrency: 2, PollingInterval: pollEvery}
		e.work(c.cl, "ok", w.handler(c.name, 200*time.Millisecond, false), fast)
		e.work(c.cl, "bad", w.handler(c.name, 300*time.Millisecond, true), abay.WorkOptions{BatchSize: 3, LocalConcurrency: 2, PollingInterval: pollEvery})
		e.work(c.cl, "dead", w.handler(c.name, 0, false), fast)
		e.work(c.cl, "flow.parent", w.handler(c.name, 50*time.Millisecond, false), fast)
		e.work(c.cl, "flow.child", w.handler(c.name, 0, false), fast)
		e.work(c.cl, "tick", w.handler(c.name, 0, false), abay.WorkOptions{PollingInterval: pollEvery})
		e.work(c.cl, "orphan", w.handler(c.name, 0, false), abay.WorkOptions{PollingInterval: pollEvery})
		// Polling every 10 minutes, so only a wake-up gets this job handled within the wait: a
		// NOTIFY, or the wake of every worker after the listener subscribes again.
		e.work(c.cl, "listen."+c.name, w.handler(c.name, 0, false), abay.WorkOptions{PollingInterval: 10 * time.Minute, NotifyPollingInterval: 10 * time.Minute})

		ctx, cancel := context.WithTimeout(context.Background(), eventually)
		if _, err := c.cl.Leader(ctx, "lead", leaderInterval, e.ticks.fn(c.name), abay.LeaderOptions{LeaseTTL: leaseTTL}); err != nil {
			t.Fatalf("Leader: %v", err)
		}
		cancel()
	}
	ctx, cancel := context.WithTimeout(context.Background(), eventually)
	defer cancel()
	if err := w.a.ScheduleEvery(ctx, "tick", 500*time.Millisecond, nil, abay.ScheduleOptions{}); err != nil {
		t.Fatalf("ScheduleEvery: %v", err)
	}

	w.sending.Store(true)
	e.load(w.sendLoad)
	e.load(w.txSendLoad)
	e.load(w.flowLoad)
	e.load(w.orphanLoad)
	e.load(func(ctx context.Context) { w.laneLoad(ctx, "a", w.a) })
	e.load(func(ctx context.Context) { w.laneLoad(ctx, "c", w.c) })
	return w
}

// handler records each job's run, waits up to sleep, and fails the batch when fail is set.
func (w *world) handler(client string, sleep time.Duration, fail bool) abay.WorkHandler {
	return func(ctx context.Context, jobs []*abay.Job) error {
		runs := make([]*run, len(jobs))
		for i, j := range jobs {
			runs[i] = w.runs.begin(client, j)
		}
		if sleep > 0 {
			select {
			case <-time.After(rand.N(sleep)):
			case <-ctx.Done():
			}
		}
		err := ctx.Err()
		if err == nil && fail {
			err = errors.New("bad job")
		}
		for _, r := range runs {
			w.runs.end(r, ctx, err)
		}
		return err
	}
}

// victim handles a job of victim.ok or victim.bad. While the test holds the queue, the handler waits
// for the release, and then a victim.bad job fails; otherwise it completes at once.
func (w *world) victim(client string) abay.WorkHandler {
	return func(ctx context.Context, jobs []*abay.Job) error {
		q := jobs[0].Name
		w.holdMu.Lock()
		hold := w.holds[q]
		w.holdMu.Unlock()
		runs := make([]*run, len(jobs))
		for i, j := range jobs {
			runs[i] = w.runs.begin(client, j)
		}
		var err error
		if hold != nil {
			select {
			case <-hold:
			case <-ctx.Done():
			}
			if err = ctx.Err(); err == nil && q == "victim.bad" {
				err = errors.New("victim fails")
			}
		}
		for _, r := range runs {
			w.runs.end(r, ctx, err)
		}
		return err
	}
}

// holdVictim sends one job to a victim queue and waits until its handler holds it. The returned
// function releases it.
func (w *world) holdVictim(queue string) func() {
	w.t.Helper()
	ch := make(chan struct{})
	w.holdMu.Lock()
	w.holds[queue] = ch
	w.holdMu.Unlock()
	id := w.sendSQL(queue, 1)[0]
	sent := time.Now()
	for len(w.runs.of(id)) == 0 {
		if time.Since(sent) > eventually {
			w.log.mu.Lock()
			var recent []string
			for _, le := range w.log.errors {
				if le.at.After(sent.Add(-eventually)) && strings.Contains(le.msg, queue) {
					recent = append(recent, fmt.Sprintf("%s %s %s", le.at.Format("15:04:05.000"), le.client, le.msg))
				}
			}
			w.log.mu.Unlock()
			w.t.Fatalf("the %s handler did not get job %s within %s (sent %s): state %v; its errors:\n%s",
				queue, id, eventually, sent.Format("15:04:05.000"), w.jobStates(queue, []string{id}), strings.Join(recent, "\n"))
		}
		time.Sleep(20 * time.Millisecond)
	}
	return func() {
		w.holdMu.Lock()
		delete(w.holds, queue)
		w.holdMu.Unlock()
		close(ch)
	}
}

// table is the qualified name of a queue's job table.
func (e *env) table(queue string) string {
	e.t.Helper()
	var name string
	if err := e.retry(func(ctx context.Context) error {
		return e.pool.QueryRow(ctx, `SELECT table_name FROM `+e.schema+`.queue WHERE name = $1`, queue).Scan(&name)
	}); err != nil {
		e.t.Fatal(err)
	}
	return e.schema + "." + name
}

// opCtx bounds one call of the load, so a hung server cannot hold it forever.
func opCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, 10*time.Second)
}

// pause waits d or until ctx ends.
func pause(ctx context.Context, d time.Duration) {
	select {
	case <-time.After(d):
	case <-ctx.Done():
	}
}

// sendLoad inserts jobs into ok, bad and txlane on c's pool.
func (w *world) sendLoad(ctx context.Context) {
	for i := 0; ctx.Err() == nil; i++ {
		pause(ctx, 50*time.Millisecond)
		if !w.sending.Load() {
			continue
		}
		octx, cancel := opCtx(ctx)
		_, _ = w.c.Insert(octx, "ok", []abay.JobInsert{{Data: i}, {Data: i}, {Data: i}}, abay.InsertOptions{})
		if i%2 == 0 {
			_, _ = w.c.Insert(octx, "bad", []abay.JobInsert{{Data: i}, {Data: i}}, abay.InsertOptions{})
		}
		if i%2 == 0 {
			_, _ = w.c.Insert(octx, "txlane", []abay.JobInsert{{Data: i}, {Data: i}}, abay.InsertOptions{})
		}
		cancel()
	}
}

// txSendLoad sends a job to ok in a transaction of the test's pool beside an order row naming it,
// and records whether the transaction committed.
func (w *world) txSendLoad(ctx context.Context) {
	for ctx.Err() == nil {
		pause(ctx, 100*time.Millisecond)
		if !w.sending.Load() {
			continue
		}
		octx, cancel := opCtx(ctx)
		w.txSend(octx, w.pool.Begin)
		cancel()
	}
}

// txSend runs one send in a caller's transaction and records its outcome. It returns the job id,
// "" when the send never returned one.
func (w *world) txSend(ctx context.Context, begin func(context.Context) (pgx.Tx, error)) string {
	tx, err := begin(ctx)
	if err != nil {
		return ""
	}
	id, err := w.c.Send(ctx, "ok", map[string]string{"lane": "tx"}, abay.SendOptions{DB: tx})
	if err == nil && id != "" {
		_, err = tx.Exec(ctx, `INSERT INTO app.orders (job_id) VALUES ($1)`, id)
	}
	if err != nil || id == "" {
		_ = tx.Rollback(context.WithoutCancel(ctx))
		if id != "" {
			w.recordTx(id, outcomeRolledBack)
		}
		return id
	}
	if err := tx.Commit(ctx); err != nil {
		w.recordTx(id, outcomeUnknown)
	} else {
		w.recordTx(id, outcomeCommitted)
	}
	return id
}

func (w *world) recordTx(id, outcome string) {
	w.txMu.Lock()
	w.txSends[id] = outcome
	w.txMu.Unlock()
}

// flowLoad sends a parent and a child that depends on it, on c's pool.
func (w *world) flowLoad(ctx context.Context) {
	for i := 0; ctx.Err() == nil; i++ {
		pause(ctx, 300*time.Millisecond)
		if !w.sending.Load() {
			continue
		}
		octx, cancel := opCtx(ctx)
		_, _ = w.c.Flow(octx, []abay.FlowJob{
			{Key: "parent", Queue: "flow.parent", Data: i},
			{Key: "child", Queue: "flow.child", Data: i, DependsOn: []string{"parent"}},
		}, abay.FlowOptions{})
		cancel()
	}
}

// orphanLoad sends a job to orphan now and then and fetches it on a's pool without settling it, as
// a worker that died would leave it: the supervisor must expire it, and a worker then completes the
// retry.
func (w *world) orphanLoad(ctx context.Context) {
	for ctx.Err() == nil {
		pause(ctx, 500*time.Millisecond)
		if !w.sending.Load() {
			continue
		}
		octx, cancel := opCtx(ctx)
		// Fetch takes the job before the orphan workers can when there is one queued: the
		// workers poll every 200ms and this fetches at once.
		if _, err := w.c.Send(octx, "orphan", nil, abay.SendOptions{}); err == nil {
			jobs, err := w.a.Fetch(octx, "orphan", abay.FetchOptions{})
			for _, j := range jobs {
				if err == nil && j.RetryCount == 0 {
					continue // left active
				}
				_, _ = w.a.Complete(octx, "orphan", []*abay.Job{j}, nil, abay.CompleteOptions{})
			}
		}
		cancel()
	}
}

// laneLoad works txlane by hand: fetch a batch, then in one transaction of the test's pool write
// one effect row per job and complete the batch, fenced to the fetched attempt. One batch in ten
// takes longer than the jobs' expiry, so the supervisor fails it meanwhile and another lane may
// complete the retry; the slow lane's Complete must then settle nothing, and its transaction rolls
// back with its effect rows.
func (w *world) laneLoad(ctx context.Context, client string, c *abay.Client) {
	for ctx.Err() == nil {
		octx, cancel := opCtx(ctx)
		jobs, err := c.Fetch(octx, "txlane", abay.FetchOptions{BatchSize: 3})
		cancel()
		if err != nil || len(jobs) == 0 {
			pause(ctx, 100*time.Millisecond)
			continue
		}
		if rand.N(10) == 0 {
			pause(ctx, expireIn+time.Second)
		}
		octx, cancel = opCtx(ctx)
		w.laneSettle(octx, client, c, jobs)
		cancel()
	}
}

func (w *world) laneSettle(ctx context.Context, client string, c *abay.Client, jobs []*abay.Job) {
	tx, err := w.pool.Begin(ctx)
	if err != nil {
		return
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	for _, j := range jobs {
		if _, err := tx.Exec(ctx, `INSERT INTO app.effects (job_id, attempt, client) VALUES ($1, $2, $3)`, j.ID, j.RetryCount, client); err != nil {
			return
		}
	}
	if _, err := c.Complete(ctx, "txlane", jobs, nil, abay.CompleteOptions{DB: tx}); err != nil {
		if errors.Is(err, abay.ErrNotSettled) {
			w.lanes.staleRollbacks.Add(1)
		}
		return
	}
	if tx.Commit(ctx) == nil {
		w.lanes.committed.Add(1)
	}
}

// recovery is how long after the server came back each part was working again.
type recovery struct {
	label                                      string
	down, workersA, workersC, listenA, listenC time.Duration
	leader, schedule, flow, registry           time.Duration
}

func (r recovery) String() string {
	ms := func(d time.Duration) string { return d.Round(time.Millisecond).String() }
	return fmt.Sprintf("%-28s down %-7s workers a %-7s c %-7s listen a %-7s c %-7s leader %-7s schedule %-7s flow %-7s registry %s",
		r.label, ms(r.down), ms(r.workersA), ms(r.workersC), ms(r.listenA), ms(r.listenC), ms(r.leader), ms(r.schedule), ms(r.flow), ms(r.registry))
}

// recovered waits until every part of a and c works again after the server came back at back, and
// returns how long each took from then. Each wait is eventually: these outcomes must come.
func (w *world) recovered(label string, back time.Time, down time.Duration) recovery {
	w.t.Helper()
	r := recovery{label: label, down: down}
	dbBack := w.dbNow()
	since := func() time.Duration { return time.Since(back) }

	// Workers of each client handle ok jobs again.
	var wg sync.WaitGroup
	var mu sync.Mutex
	var failures []string
	waitBG := func(what string, dst *time.Duration, cond func() bool) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			start := time.Now()
			for !cond() {
				if time.Since(start) > eventually {
					mu.Lock()
					failures = append(failures, what)
					mu.Unlock()
					return
				}
				time.Sleep(20 * time.Millisecond)
			}
			*dst = since()
		}()
	}
	handledBy := func(client, queue string) func() bool {
		return func() bool {
			for _, runs := range w.runs.all() {
				for _, rn := range runs {
					if (client == "" || rn.client == client) && rn.queue == queue && rn.start.After(back) && !rn.end.IsZero() && rn.err == nil {
						return true
					}
				}
			}
			return false
		}
	}
	waitBG("workers of a handle ok jobs", &r.workersA, handledBy("a", "ok"))
	waitBG("workers of c handle ok jobs", &r.workersC, handledBy("c", "ok"))

	// The listeners: one job per client in a queue its workers poll every 10 minutes, sent by SQL
	// from the test's pool, so no local wake-up reaches them.
	for _, name := range []string{"a", "c"} {
		dst := &r.listenA
		if name == "c" {
			dst = &r.listenC
		}
		var id string
		// An earlier probe whose completion the crash lost would expire and wake the worker through
		// the supervisor, so wait for it to be settled first.
		w.waitFor("the earlier listen."+name+" probes settled", expireIn+2*monitorEvery+eventually, func() bool {
			return w.unfinished("listen."+name) == 0
		})
		w.waitFor("send listen."+name, eventually, func() bool {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			return w.pool.QueryRow(ctx, `SELECT `+w.schema+`.send($1)::text`, "listen."+name).Scan(&id) == nil
		})
		waitBG("listener of "+name+" wakes its worker", dst, func() bool { return len(w.runs.of(id)) > 0 })
	}
	waitBG("a Leader ticks", &r.leader, func() bool { _, ok := w.ticks.after(back); return ok })
	waitBG("the interval schedule sends", &r.schedule, func() bool {
		return w.queryInt(`SELECT count(*)::int FROM `+w.schema+`.job WHERE name = 'tick' AND created_on > $1`, dbBack) > 0
	})
	waitBG("a flow child is released and handled", &r.flow, handledBy("", "flow.child"))
	waitBG("both clients beat in the registry", &r.registry, func() bool {
		return w.queryInt(`SELECT count(*)::int FROM `+w.schema+`.instance WHERE name IN ('a', 'c') AND stopped_on IS NULL AND heartbeat_on > $1`, dbBack) == 2
	})
	wg.Wait()
	if len(failures) > 0 {
		w.t.Fatalf("%s: not within %s of the server coming back: %s", label, eventually, strings.Join(failures, "; "))
	}
	return r
}

// drain stops sending and the schedule, waits until every job of every queue is finished, and
// checks the end state of each queue.
func (w *world) drain() {
	t := w.t
	t.Helper()
	w.sending.Store(false)
	ctx, cancel := context.WithTimeout(context.Background(), eventually)
	defer cancel()
	if err := w.a.Unschedule(ctx, "tick", abay.UnscheduleOptions{}); err != nil {
		t.Fatalf("Unschedule: %v", err)
	}
	// An orphan left active expires after expireIn and is retried at the next monitor pass, so the
	// wait allows for that on top of eventually.
	took := w.waitFor("every job finished", expireIn+2*monitorEvery+eventually, func() bool {
		return w.unfinished(worldQueues...) == 0
	})
	t.Logf("drained in %s", took.Round(time.Millisecond))

	cnt := w.counts()
	n := func(q string, s abay.JobState) int { return cnt[q][s].n }
	total := func(q string) (sum int) {
		for _, c := range cnt[q] {
			sum += c.n
		}
		return sum
	}
	retried := 0
	for _, q := range cnt {
		for _, c := range q {
			retried += c.retries
		}
	}

	// ok: every job completed.
	for _, q := range []string{"ok", "txlane", "flow.parent", "flow.child", "tick", "listen.a", "listen.c", "trapped", "orphan", "dead", "victim.ok", "victim.bad"} {
		if total(q) != n(q, abay.JobCompleted) {
			t.Errorf("%s: %d jobs, %d completed: %v", q, total(q), n(q, abay.JobCompleted), cnt[q])
		}
	}
	// bad: every job failed after its retry, with exactly one dead letter copy.
	if total("bad") != n("bad", abay.JobFailed) {
		t.Errorf("bad: %d jobs, %d failed: %v", total("bad"), n("bad", abay.JobFailed), cnt["bad"])
	}
	if k := w.mustInt(`SELECT count(*)::int FROM ` + w.schema + `.job b WHERE b.name = 'bad' AND
		(SELECT count(*) FROM ` + w.schema + `.job d WHERE d.name = 'dead' AND d.source_id = b.id) <> 1`); k != 0 {
		t.Errorf("bad: %d failed jobs without exactly one dead letter copy", k)
	}
	if total("dead") != n("bad", abay.JobFailed) {
		t.Errorf("dead: %d copies of %d failed bad jobs", total("dead"), n("bad", abay.JobFailed))
	}

	// txlane: one effect per completed job, written by the attempt that completed it.
	if k := w.mustInt(`SELECT count(*)::int FROM (SELECT job_id FROM app.effects GROUP BY job_id HAVING count(*) > 1) d`); k != 0 {
		t.Errorf("txlane: %d jobs completed twice (two committed effects)", k)
	}
	if k := w.mustInt(`SELECT count(*)::int FROM ` + w.schema + `.job j WHERE j.name = 'txlane' AND NOT EXISTS
		(SELECT 1 FROM app.effects e WHERE e.job_id = j.id AND e.attempt = j.retry_count)`); k != 0 {
		t.Errorf("txlane: %d completed jobs without an effect of their last attempt", k)
	}
	if k := w.mustInt(`SELECT count(*)::int FROM app.effects e WHERE NOT EXISTS
		(SELECT 1 FROM ` + w.schema + `.job j WHERE j.name = 'txlane' AND j.id = e.job_id AND j.state = 'completed')`); k != 0 {
		t.Errorf("txlane: %d effects of jobs not completed", k)
	}

	// Sends in callers' transactions: a committed one has its job and order, a rolled back one
	// neither, and one whose commit was lost both or neither.
	w.txMu.Lock()
	sends := make(map[string]string, len(w.txSends))
	for id, o := range w.txSends {
		sends[id] = o
	}
	w.txMu.Unlock()
	byOutcome := map[string]int{}
	for id, o := range sends {
		byOutcome[o]++
		job := w.mustInt(`SELECT count(*)::int FROM `+w.schema+`.job WHERE name = 'ok' AND id = $1`, id)
		order := w.mustInt(`SELECT count(*)::int FROM app.orders WHERE job_id = $1`, id)
		switch {
		case o == outcomeCommitted && (job != 1 || order != 1),
			o == outcomeRolledBack && (job != 0 || order != 0),
			o == outcomeUnknown && job != order:
			t.Errorf("send in a caller's transaction %s (%s): job %d, order %d", id, o, job, order)
		}
	}
	if k := w.mustInt(`SELECT count(*)::int FROM app.orders o WHERE NOT EXISTS (SELECT 1 FROM ` + w.schema + `.job j WHERE j.id = o.job_id)`); k != 0 {
		t.Errorf("%d orders whose job does not exist", k)
	}

	// Flows: every child started after its parent completed.
	if k := w.mustInt(`SELECT count(*)::int FROM ` + w.schema + `.job_dependency d
		JOIN ` + w.schema + `.job p ON p.name = d.parent_name AND p.id = d.parent_id
		JOIN ` + w.schema + `.job c ON c.name = d.child_name AND c.id = d.child_id
		WHERE c.started_on < p.completed_on`); k != 0 {
		t.Errorf("flows: %d children started before their parent completed", k)
	}

	// Handler runs: a job run more than once was retried or taken over after a crash.
	reruns := 0
	for _, runs := range w.runs.all() {
		if len(runs) > 1 && runs[0].queue != "bad" {
			reruns++
		}
	}
	overlaps, longest := w.ticks.overlaps()
	sent := 0
	for _, q := range cnt {
		for _, c := range q {
			sent += c.n
		}
	}
	t.Logf("accounting: %d jobs (ok %d, txlane %d, flows %d+%d, tick %d, orphan %d); completed %d; retried %d times in all; "+
		"failed %d (bad), dead-lettered %d and completed there; jobs run more than once (takeovers) %d",
		sent, total("ok"), total("txlane"), total("flow.parent"), total("flow.child"), total("tick"), total("orphan"),
		sent-total("bad"), retried, n("bad", abay.JobFailed), total("dead"), reruns)
	t.Logf("caller transactions: %v; txlane batches committed %d, stale attempts rolled back %d",
		byOutcome, w.lanes.committed.Load(), w.lanes.staleRollbacks.Load())
	t.Logf("leader ticks %v, overlapping ticks of two clients %d (longest %s)", w.ticks.count(), overlaps, longest.Round(time.Millisecond))
}
