package abay

import (
	"context"
	"errors"
	"fmt"
	mrand "math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dagimg-dot/abay/internal/pgdb"
)

// stressPayload is the data of every job a round sends. M is the behaviour (stressOK and the
// others), K the singleton key it was sent with, N the producer's sequence number.
type stressPayload struct {
	M string `json:"m"`
	K string `json:"k,omitempty"`
	N int    `json:"n"`
}

// longRetry says a job's later attempts run for a few hundred milliseconds: every third job.
func longRetry(j *Job) bool {
	var p stressPayload
	return j.RetryCount > 0 && j.Unmarshal(&p) == nil && p.N%3 == 0
}

// stressRun is one handler call of a worker, or one manual fetch until its settle. Its interval
// runs from the handler's start to its return, or from the fetch's return to the settle's start,
// so it lies inside the time the claim was held whenever the run's own settle succeeded.
type stressRun struct {
	n      int
	tag    string // "[r<n>]", carried in the output or error message its settle stores
	client int
	work   int // index into stressWorld.works; -1 for a manual fetch
	queue  *stressQueue
	jobs   []stressRunJob
	start  time.Duration
	end    time.Duration
	// manualSettled holds the jobs whose fenced settle by the manual fetcher succeeded.
	manualSettled map[string]bool
}

type stressRunJob struct {
	id      string
	attempt int
	key     string
	group   string
	tier    string
}

// stressTracker records handler runs and which jobs are in a handler right now.
type stressTracker struct {
	t0       time.Time
	mu       sync.Mutex
	next     int
	runs     []*stressRun
	inflight map[string][]*stressRun
	running  int
	// overlaps are pairs of runs of one job that were in flight at once, the earlier first.
	overlaps [][2]*stressRun
}

func newStressTracker() *stressTracker {
	return &stressTracker{t0: time.Now(), inflight: map[string][]*stressRun{}}
}

func (tr *stressTracker) now() time.Duration { return time.Since(tr.t0) }

func (tr *stressTracker) begin(client, work int, q *stressQueue, jobs []*Job) *stressRun {
	r := &stressRun{client: client, work: work, queue: q}
	for _, j := range jobs {
		var p stressPayload
		_ = j.Unmarshal(&p)
		r.jobs = append(r.jobs, stressRunJob{id: j.ID, attempt: j.RetryCount, key: p.K, group: j.GroupID, tier: j.GroupTier})
	}
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.next++
	r.n = tr.next
	r.tag = fmt.Sprintf("[r%d]", r.n)
	r.start = tr.now()
	for _, j := range r.jobs {
		for _, other := range tr.inflight[j.id] {
			tr.overlaps = append(tr.overlaps, [2]*stressRun{other, r})
		}
		tr.inflight[j.id] = append(tr.inflight[j.id], r)
	}
	tr.runs = append(tr.runs, r)
	tr.running++
	return r
}

func (tr *stressTracker) finish(r *stressRun) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	r.end = tr.now()
	for _, j := range r.jobs {
		tr.inflight[j.id] = slices.DeleteFunc(tr.inflight[j.id], func(o *stressRun) bool { return o == r })
		if len(tr.inflight[j.id]) == 0 {
			delete(tr.inflight, j.id)
		}
	}
	tr.running--
}

func (tr *stressTracker) inFlight() int {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return tr.running
}

// stressJobRec is a job the test created and saw committed.
type stressJobRec struct {
	queue string
	key   string
	via   string
}

// stressSettleRec is a settle the test ran by hand: a manual fetcher's, a late settle from inside
// a handler, or a by-id op. tag is the one its output or error message carries (complete and fail
// only).
type stressSettleRec struct {
	tag      string
	kind     string // complete, fail, cancel, delete, touch
	fenced   bool
	queue    string
	ids      []string
	attempts []int // fenced only
	settled  []string
	err      error
}

// stressFlowRec is one flow's edges as the test created them.
type stressFlowRec struct {
	child   string
	parents []string
}

// stressLedger is the test's record of what it did.
type stressLedger struct {
	mu         sync.Mutex
	tags       int
	jobs       map[string]*stressJobRec
	byQueue    map[string][]string
	rolledBack []string
	flows      []stressFlowRec
	// ops lists the by-id operations issued on each job, whatever their result.
	ops     map[string][]string
	settles []*stressSettleRec
	// problems are op results that contradict the test's records, reported by check.
	problems []string
	// flowMissing are existing parents Flow said do not exist, though the test never deleted them.
	flowMissing []string
	counts      stressCounts
}

func newStressLedger() *stressLedger {
	return &stressLedger{jobs: map[string]*stressJobRec{}, byQueue: map[string][]string{}, ops: map[string][]string{}, counts: stressCounts{}}
}

func (l *stressLedger) tag(prefix string) string {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.tags++
	return fmt.Sprintf("[%s%d]", prefix, l.tags)
}

func (l *stressLedger) add(queue string, ids []string, key, via string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, id := range ids {
		l.jobs[id] = &stressJobRec{queue: queue, key: key, via: via}
		l.byQueue[queue] = append(l.byQueue[queue], id)
	}
	l.counts["sent"] += len(ids)
}

func (l *stressLedger) count(name string, n int) {
	l.mu.Lock()
	l.counts[name] += n
	l.mu.Unlock()
}

func (l *stressLedger) problem(format string, args ...any) {
	l.mu.Lock()
	l.problems = append(l.problems, fmt.Sprintf(format, args...))
	l.mu.Unlock()
}

func (l *stressLedger) markOps(ids []string, op string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, id := range ids {
		l.ops[id] = append(l.ops[id], op)
	}
}

func (l *stressLedger) hadOp(id, op string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Contains(l.ops[id], op)
}

func (l *stressLedger) settle(s *stressSettleRec) {
	l.mu.Lock()
	l.settles = append(l.settles, s)
	l.mu.Unlock()
}

// pick returns up to n random ids the test created in queue.
func (l *stressLedger) pick(rng *mrand.Rand, queue string, n int) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	ids := l.byQueue[queue]
	if len(ids) == 0 {
		return nil
	}
	var out []string
	for range n {
		// Recent jobs are more likely to be queued or active, where an op does something.
		i := len(ids) - 1 - rng.IntN(min(len(ids), 200))
		if !slices.Contains(out, ids[i]) {
			out = append(out, ids[i])
		}
	}
	return out
}

// ---------------------------------------------------------------------------------------------
// Workers

// startWorkers starts each client's Work calls on every queue.
func (w *stressWorld) startWorkers() {
	rng := mrand.New(mrand.NewPCG(w.cfg.seed, 0x574f524b))
	for ci, c := range w.clients {
		for _, q := range w.cfg.queues {
			calls := 1
			if w.cfg.long || rng.IntN(3) == 0 {
				calls = 1 + rng.IntN(2)
			}
			for range calls {
				opts := WorkOptions{
					BatchSize:        1 + rng.IntN(3),
					LocalConcurrency: 1 + rng.IntN(4),
					PollingInterval:  time.Duration(100+rng.IntN(200)) * time.Millisecond,
					IncludeMetadata:  rng.IntN(2) == 0,
				}
				if q.heartbeat {
					opts.HeartbeatRefresh = time.Duration(80+rng.IntN(150)) * time.Millisecond
				}
				switch q.groupMode {
				case stressGroupsGlobal:
					opts.GroupConcurrency = q.limit
				case stressGroupsLocal:
					opts.LocalGroupConcurrency = q.limit
					opts.LocalConcurrency = max(opts.LocalConcurrency, maxLimit(q.limit)+rng.IntN(2))
				}
				wk := &stressWork{index: len(w.works), client: ci, queue: q, opts: opts}
				id, err := c.Work(bg, q.name, w.handler(wk), opts)
				if err != nil {
					w.t.Fatalf("Work %s: %v", q.name, err)
				}
				wk.id = id
				w.works = append(w.works, wk)
			}
		}
	}
	w.counts["work_calls"] = len(w.works)
}

func maxLimit(g *GroupLimit) int {
	m := g.Default
	for _, l := range g.Tiers {
		m = max(m, l)
	}
	return m
}

// modeAt is what a job's handler does on this attempt.
func modeAt(q *stressQueue, j *Job) string {
	if q.name == "s.dlq" {
		return stressOK
	}
	var p stressPayload
	if err := j.Unmarshal(&p); err != nil || p.M == "" {
		return stressOK
	}
	if p.M == stressFailAll || j.RetryCount == 0 {
		return p.M
	}
	return stressOK
}

// modeRank orders behaviours for a batch: the batch does what its most disruptive job asks.
var modeRank = map[string]int{stressOK: 0, stressFail1: 1, stressFailAll: 1, stressPanic1: 2, stressWait1: 3, stressSlow1: 4, stressLate1: 5}

func (w *stressWorld) handler(wk *stressWork) WorkHandler {
	c := w.clients[wk.client]
	q := wk.queue
	return func(ctx context.Context, jobs []*Job) error {
		r := w.tr.begin(wk.client, wk.index, q, jobs)
		defer w.tr.finish(r)
		return w.behave(ctx, c, q, r, jobs)
	}
}

// behave runs a batch the way its jobs' payloads say.
func (w *stressWorld) behave(ctx context.Context, c *Client, q *stressQueue, r *stressRun, jobs []*Job) error {
	mode := stressOK
	timeout := time.Second
	for _, j := range jobs {
		timeout = max(timeout, j.ExpireIn)
		if m := modeAt(q, j); modeRank[m] > modeRank[mode] {
			mode = m
		}
	}
	past := timeout + time.Duration(150+mrand.IntN(500))*time.Millisecond
	switch mode {
	case stressFail1, stressFailAll:
		return fmt.Errorf("stress fail %s", r.tag)
	case stressPanic1:
		panic("stress panic " + r.tag)
	case stressWait1:
		<-ctx.Done()
		return fmt.Errorf("stress wait %s: %w", r.tag, context.Cause(ctx))
	case stressSlow1:
		time.Sleep(past)
	case stressLate1:
		time.Sleep(past)
		w.lateSettle(c, q, jobs)
	default:
		d := time.Duration(mrand.IntN(12)) * time.Millisecond
		if slices.ContainsFunc(jobs, longRetry) {
			// A retry that runs a while, so a stale worker's late settle meets a live claim.
			d = time.Duration(200+mrand.IntN(500)) * time.Millisecond
		}
		sleepCtx(ctx, d)
	}
	if err := SetOutput(ctx, map[string]string{"run": r.tag}); err != nil {
		w.ledger.problem("SetOutput: %v", err)
	}
	return nil
}

// lateSettle completes a handler's jobs by hand after their expiry, as a worker that lost track of
// time would. The worker failed them at its timeout, so a fenced complete must settle nothing,
// unless that fail has not run yet; either way the audit must agree with what it reports.
func (w *stressWorld) lateSettle(c *Client, q *stressQueue, jobs []*Job) {
	tag := w.ledger.tag("l")
	rec := &stressSettleRec{tag: tag, kind: "complete", fenced: true, queue: q.name}
	for _, j := range jobs {
		rec.ids = append(rec.ids, j.ID)
		rec.attempts = append(rec.attempts, j.RetryCount)
	}
	res, err := c.Complete(bg, q.name, jobs, map[string]string{"by": tag}, CompleteOptions{})
	rec.settled, rec.err = res.Settled, err
	w.ledger.settle(rec)
	if err != nil && !errors.Is(err, ErrNotSettled) {
		w.ledger.problem("late complete %s: %v", q.name, err)
	}
	w.ledger.count("late_settles", 1)
	if len(res.Settled) > 0 {
		w.ledger.count("late_settles_won", len(res.Settled))
	}
}

// ---------------------------------------------------------------------------------------------
// Load

// runLoad runs producers, operations, manual fetchers, maintenance and the sampler for the round's
// load time, and waits for them.
func (w *stressWorld) runLoad() {
	ctx, cancel := context.WithTimeout(bg, w.cfg.load)
	defer cancel()
	var wg sync.WaitGroup
	for ci := range w.clients {
		for p := range 2 {
			rng := mrand.New(mrand.NewPCG(w.cfg.seed, uint64(1000+ci*10+p)))
			wg.Go(func() { w.producer(ctx, ci, rng) })
		}
		fifoRNG := mrand.New(mrand.NewPCG(w.cfg.seed, uint64(2000+ci)))
		wg.Go(func() { w.fifoProducer(ctx, ci, fifoRNG) })
		fetchRNG := mrand.New(mrand.NewPCG(w.cfg.seed, uint64(3000+ci)))
		wg.Go(func() { w.manualFetcher(ctx, ci, fetchRNG) })
	}
	rng := mrand.New(mrand.NewPCG(w.cfg.seed, 4000))
	wg.Go(func() { w.maintenance(ctx, rng) })
	wg.Go(func() { w.watchBacklog(ctx) })
	samplerCtx, stopSampler := context.WithCancel(bg)
	var sampler sync.WaitGroup
	sampler.Go(func() { w.sample(samplerCtx) })
	wg.Wait()
	// The sampler goes on through the drain, while the backlog is worked off.
	w.stopSampler = func() {
		stopSampler()
		sampler.Wait()
	}
}

// Producers hold off a queue with this many queued jobs, or a key_strict_fifo key with
// stressKeyBacklog, so a round of any length drains in a bounded time.
const (
	stressQueueBacklog = 80
	stressKeyBacklog   = 6
)

// watchBacklog reads the queued, unblocked jobs per queue and per queue and key until ctx ends.
func (w *stressWorld) watchBacklog(ctx context.Context) {
	for ctx.Err() == nil {
		rows, err := w.pool.Query(bg, `SELECT name, coalesce(singleton_key, ''), count(*)::int FROM `+w.schema+`.job
			WHERE state < 'active' AND NOT blocked GROUP BY 1, 2`)
		var name, key string
		var n int
		m := map[string]int{}
		if err == nil {
			_, err = pgx.ForEachRow(rows, []any{&name, &key, &n}, func() error {
				m[name] += n
				m[name+"/"+key] += n
				return nil
			})
		}
		if err != nil {
			if ctx.Err() == nil {
				w.ledger.problem("read backlog: %v", err)
			}
			return
		}
		w.backlogMu.Lock()
		w.backlog = m
		w.backlogMu.Unlock()
		sleepCtx(ctx, 200*time.Millisecond)
	}
}

// full says producers should hold off queue, or the key of a key_strict_fifo queue when key is set.
func (w *stressWorld) full(queue, key string) bool {
	w.backlogMu.Lock()
	defer w.backlogMu.Unlock()
	full := w.backlog[queue] >= stressQueueBacklog
	if key != "" {
		full = w.backlog[queue+"/"+key] >= stressKeyBacklog
	}
	if full {
		w.ledger.count("held_off", 1)
	}
	return full
}

func sleepCtx(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
	}
}

// fedQueues are the queues the general producers send to, by weight.
func (w *stressWorld) pickFed(rng *mrand.Rand) *stressQueue {
	weights := map[string]int{"s.std": 20, "s.grp": 10, "s.lgrp": 10, "s.hb": 10, "s.short": 8, "s.excl": 8, "s.stately": 6, "s.single": 6}
	total := 0
	for _, q := range w.cfg.queues {
		if q.fed {
			total += weights[q.name]
		}
	}
	n := rng.IntN(total)
	for _, q := range w.cfg.queues {
		if !q.fed {
			continue
		}
		if n < weights[q.name] {
			return q
		}
		n -= weights[q.name]
	}
	return w.cfg.queue("s.std")
}

var stressTiers = []string{"", "", "gold"}

// jobFor builds a job for q: its payload, key, group and options.
func (w *stressWorld) jobFor(rng *mrand.Rand, q *stressQueue) (JobInsert, string) {
	key := ""
	if q.keyed() {
		key = fmt.Sprintf("k%d", rng.IntN(q.keys))
	}
	n := w.ledger.tagN()
	ji := JobInsert{Data: stressPayload{M: q.pickMode(rng), K: key, N: n}, SingletonKey: key}
	if q.priorities && rng.IntN(3) == 0 {
		ji.Priority = rng.IntN(5)
	}
	if q.groups > 0 && rng.IntN(5) > 0 {
		ji.Group = &Group{ID: fmt.Sprintf("g%d", rng.IntN(q.groups)), Tier: stressTiers[rng.IntN(len(stressTiers))]}
	}
	if q.policy != PolicyKeyStrictFIFO && rng.IntN(8) == 0 {
		ji.StartAfter = time.Duration(100+rng.IntN(1200)) * time.Millisecond
	}
	switch rng.IntN(10) {
	case 0:
		ji.RetryLimit = Ptr(rng.IntN(3))
	case 1:
		ji.RetryDelay = Ptr(time.Duration(rng.IntN(2)) * time.Second)
		ji.RetryBackoff = Ptr(rng.IntN(2) == 0)
		if *ji.RetryBackoff {
			ji.RetryDelayMax = Ptr(time.Duration(1+rng.IntN(2)) * time.Second)
		}
	case 2:
		ji.ExpireIn = time.Duration(1+rng.IntN(2)) * time.Second
	}
	return ji, key
}

func (l *stressLedger) tagN() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.tags++
	return l.tags
}

func sendOptions(ji JobInsert) SendOptions {
	return SendOptions{
		Priority: ji.Priority, StartAfter: ji.StartAfter, SingletonKey: ji.SingletonKey, Group: ji.Group,
		RetryLimit: ji.RetryLimit, RetryDelay: ji.RetryDelay, RetryBackoff: ji.RetryBackoff,
		RetryDelayMax: ji.RetryDelayMax, ExpireIn: ji.ExpireIn,
	}
}

// producer runs random operations until ctx ends.
func (w *stressWorld) producer(ctx context.Context, ci int, rng *mrand.Rand) {
	c := w.clients[ci]
	ops := []struct {
		weight int
		run    func()
	}{
		{30, func() { w.opSend(c, rng) }},
		{10, func() { w.opInsert(c, rng) }},
		{10, func() { w.opTxSend(c, rng) }},
		{6, func() { w.opUpsert(c, rng) }},
		{6, func() { w.opUpdate(c, rng) }},
		{5, func() { w.opPublish(c, rng) }},
		{7, func() { w.opFlow(c, rng) }},
		{4, func() { w.opByID(c, rng, "cancel") }},
		{2, func() { w.opByID(c, rng, "resume") }},
		{2, func() { w.opByID(c, rng, "retry") }},
		{2, func() { w.opByID(c, rng, "delete") }},
		{1, func() { w.opByID(c, rng, "complete") }},
		{1, func() { w.opByID(c, rng, "fail") }},
	}
	total := 0
	for _, o := range ops {
		total += o.weight
	}
	for ctx.Err() == nil {
		n := rng.IntN(total)
		for _, o := range ops {
			if n < o.weight {
				o.run()
				break
			}
			n -= o.weight
		}
		sleepCtx(ctx, time.Duration(4+rng.IntN(12))*time.Millisecond)
	}
}

func (w *stressWorld) opSend(c *Client, rng *mrand.Rand) {
	q := w.pickFed(rng)
	if w.full(q.name, "") {
		return
	}
	ji, key := w.jobFor(rng, q)
	id, err := c.Send(bg, q.name, ji.Data, sendOptions(ji))
	w.sent(q, "send", key, err, id)
}

// sent records the outcome of a send on abay's own pool.
func (w *stressWorld) sent(q *stressQueue, via, key string, err error, ids ...string) {
	if err != nil {
		w.ledger.problem("%s %s: %v", via, q.name, err)
		return
	}
	var kept []string
	for _, id := range ids {
		if id != "" {
			kept = append(kept, id)
		}
	}
	w.ledger.add(q.name, kept, key, via)
	if len(kept) < len(ids) {
		w.ledger.count("dropped", len(ids)-len(kept))
	}
}

func (w *stressWorld) opInsert(c *Client, rng *mrand.Rand) {
	q := w.pickFed(rng)
	if w.full(q.name, "") {
		return
	}
	recs := make([]JobInsert, 1+rng.IntN(6))
	for i := range recs {
		recs[i], _ = w.jobFor(rng, q)
	}
	ids, err := c.Insert(bg, q.name, recs, InsertOptions{})
	if err != nil {
		w.ledger.problem("insert %s: %v", q.name, err)
		return
	}
	w.ledger.add(q.name, ids, "", "insert")
	w.ledger.count("dropped", len(recs)-len(ids))
}

// opTxSend sends inside a caller's transaction that commits or rolls back.
func (w *stressWorld) opTxSend(c *Client, rng *mrand.Rand) {
	q := w.pickFed(rng)
	if w.full(q.name, "") {
		return
	}
	w.txSend(c, rng, q, rng.IntN(3) == 0, func() (JobInsert, string) { return w.jobFor(rng, q) })
}

func (w *stressWorld) txSend(c *Client, rng *mrand.Rand, q *stressQueue, rollback bool, next func() (JobInsert, string)) {
	tx, err := w.pool.Begin(bg)
	if err != nil {
		w.ledger.problem("begin: %v", err)
		return
	}
	defer func() { _ = tx.Rollback(bg) }()
	var ids []string
	for range 1 + rng.IntN(2) {
		ji, _ := next()
		opts := sendOptions(ji)
		opts.DB = tx
		id, err := c.Send(bg, q.name, ji.Data, opts)
		if err != nil && pgdb.SQLState(err) == pgdb.CodeDeadlockDetected {
			// Two transactions that each send to two keys of a policy queue, in opposite orders,
			// wait on each other's uncommitted index entries, and PostgreSQL aborts one. That is
			// the caller's transaction; nothing of it commits.
			_ = tx.Rollback(bg)
			w.ledger.mu.Lock()
			w.ledger.rolledBack = append(w.ledger.rolledBack, ids...)
			w.ledger.counts["tx_deadlocks"]++
			w.ledger.mu.Unlock()
			return
		}
		if err != nil {
			w.ledger.problem("tx send %s: %v", q.name, err)
			return
		}
		if id != "" {
			ids = append(ids, id)
		}
	}
	time.Sleep(time.Duration(rng.IntN(10)) * time.Millisecond)
	if rollback {
		if err := tx.Rollback(bg); err != nil {
			w.ledger.problem("rollback: %v", err)
		}
		w.ledger.mu.Lock()
		w.ledger.rolledBack = append(w.ledger.rolledBack, ids...)
		w.ledger.counts["rolled_back"] += len(ids)
		w.ledger.mu.Unlock()
		return
	}
	if err := tx.Commit(bg); err != nil {
		w.ledger.problem("commit: %v", err)
		return
	}
	w.ledger.add(q.name, ids, "", "tx")
}

// opUpsert upserts by key into a queue whose policy allows a queued job per key.
func (w *stressWorld) opUpsert(c *Client, rng *mrand.Rand) {
	names := []string{"s.std", "s.short", "s.excl"}
	q := w.cfg.queue(names[rng.IntN(len(names))])
	if w.full(q.name, "") {
		return
	}
	key := fmt.Sprintf("u%d", rng.IntN(3))
	if q.keyed() {
		key = fmt.Sprintf("k%d", rng.IntN(q.keys))
	}
	data := stressPayload{M: q.pickMode(rng), K: key, N: w.ledger.tagN()}
	opts := UpdateOptions{SingletonKey: key, Match: []JobMatch{MatchNewest, MatchOldest, MatchAll}[rng.IntN(3)]}
	if rng.IntN(2) == 0 {
		opts.Priority = Ptr(rng.IntN(5))
	}
	res, err := c.Upsert(bg, q.name, data, opts)
	if err != nil {
		w.ledger.problem("upsert %s: %v", q.name, err)
		return
	}
	if res.Inserted == 1 {
		w.ledger.add(q.name, res.Jobs, key, "upsert")
	}
	w.ledger.count("upserts", 1)
	w.ledger.count("upsert_updated", res.Updated)
}

// opUpdate edits a queued job by id: its priority, start time or group.
func (w *stressWorld) opUpdate(c *Client, rng *mrand.Rand) {
	q := w.pickFed(rng)
	ids := w.ledger.pick(rng, q.name, 1)
	if len(ids) == 0 {
		return
	}
	opts := UpdateOptions{ID: ids[0]}
	switch rng.IntN(3) {
	case 0:
		opts.Priority = Ptr(rng.IntN(5))
	case 1:
		opts.StartAfter = Ptr(time.Duration(rng.IntN(800)) * time.Millisecond)
	default:
		if q.groups > 0 {
			opts.Group = &Group{ID: fmt.Sprintf("g%d", rng.IntN(q.groups)), Tier: stressTiers[rng.IntN(len(stressTiers))]}
		} else {
			opts.RetryLimit = Ptr(rng.IntN(3))
		}
	}
	res, err := c.Update(bg, q.name, nil, opts)
	if err != nil {
		w.ledger.problem("update %s: %v", q.name, err)
		return
	}
	w.ledger.markOps(ids, "update")
	w.ledger.count("updated", res.Updated)
}

func (w *stressWorld) opPublish(c *Client, rng *mrand.Rand) {
	if slices.ContainsFunc(w.cfg.subscribers, func(q string) bool { return w.full(q, "") }) {
		return
	}
	key := fmt.Sprintf("k%d", rng.IntN(3))
	data := stressPayload{M: w.cfg.queue("s.std").pickMode(rng), K: key, N: w.ledger.tagN()}
	res, err := c.Publish(bg, w.cfg.event, data, SendOptions{SingletonKey: key})
	if err != nil {
		w.ledger.problem("publish: %v", err)
		return
	}
	for _, j := range res.Jobs {
		w.ledger.add(j.Queue, []string{j.ID}, key, "publish")
	}
	w.ledger.count("published", 1)
}

// opFlow creates two to four jobs in the flow queue with dependencies among them, sometimes on an
// existing job too, sometimes inside a caller's transaction.
func (w *stressWorld) opFlow(c *Client, rng *mrand.Rand) {
	q := w.cfg.queue("s.flow")
	if w.full(q.name, "") {
		return
	}
	n := 2 + rng.IntN(3)
	jobs := make([]FlowJob, n)
	for i := range jobs {
		jobs[i] = FlowJob{Key: fmt.Sprintf("j%d", i), Queue: q.name, Data: stressPayload{M: q.pickMode(rng), N: w.ledger.tagN()}}
		if i > 0 {
			for p := range i {
				if p == i-1 || rng.IntN(3) == 0 {
					jobs[i].DependsOn = append(jobs[i].DependsOn, fmt.Sprintf("j%d", p))
				}
			}
		}
	}
	var existing []string
	if rng.IntN(3) == 0 {
		existing = w.ledger.pick(rng, q.name, 1)
		for _, id := range existing {
			jobs[0].DependsOnJobs = append(jobs[0].DependsOnJobs, JobRef{Queue: q.name, ID: id})
		}
	}
	var tx pgx.Tx
	opts := FlowOptions{}
	rollback := false
	if rng.IntN(4) == 0 {
		var err error
		if tx, err = w.pool.Begin(bg); err != nil {
			w.ledger.problem("begin: %v", err)
			return
		}
		defer func() { _ = tx.Rollback(bg) }()
		opts.DB = tx
		rollback = rng.IntN(3) == 0
	}
	ids, err := c.Flow(bg, jobs, opts)
	if err == nil && tx != nil {
		if rollback {
			err = tx.Rollback(bg)
		} else {
			err = tx.Commit(bg)
		}
	}
	if err != nil {
		// A parent named by id must exist. One the test deleted is a fair refusal.
		if errors.Is(err, ErrInvalidArgument) && len(existing) > 0 && strings.Contains(err.Error(), "does not exist") {
			if w.ledger.hadOp(existing[0], "delete") {
				w.ledger.count("flow_parent_gone", 1)
				return
			}
			w.ledger.mu.Lock()
			w.ledger.counts["flow_parent_missing"]++
			w.ledger.flowMissing = append(w.ledger.flowMissing, existing[0])
			w.ledger.mu.Unlock()
			return
		}
		w.ledger.problem("flow: %v", err)
		return
	}
	if rollback {
		w.ledger.mu.Lock()
		for _, id := range ids {
			w.ledger.rolledBack = append(w.ledger.rolledBack, id)
		}
		w.ledger.counts["rolled_back"] += len(ids)
		w.ledger.mu.Unlock()
		return
	}
	all := make([]string, 0, len(ids))
	for _, j := range jobs {
		all = append(all, ids[j.Key])
	}
	w.ledger.add(q.name, all, "", "flow")
	w.ledger.mu.Lock()
	for _, j := range jobs {
		rec := stressFlowRec{child: ids[j.Key]}
		for _, p := range j.DependsOn {
			rec.parents = append(rec.parents, ids[p])
		}
		for _, p := range j.DependsOnJobs {
			rec.parents = append(rec.parents, p.ID)
		}
		if len(rec.parents) > 0 {
			w.ledger.flows = append(w.ledger.flows, rec)
		}
	}
	w.ledger.counts["flows"]++
	w.ledger.mu.Unlock()
}

// opByID runs an unfenced operation on random jobs of a random queue.
func (w *stressWorld) opByID(c *Client, rng *mrand.Rand, op string) {
	q := w.cfg.queues[rng.IntN(len(w.cfg.queues))]
	ids := w.ledger.pick(rng, q.name, 1+rng.IntN(3))
	if len(ids) == 0 {
		return
	}
	w.ledger.markOps(ids, op)
	var res SettleResult
	var err error
	rec := &stressSettleRec{kind: op, queue: q.name, ids: ids}
	switch op {
	case "cancel":
		res, err = c.CancelByID(bg, q.name, ids, SettleOptions{})
	case "resume":
		res, err = c.Resume(bg, q.name, ids, SettleOptions{})
	case "retry":
		res, err = c.Retry(bg, q.name, ids, SettleOptions{})
	case "delete":
		res, err = c.DeleteJobByID(bg, q.name, ids, SettleOptions{})
	case "complete":
		rec.tag = w.ledger.tag("o")
		res, err = c.CompleteByID(bg, q.name, ids, map[string]string{"by": rec.tag}, CompleteOptions{})
	case "fail":
		rec.tag = w.ledger.tag("o")
		res, err = c.FailByID(bg, q.name, ids, errors.New("stress fail by id "+rec.tag), SettleOptions{})
	}
	rec.settled, rec.err = res.Settled, err
	if err != nil && !errors.Is(err, ErrNotSettled) && !isUniqueViolation(err) {
		w.ledger.problem("%s by id %s: %v", op, q.name, err)
	}
	if err != nil && isUniqueViolation(err) {
		// Resume and Retry into a key whose policy slot is taken are refused (documented).
		w.ledger.count(op+"_refused", 1)
	}
	if rec.tag != "" {
		w.ledger.settle(rec)
	}
	w.ledger.count(op+"_by_id", res.Affected)
}

// fifoProducer sends the jobs of the key_strict_fifo keys this client owns, one send after another
// per key, so creation order is commit order. Now and then it retries or deletes a failed job that
// blocks one of its keys.
func (w *stressWorld) fifoProducer(ctx context.Context, ci int, rng *mrand.Rand) {
	c := w.clients[ci]
	q := w.cfg.queue("s.fifo")
	var keys []string
	for k := range q.keys {
		if k%len(w.clients) == ci {
			keys = append(keys, fmt.Sprintf("k%d", k))
		}
	}
	if len(keys) == 0 {
		return
	}
	for ctx.Err() == nil {
		key := keys[rng.IntN(len(keys))]
		next := func() (JobInsert, string) {
			ji := JobInsert{Data: stressPayload{M: q.pickMode(rng), K: key, N: w.ledger.tagN()}, SingletonKey: key}
			if rng.IntN(2) == 0 {
				ji.Priority = rng.IntN(5)
			}
			return ji, key
		}
		switch n := rng.IntN(10); {
		case n < 9 && w.full(q.name, key):
		case n < 6:
			ji, _ := next()
			id, err := c.Send(bg, q.name, ji.Data, sendOptions(ji))
			w.sent(q, "send", key, err, id)
		case n < 8:
			recs := make([]JobInsert, 1+rng.IntN(3))
			for i := range recs {
				recs[i], _ = next()
			}
			ids, err := c.Insert(bg, q.name, recs, InsertOptions{})
			w.sent(q, "insert", key, err, ids...)
		case n < 9:
			w.txSend(c, rng, q, rng.IntN(3) == 0, next)
		default:
			w.unblockFIFO(c, rng, q, key)
		}
		sleepCtx(ctx, time.Duration(40+rng.IntN(80))*time.Millisecond)
	}
}

func (w *stressWorld) unblockFIFO(c *Client, rng *mrand.Rand, q *stressQueue, key string) {
	var ids []string
	rows, err := w.pool.Query(bg, `SELECT id::text FROM `+w.schema+`.job WHERE name = $1 AND singleton_key = $2 AND state = 'failed'`, q.name, key)
	if err == nil {
		ids, err = pgx.CollectRows(rows, pgx.RowTo[string])
	}
	if err != nil {
		w.ledger.problem("read failed fifo jobs: %v", err)
		return
	}
	if len(ids) == 0 {
		return
	}
	if rng.IntN(2) == 0 {
		w.ledger.markOps(ids, "retry")
		res, err := c.Retry(bg, q.name, ids, SettleOptions{})
		if err != nil && !errors.Is(err, ErrNotSettled) {
			w.ledger.problem("retry fifo: %v", err)
		}
		w.ledger.count("retry_by_id", res.Affected)
		return
	}
	w.ledger.markOps(ids, "delete")
	res, err := c.DeleteJobByID(bg, q.name, ids, SettleOptions{})
	if err != nil && !errors.Is(err, ErrNotSettled) {
		w.ledger.problem("delete fifo: %v", err)
	}
	w.ledger.count("delete_by_id", res.Affected)
}

// manualFetcher fetches by hand and settles with the fenced calls, sometimes only after the jobs
// expired.
func (w *stressWorld) manualFetcher(ctx context.Context, ci int, rng *mrand.Rand) {
	c := w.clients[ci]
	var queues []*stressQueue
	for _, q := range w.cfg.queues {
		if q.groupMode != stressGroupsLocal {
			queues = append(queues, q)
		}
	}
	for ctx.Err() == nil {
		q := queues[rng.IntN(len(queues))]
		opts := FetchOptions{BatchSize: 1 + rng.IntN(3), IncludeMetadata: rng.IntN(2) == 0}
		if q.groupMode == stressGroupsGlobal {
			opts.GroupConcurrency = q.limit
		}
		jobs, err := c.Fetch(bg, q.name, opts)
		if err != nil {
			w.ledger.problem("fetch %s: %v", q.name, err)
			sleepCtx(ctx, 50*time.Millisecond)
			continue
		}
		if len(jobs) == 0 {
			sleepCtx(ctx, time.Duration(20+rng.IntN(40))*time.Millisecond)
			continue
		}
		r := w.tr.begin(ci, -1, q, jobs)
		expire := time.Second
		for _, j := range jobs {
			expire = max(expire, j.ExpireIn)
		}
		deadline, _ := ctx.Deadline()
		late := rng.IntN(100) < 12 && time.Until(deadline) > expire+time.Second
		if late {
			time.Sleep(expire + time.Duration(100+rng.IntN(800))*time.Millisecond)
			w.ledger.count("manual_late", 1)
		} else {
			time.Sleep(time.Duration(rng.IntN(20)) * time.Millisecond)
		}
		rec := &stressSettleRec{fenced: true, queue: q.name}
		for _, j := range jobs {
			rec.ids = append(rec.ids, j.ID)
			rec.attempts = append(rec.attempts, j.RetryCount)
		}
		var res SettleResult
		kind := rng.IntN(100)
		if kind >= 88 {
			// A touch first: it must find the claim exactly when the complete does.
			tres, terr := c.Touch(bg, q.name, jobs, SettleOptions{})
			if terr != nil && !errors.Is(terr, ErrNotSettled) {
				w.ledger.problem("touch %s: %v", q.name, terr)
			}
			w.ledger.settle(&stressSettleRec{kind: "touch", fenced: true, queue: q.name, ids: rec.ids, attempts: rec.attempts, settled: tres.Settled, err: terr})
		}
		w.tr.finish(r)
		switch {
		case kind < 55 || kind >= 88:
			rec.kind, rec.tag = "complete", r.tag
			res, err = c.Complete(bg, q.name, jobs, map[string]string{"run": r.tag}, CompleteOptions{})
		case kind < 76:
			rec.kind, rec.tag = "fail", r.tag
			res, err = c.Fail(bg, q.name, jobs, errors.New("stress manual fail "+r.tag), SettleOptions{})
		case kind < 82:
			rec.kind = "cancel"
			res, err = c.Cancel(bg, q.name, jobs, SettleOptions{})
		default:
			rec.kind = "delete"
			res, err = c.DeleteJob(bg, q.name, jobs, SettleOptions{})
		}
		rec.settled, rec.err = res.Settled, err
		if err != nil && !errors.Is(err, ErrNotSettled) {
			w.ledger.problem("manual %s %s: %v", rec.kind, q.name, err)
		}
		w.tr.mu.Lock()
		r.manualSettled = map[string]bool{}
		for _, id := range res.Settled {
			r.manualSettled[id] = true
		}
		w.tr.mu.Unlock()
		w.ledger.settle(rec)
		w.ledger.count("manual_fetched", len(jobs))
	}
}

// maintenance runs supervise passes from every client at once, pauses and resumes queues and
// changes queue settings while the workers run.
func (w *stressWorld) maintenance(ctx context.Context, rng *mrand.Rand) {
	for ctx.Err() == nil {
		switch n := rng.IntN(10); {
		case n < 5:
			// Every client at once, over every queue or over a few.
			var names []string
			if rng.IntN(2) == 0 {
				for _, q := range w.cfg.queues {
					if rng.IntN(2) == 0 {
						names = append(names, q.name)
					}
				}
			}
			var wg sync.WaitGroup
			for _, c := range w.clients {
				wg.Go(func() {
					if err := c.Supervise(bg, names...); err != nil {
						w.ledger.problem("supervise: %v", err)
					}
				})
			}
			wg.Wait()
			w.ledger.count("supervise_passes", len(w.clients))
		case n < 7:
			q := w.cfg.queues[rng.IntN(len(w.cfg.queues))]
			c := w.clients[rng.IntN(len(w.clients))]
			if err := c.PauseQueue(bg, q.name); err != nil {
				w.ledger.problem("pause: %v", err)
			}
			sleepCtx(ctx, time.Duration(100+rng.IntN(300))*time.Millisecond)
			if err := w.clients[rng.IntN(len(w.clients))].ResumeQueue(bg, q.name); err != nil {
				w.ledger.problem("resume queue: %v", err)
			}
			w.ledger.count("pauses", 1)
		default:
			q := w.cfg.queues[1+rng.IntN(len(w.cfg.queues)-1)]
			opts := UpdateQueueOptions{
				RetryLimit: Ptr(rng.IntN(3)),
				ExpireIn:   Ptr(time.Duration(1+rng.IntN(2)) * time.Second),
				RetryDelay: Ptr(time.Duration(rng.IntN(2)) * time.Second),
			}
			if rng.IntN(3) == 0 {
				opts.Notify = Ptr(rng.IntN(2) == 0)
			}
			if err := w.clients[rng.IntN(len(w.clients))].UpdateQueue(bg, q.name, opts); err != nil {
				w.ledger.problem("update queue: %v", err)
			}
			w.ledger.count("queue_updates", 1)
		}
		sleepCtx(ctx, time.Duration(50+rng.IntN(200))*time.Millisecond)
	}
}

// drain resumes every queue and waits until no job is active, none is ready to run, no completed
// flow parent waits to be passed on and no handler is in flight. A job that waits behind a failed
// job of its key_strict_fifo key, or a flow child whose parent did not complete, stays queued by
// design; check accounts for them.
func (w *stressWorld) drain() {
	for _, q := range w.cfg.queues {
		if err := w.clients[0].ResumeQueue(bg, q.name); err != nil {
			w.t.Errorf("resume queue %s: %v", q.name, err)
		}
	}
	s := w.schema
	busy := `
    SELECT name, count(*)::int FROM ` + s + `.job j
    WHERE j.state = 'active'
      OR (j.state = 'completed' AND j.blocking)
      OR (j.state < 'active' AND NOT j.blocked
        AND NOT (j.policy = 'key_strict_fifo' AND EXISTS (
          SELECT 1 FROM ` + s + `.job f
          WHERE f.name = j.name AND f.singleton_key = j.singleton_key AND f.state = 'failed' AND f.policy = 'key_strict_fifo')))
    GROUP BY name`
	began := time.Now()
	deadline := began.Add(eventually)
	lastBusy := map[string]time.Duration{}
	for {
		rows, err := w.pool.Query(bg, busy)
		left := 0
		if err == nil {
			var name string
			var n int
			_, err = pgx.ForEachRow(rows, []any{&name, &n}, func() error {
				left += n
				if _, seen := lastBusy[name]; !seen && time.Since(began) < 100*time.Millisecond {
					w.counts["backlog_"+name] = n
				}
				lastBusy[name] = time.Since(began)
				return nil
			})
		}
		if err != nil {
			w.t.Fatalf("drain: %v", err)
		}
		if left == 0 && w.tr.inFlight() == 0 {
			names := make([]string, 0, len(lastBusy))
			for name := range lastBusy {
				names = append(names, name)
			}
			slices.SortFunc(names, func(a, b string) int { return int(lastBusy[b] - lastBusy[a]) })
			var b strings.Builder
			for i, name := range names {
				if i == 3 {
					break
				}
				fmt.Fprintf(&b, " %s %s", name, lastBusy[name].Round(time.Millisecond))
			}
			w.t.Logf("drain: queues busy longest:%s", b.String())
			break
		}
		if time.Now().After(deadline) {
			w.reportStuck()
			w.t.Fatalf("drain: %d jobs still active, ready or unresolved and %d handlers in flight after %s", left, w.tr.inFlight(), eventually)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if w.stopSampler != nil {
		w.stopSampler()
	}
}

// reportStuck logs the jobs the drain waited for in vain.
func (w *stressWorld) reportStuck() {
	rows, err := w.pool.Query(bg, `
    SELECT name, id::text, state::text, blocked, blocking, COALESCE(singleton_key, ''), COALESCE(group_id, ''),
      round(extract(epoch from start_after - now())::numeric, 2)::text, retry_count
    FROM `+w.schema+`.job WHERE state = 'active' OR (state < 'active' AND NOT blocked) OR (state = 'completed' AND blocking)
    ORDER BY name, created_on LIMIT 40`)
	if err != nil {
		w.t.Logf("stuck jobs: %v", err)
		return
	}
	defer rows.Close()
	for rows.Next() {
		var name, id, state, key, group, due string
		var blocked, blocking bool
		var rc int
		if err := rows.Scan(&name, &id, &state, &blocked, &blocking, &key, &group, &due, &rc); err != nil {
			w.t.Logf("stuck jobs: %v", err)
			return
		}
		w.t.Logf("stuck: %s %s %s rc=%d blocked=%v blocking=%v key=%q group=%q due_in=%ss", name, id, state, rc, blocked, blocking, key, group, due)
	}
}

func isUniqueViolation(err error) bool { return pgdb.IsUniqueViolation(err) }
