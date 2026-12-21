package abay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime/debug"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dagimg-dot/abay/internal/pgdb"
	"github.com/dagimg-dot/abay/internal/plans"
)

// dueSlack is added to a next-due timer so it fires after the job's start_after by the database's
// clock, not a hair before it.
const dueSlack = 5 * time.Millisecond

// maxErrorBackoff caps the wait after repeated fetch failures (abay choice, the same cap as the
// listener's and Start's retry backoff).
const maxErrorBackoff = 30 * time.Second

// worker is one fetch-handle-settle loop. It never fetches while a batch is being handled, so it
// runs at most one batch at a time.
type worker struct {
	id, workID, queue string

	c       *Client
	m       *workerManager
	gen     *workerGen
	spec    workSpec
	handler WorkHandler
	// local counts the running jobs of each group across the workers of this Work call, with
	// LocalGroupConcurrency; nil without.
	local *localGroups

	// wake makes the next sleep end at once (pg-boss's beenNotified). hint carries a due time in
	// hintAt for the next-due timer.
	wake   chan struct{}
	hint   chan struct{}
	hintMu sync.Mutex
	hintAt time.Time

	stopCh   chan struct{}
	stopOnce sync.Once
	done     chan struct{}

	// opts are the options of the Work call, createdOn when it made the worker, and stats what the
	// worker did last, for WipData and the instance registry's heartbeat.
	opts      WorkOptions
	createdOn time.Time
	stats     workerStats
}

// workerStats is what WipData and the registry report of a worker (pg-boss worker.ts toWipData): the
// jobs in hand and when it last fetched, took up a batch, finished one and failed a fetch, as Unix
// nanoseconds, 0 for never, and how many nanoseconds the last finished batch took. The worker writes
// them while others read them, so they are atomic.
type workerStats struct {
	active                                   atomic.Int64
	fetchedOn, startedOn, endedOn, erroredOn atomic.Int64
	duration                                 atomic.Int64
}

// notify is a non-blocking wake-up.
func (w *worker) notify() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// dueHint records that a job becomes due at at, for the next-due timer.
func (w *worker) dueHint(at time.Time) {
	w.hintMu.Lock()
	if w.hintAt.IsZero() || at.Before(w.hintAt) {
		w.hintAt = at
	}
	w.hintMu.Unlock()
	select {
	case w.hint <- struct{}{}:
	default:
	}
}

func (w *worker) takeHint() (time.Time, bool) {
	w.hintMu.Lock()
	defer w.hintMu.Unlock()
	at := w.hintAt
	w.hintAt = time.Time{}
	return at, !at.IsZero()
}

// clearWakeups drops the wake-ups and hints received so far. It runs right before a fetch, which
// covers everything committed before it.
func (w *worker) clearWakeups() {
	select {
	case <-w.wake:
	default:
	}
	select {
	case <-w.hint:
	default:
	}
	w.takeHint()
}

func (w *worker) signalStop() { w.stopOnce.Do(func() { close(w.stopCh) }) }

func (w *worker) stopping() bool {
	select {
	case <-w.stopCh:
		return true
	default:
		return false
	}
}

// run is the worker's loop: fetch, handle, settle, then fetch again at once when the batch was
// full, or sleep until a wake-up, the next-due timer or the polling interval.
func (w *worker) run() {
	defer func() {
		w.gen.remove(w)
		close(w.done)
		w.gen.wg.Done()
	}()
	failures := 0
	for !w.stopping() {
		started := time.Now()
		w.clearWakeups()
		jobs, err := w.fetch()
		if err != nil {
			w.stats.erroredOn.Store(time.Now().UnixNano())
			if w.fetchFailed(err) {
				return
			}
			failures++
			w.sleep(time.Now().Add(errorBackoff(w.spec.polling, failures)), time.Time{})
			continue
		}
		failures = 0
		fetched := time.Now()
		w.stats.fetchedOn.Store(fetched.UnixNano())
		handled := jobs
		if len(jobs) > 0 {
			w.stats.startedOn.Store(fetched.UnixNano())
			w.stats.active.Store(int64(len(jobs)))
			if w.gen.graceExpired() {
				// The claim landed after Stop's grace ended (pg-boss #951): fail it rather than leave
				// it active until it expires.
				w.settle(nil, settleFail, jobs, shutdownPendingOutput)
				return
			}
			if w.local != nil {
				handled = w.startLocal(jobs)
				if len(handled) > 0 && w.gen.graceExpired() {
					// Stop's grace ended while the jobs past a local group limit went back: fail the
					// rest rather than start a handler Stop no longer waits for.
					w.settle(nil, settleFail, handled, shutdownPendingOutput)
					w.local.end(handled)
					return
				}
			}
			if len(handled) > 0 {
				w.process(handled)
			}
			if w.local != nil && w.local.end(handled) {
				// A group slot of this Work call is free again: its other workers may skip that
				// group no longer (abay addition).
				w.m.notifyID(w.workID)
			}
			// The end is stored before active drops, so a reader that finds no jobs also finds when the
			// batch ended, and does not take a worker fresh from a long batch for one that stopped.
			w.stats.duration.Store(int64(time.Since(fetched)))
			w.stats.endedOn.Store(time.Now().UnixNano())
			w.stats.active.Store(0)
		}
		if w.stopping() {
			return
		}
		// Jobs given back to a local group limit do not count: a batch of them is no reason to fetch
		// again at once, and doing so would claim them again while their group is still busy.
		if len(handled) >= w.spec.fetch.limit {
			continue
		}
		pollAt := started.Add(w.interval())
		w.sleep(pollAt, w.nextDue())
	}
}

// fetchFailed handles a failed fetch and reports whether the worker must end.
func (w *worker) fetchFailed(err error) bool {
	if w.gen.rt.ctx.Err() != nil {
		return true // the runtime ended under a Stop that gave up waiting
	}
	if isQueueNotFound(err) {
		w.c.warn(Warning{
			Type:    WarningWorkerQueueDeleted,
			Message: fmt.Sprintf("queue %s no longer exists; worker %s stopped", w.queue, w.id),
			Data:    map[string]any{"type": WarningWorkerQueueDeleted, "queue": w.queue, "worker": w.id},
		})
		return true
	}
	if pgdb.IsUndefinedTable(err) || pgdb.IsCheckViolation(err) {
		// The queue's table changed under the cache (deleted or created again elsewhere); the next
		// fetch resolves it afresh, and finds it gone if it is.
		ctx, cancel := w.gen.opCtx()
		_ = w.c.reloadQueue(ctx, w.gen.rt, w.queue)
		cancel()
	}
	w.c.reportError(opError("work: fetch", w.queue, err))
	return false
}

// errorBackoff is the wait after the n-th fetch failure in a row: the polling interval, doubling,
// up to maxErrorBackoff (or the polling interval when that is longer).
func errorBackoff(polling time.Duration, n int) time.Duration {
	limit := max(polling, maxErrorBackoff)
	d := polling
	for i := 1; i < n && d < limit; i++ {
		d *= 2
	}
	return min(d, limit)
}

// interval is the polling interval now: the relaxed one while NOTIFY covers the queue.
func (w *worker) interval() time.Duration {
	if w.m.listening.Load() {
		if q, ok := w.gen.rt.queues.get(w.queue); ok && q.Notify {
			return w.spec.notifyPolling
		}
	}
	return w.spec.polling
}

// sleep waits until pollAt, until dueAt when that is earlier and set, until a wake-up or until
// the worker stops. A due hint that arrives meanwhile can move the wait earlier, never later.
func (w *worker) sleep(pollAt, dueAt time.Time) {
	target := pollAt
	if !dueAt.IsZero() && dueAt.Before(target) {
		target = dueAt
	}
	d := time.Until(target)
	if d <= 0 {
		return
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	for {
		select {
		case <-w.stopCh:
			return
		case <-w.wake:
			return
		case <-timer.C:
			return
		case <-w.hint:
			if at, ok := w.takeHint(); ok && at.Before(target) {
				target = at
				d := time.Until(target)
				if d <= 0 {
					return
				}
				timer.Reset(d)
			}
		}
	}
}

// fetch claims the next batch on the client's pool.
func (w *worker) fetch() ([]*Job, error) {
	if h := w.m.hooks.beforeFetch; h != nil {
		if err := h(w.queue); err != nil {
			return nil, err
		}
	}
	ctx, cancel := w.gen.opCtx()
	defer cancel()
	rt := w.gen.rt
	q, err := w.c.resolveQueue(ctx, rt, w.queue)
	if err != nil {
		return nil, err
	}
	spec := w.spec.fetch
	if w.local != nil {
		spec.ignoreGroups = w.local.saturated()
	}
	jobs, err := rt.fetchers.get(w.queue).fetch(ctx, w.c, rt, nil, q, spec)
	if h := w.m.hooks.afterFetch; h != nil {
		h(w.queue, jobs)
	}
	return jobs, err
}

// localGroups counts the jobs of each group that the handlers of one Work call with
// LocalGroupConcurrency are running. pg-boss keeps one such count per queue in the process
// (manager.ts #localGroupActive); abay keeps one per Work call, shared by its workers.
type localGroups struct {
	limit *groupSpec

	mu     sync.Mutex
	active map[string]int
}

func newLocalGroups(limit *groupSpec) *localGroups {
	return &localGroups{limit: limit, active: map[string]int{}}
}

// saturated returns the groups a fetch skips: those running as many jobs as the largest limit of
// any tier. A group below that may still have room for a job of a higher tier, which the fetch
// must be able to see (pg-boss #getGroupsAtLocalCapacity).
func (l *localGroups) saturated() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []string
	for g, n := range l.active {
		if n >= l.limit.max {
			out = append(out, g)
		}
	}
	return out
}

// start counts the jobs of a fetched batch that fit their group's limit, by their tier, and returns
// them with the jobs that have no group as allowed. The rest are excess (pg-boss
// #trackLocalGroupStart).
func (l *localGroups) start(jobs []*Job) (allowed, excess []*Job) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, j := range jobs {
		switch {
		case j.GroupID == "":
			allowed = append(allowed, j)
		case l.active[j.GroupID] < l.limit.limit(j.GroupTier):
			l.active[j.GroupID]++
			allowed = append(allowed, j)
		default:
			excess = append(excess, j)
		}
	}
	return allowed, excess
}

// add counts a job that runs past its group's limit: one the queue's policy would not take back.
func (l *localGroups) add(j *Job) {
	l.mu.Lock()
	l.active[j.GroupID]++
	l.mu.Unlock()
}

// end releases the jobs start or add counted, and reports whether any had a group.
func (l *localGroups) end(jobs []*Job) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	freed := false
	for _, j := range jobs {
		if j.GroupID == "" {
			continue
		}
		freed = true
		if l.active[j.GroupID] <= 1 {
			delete(l.active, j.GroupID)
		} else {
			l.active[j.GroupID]--
		}
	}
	return freed
}

// startLocal applies LocalGroupConcurrency to a fetched batch and returns the jobs to hand to the
// handler. Jobs past their group's limit go back to created without spending an attempt, before any
// handler sees them. A job the queue's policy refuses to take back runs anyway, as with
// GroupConcurrency. The give-back wakes no worker and sends no NOTIFY, as pg-boss's restore() does
// not: the jobs went back because this process is busy with their group, so waking its own workers
// would claim them again at once. Other processes find them at their next poll. When the give-back
// fails, its jobs are not run: the restore may have committed. They stay active until they expire
// if it did not.
func (w *worker) startLocal(jobs []*Job) []*Job {
	allowed, excess := w.local.start(jobs)
	if len(excess) == 0 {
		return allowed
	}
	ctx, cancel := w.gen.opCtx()
	defer cancel()
	rt := w.gen.rt
	q, err := w.c.resolveQueue(ctx, rt, w.queue)
	var given map[string]bool
	if err == nil {
		given, err = w.c.giveBack(ctx, rt.pool, false, q, excess)
	}
	if err != nil {
		w.c.reportError(opError("work: give back", w.queue, err))
		return allowed
	}
	for _, j := range excess {
		if !given[j.ID] {
			w.local.add(j)
			allowed = append(allowed, j)
		}
	}
	return allowed
}

// nextDue reads when the earliest deferred job of the queue becomes due (pg-boss #969), or the
// zero time when there is none or the read failed (the fetch reports database trouble).
func (w *worker) nextDue() time.Time {
	rt := w.gen.rt
	q, ok := rt.queues.get(w.queue)
	if !ok {
		return time.Time{}
	}
	ctx, cancel := w.gen.opCtx()
	defer cancel()
	var ms *float64
	if err := rt.pool.QueryRow(ctx, plans.NextDueDelay(w.c.cfg.schema, q.Table), w.queue).Scan(&ms); err != nil || ms == nil {
		return time.Time{}
	}
	return time.Now().Add(time.Duration(*ms*float64(time.Millisecond)) + dueSlack)
}

// batchKey is the context key holding a handler call's *batch.
type batchKey struct{}

// batch is one handler call and the claims it holds.
type batch struct {
	w    *worker
	jobs []*Job

	ctx    context.Context // the handler's context, carrying the batch
	cancel context.CancelCauseFunc
	// returned is closed when the handler has returned.
	returned chan struct{}
	jobCtx   map[*Job]context.Context
	jobEnd   map[*Job]context.CancelCauseFunc

	mu     sync.Mutex
	lost   map[*Job]bool
	output json.RawMessage
	// settled are the ids of the jobs the handler completed, failed, cancelled or deleted itself.
	settled map[string]bool
}

// noteHandlerSettle records the jobs a call made with a handler's ctx settled, so the worker does
// not report them as lost when it finds nothing left to settle. A ctx from elsewhere records nothing.
func noteHandlerSettle(ctx context.Context, kind settleKind, ids []string) {
	b, _ := ctx.Value(batchKey{}).(*batch)
	if b == nil || kind == settleTouch || len(ids) == 0 {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.settled == nil {
		b.settled = map[string]bool{}
	}
	for _, id := range ids {
		b.settled[id] = true
	}
}

// lostOf returns the ids the handler did not settle itself. b is nil before a handler runs.
func (b *batch) lostOf(ids []string) []string {
	if b == nil {
		return ids
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.DeleteFunc(slices.Clone(ids), func(id string) bool { return b.settled[id] })
}

// held returns the jobs whose claim no heartbeat has found gone.
func (b *batch) held() []*Job {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]*Job, 0, len(b.jobs))
	for _, j := range b.jobs {
		if !b.lost[j] {
			out = append(out, j)
		}
	}
	return out
}

// loseClaim cancels a job whose claim is gone, and the whole handler once no claim is left.
func (b *batch) loseClaim(j *Job) {
	b.mu.Lock()
	b.lost[j] = true
	all := len(b.lost) == len(b.jobs)
	b.mu.Unlock()
	b.jobEnd[j](ErrClaimLost)
	if all {
		b.cancel(ErrClaimLost)
	}
}

// failApart fails one job of the batch for good, fenced as the batch's settle is, and leaves it out
// of the batch: it is neither touched by heartbeats nor settled when the handler returns. A
// TypedQueue uses it for a job whose payload does not decode, before the handler runs; a retry
// would fail the same way, so the job skips its retries and goes to its dead letter queue.
func (b *batch) failApart(j *Job, output any) {
	b.mu.Lock()
	b.lost[j] = true
	b.mu.Unlock()
	b.w.settle(b, settleFailFinal, []*Job{j}, output)
}

func (b *batch) outputValue() any {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.output == nil {
		return nil
	}
	return b.output
}

// call runs the handler, turning a panic into a *PanicError.
func (b *batch) call() (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = &PanicError{Value: r, Stack: string(debug.Stack())}
		}
	}()
	return b.w.handler(b.ctx, b.jobs)
}

// process runs one batch through the handler and settles it.
func (w *worker) process(jobs []*Job) {
	timeout := time.Second
	for _, j := range jobs {
		timeout = max(timeout, j.ExpireIn)
	}
	base, cancel := context.WithCancelCause(context.Background())
	defer cancel(context.Canceled)
	hctx, cancelDeadline := context.WithDeadlineCause(base, time.Now().Add(timeout), ErrHandlerTimeout)
	defer cancelDeadline()
	b := &batch{
		w:        w,
		jobs:     jobs,
		cancel:   cancel,
		jobCtx:   make(map[*Job]context.Context, len(jobs)),
		jobEnd:   make(map[*Job]context.CancelCauseFunc, len(jobs)),
		lost:     map[*Job]bool{},
		returned: make(chan struct{}),
	}
	b.ctx = context.WithValue(hctx, batchKey{}, b)
	for _, j := range jobs {
		jc, end := context.WithCancelCause(b.ctx)
		b.jobCtx[j], b.jobEnd[j] = jc, end
		defer end(context.Canceled)
	}

	done := make(chan error, 1)
	go func() {
		err := b.call()
		close(b.returned)
		done <- err
	}()
	stopHeartbeat := w.startHeartbeat(b)

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	timedOut := func() error { return fmt.Errorf("handler execution exceeded %s", timeout) }
	// returned is the error a handler returned. The handler's deadline and timer expire at the same
	// moment, and the deadline, set first, can win: a handler that returns ctx.Err() then reaches
	// done before timer.C fires. Its jobs are failed with the timeout message all the same.
	returned := func(err error) error {
		if err != nil && errors.Is(context.Cause(hctx), ErrHandlerTimeout) {
			return timedOut()
		}
		return err
	}
	var herr error
	finished := false
	select {
	case herr = <-done:
		herr, finished = returned(herr), true
	case <-timer.C:
		herr = timedOut()
		cancel(ErrHandlerTimeout)
	case <-w.gen.grace:
		select {
		case herr = <-done:
			herr, finished = returned(herr), true
		default:
			// Stop's grace is over. The batch counts as cancelled by Stop from here, so a handler
			// still running when Stop gives up on it is named in its HandlersRunningError whatever
			// the database does.
			w.gen.cancelledByStop(b)
			// Fail what is held before cancelling, so the handler's own completion finds nothing
			// to settle. A database slow to answer (a touch in flight, or the fail itself) holds
			// the cancellation back for at most stopFailWait; the fail then finishes on its own.
			failed := make(chan struct{})
			go func() {
				defer close(failed)
				stopHeartbeat()
				if held := b.held(); len(held) > 0 {
					w.settle(b, settleFail, held, shutdownActiveOutput)
				}
			}()
			wait := time.NewTimer(stopFailWait)
			select {
			case <-failed:
			case <-wait.C:
			case <-w.gen.hard:
			}
			wait.Stop()
			cancel(ErrShutdown)
			// Wait for the handler to see its cancellation, until Stop gives up on it
			// (StopHandlerWait, or its context ends), then for the fail, which Stop's final budget
			// bounds.
			select {
			case <-done:
			case <-w.gen.hard:
			}
			<-failed
			return
		}
	}
	stopHeartbeat()

	if held := b.held(); len(held) > 0 {
		if herr == nil {
			w.settle(b, settleComplete, held, b.outputValue())
		} else {
			w.settle(b, settleFail, held, herr)
		}
	}
	if finished {
		return
	}
	select {
	case <-done:
		return
	default:
	}
	// The handler ignored its cancellation (pg-boss #555). Its jobs are failed, but this worker
	// fetches nothing until it returns, so LocalConcurrency stays a bound on running handlers and the
	// worker does not fetch the retry of the job it is still running. Stopping the worker ends the
	// wait.
	// Its jobs were failed, and a retry may already be another worker's, so the registry counts
	// none of them as this worker's (manager.ts #awaitHandlerOverrun).
	w.stats.active.Store(0)
	ids := jobIDList(jobs)
	w.c.warn(Warning{
		Type: WarningHandlerOverrun,
		Message: fmt.Sprintf("a handler on queue %s is still running after exceeding %s. Its jobs were failed and its "+
			"context cancelled, and this worker fetches nothing until it returns. Return when ctx is done.", w.queue, timeout),
		Data: map[string]any{
			"type": WarningHandlerOverrun, "instance": w.c.instanceID, "queue": w.queue, "worker": w.id, "jobs": ids,
			"expireInSeconds": int(timeout / time.Second),
		},
	})
	select {
	case <-done:
	case <-w.stopCh:
	case <-w.gen.hard:
	}
}

// startHeartbeat touches the batch's jobs while the handler runs when any of them has a Heartbeat,
// and cancels a job whose claim the touch finds gone (pg-boss #925). The returned function stops it:
// it cancels a touch in flight, so a database slow to answer cannot hold back the batch's complete
// or fail behind a touch nobody needs any more, and waits for the goroutine to end.
func (w *worker) startHeartbeat(b *batch) func() {
	var smallest time.Duration
	for _, j := range b.jobs {
		if j.Heartbeat != nil && *j.Heartbeat > 0 && (smallest == 0 || *j.Heartbeat < smallest) {
			smallest = *j.Heartbeat
		}
	}
	if smallest == 0 {
		return func() {}
	}
	every := w.spec.hbRefresh
	if every == 0 {
		every = smallest / 2
	}
	ctx, stop := context.WithCancel(w.gen.rt.ctx)
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		ticker := time.NewTicker(every)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			held := b.held()
			if len(held) == 0 {
				return
			}
			res, err := w.settleOnce(ctx, settleTouch, held, nil)
			if ctx.Err() != nil {
				// Stopped while the touch ran: its result is not needed, and a touch cut short says
				// nothing about the claims.
				return
			}
			if err != nil && !isNotSettled(err) {
				// A touch that could not run says nothing about the claims.
				w.c.reportError(opError("work: touch", w.queue, err))
				continue
			}
			touched := make(map[string]bool, len(res.Settled))
			for _, id := range res.Settled {
				touched[id] = true
			}
			for _, j := range held {
				if id, _ := plans.CanonicalUUID(j.ID); !touched[id] {
					b.loseClaim(j)
				}
			}
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() {
			stop()
			<-ended
		})
	}
}

func isNotSettled(err error) bool { return errors.Is(err, ErrNotSettled) }

// settle completes or fails jobs, fenced to their fetched attempt. A completion that cannot be
// stored, for example because the database rejects the output, fails the jobs with its error, so
// they are retried under their own settings instead of staying active until they expire (pg-boss
// manager.ts #processJobs). The errors go to OnError; jobs whose fail cannot be stored either are
// left to expire. b is the batch the jobs belong to, nil before its handler runs.
func (w *worker) settle(b *batch, kind settleKind, jobs []*Job, output any) {
	err := w.settleRetrying(b, kind, jobs, output, true)
	if err != nil && kind == settleComplete {
		// A completion that landed before its connection dropped leaves this fail nothing to do,
		// so a short count is no news.
		_ = w.settleRetrying(b, settleFail, jobs, err, false)
	}
}

// settleRetrying is one complete or fail. A transient failure is run again after each of
// m.settleDelays, which is safe only because the statement is fenced (pg-boss 12.40.0). Jobs left
// unsettled that the handler did not settle itself were re-claimed or expired, or something else
// settled them: a warning when warnShort is set, not a failure. The error of a settle that still
// fails goes to OnError and is returned.
func (w *worker) settleRetrying(b *batch, kind settleKind, jobs []*Job, output any, warnShort bool) error {
	op := settleOps[kind]
	for attempt := 0; ; attempt++ {
		res, err := w.settleOnce(w.gen.rt.ctx, kind, jobs, output)
		if err == nil {
			return nil
		}
		var ns *NotSettledError
		if errors.As(err, &ns) {
			// After a retry, a short count most likely means the first run landed before its
			// connection dropped.
			if missing := b.lostOf(ns.Missing); attempt == 0 && warnShort && len(missing) > 0 {
				w.c.warn(Warning{
					Type: WarningJobNotSettled,
					Message: fmt.Sprintf("worker %s could not %s %d of %d jobs of queue %s: they expired, were claimed "+
						"again or were settled elsewhere while the handler ran", w.id, op, len(missing), res.Requested, w.queue),
					Data: map[string]any{"type": WarningJobNotSettled, "queue": w.queue, "worker": w.id, "op": op, "jobs": missing},
				})
			}
			return nil
		}
		if attempt < len(w.m.settleDelays) && IsTransient(err) {
			t := time.NewTimer(w.m.settleDelays[attempt])
			select {
			case <-t.C:
				continue
			case <-w.gen.hard:
				t.Stop()
			}
		}
		w.c.reportError(opError("work: "+op, w.queue, err))
		return err
	}
}

// settleOnce runs one fenced complete, fail or touch on the runtime's pool, under parent (the
// runtime's context, or one derived from it) and workerOpTimeout. It works while Stop is in
// progress, when the client's public methods already return ErrNotStarted.
func (w *worker) settleOnce(parent context.Context, kind settleKind, jobs []*Job, output any) (SettleResult, error) {
	op := settleOps[kind]
	ctx, cancel := context.WithTimeout(parent, workerOpTimeout)
	defer cancel()
	if h := w.m.hooks.beforeSettle; h != nil {
		if err := h(ctx, op); err != nil {
			return SettleResult{Requested: len(jobs)}, err
		}
	}
	ids, tries, err := attempts(op, jobs)
	if err != nil {
		return SettleResult{}, err
	}
	out, err := settleOutput(kind, output)
	if err != nil {
		return SettleResult{}, err
	}
	res := SettleResult{Requested: len(ids)}
	rt := w.gen.rt
	q, err := w.c.resolveQueue(ctx, rt, w.queue)
	if err != nil {
		return res, err
	}
	s := w.c.cfg.schema
	args := []any{w.queue, ids}
	var sql string
	switch kind {
	case settleComplete:
		sql = plans.CompleteJobs(s, q.Table, false, true, q.Notify)
		args = append(args, out)
	case settleFail:
		sql = plans.FailJobsByID(s, q.Table, true)
		args = append(args, out)
	case settleFailFinal:
		sql = plans.FailJobsByIDFinal(s, q.Table, true)
		args = append(args, out)
	case settleTouch:
		sql = plans.TouchJobs(s, q.Table, true)
	default:
		return res, fmt.Errorf("abay: worker cannot %s", op)
	}
	args = append(args, plans.AttemptPairs(ids, tries))
	var count int64
	var freed, blocking bool
	dest := []any{&count, &res.Settled}
	if kind == settleComplete {
		dest = append(dest, &freed, &blocking)
	}
	if err := rt.pool.QueryRow(ctx, sql, args...).Scan(dest...); err != nil {
		return res, err
	}
	res.Affected = int(count)
	switch {
	case kind.fails() && res.Affected > 0:
		w.m.failed(q, jobs)
	case freed:
		// A completed job of a group, or of a singleton, stately or key_strict_fifo queue, may let
		// a job held back behind it run (abay addition).
		w.m.wakeQueue(w.queue)
	}
	if blocking {
		// A completed flow parent: pass it on to its children now (abay addition).
		w.c.flows.hint(w.queue)
	}
	return res, notSettled(op, w.queue, ids, res)
}

func jobIDList(jobs []*Job) []string {
	out := make([]string, len(jobs))
	for i, j := range jobs {
		out[i] = j.ID
	}
	return out
}
