package abay

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dagimg-dot/abay/internal/listener"
	"github.com/dagimg-dot/abay/internal/plans"
)

// settleRetryDelays are the waits before a worker runs a settle again that lost its connection
// (pg-boss manager.ts:23, SETTLE_RETRY_DELAYS_MS = [250, 1000]).
var settleRetryDelays = []time.Duration{250 * time.Millisecond, time.Second}

// workerOpTimeout bounds each statement a worker runs (fetch, settle, touch, next-due read), so a
// hung connection is reported and retried instead of stalling the loop. abay choice: pg-boss relies
// on the pool's own timeouts.
const workerOpTimeout = time.Minute

// StopHandlerWait is how long Stop waits for handlers to return after Config.StopTimeout has passed,
// their jobs have been failed and their contexts cancelled with ErrShutdown. A handler that has not
// returned by then is left running, and Stop returns a *HandlersRunningError. abay choice: pg-boss
// waits without a bound.
const StopHandlerWait = 3 * time.Second

// stopFailWait is how long the end of Stop's grace waits for the fail of a batch's held jobs before
// it cancels the batch's handler anyway, so a database that does not answer cannot hold the
// cancellation back past StopHandlerWait. The fail keeps running and is fenced as every settle is.
// abay choice.
const stopFailWait = time.Second

// Messages stored as output on jobs a shutdown fails, as pg-boss stores its own (as {"value": ...}).
const (
	shutdownActiveOutput  = "abay shut down while active"
	shutdownPendingOutput = "abay shut down before the handler started"
)

// workerHooks lets tests inject failures and pauses into the loop. Set before Work; nil in
// production.
type workerHooks struct {
	// beforeFetch runs before each fetch; an error replaces the fetch's result.
	beforeFetch func(queue string) error
	// afterFetch runs after a fetch returned, before its jobs are looked at.
	afterFetch func(queue string, jobs []*Job)
	// beforeSettle runs before each complete, fail or touch statement, with the statement's context;
	// an error replaces its result.
	beforeSettle func(ctx context.Context, op string) error
	// afterClaim runs after each claim statement of a fetch with group concurrency, Fetch's
	// included, before the claim is counted for its give-back. attempt counts from 1.
	afterClaim func(queue string, attempt int, jobs []*Job)
}

// workerManager is the component that owns the workers of a started client. Each Start creates a
// workerGen holding that runtime's workers; Stop ends it.
type workerManager struct {
	c *Client

	mu  sync.Mutex
	gen *workerGen

	// listening is true while the LISTEN connection is subscribed.
	listening atomic.Bool

	hooks        workerHooks
	settleDelays []time.Duration
}

func newWorkerManager(c *Client) *workerManager {
	return &workerManager{c: c, settleDelays: settleRetryDelays}
}

// workerGen is the set of workers of one runtime.
type workerGen struct {
	rt *runtime

	mu      sync.Mutex
	running bool
	workers map[string]*worker
	wg      sync.WaitGroup

	// grace is closed when Stop's grace period is over: workers fail the jobs they hold and cancel
	// their handlers. hard is closed when Stop's context ends: nothing is waited for any more.
	grace, hard         chan struct{}
	graceOnce, hardOnce sync.Once

	// cancelled are the batches whose handlers Stop cancelled, for the error that names those still
	// running.
	cancelledMu sync.Mutex
	cancelled   []*batch
}

// cancelledByStop records a batch whose handler Stop's grace end cancels.
func (g *workerGen) cancelledByStop(b *batch) {
	g.cancelledMu.Lock()
	g.cancelled = append(g.cancelled, b)
	g.cancelledMu.Unlock()
}

// stillRunning returns how many handlers Stop cancelled have not returned, and their queues, sorted
// and distinct.
func (g *workerGen) stillRunning() (int, []string) {
	g.cancelledMu.Lock()
	defer g.cancelledMu.Unlock()
	n := 0
	var queues []string
	for _, b := range g.cancelled {
		select {
		case <-b.returned:
			continue
		default:
		}
		n++
		if !slices.Contains(queues, b.w.queue) {
			queues = append(queues, b.w.queue)
		}
	}
	slices.Sort(queues)
	return n, queues
}

func (g *workerGen) expireGrace() { g.graceOnce.Do(func() { close(g.grace) }) }
func (g *workerGen) endHard()     { g.hardOnce.Do(func() { close(g.hard) }) }

func (g *workerGen) graceExpired() bool {
	select {
	case <-g.grace:
		return true
	default:
		return false
	}
}

// opCtx is the context of one statement a worker runs. It is not cancelled when Stop begins, so a
// claim or settle in flight completes and is never left half-known; it ends with the runtime.
func (g *workerGen) opCtx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(g.rt.ctx, workerOpTimeout)
}

func (m *workerManager) start(_ *Client, rt *runtime) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.gen = &workerGen{
		rt:      rt,
		running: true,
		workers: map[string]*worker{},
		grace:   make(chan struct{}),
		hard:    make(chan struct{}),
	}
	return nil
}

// stop ends every worker: they stop fetching at once, and in-flight batches get Config.StopTimeout
// (or until ctx ends) to finish. Then the jobs still held are failed, so they are retried without
// waiting for expiry, and their handlers' contexts are cancelled with ErrShutdown. stop then waits
// for the handlers for at most StopHandlerWait, or until ctx ends, and returns a
// *HandlersRunningError naming those still running.
func (m *workerManager) stop(ctx context.Context) error {
	m.mu.Lock()
	g := m.gen
	m.mu.Unlock()
	if g == nil {
		return nil
	}
	g.mu.Lock()
	g.running = false
	ws := make([]*worker, 0, len(g.workers))
	for _, w := range g.workers {
		ws = append(ws, w)
	}
	g.mu.Unlock()
	for _, w := range ws {
		w.signalStop()
	}

	allDone := make(chan struct{})
	go func() {
		g.wg.Wait()
		close(allDone)
	}()
	grace := time.NewTimer(m.c.cfg.stopTimeout)
	defer grace.Stop()
	select {
	case <-allDone:
		return nil
	case <-grace.C:
	case <-ctx.Done():
	}
	g.expireGrace()
	bound := time.NewTimer(StopHandlerWait)
	defer bound.Stop()
	select {
	case <-allDone:
		return nil
	case <-bound.C:
	case <-ctx.Done():
	}
	// Nothing is waited for any more, handlers included. Statements already in flight (the fail of
	// held jobs, a claim landing) still get until Stop's final budget ends (stopFinalTimeout), so a
	// Stop called with an expired context, as from a signal handler, still fails what it holds.
	g.endHard()
	select {
	case <-allDone:
	case <-g.rt.final.context().Done():
	}
	if n, queues := g.stillRunning(); n > 0 {
		return &HandlersRunningError{Count: n, Queues: queues, Err: ctx.Err()}
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("abay: stop workers: %w", err)
	}
	return nil
}

// current returns the live generation for rt, or nil.
func (m *workerManager) current() *workerGen {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.gen
}

// add starts spec.concurrency workers on queue and returns the id they share.
func (m *workerManager) add(rt *runtime, queue string, spec workSpec, opts WorkOptions, handler WorkHandler) (string, error) {
	g := m.current()
	if g == nil || g.rt != rt {
		return "", ErrNotStarted
	}
	workID := plans.NewID()
	ws := make([]*worker, spec.concurrency)
	var local *localGroups
	if spec.localGroups != nil {
		local = newLocalGroups(spec.localGroups)
	}
	createdOn := time.Now()
	g.mu.Lock()
	if !g.running {
		g.mu.Unlock()
		return "", ErrNotStarted
	}
	for i := range ws {
		id := workID
		if i > 0 {
			id = plans.NewID()
		}
		w := &worker{
			id:        id,
			workID:    workID,
			queue:     queue,
			c:         m.c,
			m:         m,
			gen:       g,
			spec:      spec,
			handler:   handler,
			opts:      opts,
			createdOn: createdOn,
			local:     local,
			wake:      make(chan struct{}, 1),
			hint:      make(chan struct{}, 1),
			stopCh:    make(chan struct{}),
			done:      make(chan struct{}),
		}
		g.workers[id] = w
		g.wg.Add(1)
		ws[i] = w
	}
	g.mu.Unlock()
	for _, w := range ws {
		go w.run()
	}
	return workID, nil
}

// remove takes an ended worker out of its generation.
func (g *workerGen) remove(w *worker) {
	g.mu.Lock()
	delete(g.workers, w.id)
	g.mu.Unlock()
}

// match returns the workers pred selects.
func (g *workerGen) match(pred func(*worker) bool) []*worker {
	g.mu.Lock()
	defer g.mu.Unlock()
	var out []*worker
	for _, w := range g.workers {
		if pred(w) {
			out = append(out, w)
		}
	}
	return out
}

func (m *workerManager) each(pred func(*worker) bool, fn func(*worker)) {
	g := m.current()
	if g == nil {
		return
	}
	for _, w := range g.match(pred) {
		fn(w)
	}
}

// off stops the workers on queue s or with id s and waits for them.
func (m *workerManager) off(ctx context.Context, s string) error {
	g := m.current()
	if g == nil {
		return nil
	}
	ws := g.match(func(w *worker) bool { return w.queue == s || w.id == s || w.workID == s })
	for _, w := range ws {
		w.signalStop()
	}
	for _, w := range ws {
		select {
		case <-w.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// wakeQueue makes every worker on queue fetch now.
func (m *workerManager) wakeQueue(queue string) {
	m.each(func(w *worker) bool { return w.queue == queue }, (*worker).notify)
}

// wakeAll makes every worker fetch now.
func (m *workerManager) wakeAll() {
	m.each(func(*worker) bool { return true }, (*worker).notify)
}

func (m *workerManager) notifyID(id string) {
	m.each(func(w *worker) bool { return w.id == id || w.workID == id }, (*worker).notify)
}

// inserted is called after jobs were inserted on the client's own pool. A due job wakes the queue's
// workers. A deferred one gives them a hint of when it becomes due, so a sleeping worker sets its
// next-due timer for it without waiting for its next fetch. recs may include jobs a policy dropped;
// a hint for those costs one empty fetch.
func (m *workerManager) inserted(queue string, recs []jobRecord) {
	var due time.Duration = -1
	for _, r := range recs {
		d := recordDueIn(r)
		if d <= 0 {
			m.wakeQueue(queue)
			return
		}
		if due < 0 || d < due {
			due = d
		}
	}
	if due < 0 {
		return
	}
	m.dueIn(queue, due)
}

// dueIn is called after a job that becomes due in d was inserted into queue on the client's own
// pool. A job due now (d <= 0) wakes the queue's workers; a deferred one gives them a hint of when
// it becomes due, as inserted does.
func (m *workerManager) dueIn(queue string, d time.Duration) {
	if d <= 0 {
		m.wakeQueue(queue)
		return
	}
	at := time.Now().Add(d)
	m.each(func(w *worker) bool { return w.queue == queue }, func(w *worker) { w.dueHint(at) })
}

// failed is called after a fail on the client's own pool changed jobs of q (a Fail, a worker's
// fail, or a supervisor sweep). A failed job can be retried at once, retried after a delay, or
// copied to a dead letter queue, and the statement does not say which, so this wakes the workers of
// q and of its dead letter queues: the queue's own, and those named on jobs read with metadata. A
// worker that finds nothing due reads the next due time and sets its timer for a delayed retry.
// A job whose dead letter queue was set only on the job, and not read back, wakes that queue's
// workers through NOTIFY when it has notify set, else at their next poll.
func (m *workerManager) failed(q *Queue, jobs []*Job) {
	m.wakeQueue(q.Name)
	woken := map[string]bool{q.Name: true}
	wake := func(name string) {
		if name != "" && !woken[name] {
			woken[name] = true
			m.wakeQueue(name)
		}
	}
	wake(q.DeadLetter)
	for _, j := range jobs {
		if j.HasMetadata {
			wake(j.DeadLetter)
		}
	}
}

// recordDueIn reads how long until an inserted record is due from its startAfter text: none is
// now, a number is seconds from now, anything else an RFC 3339 instant.
func recordDueIn(r jobRecord) time.Duration {
	if r.StartAfter == nil {
		return 0
	}
	if secs, err := strconv.ParseFloat(*r.StartAfter, 64); err == nil {
		return time.Duration(secs * float64(time.Second))
	}
	if t, err := time.Parse(time.RFC3339Nano, *r.StartAfter); err == nil {
		return time.Until(t)
	}
	return 0
}

// notifier is the component holding the LISTEN connection (Config.ListenNotify). A notification
// wakes the workers of its queue, makes the scheduler read its schedules again when a schedule
// changed, or asks the flow resolver for a pass over a queue whose flow parent completed; every
// (re)subscribe wakes all workers, the scheduler and the flow resolver (a pass over every queue),
// covering notifications sent while it was not listening.
type notifier struct {
	l *listener.Listener
	m *workerManager
}

func (n *notifier) start(c *Client, rt *runtime) error {
	n.l = nil
	m := c.workers
	n.m = m
	m.listening.Store(false)
	if !c.cfg.listenNotify {
		return nil
	}
	cc := c.cfg.listenConnConfig
	if cc == nil {
		cc = rt.pool.Config().ConnConfig
	}
	l, err := listener.New(listener.Config{
		ConnConfig: cc,
		Schema:     c.cfg.schema,
		OnNotify:   m.wakeQueue,
		OnSchedule: c.scheduler.reload,
		OnFlow:     c.flows.hint,
		OnReconnect: func() {
			m.listening.Store(true)
			m.wakeAll()
			// Schedule changes and completed flow parents notified while not listening were
			// missed too.
			c.scheduler.reload()
			c.flows.hintAll()
		},
		OnWarning: func(err error, msg string) {
			m.listening.Store(false)
			// The listener's goroutine must not block, and the database is likely unreachable now.
			c.warnAsync(Warning{
				Type:    WarningListenNotifyUnavailable,
				Message: fmt.Sprintf("%s: %v", msg, err),
				Data:    map[string]any{"type": WarningListenNotifyUnavailable, "instance": c.instanceID, "error": err.Error()},
			})
		},
	})
	if err != nil {
		return fmt.Errorf("abay: listener: %w", err)
	}
	if err := l.Start(rt.ctx); err != nil {
		return fmt.Errorf("abay: listener: %w", err)
	}
	n.l = l
	return nil
}

func (n *notifier) stop(ctx context.Context) error {
	if n.l == nil {
		return nil
	}
	err := n.l.Stop(ctx)
	n.l = nil
	n.m.listening.Store(false)
	if err != nil {
		return fmt.Errorf("abay: stop listener: %w", err)
	}
	return nil
}
