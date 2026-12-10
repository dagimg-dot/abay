package abay

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dagimg-dot/abay/internal/pgdb"
	"github.com/dagimg-dot/abay/internal/plans"
	"github.com/dagimg-dot/abay/internal/schema"
)

// DB runs SQL statements. *pgxpool.Pool, *pgx.Conn and pgx.Tx all satisfy it. Methods that accept
// a DB run on it instead of abay's pool, so their writes commit or roll back with the caller's
// transaction. abay never begins, commits or rolls back a caller's transaction.
type DB = pgdb.DB

// SchemaVersion is the abay schema version this release installs and runs on. Start upgrades an
// older abay schema to it and refuses a newer one with ErrSchemaTooNew.
const SchemaVersion = schema.Version

// Client is an abay instance: a connection pool, the schema it uses and the background work that
// runs while it is started. Create one with New, then Start it. A Client is safe for concurrent
// use.
type Client struct {
	cfg settings

	// instanceID is this client's id in the instance registry, made in New and kept across Stop and
	// Start.
	instanceID string

	// components are the background parts of a started client, in start order. They stop in
	// reverse order. Later milestones append theirs in New.
	components []component

	// deleteBatchSize overrides plans.DeletionBatchSize; tests shrink it to exercise batching.
	deleteBatchSize int

	// workers owns the workers started by Work.
	workers *workerManager

	// supervisor runs the supervise pass, on its timer and for Supervise.
	supervisor *superviseComponent

	// flows runs the flow resolver, on its timer and hints with Config.ResolveFlows, and for
	// ResolveFlow.
	flows *flowComponent

	// scheduler runs the timekeeper (cron and interval schedules) with Config.Schedule.
	scheduler *scheduleComponent

	// leaders owns the Leaders started by Leader; it is the last component, so Stop stops them
	// first.
	leaders *leaderManager

	// registry keeps this client's row in the instance registry. It starts after every component
	// and stops after them all.
	registry *registry

	lifeMu   sync.Mutex
	started  bool
	starting *startCall
	stopping *stopCall

	// rt is the live runtime while started, nil otherwise. Data methods load it once per call.
	rt atomic.Pointer[runtime]

	// warnings is the warning sink of the runtime being started, running or stopped, from before
	// its components start until they have all stopped; nil without Config.PersistWarnings. warn
	// writes through it.
	warnings atomic.Pointer[warningSink]

	// tallyWindow overrides overrunWindow and writeTimeout warningWriteTimeout; tests shrink them.
	tallyWindow  time.Duration
	writeTimeout time.Duration
}

// startCall is one Start in flight, shared by concurrent Start calls.
type startCall struct {
	done       chan struct{}
	err        error
	cancel     chan struct{} // closed by Stop to abandon the retry wait
	cancelOnce sync.Once
}

// stopCall is one Stop in flight, shared by concurrent Stop calls.
type stopCall struct {
	done chan struct{}
	err  error
}

// runtime is what a started client holds: the pool, the queue cache, and the context that bounds
// background work. A new one is built by every successful Start.
type runtime struct {
	pool     *pgxpool.Pool
	ownsPool bool
	queues   *queueCache
	fetchers *fetchers

	// ctx lives until Stop has stopped every component; background work uses it, never a caller's
	// context.
	ctx    context.Context
	cancel context.CancelFunc

	// running are the components started so far, in start order.
	running []component
	// registered is set once the instance registry has started on this runtime. shutdown stops it
	// after every component, within the final budget.
	registered bool
	// final is the budget Stop's last waits on the database share (see stopFinalTimeout).
	final stopBudget

	// warnings writes this runtime's warnings to the warning table; nil without
	// Config.PersistWarnings.
	warnings *warningSink
}

// db returns override when the caller passed one, else the client's pool. Every data method that
// accepts a caller's DB picks its connection with this.
func (rt *runtime) db(override DB) DB {
	if override != nil {
		return override
	}
	return rt.pool
}

// component is a background part of a started client, such as the queue cache refresh loop, the
// supervisor or the scheduler. start runs once the schema is ready and the queue cache is loaded,
// with the runtime's context; a start error fails the Start attempt. stop must return once the
// component's goroutines have ended or ctx is done. A component is started again by a later Start
// after Stop, so it must reset its own state in start.
type component interface {
	start(c *Client, rt *runtime) error
	stop(ctx context.Context) error
}

// New validates cfg and returns a Client. It does not connect: Start does.
func New(cfg Config) (*Client, error) {
	s, err := cfg.resolve()
	if err != nil {
		return nil, err
	}
	c := &Client{cfg: s, instanceID: plans.NewID()}
	// index.ts:102-111: name the connections after the instance, so pg_stat_activity joins to its
	// registry row. Only on a pool abay opens, and never over a name the connection settings chose
	// (the connection string or PGAPPNAME).
	if s.registerInstance && s.poolConfig != nil {
		cc := s.poolConfig.ConnConfig
		if cc.RuntimeParams == nil {
			cc.RuntimeParams = map[string]string{}
		}
		if _, named := cc.RuntimeParams["application_name"]; !named {
			cc.RuntimeParams["application_name"] = "abay:" + c.instanceID[:8]
		}
	}
	// A LISTEN connection of its own (Config.ListenConnString) takes the pool's name unless its
	// string names one, so pg_stat_activity shows it beside the pool's connections, as it does when
	// the listener copies the pool's settings.
	if lc := s.listenConnConfig; lc != nil {
		if lc.RuntimeParams == nil {
			lc.RuntimeParams = map[string]string{}
		}
		var poolCC *pgx.ConnConfig
		if s.pool != nil {
			poolCC = s.pool.Config().ConnConfig
		} else {
			poolCC = s.poolConfig.ConnConfig
		}
		_, named := lc.RuntimeParams["application_name"]
		if name, ok := poolCC.RuntimeParams["application_name"]; ok && !named {
			lc.RuntimeParams["application_name"] = name
		}
	}
	c.workers = newWorkerManager(c)
	c.supervisor = &superviseComponent{}
	c.flows = &flowComponent{}
	c.scheduler = &scheduleComponent{}
	c.leaders = &leaderManager{c: c}
	c.registry = &registry{}
	// Components stop in reverse order: leaders, scheduler, workers, flow resolver, supervisor,
	// listener, queue cache. Every one of them stops before shutdown closes the pool.
	//
	// Leaders and the scheduler stop first because they produce work: a Leader's function may send
	// jobs, and the scheduler creates jobs and wakes workers. Stopping them before the workers drain
	// means no new job is created by this instance, and no worker is woken for one, while the drain
	// runs. Leaders go first: stopping one waits for its function to return and then deletes its
	// lease row, so another instance takes over at its next attempt, and that delete needs the pool.
	// The scheduler's Stop cancels a pass or tick in flight; the statement that files an occurrence
	// moves the schedule's cursor in the same transaction, so a cancelled tick never half-sends, and
	// the next claim holder (on any instance) carries on from the cursor.
	//
	// Workers stop next. Their drain is what needs Stop's time (up to StopTimeout), and it ends
	// with the fenced fails of the jobs still held, so those jobs are retried at once. While it runs
	// this instance's supervisor still fails jobs that expire or miss a heartbeat in the meantime. A
	// sweep that meets a worker's final settle on the same job is harmless: both are fenced on the
	// attempt (id, retry_count), so whichever lands second affects nothing and the job is retried
	// either way.
	//
	// The flow resolver stops after the workers, so a parent a draining worker completes is still
	// passed on by this instance, and its released children can run on the other instances at
	// once. Its Stop cancels a pass in flight; each of its statements commits on its own, so a
	// cancelled pass leaves nothing half done, and the next pass on any instance carries on.
	//
	// The supervisor stops next, and in any case before shutdown closes the pool, which happens
	// only after every component has stopped: its Stop cancels a pass in flight, whose last
	// statements (the hand-back of unfinished maintenance claims) still need the pool. The listener
	// only wakes workers, so it can go after both.
	//
	// The instance registry is not in this list: startOnce starts it after them all, and shutdown
	// stops it after them all, so it marks the row stopped last.
	c.components = []component{
		&loop{name: "queue cache", interval: s.queueCacheInterval, run: (*Client).refreshQueueCache},
		&notifier{},
		c.supervisor,
		c.flows,
		c.workers,
		c.scheduler,
		c.leaders,
	}
	return c, nil
}

// Schema returns the configured schema string the client uses.
func (c *Client) Schema() string { return c.cfg.schema }

// Start connects, installs or checks the schema, loads the queue cache and starts the background
// components. Start on a started client returns nil at once; concurrent calls share one attempt
// and its result. With Config.StartAttempts above 1, a failed attempt is retried after 1s,
// doubling to at most 30s, and the first failure emits a WarningStartRetry warning. A Stop during
// that wait abandons the retries and Start returns the last error. ctx bounds Start itself;
// background work outlives it.
func (c *Client) Start(ctx context.Context) error {
	for {
		c.lifeMu.Lock()
		if c.stopping != nil {
			ch := c.stopping.done
			c.lifeMu.Unlock()
			select {
			case <-ch:
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if call := c.starting; call != nil {
			c.lifeMu.Unlock()
			select {
			case <-call.done:
				return call.err
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		if c.started {
			c.lifeMu.Unlock()
			return nil
		}
		call := &startCall{done: make(chan struct{}), cancel: make(chan struct{})}
		c.starting = call
		c.lifeMu.Unlock()

		err := c.startAttempts(ctx, call)

		c.lifeMu.Lock()
		c.starting = nil
		c.started = err == nil
		call.err = err
		close(call.done)
		c.lifeMu.Unlock()
		return err
	}
}

func (c *Client) startAttempts(ctx context.Context, call *startCall) error {
	attempts := c.cfg.startAttempts
	for attempt := 1; ; attempt++ {
		err := c.startOnce(ctx, attempt)
		if err == nil {
			return nil
		}
		if attempt >= attempts || !startRetryable(err) || ctx.Err() != nil {
			return err
		}
		if attempt == 1 {
			c.warn(Warning{
				Type:    WarningStartRetry,
				Message: fmt.Sprintf("Start failed and will try again, up to %d more times: %v", attempts-1, err),
				Data:    map[string]any{"type": WarningStartRetry, "attempts": attempts, "error": err.Error()},
			})
		}
		timer := time.NewTimer(startRetryDelay(attempt))
		select {
		case <-timer.C:
		case <-call.cancel:
			timer.Stop()
			return err
		case <-ctx.Done():
			timer.Stop()
			return err
		}
	}
}

// startRetryable reports whether a failed Start attempt is worth trying again. A configuration
// error, a schema newer than this build and a case-variant schema fail every attempt the same way.
func startRetryable(err error) bool {
	return !errors.Is(err, ErrInvalidConfig) && !errors.Is(err, ErrSchemaTooNew) && !errors.Is(err, ErrSchemaCaseVariant)
}

// startRetryDelay is the wait after the attempt-th failed Start attempt: 1s, doubling to at most
// maxStartRetryDelay. The shift is bounded, so a large StartAttempts cannot overflow it into a
// negative or zero wait.
func startRetryDelay(attempt int) time.Duration {
	return min(time.Second<<min(max(attempt-1, 0), 5), maxStartRetryDelay)
}

// startOnce is one start attempt, the attempt-th of this Start. It either leaves a fully started
// runtime in c.rt or cleans up everything it opened.
func (c *Client) startOnce(ctx context.Context, attempt int) (err error) {
	rt := &runtime{pool: c.cfg.pool, queues: newQueueCache(), fetchers: newFetchers()}
	if rt.pool == nil {
		rt.pool, err = pgxpool.NewWithConfig(ctx, c.cfg.poolConfig.Copy())
		if err != nil {
			return fmt.Errorf("abay: open pool: %w", err)
		}
		rt.ownsPool = true
	}
	rt.ctx, rt.cancel = context.WithCancel(context.Background())
	defer func() {
		if err != nil {
			// A failed attempt has no handlers to wait for: what it started is stopped within
			// Stop's final budget, not without a bound once Start's own context has ended.
			c.shutdown(rt.final.context(), rt)
		}
	}()

	res, err := schema.Ensure(ctx, rt.pool, schema.EnsureOptions{
		Schema:           c.cfg.schema,
		Migrate:          c.cfg.migrate,
		CreateSchema:     c.cfg.createSchema,
		AllowCaseVariant: c.cfg.allowSchemaCaseVariant,
	})
	if err != nil {
		// ErrSchemaNotInstalled, ErrSchemaTooOld, ErrSchemaTooNew or ErrSchemaCaseVariant, or a
		// database error. A schema at another version is never run on.
		return fmt.Errorf("abay: %w", err)
	}

	// warning.ts: with persistWarnings every component's warnings are written from the moment it
	// starts. The schema, and so the warning table, is in place by now.
	if c.cfg.persistWarnings {
		window, timeout := c.tallyWindow, c.writeTimeout
		if window == 0 {
			window = overrunWindow
		}
		if timeout == 0 {
			timeout = warningWriteTimeout
		}
		rt.warnings = newWarningSink(c, rt, window, timeout)
		c.warnings.Store(rt.warnings)
	}

	if err := c.loadQueueCache(ctx, rt); err != nil {
		return fmt.Errorf("abay: load queue cache: %w", err)
	}
	if !res.Installed {
		c.checkJobIndexes(ctx, rt)
	}

	for _, comp := range c.components {
		if err := comp.start(c, rt); err != nil {
			return err
		}
		rt.running = append(rt.running, comp)
	}

	// index.ts:295, 404-415: the registry registers once everything else runs, and stops after
	// everything else has, so a graceful Stop reads as live until its workers have drained. Its
	// start never fails: a failed registration is reported and the next heartbeat registers again.
	c.registry.attempt = attempt
	if err := c.registry.start(c, rt); err != nil {
		return err
	}
	rt.registered = true

	c.rt.Store(rt)
	return nil
}

// checkJobIndexes warns about job indexes of the schema version that are missing or not valid on
// job_common and on the own tables of the cached queues. An index built concurrently can still be
// building, so this never fails Start; a failed check goes to OnError.
func (c *Client) checkJobIndexes(ctx context.Context, rt *runtime) {
	tables := map[string]string{plans.CommonJobTable: ""}
	for _, q := range rt.queues.all() {
		if q.Partition {
			tables[q.Table] = string(q.Policy)
		}
	}
	problems, err := schema.CheckJobIndexes(ctx, rt.pool, c.cfg.schema, tables)
	if err != nil {
		c.reportError(opError("check job indexes", "", err))
		return
	}
	if len(problems) == 0 {
		return
	}
	missing, invalid := []string{}, []string{}
	for _, p := range problems {
		if p.Invalid {
			invalid = append(invalid, p.Index)
		} else {
			missing = append(missing, p.Index)
		}
	}
	c.warn(Warning{
		Type: WarningJobIndexes,
		Message: fmt.Sprintf("Job table indexes are missing (%d) or not valid yet (%d). Fetches and policies may be slow or "+
			"unenforced until they exist; an index that is still being built becomes valid when its build ends.",
			len(missing), len(invalid)),
		Data: map[string]any{"type": WarningJobIndexes, "missing": missing, "invalid": invalid},
	})
}

// Stop stops the background components, then closes the pool if abay opened it. A caller-supplied
// pool stays open. Stop on a client that is not started returns nil; concurrent calls wait for the
// same stop and return its error, unless their own ctx ends first. A Start in progress is waited for, and its retry wait is abandoned. ctx bounds how
// long Stop waits for components; once it is done, the remaining work is cancelled and Stop
// returns ctx's error after closing the pool. A stopped client can be started again.
//
// Leaders (see Leader) and the scheduler stop first, so this instance creates no more jobs; each
// Leader waits for its function to return and releases its lease. Then workers stop: they stop
// fetching at once, and their in-flight handlers get
// Config.StopTimeout to finish. After that, or when ctx ends sooner, the jobs still held are failed
// so they are retried at once instead of after expiry, and the handlers' contexts are cancelled
// with ErrShutdown; a claim that lands after that point is failed too. Stop then waits for the
// handlers to return for at most StopHandlerWait, or until ctx ends. Handlers still running then
// are left in their goroutines, everything else is stopped and the pool closed as usual, and Stop
// returns a *HandlersRunningError (errors.Is ErrHandlersRunning) naming how many and on which
// queues; it also wraps ctx's error when ctx ended first. So Stop(context.Background()) returns
// within StopTimeout plus StopHandlerWait, plus a few seconds for statements in flight. While the
// database answers nothing that is at most a Leader's LeaseTTL plus 5 seconds, shared by every wait
// on the database after the handlers: the workers' last statements, the supervisor's hand-back,
// the registry's stop mark, the warning writes and the closing of a pool abay opened. A pool that
// is not closed by then finishes closing in the background.
//
// A ctx that is already done is a fast path: Stop skips the grace period, fails the held jobs at
// once, cancels the handlers and does not wait for them. The context of signal.NotifyContext is done
// once the signal arrives, so passing it takes that path by accident. To give handlers their
// StopTimeout on a shutdown signal, call Stop with a fresh context whose deadline exceeds
// StopTimeout plus StopHandlerWait.
func (c *Client) Stop(ctx context.Context) error {
	c.lifeMu.Lock()
	if call := c.starting; call != nil {
		call.cancelOnce.Do(func() { close(call.cancel) })
		c.lifeMu.Unlock()
		select {
		case <-call.done:
		case <-ctx.Done():
			return ctx.Err()
		}
		c.lifeMu.Lock()
	}
	if call := c.stopping; call != nil {
		c.lifeMu.Unlock()
		select {
		case <-call.done:
			return call.err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if !c.started {
		c.lifeMu.Unlock()
		return nil
	}
	call := &stopCall{done: make(chan struct{})}
	c.stopping = call
	rt := c.rt.Swap(nil)
	c.lifeMu.Unlock()

	err := c.shutdown(ctx, rt)

	c.lifeMu.Lock()
	c.started = false
	c.stopping = nil
	call.err = err
	close(call.done)
	c.lifeMu.Unlock()
	return err
}

// shutdown stops rt's running components in reverse order, cancels its context and closes its pool
// if abay owns it.
func (c *Client) shutdown(ctx context.Context, rt *runtime) error {
	if rt == nil {
		return nil
	}
	// manager.ts stop(): overruns are no longer tallied once the stop begins, and the tallies are
	// written, with every write in flight, once the components have stopped and before the pool
	// closes.
	if rt.warnings != nil {
		rt.warnings.beginStop()
	}
	var errs []error
	for i := len(rt.running) - 1; i >= 0; i-- {
		if err := rt.running[i].stop(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	rt.running = nil
	// The waits after the components draw on the same budget as the workers' flush and the
	// supervisor's hand-back, whatever ctx says, so a database that does not answer holds Stop for
	// stopFinalTimeout once rather than once per step.
	fctx := rt.final.context()
	defer rt.final.release()
	if rt.registered {
		c.registry.stop(fctx)
	}
	if rt.warnings != nil {
		rt.warnings.flush(fctx)
		c.warnings.CompareAndSwap(rt.warnings, nil)
	}
	rt.cancel()
	if rt.ownsPool {
		closePool(fctx, rt.pool)
	}
	return errors.Join(errs...)
}

// stopFinalTimeout bounds together Stop's waits on the database once the handlers are done or given
// up on: the workers' statements in flight (the fail of held jobs, a claim landing), the
// supervisor's hand-back of unfinished maintenance claims, the registry's stop mark, the warning
// writes in flight and the closing of abay's own pool. The budget starts at the first of these
// waits and runs even when Stop's context has ended, so a Stop with an expired context, as from a
// signal handler, still fails the jobs it holds. abay choice: pg-boss waits for them without a
// bound (index.ts:409-412).
const stopFinalTimeout = 5 * time.Second

// stopBudget is one runtime's stopFinalTimeout: a context whose deadline is set the first time a
// step asks for it.
type stopBudget struct {
	once   sync.Once
	ctx    context.Context
	cancel context.CancelFunc
}

// context returns the budget's context, starting the budget on the first call.
func (b *stopBudget) context() context.Context {
	b.once.Do(func() { b.ctx, b.cancel = context.WithTimeout(context.Background(), stopFinalTimeout) })
	return b.ctx
}

// release frees the budget's timer once Stop no longer waits on it.
func (b *stopBudget) release() {
	b.context()
	b.cancel()
}

// closePool closes pool and waits for it until ctx ends. pgxpool's Close waits until every
// connection is released and closed. A connection to a server that does not answer takes up to 15
// seconds to close (pgconn sends a cancel request and drains it), and up to a minute more while a
// ping of an abandoned Acquire still holds it. Past ctx the pool finishes closing in the
// background; nothing uses it again.
func closePool(ctx context.Context, pool *pgxpool.Pool) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		pool.Close()
	}()
	select {
	case <-done:
	case <-ctx.Done():
	}
}

// runtime returns the live runtime, or ErrNotStarted.
func (c *Client) runtime() (*runtime, error) {
	rt := c.rt.Load()
	if rt == nil {
		return nil, ErrNotStarted
	}
	return rt, nil
}

// reportError hands a background error to Config.OnError.
func (c *Client) reportError(err error) {
	if c.cfg.onError == nil || err == nil {
		return
	}
	defer func() { _ = recover() }()
	c.cfg.onError(err)
}

// warn hands a warning to Config.OnWarning and then, with Config.PersistWarnings, writes it to the
// warning table (warning.ts emitAndPersistWarning). Every warning abay emits passes through here.
// A write never fails or panics the caller; a failed one goes to OnError.
func (c *Client) warn(w Warning) {
	c.emitWarning(w)
	if s := c.warnings.Load(); s != nil {
		s.persist(w)
	}
}

// warnAsync is warn for code that must not wait on the database, such as the listener's goroutine,
// whose warning fires when the database is unreachable: the warning goes to OnWarning at once and
// its row is written in the background.
func (c *Client) warnAsync(w Warning) {
	c.emitWarning(w)
	if s := c.warnings.Load(); s != nil {
		s.persistAsync(w)
	}
}

// emitWarning hands a warning to Config.OnWarning.
func (c *Client) emitWarning(w Warning) {
	if c.cfg.onWarning == nil {
		return
	}
	defer func() { _ = recover() }()
	c.cfg.onWarning(w)
}

// loop is a component that runs fn every interval in its own goroutine. A run in progress finishes,
// or sees the runtime context cancelled, before stop returns. Runs never overlap.
type loop struct {
	name     string
	interval time.Duration
	run      func(c *Client, ctx context.Context, rt *runtime)

	cancel context.CancelFunc
	done   chan struct{}
}

func (l *loop) start(c *Client, rt *runtime) error {
	ctx, cancel := context.WithCancel(rt.ctx)
	l.cancel = cancel
	l.done = make(chan struct{})
	go func() {
		defer close(l.done)
		ticker := time.NewTicker(l.interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				l.runOnce(c, ctx, rt)
			}
		}
	}()
	return nil
}

// runOnce runs one pass. A panic in it is reported to OnError and the loop carries on, so no
// background loop ever ends before Stop.
func (l *loop) runOnce(c *Client, ctx context.Context, rt *runtime) {
	defer func() {
		if r := recover(); r != nil {
			c.reportError(&OpError{Op: l.name, Err: fmt.Errorf("panic: %v", r)})
		}
	}()
	l.run(c, ctx, rt)
}

func (l *loop) stop(ctx context.Context) error {
	l.cancel()
	select {
	case <-l.done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("abay: stop %s: %w", l.name, ctx.Err())
	}
}
