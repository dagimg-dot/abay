// Package resolver is abay's flow resolver, ported from Navigator in pg-boss 12.41.0
// (src/navigator.ts): the background pass that passes the completion of flow parents on to their
// children. Completing a job does no dependency work (pg-boss #824). The resolver finds completed
// parents that still have blocking set, decrements their children's pending_dependencies,
// unblocks the children that reach zero, and clears blocking on the parents.
//
// # The pass
//
// Line numbers refer to .reference/pg-boss/src/navigator.ts unless another file is named.
//
//  1. Read the queues: every queue, or the ones a hint names (lines 137-138).
//  2. Group them by physical table (queue.table_name) and walk each group in chunks of 100 names
//     (lines 140-162).
//  3. For each chunk run a batch, again while a batch resolves a full BatchSize parents, at most
//     plans.FlowMaxBatchesPerPass times (lines 164-177). A batch is one transaction of two
//     statements: plans.LockResolvableParents locks the parents, then plans.ResolveFlowJobs passes
//     them on, with a snapshot taken after the locks (pg-boss runs one statement). When a fail
//     deleted and re-inserted a child while ResolveFlowJobs waited for it, plans.RedecrementFlowChildren
//     decrements the new row in the same transaction (pg-boss's statements lose it).
//
// Each batch commits on its own. It is safe to run on any number of instances at once: parents
// are locked with SKIP LOCKED, so concurrent passes take disjoint parents, and each parent is passed
// on once because the same transaction clears its blocking flag.
//
// # When a pass runs
//
//   - On the interval claim (trySetFlowTime, plans.ts:1678): every Interval, each instance tries to
//     stamp version.flow_on, and the one whose statement goes through runs a pass over every queue
//     for the deployment. The first attempt runs at Start (navigator.ts:68). This is the port.
//   - On Resolve: a pass over every queue now, without the claim (resolveNow, navigator.ts:116).
//   - On Hint, abay addition: a pass over the hinted queues now, without the claim. The root package
//     hints when a complete statement on its own pool completed a flow parent, and when its
//     listener receives the NOTIFY (schema.FlowNotifyPrefix) that statement sends for every other
//     instance. Hints are coalesced: the queues hinted while a pass runs are passed over once,
//     after it. A hint never stamps flow_on, so it does not move any instance's interval pass,
//     which stays the backstop for a lost notification.
//   - On HintAll, abay addition: the same, over every queue. The root package calls it when its
//     listener reconnects, since flow notifications sent while it was down are lost, and once
//     after Start, since its listener starts first and the hints it passed on before then were
//     dropped.
//
// Passes of one Resolver never overlap. A timed attempt that finds a pass running is skipped and
// re-armed one interval later, as pg-boss's busy flag does (navigator.ts:85). Resolve and hinted
// passes wait for it.
//
// # Differences from pg-boss
//
//   - Stop cancels the pass's context instead of raising a flag checked between statements, so a
//     statement in flight is cancelled and its batch rolls back.
//   - Every value is a bind parameter, including the batch size pg-boss interpolates.
//   - The statement reports, per queue, the children it released, and sends a NOTIFY for each queue
//     with notify set that holds a released child due now; OnReleased lets the caller wake its own
//     workers. pg-boss emits a "flow" event with the count and wakes nobody.
//   - The CockroachDB path (selectBlockingParents, decrementDependents and clearBlocking run as
//     separate statements, manager.ts resolveFlowJobsDistributed) is not ported.
package resolver

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dagimg-dot/abay/internal/claimtimer"
	"github.com/dagimg-dot/abay/internal/pgdb"
	"github.com/dagimg-dot/abay/internal/plans"
	"github.com/dagimg-dot/abay/internal/schema"
)

// Defaults and bounds of Config, from pg-boss's constructor options.
const (
	// DefaultInterval is flowIntervalSeconds' default (attorney.ts:968).
	DefaultInterval = 5 * time.Second
	// MinInterval is flowIntervalSeconds' lower bound (attorney.ts:965). MaxInterval is abay's,
	// the bound of its other intervals.
	MinInterval = time.Second
	MaxInterval = 24 * time.Hour

	// queueChunk is how many queue names one statement takes (navigator.ts:159).
	queueChunk = 100
)

// ErrStopped is returned by Resolve once Stop has been called.
var ErrStopped = errors.New("resolver: stopped")

// Config configures a Resolver. Pool and Schema are required; every other zero value selects the
// default documented on it.
type Config struct {
	// Pool runs every statement. The Resolver never closes it.
	Pool *pgxpool.Pool
	// Schema is the configured schema string. It must have passed schema.ValidateName.
	Schema string
	// Clock drives the interval timer. Nil means claimtimer.System(). The database's job_now()
	// stays the clock of the claim.
	Clock claimtimer.Clock
	// Interval is how often each instance tries the claim (flowIntervalSeconds). Default
	// DefaultInterval, between MinInterval and MaxInterval.
	Interval time.Duration
	// BatchSize is how many parents one statement resolves at most. Default plans.FlowBatchSize.
	BatchSize int

	// OnError receives the error of a failed timed or hinted pass. Nil drops them. A panic in it is
	// recovered.
	OnError func(error)
	// OnReleased is called after a statement committed that unblocked children, with each queue
	// that holds one and how long until the earliest of them is due there (zero or less is now).
	// Nil does nothing. A panic in it is recovered.
	OnReleased func(due map[string]time.Duration)
}

// settings is a Config with its defaults applied.
type settings struct {
	pool       *pgxpool.Pool
	schema     string
	clock      claimtimer.Clock
	interval   time.Duration
	batchSize  int
	onError    func(error)
	onReleased func(map[string]time.Duration)
}

// Resolver runs the flow resolver pass on its claim, on demand and on hints. Create one with New.
// Its methods are safe for concurrent use.
type Resolver struct {
	cfg   settings
	timer *claimtimer.Timer

	// sem is held by the pass in flight, so passes never overlap.
	sem chan struct{}

	mu       sync.Mutex
	closed   bool
	life     context.Context // cancelled by Stop; every pass runs under it
	stopLife context.CancelFunc
	running  bool            // Start armed the timer and the hint loop
	runCtx   context.Context // the context of the Start that set running
	gen      uint64          // counts Starts, so an ended hint loop resets only its own state
	hinted   map[string]bool // queues hinted since the hint loop last took them
	hintAll  bool            // HintAll was called since the hint loop last took the hints
	hintCh   chan struct{}   // holds one pending wake-up of the hint loop
	wg       sync.WaitGroup  // the hint loop and the Resolve calls in flight

	// beforeStatement is a test hook, nil in production; see export_test.go.
	beforeStatement func(ctx context.Context, op string) error
}

// Operation names, as the errors of a pass name them.
const (
	opClaim      = "flow claim"
	opReadQueues = "read queues"
	opResolve    = "resolve flows"
)

// New validates cfg and returns a stopped Resolver. Resolve works at once; Start arms the interval
// timer and the hints.
func New(cfg Config) (*Resolver, error) {
	s := settings{
		pool:       cfg.Pool,
		schema:     cfg.Schema,
		clock:      cfg.Clock,
		interval:   cfg.Interval,
		batchSize:  cfg.BatchSize,
		onError:    cfg.OnError,
		onReleased: cfg.OnReleased,
	}
	if s.clock == nil {
		s.clock = claimtimer.System()
	}
	if s.interval == 0 {
		s.interval = DefaultInterval
	}
	if s.batchSize == 0 {
		s.batchSize = plans.FlowBatchSize
	}
	var errs []error
	if s.pool == nil {
		errs = append(errs, errors.New("resolver: Pool is required"))
	}
	if err := schema.ValidateName(s.schema); err != nil {
		errs = append(errs, fmt.Errorf("resolver: Schema: %w", err))
	}
	if s.interval < MinInterval || s.interval > MaxInterval {
		errs = append(errs, fmt.Errorf("resolver: Interval must be between %s and %s, got %s", MinInterval, MaxInterval, s.interval))
	}
	if s.batchSize < 1 {
		errs = append(errs, fmt.Errorf("resolver: BatchSize must be at least 1, got %d", s.batchSize))
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	r := &Resolver{cfg: s, sem: make(chan struct{}, 1), hinted: map[string]bool{}, hintCh: make(chan struct{}, 1)}
	r.life, r.stopLife = context.WithCancel(context.Background())
	// navigator.ts:63-69: the timer tries the claim every Interval, and once at Start.
	r.timer = claimtimer.New(s.clock, s.interval, r.onTimer, claimtimer.Options{OnError: r.reportError, RunAtStart: true})
	return r, nil
}

// Start arms the interval timer, with a first attempt at once, and starts serving hints
// (navigator.ts:55-70). It does nothing while started. After Stop it reopens the Resolver, so
// Resolve works again. The loops end at Stop or when ctx is done; once ctx is done the Resolver is
// no longer started, so Hint does nothing and a later Start arms it again.
func (r *Resolver) Start(ctx context.Context) {
	r.mu.Lock()
	if r.closed {
		r.closed = false
		r.life, r.stopLife = context.WithCancel(context.Background())
	}
	if r.startedLocked() {
		r.mu.Unlock()
		return
	}
	r.running, r.runCtx = true, ctx
	r.gen++
	gen := r.gen
	life := r.life
	r.wg.Add(1)
	r.mu.Unlock()

	loopCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(life, cancel)
	go func() {
		defer r.wg.Done()
		defer stop()
		defer cancel()
		r.hintLoop(loopCtx)
		// Ended by ctx rather than Stop: drop this run's hints, unless a later Start owns them.
		r.mu.Lock()
		if r.gen == gen && r.running {
			r.running = false
			clear(r.hinted)
			r.hintAll = false
		}
		r.mu.Unlock()
	}()
	r.timer.Start(ctx)
}

// startedLocked reports whether a Start is in effect: it ran, and neither Stop nor its context has
// ended it. r.mu must be held.
func (r *Resolver) startedLocked() bool {
	return r.running && r.runCtx.Err() == nil
}

// Stop disarms the timer, cancels the pass in flight, timed, hinted or manual, and waits for it to
// return (navigator.ts:73-86). Resolve returns ErrStopped and Hint does nothing from then on, until
// Start. Stop is safe to call more than once and before Start.
func (r *Resolver) Stop() {
	r.mu.Lock()
	r.closed = true
	r.running = false
	r.stopLife()
	clear(r.hinted)
	r.hintAll = false
	r.mu.Unlock()
	r.timer.Stop()
	r.wg.Wait()
}

// Resolve runs one pass over every queue now, without the claim, and returns how many parents it
// passed on (resolveNow, navigator.ts:116-129). It waits for a pass in flight instead of running
// alongside it, and does not move the interval timer. It returns ErrStopped after Stop, and ctx's
// error when ctx ends first.
func (r *Resolver) Resolve(ctx context.Context) (int, error) {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return 0, ErrStopped
	}
	life := r.life
	r.wg.Add(1)
	r.mu.Unlock()
	defer r.wg.Done()

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	unhook := context.AfterFunc(life, cancel)
	defer unhook()

	select {
	case r.sem <- struct{}{}:
	case <-ctx.Done():
		return 0, r.ctxErr(ctx, life)
	}
	defer func() { <-r.sem }()
	n, err := r.run(ctx, nil)
	if ctx.Err() != nil {
		return n, r.ctxErr(ctx, life)
	}
	return n, err
}

// ctxErr is the error of a Resolve whose context ended: ErrStopped when Stop ended it.
func (r *Resolver) ctxErr(ctx, life context.Context) error {
	if life.Err() != nil {
		return ErrStopped
	}
	return ctx.Err()
}

// Hint asks for a pass over queues now, without the claim, because a flow parent in one of them
// completed. It does not block. Queues hinted while a pass runs are passed over once, after it.
// Hint does nothing while the Resolver is not started. abay addition.
func (r *Resolver) Hint(queues ...string) {
	if len(queues) == 0 {
		return
	}
	r.mu.Lock()
	if !r.startedLocked() {
		r.mu.Unlock()
		return
	}
	for _, q := range queues {
		r.hinted[q] = true
	}
	r.mu.Unlock()
	select {
	case r.hintCh <- struct{}{}:
	default:
	}
}

// HintAll asks for a pass over every queue now, without the claim, because flow notifications may
// have been missed, for example while the listener was disconnected. It does not block and is
// coalesced with Hint: the next hinted pass reads every queue instead of the hinted ones. HintAll
// does nothing while the Resolver is not started. abay addition.
func (r *Resolver) HintAll() {
	r.mu.Lock()
	if !r.startedLocked() {
		r.mu.Unlock()
		return
	}
	r.hintAll = true
	r.mu.Unlock()
	select {
	case r.hintCh <- struct{}{}:
	default:
	}
}

// hintLoop runs a pass each time Hint or HintAll signals, until ctx ends: over every queue after
// HintAll, otherwise over the hinted queues.
func (r *Resolver) hintLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-r.hintCh:
		}
		select {
		case r.sem <- struct{}{}:
		case <-ctx.Done():
			return
		}
		// Taken after the semaphore, so hints that arrive while this waited join this pass.
		r.mu.Lock()
		all := r.hintAll
		queues := slices.Sorted(maps.Keys(r.hinted))
		clear(r.hinted)
		r.hintAll = false
		r.mu.Unlock()
		if all {
			queues = nil // every queue
		}
		if all || len(queues) > 0 {
			if _, err := r.run(ctx, queues); err != nil && ctx.Err() == nil {
				r.reportError(err)
			}
		}
		<-r.sem
	}
}

// onTimer is the timed attempt (#onPoll, navigator.ts:88-114). It skips when another pass holds
// the semaphore; the timer then re-arms one interval after it returns.
func (r *Resolver) onTimer(ctx context.Context, t *claimtimer.Timer) error {
	select {
	case r.sem <- struct{}{}:
	default:
		return nil
	}
	defer func() { <-r.sem }()

	var claimed bool
	err := r.statement(ctx, opClaim, func() error {
		rows, err := r.cfg.pool.Query(ctx, plans.TrySetFlowTime(r.cfg.schema), r.cfg.interval.Seconds())
		if err != nil {
			return err
		}
		n, err := pgx.CollectRows(rows, func(pgx.CollectableRow) (struct{}, error) { return struct{}{}, nil })
		claimed = len(n) == 1
		return err
	})
	if err != nil {
		return fmt.Errorf("resolver: %s: %w", opClaim, err)
	}
	// navigator.ts:103-105: the row is stamped; the next attempt is measured from here.
	t.Anchor()
	if !claimed {
		return nil
	}
	_, err = r.run(ctx, nil)
	return err
}

// run is one pass with panics turned into errors, so no pass ends the process or a loop.
func (r *Resolver) run(ctx context.Context, names []string) (n int, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("resolver: panic: %v", p)
		}
	}()
	return r.pass(ctx, names)
}

// pass resolves the queues named, or every queue when names is nil, and returns how many parents
// it passed on (#resolve, navigator.ts:131-180). It stops at the first failing statement, as
// pg-boss's pass does; the next pass carries on where it stopped.
func (r *Resolver) pass(ctx context.Context, names []string) (int, error) {
	type group struct {
		table string
		names []string
	}
	var groups []*group
	byTable := map[string]*group{}
	sql := plans.SupervisedQueues(r.cfg.schema, names != nil)
	var args []any
	if names != nil {
		args = []any{names}
	}
	err := r.statement(ctx, opReadQueues, func() error {
		rows, err := r.cfg.pool.Query(ctx, sql, args...)
		if err != nil {
			return err
		}
		var name, table string
		_, err = pgx.ForEachRow(rows, []any{&name, &table}, func() error {
			if err := schema.ValidateTableName(table); err != nil {
				return fmt.Errorf("queue %s: %w", name, err)
			}
			g := byTable[table]
			if g == nil {
				g = &group{table: table}
				byTable[table] = g
				groups = append(groups, g)
			}
			g.names = append(g.names, name)
			return nil
		})
		return err
	})
	if err != nil {
		return 0, fmt.Errorf("resolver: %s: %w", opReadQueues, err)
	}

	total := 0
	for _, g := range groups {
		for chunk := range slices.Chunk(g.names, queueChunk) {
			for batches := 0; ; {
				if err := ctx.Err(); err != nil {
					return total, err
				}
				resolved, err := r.resolveBatch(ctx, g.table, chunk)
				if err != nil {
					return total, err
				}
				total += resolved
				batches++
				if resolved < r.cfg.batchSize || batches >= plans.FlowMaxBatchesPerPass {
					break
				}
			}
		}
	}
	return total, nil
}

// maxRedecrements bounds how often one batch runs plans.RedecrementFlowChildren. A child is missed
// only when a statement deleted it while the batch waited for its lock, so a run that misses again
// needs another such delete in the meantime; each fail moves a child closer to failed, which no
// fail deletes again, so the bound is never reached in practice. A batch that reaches it fails, and
// the next pass runs it again from the start.
const maxRedecrements = 8

// resolveBatch runs one batch in a transaction, LockResolvableParents and then ResolveFlowJobs for
// the parents it locked, and reports the queues it released children in. The second statement
// takes its snapshot after the locks, so it sees the edges of every Flow that committed before
// them; a Flow that comes later waits for this transaction and finds the parent passed on. Children
// ResolveFlowJobs missed, because a fail deleted and re-inserted them while it waited for their
// lock, are decremented by RedecrementFlowChildren in the same transaction.
func (r *Resolver) resolveBatch(ctx context.Context, table string, names []string) (int, error) {
	var resolved int
	due := map[string]time.Duration{}
	err := r.statement(ctx, opResolve, func() error {
		return pgdb.InTx(ctx, r.cfg.pool, func(tx pgx.Tx) error {
			rows, err := tx.Query(ctx, plans.LockResolvableParents(r.cfg.schema, table), names, r.cfg.batchSize)
			if err != nil {
				return err
			}
			var pnames, pids []string
			var name, id string
			if _, err := pgx.ForEachRow(rows, []any{&name, &id}, func() error {
				pnames, pids = append(pnames, name), append(pids, id)
				return nil
			}); err != nil {
				return err
			}
			if len(pids) == 0 {
				return nil
			}
			var o childOutcome
			if err := tx.QueryRow(ctx, plans.ResolveFlowJobs(r.cfg.schema, table), pnames, pids).
				Scan(&resolved, &o.released, &o.dueIn, &o.missedNames, &o.missedIDs, &o.missedN); err != nil {
				return err
			}
			o.addDue(due)
			for range maxRedecrements {
				if len(o.missedIDs) == 0 {
					return nil
				}
				m := o
				o = childOutcome{}
				if err := tx.QueryRow(ctx, plans.RedecrementFlowChildren(r.cfg.schema), m.missedNames, m.missedIDs, m.missedN).
					Scan(&o.released, &o.dueIn, &o.missedNames, &o.missedIDs, &o.missedN); err != nil {
					return err
				}
				o.addDue(due)
			}
			if len(o.missedIDs) > 0 {
				return fmt.Errorf("%d children were deleted again while each of %d statements waited for them", len(o.missedIDs), maxRedecrements)
			}
			return nil
		})
	})
	if err != nil {
		return 0, fmt.Errorf("resolver: %s (table %s): %w", opResolve, table, err)
	}
	if len(due) > 0 {
		r.released(due)
	}
	return resolved, nil
}

// childOutcome is what ResolveFlowJobs or RedecrementFlowChildren reports about the children.
type childOutcome struct {
	released    []string
	dueIn       []float64
	missedNames []string
	missedIDs   []string
	missedN     []int32
}

// addDue records the queues the statement released children in, each with how long until its
// earliest released child is due, keeping the earliest when a queue is already there.
func (o childOutcome) addDue(due map[string]time.Duration) {
	if len(o.released) != len(o.dueIn) {
		return
	}
	for i, name := range o.released {
		d := time.Duration(o.dueIn[i] * float64(time.Second))
		if prev, ok := due[name]; !ok || d < prev {
			due[name] = d
		}
	}
}

// statement runs fn after the test hook, if any.
func (r *Resolver) statement(ctx context.Context, op string, fn func() error) error {
	if r.beforeStatement != nil {
		if err := r.beforeStatement(ctx, op); err != nil {
			return err
		}
	}
	return fn()
}

// reportError hands an error to Config.OnError.
func (r *Resolver) reportError(err error) {
	if r.cfg.onError == nil || err == nil {
		return
	}
	defer func() { _ = recover() }()
	r.cfg.onError(err)
}

// released hands released queues to Config.OnReleased.
func (r *Resolver) released(due map[string]time.Duration) {
	if r.cfg.onReleased == nil {
		return
	}
	defer func() { _ = recover() }()
	r.cfg.onReleased(due)
}
