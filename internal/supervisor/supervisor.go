// Package supervisor is abay's supervise loop, ported from Boss in pg-boss 12.41.0 (src/boss.ts):
// the background pass that counts each queue's jobs into the statistics cached on its row, fails
// jobs which ran past their expiry or missed their heartbeat, deletes jobs past their retention,
// rebuilds bloated job indexes, and warns about large and paused queues, vacuum trouble and index
// bloat.
//
// Every abay instance may run a Supervisor on the same schema. Work is shared through per-queue
// interval claims: a pass stamps queue.monitor_claim_on and queue.maintain_on with a conditional
// UPDATE, and whichever instance's statement returns a queue does that interval's work for it. An
// instance whose claim leaves a queue out does nothing for that queue. Sweeps over a job table
// additionally run under transaction-scoped advisory locks, each batch in its own transaction, so
// two instances never fail or delete the same job twice and never hold one long transaction.
//
// # The pass
//
// Line numbers refer to .reference/pg-boss/src/boss.ts unless another file is named.
//
//  1. Read the queues: every queue, or the ones a manual Supervise names (lines 285, 361-368).
//     With PersistQueueStats, create today's and tomorrow's queue_stats partitions when missing
//     (plans.EnsureQueueStatsPartitions, lines 370-377).
//  2. Group them by physical table (queue.table_name) and walk each group in chunks of 100 names
//     (lines 379-402). For each chunk: monitor, then maintain.
//  3. Monitor (lines 429-538): claim with plans.TrySetQueueMonitorTime. Unless the monitor backoff
//     is in force (version.monitor_backoff_on in the future), count the claimed queues and write
//     their gauges to their rows with plans.CacheQueueStats, under a try-lock shared by every
//     instance. With PersistQueueStats the count also writes the throughput columns, and then one
//     queue_stats snapshot per queue it wrote is inserted (plans.InsertQueueStats) and the queues it
//     flagged are trued up (plans.TrueUpQueueStats) (lines 476-497). Emit WarningQueueBacklog for
//     each queue over its threshold (lines 500-517).
//     Emit WarningQueuePaused for each paused queue that holds jobs (lines 519-572). Then fail the
//     jobs past expire_seconds (plans.FailJobsByTimeout) and the jobs whose heartbeat is late
//     (plans.FailJobsByHeartbeat), each batch under its advisory lock in its own transaction,
//     repeating while a batch picks a full ExpiryBatchSize (lines 526-536, 574-584).
//  4. Maintain (lines 586-654): claim with plans.TrySetQueueDeletionTime, then per claimed queue read
//     job_now(), walk the retention sweep (plans.Deletion), record the retained count
//     (plans.SetRetainedCount after a full walk, plans.ReduceRetainedCount after a partial one), and
//     walk the dependency cleanup for both sides (plans.CleanupDependencies). Queues the pass
//     claimed but did not finish are handed back with plans.ReleaseQueueDeletionTime.
//  5. Anchor the timer (background pass only), once every claim of the pass has been stamped
//     (lines 404-408).
//  6. Unless NoMonitorVacuum: defer the next aggregate with plans.SetMonitorBackoff when this
//     pass's aggregates pinned the horizon too long, emitting WarningMonitorBackoff (lines
//     684-740), and compare the job tables' dead rows with the previous pass's to emit
//     WarningXminHorizon or WarningAutovacuumDisabled (lines 742-1033). With PersistWarnings,
//     delete the warnings older than WarningRetentionDays (plans.DeleteOldWarnings,
//     #maintainWarnings, lines 299-306). With PersistQueueStats, drop the queue_stats partitions
//     past QueueStatRetentionDays (plans.DropOldQueueStatsPartitions, lines 325-338). Then the
//     instance registry, whether or not this instance registers: delete the rows quiet for
//     plans.InstanceRetentionDays (plans.DeleteOldInstances) and keep the newest
//     plans.InstanceDeadKept dead rows (plans.TrimDeadInstances) (#maintainInstances, lines
//     308-317, 420-422).
//  7. Reindex (lines 423-426, 1054-1144), last because a rebuild is DDL that can take seconds. A
//     pass that may rebuild claims version.reindex_on (plans.TrySetReindexTime) once per
//     ReindexInterval across instances; one that only checks limits itself to once per
//     ReindexInterval on this instance. Find the bloated indexes of the pass's job tables
//     (plans.BloatedIndexes), drop the invalid _ccnew stubs earlier rebuilds left
//     (plans.ReindexLeftovers), rebuild each owned index within MaxIndexBytes with REINDEX INDEX
//     CONCURRENTLY outside any transaction, and emit WarningIndexBloat once for each bloated index
//     left as it was. SQLSTATE 25001 turns rebuilds off for the life of the Supervisor.
//
// Without PersistQueueStats the count keeps only the gauges: pg-boss counts the throughput fields
// (deltas, latency histograms, readyOldestSeconds) in the same aggregate only with
// persistQueueStats, which also writes the queue_stats history.
//
// # Differences from pg-boss
//
//   - A failure stops only the work it belongs to. pg-boss rejects the whole pass on the first
//     failing statement; here a failed claim or sweep of one chunk, or a failed walk of one queue,
//     is reported and the pass goes on with the rest. A maintained queue whose walk failed is handed
//     back like one a stop cut short.
//   - Stop cancels the pass's context instead of raising a flag checked between statements, so a
//     statement in flight is cancelled and its batch rolls back. The hand-back of unfinished claims
//     and the count update after a partial walk still run, on a detached context with a short
//     timeout.
//   - Every value is a bind parameter, including the queue names, claim seconds, batch sizes and walk
//     cursors pg-boss interpolates.
//   - A failed stats aggregate is reported, and the paused-queue warning and the expiry sweeps of
//     its chunk still run. A failed snapshot insert, true-up or partition statement is reported
//     and the pass goes on.
//   - The queue_stats partition statements run in a transaction with a 30 s lock_timeout, so one
//     that waits for the lock on queue_stats gives up rather than queueing every insert behind it.
//   - The two registry statements run on their own: a failed retention delete is reported and the
//     trim still runs. pg-boss skips the trim.
//   - A failed REINDEX is reported as an *Error (op "reindex") as well as named in its
//     WarningIndexBloat. pg-boss only warns. A pass with rebuilds on and no thresholds of its own
//     keeps Config.Reindex's thresholds, where pg-boss falls back to the defaults.
package supervisor

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dagimg-dot/abay/internal/claimtimer"
	"github.com/dagimg-dot/abay/internal/pgdb"
	"github.com/dagimg-dot/abay/internal/plans"
	"github.com/dagimg-dot/abay/internal/schema"
)

// Defaults and bounds of Config, from pg-boss's constructor options.
const (
	// DefaultSuperviseInterval is superviseIntervalSeconds' default (attorney.ts:843).
	DefaultSuperviseInterval = 60 * time.Second
	// DefaultMonitorInterval is monitorIntervalSeconds' default (attorney.ts:859).
	DefaultMonitorInterval = 60 * time.Second
	// DefaultMaintenanceInterval is maintenanceIntervalSeconds' default, POLICY.MAX_EXPIRATION_HOURS
	// (attorney.ts:7, 851).
	DefaultMaintenanceInterval = 24 * time.Hour
	// MinInterval and MaxInterval bound the three intervals (attorney.ts:840-862).
	MinInterval = time.Second
	MaxInterval = 24 * time.Hour

	// DefaultQueueStatRetentionDays is queueStatRetentionDays' default and MaxQueueStatRetentionDays
	// its bound, POLICY.MAX_RETENTION_DAYS (attorney.ts:10, 872-879).
	DefaultQueueStatRetentionDays = 7
	MaxQueueStatRetentionDays     = 365

	// DefaultWarningRetentionDays is warningRetentionDays' default and MaxWarningRetentionDays its
	// bound, POLICY.MAX_RETENTION_DAYS (attorney.ts:10, 598-604).
	DefaultWarningRetentionDays = plans.MaxWarningRetentionDays
	MaxWarningRetentionDays     = plans.MaxWarningRetentionDays

	// DefaultSlowQuery is warningSlowQuerySeconds' default (boss.ts:17, 196). A supervise statement
	// that takes longer emits WarningSlowQuery.
	DefaultSlowQuery = 30 * time.Second

	// queueChunk is how many queue names one claim statement takes (boss.ts:397).
	queueChunk = 100

	// detachedTimeout bounds the hand-back and count updates that run after a pass was cancelled.
	detachedTimeout = 5 * time.Second
)

// WarningSlowQuery is the kind of the warning a slow supervise statement emits (boss.ts:36). Its
// data holds "elapsed" (seconds, float64), "sql" and "values".
const WarningSlowQuery = "slow_query"

// slowQueryMessage is pg-boss's message for WarningSlowQuery (boss.ts:17).
const slowQueryMessage = "Warning: slow query. Your queues and/or database server should be reviewed"

// ErrStopped is returned by Supervise once Stop has been called.
var ErrStopped = errors.New("supervisor: stopped")

// Config configures a Supervisor. Pool and Schema are required; every other zero value selects the
// default documented on it.
type Config struct {
	// Pool runs every statement. The Supervisor never closes it.
	Pool *pgxpool.Pool
	// Schema is the configured schema string. It must have passed schema.ValidateName.
	Schema string
	// Clock drives the background timer. Nil means claimtimer.System(). The database's job_now()
	// stays the clock of every claim and sweep.
	Clock claimtimer.Clock

	// SuperviseInterval is how often the background pass runs (superviseIntervalSeconds). Default
	// DefaultSuperviseInterval, between MinInterval and MaxInterval.
	SuperviseInterval time.Duration
	// MonitorInterval is how often each queue is counted and its expiry and heartbeat sweeps run,
	// claimed per queue on monitor_claim_on (monitorIntervalSeconds). Default
	// DefaultMonitorInterval, between MinInterval and MaxInterval. A queue is monitored at most once
	// per pass, so passes are as far apart as the longer of this and SuperviseInterval.
	MonitorInterval time.Duration
	// MaintenanceInterval is how often each queue's retention sweep runs, claimed per queue on
	// maintain_on (maintenanceIntervalSeconds). Default DefaultMaintenanceInterval, between
	// MinInterval and MaxInterval.
	MaintenanceInterval time.Duration
	// SlowQuery is the duration above which a statement emits WarningSlowQuery
	// (warningSlowQuerySeconds). Default DefaultSlowQuery, at least one second.
	SlowQuery time.Duration

	// ExpiryBatchSize is how many jobs one batch of an expiry sweep fails at most. Default
	// plans.ExpiryBatchSize (EXPIRY_BATCH_SIZE, plans.ts:3486).
	ExpiryBatchSize int
	// WalkBatchSize is how many keys one batch of the retention sweep and of the dependency cleanup
	// covers. Default plans.DeletionBatchSize (DELETION_BATCH_SIZE and
	// DEPENDENCY_CLEANUP_BATCH_SIZE, plans.ts:4293, 5391).
	WalkBatchSize int

	// WarningQueueSize is the queued job count above which a counted queue whose own
	// warning_queued is 0 emits WarningQueueBacklog (warningQueueSize). Default
	// DefaultWarningQueueSize, at least 1.
	WarningQueueSize int
	// NoMonitorVacuum turns off the monitor backoff and the vacuum check, and so
	// WarningMonitorBackoff, WarningXminHorizon and WarningAutovacuumDisabled (pg-boss's
	// monitorVacuum: false). Default false: both run.
	NoMonitorVacuum bool
	// PersistQueueStats records the statistics history (persistQueueStats): each count also writes
	// the throughput columns of the queue row, and records one queue_stats snapshot per queue it
	// wrote. Each pass then ensures today's and tomorrow's queue_stats partitions at its start and
	// drops the partitions past QueueStatRetentionDays at its tail. Default false.
	PersistQueueStats bool
	// QueueStatRetentionDays is how many days of queue_stats partitions the pass keeps before today
	// (queueStatRetentionDays). Default DefaultQueueStatRetentionDays, 1 to MaxQueueStatRetentionDays.
	QueueStatRetentionDays int
	// PersistWarnings deletes, at the pass's tail, the rows of the warning table older than
	// WarningRetentionDays (persistWarnings, #maintainWarnings). Default false: the table is left
	// alone. The Supervisor writes no warning rows itself; its caller does, from OnWarning.
	PersistWarnings bool
	// WarningRetentionDays is how many days of warnings the pass keeps (warningRetentionDays).
	// Default DefaultWarningRetentionDays, 1 to MaxWarningRetentionDays.
	WarningRetentionDays int

	// NoIndexRebuild turns off the rebuild of bloated job indexes at the pass's tail (pg-boss's
	// reindex: false). The density check still runs, at most once per ReindexInterval on this
	// instance, and emits WarningIndexBloat. Default false: bloated indexes are rebuilt.
	NoIndexRebuild bool
	// Reindex holds the thresholds of the density check and the rebuild (pg-boss's reindex object).
	// The zero value selects every default. Force must be false: a manual pass takes it in
	// PassOptions.
	Reindex ReindexOptions
	// ReindexInterval is how often the check and rebuild run, claimed across instances on
	// version.reindex_on (reindexIntervalSeconds). Default DefaultReindexInterval, between
	// MinInterval and MaxInterval.
	ReindexInterval time.Duration

	// InstanceID is the registry id of the client the Supervisor runs in. The warnings pg-boss tags
	// with its instance carry it in their data as "instance". Optional.
	InstanceID string

	// OnError receives the errors of the background pass, each an *Error, and the errors of
	// follow-up statements of a manual pass (the hand-back of a claim, a count update). Nil drops
	// them. A panic in it is recovered.
	OnError func(error)
	// OnWarning receives warnings: kind (WarningSlowQuery, WarningQueueBacklog, WarningQueuePaused,
	// WarningMonitorBackoff, WarningXminHorizon, WarningAutovacuumDisabled, WarningIndexBloat), a
	// message, and data.
	// Nil drops them. A panic in it is recovered.
	OnWarning func(kind, msg string, data map[string]any)
	// OnExpired is called after a batch of an expiry or heartbeat sweep committed and failed at
	// least one job, with the queues the sweep covered, so the caller can wake local workers for the
	// retries and dead letter copies it may have made. Nil does nothing. A panic in it is recovered.
	OnExpired func(queues []string)
}

// Error is the error a failed part of a pass reports. It names the operation, the job table and the
// queues the failed statement covered.
type Error struct {
	// Op is the failed operation, for example "expire by timeout" or "retention".
	Op string
	// Table is the physical job table, or "" for an operation that spans tables.
	Table string
	// Queues are the queues the statement covered: one for per-queue work, the claimed chunk for a
	// sweep, none for reading the queues.
	Queues []string
	// Err is the underlying error.
	Err error
}

// Error describes the failed operation, the queues (or else the table) it covered, and the cause.
func (e *Error) Error() string {
	var b strings.Builder
	b.WriteString("supervisor: ")
	b.WriteString(e.Op)
	if len(e.Queues) > 0 {
		b.WriteString(" (queue ")
		b.WriteString(strings.Join(e.Queues, ", "))
		b.WriteString(")")
	} else if e.Table != "" {
		b.WriteString(" (table ")
		b.WriteString(e.Table)
		b.WriteString(")")
	}
	b.WriteString(": ")
	b.WriteString(e.Err.Error())
	return b.String()
}

// Unwrap returns the underlying error.
func (e *Error) Unwrap() error { return e.Err }

// Transient reports whether the failure clears up on its own (connection loss, server shutdown,
// deadlock, serialization failure), as pgdb.IsTransient decides. The next pass runs the work again.
func (e *Error) Transient() bool { return pgdb.IsTransient(e.Err) }

// settings is a Config with its defaults applied.
type settings struct {
	pool                *pgxpool.Pool
	schema              string
	clock               claimtimer.Clock
	superviseInterval   time.Duration
	monitorInterval     time.Duration
	maintenanceInterval time.Duration
	slowQuery           time.Duration
	expiryBatchSize     int
	walkBatchSize       int
	warningQueueSize    int
	noMonitorVacuum     bool
	persistQueueStats   bool
	queueStatRetention  int
	persistWarnings     bool
	warningRetention    int
	noIndexRebuild      bool
	reindex             ReindexOptions
	reindexInterval     time.Duration
	instanceID          string
	onError             func(error)
	onWarning           func(kind, msg string, data map[string]any)
	onExpired           func(queues []string)
}

// Supervisor runs the supervise pass on a timer and on demand. Create one with New. Its methods
// are safe for concurrent use.
type Supervisor struct {
	cfg   settings
	timer *claimtimer.Timer

	// sem is held by the pass in flight, so passes never overlap: the background pass skips while
	// it is held, a manual pass waits for it (boss.ts:274, 343-357).
	sem chan struct{}

	// vacuum is what the statistics part of the pass keeps between passes. Only the pass holding sem
	// touches it.
	vacuum vacuumState
	// rebuild is what the reindex step keeps between passes. Only the pass holding sem touches it.
	rebuild reindexState

	mu       sync.Mutex
	closed   bool
	life     context.Context // cancelled by Stop; manual passes run under it
	stopLife context.CancelFunc
	manual   sync.WaitGroup

	// Test hooks, nil in production; see export_test.go.
	beforeStatement func(ctx context.Context, op, table string, queues []string) error
	afterAnchor     func(ctx context.Context)
	warnAlways      bool
	// monitorStatsSeconds replaces the measured pin in applyMonitorBackoff
	// (__test__monitor_stats_seconds).
	monitorStatsSeconds *float64
	// beforeXmin runs before each horizon read with its sources; a non-nil error fails the read.
	beforeXmin func(sources []plans.XminSource) error
	// afterCacheStats runs after each stats aggregate that succeeded, with the queues it wrote.
	afterCacheStats func(written []string)
	// execDDL replaces the pool's Exec for the reindex step's DDL.
	execDDL func(ctx context.Context, sql string) error
}

// New validates cfg and returns a stopped Supervisor. Supervise works at once; Start arms the
// background timer.
func New(cfg Config) (*Supervisor, error) {
	s := settings{
		pool:                cfg.Pool,
		schema:              cfg.Schema,
		clock:               cfg.Clock,
		superviseInterval:   orDefault(cfg.SuperviseInterval, DefaultSuperviseInterval),
		monitorInterval:     orDefault(cfg.MonitorInterval, DefaultMonitorInterval),
		maintenanceInterval: orDefault(cfg.MaintenanceInterval, DefaultMaintenanceInterval),
		slowQuery:           orDefault(cfg.SlowQuery, DefaultSlowQuery),
		expiryBatchSize:     orDefault(cfg.ExpiryBatchSize, plans.ExpiryBatchSize),
		walkBatchSize:       orDefault(cfg.WalkBatchSize, plans.DeletionBatchSize),
		warningQueueSize:    orDefault(cfg.WarningQueueSize, DefaultWarningQueueSize),
		noMonitorVacuum:     cfg.NoMonitorVacuum,
		persistQueueStats:   cfg.PersistQueueStats,
		queueStatRetention:  orDefault(cfg.QueueStatRetentionDays, DefaultQueueStatRetentionDays),
		persistWarnings:     cfg.PersistWarnings,
		warningRetention:    orDefault(cfg.WarningRetentionDays, DefaultWarningRetentionDays),
		noIndexRebuild:      cfg.NoIndexRebuild,
		reindex:             cfg.Reindex,
		reindexInterval:     orDefault(cfg.ReindexInterval, DefaultReindexInterval),
		instanceID:          cfg.InstanceID,
		onError:             cfg.OnError,
		onWarning:           cfg.OnWarning,
		onExpired:           cfg.OnExpired,
	}
	if s.clock == nil {
		s.clock = claimtimer.System()
	}
	var errs []error
	if s.pool == nil {
		errs = append(errs, errors.New("supervisor: Pool is required"))
	}
	if err := schema.ValidateName(s.schema); err != nil {
		errs = append(errs, fmt.Errorf("supervisor: Schema: %w", err))
	}
	for _, iv := range []struct {
		name string
		v    time.Duration
	}{
		{"SuperviseInterval", s.superviseInterval},
		{"MonitorInterval", s.monitorInterval},
		{"MaintenanceInterval", s.maintenanceInterval},
		{"ReindexInterval", s.reindexInterval},
	} {
		if iv.v < MinInterval || iv.v > MaxInterval {
			errs = append(errs, fmt.Errorf("supervisor: %s must be between %s and %s, got %s", iv.name, MinInterval, MaxInterval, iv.v))
		}
	}
	if s.slowQuery < time.Second {
		errs = append(errs, fmt.Errorf("supervisor: SlowQuery must be at least 1s, got %s", s.slowQuery))
	}
	if s.expiryBatchSize < 1 {
		errs = append(errs, fmt.Errorf("supervisor: ExpiryBatchSize must be at least 1, got %d", s.expiryBatchSize))
	}
	if s.walkBatchSize < 1 {
		errs = append(errs, fmt.Errorf("supervisor: WalkBatchSize must be at least 1, got %d", s.walkBatchSize))
	}
	if s.warningQueueSize < 1 {
		errs = append(errs, fmt.Errorf("supervisor: WarningQueueSize must be at least 1, got %d", s.warningQueueSize))
	}
	if s.queueStatRetention < 1 || s.queueStatRetention > MaxQueueStatRetentionDays {
		errs = append(errs, fmt.Errorf("supervisor: QueueStatRetentionDays must be between 1 and %d, got %d", MaxQueueStatRetentionDays, s.queueStatRetention))
	}
	if s.warningRetention < 1 || s.warningRetention > MaxWarningRetentionDays {
		errs = append(errs, fmt.Errorf("supervisor: WarningRetentionDays must be between 1 and %d, got %d", MaxWarningRetentionDays, s.warningRetention))
	}
	if err := s.reindex.Validate(); err != nil {
		errs = append(errs, fmt.Errorf("supervisor: Reindex: %w", err))
	}
	// attorney.ts:900-903: a timer that rebuilt every job index on every interval is never wanted.
	if s.reindex.Force {
		errs = append(errs, errors.New("supervisor: Reindex.Force cannot be configured; pass it to a manual pass"))
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}

	sup := &Supervisor{cfg: s, sem: make(chan struct{}, 1), vacuum: newVacuumState(), rebuild: reindexState{warned: map[string]bool{}}}
	sup.life, sup.stopLife = context.WithCancel(context.Background())
	// boss.ts:211-216: the timer runs the pass every SuperviseInterval, first one interval after
	// Start, with no run at start.
	sup.timer = claimtimer.New(s.clock, s.superviseInterval, sup.onTimer, claimtimer.Options{OnError: sup.reportError})
	return sup, nil
}

func orDefault[T comparable](v, def T) T {
	var zero T
	if v == zero {
		return def
	}
	return v
}

// Start arms the background pass one SuperviseInterval from now (boss.ts:206-221). It does nothing
// while the timer runs. After Stop it reopens the Supervisor, so Supervise works again. The loop
// ends at Stop or when ctx is done.
func (s *Supervisor) Start(ctx context.Context) {
	s.mu.Lock()
	if s.closed {
		s.closed = false
		s.life, s.stopLife = context.WithCancel(context.Background())
	}
	s.mu.Unlock()
	s.timer.Start(ctx)
}

// Stop disarms the timer, cancels the pass in flight, background or manual, and waits for it to
// return (boss.ts:223-232). A cancelled pass still hands back the maintenance claims it did not
// finish. Supervise returns ErrStopped from then on, until Start. Stop is safe to call more than
// once and before Start.
func (s *Supervisor) Stop() {
	s.mu.Lock()
	s.closed = true
	s.stopLife()
	s.mu.Unlock()
	s.timer.Stop()
	s.manual.Wait()
}

// Supervise runs one pass now over the named queues, or over every queue when none are named
// (boss.ts:343-357). It waits for a pass in flight instead of running alongside it, and it does not
// move the background timer: only the timer's own pass anchors it (boss.ts:287-291). The claims
// still apply, so a queue whose monitor or maintenance interval has not passed since its last claim
// is left alone. Errors of the pass's parts are joined into the returned error, each an *Error.
// Names that are not queues are ignored. It returns ErrStopped after Stop, and ctx's error when ctx
// ends first.
func (s *Supervisor) Supervise(ctx context.Context, queueNames ...string) error {
	return s.SuperviseWith(ctx, PassOptions{}, queueNames...)
}

// SuperviseWith is Supervise with options for this pass only: the reindex setting and thresholds,
// Force included (supervise(name, options), boss.ts:343). Options that fail PassOptions.Validate
// return its error and run nothing.
func (s *Supervisor) SuperviseWith(ctx context.Context, opts PassOptions, queueNames ...string) error {
	if err := opts.Validate(); err != nil {
		return fmt.Errorf("supervisor: %w", err)
	}
	for _, name := range queueNames {
		if err := schema.ValidateQueueName(name); err != nil {
			return fmt.Errorf("supervisor: %w", err)
		}
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ErrStopped
	}
	life := s.life
	s.manual.Add(1)
	s.mu.Unlock()
	defer s.manual.Done()

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	unhook := context.AfterFunc(life, cancel)
	defer unhook()

	select {
	case s.sem <- struct{}{}:
	case <-ctx.Done():
		return s.manualCtxErr(ctx, life)
	}
	defer func() { <-s.sem }()

	var errs []error
	err := s.run(ctx, queueNames, opts, nil, func(err error) { errs = append(errs, err) })
	if ctx.Err() != nil {
		return s.manualCtxErr(ctx, life)
	}
	return errors.Join(append(errs, err)...)
}

// manualCtxErr is the error of a manual pass whose context ended: ErrStopped when Stop ended it.
func (s *Supervisor) manualCtxErr(ctx, life context.Context) error {
	if life.Err() != nil {
		return ErrStopped
	}
	return ctx.Err()
}

// onTimer is the background pass (boss.ts:271-297). It skips when a manual pass holds the
// semaphore; the timer then re-arms one interval after it returns.
func (s *Supervisor) onTimer(ctx context.Context, t *claimtimer.Timer) error {
	select {
	case s.sem <- struct{}{}:
	default:
		return nil
	}
	defer func() { <-s.sem }()
	return s.run(ctx, nil, PassOptions{}, t.Anchor, s.reportError)
}

// run is one pass with panics turned into errors, so no pass ends the process or the loop.
func (s *Supervisor) run(ctx context.Context, names []string, opts PassOptions, anchor func(), report func(error)) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = &Error{Op: "supervise", Err: fmt.Errorf("panic: %v", r)}
		}
	}()
	return s.pass(ctx, names, opts, anchor, report)
}

// reportError hands an error to Config.OnError.
func (s *Supervisor) reportError(err error) {
	if s.cfg.onError == nil || err == nil {
		return
	}
	defer func() { _ = recover() }()
	s.cfg.onError(err)
}

// expired hands the queues of a sweep that failed jobs to Config.OnExpired.
func (s *Supervisor) expired(queues []string) {
	if s.cfg.onExpired == nil {
		return
	}
	defer func() { _ = recover() }()
	s.cfg.onExpired(queues)
}

// warn hands a warning to Config.OnWarning.
func (s *Supervisor) warn(kind, msg string, data map[string]any) {
	if s.cfg.onWarning == nil {
		return
	}
	defer func() { _ = recover() }()
	s.cfg.onWarning(kind, msg, data)
}
