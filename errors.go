package abay

import (
	"errors"
	"fmt"
	"strings"

	"github.com/dagimg-dot/abay/internal/pgdb"
	"github.com/dagimg-dot/abay/internal/schema"
	"github.com/dagimg-dot/abay/internal/supervisor"
	"github.com/dagimg-dot/abay/internal/timekeeper"
)

// Sentinel errors. Errors returned by abay wrap these, so test them with errors.Is.
var (
	// ErrInvalidConfig wraps every Config validation failure from New. Start never retries it.
	ErrInvalidConfig = errors.New("abay: invalid config")

	// ErrInvalidArgument wraps every argument validation failure of a method, such as an invalid
	// queue name or queue option.
	ErrInvalidArgument = errors.New("abay: invalid argument")

	// ErrNotStarted is returned by methods that need the database before Start has succeeded or
	// after Stop.
	ErrNotStarted = errors.New("abay: client is not started")

	// ErrQueueNotFound is returned when a named queue does not exist. Queues must be created with
	// CreateQueue before jobs are sent to or fetched from them.
	ErrQueueNotFound = errors.New("abay: queue does not exist")

	// ErrQueueInUse is returned by DeleteQueue for a queue another queue, or a job of another
	// queue, still names as its dead letter queue.
	ErrQueueInUse = errors.New("abay: queue is in use as a dead letter queue")

	// ErrQueueBusy is returned by DeleteQueue when a queue with its own table could not take its
	// table locks within its retries. The queue is left in place.
	ErrQueueBusy = errors.New("abay: queue tables stayed locked")

	// ErrNotSettled is wrapped by the error Complete, Fail, Cancel, Touch and DeleteJob return when
	// they were given fetched jobs and fewer of them were settled than requested: a job was not in
	// a state the call settles, or the attempt it was fetched at has expired, failed or been
	// claimed again since. The result is returned beside the error. Inside a caller's transaction,
	// rolling back on this error undoes whatever else the transaction did with the job. The ByID
	// variants never return it; they report a short count in the result only.
	ErrNotSettled = errors.New("abay: jobs were not settled")

	// ErrFlowRefused is wrapped by the error Flow returns when a queue refused one of its jobs: an
	// ID used twice or already taken, the queue's policy or a throttle slot. Flow then created
	// nothing. pg-boss raises "one or more jobs could not be created".
	ErrFlowRefused = errors.New("abay: a queue refused a job of the flow")

	// ErrNotSupported is for a feature abay does not implement. No call returns it at present:
	// RRULE schedules, which it was returned for, are supported since M6c. It stays so code that
	// checks for it still compiles.
	ErrNotSupported = errors.New("abay: not supported")

	// ErrLeaseLost is the cause a Leader function's context is cancelled with when this instance
	// loses the lease (read it with context.Cause), and is wrapped by the error OnError receives
	// for that loss.
	ErrLeaseLost = errors.New("abay: leader lease lost")

	// ErrHandlersRunning is returned by Stop, wrapped in a *HandlersRunningError, when handlers whose
	// contexts Stop cancelled had not returned StopHandlerWait later. Their jobs were failed before
	// the cancel, and Stop closed everything else; the handlers' goroutines are left running.
	ErrHandlersRunning = errors.New("abay: handlers still running after Stop")

	// ErrSchemaNotInstalled is returned by Start with Migrate set to false when the schema holds no
	// abay install.
	ErrSchemaNotInstalled = schema.ErrNotInstalled

	// ErrSchemaTooOld is returned by Start when the schema holds an abay install older than
	// SchemaVersion that was not upgraded: Migrate is false, or this release has no migration from
	// that version. Start with Migrate enabled upgrades it step by step.
	ErrSchemaTooOld = schema.ErrVersionTooOld

	// ErrSchemaTooNew is returned by Start when the schema's version is newer than SchemaVersion,
	// whatever Migrate says: a later abay release installed it, and abay does not run on a schema
	// it does not know. A schema created by pg-boss is refused this way too; it is not usable by
	// abay. The message names the version found and the version this release supports.
	ErrSchemaTooNew = schema.ErrVersionTooNew

	// ErrSchemaCaseVariant is returned by Start when the configured schema is not installed but a
	// schema whose name differs only by case is. Set Config.AllowSchemaCaseVariant to install anyway.
	ErrSchemaCaseVariant = schema.ErrCaseVariant
)

// queueNotFound returns an error wrapping ErrQueueNotFound that names the missing queues.
func queueNotFound(names ...string) error {
	return &queueNotFoundError{names: names}
}

// queueNotFoundCause is queueNotFound for a missing queue a database error revealed; the error
// keeps cause in its chain.
func queueNotFoundCause(cause error, names ...string) error {
	return &queueNotFoundError{names: names, cause: cause}
}

// deadLetterNotFound is the error for a job whose dead letter queue does not exist.
func deadLetterNotFound(cause error, name string) error {
	return &queueNotFoundError{names: []string{name}, cause: cause, deadLetter: true}
}

type queueNotFoundError struct {
	names      []string
	cause      error
	deadLetter bool
}

func (e *queueNotFoundError) Error() string {
	kind := "queue"
	if e.deadLetter {
		kind = "dead letter queue"
	}
	msg := fmt.Sprintf("abay: %s %s does not exist", kind, strings.Join(e.names, ", "))
	if e.cause != nil {
		msg += ": " + e.cause.Error()
	}
	return msg
}

func (e *queueNotFoundError) Unwrap() []error {
	if e.cause == nil {
		return []error{ErrQueueNotFound}
	}
	return []error{ErrQueueNotFound, e.cause}
}

// NotSettledError is the error wrapping ErrNotSettled. It names the call, the queue and the jobs
// that were not settled.
type NotSettledError struct {
	// Op is the call, for example "complete".
	Op string
	// Queue is the queue the jobs belong to.
	Queue string
	// Requested and Affected are the result's counts.
	Requested int
	Affected  int
	// Missing are the ids of the requested jobs that were not settled, in request order.
	Missing []string
}

func (e *NotSettledError) Error() string {
	return fmt.Sprintf("abay: %s (queue %s): %d of %d jobs were not settled: %s",
		e.Op, e.Queue, e.Requested-e.Affected, e.Requested, strings.Join(e.Missing, ", "))
}

func (e *NotSettledError) Unwrap() error { return ErrNotSettled }

// HandlersRunningError is the error wrapping ErrHandlersRunning. It says how many handlers Stop
// cancelled but could not wait for, and on which queues. Test for it with errors.Is(err,
// ErrHandlersRunning) or errors.As.
type HandlersRunningError struct {
	// Count is how many handler calls were still running when Stop returned.
	Count int
	// Queues are the queues of those handlers, sorted, each named once.
	Queues []string
	// Err is the error of Stop's context when it ended before StopHandlerWait passed, else nil.
	Err error
}

func (e *HandlersRunningError) Error() string {
	msg := fmt.Sprintf("abay: stop: %d handlers still running after their contexts were cancelled (queues %s); their jobs were failed and their goroutines are left running",
		e.Count, strings.Join(e.Queues, ", "))
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

// Is reports whether target is ErrHandlersRunning.
func (e *HandlersRunningError) Is(target error) bool { return target == ErrHandlersRunning }

// Unwrap returns Err, the error of Stop's context when it ended first.
func (e *HandlersRunningError) Unwrap() error { return e.Err }

// invalidArg returns an error wrapping ErrInvalidArgument.
func invalidArg(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrInvalidArgument, fmt.Sprintf(format, args...))
}

// OpError is the error abay hands to Config.OnError from its background work. It names the
// operation that failed and the queue it was working on, and says whether the failure is transient.
// The loop that hit it keeps running.
type OpError struct {
	// Op names the failed operation, for example "refresh queue cache".
	Op string
	// Queue is the queue the operation was working on, or "" when it spans queues.
	Queue string
	// Transient is true for failures that clear up on their own: connection loss, server shutdown,
	// deadlock (40P01) and serialization failure (40001).
	Transient bool
	// Err is the underlying error.
	Err error
}

func (e *OpError) Error() string {
	if e.Queue != "" {
		return fmt.Sprintf("abay: %s (queue %s): %v", e.Op, e.Queue, e.Err)
	}
	return fmt.Sprintf("abay: %s: %v", e.Op, e.Err)
}

func (e *OpError) Unwrap() error { return e.Err }

// IsTransient reports whether err, anywhere in its chain, is a failure that clears up on its own:
// an OpError marked Transient, a lost or refused connection, a server shutdown, a deadlock or a
// serialization failure. Running the same work again later is reasonable for such errors.
func IsTransient(err error) bool {
	var op *OpError
	if errors.As(err, &op) && op.Transient {
		return true
	}
	return pgdb.IsTransient(err)
}

// opError wraps err for OnError.
func opError(op, queue string, err error) *OpError {
	return &OpError{Op: op, Queue: queue, Transient: pgdb.IsTransient(err), Err: err}
}

// Warning types abay emits through Config.OnWarning.
const (
	// WarningStartRetry is emitted on the first failed attempt of a Start that has attempts left.
	// Data holds "attempts" and "error".
	WarningStartRetry = "start_retry"

	// WarningJobIndexes is emitted by Start on an already-installed schema when job table indexes
	// of the schema version are missing or have indisvalid = false, for example while an index
	// built concurrently is still building. Start carries on. Data holds "missing" and "invalid", each a []string
	// of index names. pg-boss has no such warning.
	WarningJobIndexes = "job_indexes"

	// WarningSlowQuery is emitted by the supervisor when one of its statements took longer than
	// Config.SlowQueryWarning. Data holds "elapsed" (seconds, float64), "sql" and "values".
	WarningSlowQuery = "slow_query"

	// WarningClockSkew is emitted by the scheduler when this instance's clock and the database's
	// differ by a minute or more. Scheduling still works: it runs on database time. Data holds
	// "seconds" (float64) and "direction" ("faster" or "slower", describing this instance's clock).
	WarningClockSkew = timekeeper.WarningClockSkew

	// WarningInvalidSchedule is emitted by the scheduler, once per row, for a stored schedule it
	// cannot evaluate (for example a row edited by hand into an invalid state, or an RRULE the
	// scheduler gave up reading), which is skipped until it is fixed, once for an RRULE whose
	// missed occurrence could not be caught up, and once for a schedule whose jobs could not be
	// sent until a send succeeds. Data holds "queue", "key", "cron" and "timezone".
	WarningInvalidSchedule = timekeeper.WarningInvalidSchedule

	// WarningQueueBacklog is emitted by a monitor pass that counted a queue holding more queued
	// (created and retry) jobs than its threshold: QueueOptions.WarningQueueSize, or
	// Config.WarningQueueSize when that is 0. It is emitted on every pass that counts the queue
	// while it stays over. Data holds "name", "queuedCount", "warningQueueSize" (the queue's own
	// setting), "pinSeconds" and "threshold" (the threshold applied).
	WarningQueueBacklog = supervisor.WarningQueueBacklog

	// WarningQueuePaused is emitted by a monitor pass for a paused queue that holds queued jobs,
	// which no fetch returns until ResumeQueue. Each instance emits it at most once an hour per
	// queue while the pause lasts; a new pause, or a new client, emits it again at once. Data holds
	// "name", "pausedOn" (time.Time) and "queuedCount".
	WarningQueuePaused = supervisor.WarningQueuePaused

	// WarningMonitorBackoff is emitted when a supervise pass's statistics counts held the database's
	// transaction horizon long enough to risk holding back autovacuum (more than a tenth of
	// autovacuum_naptime), so the next count is deferred, for at least two naptimes. Cached counts
	// are served meanwhile, by GetQueueStats with Force too. Expiry is not deferred. Data holds
	// "elapsedSeconds", "naptimeSeconds", "backoffSeconds" (float64) and "backoffUntil"
	// (time.Time). Off when Config.MonitorVacuum is false.
	WarningMonitorBackoff = supervisor.WarningMonitorBackoff

	// WarningXminHorizon is emitted when a vacuum ran on a job table holding more dead rows than
	// PostgreSQL's own vacuum point and reclaimed none of them, and something holds the transaction
	// horizon back: an open transaction, a replication slot, a standby with hot_standby_feedback or
	// a prepared transaction. It needs two passes of evidence and is emitted once per episode. Data
	// holds "source", "holder", "holderClass", "holderPid", "holderApplicationName",
	// "holderUserName", "holderState", "holderTransactionSeconds", "self", "opaqueBackends",
	// "transactions", "table", "liveTuples", "deadTuples", "budget", "vacuumAgeSeconds", "tables",
	// "oldestTransactionSeconds" and "unreadableSources". It is also emitted once, with "type" and
	// "error", when the role can read none of the horizon sources. Off when Config.MonitorVacuum is
	// false.
	WarningXminHorizon = supervisor.WarningXminHorizon

	// WarningAutovacuumDisabled is emitted when a job table with autovacuum_enabled = false holds
	// more dead rows than PostgreSQL's own vacuum point and they grew between two passes with no
	// vacuum. It is emitted once per episode. Data holds "table", "tables", "liveTuples",
	// "deadTuples", "budget" and "vacuumAgeSeconds". Off when Config.MonitorVacuum is false.
	WarningAutovacuumDisabled = supervisor.WarningAutovacuumDisabled

	// WarningIndexBloat is emitted by the supervise pass for a job index the density check found
	// bloated and the pass did not rebuild. The message names the reason: Config.Reindex is false,
	// the connected role does not own the index, the index is larger than
	// ReindexOptions.MaxIndexBytes, or its REINDEX failed. It is emitted once per index while the
	// index stays bloated, and again when it is bloated again after a check found it healthy. Data
	// holds "name", "table", "pages", "entries" and "bytes" (int64) and "owned" (bool).
	WarningIndexBloat = supervisor.WarningIndexBloat
)

// Warning is a condition worth an operator's attention that does not fail the call or loop that
// noticed it. The types and their data follow pg-boss's warning events. With
// Config.PersistWarnings every type but WarningStartRetry and WarningJobIndexes is also written to
// the warning table (see Client.GetWarnings).
type Warning struct {
	// Type identifies the warning, for example WarningJobIndexes.
	Type string
	// Message describes the condition for a human.
	Message string
	// Data carries the warning's details, keyed as pg-boss keys them.
	Data map[string]any
}
