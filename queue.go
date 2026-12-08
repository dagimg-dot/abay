package abay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dagimg-dot/abay/internal/pgdb"
	"github.com/dagimg-dot/abay/internal/plans"
	"github.com/dagimg-dot/abay/internal/schema"
)

// Policy decides which jobs of a queue may coexist, per singleton key. Each policy is enforced by
// a unique partial index on the job table, so an insert or fetch that would break it is dropped
// rather than failing.
type Policy string

// Queue policies.
const (
	// PolicyStandard puts no limit on jobs per key.
	PolicyStandard Policy = "standard"
	// PolicyShort allows at most one created (waiting) job per key.
	PolicyShort Policy = "short"
	// PolicySingleton allows at most one active job per key.
	PolicySingleton Policy = "singleton"
	// PolicyStately allows at most one job per key in each of the created, retry and active states.
	PolicyStately Policy = "stately"
	// PolicyExclusive allows at most one job per key across the created, retry and active states.
	PolicyExclusive Policy = "exclusive"
	// PolicyKeyStrictFIFO runs the jobs of each key one at a time in creation order, and blocks a
	// key while one of its jobs is active, retrying or failed. Every job needs a singleton key.
	PolicyKeyStrictFIFO Policy = "key_strict_fifo"
)

func (p Policy) valid() bool {
	switch p {
	case PolicyStandard, PolicyShort, PolicySingleton, PolicyStately, PolicyExclusive, PolicyKeyStrictFIFO:
		return true
	}
	return false
}

// Limits on queue options, from pg-boss.
const (
	// MaxExpireIn is the longest ExpireIn a queue or job may have.
	MaxExpireIn = 14 * 24 * time.Hour
	// MinHeartbeat is the shortest heartbeat interval a queue or job may have.
	MinHeartbeat = 10 * time.Second
)

// Defaults of a new queue, from pg-boss.
const (
	DefaultRetryLimit  = 2
	DefaultExpireIn    = 15 * time.Minute
	DefaultRetention   = 14 * 24 * time.Hour
	DefaultDeleteAfter = 7 * 24 * time.Hour
)

// QueueOptions configures a new queue. Its zero value is a standard queue with pg-boss's defaults.
// Every duration is stored in whole seconds and must be a whole number of seconds. Jobs copy these
// settings when they are sent, so changing a queue later affects only jobs sent afterwards.
type QueueOptions struct {
	// Policy is the queue's uniqueness policy. Default PolicyStandard. It cannot change later.
	Policy Policy

	// Partition gives the queue its own job table instead of the shared job_common table. Deleting
	// such a queue drops its table. It cannot change later.
	Partition bool

	// DeadLetter names a queue that receives a copy of each job that fails for the last time. The
	// queue must already exist and must not be this queue. Default none.
	DeadLetter string

	// RetryLimit is how many times a failed job is retried; a job runs at most RetryLimit+1 times.
	// Default 2. Must be at least 0.
	RetryLimit *int

	// RetryDelay is the delay before a retry, or the base of the backoff with RetryBackoff.
	// Default 0.
	RetryDelay time.Duration

	// RetryBackoff makes retry delays grow exponentially with jitter. Default false.
	RetryBackoff bool

	// RetryDelayMax caps the backoff delay. Default no cap. Only valid with RetryBackoff.
	RetryDelayMax *time.Duration

	// ExpireIn is how long a job may stay active before it is failed as timed out. Default 15m;
	// 1s to 14 days.
	ExpireIn time.Duration

	// Retention is how long a job may wait to start, counted from its start time, before it is
	// deleted. Default 14 days; at least 1s.
	Retention time.Duration

	// DeleteAfter is how long a completed, cancelled or failed job is kept. Default 7 days. Zero,
	// set with Ptr(time.Duration(0)), keeps them forever.
	DeleteAfter *time.Duration

	// Heartbeat is how often an active job must report progress before it is failed as lost.
	// Default 0, heartbeats off; otherwise at least 10s.
	Heartbeat time.Duration

	// WarningQueueSize is the number of queued (created and retry) jobs above which a monitor pass
	// emits WarningQueueBacklog for this queue. Default 0, which applies Config.WarningQueueSize
	// (10000 unless set). Must be at least 0.
	WarningQueueSize int

	// Notify makes sends to this queue NOTIFY listening workers so they fetch at once. Default
	// false.
	Notify bool
}

// UpdateQueueOptions changes some settings of an existing queue. A nil field leaves its setting
// unchanged. The Clear fields set a nullable setting back to unset and cannot be combined with a
// value for the same setting. Policy and Partition cannot change after creation, so they are not
// here. Durations must be whole seconds and follow the limits documented on QueueOptions.
type UpdateQueueOptions struct {
	RetryLimit    *int
	RetryDelay    *time.Duration
	RetryBackoff  *bool
	RetryDelayMax *time.Duration
	// ClearRetryDelayMax removes the backoff cap.
	ClearRetryDelayMax bool
	ExpireIn           *time.Duration
	Retention          *time.Duration
	DeleteAfter        *time.Duration
	Heartbeat          *time.Duration
	// ClearHeartbeat turns heartbeats off.
	ClearHeartbeat bool
	// WarningQueueSize sets the backlog threshold of WarningQueueBacklog. 0 applies
	// Config.WarningQueueSize.
	WarningQueueSize *int
	Notify           *bool
	// DeadLetter names a new dead letter queue. It must not be this queue.
	DeadLetter *string
	// ClearDeadLetter removes the dead letter queue.
	ClearDeadLetter bool
}

// Queue is a queue's configuration and the statistics cached on its row.
//
// The count fields are written by the supervisor's monitor pass, every Config.MonitorInterval while
// some instance supervises, and by GetQueueStats when it recounts. They are zero until the queue is
// first counted. A queued job is exactly one of deferred, blocked or ready, so QueuedCount is
// DeferredCount plus BlockedCount plus ReadyCount. TotalCount is the live jobs the monitor counts
// plus the completed and cancelled jobs the retention sweep counts as it walks the queue, and each
// monitor pass adds the jobs that finished since. Bulk deletes take what they delete off it at once.
//
// The throughput fields (CreatedDelta, CompletedDelta, FailedDelta, DeltaSeconds, DeltaOn,
// WaitBins, RunBins, ReadyOldestSeconds) are what the latest monitor pass with
// Config.PersistQueueStats counted, over the window since the queue's previous such pass (see
// QueueStats for each). The three deltas stay 0 and the rest nil until an instance with
// Config.PersistQueueStats has counted the queue, as in pg-boss. A recount by GetQueueStats never
// changes them.
type Queue struct {
	Name          string
	Policy        Policy
	RetryLimit    int
	RetryDelay    time.Duration
	RetryBackoff  bool
	RetryDelayMax *time.Duration // nil: no cap
	ExpireIn      time.Duration
	Retention     time.Duration
	DeleteAfter   time.Duration  // 0: never deleted
	Partition     bool           // the queue has its own job table
	Heartbeat     *time.Duration // nil: heartbeats off
	Notify        bool
	Paused        bool
	PausedOn      *time.Time
	DeadLetter    string // "": none

	WarningQueueSize int // 0: Config.WarningQueueSize applies
	DeferredCount    int // queued, start time still ahead, not blocked
	BlockedCount     int // queued, waiting on a flow parent
	QueuedCount      int // created and retry
	ReadyCount       int // queued and able to run now
	ActiveCount      int
	FailedCount      int // failed jobs still stored
	TotalCount       int // every job stored
	CreatedDelta     int
	CompletedDelta   int
	FailedDelta      int
	DeltaSeconds     *int
	DeltaOn          *time.Time
	// WaitBins and RunBins are latency histograms; empty slots read as 0. Nil until the monitor
	// first counts.
	WaitBins           []int
	RunBins            []int
	ReadyOldestSeconds *int
	// SingletonsActive is the singleton keys of the active jobs of a singleton or stately queue as
	// of the last count, nil when there are none, with "" for a job that has no key. It is
	// informational: fetch never reads it.
	SingletonsActive []string

	// Table is the physical job table holding the queue's jobs: job_common, or the queue's own
	// table when Partition is set.
	Table     string
	CreatedOn time.Time
	UpdatedOn time.Time
}

// GetQueuesOptions filters and pages GetQueues.
type GetQueuesOptions struct {
	// Names restricts the result to these queues. Empty means every queue.
	Names []string
	// Limit caps the number of queues returned. Default 1000; 1 to 100000.
	Limit int
	// After returns only queues whose name sorts after it: pass the last name of the previous page.
	After string
}

const (
	listLimitDefault = 1000
	listLimitMax     = 100000

	deleteQueueAttempts   = 12
	deleteQueueFirstDelay = 25 * time.Millisecond
	deleteQueueMaxDelay   = 400 * time.Millisecond
)

// seconds converts a duration option to whole seconds and checks it against [min, max].
func seconds(name string, d, min, max time.Duration) (int, error) {
	if d%time.Second != 0 {
		return 0, invalidArg("%s must be a whole number of seconds, got %s", name, d)
	}
	if d < min {
		return 0, invalidArg("%s must be at least %s, got %s", name, min, d)
	}
	if d > max {
		return 0, invalidArg("%s must be at most %s, got %s", name, max, d)
	}
	return int(d / time.Second), nil
}

// maxSeconds is the largest duration a queue column (int) can hold.
const maxSeconds = time.Duration(math.MaxInt32) * time.Second

func validQueueName(name string) error {
	if err := schema.ValidateQueueName(name); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidArgument, err)
	}
	return nil
}

// warningQueueSize checks a queue's backlog threshold. pg-boss does not check it, and a negative
// threshold would warn on every pass; abay refuses it.
func warningQueueSize(n int) error {
	if n < 0 || n > math.MaxInt32 {
		return invalidArg("WarningQueueSize must be between 0 and %d, got %d", math.MaxInt32, n)
	}
	return nil
}

// createOptions validates QueueOptions and returns create_queue's options object.
func (o QueueOptions) createOptions(name string) (map[string]any, error) {
	m := map[string]any{}
	policy := o.Policy
	if policy == "" {
		policy = PolicyStandard
	}
	if !policy.valid() {
		return nil, invalidArg("%s is not a valid queue policy", policy)
	}
	m["policy"] = string(policy)
	if o.Partition {
		m["partition"] = true
	}
	if o.DeadLetter != "" {
		if err := validQueueName(o.DeadLetter); err != nil {
			return nil, err
		}
		if o.DeadLetter == name {
			return nil, invalidArg("deadLetter cannot be itself")
		}
		m["deadLetter"] = o.DeadLetter
	}
	if o.RetryLimit != nil {
		if *o.RetryLimit < 0 || *o.RetryLimit > math.MaxInt32 {
			return nil, invalidArg("RetryLimit must be an integer >= 0")
		}
		m["retryLimit"] = *o.RetryLimit
	}
	if o.RetryDelay != 0 {
		s, err := seconds("RetryDelay", o.RetryDelay, 0, maxSeconds)
		if err != nil {
			return nil, err
		}
		m["retryDelay"] = s
	}
	if o.RetryBackoff {
		m["retryBackoff"] = true
	}
	if o.RetryDelayMax != nil {
		if !o.RetryBackoff {
			return nil, invalidArg("RetryDelayMax can only be set if RetryBackoff is true")
		}
		s, err := seconds("RetryDelayMax", *o.RetryDelayMax, 0, maxSeconds)
		if err != nil {
			return nil, err
		}
		m["retryDelayMax"] = s
	}
	if o.ExpireIn != 0 {
		s, err := seconds("ExpireIn", o.ExpireIn, time.Second, MaxExpireIn)
		if err != nil {
			return nil, err
		}
		m["expireInSeconds"] = s
	}
	if o.Retention != 0 {
		s, err := seconds("Retention", o.Retention, time.Second, maxSeconds)
		if err != nil {
			return nil, err
		}
		m["retentionSeconds"] = s
	}
	if o.DeleteAfter != nil {
		s, err := seconds("DeleteAfter", *o.DeleteAfter, 0, maxSeconds)
		if err != nil {
			return nil, err
		}
		m["deleteAfterSeconds"] = s
	}
	if o.Heartbeat != 0 {
		s, err := seconds("Heartbeat", o.Heartbeat, MinHeartbeat, maxSeconds)
		if err != nil {
			return nil, err
		}
		m["heartbeatSeconds"] = s
	}
	if o.WarningQueueSize != 0 {
		if err := warningQueueSize(o.WarningQueueSize); err != nil {
			return nil, err
		}
		m["warningQueueSize"] = o.WarningQueueSize
	}
	if o.Notify {
		m["notify"] = true
	}
	return m, nil
}

// updateOptions validates UpdateQueueOptions and returns the update's options object, in which a
// JSON null clears a nullable column.
func (o UpdateQueueOptions) updateOptions(name string) (map[string]any, error) {
	m := map[string]any{}
	set := func(key string, v any) { m[key] = v }
	if o.RetryLimit != nil {
		if *o.RetryLimit < 0 || *o.RetryLimit > math.MaxInt32 {
			return nil, invalidArg("RetryLimit must be an integer >= 0")
		}
		set("retryLimit", *o.RetryLimit)
	}
	if o.RetryDelay != nil {
		s, err := seconds("RetryDelay", *o.RetryDelay, 0, maxSeconds)
		if err != nil {
			return nil, err
		}
		set("retryDelay", s)
	}
	if o.RetryBackoff != nil {
		set("retryBackoff", *o.RetryBackoff)
	}
	switch {
	case o.RetryDelayMax != nil && o.ClearRetryDelayMax:
		return nil, invalidArg("RetryDelayMax and ClearRetryDelayMax cannot both be set")
	case o.ClearRetryDelayMax:
		set("retryDelayMax", nil)
	case o.RetryDelayMax != nil:
		// pg-boss requires retryBackoff: true in the same update, even when the queue already
		// backs off.
		if o.RetryBackoff == nil || !*o.RetryBackoff {
			return nil, invalidArg("RetryDelayMax can only be set if RetryBackoff is true")
		}
		s, err := seconds("RetryDelayMax", *o.RetryDelayMax, 0, maxSeconds)
		if err != nil {
			return nil, err
		}
		set("retryDelayMax", s)
	}
	if o.ExpireIn != nil {
		s, err := seconds("ExpireIn", *o.ExpireIn, time.Second, MaxExpireIn)
		if err != nil {
			return nil, err
		}
		set("expireInSeconds", s)
	}
	if o.Retention != nil {
		s, err := seconds("Retention", *o.Retention, time.Second, maxSeconds)
		if err != nil {
			return nil, err
		}
		set("retentionSeconds", s)
	}
	if o.DeleteAfter != nil {
		s, err := seconds("DeleteAfter", *o.DeleteAfter, 0, maxSeconds)
		if err != nil {
			return nil, err
		}
		set("deleteAfterSeconds", s)
	}
	switch {
	case o.Heartbeat != nil && o.ClearHeartbeat:
		return nil, invalidArg("Heartbeat and ClearHeartbeat cannot both be set")
	case o.ClearHeartbeat:
		set("heartbeatSeconds", nil)
	case o.Heartbeat != nil:
		s, err := seconds("Heartbeat", *o.Heartbeat, MinHeartbeat, maxSeconds)
		if err != nil {
			return nil, err
		}
		set("heartbeatSeconds", s)
	}
	if o.WarningQueueSize != nil {
		if err := warningQueueSize(*o.WarningQueueSize); err != nil {
			return nil, err
		}
		set("warningQueueSize", *o.WarningQueueSize)
	}
	if o.Notify != nil {
		set("notify", *o.Notify)
	}
	switch {
	case o.DeadLetter != nil && o.ClearDeadLetter:
		return nil, invalidArg("DeadLetter and ClearDeadLetter cannot both be set")
	case o.ClearDeadLetter:
		set("deadLetter", nil)
	case o.DeadLetter != nil:
		if err := validQueueName(*o.DeadLetter); err != nil {
			return nil, err
		}
		if *o.DeadLetter == name {
			return nil, invalidArg("deadLetter cannot be itself")
		}
		set("deadLetter", *o.DeadLetter)
	}
	if len(m) == 0 {
		return nil, invalidArg("no properties found to update")
	}
	return m, nil
}

// CreateQueue creates a queue. Creating a queue that already exists is a silent no-op and does not
// change its options; use UpdateQueue for that. A dead letter queue must already exist, or the
// error wraps ErrQueueNotFound. The queue is usable at once on every instance.
func (c *Client) CreateQueue(ctx context.Context, name string, opts QueueOptions) error {
	if err := validQueueName(name); err != nil {
		return err
	}
	options, err := opts.createOptions(name)
	if err != nil {
		return err
	}
	rt, err := c.runtime()
	if err != nil {
		return err
	}
	if opts.DeadLetter != "" {
		if _, err := c.resolveQueue(ctx, rt, opts.DeadLetter); err != nil {
			return err
		}
	}
	payload, err := json.Marshal(options)
	if err != nil {
		return err
	}
	err = pgdb.Locked(ctx, rt.pool, c.cfg.schema, plans.LockCreateQueue, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, plans.CreateQueue(c.cfg.schema), name, string(payload))
		return err
	})
	if err != nil {
		return err
	}
	return c.reloadQueue(ctx, rt, name)
}

// UpdateQueue changes the settings opts names on an existing queue and leaves the rest. Jobs
// already sent keep the settings they were sent with. Updating a queue that does not exist changes
// nothing and returns nil, as in pg-boss. A dead letter queue that does not exist fails on its
// foreign key.
func (c *Client) UpdateQueue(ctx context.Context, name string, opts UpdateQueueOptions) error {
	if err := validQueueName(name); err != nil {
		return err
	}
	options, err := opts.updateOptions(name)
	if err != nil {
		return err
	}
	rt, err := c.runtime()
	if err != nil {
		return err
	}
	payload, err := json.Marshal(options)
	if err != nil {
		return err
	}
	if _, err := rt.pool.Exec(ctx, plans.UpdateQueue(c.cfg.schema), name, string(payload)); err != nil {
		return err
	}
	return c.reloadQueue(ctx, rt, name)
}

// GetQueue returns a queue read from the database, or nil when it does not exist. It reads the
// queue's row, not this client's queue cache, so its counts are the ones the last monitor pass or
// GetQueueStats recount wrote.
func (c *Client) GetQueue(ctx context.Context, name string) (*Queue, error) {
	if err := validQueueName(name); err != nil {
		return nil, err
	}
	rt, err := c.runtime()
	if err != nil {
		return nil, err
	}
	return c.readQueue(ctx, rt.pool, name)
}

// GetQueues returns queues read from the database, sorted by name, with their counts as GetQueue
// reads them. Page through every queue by passing the last name of each page as the next call's
// After.
func (c *Client) GetQueues(ctx context.Context, opts GetQueuesOptions) ([]*Queue, error) {
	for _, n := range opts.Names {
		if err := validQueueName(n); err != nil {
			return nil, err
		}
	}
	limit := opts.Limit
	switch {
	case limit == 0:
		limit = listLimitDefault
	case limit < 1 || limit > listLimitMax:
		return nil, invalidArg("GetQueues: Limit must be between 1 and %d, got %d", listLimitMax, limit)
	}
	rt, err := c.runtime()
	if err != nil {
		return nil, err
	}
	return c.readQueues(ctx, rt.pool, opts.Names, opts.After, limit)
}

// PauseQueue pauses a queue: fetches return no jobs from it, on every instance, until ResumeQueue.
// Sends, active jobs and maintenance carry on. Pausing a paused queue keeps the first pause time.
// A queue that does not exist is ErrQueueNotFound.
func (c *Client) PauseQueue(ctx context.Context, name string) error {
	if err := validQueueName(name); err != nil {
		return err
	}
	rt, err := c.runtime()
	if err != nil {
		return err
	}
	rows, err := rt.pool.Query(ctx, plans.PauseQueue(c.cfg.schema), name)
	if err != nil {
		return err
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	if len(names) == 0 {
		return queueNotFound(name)
	}
	return nil
}

// ResumeQueue resumes a paused queue. On a queue with Notify set it also sends a NOTIFY, so
// listening workers on every instance fetch its backlog at once, and it wakes this process's workers
// on the queue in any case. A queue that does not exist is
// ErrQueueNotFound.
func (c *Client) ResumeQueue(ctx context.Context, name string) error {
	if err := validQueueName(name); err != nil {
		return err
	}
	rt, err := c.runtime()
	if err != nil {
		return err
	}
	rows, err := rt.pool.Query(ctx, plans.ResumeQueue(c.cfg.schema), name)
	if err != nil {
		return err
	}
	notify, err := pgx.CollectRows(rows, pgx.RowTo[bool])
	if err != nil {
		return err
	}
	if len(notify) == 0 {
		return queueNotFound(name)
	}
	if notify[0] {
		if _, err := rt.pool.Exec(ctx, plans.NotifyQueue(c.cfg.schema), name); err != nil {
			return err
		}
	}
	c.workers.wakeQueue(name)
	return nil
}

// DeleteQueue deletes a queue and all its jobs. Deleting a queue that does not exist is a no-op.
//
// A queue in the shared table is refused with ErrQueueInUse while another queue, or a job of
// another queue, names it as dead letter queue; otherwise its jobs are deleted in batches before
// the queue row. A queue with its own table has that table dropped, which needs exclusive locks:
// they are taken without waiting and retried for about three seconds while busy, after which the
// call fails with ErrQueueBusy and leaves the queue in place.
func (c *Client) DeleteQueue(ctx context.Context, name string) error {
	if err := validQueueName(name); err != nil {
		return err
	}
	rt, err := c.runtime()
	if err != nil {
		return err
	}
	q, err := c.resolveQueue(ctx, rt, name)
	if err != nil {
		if isQueueNotFound(err) {
			return nil
		}
		return err
	}

	if !q.Partition {
		var refName, refKind string
		err := rt.pool.QueryRow(ctx, plans.DeadLetterReferrer(c.cfg.schema), name).Scan(&refName, &refKind)
		switch {
		case err == nil && refKind == "queue":
			return fmt.Errorf("%w: queue %s was not deleted: queue %s uses it as its dead letter queue", ErrQueueInUse, name, refName)
		case err == nil:
			return fmt.Errorf("%w: queue %s was not deleted: jobs in queue %s name it as their dead letter queue", ErrQueueInUse, name, refName)
		case !pgdb.IsNoRows(err):
			return err
		}
		if _, err := c.deleteInBatches(ctx, rt, name, func(after bool) string {
			return plans.DeleteAllJobs(c.cfg.schema, q.Table, c.batchSize(), after)
		}); err != nil {
			return err
		}
	}

	for attempt := 1; ; attempt++ {
		err := pgdb.Locked(ctx, rt.pool, c.cfg.schema, plans.LockDeleteQueue, func(tx pgx.Tx) error {
			return c.deleteQueueTx(ctx, tx, name)
		})
		if err == nil {
			break
		}
		if !pgdb.IsLockNotAvailable(err) {
			return err
		}
		if attempt == deleteQueueAttempts {
			return fmt.Errorf("%w: queue %s was not deleted: its tables stayed locked through %d tries: %w", ErrQueueBusy, name, attempt, err)
		}
		delay := min(deleteQueueFirstDelay<<(attempt-1), deleteQueueMaxDelay)
		delay = time.Duration(float64(delay) * (0.5 + rand.Float64()/2))
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
	rt.queues.evict(name)
	// The queue's workers find it gone on their next fetch and stop.
	c.workers.wakeQueue(name)
	// Its schedules went with it; the scheduler drops them now rather than at its next claim.
	c.scheduler.reload()
	return nil
}

// deleteQueueTx runs the delete statements of plans.DeleteQueueTarget's comment in tx.
func (c *Client) deleteQueueTx(ctx context.Context, tx pgx.Tx, name string) error {
	s := c.cfg.schema
	var table string
	var partition bool
	if err := tx.QueryRow(ctx, plans.DeleteQueueTarget(s), name).Scan(&table, &partition); err != nil {
		if pgdb.IsNoRows(err) {
			return nil
		}
		return err
	}
	if err := schema.ValidateTableName(table); err != nil {
		return fmt.Errorf("abay: queue %s: %w", name, err)
	}
	if partition {
		var exists bool
		if err := tx.QueryRow(ctx, plans.TableExists, schema.Resolve(s), table).Scan(&exists); err != nil {
			return err
		}
		if exists {
			if _, err := tx.Exec(ctx, plans.LockQueueTables(s, table)); err != nil {
				return err
			}
		}
	}
	_, err := tx.Exec(ctx, plans.DeleteQueueCall(s), name)
	return err
}

func (c *Client) batchSize() int {
	if c.deleteBatchSize > 0 {
		return c.deleteBatchSize
	}
	return plans.DeletionBatchSize
}

// deleteInBatches runs batch statements (see plans.DeleteAllJobs) over one queue until the walk
// ends, and returns how many jobs they deleted. Each batch commits on its own, so a failure partway
// leaves the earlier batches deleted. The deleted jobs come off the queue's cached counts at once;
// a failure there goes to OnError, since the next maintenance pass corrects the counts.
func (c *Client) deleteInBatches(ctx context.Context, rt *runtime, name string, batch func(after bool) string) (int, error) {
	var cursor *string
	deleted, retained := 0, 0
	defer func() {
		if deleted == 0 {
			return
		}
		if _, err := rt.pool.Exec(ctx, plans.ReduceRetainedCount(c.cfg.schema), name, retained, deleted); err != nil {
			c.reportError(opError("reduce cached job counts", name, err))
		}
	}()
	for {
		args := []any{name}
		if cursor != nil {
			args = append(args, *cursor)
		}
		var next *string
		var d, r int
		if err := rt.pool.QueryRow(ctx, batch(cursor != nil), args...).Scan(&next, &d, &r); err != nil {
			return deleted, err
		}
		deleted += d
		retained += r
		if next == nil {
			return deleted, nil
		}
		cursor = next
	}
}

func isQueueNotFound(err error) bool { return errors.Is(err, ErrQueueNotFound) }

// readQueue reads one queue row, or nil when it does not exist.
func (c *Client) readQueue(ctx context.Context, db DB, name string) (*Queue, error) {
	qs, err := c.readQueues(ctx, db, []string{name}, "", 0)
	if err != nil || len(qs) == 0 {
		return nil, err
	}
	return qs[0], nil
}

// readQueues reads queue rows ordered by name, filtered by names, after the keyset cursor and up
// to limit when those are set.
func (c *Client) readQueues(ctx context.Context, db DB, names []string, after string, limit int) ([]*Queue, error) {
	var args []any
	if len(names) > 0 {
		args = append(args, names)
	}
	if after != "" {
		args = append(args, after)
	}
	if limit > 0 {
		args = append(args, limit)
	}
	rows, err := db.Query(ctx, plans.GetQueues(c.cfg.schema, len(names) > 0, after != "", limit > 0), args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanQueue)
}

func secondsPtr(s *int32) *time.Duration {
	if s == nil {
		return nil
	}
	d := time.Duration(*s) * time.Second
	return &d
}

func intPtr(v *int32) *int {
	if v == nil {
		return nil
	}
	i := int(*v)
	return &i
}

func bins(b []*int32) []int {
	if b == nil {
		return nil
	}
	out := make([]int, len(b))
	for i, v := range b {
		if v != nil {
			out[i] = int(*v)
		}
	}
	return out
}

// keys converts singletons_active, whose NULL element is an active job without a singleton key,
// to "" for that job.
func keys(k []*string) []string {
	if k == nil {
		return nil
	}
	out := make([]string, len(k))
	for i, v := range k {
		if v != nil {
			out[i] = *v
		}
	}
	return out
}

// scanQueue scans one row of plans.QueueColumns. The table name is validated here, since every
// job statement interpolates it.
func scanQueue(row pgx.CollectableRow) (*Queue, error) {
	var (
		q                                                         Queue
		policy                                                    string
		retryLimit, retryDelay, expire, retention, deletion       int32
		retryDelayMax, heartbeat, deltaSeconds, readyOldest       *int32
		deadLetter                                                *string
		warning, deferred, blocked, queued, ready, active, failed int32
		total, createdDelta, completedDelta, failedDelta          int32
		waitBins, runBins                                         []*int32
		singletons                                                []*string
	)
	err := row.Scan(
		&q.Name, &policy, &retryLimit, &retryDelay, &q.RetryBackoff, &retryDelayMax,
		&expire, &retention, &deletion, &q.Partition, &heartbeat, &q.Notify,
		&q.Paused, &q.PausedOn, &deadLetter,
		&deferred, &blocked, &warning, &queued, &ready, &active, &failed, &total,
		&createdDelta, &completedDelta, &failedDelta, &deltaSeconds, &q.DeltaOn,
		&waitBins, &runBins, &readyOldest, &singletons,
		&q.Table, &q.CreatedOn, &q.UpdatedOn,
	)
	if err != nil {
		return nil, err
	}
	if err := schema.ValidateTableName(q.Table); err != nil {
		return nil, fmt.Errorf("abay: queue %s: %w", q.Name, err)
	}
	q.Policy = Policy(policy)
	q.RetryLimit = int(retryLimit)
	q.RetryDelay = time.Duration(retryDelay) * time.Second
	q.RetryDelayMax = secondsPtr(retryDelayMax)
	q.ExpireIn = time.Duration(expire) * time.Second
	q.Retention = time.Duration(retention) * time.Second
	q.DeleteAfter = time.Duration(deletion) * time.Second
	q.Heartbeat = secondsPtr(heartbeat)
	if deadLetter != nil {
		q.DeadLetter = *deadLetter
	}
	q.WarningQueueSize = int(warning)
	q.DeferredCount = int(deferred)
	q.BlockedCount = int(blocked)
	q.QueuedCount = int(queued)
	q.ReadyCount = int(ready)
	q.ActiveCount = int(active)
	q.FailedCount = int(failed)
	q.TotalCount = int(total)
	q.CreatedDelta = int(createdDelta)
	q.CompletedDelta = int(completedDelta)
	q.FailedDelta = int(failedDelta)
	q.DeltaSeconds = intPtr(deltaSeconds)
	q.ReadyOldestSeconds = intPtr(readyOldest)
	q.WaitBins = bins(waitBins)
	q.RunBins = bins(runBins)
	q.SingletonsActive = keys(singletons)
	return &q, nil
}
