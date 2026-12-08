package abay

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dagimg-dot/abay/internal/pgdb"
	"github.com/dagimg-dot/abay/internal/plans"
	"github.com/dagimg-dot/abay/internal/schema"
)

// Budgets of the cached statistics GetQueueStats serves (manager.ts:205-215).
const (
	// QueueStatsCacheTTL is how old cached counts may be before GetQueueStats recounts them. It is
	// raised to Config.MonitorInterval or Config.SuperviseInterval when either is longer. Counts
	// older than that mean no instance supervises the queue any more.
	QueueStatsCacheTTL = time.Hour
	// QueueStatsForceTTL is how old cached counts may be for GetQueueStats with Force: a recount
	// within the last minute is reused, so repeated forced reads do not each scan the job table.
	QueueStatsForceTTL = time.Minute
)

// QueueStats is a queue's counts at one moment, as GetQueueStats returns them. A queued job is
// exactly one of deferred, blocked or ready, so QueuedCount is DeferredCount plus ReadyCount plus
// the blocked jobs, which Queue.BlockedCount reports.
type QueueStats struct {
	// Name is the queue.
	Name string
	// DeferredCount is the queued jobs whose start time is still ahead and that are not blocked.
	DeferredCount int
	// QueuedCount is the jobs waiting to run: created and retry. WarningQueueBacklog compares it
	// with the queue's threshold.
	QueuedCount int
	// ReadyCount is the queued jobs that can run now: not deferred and not waiting on a flow parent.
	ReadyCount int
	// ActiveCount is the jobs a worker holds.
	ActiveCount int
	// FailedCount is the failed jobs still stored, a rolling count bounded by DeleteAfter.
	FailedCount int
	// TotalCount is every job stored for the queue: the live jobs the monitor counts plus the
	// completed and cancelled jobs the retention sweep counts as it walks the queue.
	TotalCount int
	// CapturedOn is when the counts were written, by the database's clock. It tells how old the
	// counts are. A queue never counted reads this process's current time.
	CapturedOn time.Time
}

// QueueStatsOptions configures GetQueueStats. Its zero value serves the cache within its budget.
type QueueStatsOptions struct {
	// Force asks for a fresh reading: counts older than QueueStatsForceTTL are recounted from the
	// job table and written back to the cache. While the monitor backoff is in force (see
	// WarningMonitorBackoff), cached counts are served instead, unless the queue was never counted.
	Force bool
}

// GetQueueStats returns the queue's counts as a one-element slice. They are the statistics the
// supervisor's monitor pass caches on the queue's row every Config.MonitorInterval, so they can be
// up to a monitor interval old; CapturedOn says when they were taken. When the cache is older than
// its budget (QueueStatsCacheTTL, or the longer of Config.MonitorInterval and
// Config.SuperviseInterval, or QueueStatsForceTTL with Force), the queue is recounted and the cache
// rewritten, so later reads are cheap again. A queue never counted is always recounted.
//
// A recount takes the same try-lock as the monitor's count, across every instance. When another
// count holds it, the cached counts are returned rather than waiting. While the monitor backoff is
// in force, cached counts are returned even when stale, unless the queue was never counted.
//
// The result is a slice so that a later release can return a recorded history from the same call.
// An invalid name is ErrInvalidArgument, a queue that does not exist ErrQueueNotFound, and it
// returns ErrNotStarted before Start (manager.ts getQueueStats, the cache path).
func (c *Client) GetQueueStats(ctx context.Context, name string, opts QueueStatsOptions) ([]QueueStats, error) {
	if err := validQueueName(name); err != nil {
		return nil, err
	}
	rt, err := c.runtime()
	if err != nil {
		return nil, err
	}
	s := c.cfg.schema

	var (
		cached     QueueStats
		capturedOn *time.Time
		table      string
		ageMillis  *float64
		backoff    bool
	)
	row := rt.pool.QueryRow(ctx, plans.StatsCache(s), name)
	if err := scanStats(row, &cached, &capturedOn, &table, &ageMillis, &backoff); err != nil {
		if pgdb.IsNoRows(err) {
			return nil, queueNotFound(name)
		}
		return nil, err
	}
	if err := schema.ValidateTableName(table); err != nil {
		return nil, err
	}
	cached.Name = name
	cached.CapturedOn = capturedOrNow(capturedOn)

	budget := QueueStatsForceTTL
	if !opts.Force {
		budget = max(QueueStatsCacheTTL, c.cfg.monitorInterval, c.cfg.superviseInterval)
	}
	// The backoff outranks staleness and Force: a recount is the scan it defers. A queue never
	// counted has no cache to serve, so its first count runs even then.
	if backoff && capturedOn != nil {
		return []QueueStats{cached}, nil
	}
	if ageMillis != nil && time.Duration(*ageMillis*float64(time.Millisecond)) <= budget {
		return []QueueStats{cached}, nil
	}

	first := capturedOn == nil
	args := []any{[]string{name}}
	if !first {
		args = append(args, pgdb.AdvisoryLockName(s, plans.LockQueueStats))
	}
	var fresh QueueStats
	var freshOn *time.Time
	err = scanStats(rt.pool.QueryRow(ctx, plans.RefreshQueueStats(s, table, first), args...), &fresh, &freshOn)
	switch {
	case pgdb.IsNoRows(err):
		// Another count holds the lock and is about to write what a recount would.
		return []QueueStats{cached}, nil
	case err != nil:
		return nil, err
	}
	fresh.Name = name
	fresh.CapturedOn = capturedOrNow(freshOn)
	return []QueueStats{fresh}, nil
}

// scanStats scans the cached counts of plans.StatsCache or plans.RefreshQueueStats, then extra.
func scanStats(row pgx.Row, st *QueueStats, capturedOn **time.Time, extra ...any) error {
	var deferred, queued, ready, active, failed, total int32
	dest := append([]any{&deferred, &queued, &ready, &active, &failed, &total, capturedOn}, extra...)
	if err := row.Scan(dest...); err != nil {
		return err
	}
	st.DeferredCount, st.QueuedCount, st.ReadyCount = int(deferred), int(queued), int(ready)
	st.ActiveCount, st.FailedCount, st.TotalCount = int(active), int(failed), int(total)
	return nil
}

// capturedOrNow is a snapshot's capture time: monitor_on, or now when the queue was never counted.
func capturedOrNow(t *time.Time) time.Time {
	if t != nil {
		return *t
	}
	return time.Now()
}
