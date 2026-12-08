package abay

import (
	"context"
	"math"
	"slices"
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

// QueueStats is a queue's counts at one moment, as GetQueueStats returns them: the cached counts,
// or a snapshot of the statistics history (Config.PersistQueueStats), or a bucket of snapshots. A
// queued job is exactly one of deferred, blocked or ready, so QueuedCount is DeferredCount plus
// ReadyCount plus the blocked jobs, which Queue.BlockedCount reports.
//
// The throughput fields, CreatedDelta to ReadyOldestSeconds, are what the monitor pass that took
// the snapshot counted. They are nil, not zero, wherever nothing counted them: on every result while
// Config.PersistQueueStats is off on the calling client, since the cached counts are not a counted
// pass, and on a bucket whose window no pass has counted yet. A delta is not the difference between
// two snapshots' counts.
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
	// counts are. A queue never counted reads this process's current time. For a bucket it is the
	// start of the bucket.
	CapturedOn time.Time

	// CreatedDelta is the jobs created in the window the pass counted, which runs from the previous
	// counted pass's window end to DeltaOn.
	CreatedDelta *int
	// CompletedDelta is the jobs completed in the same window.
	CompletedDelta *int
	// FailedDelta is the jobs that failed terminally in the same window. A job that will be retried
	// has not finished, so it is not counted.
	FailedDelta *int
	// DeltaSeconds is how many seconds the window covers, for a rate of CompletedDelta /
	// DeltaSeconds. Passes are not evenly spaced, so divide by this, not by the time between
	// snapshots. It is also nil on a queue's first counted pass, and on a pass that started a fresh
	// window after the queue went uncounted for over two hours (or two of the longer of
	// Config.MonitorInterval and Config.SuperviseInterval).
	DeltaSeconds *int
	// DeltaOn is when the window ends, 10 seconds behind the pass, so a job committed a little after
	// its timestamp is still counted. Plot the deltas at this time.
	DeltaOn *time.Time
	// WaitBins is how long the jobs that finished in the window waited, from when they could first
	// start to when a worker started them, as a histogram of LatencySlots counts (see Percentile).
	// A job that never started is not in it.
	WaitBins []int
	// RunBins is how long the same jobs ran, in the same slots as WaitBins.
	RunBins []int
	// ReadyOldestSeconds is how long the oldest job ready to run had waited when the pass ran, 0
	// when none was waiting.
	ReadyOldestSeconds *int
	// Percentiles holds one entry per distinct value of QueueStatsOptions.Percentiles, in the order
	// asked, read from WaitBins and RunBins. Nil when none were asked for.
	Percentiles []QueueStatsPercentile
}

// QueueStatsPercentile is one percentile of a snapshot's wait and run times (QueueStatsPercentile in
// pg-boss's types.ts).
type QueueStatsPercentile struct {
	// P is the percentile asked for, from 1 to 100.
	P float64
	// WaitSeconds and RunSeconds are the percentile of WaitBins and RunBins (see Percentile), nil
	// where the snapshot has no histogram or the histogram is empty.
	WaitSeconds *float64
	RunSeconds  *float64
}

// StatsAggregate is how GetQueueStats collapses the counts of a bucket of snapshots.
type StatsAggregate string

// The aggregates of a downsampled history (getQueueStats' aggregate option).
const (
	// AggregateMax keeps each count's peak in the bucket, the default. Use it for backlog alerts.
	AggregateMax StatsAggregate = "max"
	// AggregateMin keeps each count's trough.
	AggregateMin StatsAggregate = "min"
	// AggregateAvg keeps each count's mean, rounded to an integer.
	AggregateAvg StatsAggregate = "avg"
)

// Limits of the history options (manager.ts getQueueStats).
const (
	// QueueStatsDefaultLimit is how many snapshots or buckets GetQueueStats returns at most when
	// QueueStatsOptions.Limit is 0.
	QueueStatsDefaultLimit = 1000
	// QueueStatsMaxLimit is the largest QueueStatsOptions.Limit.
	QueueStatsMaxLimit = 100000
)

// QueueStatsOptions configures GetQueueStats. Its zero value serves the cache within its budget, or
// the newest QueueStatsDefaultLimit snapshots of the history with Config.PersistQueueStats.
//
// Force applies only while Config.PersistQueueStats is off, and From to Aggregate only while it is
// on; the others are then ignored, as pg-boss ignores them. Percentiles applies either way.
type QueueStatsOptions struct {
	// Force asks for a fresh reading: counts older than QueueStatsForceTTL are recounted from the
	// job table and written back to the cache. While the monitor backoff is in force (see
	// WarningMonitorBackoff), cached counts are served instead, unless the queue was never counted.
	Force bool

	// From returns only snapshots captured at or after it. The zero time leaves the range open.
	From time.Time
	// To returns only snapshots captured at or before it. The zero time leaves the range open.
	To time.Time
	// Limit is the most snapshots, or buckets when downsampling, to return: the newest. Default
	// QueueStatsDefaultLimit; 1 to QueueStatsMaxLimit.
	Limit int

	// Bucket downsamples the history into buckets this wide, aligned to the Unix epoch so their
	// boundaries are the same on every call, and returns one QueueStats per bucket. A whole number
	// of seconds, at least one. Size it so the buckets fit in Limit, or the oldest are left out.
	Bucket time.Duration
	// MaxDataPoints downsamples into about this many buckets, for example a chart's width in
	// pixels: the bucket width is the range over MaxDataPoints, the range being From and To
	// narrowed to the snapshots recorded. At least 1. Ignored when Bucket is set.
	MaxDataPoints int
	// Aggregate is how a bucket's counts are collapsed. Default AggregateMax. The deltas,
	// DeltaSeconds and the histograms are summed and ReadyOldestSeconds is the largest, whatever
	// it says. Counts are bucketed by CapturedOn and deltas by DeltaOn, so the newest bucket's
	// deltas are nil until the pass that counts its window has run. Deltas whose bucket holds no
	// snapshot are folded into the bucket of the newest snapshot before them.
	Aggregate StatsAggregate

	// Percentiles are percents from 1 to 100, such as 50, 95 and 99.9, to read from each result's
	// WaitBins and RunBins into its Percentiles. A bucket's histograms are added up before its
	// percentiles are read. Nil asks for none; an empty, non-nil slice is an error, as pg-boss
	// rejects an empty array.
	Percentiles []float64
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
// With Config.PersistQueueStats on, GetQueueStats returns the recorded history instead: the
// snapshots the monitor stored after each count, newest first, bounded by From, To and Limit, or
// downsampled into buckets with Bucket or MaxDataPoints. A queue without snapshots yet returns an
// empty slice. The history of the last hour is provisional: a later pass can raise a snapshot's
// deltas for jobs that committed after the pass that counted them, never lower them.
//
// An invalid name or option is ErrInvalidArgument, a queue that does not exist ErrQueueNotFound,
// and it returns ErrNotStarted before Start (manager.ts getQueueStats).
func (c *Client) GetQueueStats(ctx context.Context, name string, opts QueueStatsOptions) ([]QueueStats, error) {
	if err := validQueueName(name); err != nil {
		return nil, err
	}
	percentiles, err := statsPercentiles(opts.Percentiles)
	if err != nil {
		return nil, err
	}
	rt, err := c.runtime()
	if err != nil {
		return nil, err
	}
	if c.cfg.persistQueueStats {
		return c.queueStatsHistory(ctx, rt, name, opts, percentiles)
	}
	stats, err := c.cachedQueueStats(ctx, rt, name, opts)
	if err != nil {
		return nil, err
	}
	for i := range stats {
		stats[i].Percentiles = readPercentiles(stats[i], percentiles)
	}
	return stats, nil
}

// cachedQueueStats is GetQueueStats with Config.PersistQueueStats off: the counts cached on the
// queue row, recounted when they are older than their budget (manager.ts getQueueStats, the cache
// path).
func (c *Client) cachedQueueStats(ctx context.Context, rt *runtime, name string, opts QueueStatsOptions) ([]QueueStats, error) {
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
	err := scanStats(rt.pool.QueryRow(ctx, plans.RefreshQueueStats(s, table, first), args...), &fresh, &freshOn)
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

// statsPercentiles checks the percentiles option and returns each value once, in the order first
// asked for (manager.ts getQueueStats).
func statsPercentiles(ps []float64) ([]float64, error) {
	if ps == nil {
		return nil, nil
	}
	if len(ps) == 0 {
		return nil, invalidArg("GetQueueStats: Percentiles must be a non-empty list of percents from 1 to 100, such as 50 and 95")
	}
	out := make([]float64, 0, len(ps))
	for _, p := range ps {
		if !(p >= 1 && p <= 100) {
			return nil, invalidArg("GetQueueStats: Percentiles must be a non-empty list of percents from 1 to 100, such as 50 and 95, got %v", p)
		}
		if !slices.Contains(out, p) {
			out = append(out, p)
		}
	}
	return out, nil
}

// readPercentiles reads the asked percentiles from a result's own histograms, so they are nil
// wherever those are.
func readPercentiles(st QueueStats, ps []float64) []QueueStatsPercentile {
	if ps == nil {
		return nil
	}
	out := make([]QueueStatsPercentile, len(ps))
	for i, p := range ps {
		out[i] = QueueStatsPercentile{P: p}
		if v, ok := Percentile(st.WaitBins, p); ok {
			out[i].WaitSeconds = &v
		}
		if v, ok := Percentile(st.RunBins, p); ok {
			out[i].RunSeconds = &v
		}
	}
	return out
}

// queueStatsHistory is GetQueueStats with Config.PersistQueueStats on: the recorded snapshots, raw
// or bucketed (manager.ts getQueueStats, the history path; plans.QueueStatsHistory and
// plans.QueueStatsHistoryBucketed).
func (c *Client) queueStatsHistory(ctx context.Context, rt *runtime, name string, opts QueueStatsOptions, percentiles []float64) ([]QueueStats, error) {
	// The queue must exist; the history read alone would return nothing for an unknown name.
	if _, err := c.resolveQueue(ctx, rt, name); err != nil {
		return nil, err
	}
	limit := opts.Limit
	switch {
	case limit == 0:
		limit = QueueStatsDefaultLimit
	case limit < 1 || limit > QueueStatsMaxLimit:
		return nil, invalidArg("GetQueueStats: Limit must be between 1 and %d, got %d", QueueStatsMaxLimit, limit)
	}
	var from, to *time.Time
	if !opts.From.IsZero() {
		from = &opts.From
	}
	if !opts.To.IsZero() {
		to = &opts.To
	}

	s := c.cfg.schema
	sql := plans.QueueStatsHistory(s)
	args := []any{name, from, to, limit}
	if opts.Bucket != 0 || opts.MaxDataPoints != 0 {
		aggregate := opts.Aggregate
		if aggregate == "" {
			aggregate = AggregateMax
		}
		if aggregate != AggregateMax && aggregate != AggregateMin && aggregate != AggregateAvg {
			return nil, invalidArg("GetQueueStats: Aggregate must be %q, %q or %q, got %q", AggregateMax, AggregateMin, AggregateAvg, aggregate)
		}
		// Bucket wins over MaxDataPoints, which is then not checked (manager.ts getQueueStats).
		auto := opts.Bucket == 0
		var width int
		if auto {
			if opts.MaxDataPoints < 1 {
				return nil, invalidArg("GetQueueStats: MaxDataPoints must be a positive integer, got %d", opts.MaxDataPoints)
			}
			width = opts.MaxDataPoints
		} else {
			if opts.Bucket < time.Second || opts.Bucket%time.Second != 0 || opts.Bucket > maxSeconds {
				return nil, invalidArg("GetQueueStats: Bucket must be a positive whole number of seconds, got %s", opts.Bucket)
			}
			width = int(opts.Bucket / time.Second)
		}
		sql = plans.QueueStatsHistoryBucketed(s, plans.StatsAggregate(aggregate), auto)
		args = append(args, width)
	}

	rows, err := rt.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	stats, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (QueueStats, error) {
		return scanSnapshot(row, name)
	})
	if err != nil {
		return nil, err
	}
	for i := range stats {
		stats[i].Percentiles = readPercentiles(stats[i], percentiles)
	}
	return stats, nil
}

// scanSnapshot scans one row of plans.QueueStatsHistory or plans.QueueStatsHistoryBucketed.
func scanSnapshot(row pgx.Row, name string) (QueueStats, error) {
	var (
		st                                           QueueStats
		deferred, queued, ready, active, failed, tot *int32
		created, completed, failedDelta, seconds     *int32
		oldest                                       *int32
		waitBins, runBins                            []*int32
	)
	err := row.Scan(&deferred, &queued, &ready, &active, &failed, &tot, &st.CapturedOn,
		&created, &completed, &failedDelta, &seconds, &st.DeltaOn, &waitBins, &runBins, &oldest)
	if err != nil {
		return st, err
	}
	st.Name = name
	// A counter bucket folded into a gauge bucket always has gauges; a missing one reads 0, as
	// pg-boss's snapshot does.
	st.DeferredCount, st.QueuedCount, st.ReadyCount = intOr0(deferred), intOr0(queued), intOr0(ready)
	st.ActiveCount, st.FailedCount, st.TotalCount = intOr0(active), intOr0(failed), intOr0(tot)
	st.CreatedDelta, st.CompletedDelta, st.FailedDelta = intPtr(created), intPtr(completed), intPtr(failedDelta)
	st.DeltaSeconds, st.ReadyOldestSeconds = intPtr(seconds), intPtr(oldest)
	st.WaitBins, st.RunBins = bins(waitBins), bins(runBins)
	return st, nil
}

func intOr0(v *int32) int {
	if v == nil {
		return 0
	}
	return int(*v)
}

// LatencySlots is the length of a WaitBins or RunBins histogram. Slot 0 counts times under
// LatencyMinSeconds; slot k, from 1 to LatencySlots-2, counts times from LatencyMinSeconds times
// the square root of 2 to the power k-1 up to the power k; the last slot counts everything past
// about 23 hours (LATENCY_SLOTS, plans.ts:4796).
const LatencySlots = plans.LatencySlots

// LatencyMinSeconds is the upper edge of a histogram's first slot (LATENCY_MIN_SECONDS).
const LatencyMinSeconds = plans.LatencyMinSeconds

// Percentile returns the time in seconds below which p percent (1 to 100) of a WaitBins or RunBins
// histogram's jobs fall, for example Percentile(stats.WaitBins, 95) for the p95 wait (percentile in
// pg-boss's latency.ts). The estimate is interpolated within the slot that holds it, so it lies in
// the same slot as the exact value, within a factor of the square root of 2. A percentile in the
// first slot reads LatencyMinSeconds, and one in the last slot reads that slot's lower edge. It
// reports false for an empty or nil histogram, and for p outside 1 to 100.
//
// Histograms add up, percentiles do not: for a percentile over several snapshots or queues, add
// their histograms with AddBins first.
func Percentile(bins []int, p float64) (float64, bool) {
	if !(p >= 1 && p <= 100) || len(bins) == 0 {
		return 0, false
	}
	n := 0
	for _, v := range bins {
		n += v
	}
	if n == 0 {
		return 0, false
	}
	// Walk to the slot holding the target job. The last slot stops the walk, so counts that do not
	// add up cannot run past the end.
	target := p / 100 * float64(n)
	k, seen := 0, 0.0
	for k < len(bins)-1 && !(bins[k] > 0 && seen+float64(bins[k]) >= target) {
		seen += float64(bins[k])
		k++
	}
	if k == 0 {
		return LatencyMinSeconds, true
	}
	lo := LatencyMinSeconds * math.Pow(math.Sqrt2, float64(k-1))
	if k == len(bins)-1 {
		return lo, true
	}
	return lo * math.Pow(math.Sqrt2, (target-seen)/float64(bins[k])), true
}

// AddBins adds two WaitBins or RunBins histograms slot by slot, as if all their jobs had been
// recorded together (addBins in pg-boss's latency.ts). A nil histogram counts as empty; the result
// is nil only when both are. It returns a new slice and leaves both unchanged.
func AddBins(a, b []int) []int {
	switch {
	case b == nil:
		return slices.Clone(a)
	case a == nil:
		return slices.Clone(b)
	}
	out := slices.Clone(a)
	for i := range out {
		if i < len(b) {
			out[i] += b[i]
		}
	}
	return out
}
