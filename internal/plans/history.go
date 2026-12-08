package plans

import (
	"strconv"

	"github.com/dagimg-dot/abay/internal/schema"
)

// Statements of the queue statistics history, ported from pg-boss 12.41.0 src/plans.ts: the daily
// partitions of queue_stats and their retention (ensureQueueStatsPartitions,
// dropOldQueueStatsPartitions), the snapshot the monitor records after each count
// (insertQueueStats), the true-up of snapshots whose jobs committed late (trueUpQueueStats), and
// the two history reads of getQueueStats (getQueueStatsHistory, getQueueStatsHistoryBucketed).
// abay installs only the partitioned shape, so deleteOldQueueStats and queue_stats_i2, which serve
// pg-boss's unpartitioned shape, are not ported.

// LockQueueStatsInsert is the advisory lock key InsertQueueStats runs under with pgdb.Locked
// ('queue-stats-insert', plans.ts:2309).
const LockQueueStatsInsert = "queue-stats-insert"

// EnsureQueueStatsPartitions creates today's and tomorrow's daily queue_stats partitions, by the
// UTC date of job_now(), when they are missing (ensureQueueStatsPartitions, plans.ts:2196-2224). It
// is the DO block the install runs. A missing partition takes the ACCESS EXCLUSIVE lock on
// queue_stats that CREATE TABLE ... PARTITION OF needs; with both present it only reads pg_class.
func EnsureQueueStatsPartitions(s string) string {
	return schema.EnsureQueueStatsPartitions(s)
}

// DropOldQueueStatsPartitions drops the daily queue_stats partitions whose day is more than days
// before today's UTC date by job_now() (dropOldQueueStatsPartitions, plans.ts:2226-2254). A
// partition holds a whole day, so a snapshot is kept between days and days plus one. Only
// partitions named queue_stats_YYYYMMDD are considered. A DO block takes no parameters, so days is
// written into it; the caller passes a validated integer.
func DropOldQueueStatsPartitions(s string, days int) string {
	return `
    DO $$
    DECLARE
      r record;
      cutoff date := (` + q(s, "job_now()") + ` AT TIME ZONE 'UTC')::date - ` + strconv.Itoa(days) + `;
      suffix text;
      part_date date;
    BEGIN
      FOR r IN
        SELECT c.relname
        FROM pg_inherits i
        JOIN pg_class p ON p.oid = i.inhparent
        JOIN pg_class c ON c.oid = i.inhrelid
        JOIN pg_namespace n ON n.oid = p.relnamespace
        WHERE n.nspname = ` + schema.SQLLiteral(schema.Resolve(s)) + ` AND p.relname = 'queue_stats'
      LOOP
        suffix := substring(r.relname FROM 'queue_stats_(.*)$');
        IF suffix ~ '^[0-9]{8}$' THEN
          part_date := to_date(suffix, 'YYYYMMDD');
          IF part_date < cutoff THEN
            EXECUTE 'DROP TABLE IF EXISTS ` + s + `.' || quote_ident(r.relname);
          END IF;
        END IF;
      END LOOP;
    END;
    $$
  `
}

// InsertQueueStats records one queue_stats snapshot per queue of $1 (text[]), copied from the
// queue row the monitor's count just wrote, captured at job_now() (insertQueueStats,
// plans.ts:2296-2310). Run it with pgdb.Locked under LockQueueStatsInsert. It inserts a row for
// every named queue that exists, so pass only the queues the count wrote.
func InsertQueueStats(s string) string {
	return `
    INSERT INTO ` + q(s, "queue_stats") + `
      (name, deferred_count, queued_count, ready_count, active_count, failed_count, total_count,
       created_delta, completed_delta, failed_delta, delta_seconds, delta_on,
       wait_bins, run_bins, ready_oldest_seconds, captured_on)
    SELECT name, deferred_count, queued_count, ready_count, active_count, failed_count, total_count,
           created_delta, completed_delta, failed_delta, delta_seconds, delta_on,
           wait_bins, run_bins, ready_oldest_seconds, ` + q(s, "job_now()") + `
    FROM ` + q(s, "queue") + `
    WHERE name = ANY($1::text[])
  `
}

// trueUpWindows is every recorded snapshot of the queues $1 in the true-up's reach, each with its
// queue's anchor h; the windows a true-up revises are the rows with delta_on > h (trueUpWindows,
// plans.ts:4669-4689). A snapshot's window runs from the previous snapshot's delta_on to its own.
func trueUpWindows(s string) string {
	return `
      SELECT x.id, x.captured_on, x.name, x.delta_on, x.created_delta, x.completed_delta, x.failed_delta,
        ` + trueUpAnchorAt("x.b", "x.f") + ` AS h
      FROM (
        SELECT s.id, s.captured_on, s.name, s.delta_on, s.created_delta, s.completed_delta, s.failed_delta,
          COALESCE(
            max(CASE WHEN ` + trueUpAnchor(s) + ` THEN s.delta_on END)
              OVER (PARTITION BY s.name),
            min(s.delta_on) OVER (PARTITION BY s.name)
          ) AS b,
          min(CASE WHEN ` + trueUpRetentionFloor(s, "q") + ` THEN s.delta_on END) OVER (PARTITION BY s.name) AS f
        FROM ` + q(s, "queue_stats") + ` s
        JOIN ` + q(s, "queue") + ` q ON q.name = s.name
        WHERE s.name = ANY($1::text[]) AND ` + trueUpReach(s) + `
      ) x`
}

// TrueUpQueueStats raises the counters of the recent snapshots of the queues $1 (text[]) on table
// for jobs that committed after the pass that counted their window (trueUpQueueStats,
// plans.ts:4720-4793). The monitor runs it for the queues whose count returned "trueUp". $2 is the
// advisory lock name pgdb.AdvisoryLockName(schema, LockQueueStats); run it inside
// pgdb.Transaction.
//
// Each job is placed in its window by width_bucket over the windows' ends, counted per window and
// compared with the snapshot. Counters only rise: retention removes rows a window already counted.
// It takes the stats try-lock so two instances do not both scan. It returns one row, "raised" (the
// snapshots it raised) and "pinSeconds", when it ran, and none when another instance held the lock.
func TrueUpQueueStats(s, table string) string {
	lock, guard := tryLock("$2")
	jobs := q(s, table)
	stats := q(s, "queue_stats")
	return `
    WITH ` + lock + `win AS (
      SELECT w.*, row_number() OVER (PARTITION BY w.name ORDER BY w.delta_on, w.captured_on) AS i
      FROM (` + trueUpWindows(s) + `) w
      WHERE w.delta_on > w.h` + guard + `
    ),
    th AS (
      SELECT w.name, w.h, array_prepend(w.h, array_agg(w.delta_on ORDER BY w.i)) AS t
      FROM win w
      GROUP BY w.name, w.h
    ),
    binned AS (
      SELECT j.name, width_bucket(j.created_on, th.t) AS cb, NULL::int AS fb, j.state
      FROM th
      JOIN ` + jobs + ` j ON j.name = th.name AND j.created_on >= th.h
      UNION ALL
      SELECT j.name, NULL::int AS cb, width_bucket(j.completed_on, th.t) AS fb, j.state
      FROM th
      JOIN ` + jobs + ` j ON j.name = th.name AND j.completed_on >= th.h
      WHERE j.state IN ('` + StateCompleted + `', '` + StateFailed + `')
    ),
    grouped AS (
      SELECT name, cb, fb, state, count(*)::int AS n
      FROM binned
      WHERE cb IS NOT NULL OR fb IS NOT NULL
      GROUP BY 1, 2, 3, 4
    ),
    counted AS (
      SELECT name, cb AS i, sum(n)::int AS created, 0 AS completed, 0 AS failed
      FROM grouped WHERE cb IS NOT NULL GROUP BY 1, 2
      UNION ALL
      SELECT name, fb AS i, 0,
        COALESCE(sum(n) FILTER (WHERE state = '` + StateCompleted + `'), 0)::int,
        COALESCE(sum(n) FILTER (WHERE state = '` + StateFailed + `'), 0)::int
      FROM grouped WHERE fb IS NOT NULL GROUP BY 1, 2
    ),
    recount AS (
      SELECT w.id, w.captured_on,
        sum(c.created)::int AS created, sum(c.completed)::int AS completed, sum(c.failed)::int AS failed
      FROM win w
      JOIN counted c ON c.name = w.name AND c.i = w.i
      GROUP BY w.id, w.captured_on
    ),
    raised AS (
      UPDATE ` + stats + ` s SET
        created_delta = GREATEST(s.created_delta, r.created),
        completed_delta = GREATEST(s.completed_delta, r.completed),
        failed_delta = GREATEST(s.failed_delta, r.failed)
      FROM recount r
      WHERE s.id = r.id AND s.captured_on = r.captured_on` + guard + `
        AND (r.created > s.created_delta OR r.completed > s.completed_delta OR r.failed > s.failed_delta)
      RETURNING s.id
    )
    SELECT (SELECT count(*) FROM raised)::int AS raised, ` + pinSeconds + ` as "pinSeconds"
    WHERE true` + guard + `
  `
}

// QueueStatsHistory reads the recorded snapshots of queue $1, newest first (getQueueStatsHistory,
// plans.ts:2350-2377). $2 and $3 (timestamptz, NULL for an open side) bound captured_on inclusively,
// $4 (int) caps the rows. Columns, in order: "deferredCount", "queuedCount", "readyCount",
// "activeCount", "failedCount", "totalCount", "capturedOn", "createdDelta", "completedDelta",
// "failedDelta", "deltaSeconds", "deltaOn", "waitBins", "runBins" and "readyOldestSeconds".
func QueueStatsHistory(s string) string {
	return `
    SELECT
      deferred_count as "deferredCount",
      queued_count   as "queuedCount",
      ready_count    as "readyCount",
      active_count   as "activeCount",
      failed_count   as "failedCount",
      total_count    as "totalCount",
      captured_on    as "capturedOn",
      created_delta   as "createdDelta",
      completed_delta as "completedDelta",
      failed_delta    as "failedDelta",
      delta_seconds   as "deltaSeconds",
      delta_on        as "deltaOn",
      wait_bins       as "waitBins",
      run_bins        as "runBins",
      ready_oldest_seconds as "readyOldestSeconds"
    FROM ` + q(s, "queue_stats") + `
    WHERE name = $1
      AND ($2::timestamptz IS NULL OR captured_on >= $2::timestamptz)
      AND ($3::timestamptz IS NULL OR captured_on <= $3::timestamptz)
    ORDER BY captured_on DESC
    LIMIT $4::int
  `
}

// StatsAggregate is how QueueStatsHistoryBucketed collapses a bucket's counts.
type StatsAggregate string

// The aggregates of a bucketed history (STATS_AGG, plans.ts:2384-2388).
const (
	AggregateMax StatsAggregate = "max"
	AggregateMin StatsAggregate = "min"
	AggregateAvg StatsAggregate = "avg"
)

// statsAgg is each aggregate over a count column, cast back to int; avg rounds.
var statsAgg = map[StatsAggregate]func(column string) string{
	AggregateMax: func(c string) string { return `max(` + c + `)::int` },
	AggregateMin: func(c string) string { return `min(` + c + `)::int` },
	AggregateAvg: func(c string) string { return `round(avg(` + c + `))::int` },
}

// QueueStatsHistoryBucketed reads the recorded snapshots of queue $1 downsampled into time buckets
// aligned to the Unix epoch, newest first (getQueueStatsHistoryBucketed, plans.ts:2428-2564). $2
// and $3 (timestamptz or NULL) bound the range and $4 (int) caps the buckets. With auto false, $5
// (int) is the bucket width in seconds. With auto, $5 is the most buckets wanted: the width is the
// range over $5, the range being $2 and $3 narrowed to the recorded snapshots, and the result is
// capped at the smaller of $4 and $5. It returns the columns of QueueStatsHistory, "capturedOn"
// being the start of the bucket. It panics on an aggregate other than the three constants.
//
// The counts are collapsed with aggregate and bucketed by captured_on. The deltas and
// deltaSeconds are summed and bucketed by delta_on, the end of the window they cover, so they sit
// beside the counts of that time; readyOldestSeconds is the largest and deltaOn the latest. Counters
// whose bucket holds no snapshot are folded into the newest bucket at or before it that does, or
// into the first bucket when none precedes, so every bucket has counts behind it. The histograms
// of the passes placed in a bucket are added slot by slot; a bucket no pass measured has none. The
// newest bucket's counters stay NULL until the pass that counts its window has run.
func QueueStatsHistoryBucketed(s string, aggregate StatsAggregate, auto bool) string {
	agg, ok := statsAgg[aggregate]
	if !ok {
		panic("plans: unknown stats aggregate " + string(aggregate))
	}
	stats := q(s, "queue_stats")
	widthCTE := `WITH w AS (SELECT greatest($5::int, 1)::bigint AS secs)`
	limit := `$4::int`
	if auto {
		widthCTE = `WITH extent AS (
         SELECT min(captured_on) AS lo, max(captured_on) AS hi
         FROM ` + stats + `
         WHERE name = $1
       ),
       bounds AS (
         SELECT
           greatest(coalesce($2::timestamptz, lo), lo) AS lo,
           least(coalesce($3::timestamptz, hi), hi)    AS hi
         FROM extent
       ),
       w AS (
         SELECT greatest(1, ceil(extract(epoch from (hi - lo))::float8 / greatest($5::int, 1)::float8)::bigint) AS secs
         FROM bounds
       )`
		limit = `least($4::int, $5::int)`
	}
	bucket := func(column string) string {
		return `to_timestamp(floor(extract(epoch from ` + column + `)::float8 / w.secs::float8) * w.secs::float8)`
	}
	from := `($2::timestamptz IS NULL OR `
	to := `($3::timestamptz IS NULL OR `
	return `
    ` + widthCTE + `,
    gauges AS (
      SELECT
        ` + bucket("captured_on") + ` as bucket,
        ` + agg("deferred_count") + ` as "deferredCount",
        ` + agg("queued_count") + `   as "queuedCount",
        ` + agg("ready_count") + `    as "readyCount",
        ` + agg("active_count") + `   as "activeCount",
        ` + agg("failed_count") + `   as "failedCount",
        ` + agg("total_count") + `    as "totalCount"
      FROM ` + stats + `, w
      WHERE name = $1
        AND ` + from + `captured_on >= $2::timestamptz)
        AND ` + to + `captured_on <= $3::timestamptz)
      GROUP BY 1
    ),
    counters AS (
      SELECT
        ` + bucket("delta_on") + ` as bucket,
        sum(created_delta)::int   as "createdDelta",
        sum(completed_delta)::int as "completedDelta",
        sum(failed_delta)::int    as "failedDelta",
        sum(delta_seconds)::int   as "deltaSeconds",
        max(delta_on)             as "deltaOn",
        max(ready_oldest_seconds) as "readyOldestSeconds"
      FROM ` + stats + `, w
      WHERE name = $1
        AND delta_on IS NOT NULL
        AND ` + from + `delta_on >= $2::timestamptz)
        AND ` + to + `delta_on <= $3::timestamptz)
      GROUP BY 1
    ),
    placed AS (
      SELECT
        COALESCE(
          max(g.bucket) OVER (ORDER BY COALESCE(g.bucket, c.bucket) ROWS UNBOUNDED PRECEDING),
          min(g.bucket) OVER ()
        ) as bucket,
        g."deferredCount",
        g."queuedCount",
        g."readyCount",
        g."activeCount",
        g."failedCount",
        g."totalCount",
        c."createdDelta",
        c."completedDelta",
        c."failedDelta",
        c."deltaSeconds",
        c."deltaOn",
        c."readyOldestSeconds",
        c.bucket as "counterBucket"
      FROM gauges g
        FULL JOIN counters c ON c.bucket = g.bucket
    ),
    passes AS (
      SELECT ` + bucket("delta_on") + ` as "counterBucket", wait_bins, run_bins
      FROM ` + stats + `, w
      WHERE name = $1
        AND delta_on IS NOT NULL
        AND wait_bins IS NOT NULL
        AND ` + from + `delta_on >= $2::timestamptz)
        AND ` + to + `delta_on <= $3::timestamptz)
    ),
    slots AS (
      SELECT p.bucket, u.slot, coalesce(sum(u.w), 0)::int AS w, coalesce(sum(u.r), 0)::int AS r
      FROM (SELECT DISTINCT bucket, "counterBucket" FROM placed) p
        JOIN passes ps ON ps."counterBucket" = p."counterBucket",
        unnest(ps.wait_bins, ps.run_bins) WITH ORDINALITY AS u(w, r, slot)
      GROUP BY 1, 2
    ),
    histograms AS (
      SELECT
        bucket,
        array_agg(w ORDER BY slot) as "waitBins",
        array_agg(r ORDER BY slot) as "runBins"
      FROM slots
      GROUP BY 1
    ),
    folded AS (
    SELECT
      bucket as "capturedOn",
      max("deferredCount")::int as "deferredCount",
      max("queuedCount")::int   as "queuedCount",
      max("readyCount")::int    as "readyCount",
      max("activeCount")::int   as "activeCount",
      max("failedCount")::int   as "failedCount",
      max("totalCount")::int    as "totalCount",
      sum("createdDelta")::int   as "createdDelta",
      sum("completedDelta")::int as "completedDelta",
      sum("failedDelta")::int    as "failedDelta",
      sum("deltaSeconds")::int   as "deltaSeconds",
      max("deltaOn")             as "deltaOn",
      max("readyOldestSeconds")::int as "readyOldestSeconds"
    FROM placed
    WHERE bucket IS NOT NULL
    GROUP BY 1
    )
    SELECT
      f."deferredCount", f."queuedCount", f."readyCount", f."activeCount", f."failedCount",
      f."totalCount", f."capturedOn", f."createdDelta", f."completedDelta", f."failedDelta",
      f."deltaSeconds", f."deltaOn", h."waitBins", h."runBins", f."readyOldestSeconds"
    FROM folded f
      LEFT JOIN histograms h ON h.bucket = f."capturedOn"
    ORDER BY f."capturedOn" DESC
    LIMIT ` + limit + `
  `
}
