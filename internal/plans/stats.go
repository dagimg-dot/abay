package plans

import (
	"strconv"
	"strings"

	"github.com/dagimg-dot/abay/internal/pgdb"
)

// Statements of the queue statistics cache, ported from pg-boss 12.41.0 src/plans.ts: the
// aggregate that counts a set of queues (getQueueStats), the monitor's write of those counts to the
// queue rows (cacheQueueStats), the forced refresh of one queue (refreshQueueStats), the read of the
// cached counts (getQueueStatsCache), the monitor backoff (setMonitorBackoff), and the two catalog
// reads of the vacuum check (getJobTableGarbage, getXminHorizon).
//
// pg-boss computes the throughput counters (created, completed and failed deltas, the latency
// histograms, readyOldestSeconds and the true-up flag) in the same aggregate, but only with
// persistQueueStats, which also writes the queue_stats history. abay has no history yet, so these
// builders port the gauge half (throughput = false). The history adds the throughput half.
//
// Where pg-boss interpolates the queue names, these bind them as $1 (text[]).

// LockQueueStats is the advisory lock key the stats aggregate takes with a try-lock, shared by
// CacheQueueStats and RefreshQueueStats ('queue-stats', plans.ts:5044-5060, 5171-5174). pgdb's
// AdvisoryLockName combines it with the schema.
const LockQueueStats = "queue-stats"

// ReadyHistorySize is how many recent ready counts queue.ready_history keeps, newest first
// (READY_HISTORY_SIZE, plans.ts:5038).
const ReadyHistorySize = 60

// liveStates are the states job_i14 holds, written as its predicate so the planner matches the
// index (LIVE_STATES, plans.ts:130).
const liveStates = `state IN ('` + StateCreated + `', '` + StateRetry + `', '` + StateActive + `', '` + StateFailed + `')`

// pinSeconds is how long the current transaction has held its snapshot, by the server's clock
// (PIN_SECONDS_SQL, plans.ts:5041). clock_timestamp() is evaluated as rows are returned, after the
// aggregate ran.
const pinSeconds = `EXTRACT(EPOCH FROM (clock_timestamp() - transaction_timestamp()))::float8`

// deltaWindowEnd is the end of the window the counts take finished jobs up to: DeltaLagSeconds behind
// job_now(), so a completion stamped before a pass but committed after it is still ahead of
// retained_on (deltaWindowEnd, plans.ts:4586-4588).
func deltaWindowEnd(s string) string {
	return `(` + q(s, "job_now()") + ` - interval '` + strconv.Itoa(DeltaLagSeconds) + ` seconds')`
}

// tryLock is the try-lock CTE and its guard (tryAdvisoryLock, plans.ts:5273-5282). The lock name is
// bound at param. A lost race skips the scan rather than running it, and the guard also gates the
// UPDATE: an empty stats CTE would otherwise still LEFT JOIN and write every count to zero.
func tryLock(param string) (cte, guard string) {
	return `lock AS MATERIALIZED (SELECT pg_try_advisory_xact_lock(` + pgdb.AdvisoryLockKeySQL(param) + `) AS got),
    `, ` AND (SELECT got FROM lock)`
}

// QueueStats is the aggregate that counts every gauge of the queues $1 (text[]) on table
// (getQueueStats with throughput off, plans.ts:4873-5018). It returns one row per name of $1, with
// zeros for a queue that has no live jobs: "deferredCount", "queuedCount", "readyCount",
// "blockedCount", "activeCount", "failedCount", "liveCount" (waiting, active and failed),
// "retainedSince" and "retainedRecent" (completed and cancelled jobs that finished since the queue's
// retained_on, up to the lagged window end and after it), "retainedFrom" (the retained_on they were
// counted from) and "singletonsActive".
//
// A queued job is exactly one of blocked, deferred or ready, so the three add up to "queuedCount".
// Blocked wins over deferred: a job whose parent has not finished cannot run when its start_after
// comes round. The live counts are one index-only scan of job_i14, whose predicate liveStates
// repeats, and the retained counts read job_i16.
func QueueStats(s, table string) string {
	now := q(s, "job_now()")
	jobs := q(s, table)
	queued := `j.state < '` + StateActive + `'`
	blocked := queued + ` AND j.blocked`
	deferred := queued + ` AND NOT j.blocked AND j.start_after > ` + now
	ready := queued + ` AND NOT j.blocked AND j.start_after <= ` + now
	retained := `state IN ('` + StateCompleted + `', '` + StateCancelled + `')`
	end := deltaWindowEnd(s)
	return `
    SELECT
        n.name,
        COALESCE(live."deferredCount", 0) as "deferredCount",
        COALESCE(live."queuedCount", 0) as "queuedCount",
        COALESCE(live."readyCount", 0) as "readyCount",
        COALESCE(live."blockedCount", 0) as "blockedCount",
        COALESCE(live."activeCount", 0) as "activeCount",
        COALESCE(live."failedCount", 0) as "failedCount",
        COALESCE(live."liveCount", 0) as "liveCount",
        since."retainedSince",
        since."retainedRecent",
        since."retainedFrom",
        singletons."singletonsActive"
      FROM unnest($1::text[]) AS n(name)
      LEFT JOIN (
        SELECT
            j.name,
            (count(*) FILTER (WHERE ` + deferred + `))::int as "deferredCount",
            (count(*) FILTER (WHERE ` + blocked + `))::int as "blockedCount",
            (count(*) FILTER (WHERE ` + ready + `))::int as "readyCount",
            (count(*) FILTER (WHERE ` + queued + `))::int as "queuedCount",
            (count(*) FILTER (WHERE j.state = '` + StateActive + `'))::int as "activeCount",
            (count(*) FILTER (WHERE j.state = '` + StateFailed + `'))::int as "failedCount",
            count(*)::int as "liveCount"
          FROM ` + jobs + ` j
          WHERE j.name = ANY($1::text[]) AND ` + liveStates + `
          GROUP BY 1
      ) live ON live.name = n.name
      LEFT JOIN LATERAL (
        SELECT qr.retained_on as "retainedFrom",
          (SELECT count(*)::int
            FROM ` + jobs + ` j
            WHERE j.name = qr.name
              AND j.completed_on > qr.retained_on
              AND j.completed_on <= ` + end + `
              AND ` + retained + `) as "retainedSince",
          (SELECT count(*)::int
            FROM ` + jobs + ` j
            WHERE j.name = qr.name
              AND j.completed_on > GREATEST(qr.retained_on, ` + end + `)
              AND j.completed_on <= ` + now + `
              AND ` + retained + `) as "retainedRecent"
        FROM ` + q(s, "queue") + ` qr
        WHERE qr.name = n.name
      ) since ON true
      LEFT JOIN (
        SELECT j.name, array_agg(j.singleton_key) as "singletonsActive"
          FROM ` + jobs + ` j
          WHERE j.name = ANY($1::text[])
            AND j.state = '` + StateActive + `'
            AND j.policy IN ('` + PolicySingleton + `','` + PolicyStately + `')
          GROUP BY 1
      ) singletons ON singletons.name = n.name
  `
}

// retainedAssignments is the SET clause for retained_count, retained_on and total_count, from the
// aggregate's live count and the jobs that finished since retained_on (retainedAssignments,
// plans.ts:5020-5036). The finished jobs are added only if retained_on is still the watermark they
// were counted from: a maintenance pass or a forced refresh that moved it in the meantime has
// counted them already. For a queue no maintenance pass has reached yet (retained_count NULL),
// total_count is the larger of the live jobs and total_count as it was.
func retainedAssignments(s string) string {
	end := deltaWindowEnd(s)
	counted := `queue.retained_on IS NOT DISTINCT FROM stats."retainedFrom"`
	live := `COALESCE(stats."liveCount", 0)`
	retained := `CASE WHEN ` + counted + ` THEN queue.retained_count + COALESCE(stats."retainedSince", 0) ELSE queue.retained_count END`
	return `
      retained_count = ` + retained + `,
      retained_on = CASE WHEN ` + counted + ` AND queue.retained_on IS NOT NULL THEN GREATEST(queue.retained_on, ` + end + `) ELSE queue.retained_on END,
      total_count = CASE
        WHEN queue.retained_count IS NULL THEN GREATEST(queue.total_count, ` + live + `)
        WHEN ` + counted + ` THEN ` + live + ` + ` + retained + ` + COALESCE(stats."retainedRecent", 0)
        ELSE queue.total_count
      END,`
}

// gaugeAssignments is the SET clause of the counts both statements that count write.
const gaugeAssignments = `
      deferred_count = COALESCE(stats."deferredCount", 0),
      blocked_count = COALESCE(stats."blockedCount", 0),
      queued_count = COALESCE(stats."queuedCount", 0),
      ready_count = COALESCE(stats."readyCount", 0),
      active_count = COALESCE(stats."activeCount", 0),
      failed_count = COALESCE(stats."failedCount", 0),`

// CacheQueueStats is the monitor's count of a claimed chunk of queues, written to their rows
// (cacheQueueStats with throughput off, plans.ts:5044-5145). Run it inside pgdb.Transaction, for the
// lock and idle timeouts pg-boss's transaction() sets. $1 is the queue names (text[]), $2 the
// advisory lock name pgdb.AdvisoryLockName(schema, LockQueueStats).
//
// It takes the stats lock with a try-lock. The instance that gets it counts the queues of $1 with
// QueueStats and writes every gauge, the retained count and total_count, singletons_active,
// monitor_on and ready_history, and returns one row per queue it wrote: name, "queuedCount",
// "warningQueueSize" (the queue's warning_queued) and "pinSeconds", how long the transaction has
// held its snapshot by the server's clock. An instance that does not get the lock scans nothing,
// writes no count, hands back the monitor claim on the queues of $1 (monitor_claim_on = NULL, so
// they are due again from monitor_on at the next pass of any instance) and returns no rows.
//
// monitor_on is stamped only here and by RefreshQueueStats, never by the claim, so it says when the
// counts were written. The queue rows are locked in name order after the aggregate has run (its
// count over stats finishes the scan first), so no queue row stays locked through the job table
// scan.
func CacheQueueStats(s, table string) string {
	lock, guard := tryLock("$2")
	queue := q(s, "queue")
	release := `released AS (
      UPDATE ` + queue + ` SET monitor_claim_on = NULL
      FROM (
        SELECT name
        FROM ` + queue + `
        WHERE name = ANY($1::text[]) AND NOT (SELECT got FROM lock)
        ORDER BY name
        FOR NO KEY UPDATE
      ) r
      WHERE queue.name = r.name
    ),
    `
	return `
    WITH ` + lock + release + `stats AS (SELECT * FROM (` + QueueStats(s, table) + `) agg WHERE true` + guard + `)
    UPDATE ` + queue + ` SET` + gaugeAssignments + retainedAssignments(s) + `
      singletons_active = stats."singletonsActive",
      monitor_on = ` + q(s, "job_now()") + `,
      ready_history = (
        SELECT COALESCE(array_agg(v ORDER BY ord), '{}'::int[])
        FROM (
          SELECT v, ord
          FROM (
            SELECT COALESCE(stats."readyCount", 0)::int AS v, 0::bigint AS ord
            UNION ALL
            SELECT h.v, h.ord
            FROM unnest(COALESCE(queue.ready_history, '{}'::int[])) WITH ORDINALITY AS h(v, ord)
          ) merged
          ORDER BY ord
          LIMIT ` + strconv.Itoa(ReadyHistorySize) + `
        ) capped
      )
    FROM (
      SELECT name
      FROM ` + queue + `
      WHERE name = ANY($1::text[])` + guard + `
        AND (SELECT count(*) FROM stats) >= 0
      ORDER BY name
      FOR NO KEY UPDATE
    ) q
    LEFT JOIN stats ON stats.name = q.name
    WHERE queue.name = q.name` + guard + `
    RETURNING
      queue.name,
      queue.queued_count as "queuedCount",
      queue.warning_queued as "warningQueueSize",
      ` + pinSeconds + ` as "pinSeconds"
  `
}

// statsColumns are the cached counts StatsCache and RefreshQueueStats return, in scan order:
// "deferredCount", "queuedCount", "readyCount", "activeCount", "failedCount", "totalCount" and
// "capturedOn" (monitor_on). prefix qualifies the queue table's columns.
func statsColumns(prefix string) string {
	return `
      ` + prefix + `deferred_count as "deferredCount",
      ` + prefix + `queued_count   as "queuedCount",
      ` + prefix + `ready_count    as "readyCount",
      ` + prefix + `active_count   as "activeCount",
      ` + prefix + `failed_count   as "failedCount",
      ` + prefix + `total_count    as "totalCount",
      ` + prefix + `monitor_on     as "capturedOn"`
}

// RefreshQueueStats recounts one queue on table and writes the counts back to its row, monitor_on
// included, so later reads are served from the cache again (refreshQueueStats, plans.ts:5171-5210).
// It backs Client.GetQueueStats when the cache is older than its budget. $1 is the queue name as a
// one-element text[]; without firstCapture, $2 is the advisory lock name
// pgdb.AdvisoryLockName(schema, LockQueueStats). It returns the statsColumns of the queue it wrote.
//
// It shares the monitor's try-lock, so it never overlaps a monitor aggregate or another refresh. No
// row is the outcome of losing that race: the caller serves the counts it already holds. With
// firstCapture, for a queue never counted (monitor_on NULL), it takes no lock: there are no cached
// counts to fall back on, only the columns' default zeros, and the scan it runs is what fills them,
// so it happens at most once per queue. It never counts throughput, so it leaves delta_on alone.
func RefreshQueueStats(s, table string, firstCapture bool) string {
	lock, guard := "", ""
	if !firstCapture {
		lock, guard = tryLock("$2")
	}
	return `
    WITH ` + lock + `stats AS (SELECT * FROM (` + QueueStats(s, table) + `) agg WHERE true` + guard + `)
    UPDATE ` + q(s, "queue") + ` SET` + gaugeAssignments + retainedAssignments(s) + `
      singletons_active = stats."singletonsActive",
      monitor_on = ` + q(s, "job_now()") + `
    FROM (
      SELECT q.name
      FROM unnest($1::text[]) AS q(name)
    ) q
    LEFT JOIN stats ON stats.name = q.name
    WHERE queue.name = q.name` + guard + `
    RETURNING` + statsColumns("queue.") + `
  `
}

// StatsCache reads one queue's cached counts (getQueueStatsCache, plans.ts:2323-2348, the gauge
// columns). $1 is the queue name. It returns the statsColumns, then "table", "cacheAgeMs" (how old
// monitor_on is by job_now(), in milliseconds, NULL when the queue was never counted) and
// "monitorBackoff" (whether version.monitor_backoff_on is in the future). No row means no such
// queue.
func StatsCache(s string) string {
	now := q(s, "job_now()")
	return `
    SELECT` + statsColumns("") + `,
      table_name     as "table",
      (extract(epoch from (` + now + ` - monitor_on)) * 1000)::float8 as "cacheAgeMs",
      COALESCE((SELECT monitor_backoff_on > ` + now + ` FROM ` + q(s, "version") + `), false) as "monitorBackoff"
    FROM ` + q(s, "queue") + `
    WHERE name = $1
  `
}

// Monitor backoff bounds (plans.ts:1553-1560).
const (
	// MonitorPinBudgetRatio is how much of autovacuum_naptime the stats aggregates of one pass may
	// pin the horizon for before the backoff engages (MONITOR_PIN_BUDGET_RATIO): 6 s at the default
	// 60 s naptime.
	MonitorPinBudgetRatio = 0.1
	// MonitorBackoffMaxSeconds caps the part of the backoff that grows with the pin
	// (MONITOR_BACKOFF_MAX_SECONDS).
	MonitorBackoffMaxSeconds = 600
	// MonitorBackoffCapSeconds caps the backoff, for a server whose naptime is itself very long
	// (MONITOR_BACKOFF_CAP_SECONDS).
	MonitorBackoffCapSeconds = 3600
)

// SetMonitorBackoff defers the next stats aggregate after a pass whose aggregates pinned the
// horizon for $1 seconds (float8) (setMonitorBackoff, plans.ts:1590-1618). When $1 is over
// MonitorPinBudgetRatio of the server's autovacuum_naptime, it moves version.monitor_backoff_on out
// to job_now() plus the larger of two naptimes and $1 (capped), and returns one row:
// "naptimeSeconds", "backoffSeconds" (the time left on the deadline now in force) and
// "backoffUntil". Otherwise it changes nothing and returns no row. The deadline only ever moves
// outward, so a short pass on one instance cannot cut short a long backoff another wrote.
func SetMonitorBackoff(s string) string {
	now := q(s, "job_now()")
	return `
    WITH budget AS (
      SELECT
        naptime,
        LEAST(
          GREATEST(2 * naptime, LEAST($1::float8, ` + strconv.Itoa(MonitorBackoffMaxSeconds) + `)),
          ` + strconv.Itoa(MonitorBackoffCapSeconds) + `
        ) AS backoff
      FROM (
        SELECT EXTRACT(EPOCH FROM current_setting('autovacuum_naptime')::interval)::float8 AS naptime
      ) n
    )
    UPDATE ` + q(s, "version") + ` v
    SET monitor_backoff_on = GREATEST(
      COALESCE(v.monitor_backoff_on, ` + now + `),
      ` + now + ` + make_interval(secs => b.backoff)
    )
    FROM budget b
    WHERE $1::float8 > ` + strconv.FormatFloat(MonitorPinBudgetRatio, 'f', -1, 64) + ` * b.naptime
    RETURNING
      b.naptime  as "naptimeSeconds",
      EXTRACT(EPOCH FROM (v.monitor_backoff_on - ` + now + `))::float8 as "backoffSeconds",
      v.monitor_backoff_on as "backoffUntil"
  `
}

// JobTableGarbage reads the dead-tuple accounting of the schema's job tables and the autovacuum
// settings each is measured against (getJobTableGarbage, plans.ts:6352-6375, every job table). $1
// is the resolved schema name (schema.Resolve). One row per job table: name, "liveTuples",
// "deadTuples", "lastVacuum" (the later of the last autovacuum and manual vacuum, Unix milliseconds,
// NULL when neither ran), "vacuumAgeSeconds", "threshold" and "scaleFactor" (the table's storage
// parameters, else the server's settings), and "autovacuumEnabled". It reads real time (now()), not
// job_now(): it compares against timestamps PostgreSQL wrote.
func JobTableGarbage(s string) string {
	return `
    SELECT t.relname as name,
      s.n_live_tup as "liveTuples",
      s.n_dead_tup as "deadTuples",
      (extract(epoch from GREATEST(s.last_autovacuum, s.last_vacuum)) * 1000)::float8 as "lastVacuum",
      extract(epoch from (now() - GREATEST(s.last_autovacuum, s.last_vacuum)))::int as "vacuumAgeSeconds",
      coalesce((SELECT option_value::int FROM pg_options_to_table(t.reloptions)
                 WHERE option_name = 'autovacuum_vacuum_threshold'),
               current_setting('autovacuum_vacuum_threshold')::int) as "threshold",
      coalesce((SELECT option_value::float8 FROM pg_options_to_table(t.reloptions)
                 WHERE option_name = 'autovacuum_vacuum_scale_factor'),
               current_setting('autovacuum_vacuum_scale_factor')::float8) as "scaleFactor",
      coalesce((SELECT option_value::boolean FROM pg_options_to_table(t.reloptions)
                 WHERE option_name = 'autovacuum_enabled'), true) as "autovacuumEnabled"
    FROM pg_catalog.pg_class t
    JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
    JOIN pg_catalog.pg_stat_user_tables s ON s.relid = t.oid
    WHERE n.nspname = $1
      AND t.relkind = 'r'
      AND t.relname IN (SELECT table_name FROM ` + q(s, "queue") + ` UNION SELECT '` + BaseJobTable + `' UNION SELECT '` + CommonJobTable + `')
  `
}

// XminSource names a source that can hold the MVCC horizon back (XminHorizonSource, plans.ts:6244).
type XminSource string

// The horizon sources, in pg-boss's order (XMIN_HORIZON_SOURCES, plans.ts:6219-6242).
const (
	XminBackends     XminSource = "backends"
	XminSlots        XminSource = "slots"
	XminSlotsCatalog XminSource = "slotsCatalog"
	XminStandbys     XminSource = "standbys"
	XminPrepared     XminSource = "prepared"
)

// XminSources is every horizon source, in pg-boss's order.
var XminSources = []XminSource{XminBackends, XminSlots, XminSlotsCatalog, XminStandbys, XminPrepared}

// xminSourceSQL reads each source's oldest holder, in transactions (age()). backends counts only
// backends whose transaction was already open when the failed vacuum ($1) ran, or whose start this
// role cannot read (NULL xact_start), which is how another role's backend appears.
var xminSourceSQL = map[XminSource]string{
	XminBackends:     `SELECT max(age(backend_xmin)) FROM pg_catalog.pg_stat_activity WHERE backend_xmin IS NOT NULL AND (xact_start IS NULL OR xact_start < $1)`,
	XminSlots:        `SELECT max(age(xmin)) FROM pg_catalog.pg_replication_slots WHERE xmin IS NOT NULL`,
	XminSlotsCatalog: `SELECT max(age(catalog_xmin)) FROM pg_catalog.pg_replication_slots WHERE catalog_xmin IS NOT NULL`,
	XminStandbys:     `SELECT max(age(backend_xmin)) FROM pg_catalog.pg_stat_replication WHERE backend_xmin IS NOT NULL`,
	XminPrepared:     `SELECT max(age(transaction)) FROM pg_catalog.pg_prepared_xacts`,
}

// XminHorizon reads how far behind the MVCC horizon is per source, in transactions (getXminHorizon,
// plans.ts:6258-6333). sources must not be empty. One row: one column per source, named as the
// source, NULL when it holds nothing; "oldestTransactionSeconds"; and, when sources include
// XminBackends, "backendHolder" (jsonb: pid, applicationName, userName, state, age and xactSeconds
// of the oldest holding backend other than this one, or NULL), "opaqueBackends" (backends holding
// the horizon whose transaction start this role cannot read) and "selfApplicationName". $1, the
// time of the vacuum that reclaimed nothing (timestamptz), is a parameter only when sources include
// XminBackends. The query text of a backend is never read: it can carry another application's
// literals.
func XminHorizon(sources []XminSource) string {
	if len(sources) == 0 {
		panic("plans: XminHorizon needs at least one source")
	}
	cols := make([]string, 0, len(sources))
	backends := false
	for _, src := range sources {
		sql, ok := xminSourceSQL[src]
		if !ok {
			panic("plans: unknown xmin horizon source " + string(src))
		}
		backends = backends || src == XminBackends
		cols = append(cols, `(`+sql+`) as "`+string(src)+`"`)
	}
	identity := ""
	if backends {
		identity = `,
      (SELECT to_jsonb(h) FROM (
        SELECT
          pid,
          application_name                                    as "applicationName",
          usename::text                                       as "userName",
          state,
          age(backend_xmin)                                   as age,
          extract(epoch from (now() - xact_start))::int       as "xactSeconds"
        FROM pg_catalog.pg_stat_activity
        WHERE backend_xmin IS NOT NULL
          AND (xact_start IS NULL OR xact_start < $1)
          AND pid <> pg_backend_pid()
        ORDER BY age(backend_xmin) DESC, xact_start NULLS LAST
        LIMIT 1
      ) h) as "backendHolder",
      (SELECT count(*)::int FROM pg_catalog.pg_stat_activity
        WHERE backend_xmin IS NOT NULL AND xact_start IS NULL
          AND pid <> pg_backend_pid()) as "opaqueBackends",
      current_setting('application_name') as "selfApplicationName"`
	}
	return `
    SELECT
      ` + strings.Join(cols, ",\n      ") + `,
      (SELECT max(extract(epoch from (now() - xact_start)))::int
         FROM pg_catalog.pg_stat_activity
        WHERE backend_xmin IS NOT NULL AND xact_start IS NOT NULL) as "oldestTransactionSeconds"` + identity + `
  `
}
