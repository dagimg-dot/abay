package plans

// Statements of the supervisor (internal/supervisor), ported from pg-boss 12.41.0 src/plans.ts: the
// per-queue interval claims on queue.monitor_claim_on and queue.maintain_on, the hand-back of an
// unfinished maintain claim, the retention sweep, the retained-count bookkeeping that follows it and
// the dependency cleanup. The expiry sweeps (FailJobsByTimeout, FailJobsByHeartbeat) are in job.go.
//
// Where pg-boss interpolates a value (claim seconds, queue names, walk cursors, batch sizes and the
// retention watermark), these bind it as a parameter. Each builder documents its parameters.

// DependencyCleanupBatchSize is how many job_dependency keys one batch of CleanupDependencies covers
// (DEPENDENCY_CLEANUP_BATCH_SIZE, plans.ts:5391).
const DependencyCleanupBatchSize = 10000

// DeltaLagSeconds is how far behind job_now() the retention sweep counts the completed and cancelled
// jobs it keeps, so a completion committed late is still ahead of the watermark (DELTA_LAG_SECONDS,
// plans.ts:4571).
const DeltaLagSeconds = 10

// DependencySide names the side of a job_dependency row CleanupDependencies walks.
type DependencySide string

// The two sides of a dependency. A row is orphaned when the job on either side is gone.
const (
	DependencyChild  DependencySide = "child"
	DependencyParent DependencySide = "parent"
)

// LockDeletion is the advisory lock key the retention sweep of table runs under (pgdb.Locked), so
// sweeps of one table never overlap across instances (plans.ts:4306).
func LockDeletion(table string) string { return table + "deletion" }

// LockCleanupDependencies is the advisory lock key the dependency cleanup of table runs under
// (plans.ts:5433).
func LockCleanupDependencies(table string) string { return table + "cleanupDependencies" }

// queueRowLock locks the queue rows a multi-row statement writes in name order, skipping rows
// another session holds (queueRowLock and queueClaimSkipLocked, plans.ts:1739-1748; abay runs on
// stock PostgreSQL only, so SKIP LOCKED is always on). Name order keeps two writers from taking the
// same rows in opposite orders and deadlocking. A locked row is in another instance's pass, and the
// next interval claims it again. NO KEY UPDATE is the lock a plain UPDATE of these columns takes; FOR
// UPDATE would also block the KEY SHARE lock a job insert takes on its queue row through the foreign
// key.
const queueRowLock = `ORDER BY name FOR NO KEY UPDATE SKIP LOCKED`

// utcISOText renders a timestamptz column as UTC ISO 8601 text with microseconds, so a value read on
// one connection can be bound on another whose DateStyle or TimeZone differs (utcIsoText,
// plans.ts:2259-2261).
func utcISOText(column string) string {
	return `to_char(` + column + ` AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')`
}

// SupervisedQueues reads the name and physical table ("table") of queues, ordered by name. With
// byNames, $1 is the names (text[]); without, it reads every queue. It is the part of getQueues
// (plans.ts, manager.ts:3285-3294) the supervise pass uses.
func SupervisedQueues(s string, byNames bool) string {
	where := ""
	if byNames {
		where = `WHERE name = ANY($1::text[])`
	}
	return `
    SELECT name, table_name as "table"
    FROM ` + q(s, "queue") + `
    ` + where + `
    ORDER BY name
  `
}

// TrySetQueueMonitorTime is the interval claim of a monitor pass (trySetQueueMonitorTime,
// plans.ts:1525-1546). $1 is the queue names (text[]), $2 the monitor interval in seconds (float8).
// It stamps monitor_claim_on on every queue of $1 whose last claim, else its last stats refresh
// (monitor_on), is at least $2 seconds old by job_now(), or that was never claimed, and returns those
// queues: name, "refreshStats" (false while version.monitor_backoff_on is in the future), "pausedOn"
// and "queuedCount". The instance whose statement returns a queue runs that interval's monitor work
// for it; every other instance's statement leaves it out. The comparison is >= so a clock that
// fires exactly one interval later still wins (plans.ts:1686-1699).
func TrySetQueueMonitorTime(s string) string {
	now := q(s, "job_now()")
	return `
    WITH due AS (
      SELECT name
      FROM ` + q(s, "queue") + `
      WHERE name = ANY($1::text[])
        AND EXTRACT( EPOCH FROM (` + now + ` - COALESCE(monitor_claim_on, monitor_on, ` + now + ` - interval '1 week') ) ) >= $2::float8
      ` + queueRowLock + `
    )
    UPDATE ` + q(s, "queue") + `
    SET monitor_claim_on = ` + now + `
    FROM due
    WHERE queue.name = due.name
    RETURNING queue.name,
      NOT EXISTS (SELECT 1 FROM ` + q(s, "version") + ` WHERE monitor_backoff_on > ` + now + `) as "refreshStats",
      queue.paused_on as "pausedOn",
      queue.queued_count as "queuedCount"
  `
}

// TrySetQueueDeletionTime is the interval claim of a maintenance pass (trySetQueueDeletionTime and
// trySetQueueTimestamp, plans.ts:1620-1622, 1709-1729). $1 is the queue names (text[]), $2 the
// maintenance interval in seconds (float8). It stamps maintain_on on every queue of $1 whose last
// claim is at least $2 seconds old, or that was never claimed, and returns those queues: name and
// "claimedOn", the stamp as UTC ISO text for ReleaseQueueDeletionTime. One statement stamps every
// queue it claims with the same time.
func TrySetQueueDeletionTime(s string) string {
	now := q(s, "job_now()")
	return `
    WITH due AS (
      SELECT name
      FROM ` + q(s, "queue") + `
      WHERE name = ANY($1::text[])
        AND EXTRACT( EPOCH FROM (` + now + ` - COALESCE(maintain_on, ` + now + ` - interval '1 week') ) ) >= $2::float8
      ` + queueRowLock + `
    )
    UPDATE ` + q(s, "queue") + `
    SET maintain_on = ` + now + `
    FROM due
    WHERE queue.name = due.name
    RETURNING queue.name, ` + utcISOText("queue.maintain_on") + ` AS "claimedOn"
  `
}

// ReleaseQueueDeletionTime hands back the maintenance claim on queues a pass claimed but did not
// finish, so they are due again on the next pass instead of a whole maintenance interval later
// (releaseQueueDeletionTime, plans.ts:1624-1644). $1 is the queue names (text[]), $2 the "claimedOn"
// text TrySetQueueDeletionTime returned. A queue another instance has claimed again since carries a
// newer stamp and keeps it.
func ReleaseQueueDeletionTime(s string) string {
	return `
    UPDATE ` + q(s, "queue") + `
    SET maintain_on = NULL
    FROM (
      SELECT name
      FROM ` + q(s, "queue") + `
      WHERE name = ANY($1::text[])
        AND maintain_on = $2::timestamptz
      ` + queueRowLock + `
    ) q
    WHERE queue.name = q.name
  `
}

// retainedStates are the finished states the queue's retained_count counts (RETAINED_STATES,
// plans.ts:133).
const retainedStates = `state IN ('` + StateCompleted + `', '` + StateCancelled + `')`

// Deletion is one batch of the retention sweep over one queue (deletion and deleteJobsBatch,
// plans.ts:4299-4307, 4361-4394). Run it inside pgdb.Locked with LockDeletion(table), each batch in
// its own transaction. Parameters: $1 the queue name, $2 the batch size (keys covered), $3 the
// retention watermark in Unix milliseconds (float8), and with after, $4 the previous batch's
// "walkCursor" (uuid).
//
// Among the next $2 primary keys of the queue after the cursor, it deletes the finished jobs whose
// deletion_seconds have passed since completed_on (0 keeps them forever) and the queued jobs whose
// keep_until has passed. Active jobs are never deleted. It returns one row: "walkCursor", the last
// key the batch covered, or null when fewer than $2 were left and the queue is done; "deleted";
// "deletedRetained", how many of the deleted jobs the queue's retained_count holds (completed and
// cancelled jobs that finished by queue.retained_on); and "retained", how many completed and
// cancelled jobs that finished by $3 the batch left in place.
//
// The batch is bounded by keys covered rather than rows deleted. Nothing indexes the retention
// predicate, so a LIMIT on matching rows would rescan from the start of the queue past the dead
// tuples of the batches before it. The walk over (name, id) covers each row once, and no
// transaction holds more than a batch of row locks or pins the xmin horizon for longer than a batch.
// The batch's upper key comes from an index-only scan. "retained" reads the batch's range a second
// time from the snapshot the delete started with, so it subtracts the jobs the delete removed.
func Deletion(s, table string, after bool) string {
	jobs := q(s, table)
	now := q(s, "job_now()")
	cursor := ""
	if after {
		cursor = `AND id > $4::uuid`
	}
	expired := `(
          (deletion_seconds > 0 AND completed_on + deletion_seconds * interval '1s' < ` + now + `)
          OR
          (state < '` + StateActive + `' AND keep_until < ` + now + `)
        )`
	rangeCond := `name = $1 ` + cursor + `
        AND id <= COALESCE((SELECT id FROM edge), '` + maxUUID + `'::uuid)`
	held := retainedStates + ` AND completed_on <= (SELECT retained_on FROM ` + q(s, "queue") + ` WHERE name = $1)`
	before := retainedStates + ` AND completed_on <= to_timestamp($3::float8 / 1000)`
	return `
    WITH edge AS (
      SELECT id
      FROM ` + jobs + `
      WHERE name = $1 ` + cursor + `
      ORDER BY id
      OFFSET ($2::int - 1)
      LIMIT 1
    ),
    removed AS (
      DELETE FROM ` + jobs + `
      WHERE ` + rangeCond + `
        AND ` + expired + `
      RETURNING state, completed_on
    )
    SELECT
      (SELECT id FROM edge) AS "walkCursor",
      (SELECT count(*) FROM removed)::int AS deleted,
      (SELECT count(*) FROM removed WHERE ` + held + `)::int AS "deletedRetained",
      ((SELECT count(*) FROM ` + jobs + ` WHERE ` + rangeCond + ` AND ` + before + `)
        - (SELECT count(*) FROM removed WHERE ` + before + `))::int AS retained
  `
}

// cachedLiveCount is the live jobs as the last monitor pass counted them, which total_count adds
// retained_count to (CACHED_LIVE_COUNT, plans.ts:4397).
const cachedLiveCount = `queued_count + active_count + failed_count`

// SetRetainedCount records the retention sweep's total once it has walked the whole queue
// (setRetainedCount, plans.ts:4404-4419). $1 is the queue name, $2 the completed and cancelled jobs
// the sweep left that finished by $3, $3 the watermark in Unix milliseconds (float8), which becomes
// retained_on. total_count becomes the cached live counts plus $2 plus the completed and cancelled
// jobs that finished after $3, counted on table.
func SetRetainedCount(s, table string) string {
	return `
    UPDATE ` + q(s, "queue") + `
    SET retained_count = $2,
      retained_on = to_timestamp($3::float8 / 1000),
      total_count = ` + cachedLiveCount + ` + $2 + (
        SELECT count(*)::int
        FROM ` + q(s, table) + ` j
        WHERE j.name = $1
          AND j.completed_on > to_timestamp($3::float8 / 1000)
          AND j.completed_on <= ` + q(s, "job_now()") + `
          AND ` + retainedStates + `
      )
    WHERE name = $1
  `
}

// CleanupDependencies is one batch of the dependency cleanup for one queue and one side
// (cleanupDependencies, plans.ts:5399-5434): it deletes the job_dependency rows among the next $2
// keys of that side whose job on that side no longer exists in table. Run it inside pgdb.Locked with
// LockCleanupDependencies(table). Parameters: $1 the queue name, $2 the batch size, and with after,
// $3 the previous batch's "walkCursor" (uuid). It returns "walkCursor" (null when the queue's rows
// are done) and "deleted". Walked like Deletion and for the same reason: the anti-join probes every
// row, so one statement over the whole queue would cost the size of the table each pass.
func CleanupDependencies(s, table string, side DependencySide, after bool) string {
	if side != DependencyChild && side != DependencyParent {
		panic("plans: invalid dependency side " + string(side))
	}
	col := string(side) + "_id"
	nameCol := string(side) + "_name"
	deps := q(s, "job_dependency")
	cursor, jobCursor := "", ""
	if after {
		cursor = `AND ` + col + ` > $3::uuid`
		jobCursor = `AND j.id > $3::uuid`
	}
	edge := `COALESCE((SELECT id FROM edge), '` + maxUUID + `'::uuid)`
	return `
    WITH edge AS (
      SELECT ` + col + ` AS id
      FROM ` + deps + `
      WHERE ` + nameCol + ` = $1 ` + cursor + `
      ORDER BY ` + col + `
      OFFSET ($2::int - 1)
      LIMIT 1
    ),
    removed AS (
      DELETE FROM ` + deps + ` d
      WHERE ` + nameCol + ` = $1 ` + cursor + `
        AND ` + col + ` <= ` + edge + `
        AND NOT EXISTS (
          SELECT 1 FROM ` + q(s, table) + ` j
          WHERE j.name = $1 ` + jobCursor + `
            AND j.id <= ` + edge + `
            AND j.id = d.` + col + `
        )
      RETURNING 1
    )
    SELECT
      (SELECT id FROM edge) AS "walkCursor",
      (SELECT count(*) FROM removed)::int AS deleted
  `
}
