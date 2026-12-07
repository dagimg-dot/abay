// Package plans builds the SQL statements abay runs against its schema. Most are ported statement
// for statement from pg-boss's src/plans.ts for plain PostgreSQL.
//
// Every builder takes the configured schema string, which the caller has validated, and, where a
// statement targets a job table, the physical table name from queue.table_name, which the caller
// has validated too. Values are bind parameters, numbered as each builder documents. Timestamps
// always come from <schema>.job_now().
package plans

import (
	"strconv"
	"strings"

	"github.com/dagimg-dot/abay/internal/schema"
)

// Advisory lock keys of the queue DDL, combined with the schema into the lock name by
// pgdb.AdvisoryLockName.
const (
	LockCreateQueue = "create-queue"
	LockDeleteQueue = "delete-queue"
)

// Job table names.
const (
	// BaseJobTable is the partitioned parent of every job table.
	BaseJobTable = "job"
	// CommonJobTable is the default partition holding every queue without its own table.
	CommonJobTable = "job_common"
)

// DeletionBatchSize is how many job keys one batch of a bulk delete covers.
const DeletionBatchSize = 10000

// maxUUID bounds the last batch of a walk.
const maxUUID = "ffffffff-ffff-ffff-ffff-ffffffffffff"

// q qualifies an object with the schema.
func q(s, object string) string { return schema.Qualify(s, object) }

// CreateQueue calls create_queue(). $1 is the queue name, $2 the options object as JSON with
// pg-boss's camelCase keys (policy, retryLimit, retryDelay, retryBackoff, retryDelayMax,
// expireInSeconds, retentionSeconds, deleteAfterSeconds, warningQueueSize, deadLetter, partition,
// heartbeatSeconds, notify). Run it under the LockCreateQueue advisory lock.
func CreateQueue(s string) string {
	return `SELECT ` + q(s, "create_queue") + `($1, $2::text::jsonb)`
}

// UpdateQueue applies a partial update. $1 is the queue name, $2 the options as JSON. An absent key
// leaves its column unchanged. For the nullable retryDelayMax, heartbeatSeconds and deadLetter, a
// key present with a JSON null clears the column.
func UpdateQueue(s string) string {
	return `
    WITH options as (SELECT $2::text::jsonb as data)
    UPDATE ` + q(s, "queue") + ` SET
      retry_limit = COALESCE((o.data->>'retryLimit')::int, retry_limit),
      retry_delay = COALESCE((o.data->>'retryDelay')::int, retry_delay),
      retry_backoff = COALESCE((o.data->>'retryBackoff')::bool, retry_backoff),
      retry_delay_max = CASE WHEN (o.data -> 'retryDelayMax') IS NOT NULL
        THEN (o.data->>'retryDelayMax')::int
        ELSE retry_delay_max END,
      expire_seconds = COALESCE((o.data->>'expireInSeconds')::int, expire_seconds),
      retention_seconds = COALESCE((o.data->>'retentionSeconds')::int, retention_seconds),
      deletion_seconds = COALESCE((o.data->>'deleteAfterSeconds')::int, deletion_seconds),
      warning_queued = COALESCE((o.data->>'warningQueueSize')::int, warning_queued),
      heartbeat_seconds = CASE WHEN (o.data -> 'heartbeatSeconds') IS NOT NULL
        THEN (o.data->>'heartbeatSeconds')::int
        ELSE heartbeat_seconds END,
      notify = COALESCE((o.data->>'notify')::bool, notify),
      dead_letter = CASE WHEN (o.data -> 'deadLetter') IS NOT NULL
        THEN o.data->>'deadLetter'
        ELSE dead_letter END,
      updated_on = ` + q(s, "job_now()") + `
    FROM options o
    WHERE name = $1
  `
}

// PauseQueue stamps paused_on. $1 is the queue name. COALESCE keeps the first pause's time when a
// paused queue is paused again. It returns the name, so no row means no such queue.
func PauseQueue(s string) string {
	return `
    UPDATE ` + q(s, "queue") + ` SET paused_on = COALESCE(paused_on, ` + q(s, "job_now()") + `)
    WHERE name = $1
    RETURNING name
  `
}

// ResumeQueue clears paused_on. $1 is the queue name. It returns the queue's notify flag, so no row
// means no such queue.
func ResumeQueue(s string) string {
	return `
    UPDATE ` + q(s, "queue") + ` SET paused_on = NULL
    WHERE name = $1
    RETURNING notify
  `
}

// NotifyQueue wakes the workers listening on the schema's channel. $1 is the queue name, sent as
// the payload.
func NotifyQueue(s string) string {
	return `SELECT pg_notify(` + schema.NotifyChannelSQL(s) + `, $1)`
}

// QueueColumns is the column list GetQueues selects, in scan order.
const QueueColumns = `
      q.name,
      q.policy,
      q.retry_limit as "retryLimit",
      q.retry_delay as "retryDelay",
      q.retry_backoff as "retryBackoff",
      q.retry_delay_max as "retryDelayMax",
      q.expire_seconds as "expireInSeconds",
      q.retention_seconds as "retentionSeconds",
      q.deletion_seconds as "deleteAfterSeconds",
      q.partition,
      q.heartbeat_seconds as "heartbeatSeconds",
      q.notify,
      q.paused_on IS NOT NULL as paused,
      q.paused_on as "pausedOn",
      q.dead_letter as "deadLetter",
      q.deferred_count as "deferredCount",
      q.blocked_count as "blockedCount",
      q.warning_queued as "warningQueueSize",
      q.queued_count as "queuedCount",
      q.ready_count as "readyCount",
      q.active_count as "activeCount",
      q.failed_count as "failedCount",
      q.total_count as "totalCount",
      q.created_delta as "createdDelta",
      q.completed_delta as "completedDelta",
      q.failed_delta as "failedDelta",
      q.delta_seconds as "deltaSeconds",
      q.delta_on as "deltaOn",
      q.wait_bins as "waitBins",
      q.run_bins as "runBins",
      q.ready_oldest_seconds as "readyOldestSeconds",
      q.singletons_active as "singletonsActive",
      q.table_name as "table",
      q.created_on as "createdOn",
      q.updated_on as "updatedOn"`

// GetQueues reads queue rows ordered by name. Parameters are numbered in this order, each present
// only when its flag is set: the names filter (text[]), the keyset cursor (the previous page's last
// name) and the limit. With no flags it reads every queue, as the queue cache does.
func GetQueues(s string, byNames, after, limit bool) string {
	var conds []string
	n := 0
	if byNames {
		n++
		conds = append(conds, "q.name = ANY($"+strconv.Itoa(n)+"::text[])")
	}
	if after {
		n++
		conds = append(conds, "q.name > $"+strconv.Itoa(n))
	}
	where, lim := "", ""
	if len(conds) > 0 {
		where = "WHERE " + strings.Join(conds, " AND ")
	}
	if limit {
		n++
		lim = "LIMIT $" + strconv.Itoa(n)
	}
	return `
    SELECT` + QueueColumns + `
    FROM ` + q(s, "queue") + ` q
    ` + where + `
    ORDER BY q.name
    ` + lim + `
   `
}

// DeadLetterReferrer finds another queue, or a job of another queue, that still names $1 as its
// dead letter queue. Either would fail delete_queue() on a foreign key, which a queue in the shared
// table only reaches after its jobs were deleted in batches, so DeleteQueue asks first. It returns
// the referrer's name and kind ('queue' or 'job'), or no row.
func DeadLetterReferrer(s string) string {
	return `
    (SELECT name, 'queue' AS kind FROM ` + q(s, "queue") + ` WHERE dead_letter = $1 AND name <> $1 LIMIT 1)
    UNION ALL
    (SELECT name, 'job' AS kind FROM ` + q(s, "job") + ` WHERE dead_letter = $1 AND name <> $1 LIMIT 1)
    LIMIT 1
  `
}

// Deleting a queue is these statements run in order in one transaction under the LockDeleteQueue
// advisory lock (pgdb.Locked):
//
//  1. DeleteQueueTarget reads the queue's table in the same transaction, so a stale cache cannot
//     name the wrong one. No row: the queue is already gone, so stop.
//  2. For a queue with its own table that still exists (TableExists), LockQueueTables takes ACCESS
//     EXCLUSIVE on job_common, that table and job with NOWAIT. The transaction never waits holding
//     one of them, so it can never be part of a deadlock; the caller retries on lock_not_available.
//  3. DeleteQueueCall runs the installed delete_queue(), which drops the table or deletes the rows
//     left in job_common, then the queue row.
//  4. For a queue with its own table, DeleteQueueBam removes its BAM commands that have not
//     completed, which would otherwise run against the dropped table.

// DeleteQueueTarget reads a queue's table and partition flag. $1 is the queue name.
func DeleteQueueTarget(s string) string {
	return `SELECT table_name, partition FROM ` + q(s, "queue") + ` WHERE name = $1`
}

// TableExists reports whether a table exists. $1 is the resolved schema name (schema.Resolve), $2
// the table name. It reads pg_class with an ordinary query rather than to_regclass(), whose catalog
// cache is not refreshed by taking an advisory lock.
const TableExists = `
    SELECT EXISTS (
      SELECT 1 FROM pg_catalog.pg_class c
      JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
      WHERE n.nspname = $1 AND c.relname = $2
    )`

// LockQueueTables takes the locks dropping a queue's own table needs, without waiting. table must be
// validated with schema.ValidateTableName.
func LockQueueTables(s, table string) string {
	return `LOCK TABLE ` + q(s, CommonJobTable) + `, ` + q(s, table) + `, ` + q(s, BaseJobTable) + ` IN ACCESS EXCLUSIVE MODE NOWAIT`
}

// DeleteQueueCall calls the installed delete_queue(). $1 is the queue name.
func DeleteQueueCall(s string) string {
	return `SELECT ` + q(s, "delete_queue") + `($1)`
}

// DeleteQueueBam removes the unfinished BAM commands of a dropped table. $1 is the table name.
func DeleteQueueBam(s string) string {
	return `DELETE FROM ` + q(s, "bam") + ` WHERE table_name = $1 AND status <> 'completed'`
}

// DeleteAllJobs is one batch of deleting every job of one queue from table. See deleteJobsBatch.
func DeleteAllJobs(s, table string, batchSize int, after bool) string {
	return deleteJobsBatch(s, table, "true", batchSize, after)
}

// DeleteQueuedJobs is one batch of deleting a queue's created and retry jobs.
func DeleteQueuedJobs(s, table string, batchSize int, after bool) string {
	return deleteJobsBatch(s, table, "state < 'active'", batchSize, after)
}

// DeleteStoredJobs is one batch of deleting a queue's completed, cancelled and failed jobs.
func DeleteStoredJobs(s, table string, batchSize int, after bool) string {
	return deleteJobsBatch(s, table, "state > 'active'", batchSize, after)
}

// deleteJobsBatch deletes the jobs predicate matches among the next batchSize primary keys of one
// queue, and returns the last of those keys as the cursor for the next batch ("walkCursor", null
// when the queue is done), how many it deleted ("deleted") and how many of them the queue's
// retained_count holds ("deletedRetained"). $1 is the queue name; with after, $2 is the previous
// batch's cursor.
//
// The batch is bounded by keys covered rather than rows deleted: a LIMIT on matching rows would
// rescan from the start of the queue every batch, past the dead tuples of the batches before it.
// No transaction holds more than a batch of row locks.
func deleteJobsBatch(s, table, predicate string, batchSize int, after bool) string {
	if batchSize < 1 {
		batchSize = DeletionBatchSize
	}
	cursor := ""
	if after {
		cursor = "AND id > $2::uuid"
	}
	jobs := q(s, table)
	rangeCond := `name = $1 ` + cursor + `
        AND id <= COALESCE((SELECT id FROM edge), '` + maxUUID + `'::uuid)`
	held := `state IN ('completed', 'cancelled') AND completed_on <= (SELECT retained_on FROM ` + q(s, "queue") + ` WHERE name = $1)`
	return `
    WITH edge AS (
      SELECT id
      FROM ` + jobs + `
      WHERE name = $1 ` + cursor + `
      ORDER BY id
      OFFSET ` + strconv.Itoa(batchSize-1) + `
      LIMIT 1
    ),
    removed AS (
      DELETE FROM ` + jobs + `
      WHERE ` + rangeCond + `
        AND ` + predicate + `
      RETURNING state, completed_on
    )
    SELECT
      (SELECT id FROM edge) AS "walkCursor",
      (SELECT count(*) FROM removed)::int AS deleted,
      (SELECT count(*) FROM removed WHERE ` + held + `)::int AS "deletedRetained"
  `
}

// ReduceRetainedCount takes the jobs a delete removed off the queue's cached counts at once rather
// than at the next monitor pass: $2 off retained_count (the completed and cancelled jobs it held)
// and $3 off total_count (every job removed). $1 is the queue name.
func ReduceRetainedCount(s string) string {
	return `
    UPDATE ` + q(s, "queue") + `
    SET retained_count = CASE WHEN retained_count IS NULL THEN NULL ELSE GREATEST(retained_count - $2, 0) END,
      total_count = GREATEST(total_count - $3, 0)
    WHERE name = $1
  `
}
