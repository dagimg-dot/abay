package plans

import "github.com/dagimg-dot/abay/internal/schema"

// ---------------------------------------------------------------------------------------------
// Dead letter redrive (pg-boss 12.41.0 plans.ts redriveJobs, previewRedrive)
//
// Both statements take the same parameters: $1 the dead letter queue, $2 the destination override
// (text, NULL routes each job to its source_name), $3 the sourceName filter (text), $4 the data
// filter (JSON text, matched by containment), $5 createdBefore (timestamptz), $6 the ids (uuid[])
// and $7 the limit. Each filter is off when its parameter is NULL.

// redriveWhere is the candidate predicate shared by RedriveJobs and PreviewRedrive, so a preview can
// never count a job the redrive would skip or skip one it would move (pg-boss redriveWhere). Only
// jobs not yet active are candidates: a job the dead letter queue's own workers failed stays where
// it is.
//
// A key_strict_fifo job whose key is held by an active, retrying or failed job waits behind it, as
// it would for fetch. job_i8 allows one holder per key, so a collision could not fail it in place,
// and left queued it would be a candidate on every call and a draining loop would never end.
func redriveWhere(s, table string) string {
	return `j.name = $1
        AND j.state < '` + StateActive + `'
        AND NOT EXISTS (
          SELECT 1 FROM ` + q(s, table) + ` k
          WHERE j.policy = '` + PolicyKeyStrictFIFO + `'
            AND k.name = j.name
            AND k.singleton_key = j.singleton_key
            AND k.policy = '` + PolicyKeyStrictFIFO + `'
            AND k.state IN ('` + StateActive + `', '` + StateRetry + `', '` + StateFailed + `')
        )
        AND ($3::text IS NULL OR j.source_name = $3::text)
        AND ($4::text::jsonb IS NULL OR j.data @> $4::text::jsonb)
        AND ($5::timestamptz IS NULL OR j.created_on < $5::timestamptz)
        AND ($6::uuid[] IS NULL OR j.id = ANY($6::uuid[]))`
}

// redriveInsertColumns are the columns a redriven job is created with (pg-boss
// REDRIVE_INSERT_COLUMNS), in the order of redriveInsertValues.
const redriveInsertColumns = `(id, name, data, priority, retry_limit, retry_backoff, retry_delay, retry_delay_max,
       expire_seconds, start_after, created_on, keep_until, deletion_seconds, policy, singleton_key, group_id, group_tier,
       heartbeat_seconds, dead_letter, source_root_id, trace_context, blocking)`

// redriveInsertValues is the select list of a redriven job (pg-boss redriveInsertValues). m is the
// dead letter row and q the destination queue. The job gets a new id, the created state, retry_count
// 0, no output and no source_* columns except source_root_id, which carries the chain's first job
// on. Every queue setting (retry, retention, deletion, policy, expiry, heartbeat, dead letter) is
// the destination queue's as it is configured now. Per-job overrides from the original send are
// not restored, since the dead letter copy never stored them. dead_letter is the queue's, so a
// second terminal failure reaches the dead letter queue again. priority, singleton_key, group_id and
// group_tier are carried over.
//
// blocking is set when the job that failed still has dependents. The same redrive moves their
// dependency rows to the new job, and the flow resolver releases the dependents when it completes.
func redriveInsertValues(s, newID string) string {
	now := q(s, "job_now()")
	return newID + `, COALESCE($2::text, m.source_name), m.data, m.priority, q.retry_limit, q.retry_backoff,
      q.retry_delay, q.retry_delay_max, q.expire_seconds, ` + now + `, ` + now + `,
      ` + now + ` + q.retention_seconds * interval '1s', q.deletion_seconds, q.policy,
      m.singleton_key, m.group_id, m.group_tier, q.heartbeat_seconds, q.dead_letter,
      COALESCE(m.source_root_id, m.source_id), m.trace_context,
      EXISTS (SELECT 1 FROM ` + q(s, "job_dependency") + ` d WHERE d.parent_name = m.source_name AND d.parent_id = m.source_id)`
}

// redriveConflictFailable selects, among the dead letter rows j that were not re-created, those
// that can be failed in place (pg-boss redriveConflictFailable). Failing two key_strict_fifo jobs
// with the same key would violate job_i8, so of those only the oldest is failed. The rest stay
// queued behind it, and redriveWhere skips them until it is resolved. conflicts is a predicate on
// m selecting the rows that were not re-created.
func redriveConflictFailable(s, table, conflicts string) string {
	return `(j.policy IS DISTINCT FROM '` + PolicyKeyStrictFIFO + `' OR j.singleton_key IS NULL OR j.id IN (
        SELECT DISTINCT ON (m.singleton_key) m.id
        FROM ` + q(s, table) + ` m
        WHERE ` + conflicts + ` AND m.policy = '` + PolicyKeyStrictFIFO + `'
        ORDER BY m.singleton_key, m.created_on, m.id
      ))`
}

// redriveKeyAllowed is true when the destination queue q can take dead letter row job as far as a
// singleton key goes: a key_strict_fifo queue requires one (job_key_strict_fifo_singleton_key_check).
// redriveKeyRequired is its negation for a destination that exists. A CHECK violation is not a
// conflict ON CONFLICT DO NOTHING skips, so without this test one job with no key aborts the whole
// batch, as it does in pg-boss 12.41.0. abay addition.
func redriveKeyAllowed(job string) string {
	return `(q.policy IS DISTINCT FROM '` + PolicyKeyStrictFIFO + `' OR ` + job + `.singleton_key IS NOT NULL)`
}

func redriveKeyRequired(job string) string {
	return `(q.policy = '` + PolicyKeyStrictFIFO + `' AND ` + job + `.singleton_key IS NULL)`
}

// RedriveConflictReason is the "reason" in the output of a dead letter job that a redrive failed in
// place because its destination refused it.
const RedriveConflictReason = "redrive_conflict"

// RedriveKeyRequiredReason is the "reason" in the output of a dead letter job that a redrive
// failed in place because it has no singleton key and its destination's key_strict_fifo policy
// requires one. abay addition.
const RedriveKeyRequiredReason = "redrive_key_required"

// redriveConflictSet is what a job that could not be re-created becomes (pg-boss
// redriveConflictSet): failed, in place, in the dead letter queue, with the reason as its output.
// It is never deleted, so the job is not lost. As a failed job the dead letter queue's own
// deletion removes it, and until then it can be seen and retried. It is failed rather than left
// waiting because a waiting job would be a candidate again on the next call, and redrive takes
// candidates oldest first, so a handful of them would fill every later batch and stall the drain.
// Retrying it makes it a candidate again once whatever it collided with has finished. The output
// it had is kept as source_output when that is empty. j is the dead letter row and q the
// destination queue.
//
// abay addition: a job with no singleton key that a key_strict_fifo destination refuses gets the
// message "requires a singletonKey" and the reason RedriveKeyRequiredReason, so a caller can tell
// it from a collision that a Retry would resolve.
func redriveConflictSet(s string) string {
	return `state = '` + StateFailed + `',
      completed_on = ` + q(s, "job_now()") + `,
      source_output = COALESCE(j.source_output, j.output),
      output = jsonb_build_object(
        'message', 'Not redriven: queue ' || q.name || CASE
          WHEN ` + redriveKeyRequired("j") + ` THEN ' requires a singletonKey'
          WHEN j.singleton_key IS NULL THEN ' already has a job this one conflicts with'
          ELSE ' already has a job with singletonKey ' || j.singleton_key
        END || ' under its ' || COALESCE(q.policy, '` + PolicyStandard + `') || ' policy',
        'reason', CASE WHEN ` + redriveKeyRequired("j") + ` THEN '` + RedriveKeyRequiredReason + `' ELSE '` + RedriveConflictReason + `' END,
        'destination', q.name,
        'policy', q.policy,
        'singletonKey', j.singleton_key
      )`
}

// RedriveJobs moves up to $7 jobs out of dead letter queue $1, which lives in table, and re-creates
// each as a fresh job in its source queue (or the $2 override), oldest first, narrowed by the
// filters of redriveWhere (pg-boss redriveJobs). The JOIN in candidates matches only jobs whose
// destination queue exists, so a job with no source_name and no override, or whose source queue
// was deleted, is never touched. It stays in the dead letter queue.
//
// The insert's ON CONFLICT DO NOTHING is load-bearing: a destination's short, stately or exclusive
// policy can refuse a job, because of a job already there or one earlier in the same batch, and
// skipping that row is better than aborting the batch. The dead letter row of a job that was not
// re-created is failed in place (redriveConflictSet). abay addition: the insert also leaves out a
// job with no singleton key bound for a key_strict_fifo queue (redriveKeyAllowed), whose CHECK
// constraint would otherwise abort the statement, so that job is failed in place too.
//
// Every candidate gets its new id up front, so ins RETURNING says which ones were re-created: a
// data-modifying CTE cannot see the others' writes, so there is no other way to tell within one
// statement. candidates is referenced more than once and is FOR UPDATE, so it is materialized and
// each row keeps the id it was given. SKIP LOCKED makes concurrent redrives of one dead letter
// queue take disjoint rows, and a row moved and committed meanwhile drops out when Postgres
// re-checks the predicate on the locked version.
//
// The dependency rows of each moved job's source (job_dependency, parent side) move to the new job.
// They move only while the failed job's dependents still point at it.
//
// It returns one row: "destinations" (text[]) and "counts" (int[]), the jobs created in each
// queue, most first, and "conflicted", how many dead letter rows were failed in place, for a
// conflict or a missing key. abay addition: pg-boss returns only the count moved. The "notified"
// CTE sends one NOTIFY per destination queue that has notify set and received a job due now,
// committed with the redrive (abay addition, as failNotified).
func RedriveJobs(s, table string) string {
	jobs := q(s, table)
	queue := q(s, "queue")
	return `
    WITH candidates AS (
      SELECT j.id, gen_random_uuid() AS new_id
      FROM ` + jobs + ` j
      JOIN ` + queue + ` q ON q.name = COALESCE($2::text, j.source_name)
      WHERE ` + redriveWhere(s, table) + `
      ORDER BY j.created_on
      LIMIT $7
      FOR UPDATE OF j SKIP LOCKED
    ),
    ins AS (
      INSERT INTO ` + q(s, BaseJobTable) + ` ` + redriveInsertColumns + `
      SELECT ` + redriveInsertValues(s, "c.new_id") + `
      FROM candidates c
        JOIN ` + jobs + ` m ON m.name = $1 AND m.id = c.id
        JOIN ` + queue + ` q ON q.name = COALESCE($2::text, m.source_name)
      WHERE ` + redriveKeyAllowed("m") + `
      ORDER BY m.created_on
      ON CONFLICT DO NOTHING
      RETURNING id, name, start_after
    ),
    settled AS (
      SELECT c.id, (i.id IS NOT NULL) AS inserted
      FROM candidates c LEFT JOIN ins i ON i.id = c.new_id
    ),
    removed AS (
      DELETE FROM ` + jobs + `
      WHERE name = $1 AND id IN (SELECT id FROM settled WHERE inserted)
    ),
    repointed AS (
      UPDATE ` + q(s, "job_dependency") + ` d
      SET parent_name = r.new_name, parent_id = r.new_id
      FROM (
        SELECT c.new_id, COALESCE($2::text, m.source_name) AS new_name, m.source_name, m.source_id
        FROM candidates c
          JOIN ins i ON i.id = c.new_id
          JOIN ` + jobs + ` m ON m.name = $1 AND m.id = c.id
      ) r
      WHERE d.parent_name = r.source_name
        AND d.parent_id = r.source_id
    ),
    conflicted AS (
      UPDATE ` + jobs + ` j
      SET ` + redriveConflictSet(s) + `
      FROM settled s, ` + queue + ` q
      WHERE j.name = $1
        AND j.id = s.id
        AND NOT s.inserted
        AND q.name = COALESCE($2::text, j.source_name)
        AND ` + redriveConflictFailable(s, table, `m.name = $1 AND m.id IN (SELECT id FROM settled WHERE NOT inserted)`) + `
      RETURNING j.id
    ),
    notified AS (
      SELECT pg_notify(` + schema.NotifyChannelSQL(s) + `, n.name)
      FROM (SELECT DISTINCT name FROM ins WHERE start_after <= ` + q(s, "job_now()") + `) n
      JOIN ` + queue + ` nq ON nq.name = n.name
      WHERE nq.notify
    ),
    moved AS (
      SELECT name, count(*)::int AS n FROM ins GROUP BY name
    )
    SELECT
      COALESCE((SELECT array_agg(name ORDER BY n DESC, name) FROM moved), '{}'::text[]) AS destinations,
      COALESCE((SELECT array_agg(n ORDER BY n DESC, name) FROM moved), '{}'::int[]) AS counts,
      (SELECT count(*) FROM conflicted)::int AS conflicted
    ` + notifiedRef + `
  `
}

// PreviewRedrive reads what RedriveJobs with the same parameters would do, without doing it: one
// row per matching job, with "destination" the queue it would land in, or NULL for a job the
// redrive would leave in place (no source and no override, or a source queue since deleted) or
// fail in place for a missing key (redriveKeyRequired, abay addition). It reads at most $7 jobs of
// each kind, so a preview costs the same however large the dead letter queue has grown. Unordered: any $7 of them say the same thing, and an ORDER BY would sort every
// candidate to pick them (pg-boss previewRedrive).
func PreviewRedrive(s, table string) string {
	from := `
    FROM ` + q(s, table) + ` j
    LEFT JOIN ` + q(s, "queue") + ` q ON q.name = COALESCE($2::text, j.source_name)
    WHERE ` + redriveWhere(s, table)
	return `
    (SELECT q.name AS destination ` + from + ` AND q.name IS NOT NULL AND ` + redriveKeyAllowed("j") + ` LIMIT $7)
    UNION ALL
    (SELECT NULL AS destination ` + from + ` AND (q.name IS NULL OR ` + redriveKeyRequired("j") + `) LIMIT $7)
  `
}
