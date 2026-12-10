package plans

import "github.com/dagimg-dot/abay/internal/schema"

// ---------------------------------------------------------------------------------------------
// Flows (pg-boss 12.41.0 plans.ts insertDependencies, trySetFlowTime, resolveFlowJobs,
// getDependencies, getDependents)
//
// A flow parent has blocking set; a flow child has blocked set and pending_dependencies counting
// the parents it still waits for; job_dependency holds one row per edge. Fetch skips blocked jobs
// (job_i11 and every fetch predicate hold NOT blocked). Completing a parent does nothing to its
// children: the flow resolver (internal/resolver) decrements them out of band with
// LockResolvableParents and ResolveFlowJobs, which keeps completion cheap (pg-boss #824).

// FlowBatchSize is how many completed blocking parents one resolver batch locks at most
// (FLOW_BATCH_SIZE, plans.ts:3936). The resolver repeats the batch while it comes back full, so it
// only bounds the lock footprint and the cost of one batch.
const FlowBatchSize = 1000

// FlowMaxBatchesPerPass caps the resolver batches one pass runs for one chunk of queues,
// so a large backlog cannot hold the resolver; the rest waits for the next pass
// (MAX_BATCHES_PER_PASS, navigator.ts:15).
const FlowMaxBatchesPerPass = 100

// TrySetFlowTime is the flow resolver's interval claim (trySetFlowTime and trySetTimestamp,
// plans.ts:1674-1707): it stamps version.flow_on with job_now() when the stamp is at least $1
// seconds old (float8), or was never set, and returns "claimed_on". The instance whose statement
// returns a row runs that interval's resolver pass for the whole deployment. The comparison is >=
// so a clock that fires exactly one interval later still wins.
func TrySetFlowTime(s string) string {
	now := q(s, "job_now()")
	return `
    UPDATE ` + q(s, "version") + `
    SET flow_on = ` + now + `
    WHERE EXTRACT( EPOCH FROM (` + now + ` - COALESCE(flow_on, ` + now + ` - interval '1 week') ) ) >= $1::float8
    RETURNING flow_on as claimed_on
  `
}

// LockResolvableParents starts one batch of the flow resolver over one physical job table: it locks
// up to $2 (int, FlowBatchSize) completed parents of the queues $1 (text[]) that still have
// blocking set, in (name, id) order with SKIP LOCKED, through job_i9, and returns their "name" and
// "id" (text). ResolveFlowJobs passes them on in the same transaction.
//
// abay change: pg-boss locks the parents and reads their edges in one statement, whose snapshot is
// older than its locks. A Flow naming an existing parent (DependsOnJobs, an abay addition) holds the
// parent locked until it commits its new child and edge; one that commits after that snapshot was
// taken and before the lock is reached would go unseen, and its child would never be released. The
// edges are therefore read by a later statement, whose snapshot follows the locks.
func LockResolvableParents(s, table string) string {
	return `
    SELECT j.name, j.id::text
    FROM ` + q(s, table) + ` j
    WHERE j.blocking
      AND j.state = '` + StateCompleted + `'
      AND j.name = ANY($1::text[])
    ORDER BY j.name, j.id
    FOR UPDATE OF j SKIP LOCKED
    LIMIT $2
  `
}

// ResolveFlowJobs is the rest of one batch of the flow resolver over one physical job table
// (resolveFlowJobs with lockedChildrenCte and unblockChildrenUpdate, plans.ts:3001-3027,
// 3945-3982), for the parents LockResolvableParents locked in the same transaction: $1 is their
// queue names (text[]) and $2 their ids (uuid[]), aligned.
//
// It decrements each child of those parents by the number of them it depends on, unblocks the
// children that reach zero and moves their start_after up to now when it is earlier, and clears
// blocking on the parents, so each completed parent is passed on exactly once: concurrent
// resolvers lock disjoint parents, and a cleared parent leaves job_i9. Children are reached
// through the parent job table, since they can be in any queue, and are locked in (name, id) order
// so two resolvers that share children cannot deadlock. GREATEST(..., 0) guards the count. A failed
// or cancelled parent is never resolved: its children stay blocked until they are settled by hand,
// or the parent is retried, resumed or redriven and completes.
//
// It returns one row: "resolved", how many parents the batch passed on, and, abay addition,
// "released" (text[]) and "due_in" (float8[], seconds, aligned with "released"): each queue in
// which a child was unblocked, in name order, and how long until its earliest released child is
// due (zero or less is now). The "notified" CTE sends one NOTIFY per such queue that has notify
// set and holds a released child due now, committed with the batch, as the fail and redrive
// statements do (abay addition: pg-boss's resolver wakes nobody).
//
// abay change: it also returns "missed_names" (text[]), "missed_ids" (text[]) and "missed_n"
// (int[]), aligned: the blocked children it could not decrement because a concurrent statement
// deleted them while this one waited for their lock. A fail deletes a job and inserts it again;
// under READ COMMITTED the inserted row is newer than this statement's snapshot, so the child would
// keep its count although its parent is passed on, and stay blocked for good. The resolver passes
// the missed children to RedecrementFlowChildren in the same transaction. pg-boss's statements,
// which these are ported from, lose the decrement.
func ResolveFlowJobs(s, table string) string {
	return `
    WITH locked_parents AS (
      SELECT p.name, p.id
      FROM unnest($1::text[], $2::uuid[]) AS p(name, id)
    ),
    ` + flowChildren(s, `
      SELECT d.child_name, d.child_id, COUNT(*)::int AS n
      FROM `+q(s, "job_dependency")+` d
      JOIN locked_parents p ON d.parent_name = p.name
        AND d.parent_id = p.id
      GROUP BY d.child_name, d.child_id`) + `,
    cleared AS (
      UPDATE ` + q(s, table) + ` j
      SET blocking = false
      FROM locked_parents p
      WHERE j.name = p.name
        AND j.id = p.id
      RETURNING 1
    )
    SELECT
      (SELECT count(*) FROM cleared)::int AS resolved,
      ` + flowChildrenResult(s) + `
    ` + notifiedRef + `
  `
}

// RedecrementFlowChildren decrements the children ResolveFlowJobs missed, in the same transaction
// and after it, so with a snapshot that sees the rows inserted in their place: $1 is their queue
// names (text[]), $2 their ids (uuid[]) and $3 how much each is decremented by (int[]), aligned,
// as ResolveFlowJobs returned them. Each was left alone by the statement that missed it, so it is
// decremented once. It returns "released", "due_in" and the children it missed in turn, as
// ResolveFlowJobs does; the resolver repeats it while any are missed.
func RedecrementFlowChildren(s string) string {
	return `
    WITH ` + flowChildren(s, `
      SELECT d.child_name, d.child_id, d.n
      FROM unnest($1::text[], $2::uuid[], $3::int[]) AS d(child_name, child_id, n)`) + `
    SELECT
      ` + flowChildrenResult(s) + `
    ` + notifiedRef + `
  `
}

// flowChildren is the CTE chain, without the leading WITH, that passes completed parents on to
// their children. decremented selects child_name, child_id and n, how much to decrement each child
// by. It locks the children in (name, id) order and decrements them (locked_children, unblocked),
// and defines released, notified and missed: the children decremented names that the statement's
// snapshot shows blocked but that were deleted before their lock was granted.
func flowChildren(s, decremented string) string {
	jobs := q(s, BaseJobTable)
	now := q(s, "job_now()")
	return `decremented AS (` + decremented + `
    ),
    locked_children AS (
      SELECT j.name, j.id, d.n
      FROM ` + jobs + ` j
      JOIN decremented d ON d.child_name = j.name
        AND d.child_id = j.id
      WHERE j.blocked
      ORDER BY j.name, j.id
      FOR UPDATE OF j
    ),
    unblocked AS (
      UPDATE ` + jobs + ` j
      SET pending_dependencies = GREATEST(j.pending_dependencies - lc.n, 0),
          blocked = GREATEST(j.pending_dependencies - lc.n, 0) > 0,
          start_after = CASE WHEN GREATEST(j.pending_dependencies - lc.n, 0) = 0
            THEN GREATEST(j.start_after, ` + now + `)
            ELSE j.start_after END
      FROM locked_children lc
      WHERE j.name = lc.name
        AND j.id = lc.id
      RETURNING j.name, j.blocked, j.start_after
    ),
    released AS (
      SELECT name, min(start_after) AS start_after
      FROM unblocked
      WHERE NOT blocked
      GROUP BY name
    ),
    notified AS (
      SELECT pg_notify(` + schema.NotifyChannelSQL(s) + `, r.name)
      FROM released r
      JOIN ` + q(s, "queue") + ` nq ON nq.name = r.name
      WHERE nq.notify AND r.start_after <= ` + now + `
    ),
    missed AS (
      SELECT d.child_name, d.child_id, d.n
      FROM decremented d
      JOIN ` + jobs + ` j ON j.name = d.child_name
        AND j.id = d.child_id
      WHERE j.blocked
        AND NOT EXISTS (
          SELECT 1 FROM locked_children lc
          WHERE lc.name = d.child_name
            AND lc.id = d.child_id
        )
    )`
}

// flowChildrenResult is the select list of flowChildren's outcome: "released", "due_in",
// "missed_names", "missed_ids" and "missed_n".
func flowChildrenResult(s string) string {
	now := q(s, "job_now()")
	return `COALESCE((SELECT array_agg(name ORDER BY name) FROM released), '{}'::text[]) AS released,
      COALESCE((SELECT array_agg(date_part('epoch', start_after - ` + now + `)::float8 ORDER BY name) FROM released), '{}'::float8[]) AS due_in,
      COALESCE((SELECT array_agg(child_name ORDER BY child_name, child_id) FROM missed), '{}'::text[]) AS missed_names,
      COALESCE((SELECT array_agg(child_id::text ORDER BY child_name, child_id) FROM missed), '{}'::text[]) AS missed_ids,
      COALESCE((SELECT array_agg(n ORDER BY child_name, child_id) FROM missed), '{}'::int[]) AS missed_n`
}

// InsertDependencies inserts flow edges (insertDependencies, plans.ts:5351-5365). $1 is the JSON
// text of an array of objects with child_name, child_id, parent_name and parent_id. An edge that
// already exists is skipped.
func InsertDependencies(s string) string {
	return `
    INSERT INTO ` + q(s, "job_dependency") + ` (child_name, child_id, parent_name, parent_id)
    SELECT child_name, child_id, parent_name, parent_id
    FROM json_to_recordset($1::text::json) AS x (
      child_name text,
      child_id uuid,
      parent_name text,
      parent_id uuid
    )
    ON CONFLICT DO NOTHING
  `
}

// LockFlowParents locks existing jobs a flow names as parents and reads them: "name", "id",
// "state" and "blocking". $1 is their queue names (text[]) and $2 their ids (uuid[]), aligned. Rows
// are locked in (name, id) order, FOR NO KEY UPDATE, until the flow's transaction ends. That lock
// conflicts with the resolver's FOR UPDATE, so a parent the resolver is passing on is read once it
// has committed, and a parent locked here is skipped by the resolver until the flow commits with
// its new edges. A job that does not exist returns no row. abay addition: pg-boss's flow takes
// parents from the same call only.
func LockFlowParents(s string) string {
	return `
    SELECT j.name, j.id, j.state::text, j.blocking
    FROM ` + q(s, BaseJobTable) + ` j
    JOIN unnest($1::text[], $2::uuid[]) AS p(name, id) ON j.name = p.name AND j.id = p.id
    ORDER BY j.name, j.id
    FOR NO KEY UPDATE OF j
  `
}

// SetFlowBlocking sets blocking on existing jobs a flow names as parents, so the resolver passes
// on their completion. $1 is their queue names (text[]) and $2 their ids (uuid[]), aligned. Run it
// after LockFlowParents in the same transaction. abay addition.
func SetFlowBlocking(s string) string {
	return `
    UPDATE ` + q(s, BaseJobTable) + ` j
    SET blocking = true
    FROM unnest($1::text[], $2::uuid[]) AS p(name, id)
    WHERE j.name = p.name
      AND j.id = p.id
      AND NOT j.blocking
  `
}

// GetDependencies reads the parents of the job $2 in queue $1, in (parent_name, parent_id) order,
// as "name" and "id" (getDependencies, plans.ts:5367-5378). With after, $3 and $4 are the queue
// and id of the previous page's last parent and the limit moves to $5; otherwise it is $3. The
// job_dependency primary key serves it.
func GetDependencies(s string, after bool) string {
	cursor, limit := "", "$3"
	if after {
		cursor, limit = `AND (parent_name, parent_id) > ($3, $4::uuid)`, "$5"
	}
	return `
    SELECT parent_name AS name, parent_id AS id
    FROM ` + q(s, "job_dependency") + `
    WHERE child_name = $1 AND child_id = $2::uuid
      ` + cursor + `
    ORDER BY parent_name, parent_id
    LIMIT ` + limit + `
  `
}

// GetDependents reads the children of the job $2 in queue $1, in (child_name, child_id) order, as
// "name" and "id" (getDependents, plans.ts:5380-5389). Its parameters are GetDependencies'.
// job_dep_parent_idx finds the rows.
func GetDependents(s string, after bool) string {
	cursor, limit := "", "$3"
	if after {
		cursor, limit = `AND (child_name, child_id) > ($3, $4::uuid)`, "$5"
	}
	return `
    SELECT child_name AS name, child_id AS id
    FROM ` + q(s, "job_dependency") + `
    WHERE parent_name = $1 AND parent_id = $2::uuid
      ` + cursor + `
    ORDER BY child_name, child_id
    LIMIT ` + limit + `
  `
}

// NotifyFlowQueues asks every listening flow resolver for a pass over each queue of $1 (text[]):
// one pg_notify per queue with the payload schema.FlowNotifyPrefix followed by the queue, as a
// completed flow parent sends. In a transaction the notifications go out when it commits.
func NotifyFlowQueues(s string) string {
	return `SELECT pg_notify(` + schema.NotifyChannelSQL(s) + `, '` + schema.FlowNotifyPrefix + `' || n) FROM unnest($1::text[]) AS n`
}
