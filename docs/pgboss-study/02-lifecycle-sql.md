# 02 - Job lifecycle SQL (pg-boss 12.41.0, src/plans.ts DML)

Scope: every runtime statement builder in `src/plans.ts` that reads or writes jobs and queues, plus
enough of `src/manager.ts` / `src/boss.ts` / `src/navigator.ts` to say how each statement is called.
DDL (CREATE TABLE/INDEX/FUNCTION, migrations, BAM) is the other reader's area; it is summarised here
only where a query depends on it. Only the plain PostgreSQL path is documented; branch points for other
backends are listed in section 13.

Conventions used below:

- `${schema}` is the schema (default `pgboss`), interpolated as an identifier.
- `${table}` is the queue's physical job table, read from `queue.table_name`. With partitioning (the
  Postgres default) every non-partitioned queue's jobs live in `job_common` (the DEFAULT partition of
  `job`) and a queue created with `partition: true` has its own table `j<sha224(name) hex>` attached as
  a LIST partition `FOR VALUES IN (name)`. Statements that address a single queue go straight to
  `${table}` (partition pruning for free); statements that may cross queues (dead-letter copies,
  redrive inserts, flow children, `retryJobs`, `clearBlocking`) go through the parent `${schema}.job`,
  which routes rows. A Go v1 port that does not partition can treat `${table}` as always `job`.
- Queue names are **interpolated as SQL literals** in many statements (`j.name = '${name}'`). This is
  safe only because names are validated against `^[\w.\-/]+$` (attorney.ts `assertObjectName`). A Go
  port should bind them as parameters instead, or keep the same validation.
- `job_now()` is `${schema}.job_now()`, a `LANGUAGE sql STABLE` function whose body is
  `SELECT pg_catalog.now();` - i.e. **transaction start time**. Every timestamp pg-boss writes goes
  through it (a test clock swaps the body). Consequences: all rows of one batch insert share one
  `created_on`; a job created/completed inside a long application transaction carries a stamp from the
  BEGIN, not the COMMIT (this is why the stats code has a 10 s lag window, see 10.3).

---

## 1. The tables the DML touches

### 1.1 `job` (createTableJob, plans.ts 960-1014)

| column | type | default | meaning |
|---|---|---|---|
| id | uuid | gen_random_uuid() | PK is **(name, id)**, not id alone |
| name | text | | queue name; partition key; FK `q_fkey` -> queue(name) ON DELETE RESTRICT, DEFERRABLE INITIALLY DEFERRED (partitioned install) |
| priority | int | 0 | higher runs first |
| data | jsonb | | payload |
| state | `job_state` enum | 'created' | see 2 |
| retry_limit | int | 2 | |
| retry_count | int | 0 | number of *re*-claims; doubles as the attempt fence token (5.3) |
| retry_delay | int | 0 | seconds |
| retry_backoff | bool | false | |
| retry_delay_max | int | null | cap on backoff, NULL = no cap |
| expire_seconds | int | 900 | max time in `active` |
| deletion_seconds | int | 7 days | keep a finished job this long after completed_on; 0 = forever |
| singleton_key | text | | policy key |
| singleton_on | **timestamp without time zone** | | throttle slot start |
| group_id, group_tier | text | | concurrency groups |
| start_after | timestamptz | now() | not fetchable before |
| created_on | timestamptz | now() | |
| started_on | timestamptz | | first set by fetch; survives retries |
| completed_on | timestamptz | | set on completed / cancelled / failed |
| keep_until | timestamptz | now()+14d | a still-queued job past this is deleted by retention |
| output | jsonb | | result / error |
| dead_letter | text | | FK `dlq_fkey` -> queue(name), deferrable |
| policy | text | | copied from the queue at insert; drives the partial unique indexes |
| heartbeat_on | timestamptz | | set at claim and by touch() |
| heartbeat_seconds | int | | null = no heartbeat supervision |
| blocked | bool | false | flow child waiting on parents |
| blocking | bool | false | flow parent whose completion has not been propagated yet |
| pending_dependencies | int | 0 | parents not yet completed |
| source_name, source_id, source_created_on, source_retry_count, source_output | | | dead-letter provenance of the job this DLQ row was copied from |
| source_root_id | uuid | | id of the first job of a dead-letter/redrive chain |
| trace_context | jsonb | | OpenTelemetry carrier |
| upsert_by_key | bool | | set only by upsert()-by-key inserts (job_i13) |

Column-name aliases returned to callers: `JOB_COLUMNS_MIN` (1017) =
`id, name, data, retry_count AS "retryCount", expire_seconds AS "expireInSeconds", heartbeat_seconds
AS "heartbeatSeconds", group_id AS "groupId", group_tier AS "groupTier"`; `JOB_COLUMNS_ALL` (1018-1046)
adds policy, state, priority, retryLimit, retryDelay, retryBackoff, retryDelayMax, startAfter, startedOn,
singletonKey, singletonOn, deleteAfterSeconds (= deletion_seconds), heartbeatOn, createdOn, completedOn,
keepUntil, deadLetter, blocked, blocking, pendingDependencies, output, sourceName, sourceId,
sourceCreatedOn, sourceRetryCount, sourceOutput, sourceRootId. (Note: `trace_context` and
`upsert_by_key` are never returned except trace_context as `"__traceContext"` from fetch.)

### 1.2 Indexes the DML relies on (createIndexJob*, 1383-1509)

Predicates are on the enum, whose **declaration order is load-bearing**:
`created < retry < active < completed < cancelled < failed` (createEnumJobState 276-289). So
`state < 'active'` means "queued" (created or retry), `state <= 'active'` means created/retry/active,
`state > 'active'` means finished, `state < 'completed'` means created/retry/active.

| index | definition | role |
|---|---|---|
| PK | (name, id) | every by-id statement filters `name = $1 AND id = ANY(...)` |
| job_i1 UNIQUE | (name, COALESCE(singleton_key,'')) WHERE state='created' AND policy='short' | short policy |
| job_i2 UNIQUE | (name, COALESCE(singleton_key,'')) WHERE state='active' AND policy='singleton' | singleton policy |
| job_i3 UNIQUE | (name, state, COALESCE(singleton_key,'')) WHERE state<='active' AND policy='stately' | stately: one per (key, state) |
| job_i4 UNIQUE | (name, singleton_on, COALESCE(singleton_key,'')) WHERE state<>'cancelled' AND singleton_on IS NOT NULL | throttle/debounce slot, every policy |
| job_i6 UNIQUE | (name, COALESCE(singleton_key,'')) WHERE state<='active' AND policy='exclusive' | exclusive |
| job_i8 UNIQUE | (name, singleton_key) WHERE state IN ('active','retry','failed') AND policy='key_strict_fifo' | key_strict_fifo holder |
| job_i10 | (name, singleton_key, state DESC, created_on, id) INCLUDE (start_after) WHERE state<'active' AND NOT blocked AND policy='key_strict_fifo' | FIFO head-per-key scan |
| CHECK job_key_strict_fifo_singleton_key_check | NOT (policy='key_strict_fifo' AND singleton_key IS NULL) | |
| job_i11 | (name, priority DESC, created_on, start_after) WHERE state<'active' AND NOT blocked | **the fetch index** |
| job_i7 | (name, group_id) WHERE state='active' AND group_id IS NOT NULL | group concurrency counts |
| job_i9 | (name, id) WHERE blocking AND state='completed' | flow resolver work list |
| job_i12 | (source_root_id) WHERE source_root_id IS NOT NULL | DLQ lineage |
| job_i13 UNIQUE | (name, singleton_key) WHERE state='created' AND upsert_by_key | concurrent upserts of one key |
| job_i14 | (name, state, blocked, start_after) WHERE state IN (created,retry,active,failed) | monitor gauges |
| job_i15 | (name, created_on) | stats windows, findJobs paging |
| job_i16 | (name, completed_on) WHERE completed_on IS NOT NULL | stats windows |
| job_i17 | (name, singleton_key, created_on) WHERE state<'active' AND singleton_key IS NOT NULL | update()/upsert() by key |

On a per-queue partition only the policy index for that queue's policy is created (create_queue
1232-1244); on `job_common` all of them exist.

### 1.3 `queue` (createTableQueue, 417-463) - columns the lifecycle reads

`name` PK, `policy`, `retry_limit`, `retry_delay`, `retry_backoff`, `retry_delay_max`,
`expire_seconds`, `retention_seconds`, `deletion_seconds`, `dead_letter` (FK to queue, CHECK not self),
`partition`, `table_name`, `heartbeat_seconds`, `notify`, `paused_on`, `warning_queued`, plus cached
stats (`deferred_count`, `blocked_count`, `queued_count`, `ready_count`, `active_count`,
`failed_count`, `total_count`, `retained_count`, `retained_on`, `created_delta`, `completed_delta`,
`failed_delta`, `delta_on`, `delta_seconds`, `wait_bins`, `run_bins`, `ready_oldest_seconds`,
`ready_history`, `singletons_active`) and maintenance claims (`monitor_claim_on`, `monitor_on`,
`maintain_on`), `created_on`, `updated_on`.

Defaults (QUEUE_DEFAULTS 117-126): expire 900 s, retention 14 d, deletion 7 d, retry_limit 2,
retry_delay 0, retry_backoff false, warning_queued 0, partition false.

### 1.4 Others

- `version` (380-391): `version int PK`, single row; `cron_on`, `bam_on`, `flow_on`, `reindex_on`,
  `monitor_backoff_on` are global interval claims.
- `subscription(event, name -> queue ON DELETE CASCADE, created_on, updated_on, PK(event,name))`.
- `schedule(name -> queue ON DELETE CASCADE, key default '', kind, cron, timezone, data, options,
  created_on, updated_on, last_job_id, sent_on, PK(name,key))`.
- `job_dependency(child_name, child_id, parent_name, parent_id, PK(all four))` + index
  `job_dep_parent_idx(parent_name, parent_id)`. No FKs to job.
- `queue_stats` (history snapshots), `warning`, `instance`, `bam` - peripheral.

---

## 2. State machine

States: `created`, `retry`, `active`, `completed`, `cancelled`, `failed`. Orthogonal flags:
`blocked` (not fetchable regardless of state), `blocking`. "Queued" = created or retry. There is no
`expired` or `archived` state in v12; there is no archive table (retention deletes rows outright).

| from | to | operation (builder) | notes |
|---|---|---|---|
| (none) | created | send/insert/flow/upsert (insertJobs, insertFlowJobs), DLQ copy (failJobsBody `dlq_jobs`, insertDeadLetterJob), redrive (redriveJobs), cron (sendScheduledJobs) | may be silently skipped by ON CONFLICT |
| (none) | completed | sendScheduledJobs "bridge" row only | compatibility marker, never runs |
| created, retry | active | fetchNextJob | requires NOT blocked, start_after <= now, queue not paused, policy gates |
| active | completed | completeJobs / completeJobsWithOutputs | |
| created, retry (also active) | completed | completeJobs with `includeQueued` | also clears blocked / pending_dependencies |
| active (or created/retry when unfenced) | retry | failJobsById, failJobsByTimeout, failJobsByHeartbeat, failJobsByIdWithOutputs | delete + re-insert; only when retry_count < retry_limit and the re-insert does not conflict |
| active (or created/retry when unfenced) | failed | same as above | retries exhausted, OR the retry re-insert hit a unique index, OR deadLetterJobsByIdWithOutputs (forced). Spawns a DLQ copy if dead_letter set |
| created, retry, active | cancelled | cancelJobs | fenced variant: active only |
| cancelled | created | resumeJobs | |
| failed | retry | retryJobs | bumps retry_limit by 1 |
| any (used on active) | created | restoreJobs | clears started_on/heartbeat_on; used to give back over-claimed group jobs |
| created, retry | created, retry (edited) | updateJob | in-place edit, state unchanged |
| created, retry in a DLQ | (deleted) + new created job in source queue | redriveJobs | |
| created, retry in a DLQ | failed (in place) | redriveJobs conflict path | output = redrive_conflict reason |
| any | (deleted) | deleteJobsById, deletion (retention), deleteQueuedJobs/deleteStoredJobs/deleteAllJobs, truncate, delete_queue | |
| flag: blocked=true | blocked=false | resolveFlowJobs (background) | when pending_dependencies reaches 0 |
| flag: blocking=true (state completed) | blocking=false | resolveFlowJobs | |

Things that never happen: completed/cancelled -> anything except via resume (cancelled only) or
delete; failed -> anything except retry()/delete (and redrive for DLQ-queued rows, which are not
failed). A job is never moved between queues; the DLQ and redrive create **new** rows with new ids.

---

## 3. Insert / send

### 3.1 insertJobs (plans.ts 3290-3351; helpers 3162-3274)

Builder signature: `insertJobs(schema, { table, name, returnId=true, notify=false, slots=false,
upsertByKey=false })`. One parameter: `$1` = JSON text of an **array** of job objects. Used by
`send()` (array of one), `insert()` (many), `upsert()`, and wrapped by `insertFlowJobs`.

SQL (notify=false):

```sql
INSERT INTO ${schema}.${table} (
  id, name, data, priority, start_after, created_on, singleton_key, singleton_on,
  group_id, group_tier, expire_seconds, deletion_seconds, keep_until, retry_limit,
  retry_delay, retry_backoff, retry_delay_max, policy, dead_letter, heartbeat_seconds,
  blocked, blocking, pending_dependencies, trace_context
  [, upsert_by_key]                                   -- only when upsertByKey
)
SELECT
  COALESCE(id, gen_random_uuid()) as id,
  '<name>' as name,
  data,
  COALESCE(priority, 0) as priority,
  j.start_after,
  ${schema}.job_now() as created_on,
  "singletonKey",
  CASE
    [WHEN "__singletonSlot" IS NOT NULL THEN CAST("__singletonSlot" as timestamp)]   -- slots only (cron)
    WHEN "singletonSeconds" IS NOT NULL THEN
      'epoch'::timestamp + '1s'::interval * ("singletonSeconds"::float8 *
        floor((date_part('epoch', ${schema}.job_now()) + COALESCE("singletonOffset",0)::float8)
              / "singletonSeconds"::float8))
    ELSE NULL
  END as singleton_on,
  "groupId" as group_id,
  "groupTier" as group_tier,
  COALESCE("expireInSeconds", q.expire_seconds, 900) as expire_seconds,
  COALESCE("deleteAfterSeconds", q.deletion_seconds, 604800) as deletion_seconds,
  j.start_after + (COALESCE("retentionSeconds", q.retention_seconds, 1209600) * interval '1s') as keep_until,
  COALESCE("retryLimit", q.retry_limit, 2) as retry_limit,
  COALESCE("retryDelay", q.retry_delay, 0) as retry_delay,
  COALESCE("retryBackoff", q.retry_backoff, false) as retry_backoff,
  COALESCE("retryDelayMax", q.retry_delay_max) as retry_delay_max,
  q.policy,
  COALESCE("deadLetter", q.dead_letter) as dead_letter,
  COALESCE("heartbeatSeconds", q.heartbeat_seconds) as heartbeat_seconds,
  COALESCE(blocked, false) as blocked,
  COALESCE(blocking, false) as blocking,
  COALESCE("pendingDependencies", 0) as pending_dependencies,
  "__traceContext" as trace_context
  [, true as upsert_by_key]
FROM (
  SELECT *,
    CASE
      WHEN (right("startAfter", 1) = 'Z' OR "startAfter" ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}')
        THEN CAST("startAfter" as timestamp with time zone)
      ELSE ${schema}.job_now() + CAST(COALESCE("startAfter",'0') as interval)
    END as start_after
  FROM json_to_recordset($1::text::json) as x (
    id uuid, priority integer, data jsonb, "startAfter" text, "retryLimit" integer,
    "retryDelay" integer, "retryDelayMax" integer, "retryBackoff" boolean,
    "singletonKey" text, "singletonSeconds" integer, "singletonOffset" integer,
    ["__singletonSlot" text,]
    "groupId" text, "groupTier" text, "expireInSeconds" integer, "deleteAfterSeconds" integer,
    "retentionSeconds" integer, "deadLetter" text, "heartbeatSeconds" integer,
    blocked boolean, blocking boolean, "pendingDependencies" integer, "__traceContext" jsonb
  )
) j
LEFT JOIN ${schema}.queue q ON q.name = '<name>'
ORDER BY "singletonKey"
ON CONFLICT DO NOTHING
RETURNING id                    -- or nothing when returnId=false
```

With notify=true the insert becomes a CTE so a NOTIFY is sent in the same transaction, once, and only
if at least one inserted row is runnable now:

```sql
WITH ins AS ( <insert above> RETURNING id, start_after ),
notified AS (
  SELECT pg_notify(<channel>, '<name>') FROM ins WHERE start_after <= ${schema}.job_now() LIMIT 1
)
SELECT id FROM ins WHERE (SELECT count(*) FROM notified) >= 0   -- '< 0' when returnId=false (returns no rows)
```

`<channel>` = `('pgboss_' || left(encode(sha224('<normalized schema>'::bytea), 'hex'), 24))`
(notifyChannelSql 1310-1312), payload = queue name. The `WHERE (SELECT count(*) FROM notified) >= 0`
exists only to force evaluation of the `notified` CTE.

Returns: one row per inserted job (`id`). A **skipped row produces no row** - this is how send()
reports "refused by policy/throttle": it returns `null`. Rows are not aligned with input order once
anything is skipped.

Parameter semantics / how each option is enforced:

- **Retry/expiry/retention/dead-letter/heartbeat inheritance**: per-job value, else the queue row's
  value, else the schema default. The queue row is LEFT JOINed: if the queue was deleted after the
  caller cached it, the row still goes in with defaults and then fails the deferred FK `q_fkey` at
  commit (SQLSTATE 23503), which manager translates into a "queue not found" error. An inner join would
  have produced zero rows, indistinguishable from a policy refusal.
- **policy** is copied from the queue row (`q.policy`) onto the job. The per-policy unique indexes key
  off the job's own `policy` column, so policy is fixed per job at insert time.
- **startAfter**: text. Absolute timestamp if it ends in `Z` or starts with `YYYY-MM-DD`; otherwise a
  Postgres interval relative to `job_now()` (`'300'` = 300 seconds, `'5 minutes'`, `'PT1H'`). Numbers
  and Dates are converted to these strings by the JS layer; zone-less date-times are pinned to UTC
  client-side (Attorney.pinZonelessDateTime) because the cast would otherwise use the session TimeZone.
  A Go port should just resolve startAfter to a `time.Time` client- or server-side and bind it.
- **keep_until** = start_after + retentionSeconds (retention counts from when the job may start).
- **priority**: integer, default 0.
- **singletonKey**: stored as-is; uniqueness comes only from the policy indexes (section 11).
- **singletonSeconds / throttle**: `singleton_on` = start of the fixed-width time slot containing
  `job_now() + singletonOffset` (slots aligned to the Unix epoch, as `timestamp without time zone`).
  `job_i4` makes (name, slot, key) unique across every state except cancelled, so a second send in the
  same slot is skipped (send returns null). A completed job still holds its slot.
- **debounce (`singletonNextSlot`)** is implemented in manager.ts (#createJob 2105-2155), not SQL:
  after the first insert comes back empty, it re-runs the same statement with
  `singletonOffset = singletonSeconds` (next slot) and
  `startAfter = (singletonSeconds - floor((now - slotStart)/1000)) || 1`, plus 1 more if
  singletonSeconds > 1 (getDebounceStartAfter 2536-2551), i.e. the job is deferred to the start of the
  next slot. If the next slot is also taken, send returns null. `sendThrottled(name,data,opts,secs,key)`
  = singletonSeconds=secs, singletonNextSlot=false; `sendDebounced` = same with singletonNextSlot=true.
- **groups**: `groupId`/`groupTier` columns; no insert-time effect, enforced at fetch (4.3).
- **id**: caller may supply an id; a duplicate (name,id) conflicts on the PK and is silently skipped.
  insert() rejects duplicate ids within one batch client-side.
- **key_strict_fifo** requires singletonKey; manager rejects before SQL, and the CHECK constraint is
  the backstop.
- **ORDER BY "singletonKey"**: rows are inserted in key order. An insert meeting another transaction's
  uncommitted row on a unique index waits for it; two batches taking the same keys in opposite orders
  would deadlock (#1015). Sorting gives a global lock order.
- **ON CONFLICT DO NOTHING** with no conflict target: any unique violation (PK, job_i1/2/3/4/6/8/13)
  skips the row. This is the single mechanism behind every "send returns null" policy outcome.

`slots=true` (cron path only) adds a `"__singletonSlot"` recordset column letting the caller name the
throttle slot outright. `upsertByKey=true` sets `upsert_by_key = true` on every inserted row.

### 3.2 send() / insert() / upsert() call shapes (manager.ts)

- `send`: `insertJobs(..., returnId: true, notify: queue.notify && !noListenNotify)` with a one-element
  array. Returns id or null (+ debounce retry, above).
- `insert(name, jobs[])`: same statement, `returnId` only if asked; returns ids or null.
- `upsert(name, data, {id | singletonKey, match})` (#upsert 2224-2295): in one transaction,
  (1) `updateJob` (3.4); if it touched rows, done; (2) else `insertJobs(upsertByKey: by==='singletonKey')`;
  if it inserted, done; (3) else (insert lost a race - the conflicting row is now visible) run
  `updateJob` again. `job_i13` is what makes concurrent upserts of the same key converge: the second
  INSERT blocks on the first's uncommitted index entry, then conflicts.

### 3.3 insertFlowJobs (3462-3477) and insertDependencies (5349-5365)

`flow(jobs[])` (manager #flow 2431-2534) assigns every job an id client-side, computes per job
`blocked = dependsOn.length > 0`, `pendingDependencies = dependsOn.length` (deduplicated),
`blocking = (some job depends on it)`, then sends ONE multi-statement transaction:

```sql
BEGIN; SET LOCAL lock_timeout = 30000; SET LOCAL idle_in_transaction_session_timeout = 30000;
-- per queue:
WITH ins AS ( <insertJobs statement with $1 replaced by the JSON literal> )
SELECT 1 / (CASE WHEN (SELECT count(*) FROM ins) = <n jobs for this queue> THEN 1 ELSE 0 END);
[SELECT pg_notify(<channel>, '<queue>')]                       -- notify-enabled queues
-- once:
INSERT INTO ${schema}.job_dependency (child_name, child_id, parent_name, parent_id)
SELECT child_name, child_id, parent_name, parent_id
FROM json_to_recordset('<json>'::text::json) AS x (child_name text, child_id uuid, parent_name text, parent_id uuid)
ON CONFLICT DO NOTHING;
COMMIT;
```

Invariant: a flow is all-or-nothing. If any row is skipped by ON CONFLICT (policy, throttle, duplicate
id) the guard divides by zero (SQLSTATE 22012) and the whole transaction rolls back; manager maps 22012
to "one or more jobs could not be created". The divisor references the row count so the planner cannot
constant-fold it. Payloads are embedded as literals (not bind params) so the whole flow is one
round-trip on any driver; a Go port can instead run the statements in a pgx transaction with params and
check row counts in Go.

### 3.4 updateJob (4453-4535) - update()/upsert() in-place edit

`updateJob(schema, table, name, by: 'id'|'singletonKey', match: 'newest'|'oldest'|'all', notify)`.
`$1` = JSON object of ONLY the supplied fields (absent key = leave column alone; present-with-null =
set null for nullable columns).

```sql
WITH o AS (SELECT $1::text::jsonb AS data),
target AS (
  SELECT job.id FROM ${schema}.${table} job, o
  WHERE job.name = '<name>'
    AND job.state < 'active'
    AND <job.id = (o.data->>'id')::uuid | job.singleton_key = o.data->>'singletonKey'>
  [ORDER BY job.created_on DESC|ASC LIMIT 1]        -- by key and match != 'all'
),
upd AS (
  UPDATE ${schema}.${table} job
  SET data = CASE WHEN (o.data -> 'data') IS NOT NULL THEN o.data->'data' ELSE job.data END,
      priority = COALESCE((o.data->>'priority')::int, job.priority),
      start_after = <R>,
      keep_until = CASE
        WHEN (o.data -> 'retentionSeconds') IS NOT NULL THEN (<R>) + ((o.data->>'retentionSeconds')::int * interval '1s')
        WHEN (o.data -> 'startAfter') IS NOT NULL THEN (<R>) + (extract(epoch from (job.keep_until - job.start_after)) * interval '1s')
        ELSE job.keep_until END,
      expire_seconds = COALESCE((o.data->>'expireInSeconds')::int, job.expire_seconds),
      deletion_seconds = COALESCE((o.data->>'deleteAfterSeconds')::int, job.deletion_seconds),
      retry_limit = COALESCE(...), retry_delay = COALESCE(...), retry_backoff = COALESCE(...),
      retry_delay_max / dead_letter / heartbeat_seconds / group_id / group_tier =
        CASE WHEN (o.data -> '<key>') IS NOT NULL THEN <value> ELSE <column> END
  FROM o
  WHERE job.id IN (SELECT id FROM target)
    AND job.state < 'active'
  RETURNING job.id, job.start_after
)
SELECT id FROM upd                      -- or the pg_notify CTE pattern from 3.1 when notify
```

where `<R>` = new startAfter resolved like insertJobs, or `job.start_after` when absent.

Invariants: (a) `state < 'active'` is repeated on the UPDATE because under READ COMMITTED a concurrent
fetch can activate the target between the unlocked `target` read and the UPDATE; EvalPlanQual
re-checks the predicate on the locked row so a started job is never edited. (b) Moving start_after
slides keep_until by the same retention window, so pulling a job back never puts keep_until in the
past (which retention would treat as expired). (c) The window is `extract(epoch ...) * interval '1s'`
rather than a plain interval difference because a difference is justified into days and a day across
DST is 23/25 h (retentionWindow 3561-3566). id/state/singleton identity are never changed.

Returns ids updated.

### 3.5 sendScheduledJobs (3353-3460) - cron pass insert

Peripheral to the lifecycle; summary only. One statement that (1) compare-and-sets each schedule's
cursor `schedule.sent_on` from the value it was read with to `through` (matching cron, timezone,
data, options too, so a schedule changed since it was read claims nothing), (2) inserts jobs only for
occurrences after the claimed cursor, via the parent `job` table with the same JOB_INSERT_COLUMNS /
jobInsertValues as insertJobs plus `state`/`completed_on`, `ON CONFLICT DO NOTHING`, sorted by
(name, singletonKey); (3) optional pg_notify per runnable queue. `$1` = schedules recordset, `$2` =
jobs recordset. It also writes compatibility "send-it bridge" rows (state completed, queue
`__pgboss__send-it`) so pre-12.40 instances conflict on job_i4 - a Go port with no legacy fleet can
drop all `bridge*` logic. The cursor CAS is the invariant: two instances racing a schedule cannot both
send an occurrence because the loser's UPDATE re-checks `sent_on IS NOT DISTINCT FROM d.prev` after
waiting on the row lock and matches nothing.

---

## 4. Fetch (claim)

### 4.1 fetchNextJob (2684-2925)

Options: `{ schema, table, name, policy, limit (batchSize, default 1), includeMetadata,
includeTraceContext, ignoreStartAfter, ignoreGroups: string[], groupConcurrency: int |
{default, tiers: {tier: limit}}, minPriority, maxPriority }`; second arg `noSkipLocked`.
Bind parameters (buildFetchParams 2632-2682), numbered in this order, each only if used:
ignoreGroups `$n::text[]`, groupConcurrency.default `$n::int`, tiers `$n::text::jsonb`,
minPriority `$n::int`, maxPriority `$n::int`. Everything else (name, limit, policy) is interpolated.

Base shape (standard / short / exclusive queue, no groups, limit N):

```sql
WITH
next AS (
  SELECT j.id
  FROM ${schema}.${table} j
  WHERE j.name = '<name>'
    AND j.state < 'active'
    AND NOT j.blocked
    AND NOT EXISTS (SELECT 1 FROM ${schema}.queue pq WHERE pq.name = '<name>' AND pq.paused_on IS NOT NULL)
    AND j.start_after <= ${schema}.job_now()            -- omitted with ignoreStartAfter
    [AND (j.group_id IS NULL OR j.group_id <> ALL($ignoreGroups))]
    [AND j.priority >= $min] [AND j.priority <= $max]
  ORDER BY j.priority desc, j.created_on
  LIMIT <N>
  FOR UPDATE OF j SKIP LOCKED
)
UPDATE ${schema}.${table} j SET
  state = 'active',
  started_on = ${schema}.job_now(),
  heartbeat_on = ${schema}.job_now(),
  retry_count = CASE WHEN started_on IS NOT NULL THEN retry_count + 1 ELSE retry_count END
FROM next
WHERE name = '<name>' AND j.id = next.id
RETURNING j.<JOB_COLUMNS_MIN | JOB_COLUMNS_ALL> [, j.trace_context as "__traceContext"]
```

Returns the claimed jobs with **post-update** values (state active, retryCount already incremented).
`includeMetadata` only switches the RETURNING column list.

What is set on claim: `state='active'`, `started_on=now`, `heartbeat_on=now`, and `retry_count+1`
**only if the job had been started before** (RHS `started_on` is the pre-update value). So the first
claim leaves retry_count=0, a re-claim after a retry/expiry increments it. `restoreJobs` clears
started_on, so a claim after a give-back does not increment (by design).

Ordering: `priority DESC, created_on ASC`, deliberately **without an id tiebreak**: job_i11 is
`(name, priority DESC, created_on, start_after)` and satisfies this ORDER BY with no sort node; ties
(same created_on, e.g. one batch insert) fall back to index order, which tracks insertion order better
than a random uuid. `start_after` is a trailing key column (not INCLUDE) so not-yet-due rows are
filtered inside the index (FOR UPDATE forces an Index Scan, so INCLUDE would not help). The
`priority`/`orderByCreatedOn` fetch options are deprecated no-ops.

Race design:
- `FOR UPDATE OF j SKIP LOCKED` in the `next` CTE: concurrent fetchers lock disjoint rows. If a row
  was claimed and committed between snapshot and lock, EvalPlanQual re-evaluates `state < 'active'`
  on the new version and drops it.
- The pause gate is an uncorrelated subquery: Postgres plans it as a one-time filter, so a paused
  queue does not scan job at all. It reads `queue.paused_on` live (not cached), so pause takes effect
  on every instance on its next fetch.
- `start_after <= job_now()` uses `<=` so a job inserted with start_after = now is fetchable by the
  next statement even on coarse clocks.
- A unique violation (23505) from a policy index during the UPDATE (two fetchers activating different
  jobs of one singleton key) aborts the statement; manager treats 23505 from fetch as an empty result
  and rethrows anything else.

### 4.2 Policy variants of the fetch

**singleton / stately** (`singletonPolicy`): adds to `next`'s WHERE

```sql
AND NOT EXISTS (
  SELECT 1 FROM ${schema}.${table} singleton_probe
  WHERE singleton_probe.name = j.name
    AND singleton_probe.state = 'active'
    AND singleton_probe.policy = '<policy>'
    AND COALESCE(singleton_probe.singleton_key, '') = COALESCE(j.singleton_key, '')
)
```

so a key that already has an active job is skipped instead of losing the fetch to a job_i2/job_i3
conflict (which would block keys behind it). Read live, not from cached `singletons_active`.
With `limit > 1` (`singletonFetch`), `next` also selects `singleton_key, priority, created_on` and a
ranking CTE keeps one job per key:

```sql
, singleton_ranking AS (
  SELECT id, row_number() OVER (PARTITION BY singleton_key ORDER BY priority desc, created_on) as singleton_rn
  FROM next
)
UPDATE ... FROM singleton_ranking WHERE name='<name>' AND j.id = singleton_ranking.id AND singleton_rn = 1
```

Note the jobs in `next` with rn > 1 stay locked until commit but are not updated. (The probe and the
ranking are not a guarantee against concurrent fetchers; the unique index is.)

**key_strict_fifo** (`keyStrictFifo`): a MATERIALIZED heads CTE picks one head per key, and the fetch
may only take heads whose key has no holder:

```sql
WITH strict_fifo_heads AS MATERIALIZED (
  SELECT DISTINCT ON (h.singleton_key) h.id
  FROM ${schema}.${table} h
  WHERE h.name = '<name>' AND h.state < 'active' AND NOT h.blocked
    AND h.policy = 'key_strict_fifo'
    [AND h.start_after <= ${schema}.job_now()]
  ORDER BY h.singleton_key, h.state DESC, h.created_on, h.id
),
next AS ( ... base WHERE ...
    AND j.id IN (SELECT id FROM strict_fifo_heads)
    AND NOT EXISTS (
      SELECT 1 FROM ${schema}.${table} b
      WHERE b.name = j.name AND b.singleton_key = j.singleton_key
        AND b.state IN ('active','retry','failed')
        AND b.policy = 'key_strict_fifo' AND b.id <> j.id)
  ... )
```

Subtle: `state DESC` makes a `retry` job (retry > created) its key's head. A retry job holds job_i8
and the blocker NOT EXISTS rejects all its siblings; if created_on picked the head, an older deferred
sibling whose start_after has since arrived could become head while being unfetchable (blocked by the
retry holder), and the retry job (fetchable, not head) would deadlock the key. Heads exclude deferred
(`start_after > now`) and blocked jobs, so a later job of the same key can run ahead of a deferred
one. `minPriority/maxPriority` apply after head selection and cannot skip a head. job_i10 serves the
DISTINCT ON scan as an index-only scan (INCLUDE start_after is load-bearing). Cost scales with the
number of distinct keys with queued jobs.

**short / exclusive / standard**: no fetch-time policy logic. exclusive cannot conflict on claim
(only one job per key in created/retry/active exists at all); short allows unlimited active.

### 4.3 Group concurrency (global, `groupConcurrency`)

Limit per `group_id` across the cluster; `tiers` maps `group_tier` -> limit, `default` otherwise.
Jobs with NULL group_id are unrestricted.

- Single limit of 1 and no tiers (`hasSingleGroupConcurrency`): filter in `next`:
  `(j.group_id IS NULL OR NOT EXISTS (SELECT 1 FROM ${table} p WHERE p.name='<name>' AND p.state='active' AND p.group_id IS NOT NULL AND p.group_id = j.group_id))`.
- Otherwise a materialized map of active counts is built once, and used both as a pre-filter and
  in a ranking step:

```sql
active_group_count_map AS MATERIALIZED (
  SELECT COALESCE(jsonb_object_agg(group_id, active_cnt), '{}'::jsonb) as counts
  FROM (SELECT group_id, COUNT(*)::int as active_cnt FROM ${table}
        WHERE name='<name>' AND state='active' AND group_id IS NOT NULL GROUP BY group_id) active_groups
),
-- next WHERE adds: (j.group_id IS NULL OR <active_cnt(j.group_id)> < <groupLimit>)
-- where active_cnt(g) = COALESCE(((SELECT counts FROM active_group_count_map) ->> g)::int, 0)
--       groupLimit    = COALESCE(($tiers ->> group_tier)::int, $default)   (or just $default)
group_ranking AS (
  SELECT t.id, t.group_id, t.group_tier,
         ROW_NUMBER() OVER (PARTITION BY t.group_id ORDER BY t.priority desc, t.created_on) as group_rn,
         t.active_cnt
  FROM next t            -- or singleton_ranking WHERE singleton_rn = 1
),
group_filtered AS (
  SELECT id FROM group_ranking WHERE group_id IS NULL OR (active_cnt + group_rn) <= <groupLimit>
)
UPDATE ${table} j SET ... WHERE name='<name>' AND j.id = ANY (ARRAY(SELECT id FROM group_filtered))
```

The JSONB map plus `= ANY(ARRAY(subquery))` are planner-defensive shapes: an uncorrelated InitPlan
evaluated once, so stale statistics cannot turn the ranking into a per-row nested loop.

Race: the counts are read from the statement snapshot, so two concurrent fetchers can both see a free
slot and over-claim. Manager closes it **after commit** (#fetch 2615-2661): it runs `getActiveGroupCounts`
(3151-3160: `SELECT group_id, COUNT(*)::int FROM ${table} WHERE name=$1 AND state='active' AND
group_id = ANY($2::text[]) GROUP BY group_id`), walks its batch from the end, and for each job whose
group's committed active count exceeds the limit it gives the job back with `restoreJobs` (decrementing
the in-memory count as it goes). If a restore hits 23505 (e.g. stately created slot refilled) it
retries ids one at a time and keeps the refused ones. If everything was given back it sleeps
random(0..50 ms) and refetches, up to 3 attempts; it also sends a NOTIFY / local wake for given-back
jobs. Of two racing fetches at least the later count sees both claims.

`ignoreGroups` is used by the in-process `localGroupConcurrency` (per-node limits, no DB tracking):
the worker passes the groups it has saturated locally so the fetch skips them; excess claimed jobs are
restored before their handler starts.

### 4.4 Attempt fencing (2927-2978, test/attemptFenceTest.ts, issue #925)

Problem: a worker whose claim lapsed (heartbeat went stale, or expire_seconds passed, so the
supervisor failed the job to `retry`) keeps running its handler. Meanwhile another worker re-claims
the job; it is `active` again, under a new attempt. When the stale handler finally calls
complete()/fail()/cancel()/touch()/deleteJob(), matching on `id AND state='active'` alone would land
on the newer attempt: complete would overwrite its outcome, fail would delete-and-requeue the live
attempt, and touch from the stale worker would keep the newer attempt's heartbeat fresh even if the
worker that now owns it has died.

Mechanism: every re-claim increments `retry_count`, so `(id, retry_count)` as returned by fetch names
one attempt. Settle calls that receive `{id, retryCount}` objects (what fetch/work hand out) are
fenced; plain id strings are not.

```sql
-- appended to the WHERE of completeJobs / cancelJobs / failJobsById / touchJobs / deleteJobsById / selectJobsToFailById
AND state = 'active'
AND (id::text || ':' || retry_count::text) = ANY($k::text[])
```

`$k` = array of `'<canonical-uuid>:<retryCount>'` strings (attemptPairs 2950-2953). The uuid is
canonicalised client-side (lower-case, hyphenated) because `id::text` always renders that way while the
`id = ANY($2::uuid[])` lookup beside it accepts any spelling. A single `= ANY(text[])` is used because
Postgres hashes that lookup (5000 jobs: 58 ms fenced vs 54 ms unfenced; array_position 149 ms; unnest
join 1063 ms). Per-job-output variants carry `retry_count` in the recordset instead:
`AND j.state = 'active' AND j.retry_count = i.retry_count` (recordsetAttemptFence 2974-2978), and the
fail variants use `(id, retry_count) IN (SELECT id, retry_count FROM output_map) AND state = 'active'`.

Always paired with `state='active'`: a job failed back to `retry` still carries the stale attempt's
retry_count until claimed again, so without the state check a stale fail could hit the queued job.
Known hole: `restore()` clears started_on, so the claim after it does not increment, and the fence
cannot distinguish the attempts on either side of a restore (pg-boss never restores a running job).
The worker's heartbeat uses the fenced `touch`, and the returned `ids` (see 5.6) tell it which jobs it
no longer owns so it can abort those handlers.

---

## 5. Settle statements

All settle statements end with `settledCountAndIds()` (3557-3559):
`SELECT COUNT(*), COALESCE(array_agg(id), '{}'::uuid[]) AS ids FROM results` - the count is reported
as `affected`, the ids say exactly which jobs landed (needed by transactional handlers and the fence).
Common parameters: `$1` queue name (text), `$2` ids (uuid[]).

### 5.1 completeJobs (2980-3040)

```sql
WITH results AS (
  UPDATE ${schema}.${table}
  SET completed_on = ${schema}.job_now(),
      state = 'completed',
      output = $3::jsonb,
      blocked = <false | blocked>,                         -- false only with includeQueued
      pending_dependencies = <0 | pending_dependencies>    -- 0 only with includeQueued
  WHERE name = $1
    AND id = ANY($2::uuid[])
    AND <state = 'active' | state < 'completed'>           -- includeQueued: created/retry/active
    [<attempt fence on $4>]
  RETURNING id
)
SELECT COUNT(*), COALESCE(array_agg(id), '{}'::uuid[]) AS ids FROM results
```

`$3` output: JSON text; manager serialises non-object values as `{"value": x}`, null/undefined as SQL
NULL. Transition active -> completed (or queued -> completed with includeQueued, which also force-
unblocks a flow child). **No dependency work here**: unblocking flow children inline made completion
scale with partition count (#824), so it is done by the background resolver (section 8). Completing a
parent only leaves it in job_i9 (`blocking AND state='completed'`).

### 5.2 completeJobsWithOutputs (3042-3063)

Per-job outputs in one statement; always fenced:

```sql
WITH input AS (SELECT * FROM json_to_recordset($2::text::json) AS x (id uuid, retry_count int, output jsonb)),
results AS (
  UPDATE ${schema}.${table} j
  SET completed_on = ${schema}.job_now(), state = 'completed', output = i.output
  FROM input i
  WHERE j.name = $1 AND j.id = i.id AND j.state = 'active' AND j.retry_count = i.retry_count
  RETURNING j.id
)
SELECT COUNT(*), ... FROM results
```

Used by batch work() with per-job results (perJobResults): manager splits the batch into
completed / failed / deadletter dispositions and runs this, failJobsByIdWithOutputs and
deadLetterJobsByIdWithOutputs.

### 5.3 fail: failJobsById (3479-3484) + failJobs (3546-3551) + failJobsBody (3568-3809)

`failJobsById` WHERE: `name = $1 AND id = ANY($2::uuid[]) AND state < 'completed' [fence on $4]`,
output `$3::jsonb`. Unfenced, a queued (created/retry) job can be failed too.

`failJobsBody(where, output, forceTerminal=false)` is the shared CTE chain (also used by expiry and the
with-outputs variants). Failure is **DELETE + re-INSERT**, not UPDATE:

```sql
WITH deleted_jobs AS (
  DELETE FROM ${schema}.${table} WHERE <where> RETURNING *
),
retried_jobs AS (
  INSERT INTO ${schema}.${table} (<all 36 columns: id, name, priority, data, state, retry_limit,
     retry_count, retry_delay, retry_backoff, retry_delay_max, start_after, started_on, singleton_key,
     singleton_on, group_id, group_tier, expire_seconds, deletion_seconds, created_on, completed_on,
     keep_until, policy, output, dead_letter, heartbeat_on, heartbeat_seconds, blocked, blocking,
     pending_dependencies, source_name, source_id, source_created_on, source_retry_count,
     source_output, source_root_id, trace_context>)
  SELECT
    id, name, priority, data,
    CASE WHEN retry_count < retry_limit THEN 'retry' ELSE 'failed' END::job_state,   -- forceTerminal: 'failed'
    retry_limit, retry_count, retry_delay, retry_backoff, retry_delay_max,
    r.next_start_after as start_after,
    started_on, singleton_key, singleton_on, group_id, group_tier, expire_seconds, deletion_seconds,
    created_on,
    CASE WHEN retry_count < retry_limit THEN NULL ELSE ${schema}.job_now() END,      -- forceTerminal: job_now()
    r.next_start_after + (extract(epoch from (keep_until - start_after)) * interval '1s') as keep_until,
    policy, <output>, dead_letter,
    NULL as heartbeat_on,
    heartbeat_seconds, blocked, blocking, pending_dependencies,
    source_name, source_id, source_created_on, source_retry_count, source_output, source_root_id, trace_context
  FROM deleted_jobs, LATERAL (
    SELECT CASE
      WHEN retry_count = retry_limit THEN start_after
      WHEN NOT retry_backoff THEN ${schema}.job_now() + retry_delay * interval '1'
      ELSE ${schema}.job_now() + LEAST(
             retry_delay_max,
             GREATEST(retry_delay, 1) * (
               2 ^ LEAST(16, retry_count + 1) / 2 +
               2 ^ LEAST(16, retry_count + 1) / 2 * random()
             )
           ) * interval '1s'
    END as next_start_after
  ) r
  ON CONFLICT DO NOTHING
  RETURNING *
),
failed_jobs AS (
  INSERT INTO ${schema}.${table} (<same columns>)
  SELECT <same, but> 'failed' as state, start_after (unchanged), job_now() as completed_on,
         keep_until (unchanged), <output>, NULL as heartbeat_on, ...
  FROM deleted_jobs
  WHERE id NOT IN (SELECT id from retried_jobs)
  RETURNING *
),
results AS (SELECT * FROM retried_jobs UNION ALL SELECT * FROM failed_jobs),
dlq_jobs AS (
  INSERT INTO ${schema}.job (name, priority, data, retry_limit, retry_backoff, retry_delay,
      start_after, created_on, keep_until, deletion_seconds, expire_seconds, singleton_key,
      group_id, group_tier, heartbeat_seconds, source_name, source_id, source_created_on,
      source_retry_count, source_output, source_root_id, trace_context)
  SELECT r.dead_letter, r.priority, r.data, q.retry_limit, q.retry_backoff, q.retry_delay,
      job_now(), job_now(), job_now() + q.retention_seconds * interval '1s', q.deletion_seconds,
      q.expire_seconds, r.singleton_key, r.group_id, r.group_tier, q.heartbeat_seconds,
      r.name, r.id, r.created_on, r.retry_count, r.output, COALESCE(r.source_root_id, r.id), r.trace_context
  FROM results r JOIN ${schema}.queue q ON q.name = r.dead_letter
  WHERE state = 'failed'
)
SELECT COUNT(*), COALESCE(array_agg(id), '{}'::uuid[]) AS ids FROM results
```

Retry decision: `retry_count < retry_limit` -> `retry`, else `failed`. Since retry_count counts
re-claims (0 on the first attempt), retry_limit = N gives N retries after the first attempt.
retry_count is NOT incremented here; the next fetch increments it.

Retry delay (seconds), with c = retry_count at failure time:
- retries exhausted (`c = retry_limit`): start_after unchanged (irrelevant, state is failed).
- `retry_backoff = false`: `now + retry_delay` seconds (`interval '1'` = 1 second). retry_delay_max
  is ignored.
- `retry_backoff = true`: `e = 2^min(16, c+1)`; `delay = max(retry_delay, 1) * (e/2 + e/2 * random())`
  = `base * 2^c * (1 + U[0,1))` for c < 16, i.e. uniformly in `[base*2^c, base*2^(c+1))`; then
  `LEAST(retry_delay_max, delay)`. **Postgres LEAST ignores NULL**, so `retry_delay_max NULL` means no
  cap while `0` is a real cap of 0. Exponent capped at 16. The LATERAL computes it once per row because
  random() would otherwise be evaluated per reference. Note `2 ^ x` in Postgres is float8 exponentiation.
- keep_until moves by the same amount as start_after (retention window preserved), so retention never
  deletes a job waiting for its retry.
- heartbeat_on reset to NULL; started_on kept (so the next claim increments retry_count).

Why DELETE + INSERT instead of UPDATE: an UPDATE cannot do `ON CONFLICT`. The re-insert as `retry`
can violate a policy index (stately: the key already has a job in `retry`; key_strict_fifo or
exclusive in pathological cases), and the design wants that to **degrade to `failed`** rather than
abort the statement. `failed_jobs` inserts exactly the rows whose retry insert was skipped
(`id NOT IN retried_jobs`). This is the documented stately behaviour: "once a job exists in retry,
failing another active job bypasses retry and forces failed". (My inference, not stated in the
source: the deleted row's own index entries do not conflict with its re-insert because the speculative
insert check ignores a tuple deleted by the same transaction. pg-boss relies on this working; a Go port
reusing the SQL verbatim inherits it.)

Dead letter: every row that ends `failed` (exhausted retries, retry conflict, or forced) and has
`dead_letter` set gets a **new** job (new id, state created, start now) in the DLQ queue, whose config
comes from the DLQ queue row. The copy deliberately does **not** set `policy` (NULL, so it is exempt
from all policy indexes), `dead_letter` (no chaining), `retry_delay_max`, `singleton_on`, `output`
(the failed job's output goes into `source_output`). It is inserted through the parent `job` so the
partition router places it. If the DLQ queue row is missing the JOIN drops the copy silently (the FK on
the queue's `dead_letter` normally prevents that). The original failed row stays in its queue.

`<output>` for failJobsById is `$3::jsonb`; for expiry a constant JSON (6.1); for the with-outputs
variants `(SELECT om.output FROM output_map om WHERE om.id = deleted_jobs.id)`.

### 5.4 failJobsByIdWithOutputs (3811-3825) / deadLetterJobsByIdWithOutputs (3827-3840)

```sql
WITH output_map AS (SELECT * FROM json_to_recordset($2::text::json) AS x (id uuid, retry_count int, output jsonb)),
<failJobsBody with
   where  = name = $1 AND (id, retry_count) IN (SELECT id, retry_count FROM output_map) AND state = 'active'
   output = (SELECT om.output FROM output_map om WHERE om.id = deleted_jobs.id)
   forceTerminal = false | true>
SELECT COUNT(*), ... FROM results
```

The dead-letter variant (`forceTerminal`) fails terminally regardless of retries remaining, so the job
routes straight to the DLQ ("deadletter" disposition of perJobResults).

### 5.5 cancelJobs (3085-3099)

```sql
WITH results as (
  UPDATE ${schema}.${table}
  SET completed_on = ${schema}.job_now(), state = 'cancelled'
  WHERE name = $1 AND id = ANY($2::uuid[]) AND state < 'completed' [fence on $3]
  RETURNING id
)
SELECT COUNT(*), ... FROM results
```

created/retry/active -> cancelled. Cancelling frees the job_i4 throttle slot (job_i4 excludes
cancelled) and every policy slot.

### 5.6 touchJobs - heartbeat (3531-3544)

```sql
WITH results AS (
  UPDATE ${schema}.${table} SET heartbeat_on = ${schema}.job_now()
  WHERE name = $1 AND id = ANY($2::uuid[]) AND state = 'active' [fence on $3]
  RETURNING id
)
SELECT COUNT(*), ... FROM results
```

The worker calls it every `min(heartbeatSeconds of the batch) / 2` seconds with fenced pairs; ids
missing from the result are claims it lost, whose handlers it aborts.

### 5.7 resumeJobs (3101-3137)

```sql
WITH resumable as (
  SELECT id, completed_on FROM ${schema}.${table}
  WHERE name = $1 AND id = ANY($2::uuid[]) AND state = 'cancelled'
),
results as (
  UPDATE ${schema}.${table} j
  SET completed_on = NULL,
      state = 'created',
      upsert_by_key = NULL,
      start_after = GREATEST(j.start_after, ${schema}.job_now()),
      keep_until = GREATEST(j.start_after, ${schema}.job_now()) + (extract(epoch from (j.keep_until - j.start_after)) * interval '1s')
  FROM resumable r
  WHERE j.name = $1 AND j.id = r.id AND j.state = 'cancelled'
  RETURNING r.completed_on
)
SELECT COUNT(*), (COUNT(*) FILTER (WHERE completed_on <= (SELECT retained_on FROM ${schema}.queue WHERE name = $1)))::int AS retained
FROM results
```

cancelled -> created. The pre-update completed_on is read through the `resumable` CTE because
RETURNING sees the new (NULL) value; `retained` is how many of them the stats' retained_count had
counted, which manager then subtracts with `reduceRetainedCount` (10.4). upsert_by_key is cleared so a
resumed job never collides in job_i13 with a newer upserted job of the same key. Not guarded by
ON CONFLICT: resuming into a taken policy slot (e.g. short queue with a created job of that key) raises
23505.

### 5.8 retryJobs (4434-4451)

```sql
WITH results as (
  UPDATE ${schema}.job
  SET state = 'retry',
      retry_limit = retry_limit + 1,
      completed_on = NULL,
      start_after = GREATEST(start_after, ${schema}.job_now()),
      keep_until = GREATEST(start_after, ${schema}.job_now()) + <retention window>
  WHERE name = $1 AND id = ANY($2::uuid[]) AND state = 'failed'
  RETURNING 1
)
SELECT COUNT(*) from results
```

failed -> retry. Bumps retry_limit so the manual retry is "free" of the exhausted budget. Goes through
parent `job`. Unblocks a key_strict_fifo key (the job still holds job_i8 but in `retry`, so it becomes
the key's head). Can raise 23505 on stately if the key's retry slot is taken.

### 5.9 restoreJobs (3139-3149)

```sql
UPDATE ${schema}.${table}
SET state = 'created', started_on = NULL, heartbeat_on = NULL, upsert_by_key = NULL
WHERE name = $1 AND id = ANY($2::uuid[])
```

No state guard. Used internally to give back over-claimed jobs (4.3, local group concurrency). Since
started_on is cleared, the next claim does not increment retry_count. Can raise 23505 (short/stately
created slot).

### 5.10 deleteJobsById (1856-1873)

```sql
WITH results as (
  DELETE FROM ${schema}.${table}
  WHERE name = $1 AND id = ANY($2::uuid[]) [fence on $3]
  RETURNING id, state, completed_on
)
SELECT COUNT(*), COALESCE(array_agg(id), '{}'::uuid[]) AS ids,
  (COUNT(*) FILTER (WHERE state IN ('completed','cancelled')
     AND completed_on <= (SELECT retained_on FROM ${schema}.queue WHERE name = $1)))::int AS retained
FROM results
```

Any state. `retained` feeds reduceRetainedCount(name, retained, retained) so total/retained counts drop
immediately. No dependency cleanup here; orphaned job_dependency rows are swept by maintenance (7.3).

---

## 6. Expiration and abandoned-job detection

### 6.1 failJobsByTimeout / failJobsByHeartbeat (3486-3529)

Run by the supervisor's monitor step (boss.ts #monitor 429-538) for the queues whose monitor claim it
won, per physical table, in batches of `EXPIRY_BATCH_SIZE = 1000`, repeated while a batch comes back
full.

Predicates (queues interpolated as `ARRAY['a','b']::text[]`):

```sql
-- timedOut
state = 'active' AND (started_on + expire_seconds * interval '1s') < ${schema}.job_now()
  AND name = ANY(<queues>)
-- heartbeatLost
state = 'active' AND heartbeat_seconds IS NOT NULL
  AND (heartbeat_on + heartbeat_seconds * interval '1s') < ${schema}.job_now()
  AND name = ANY(<queues>)
```

Statement (expireJobs 3513-3529), wrapped by `locked()` with advisory key `<table>failJobsByTimeout`
or `<table>failJobsByHeartbeat`:

```sql
BEGIN; SET LOCAL lock_timeout = 30000; SET LOCAL idle_in_transaction_session_timeout = 30000;
SELECT pg_advisory_xact_lock(<key>);
WITH picked AS (SELECT id FROM ${schema}.${table} WHERE <predicate> LIMIT <limit>),
<failJobsBody(where = <predicate> AND id IN (SELECT id FROM picked),
              output = '{ "value": { "message": "job timed out" } }'::jsonb
                    or '{ "value": { "message": "job heartbeat timeout" } }'::jsonb)>
SELECT (SELECT count(*) FROM picked)::int AS "expiryPicked";
COMMIT;
```

State transition: active -> retry (retries left) or failed (+ DLQ copy), exactly like fail(). There is
no separate "expired" state. Expiry is a failure that consumes a retry.

Invariants: the predicate is repeated on the DELETE so a job a worker settled after `picked` was read
is left alone. Batches are unordered (nothing indexes the predicate; ORDER BY would sort all matches).
A re-inserted row no longer matches (state not active), so the next batch cannot re-pick it. The
advisory lock serialises sweeps of the same table across instances. Heartbeats do not extend
expire_seconds; detection latency is heartbeatSeconds + up to the monitor interval.

---

## 7. Maintenance (retention, deletion, cleanup)

### 7.1 Interval claims (who runs a pass)

Single-row claims on `version` (trySetTimestamp 1686-1707), used for cron (`cron_on`), BAM (`bam_on`),
flow resolver (`flow_on`), reindex (`reindex_on`):

```sql
UPDATE ${schema}.version SET <col> = ${schema}.job_now()
WHERE EXTRACT(EPOCH FROM (${schema}.job_now() - COALESCE(<col>, ${schema}.job_now() - interval '1 week'))) >= <seconds>
RETURNING <col> as claimed_on
```

Whoever's UPDATE returns a row owns the interval; `>=` (not `>`) so a fake clock firing exactly on the
period does not skip every other tick. trySetCronTime (1646-1672) wraps it with a `prior` CTE so the
caller also learns the replaced timestamp (a WITH sub-statement sees the pre-update snapshot,
RETURNING sees the post-update row).

Per-queue claims (trySetQueueTimestamp 1709-1729, trySetQueueMonitorTime 1511-1546):

```sql
WITH due AS (
  SELECT name FROM ${schema}.queue
  WHERE name = ANY($1::text[])
    AND EXTRACT(EPOCH FROM (${schema}.job_now() - COALESCE(<col>, ${schema}.job_now() - interval '1 week'))) >= <seconds>
  ORDER BY name FOR NO KEY UPDATE [SKIP LOCKED]
)
UPDATE ${schema}.queue SET <col> = ${schema}.job_now() FROM due WHERE queue.name = due.name
RETURNING queue.name, to_char(queue.<col> AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS "claimedOn"
```

`<col>` = `maintain_on` (trySetQueueDeletionTime) or `monitor_claim_on` (the monitor claim, which uses
`COALESCE(monitor_claim_on, monitor_on, ...)` and returns `name, refreshStats, pausedOn, queuedCount`
where `refreshStats = NOT EXISTS (SELECT 1 FROM version WHERE monitor_backoff_on > job_now())`).

Lock-ordering invariant (queueRowLock 1731-1741): every statement that writes several queue rows first
locks them `ORDER BY name FOR NO KEY UPDATE` - a plain multi-row UPDATE locks in plan order and two
writers could deadlock. `NO KEY UPDATE` (not `FOR UPDATE`) so it does not block the `KEY SHARE` lock a
job insert takes on its queue row through the FK. `SKIP LOCKED` only on stock Postgres
(queueClaimSkipLocked 1746-1748): a locked queue row is in another instance's pass.

`releaseQueueDeletionTime` (1624-1644) hands back claims a pass did not finish:
`UPDATE queue SET maintain_on = NULL FROM (SELECT name FROM queue WHERE name = ANY($1) AND
maintain_on = $2::timestamptz ORDER BY name FOR NO KEY UPDATE [SKIP LOCKED]) q WHERE queue.name = q.name`
(only if still the stamp this pass wrote).

### 7.2 Retention sweep: deletion (4293-4307) via deleteJobsBatch (4336-4394)

Predicate:

```sql
(
  (deletion_seconds > 0 AND completed_on + deletion_seconds * interval '1s' < ${schema}.job_now())
  OR
  (state < 'active' AND keep_until < ${schema}.job_now())
)
```

i.e. a finished job (completed, cancelled, failed - all have completed_on) is deleted deletion_seconds
after it finished (0 = keep forever); a queued job never started is deleted once keep_until passes.
Active jobs are never deleted by retention. There is no archive table in 12.x.

Batching (one queue per walk, cursor over the PK), wrapped in `locked(..., '<table>deletion')`:

```sql
WITH edge AS (
  SELECT id FROM ${schema}.${table}
  WHERE name = '<q>' [AND id > '<after>'::uuid]
  ORDER BY id OFFSET <batchSize - 1> LIMIT 1
),
removed AS (
  DELETE FROM ${schema}.${table}
  WHERE name = '<q>' [AND id > '<after>'::uuid]
    AND id <= COALESCE((SELECT id FROM edge), 'ffffffff-ffff-ffff-ffff-ffffffffffff'::uuid)
    AND <predicate>
  RETURNING state, completed_on
)
SELECT
  (SELECT id FROM edge) AS "walkCursor",
  (SELECT count(*) FROM removed)::int AS deleted,
  (SELECT count(*) FROM removed WHERE state IN ('completed','cancelled')
     AND completed_on <= (SELECT retained_on FROM ${schema}.queue WHERE name = '<q>'))::int AS "deletedRetained"
  [, ((SELECT count(*) FROM ${table} WHERE <range> AND state IN ('completed','cancelled') AND completed_on <= to_timestamp(<retainedBefore>/1000))
     - (SELECT count(*) FROM removed WHERE <same>))::int AS retained]
```

`batchSize` default `DELETION_BATCH_SIZE = 10000`. The caller loops while `walkCursor` is non-null.
Why: bounded by **keys covered**, not rows deleted. Nothing indexes the retention predicate, so
`LIMIT` on matching rows would rescan from the start of the queue (past dead tuples) every batch. The
(name, id) walk covers each row once, no transaction holds more than a batch of locks or pins the
xmin horizon longer than a batch. The edge comes from an index-only scan on the PK. Literal values are
used (not params) because it runs inside a multi-statement transaction.

The supervisor (boss.ts #maintainQueue 616-654): read `getTime` (`SELECT round(date_part('epoch',
job_now()) * 1000) as time`), set `retainedBefore = time - 10 s`, walk `deletion`; if the walk
finished, `setRetainedCount(name, retained, retainedBefore)` (4396-4419); if cut short,
`reduceRetainedCount(name, deletedRetained, deleted)`. Then walk `cleanupDependencies` for both sides.

### 7.3 cleanupDependencies (5391-5434)

Deletes job_dependency rows whose child (or parent) job no longer exists, walked per queue per side
like deletion, batch 10000, under `locked(..., '<table>cleanupDependencies')`:

```sql
WITH edge AS (SELECT <side>_id AS id FROM job_dependency WHERE <side>_name = '<q>' [AND <side>_id > after]
              ORDER BY <side>_id OFFSET <n-1> LIMIT 1),
removed AS (
  DELETE FROM job_dependency d
  WHERE <side>_name = '<q>' [cursor] AND <side>_id <= COALESCE((SELECT id FROM edge), MAX_UUID)
    AND NOT EXISTS (SELECT 1 FROM ${table} j WHERE j.name = '<q>' [AND j.id > after]
                    AND j.id <= <edge> AND j.id = d.<side>_id)
  RETURNING 1)
SELECT (SELECT id FROM edge) AS "walkCursor", (SELECT count(*) FROM removed)::int AS deleted
```

### 7.4 Bulk deletes (4309-4320) and queue truncation

`deleteQueuedJobs` (predicate `state < 'active'`), `deleteStoredJobs` (`state > 'active'`),
`deleteAllJobs` (`true`): the same `deleteJobsBatch` walk without the advisory lock, looped by manager,
followed by `reduceRetainedCount(name, retainedSum, deletedSum)`. `deleteAllJobs()` with no name, or on
a partitioned queue, uses `TRUNCATE ${schema}.<table>` then `zeroQueueStats` (1881-1913), which sets
all cached counts to 0 (locking queue rows in name order).

### 7.5 Supervise order (boss.ts #supervisePass 361-427)

Per physical table, queues in chunks of 100: monitor (claim -> cacheQueueStats -> insertQueueStats ->
trueUp if flagged -> warnings -> expire by timeout batches -> expire by heartbeat batches) then maintain
(claim -> per queue: retention walk, counts, dependency cleanup). Then once: setMonitorBackoff,
vacuum/xmin checks (getJobTableGarbage, getXminHorizon), delete old warnings, queue_stats retention,
instance pruning, reindex of bloated indexes. A Go v1 needs only: expiry, retention, dependency
cleanup, and (optionally) a simple stats cache.

---

## 8. Flows (job dependencies)

Data model: parents have `blocking = true`; children have `blocked = true` and
`pending_dependencies = number of distinct parents`; one `job_dependency` row per edge. Fetch ignores
blocked jobs (job_i11 is `WHERE ... AND NOT blocked`).

Completing a parent does nothing to its children. The **Navigator** (navigator.ts) runs every
`flowIntervalSeconds` when it wins `trySetFlowTime`; per physical table and chunk of 100 queue names it
runs resolveFlowJobs until a batch returns fewer than `FLOW_BATCH_SIZE = 1000` (bounded batches per pass).

resolveFlowJobs (3939-3982), `$1` = queue names text[]:

```sql
WITH locked_parents AS (
  SELECT j.name, j.id FROM ${schema}.${table} j
  WHERE j.blocking AND j.state = 'completed' AND j.name = ANY($1::text[])
  ORDER BY j.name, j.id
  FOR UPDATE OF j SKIP LOCKED
  LIMIT 1000
),
decremented AS (
  SELECT d.child_name, d.child_id, COUNT(*)::int AS n
  FROM ${schema}.job_dependency d
  JOIN locked_parents p ON d.parent_name = p.name AND d.parent_id = p.id
  GROUP BY d.child_name, d.child_id
),
locked_children AS (
  SELECT j.name, j.id, d.n FROM ${schema}.job j
  JOIN decremented d ON d.child_name = j.name AND d.child_id = j.id
  WHERE j.blocked
  ORDER BY j.name, j.id
  FOR UPDATE OF j
),
unblocked AS (
  UPDATE ${schema}.job j
  SET pending_dependencies = GREATEST(j.pending_dependencies - lc.n, 0),
      blocked = GREATEST(j.pending_dependencies - lc.n, 0) > 0,
      start_after = CASE WHEN GREATEST(j.pending_dependencies - lc.n, 0) = 0
                         THEN GREATEST(j.start_after, ${schema}.job_now()) ELSE j.start_after END
  FROM locked_children lc
  WHERE j.name = lc.name AND j.id = lc.id
  RETURNING 1
),
cleared AS (
  UPDATE ${schema}.${table} j SET blocking = false
  FROM locked_parents p WHERE j.name = p.name AND j.id = p.id
  RETURNING 1
)
SELECT COUNT(*)::int AS resolved FROM cleared
```

Invariants: each completed parent is decremented exactly once because clearing `blocking` in the same
statement removes it from job_i9 (the work list) and parents are row-locked SKIP LOCKED, so concurrent
resolvers take disjoint batches. Children are locked in (name, id) order to avoid deadlocks between
concurrent resolvers that share children. Children are reached through the parent `job` table (they
can be in any queue). A child's start_after moves up to the release time so wait-time stats count from
when it could first run. A parent that fails or is cancelled never releases its children (they stay
blocked until cancelled/failed/completed with includeQueued by hand); a DLQ redrive moves the
dependency rows to the redriven job (9.1). `GREATEST(..., 0)` guards against double counting.

Read APIs: getDependencies(child) / getDependents(parent) (5367-5389), keyset-paged:
`SELECT parent_name AS "parentName", parent_id AS "parentId" FROM job_dependency WHERE child_name = $1
AND child_id = $2 [AND (parent_name, parent_id) > ($3, $4::uuid)] ORDER BY parent_name, parent_id
LIMIT $3|$5` and the mirror image.

---

## 9. Dead-letter redrive (peripheral but self-contained)

### 9.1 redriveJobs (4138-4206)

Params: `$1` DLQ queue name, `$2` destination override (text, null = each job's source_name),
`$3` sourceName filter, `$4` data containment (jsonb text), `$5` createdBefore, `$6` ids uuid[],
`$7` limit. Candidate predicate (redriveWhere 4047-4071): `j.name = $1 AND j.state < 'active'`, not
a key_strict_fifo job whose key is held (active/retry/failed) in the DLQ, plus each filter when its
param is non-null.

```sql
WITH candidates AS (
  SELECT j.id, gen_random_uuid() AS new_id
  FROM ${table} j JOIN ${schema}.queue q ON q.name = COALESCE($2, j.source_name)
  WHERE <redriveWhere> ORDER BY j.created_on LIMIT $7 FOR UPDATE OF j SKIP LOCKED
),
ins AS (
  INSERT INTO ${schema}.job (id, name, data, priority, retry_limit, retry_backoff, retry_delay, retry_delay_max,
     expire_seconds, start_after, created_on, keep_until, deletion_seconds, policy, singleton_key, group_id,
     group_tier, heartbeat_seconds, dead_letter, source_root_id, trace_context, blocking)
  SELECT c.new_id, COALESCE($2, m.source_name), m.data, m.priority, q.retry_limit, q.retry_backoff,
     q.retry_delay, q.retry_delay_max, q.expire_seconds, job_now(), job_now(),
     job_now() + q.retention_seconds * interval '1s', q.deletion_seconds, q.policy,
     m.singleton_key, m.group_id, m.group_tier, q.heartbeat_seconds, q.dead_letter,
     COALESCE(m.source_root_id, m.source_id), m.trace_context,
     EXISTS (SELECT 1 FROM job_dependency d WHERE d.parent_name = m.source_name AND d.parent_id = m.source_id)
  FROM candidates c JOIN ${table} m ON m.name = $1 AND m.id = c.id
       JOIN ${schema}.queue q ON q.name = COALESCE($2, m.source_name)
  ORDER BY m.created_on
  ON CONFLICT DO NOTHING
  RETURNING id
),
settled AS (SELECT c.id, (i.id IS NOT NULL) AS inserted FROM candidates c LEFT JOIN ins i ON i.id = c.new_id),
removed AS (DELETE FROM ${table} WHERE name = $1 AND id IN (SELECT id FROM settled WHERE inserted)),
repointed AS (UPDATE job_dependency d SET parent_name = r.new_name, parent_id = r.new_id FROM (...) r
              WHERE d.parent_name = r.source_name AND d.parent_id = r.source_id),
conflicted AS (UPDATE ${table} j SET state = 'failed', completed_on = job_now(),
                 source_output = COALESCE(j.source_output, j.output),
                 output = jsonb_build_object('message', 'Not redriven: ...', 'reason', 'redrive_conflict',
                                            'destination', q.name, 'policy', q.policy, 'singletonKey', j.singleton_key)
               FROM settled s, queue q WHERE j.name = $1 AND j.id = s.id AND NOT s.inserted
                 AND q.name = COALESCE($2, j.source_name) AND <only the oldest per key for key_strict_fifo>)
SELECT count(*)::int AS moved FROM ins
```

New ids are assigned up front in the FOR UPDATE (hence materialised) `candidates` CTE because
data-modifying CTEs cannot see each other's writes; matching `ins.id` to `new_id` is the only way to
know within one statement which candidates were re-created. Redriven jobs get the destination queue's
current config, including `policy` and `dead_letter` (so a second terminal failure re-enters the DLQ).
Conflicts are failed in place (not deleted, not left queued, so a drain loop terminates).
`previewRedrive` (4274-4291) reads up to $7 routable + $7 unroutable candidates.

---

## 10. Queue DML, stats cache and monitoring queries

### 10.1 create / update / delete / pause

- `createQueue(schema, name, options)` (1290-1293): `locked(schema, "SELECT ${schema}.create_queue('<name>', '<json>'::jsonb)", 'create-queue')`.
  The PL/pgSQL `create_queue` (1104-1252) does `INSERT INTO queue (...) VALUES (name, options->>'policy',
  COALESCE((options->>'retryLimit')::int, 2), ... , job_now(), job_now()) ON CONFLICT DO NOTHING` (so
  createQueue is idempotent and does **not** update an existing queue), then for `partition: true`
  creates and attaches the per-queue table with its indexes. JSON keys: policy, retryLimit, retryDelay,
  retryBackoff, retryDelayMax, expireInSeconds, retentionSeconds, deleteAfterSeconds, warningQueueSize,
  deadLetter, partition, heartbeatSeconds, notify. Manager validates policy and that a deadLetter queue
  exists first.
- `updateQueue` (1750-1775): `$1` name, `$2` options jsonb. COALESCE for non-nullable fields;
  `CASE WHEN (o.data -> 'k') IS NOT NULL` for nullable `retryDelayMax`, `heartbeatSeconds`,
  `deadLetter` so an explicit JSON null clears them. Policy and partition are immutable (manager
  rejects). Changes affect only jobs inserted afterwards (jobs copy config at insert), except
  `notify`, `paused_on` and DLQ config read at fail time (the DLQ copy reads the DLQ queue row).
- `pauseQueue` (1777-1784): `UPDATE queue SET paused_on = COALESCE(paused_on, job_now()) WHERE name = $1 RETURNING name`.
  `resumeQueue` (1786-1792): `UPDATE queue SET paused_on = NULL WHERE name = $1 RETURNING notify`, then
  manager sends `notifyQueue` (`SELECT pg_notify(<channel>, '<name>')`) so workers fetch immediately.
- `deleteQueue` (1333-1367, + delete_queue function 1254-1288): manager first refuses if another queue
  or any job names it as dead_letter (getDeadLetterReferrer 1320-1331), deletes the queue's jobs in
  batches (shared table), then under advisory key 'delete-queue' runs a DO block that, for a
  partitioned queue, takes `LOCK TABLE job_common, <part>, job IN ACCESS EXCLUSIVE MODE NOWAIT`
  (never waits holding a lock, so no deadlock; manager retries on 55P03 with backoff), calls
  `delete_queue` (DROP the partition or DELETE its rows, then DELETE the queue row), and removes the
  table's unfinished BAM rows. Schedules and subscriptions cascade.
- `getQueues(names?, limit?, after?)` (1798-1854): `SELECT <all queue columns aliased camelCase>,
  paused_on IS NOT NULL as paused ... ORDER BY name [LIMIT]`, keyset by name.

### 10.2 Locking helpers (5211-5282)

- `transaction(sql)` = `BEGIN; SET LOCAL lock_timeout = 30000; SET LOCAL idle_in_transaction_session_timeout = 30000; <sql>; COMMIT;`
- `locked(schema, sql, key)` = transaction with `SELECT pg_advisory_xact_lock(<key>)` first.
- key = `('x' || encode(sha224((current_database() || '.pgboss.<schema><key>')::bytea), 'hex'))::bit(64)::bigint`
  (first 64 bits of a SHA-224, so different databases/schemas never share a key).
- `tryAdvisoryLock` (stats only) = a `lock AS MATERIALIZED (SELECT pg_try_advisory_xact_lock(<key>) AS got)`
  CTE plus ` AND (SELECT got FROM lock)` guards on every later step. The loser does no work: waiting
  would hold a snapshot (backend_xmin) for the whole wait and stack whole-table scans.

### 10.3 Queue stats cache (cacheQueueStats 5044-5143, getQueueStats 4873-5006, refreshQueueStats 5171-5209)

The monitor writes per-queue gauges into the queue row so reads are cheap:

```sql
-- the core of getQueueStats ($1 = queue names)
SELECT j.name,
  count(*) FILTER (WHERE state < 'active' AND NOT blocked AND start_after > job_now()) AS "deferredCount",
  count(*) FILTER (WHERE state < 'active' AND blocked)                                AS "blockedCount",
  count(*) FILTER (WHERE state < 'active' AND NOT blocked AND start_after <= job_now()) AS "readyCount",
  count(*) FILTER (WHERE state < 'active')                                            AS "queuedCount",
  count(*) FILTER (WHERE state = 'active')                                            AS "activeCount",
  count(*) FILTER (WHERE state = 'failed')                                            AS "failedCount",
  count(*) AS "liveCount"
FROM ${table} j
WHERE j.name = ANY($1::text[]) AND state IN ('created','retry','active','failed')   -- verbatim job_i14 predicate
GROUP BY 1
-- plus: singletonsActive = array_agg(singleton_key) of active singleton/stately jobs;
--       retainedSince / retainedRecent = completed+cancelled counts since queue.retained_on (job_i16)
```

cacheQueueStats wraps it as `WITH lock (try-lock), [released], stats AS (...) UPDATE queue SET
<counts>, retained_count/retained_on/total_count (retainedAssignments 5008-5032), [throughput deltas],
singletons_active, monitor_on = job_now(), ready_history = <prepend readyCount, keep 60> FROM (SELECT
name FROM queue WHERE name = ANY(...) AND (SELECT count(*) FROM stats) >= 0 ORDER BY name FOR NO KEY
UPDATE) q LEFT JOIN stats ... RETURNING name, queuedCount, warningQueueSize, [trueUp], pinSeconds`.
The `count(*) FROM stats >= 0` forces the aggregate to finish before any queue row is locked. If the
try-lock was lost, the `released` CTE clears `monitor_claim_on` so the queues are due again next pass.
With `persistQueueStats`, throughput counters (created/completed/failed deltas over a window
`[delta_on, job_now() - 10 s)`), log-scaled latency histograms (48 slots, sqrt(2) bins from 10 ms) and a
true-up recount for late commits are computed too, and a snapshot row is inserted into `queue_stats`.
`refreshQueueStats` is the same for one queue on demand (getQueueStats({force}) / first read).
`setMonitorBackoff` (1548-1618) pushes `version.monitor_backoff_on` out when the aggregate pinned the
xmin horizon longer than 10% of autovacuum_naptime. **All of this is an observability subsystem, not
part of job correctness.** `total_count`/`retained_count` bookkeeping exists only because counting
completed jobs every pass is expensive.

### 10.4 reduceRetainedCount / setRetainedCount (4396-4432)

`reduceRetainedCount($1 name, $2 retained, $3 deleted)`: `retained_count = GREATEST(retained_count -
$2, 0)` (stays NULL if NULL), `total_count = GREATEST(total_count - $3, 0)`. `setRetainedCount($1, $2
count, $3 epoch ms)`: sets retained_count, retained_on, and total_count = cached live + $2 + completed
since $3.

### 10.5 Read APIs

- `getJobById` (5340-5347): `SELECT <JOB_COLUMNS_ALL> FROM ${table} WHERE name = $1 AND id = $2`.
- `findJobs` (5289-5338): `SELECT <JOB_COLUMNS_ALL> FROM ${table} WHERE name = $1 [AND id = $n] [AND
  singleton_key = $n] [AND data @> $n::text::jsonb] [AND state < 'active'] [AND created_on >= $c AND
  (created_on, id) > ($c, $id)] ORDER BY created_on, id LIMIT $last`. Keyset paging; the anchor's
  created_on is read first with `findJobsAnchor` (5436-5440) as UTC ISO text with microseconds (a JS
  Date would drop them). The redundant `created_on >= $c` lets the index scan start there.
- `getBlockedKeys` (5442-5454): `SELECT DISTINCT singleton_key FROM ${table} WHERE name = $1 AND state
  = 'failed' AND policy = 'key_strict_fifo' [AND singleton_key > $2] ORDER BY 1 LIMIT $n`.
- `getActiveGroupCounts` - see 4.3.

---

## 11. Policy semantics

All policies except `standard` are enforced by a **partial unique index on the job's own `policy`
column** (copied from the queue at insert), keyed on `(name, COALESCE(singleton_key, ''))` so a job
without a key shares the empty key. Enforcement at insert is always the same mechanism:
`INSERT ... ON CONFLICT DO NOTHING` skips the row and send() returns null. Enforcement at state
transitions is the same index raising 23505 (fetch swallows it as an empty result; fail degrades the
retry to failed; resume/retry/restore surface the error).

**standard** - no uniqueness at all. singletonKey is just a stored label (usable by update/upsert/
findJobs). Only throttling (job_i4) can refuse an insert.

**short** - at most one job per (queue, key) in state `created` (job_i1: `state = 'created' AND
policy = 'short'`). A send while one is waiting returns null; once the waiting job is fetched (active)
a new one can be queued; unlimited active jobs per key. A job that fails into `retry` leaves `created`,
so another send can go in beside it. Fetch has no special logic. Typical use: "coalesce requests while
one is pending".

**singleton** - at most one job per key in state `active` (job_i2: `state = 'active' AND policy =
'singleton'`). Unlimited queued. Insert is never refused by the policy. Fetch skips keys with an active
job (live NOT EXISTS probe) and, for batch fetches, takes one job per key (row_number ranking); a
residual concurrent-claim race surfaces as 23505 and an empty fetch.

**stately** - at most one job per key **in each** of `created`, `retry`, `active` (job_i3 on
`(name, state, COALESCE(key,''))` WHERE `state <= 'active'`), so a key can have up to three live jobs.
Insert refused if the key already has a `created` job. Fetch: same active probe + per-key ranking as
singleton (a created->active or retry->active transition would collide with an existing active). Fail:
the retry re-insert collides if the key already has a `retry` job, and the CTE falls back to `failed`
(+ DLQ), bypassing remaining retries. restore()/give-back can hit 23505 on the created slot.

**exclusive** - at most one job per key across `created`, `retry` and `active` combined (job_i6,
`state <= 'active'`, index without state column). Insert refused while any live job holds the key.
No fetch-time logic needed (only one candidate per key can exist). After completion/cancel/failure the
key is free.

**key_strict_fifo** - per-key serial FIFO. singleton_key is mandatory (manager check + CHECK
constraint). Insert is never refused by the policy (job_i8 does not cover `created`). Uniqueness:
at most one job per key in `active`, `retry` or `failed` combined (job_i8, `(name, singleton_key)`
WHERE `state IN ('active','retry','failed')`). Fetch: only the head of each key (DISTINCT ON over
`singleton_key, state DESC, created_on, id` among queued, unblocked, due jobs - a retry job is always
the head) and only if no other job of the key is active/retry/failed. So a permanently failed job
blocks its key until it is deleted or retried (getBlockedKeys lists them); other keys proceed.
Deferred/blocked jobs do not hold the head, so a later due job may overtake them; once a job has
started, no sibling runs until it reaches completed/cancelled (or is deleted). Redrive skips
held keys and fails at most the oldest conflicting job per key.

**Throttle / debounce slots (any policy)** - job_i4 UNIQUE `(name, singleton_on, COALESCE(key,''))`
WHERE `state <> 'cancelled' AND singleton_on IS NOT NULL`. `singleton_on` = floor of
(now + offset) to a `singletonSeconds` grid aligned at the Unix epoch. One job per (key, slot) ever,
including completed and failed jobs (only cancellation frees the slot). Debounce = on refusal, retry
once in the next slot with start_after at the next slot boundary.

**upsert-by-key** - job_i13 UNIQUE `(name, singleton_key)` WHERE `state = 'created' AND
upsert_by_key`, on every policy: at most one waiting upserted job per key, which serialises concurrent
upserts (the loser's insert conflicts and it edits the winner's job). resume/restore clear
upsert_by_key so a recycled job never collides with a newer upserted one.

**Queue pause** (not a policy): `queue.paused_on` non-null makes the fetch return nothing (one-time
filter); inserts continue.

**Group concurrency** (not a policy, a fetch option): limit of active jobs per `group_id` (optionally
per `group_tier`), enforced optimistically in the fetch query and corrected after commit by giving back
excess claims (4.3). No index enforces it; job_i7 only makes the counts cheap.

---

## 12. Other runtime statements (brief)

- Pub/sub (2036-2085): `subscribe` = `INSERT INTO subscription (event, name, created_on, updated_on)
  VALUES ($1, $2, job_now(), job_now()) ON CONFLICT (event, name) DO UPDATE SET updated_on = job_now()`;
  `unsubscribe` = `DELETE FROM subscription WHERE event = $1 and name = $2`; `getQueuesForEvent` =
  `SELECT name FROM subscription WHERE event = $1`. `publish(event, data, opts)` is client-side: read
  the queues, then `send()` to each (Promise.allSettled; per-queue failures aggregated; a deleted
  subscriber queue is ignored). Not transactional across subscribers. getSubscriptions[ByEvent] are
  keyset-paged listings.
- Schedules (1915-2034): `schedule` upsert (`sent_on` reset to job_now() only when cron/timezone/
  precision changed), `unschedule`, `getSchedules*`, `setScheduleLastJobIds`, `setScheduleKinds`. The
  cron evaluation is in timekeeper.ts; sending is sendScheduledJobs (3.5).
- Warnings (2087-2134): insert/list/count/delete-older-than.
- Instance registry (572-811): register/heartbeat upserts, crash-restart counting, pruning. Pure
  observability.
- `getTime` (2087-2089): `SELECT round(date_part('epoch', job_now()) * 1000) as time` - clock skew
  measurement and retention watermark.
- BAM claim/complete (5456-5816), index manifest, reindex and xmin-horizon diagnostics (5818-6402):
  migration / operations tooling, not covered here.
- `drain()` is purely in-process worker bookkeeping (manager DrainRun); it has no SQL of its own.

---

## 13. Non-Postgres branch points (plain PG path documented above)

- `noSkipLocked` (CockroachDB): fetch drops `FOR UPDATE OF j SKIP LOCKED` and adds
  `AND j.state < 'active'` to the UPDATE WHERE (fetchNextJob 2753, 2902); selectBlockingParents omits
  SKIP LOCKED; queue claims never skip locked (queueClaimSkipLocked).
- `noMultiMutationCte` (CockroachDB): complete -> completeJobsDistributed / completeJobsWithOutputsDistributed
  (single UPDATE ... RETURNING id); fail and expiry -> selectJobsToFailById / selectJobsToFailByTimeout /
  selectJobsToFailByHeartbeat + deleteJobsToFail / deleteJobsByIds + per-row insertRetryJob /
  insertDeadLetterJob with the backoff computed in JS (manager.reinsertFailedJobs 2931-3031, same
  formula); flow resolver -> selectBlockingParents + decrementDependents + clearBlocking; redrive ->
  selectRedriveCandidates + insertRedrivenJobs + repointRedrivenDependencies + deleteJobsByIds +
  failRedriveConflicts. Timestamps re-bound as text (REBOUND_TIMESTAMPS_AS_TEXT) because the app's
  type parsers may not return Dates.
- `noAdvisoryLocks` (CockroachDB, some poolers): `locked()` omits the advisory lock; tryAdvisoryLock
  becomes a no-op.
- `noTablePartitioning` (CockroachDB, Citus, Yugabyte): single `job` table, simplified create_queue /
  delete_queue, non-deferrable FKs.
- `backend === 'cockroachdb'`: walkBatchBound uses `id IN (<keys> ORDER BY id LIMIT n)` instead of the
  edge range.
- `noCoveringIndexes`, `inlineTableIndexes`, `noDeferrableConstraints`: DDL shape only.
- PGlite: single connection; the reason fetch uses `start_after <= now` (coarse clock) and why skip
  locked is pointless there.

---

## 14. Core vs peripheral for a Go v1

Must have (the job queue itself):

1. Tables `queue`, `job`, `job_dependency` (if flows), the `job_state` enum in this exact order, and
   the policy/throttle/fetch indexes job_i1-i4, i6, i8, i10, i11, i13 (if upsert), plus the PK
   (name, id). The correctness of every policy lives in these indexes.
2. insertJobs (send / insert / sendThrottled / sendDebounced with the client-side second attempt),
   including queue-config inheritance, start_after resolution, keep_until, singleton_on math, key-sorted
   insert order, ON CONFLICT DO NOTHING -> nil id semantics.
3. fetchNextJob: base, singleton/stately probe + ranking, key_strict_fifo heads, pause gate, priority
   bounds; retry_count increment rule; 23505-as-empty.
4. completeJobs (+ includeQueued), failJobsBody (delete + re-insert, retry/backoff formula with
   LEAST-ignores-NULL cap, conflict fallback to failed, DLQ copy), cancelJobs, resumeJobs, retryJobs,
   deleteJobsById, touchJobs, getJobById.
5. Attempt fencing on complete/fail/cancel/delete/touch - cheap to include from day one, painful to
   retrofit into an API (it changes what handlers pass back).
6. Expiry sweeps (timeout + heartbeat) under an advisory lock, batched; retention sweep (can start as
   a simple batched DELETE with the same predicate); the version-row interval claim so only one
   instance sweeps per interval.
7. Queue create (idempotent INSERT ... ON CONFLICT DO NOTHING), update (COALESCE / explicit-null
   rules), delete, pause/resume, getQueues; LISTEN/NOTIFY on insert (optional but cheap).
8. Pub/sub (three trivial statements + client-side fan-out).

Second wave (useful, self-contained, more code):

- Global group concurrency (fetch CTEs + post-commit give-back via restoreJobs) and local group
  concurrency (ignoreGroups). Moderately subtle; ship after the basic worker loop is solid.
- Flows (insertFlowJobs atomic guard, insertDependencies, background resolveFlowJobs,
  cleanupDependencies, getDependencies/getDependents).
- update/upsert (updateJob, job_i13, job_i17) and findJobs/getBlockedKeys.
- perJobResults with-outputs variants.
- Dead-letter redrive / previewRedrive.
- Cron scheduling (sendScheduledJobs minus the send-it bridge, schedule/unschedule).

Can wait or be dropped:

- The whole stats subsystem beyond simple gauges: throughput deltas, latency histograms, true-up,
  retained_count/total_count bookkeeping, ready_history, queue_stats history and its partitions,
  monitor backoff on autovacuum naptime. A v1 can compute counts on demand with the getQueueStats core
  aggregate.
- Instance registry, crash-restart counting, warnings table, xmin/vacuum diagnostics, reindex, BAM.
- Per-queue table partitioning (one `job` table is fine for v1; keep `${table}` as a parameter so it
  can be added later).
- Backend branches (CockroachDB etc.) and the 12.40 cron compatibility bridge.
- The test clock (job_now() function indirection) - though keeping all timestamps on one SQL function
  is cheap and makes deterministic tests possible.

Reasoning: the "must have" set is what defines observable job semantics (what send returns, which job
a fetch hands out, what fail does), and every item in it depends on the same indexes, so they should be
built together. The deferred items are either observability (stats, instances, warnings), operational
tuning measured at scale (walk batching, backoff, reindex), or features with an isolated SQL footprint
that can be added without touching the core statements (flows only need `NOT blocked` in the fetch and
the `blocked`/`blocking` columns present from day one - put those columns in the v1 schema even if the
resolver comes later).
