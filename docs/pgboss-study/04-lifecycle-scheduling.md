# 04 - Instance lifecycle, supervision/maintenance, scheduling (pg-boss 12.41.0)

Scope: `src/index.ts`, `src/boss.ts`, `src/claimTimer.ts`, `src/timekeeper.ts`, `src/clock.ts`,
`src/timezone.ts`, `src/rrule.ts` (structure only), `src/navigator.ts`, `src/registrar.ts`,
`src/nurse.ts`, `src/drifter.ts`, `src/bam.ts` (first ~260 lines), `src/attorney.ts` (config
defaults), the SQL builders in `src/plans.ts` that these components call, and the docs listed in the
brief. Line numbers are for the 12.41.0 clone.

Convention used throughout pg-boss SQL: **every timestamp is `${schema}.job_now()`**, never `now()`.
In production `job_now()` is `LANGUAGE sql STABLE` with body `SELECT pg_catalog.now();`
(`plans.ts:302`, `plans.ts:359-370`), i.e. transaction start time. A TestClock replaces the body.
A Go port should keep calling `job_now()` so mixed Node/Go fleets and test clocks agree.

---

## 0. One-paragraph mental model

A `PgBoss` object owns a pool and a set of components. On `start()` it installs or migrates the
schema, then arms a handful of **per-instance timers**. Every timer that does cluster-wide work
first tries to **claim** a timestamp row with a conditional `UPDATE ... WHERE job_now() - stamp >=
interval`; the instance whose UPDATE matches the row runs the pass, everyone else does nothing (or
waits until that row comes due). Claims are on the single `version` row (cron, flow, bam, reindex)
or per queue row in `queue` (monitor, maintain). Within a pass, per-table work that could overlap
is additionally serialized with **transaction-scoped advisory locks**. Cron schedules are
evaluated in process by the instance that holds the cron claim; exactly-once firing comes from a
**compare-and-set on `schedule.sent_on`** (a per-schedule cursor) done in the same SQL statement
that inserts the jobs.

---

## 1. Startup and shutdown

### 1.1 Constructor (`index.ts:97-163`)

1. `Attorney.getConfig(value)` resolves defaults and validates (`attorney.ts:506-534`). Config
   errors are `AssertionError`s (never retried by `start({attempts})`).
2. `instanceId = randomUUID()`. If `registerInstance` (default true) and no custom `db` and no
   `application_name`, sets `application_name = 'pgboss:' + id[0:8]` (`index.ts:107-111`) so
   `pg_stat_activity` joins to the instance row.
3. Builds the pool (`DbDefault`) lazily-opened, or uses `config.db`.
4. Wires components, all sharing `db` and `config`: `Contractor` (schema install/migrate),
   `Manager` (jobs, workers, queue cache), `Boss` (supervision), `Timekeeper` (cron),
   `Bam` (background async migrations), `Navigator` (flow resolver), `Notifier` (LISTEN/NOTIFY),
   `Registrar` (instance registry). Back-references: `manager.timekeeper/navigator/notifier`.
5. Every component's `error`/`warning`/... events are re-emitted on the PgBoss object
   (`#promoteEvents`, `index.ts:165-169`). Public events: `error, warning, wip, stopped, bam,
   flow, listening` (`index.ts:30-38`).

### 1.2 `start({ attempts = 1 })` (`index.ts:171-300`)

Concurrency guards: waits for an in-flight `stop()`; a concurrent second `start()` gets the **same
promise**; already started returns `this`. `#stopped=false` is set *before* subsystems start so a
partially-failed start can still be cleaned up by `stop()`.

Retry loop (`#startAttempts`, `index.ts:211-247`): on failure (except `AssertionError`), wait
`min(2^(attempt-1), 30)` seconds (1,2,4,...,30), emit one `warning` `{type:'start_retry'}` on the
first failure only, try again. `stop()` cancels the wait and `start()` rejects with the last error.

`#doStart(attempt)` order (`index.ts:249-300`):

| # | Step | Notes |
|---|------|-------|
| 1 | Test clock only: `db.setSessionStatements(["SET pgboss.test_clock = 'on'"])` | before any connection opens |
| 2 | `db.open()` if pg-boss owns the pool | |
| 3 | `SELECT version()`; warn if YugabyteDB without matching backend | best effort |
| 4 | `migrate ? contractor.start() : contractor.check()` | `start`: install if missing (under advisory xact lock; "already exists" race swallowed, `contractor.ts:318-325`) or migrate if older. `check`: throws `pg-boss is not installed` / `pg-boss database requires migrations` (`contractor.ts:302-316`) |
| 5 | warn `schema_newer` if DB schema version > release's | once per start() |
| 6 | Test clock only: `clock.attach(...)` | |
| 7 | `manager.start()` | arms queue-cache interval + wip interval, loads queue cache (`manager.ts:1222-1243`) |
| 8 | `notifier.start()` if `useListenNotify` | |
| 9 | `boss.start()` **always**; arms supervise timer only if `supervise` | |
| 10 | `navigator.start()` **always**; arms flow poll only if `supervise` | |
| 11 | `timekeeper.start()` only if `schedule` | measures clock skew, creates `__pgboss__send-it` queue, runs a cron pass immediately (`setImmediate`), arms cron + skew timers |
| 12 | `bam.start()` only if `migrate` | arms poll, runs one immediately |
| 13 | `registrar.start(attempt)` (no-op if `registerInstance:false`) | register row, arm heartbeat |
| 14 | `#started = true` | |

### 1.3 `stop({ close = true, graceful = true, timeout = 30000 })` (`index.ts:339-460`)

- Cancels a `start()` retry wait, waits for an in-flight start, coalesces concurrent stops.
- `stop({close:false})` leaves the pool open so `send()`/`fetch()` keep working; a later `stop()`
  only closes the pool.
- `timeout = max(timeout, 1000)` ms.

`#doStop` order:

1. BAM deadline promise = `graceful ? timer(timeout) : already-resolved` (real time, not test clock).
2. `notifier.stop()`
3. `manager.stop()` - clears queue-cache and wip intervals; `offWork(name, {wait:false})` for every
   non-internal queue (workers stop fetching, handler completions tracked as "pending cleanups").
4. `timekeeper.stop()` - clears skew/cron/second-tick timers, **waits unbounded** (10 ms polling) for
   an in-flight cron pass / skew check / per-second tick.
5. `boss.stop()` - stops supervise timer, waits unbounded for an in-flight supervise pass. The pass
   checks `#stopping` between every step/batch, so it ends at the next boundary.
6. `navigator.stop()` - same pattern.
7. `bam.stop(deadline)` - waits for the running migration command until deadline, then
   abandons/cancels it (see bam.ts:23-40 `Ending`).
8. If graceful: `race(manager.settleCleanups(), timer(timeout))` - lets active handlers finish.
9. `shutdown()`: `manager.failWip()` (fails every still-active job with
   `'pg-boss shut down while active'` and aborts the handler, `manager.ts:1361-1392`),
   `settleCleanups()` again, `registrar.stop()` (sets `stopped_on`), test clock detach,
   `close ? closeDb()`, `#stopped = true`, emit `stopped`.

Consequence documented in ops.md: a stop that waits on both a BAM command and handlers can take up
to 2x `timeout`. Steps 4-6 have **no timeout at all** in Node; they rely on passes checking the
stop flag between short statements.

### 1.4 Every background timer an instance runs

Timer kinds: **ClaimTimer** (see 3.2; re-armed from the moment its claim is stamped, never
overlapping itself), **chained setTimeout** (next armed when the previous finishes), plain
**setInterval**.

| Timer | Owner | Kind | Interval option (default) | Gate flag | Cluster coordination | What it does |
|---|---|---|---|---|---|---|
| supervise | Boss | ClaimTimer | `superviseIntervalSeconds` (60 s) | `supervise` | per-queue claims inside the pass | monitor + maintain + housekeeping pass (section 3). First run one interval after start (no immediate run). |
| flow poll | Navigator | ClaimTimer + immediate first run | `flowIntervalSeconds` (5 s, min 1) | `supervise` | `version.flow_on` claim | unblock flow() dependents of completed parents |
| cron | Timekeeper | ClaimTimer + immediate first run | `cronMonitorIntervalSeconds` (30 s, 1..45) | `schedule` | `version.cron_on` claim | evaluate schedules, insert due jobs |
| per-second tick | Timekeeper | chained setTimeout on a 1 s grid | fixed 1 s | `schedule`, only while this instance holds the cron lease and has `precision:'second'` schedules | lease = won cron claim | send per-second cron occurrences |
| clock skew | Timekeeper | chained setTimeout | `clockMonitorIntervalSeconds` (600 s, 1..600) | `schedule` | none (local) | `SELECT job_now()` -> skew; warn `clock_skew` if >= 60 s |
| bam poll | Bam | ClaimTimer + immediate first run | `bamIntervalSeconds` (60 s, min 10) | `migrate` | `version.bam_on` claim + advisory lock `bamClaim` | run queued async migration commands |
| queue cache | Manager | setInterval | `queueCacheIntervalSeconds` (60 s) | always | none | reload `queue` rows into memory (policy, table, notify, cached counts) |
| wip | Manager | setInterval | fixed 2 s | always | none | emit `wip` event if any worker has active jobs (rate-limited to 1/2 s) |
| instance heartbeat | Registrar | setInterval | `instanceHeartbeatSeconds` (30 s, 1..3600) | `registerInstance` | none | upsert own `instance` row with pool counts, workers, metrics |
| crash recount | Registrar | one-shot setTimeout | derived | `registerInstance` | none | recount crash restarts once a sibling row goes quiet |
| LISTEN heartbeat / reconnect | Notifier / Db | setTimeout | `notifyHeartbeatIntervalMs` 10000, `notifyHeartbeatTimeoutMs` 5000 | `useListenNotify` | none | keep the dedicated LISTEN connection alive (other reader's area) |
| worker polls | Manager/Worker | per worker | `pollingIntervalSeconds` (2 s) | `work()` | SKIP LOCKED fetch | other reader's area |

Flags summary: `supervise:false` disables supervise + flow timers but `boss.supervise()` and
`resolveFlow()` remain callable manually; `schedule:false` disables cron, second tick and skew
timers (schedule()/unschedule() still work, they only write rows); `migrate:false` means
`contractor.check()` instead of install/migrate and no BAM.

---

## 2. Constructor options (lifecycle/maintenance/scheduling subset, plus DB basics)

Defaults are from `attorney.ts:506-969` and docs/api/constructor.md.

| Option | Type | Default | Unit / range | Meaning |
|---|---|---|---|---|
| `connectionString` / `host` `port` `database` `user` `password` `ssl` | | host 127.0.0.1, port 5432 | | pool connection |
| `max` | int | 10 | connections | pool size |
| `connectionTimeoutMillis` | int | 10000 | ms | pool acquire timeout |
| `application_name` | string | `pgboss:<id8>` (or `pgboss` when not registering) | | |
| `options` | string | - | | server command-line options per connection |
| `db` | adapter | - | | bring-your-own `executeSql(text, values)`; must return every statement's result for multi-statement text |
| `schema` | string | `pgboss` | <= 50 bytes | |
| `createSchema` | bool | true | | issue CREATE SCHEMA on install |
| `allowSchemaCaseVariant` | bool | false | | bypass case-variant install guard |
| `backend` | enum | `postgres` | postgres, cockroachdb, citus, pglite, (yugabytedb deprecated) | expands to internal `no*` compatibility flags (`attorney.ts:16-103`) |
| `useListenNotify` | bool | false | | LISTEN/NOTIFY wakeups |
| `supervise` | bool | true | | arm supervise + flow timers |
| `schedule` | bool | true | | run Timekeeper |
| `migrate` | bool | true | | install/migrate on start, run BAM |
| `superviseIntervalSeconds` | int | 60 | s, 1..86400 | supervise timer period |
| `monitorIntervalSeconds` | int | 60 | s, 1..86400 | per-queue monitor claim interval (stats, expiry) |
| `maintenanceIntervalSeconds` | int | 86400 (1 day) | s, 1..86400 | per-queue maintain claim interval (retention deletes) |
| `queueCacheIntervalSeconds` | int | 60 | s, 1..86400 | in-memory queue cache refresh |
| `reindex` | bool or `{minPages=128, maxEntriesPerPage=5, minSizeRatio=4, maxIndexBytes=2^31}` | true | | rebuild bloated job indexes (`force` only via supervise()) |
| `reindexIntervalSeconds` | int | 86400 | s, 1..86400 | `version.reindex_on` claim interval |
| `monitorVacuum` | bool | true | | xmin_horizon / autovacuum_disabled checks + monitor backoff |
| `flowIntervalSeconds` | number | 5 | s, >= 1 | flow resolver claim interval |
| `bamIntervalSeconds` | int | 60 | s, >= 10 | BAM claim interval |
| `cronMonitorIntervalSeconds` | int | 30 | s, 1..45 | cron claim interval. Must stay < 60 (the due window) |
| `clockMonitorIntervalSeconds` | int | 600 | s, 1..600 | skew check period |
| `cronWorkerIntervalSeconds` | int | - | 1..45 | deprecated no-op (validated, DeprecationWarning) |
| `warningSlowQuerySeconds` | int | 30 | s, >= 1 | supervision statements slower than this emit `slow_query` |
| `warningQueueSize` | int | 10000 | jobs, >= 1 | default `queue_backlog` threshold (per-queue override `warningQueueSize` on createQueue) |
| `persistWarnings` | bool | false | | also INSERT warnings into `warning` table |
| `warningRetentionDays` | int | 365 | days, 1..365 | warning table retention |
| `persistQueueStats` | bool | false | | write `queue_stats` snapshots per monitor pass |
| `queueStatRetentionDays` | int | 7 | days, 1..365 | queue_stats retention |
| `registerInstance` | bool | true | | instance registry row + heartbeat |
| `instanceName` | string | - | non-empty | registry label |
| `instanceHeartbeatSeconds` | int | 30 | s, 1..3600 | heartbeat period; "quiet" after 3 missed beats |
| `notifyHeartbeatIntervalMs` / `notifyHeartbeatTimeoutMs` / `notifyKeepAliveInitialDelayMs` | int | 10000 / 5000 / 10000 | ms | LISTEN connection health |
| `openTelemetry` | object | enabled | | spans/metrics, no-op without SDK |
| `clock` | Clock | system clock | | `now, setTimeout, clearTimeout, setInterval, clearInterval`; TestClock also overrides `job_now()` |
| `pollingIntervalSeconds` etc. | | 2 s | | worker options (other reader) |

Note `superviseIntervalSeconds` and `monitorIntervalSeconds` interact: a queue is monitored at most
every `max(monitor, supervise)` seconds since the claim is only attempted inside a supervise pass
(`boss.ts:455-456`). Likewise maintenance granularity is bounded below by the supervise period.

---

## 3. Supervision / maintenance in detail (`boss.ts`)

### 3.1 The pass (`#onSupervise` -> `#supervisePass`, `boss.ts:271-427`)

`#onSupervise` skips if stopped or a pass is in flight (`#maintaining`). The public
`supervise(name?, {reindex?})` instead **waits** for the in-flight pass, then runs one
(`boss.ts:343-357`). Only the timer's own pass re-anchors the timer.

Order of one pass:

1. `manager.getQueues(name?)` - all queues (incl. internal `__pgboss__send-it`).
2. If `persistQueueStats` and partitioning: `ensureQueueStatsPartitions` (DO block creating today's
   and tomorrow's `queue_stats_YYYYMMDD` partitions; takes `ACCESS EXCLUSIVE` on parent only when
   it must create one; `plans.ts:2196-2224`).
3. Group queues by `table` (`job_common` or a partitioned queue's own table). For each table, in
   chunks of 100 queue names: `#monitor(table, chunk)` then `#maintain(table, chunk)`.
4. `onClaimsSettled()` -> `superviseTimer.anchor()` (next pass measured from here).
5. `#applyMonitorBackoff()` - vacuum-safety backoff of the stats aggregate (3.6).
6. `#checkVacuum()` - xmin_horizon / autovacuum_disabled diagnosis (3.6).
7. `#maintainWarnings()` - `DELETE FROM warning WHERE created_on < job_now() - interval 'N days'`
   (only if `persistWarnings`).
8. `#maintainQueueStats()` - drop `queue_stats` partitions older than N days (or batched deletes
   without partitioning). Only if `persistQueueStats`.
9. `#maintainInstances()` - `deleteOldInstances` (heartbeat older than 7 days) and
   `trimDeadInstances` (keep newest 1000 dead rows). Errors emitted, not thrown.
10. `#reindex(tables)` - last, because it runs DDL that can take seconds.

Steps 5-9 run on **every** pass of **every** supervising instance, with no claim: they are
idempotent deletes or per-instance in-memory diagnoses. Only reindex is cluster-claimed.

Every statement in the pass goes through `#executeQuery`, which times it with the real clock and
emits/persists a `slow_query` warning if it took longer than `warningSlowQuerySeconds`
(`boss.ts:245-269`). DDL (REINDEX) bypasses that timer.

### 3.2 ClaimTimer: the timer behind every interval claim (`claimTimer.ts:34-130`)

Problem it solves: with `setInterval`, a tick whose UPDATE lands slightly faster than the previous
one finds the row 44.99 s old against a 45 s interval, loses its own claim, and the deployment
skips a whole interval. So:

- `start()` arms the first attempt `seconds` from now.
- The pass calls `anchor(ms = interval)` **right after its claim statement returns** (won or lost);
  this re-arms the next attempt `ms` from now. So consecutive stamps are always >= interval apart
  (interval + one round trip), never short.
- If the pass returns without anchoring (stopped, skipped, threw) the timer re-arms itself from the
  end of the callback (`finally`), so the chain never dies.
- Wakeups that fire early by the monotonic/wall-clock mismatch re-wait the remainder.
- The callback is never run concurrently with itself (next arm happens after it returns or
  anchors).

Go: implement as a goroutine loop with `time.NewTimer`, a `anchor chan time.Duration`, and
`ctx.Done()`.

### 3.3 Cluster coordination primitives (the exact SQL)

**(a) Single-row interval claim on `version`** (`plans.ts:1700-1707`). Used for `cron_on`,
`flow_on`, `bam_on`, `reindex_on`:

```sql
UPDATE ${schema}.version
SET ${column} = ${schema}.job_now()
WHERE EXTRACT( EPOCH FROM (${schema}.job_now() - COALESCE(${column}, ${schema}.job_now() - interval '1 week') ) ) >= ${seconds}
RETURNING ${column} as claimed_on
```

One row in the table (`version int primary key`, plus `cron_on, bam_on, flow_on, reindex_on,
monitor_backoff_on timestamptz`, `plans.ts:380-391`). Row lock + READ COMMITTED re-check means
exactly one concurrent UPDATE matches; others get 0 rows. `>=` (not `>`) so a fake clock that ticks
exactly one period still wins. Null column = claimable immediately.

**(b) Per-queue interval claim on `queue`** (`plans.ts:1711-1729`), used for `maintain_on`
(`trySetQueueDeletionTime`); the monitor variant (`plans.ts:1525-1546`) is the same shape on
`monitor_claim_on` with fallback to `monitor_on` and extra RETURNING columns:

```sql
WITH due AS (
  SELECT name
  FROM ${schema}.queue
  WHERE name = ANY($1::text[])
    AND EXTRACT( EPOCH FROM (${schema}.job_now() - COALESCE(${column}, ${schema}.job_now() - interval '1 week') ) ) >= ${seconds}
  ORDER BY name FOR NO KEY UPDATE SKIP LOCKED      -- SKIP LOCKED only on backend 'postgres'
)
UPDATE ${schema}.queue
SET ${column} = ${schema}.job_now()
FROM due
WHERE queue.name = due.name
RETURNING queue.name, to_char(queue.${column} AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS "claimedOn"
```

Monitor variant returns instead:
```sql
RETURNING queue.name,
  NOT EXISTS (SELECT 1 FROM ${schema}.version WHERE monitor_backoff_on > ${schema}.job_now()) as "refreshStats",
  queue.paused_on as "pausedOn",
  queue.queued_count as "queuedCount"
```

Why `ORDER BY name FOR NO KEY UPDATE [SKIP LOCKED]` (`plans.ts:1731-1748`): multi-row writers lock
queue rows in name order to avoid deadlocks; SKIP LOCKED makes a second instance skip queues the
first is claiming; `NO KEY UPDATE` (not `FOR UPDATE`) so job INSERTs' FK `KEY SHARE` lock on the
queue row is not blocked.

**(c) Hand-back of an unfinished maintain claim** (`plans.ts:1628-1644`), so queues a stopped or
failed pass did not reach are due again next pass instead of a day later:

```sql
UPDATE ${schema}.queue SET maintain_on = NULL
FROM (SELECT name FROM ${schema}.queue
      WHERE name = ANY($1::text[]) AND maintain_on = $2::timestamptz
      ORDER BY name FOR NO KEY UPDATE [SKIP LOCKED]) q
WHERE queue.name = q.name
```
(`$2` = the `claimedOn` text the claim returned, so a newer claim by someone else is untouched.)

**(d) Blocking transaction-scoped advisory lock** around per-table batches (`plans.ts:5221-5250`):

```sql
BEGIN;
SET LOCAL lock_timeout = 30000;
SET LOCAL idle_in_transaction_session_timeout = 30000;
SELECT pg_advisory_xact_lock(('x' || encode(sha224((current_database() || '.pgboss.<schema><key>')::bytea), 'hex'))::bit(64)::bigint);
<statement>;
COMMIT;
```
Keys used by supervision: `<table>failJobsByTimeout`, `<table>failJobsByHeartbeat`,
`<table>deletion`, `<table>cleanupDependencies`. Others: `create-queue`, `delete-queue`,
`queue-stats-insert`, `bamClaim`. Skipped entirely when `noAdvisoryLocks` (CockroachDB).
The key is computed in SQL so a Go port interoperates by sending the same text.

**(e) Try-advisory lock for the stats aggregate** (`plans.ts:5273-5282`): a materialized CTE
`lock AS MATERIALIZED (SELECT pg_try_advisory_xact_lock(<key 'queue-stats'>) AS got)` guards both
the aggregate and its UPDATE. The loser skips the scan (does not wait, since waiting with a snapshot
would pin the xmin horizon) and **clears `monitor_claim_on`** for those queues so the next pass of
any instance claims them again (`plans.ts:5051-5060`).

### 3.4 `#monitor(table, names)` - cadence `max(monitorIntervalSeconds, superviseIntervalSeconds)` (`boss.ts:429-538`)

1. Claim queues with `trySetQueueMonitorTime(names, monitorIntervalSeconds)`. Only claimed queues
   proceed.
2. If `refreshStats` (no vacuum backoff in force):
   - `cacheQueueStats(table, queues, ...)` - one statement (own transaction, try-lock) that
     aggregates job counts per queue (deferred, queued, ready, active, failed, total, deltas,
     latency histograms, `ready_history`) and writes them onto `queue` rows, stamping `monitor_on`.
     Returns `pinSeconds` (server-measured transaction duration) used by the backoff.
   - If `persistQueueStats` and the aggregate ran: `insertQueueStats` (snapshot rows), and a
     `trueUpQueueStats` recount when rows report `trueUp`.
   - `queue_backlog` warning per queue whose `queuedCount > (queue.warning_queued || warningQueueSize)`.
     Note: emitted every monitor pass while over threshold (no latch).
3. `#warnPaused` - `queue_paused` warning for paused queues holding jobs, at most hourly per queue
   per instance (`PAUSED_WARNING_INTERVAL_MS`, `boss.ts:33`).
4. **Active-job expiry** (correctness-critical): repeat while a batch picks a full 1000
   (`EXPIRY_BATCH_SIZE`):
   - `failJobsByTimeout`: predicate `state='active' AND started_on + expire_seconds * interval '1s' < job_now() AND name = ANY(queues)`, error output `{"value":{"message":"job timed out"}}`.
   - `failJobsByHeartbeat`: predicate `state='active' AND heartbeat_seconds IS NOT NULL AND heartbeat_on + heartbeat_seconds * interval '1s' < job_now()`, output `job heartbeat timeout`.
   Each batch (`plans.ts:3521-3529`) is
   ```sql
   WITH picked AS (SELECT id FROM <schema>.<table> WHERE <predicate> LIMIT 1000),
   <failJobsBody(... where <predicate> AND id IN (SELECT id FROM picked) ...)>
   SELECT (SELECT count(*) FROM picked)::int AS "expiryPicked"
   ```
   wrapped in `locked(... table+'failJobsByTimeout')`. The fail body (retry vs failed vs dead letter)
   is documented by the jobs reader. CockroachDB uses split select/delete/reinsert variants in
   Manager (`failJobsByTimeoutDistributed`).
   Expiry is **not** gated by the vacuum backoff.

### 3.5 `#maintain(table, names)` - cadence `maintenanceIntervalSeconds` (default 1 day) (`boss.ts:586-654`)

1. Claim with `trySetQueueDeletionTime(names, maintenanceIntervalSeconds)`.
2. Per claimed queue (`#maintainQueue`):
   - `getTime` (`SELECT round(date_part('epoch', job_now()) * 1000) as time`, `plans.ts:2087-2089`);
     `retainedBefore = time - 10 s` (`DELTA_LAG_SECONDS`).
   - **Retention delete walk** (`plans.deletion`, `plans.ts:4299-4307`): predicate
     ```sql
     (deletion_seconds > 0 AND completed_on + deletion_seconds * interval '1s' < job_now())
     OR (state < 'active' AND keep_until < job_now())
     ```
     i.e. delete finished jobs older than their `deletion_seconds` (deleteAfterSeconds) and
     **queued jobs whose retention (`keep_until`) passed**. Walked by primary key in batches of
     10000 keys (`DELETION_BATCH_SIZE`), each batch its own transaction under
     `pg_advisory_xact_lock(<table>deletion)`. Each batch returns `walkCursor` (null = done),
     `deleted`, `deletedRetained`, `retained`.
   - Full walk: `setRetainedCount`; partial walk: `reduceRetainedCount` (bookkeeping of
     `queue.retained_count`).
   - `cleanupDependencies(child)` and `(parent)` walks: remove `job_dependency` rows whose jobs are
     gone (batches of 10000, advisory lock `<table>cleanupDependencies`).
3. `finally`: release claims on queues not finished (3.3c).

`#walk` asserts each batch returns its result row; a custom `db` that drops non-last statement
results breaks maintenance (documented requirement).

### 3.6 Peripheral parts of the pass

- **Monitor backoff** (`boss.ts:717-742`, `plans.ts:1590-1618`): sums server-measured seconds the
  stats aggregate held its snapshot this pass. If `> 0.1 * autovacuum_naptime`, sets
  `version.monitor_backoff_on = GREATEST(existing, job_now() + LEAST(GREATEST(2*naptime, LEAST(elapsed, 600)), 3600))`
  and warns `monitor_backoff`. Until then claims return `refreshStats=false`. Postgres only; off
  with `monitorVacuum:false`.
- **Vacuum diagnosis** (`boss.ts:781-1037`): reads `pg_stat_user_tables` for job tables; two
  consecutive over-budget observations distinguish `xmin_horizon` (vacuum ran, dead tuples did not
  fall; names the holder from `pg_stat_activity`/slots/prepared xacts) from `autovacuum_disabled`.
  Per-instance in-memory latches. Pure diagnostics.
- **Reindex** (`boss.ts:1064-1144`): if rebuilding allowed, claim `version.reindex_on`
  (`reindexIntervalSeconds`, default daily); detection-only instances throttle locally instead so
  they do not steal the claim. Detect bloated job indexes (density check), drop leftover
  `*_ccnew` stubs, `REINDEX INDEX CONCURRENTLY` each owned index <= `maxIndexBytes`; SQLSTATE 25001
  (adapter wraps in transaction) disables rebuilds for the instance's life; warn `index_bloat`
  once per index episode. Skipped on CockroachDB/Yugabyte (`noReindex`).

### 3.7 Warning catalog emitted by this area

`slow_query`, `queue_backlog`, `queue_paused`, `monitor_backoff`, `xmin_horizon`,
`autovacuum_disabled`, `index_bloat` (Boss); `clock_skew`, `invalid_schedule` (Timekeeper);
`start_retry`, `schema_newer` (PgBoss). Each is `emit('warning', {message, data})` and, if
`persistWarnings`, `INSERT INTO warning (type, message, data, created_on) VALUES ($1,$2,$3::text::jsonb, job_now())`
(`warning.ts:19-54`, `plans.ts:2091-2096`). A failed insert becomes an `error` event, never thrown.
Note docs/sql/warning-table.md shows `id serial`; the actual DDL is `id uuid PRIMARY KEY default
gen_random_uuid()` (`plans.ts:540-550`) - trust the code.

### 3.8 How N instances avoid duplicating maintenance (summary)

| Work | Mechanism | Duplicate-safe if two run? |
|---|---|---|
| monitor (stats, expiry) per queue | `queue.monitor_claim_on` UPDATE-claim, SKIP LOCKED | expiry also under blocking advisory lock per table; stats under try-lock |
| maintain (retention, deps) per queue | `queue.maintain_on` UPDATE-claim + hand-back | batches under blocking advisory lock per table; deletes idempotent |
| reindex | `version.reindex_on` claim | REINDEX CONCURRENTLY of same index twice would conflict, claim prevents it |
| cron pass | `version.cron_on` claim | yes, via `schedule.sent_on` CAS (section 4) |
| flow resolve | `version.flow_on` claim | statement-level idempotent |
| BAM | `version.bam_on` claim + `bamClaim` advisory lock + row status | |
| warning/queue_stats/instance retention, vacuum check, partition ensure | none (every instance, every pass) | idempotent |
| queue cache, wip, heartbeat, skew | local only | n/a |

There is **no leader election** and no internal job queue for maintenance. Losing an instance mid-
pass costs at most one interval for that pass's claimed queues (maintain claims are handed back on
a clean stop/failure; a crash leaves them until the interval elapses).

---

## 4. Scheduling (`timekeeper.ts`)

### 4.1 Schedule table (`plans.ts:480-497`)

```sql
CREATE TABLE ${schema}.schedule (
  name text REFERENCES ${schema}.queue ON DELETE CASCADE,
  key text not null DEFAULT '',
  kind text not null DEFAULT 'cron' CHECK (kind IN ('cron', 'rrule')),
  cron text not null,                 -- expression in either format
  timezone text DEFAULT 'UTC',        -- nullable; readers COALESCE to 'UTC'
  data jsonb,
  options jsonb,                      -- schedule() options minus db: send options + tz, key, missed, precision
  created_on timestamptz not null default now(),
  updated_on timestamptz not null default now(),
  last_job_id uuid,                   -- best-effort pointer to most recent job
  sent_on timestamptz,                -- THE CURSOR: latest occurrence sent for this definition
  PRIMARY KEY (name, key)
)
```

`sent_on` semantics (`plans.ts:474-478`): every occurrence `<= sent_on` has been sent or gets no
job. It is an occurrence time, **not** wall time of sending.

### 4.2 API

`schedule(name, cron, data?, options?)` (`timekeeper.ts:1742-1794`):
- Strips `db` (used only to run this write). Splits `tz` (falsy -> `'UTC'`), `key` (default `''`),
  `missed`, `precision`, rest = send options.
- `kind = isRrule(cron) ? 'rrule' : 'cron'` - decided once, stored. `isRrule` regex:
  `/^[ \t]*[a-z][a-z0-9-]*[;:]|(?:^|[\s;])FREQ=/im` (`rrule.ts:69`).
- Validates: expression non-empty string; cron parses (first against UTC, then timezone via
  `assertTimezone`, which forces cron-parser to build a date in that zone); rrule validated strictly
  and must still have an occurrence after DB time; `checkSendArgs` on the send options; key
  charset; `missed` in {skip, once} or nullish; `precision` in {minute, second} or nullish;
  `precision:'second'` with `singletonNextSlot` rejected.
- SQL (`plans.ts:2007-2026`):
  ```sql
  INSERT INTO schedule (name, key, kind, cron, timezone, data, options, created_on, updated_on, sent_on)
  VALUES ($1,$2,$3,$4,$5,$6,$7, job_now(), job_now(), job_now())
  ON CONFLICT (name, key) DO UPDATE SET
    kind=EXCLUDED.kind, cron=EXCLUDED.cron, timezone=EXCLUDED.timezone, data=EXCLUDED.data,
    options=EXCLUDED.options, updated_on=job_now(),
    sent_on = CASE WHEN schedule.cron = EXCLUDED.cron
                    AND COALESCE(schedule.timezone,'UTC') = COALESCE(EXCLUDED.timezone,'UTC')
                    AND COALESCE(schedule.options->>'precision','minute') = COALESCE(EXCLUDED.options->>'precision','minute')
               THEN schedule.sent_on ELSE job_now() END
  ```
  So a new or materially changed definition sends nothing for occurrences before now; re-registering
  the same definition on every boot keeps its place (and `created_on`, which bounds catch-up).
- FK failure is rewritten to `Queue <name> not found`. Queue must exist first.

`unschedule(name, key = '', {db})`: `DELETE FROM schedule WHERE name=$1 AND COALESCE(key,'')=$2`.
(Docs claim `unschedule(name)` removes all keys for the queue; the code deletes only key `''`.
Flag this discrepancy; follow the code.)

`getSchedules(name?, key?, {limit=1000 (1..100000), after:{name,key}})` keyset-paged, ordered by
`(name, key)`; with name and key, one row by PK. Columns: `name, key, kind, cron,
COALESCE(timezone,'UTC') as timezone, data, options, createdOn, updatedOn, lastJobId`.
`getSchedule(name, key='')` returns one or null. `previewSchedule(cron, {tz='UTC', from=DB time,
count=5 (1..1000)})` - pure computation, strictly after `from`, 1 s wall-clock budget.

### 4.3 Cron dialect

- Library: npm **`cron-parser` 5.10.7** (`CronExpressionParser.parse(expr, {tz, strict:false,
  currentDate})`), which uses Luxon for zones. Both **5-field** (minute first) and **6-field**
  (seconds first) are accepted; aliases accepted (tests use `@secondly`; cron-parser also has
  `@yearly/@annually/@monthly/@weekly/@daily/@hourly/@minutely/@weekdays/@weekends`), plus
  cron-parser extensions `L`, `W`, `#`, `?` and month/day names (from library knowledge, not
  exercised in pg-boss tests). `strict:false` allows DOM and DOW together (standard OR semantics).
  Empty string is rejected by pg-boss (cron-parser would read it as `* * * * *`).
- Fields used directly by pg-boss: `interval.fields.second/minute/hour.values` (for
  `isSecondCron` and the DST "keeps repeated hour" rule), `includesDate(date)`, `prev()`, `next()`,
  `CronDate(time, tz).getUTCOffset()`.
- RRULE: npm **`rrule-temporal` 2.x**; RFC 5545 rule alone (`FREQ=...`) or DTSTART/RRULE/RDATE/
  EXDATE lines. No DTSTART -> floating `19700101T000000` in the schedule tz (stable phase for
  INTERVAL). COUNT requires DTSTART. Unknown parts/properties, out-of-range values, duplicate parts
  are rejected (`rrule.ts:22-250`). DTSTART's TZID wins over `tz`.

### 4.4 Precision

- `minute` (default): at most **one job per UTC minute** that holds an occurrence, filed as the
  first occurrence of that minute. A 6-field expression without `precision:'second'` still sends
  at most one job a minute (the seconds field only sets where in the minute the occurrence is).
- `second`: only for `kind=cron` whose seconds field is not just `{0}` (`isSecondCron`,
  `timekeeper.ts:167-179`). Every occurrence is a job, evaluated every second by the claim holder.
  RRULEs are always minute precision.

### 4.5 The cron claim and lease (`onCron`, `timekeeper.ts:768-840`)

Claim statement (`plans.ts:1661-1672`) answers on both outcomes:

```sql
WITH prior AS (
  SELECT cron_on, EXTRACT( EPOCH FROM (${schema}.job_now() - cron_on) ) as elapsed FROM ${schema}.version
), claim AS (
  UPDATE ${schema}.version
  SET cron_on = ${schema}.job_now()
  WHERE EXTRACT( EPOCH FROM (${schema}.job_now() - COALESCE(cron_on, ${schema}.job_now() - interval '1 week') ) ) >= ${seconds}
  RETURNING cron_on as claimed_on
)
SELECT prior.cron_on as "priorCronOn", prior.elapsed as "elapsed", EXISTS (SELECT 1 FROM claim) as "claimed",
  (SELECT claimed_on FROM claim) as "claimedOn"
FROM prior
```

- `claimed` parsed liberally (`true/'t'/'true'/'1'/1`, `timekeeper.ts:362-368`).
- Winner: `anchor()` (next attempt one interval from now). `leaseUntil = claimedOn - clockSkew +
  interval` (local clock). Reads **all** schedules once, runs `cron(priorCronOn, schedules)`, then
  arms the per-second tick if any second-precision schedule was cached.
- Loser: `anchor(claimRetryDelay(elapsed))` where
  `delay = max(0, interval - elapsed*1000) + min(1000, interval/4)` ms (`timekeeper.ts:863-869`):
  retry right after the winner's row comes due, so if the winner dies the next pass is at most
  ~one interval + 1 s later. This keeps pass spacing < 60 s (window), which is what makes the "no
  gap" invariant hold.
- First pass runs immediately at start (`setImmediate`).

### 4.6 Tick algorithm for one pass (`cron()`, `timekeeper.ts:879-1016`)

```
databaseTime = clock.now() + clockSkew          // one instant for the whole pass
windowStart  = databaseTime - 60s               // OCCURRENCE_WINDOW_SECONDS = 60
lastPass     = priorCronOn (DB time, or null)
gapSince     = lastPass if lastPass < windowStart else null

entries = cacheSchedules(schedules)   // per row: resolve job fields like send() does
                                      // (scheduledJobFields), queue cache {notify, policy};
                                      // key_strict_fifo requires singletonKey; parse second-crons.
                                      // A row that fails here -> invalid_schedule warning (once), skipped.
for each schedule row:
  if entry.second:   send = secondSend(entry, databaseTime, gapSince)
  else:
    due    = dueOccurrences(cron, kind, tz, databaseTime)      // see below; on failure warn+skip row
    missed = missedOccurrence(row, kind, lastPass, windowStart) // own try: failure warns, due still sent
    if due.kind != stored kind: queue a relabel
    send   = minuteSend(entry, kind, due.occurrences, missed, gapSince)
  collect non-null sends
sendCursors(sends)          // chunks of 500 schedules per statement
drainSendIt()               // rolling-upgrade bridge, see 4.10
setScheduleKinds(relabels)  // only fixes the kind column
```

`readOccurrences` (`timekeeper.ts:1520-1538`):
- cron: parse with `currentDate = databaseTime + 1ms`, take `prev()` (DST-corrected, see 4.8); due
  iff `prev > windowStart`. Returns **at most one** occurrence (the latest in `(now-60s, now]`).
  The +1 ms makes the upper bound inclusive.
- rrule: **all** occurrences in `(windowStart, databaseTime]`.

`dueOccurrences` fallback: if reading as the stored kind throws and the expression is detectably
the other kind, read it that way and relabel the row (heals rows from rollbacks / older writers).

`minuteSend` (`timekeeper.ts:1123-1156`):
```
all  = sort([missed?] + due)
sent = (gapSince && policy=='once') ? [last(all)] : all
if empty -> null
through = last(sent)
if through <= cursorHint[id] -> null        // already sent by this instance's own last statement
group sent by UTC minute; for each minute: occurrence = firstOccurrenceOfMinute(expr, minute) ?? occ
jobs = [{occurrence: firstOfMinute, slot: 'YYYY-MM-DD HH:MM:00' (UTC minute)}...]
return {entry, jobs, through}
```

`secondSend` (`timekeeper.ts:1087-1109`): no gap: every per-second match in
`(max(cursorHint, windowStart), databaseTime]` (iterating second by second with `cronMatches`),
`through` = last one. Gap + `skip`: no jobs, `through = databaseTime` (moves cursor past the gap).
Gap + `once`: latest occurrence in `(max(gapSince, createdOn), databaseTime]`, one job.

### 4.7 How a due occurrence becomes a job, and why it fires exactly once

All jobs of a chunk go in with **one statement**, `sendScheduledJobs` (`plans.ts:3381-3460`),
`$1` = JSON recordset of schedules `{name,key,cron,timezone,data,options,through}` (definition as
read), `$2` = JSON recordset of jobs (send() payload fields + `name, scheduleKey, occurrence, slot,
bridgeKey, nextSlot`). Abridged:

```sql
WITH due AS (
  SELECT d.*, s.sent_on as prev
  FROM json_to_recordset($1::text::json) as d (name text, key text, cron text, timezone text, data jsonb, options jsonb, through timestamptz)
  JOIN schedule s ON s.name = d.name AND s.key = d.key AND s.cron = d.cron
    AND COALESCE(s.timezone,'UTC') = d.timezone
    AND s.data IS NOT DISTINCT FROM d.data AND s.options IS NOT DISTINCT FROM d.options
), report AS (<same as due>),
claimed AS (
  UPDATE schedule s SET sent_on = d.through
  FROM due d
  WHERE s.name = d.name AND s.key = d.key AND s.cron = d.cron
    AND COALESCE(s.timezone,'UTC') = d.timezone
    AND s.options IS NOT DISTINCT FROM d.options AND s.data IS NOT DISTINCT FROM d.data
    AND s.sent_on IS NOT DISTINCT FROM d.prev          -- compare-and-set on the cursor
    AND (d.prev IS NULL OR d.prev < d.through)         -- only forward
  RETURNING d.name, d.key, d.prev
), ins AS (
  INSERT INTO job (<JOB_INSERT_COLUMNS>, state, completed_on)
  SELECT <jobInsertValues ...>, COALESCE(j.state,'created'), CASE WHEN j.state='completed' THEN job_now() END
  FROM (
    SELECT x.*, <start_after> FROM json_to_recordset($2::text::json) as x (...)
    JOIN claimed c ON c.name = COALESCE(x."scheduleName", x.name) AND c.key = x."scheduleKey"
    WHERE (c.prev IS NULL OR x.occurrence > c.prev)    -- only occurrences after the old cursor
      AND (x."bridgeKey" IS NULL OR NOT EXISTS (       -- rolling-upgrade bridge, 4.10
        SELECT 1 FROM job b WHERE b.name='__pgboss__send-it' AND b.singleton_on = CAST(x.slot as timestamp)
          AND COALESCE(b.singleton_key,'') = x."bridgeKey" AND b.state <> 'cancelled'))
  ) j
  LEFT JOIN queue q ON q.name = j.name
  ORDER BY j.name, j."singletonKey"
  ON CONFLICT DO NOTHING
  RETURNING id, name, start_after
) [, notified AS (SELECT pg_notify(<channel>, n.name) FROM (SELECT DISTINCT name FROM ins WHERE start_after <= job_now() AND name = ANY(<notify queues>)) n)]
SELECT r.name, r.key, r.prev, EXISTS(SELECT 1 FROM claimed c WHERE c.name=r.name AND c.key=r.key) as claimed, NULL::uuid as id, NULL::boolean as inserted FROM report r
UNION ALL SELECT name, NULL, NULL, NULL, id, true FROM ins
[UNION ALL SELECT name, NULL, NULL, NULL, id, false FROM eligible WHERE "nextSlot" IS TRUE]
```

Exactly-once argument:
1. Only the cron-claim holder normally runs a pass (one per `cronMonitorIntervalSeconds`).
2. Even when two statements race (lease handoff, per-second tick of the old holder overlapping a
   new holder, clock jitter), the `claimed` UPDATE is a CAS on `sent_on`. Under READ COMMITTED, a
   writer blocked on the schedule row lock re-evaluates its WHERE against the committed row
   (EvalPlanQual); `sent_on IS NOT DISTINCT FROM d.prev` now fails, it claims nothing, and its
   `ins` joins `claimed` so it inserts nothing. Jobs and cursor move in one transaction.
3. Subsequent passes re-see the same occurrence for up to 60 s, but `through <= sent_on` fails the
   `d.prev < d.through` guard, and for a later occurrence in the same minute the minute's job
   occurrence (first of minute) is `<= prev`, so it is filtered out. Hence one job per minute.
4. A definition changed/removed between read and send matches nothing in `due` (definition
   columns compared), so nothing is sent under the old definition; the row is re-read.
5. The job's own singleton/throttle options and queue policy still apply via `ON CONFLICT DO
   NOTHING` on the job unique indexes, as for `send()`.
6. Schedule rows are processed in `(name,key)` order per statement to make lock order consistent.

Note what is **not** the mechanism in 12.41: a singleton key/slot on the user job. The `slot` and
`occurrenceKey` exist only for the send-it bridge (4.10). (Older releases did rely on a 60 s
singleton slot on send-it jobs.)

After the statement (`timekeeper.ts:1256-1362`): for each schedule row returned, if `claimed` or
the returned `prev >= through`, set `cursorHint[id] = through` (an optimization only). Jobs with
`singletonNextSlot` that the conflict dropped are re-sent via `manager.send()` (next slot). The
newest inserted job per schedule is recorded with `setScheduleLastJobIds`
(`UPDATE schedule SET last_job_id = x."jobId" FROM json_to_recordset($1) ...`, best effort; failure
is an `error` event, not a resend).

Failure handling (`sendCursors`, `timekeeper.ts:1177-1198`): a failing 500-chunk is retried one
schedule at a time; SQLSTATE 40001 (CockroachDB serialization) is treated as a lost race; any other
per-schedule failure -> `invalid_schedule` warning (once until a success). A failed send moves no
cursor, so the next pass/tick retries while the occurrence is still in its 60 s window; after
that it is lost (unless `missed:'once'` and a gap is later detected - it is not, since passes kept
running).

### 4.8 Timezones and DST

- Each row evaluates in `COALESCE(timezone,'UTC')`; `tz` validated as an IANA zone that
  cron-parser/Luxon can use (`timezone.ts:19-36`).
- **Matching is per instant**: an instant matches if its local wall time in the zone matches the
  fields (`includesDate`). Consequences:
  - Spring forward: a local time that does not exist is never matched -> **no job that night**
    (test `scheduleSlotTest.ts:398`), e.g. `30 2 * * *` in America/New_York on the transition day.
    (cron-parser's own `next()` would shift it to 03:30; pg-boss explicitly rejects that shifted
    instant via `cronMatches`, `timekeeper.ts:240-268`.)
  - Fall back (repeated local hour): an instant in the **second copy** `[start, start+shift)` is
    judged by its earlier twin `instant - shift`, and only if `keepsRepeatedHour(expr)` is true
    (`timekeeper.ts:309-350`):
    `keepsRepeatedHour = hour.values.length == 24 || (hour.values.length > 1 && minute.values.length > 1)`.
    So `30 1 * * *` and `0,30 1 * * *` fire once (first copy); `0 * * * *` stays hourly;
    `*/5 0-3 * * *` keeps running through both copies; `0,30 1,13 * * *` fires 01:00 and 01:30
    twice. The repeated span is found by bisecting the zone offset between `t - 3h` and `t`
    (`repeatedSpan`, `timekeeper.ts:281-301`).
  - `previousOccurrence` and `latestOccurrenceForward` exist only to work around cron-parser
    `prev()` quirks at transitions; a Go port with its own per-instant matcher does not need them,
    but must reproduce the same results.
- RRULE DST: per RFC 5545 via rrule-temporal; HOURLY/MINUTELY intervals count elapsed time (local
  time of occurrences shifts with the offset); BYHOUR-pinned rules hold wall time.

### 4.9 Missed runs (`missed` option) and gaps

- Gap = `(lastPass, windowStart]` where `lastPass = version.cron_on` as replaced by the winning
  claim (any instance's last pass). Passes every <= ~46 s against a 60 s window means no gap while
  any scheduling instance is up.
- `missed: 'skip'` (default, and any unrecognized stored value): nothing for the gap.
- `missed: 'once'`: one job for the **latest** occurrence in `(max(lastPass, created_on),
  windowStart]`, merged with the due ones and only the latest of all is sent (`minuteSend`
  slice(-1)). Bounded by `created_on` (not `updated_on`). Read backwards from the window
  (`latestOccurrenceBefore`, day-by-day stepping for cron, widening steps for rrule) so cost does
  not grow with outage length.
- Second precision: the whole 60 s window counts as part of the gap; `skip` moves the cursor to
  now with no job, `once` sends one job.
- `lastPass == null` (no pass ever) -> no gap.
- A gap is closed by the pass that reads it even if that pass then fails (the claim already moved
  `cron_on`).

### 4.10 Rolling-upgrade bridge (send-it), can be dropped in a Go-only deployment

Releases < 12.40 inserted a job on internal queue `__pgboss__send-it` per occurrence (singleton
60 s slot, key `occurrenceKey(name,key) = name.replaceAll('_','\\_') + '__' + key`), and a worker
forwarded it. 12.40+:
- Still creates the queue at timekeeper start (`timekeeper.ts:598`).
- For each minute-precision job also inserts a **completed** send-it row with
  `singleton_key = bridgeKey`, `singleton_on = slot`, so an old instance's later insert conflicts on
  `job_i4` (`UNIQUE (name, singleton_on, COALESCE(singleton_key,'')) WHERE state <> 'cancelled'
  AND singleton_on IS NOT NULL`, `plans.ts:1395-1397`).
- Skips its own job when a live send-it job already holds that slot.
- `drainSendIt()`: claim holder fetches up to 20 batches x 50 send-it jobs per pass, `send()`s each
  payload, completes them, records `last_job_id`.
Needed only if pre-12.40 Node instances share the database.

### 4.11 Per-second evaluation (lease) (`timekeeper.ts:637-699`)

On a won claim, second-precision schedules are cached and a 1 s tick (aligned to a grid from
start) runs `onSecond` until `leaseUntil` (claim stamp + interval, converted to local clock): for
each cached entry, `secondSend(entry, databaseTime, null)` then `sendCursors`. No other instance
evaluates them during the lease. Handoff relies on the CAS, plus loser retry timing, for no loss
and no duplicates. A newly stored second schedule is first seen at the next pass.

### 4.12 Clock skew (`timekeeper.ts:712-766`)

- At timekeeper start and every `clockMonitorIntervalSeconds` (chained): `SELECT round(date_part('epoch',
  job_now()) * 1000) as time`; `skew = dbTime - local now` (no RTT compensation).
- `|skew| >= 60 s` -> `clock_skew` warning `{seconds, direction: skew>0 ? 'slower' : 'faster'}`
  (direction describes the instance clock).
- On error the previous skew is kept (test `scheduleTest.ts:559`).
- `databaseTime = clock.now() + clockSkew` is what every cron evaluation and `previewSchedule`
  default uses. Skew does not affect claims (they compare server timestamps only).

---

## 5. Smaller components

| Component | What it is | When it runs | Needed for queue correctness? |
|---|---|---|---|
| **Navigator** (`navigator.ts`) | Background **flow resolver**. Job completion no longer touches dependents inline; Navigator claims `version.flow_on` every `flowIntervalSeconds` (5 s), then per table, per 100-queue chunk, runs `resolveFlowJobs` (decrement `pending_dependencies` of children of completed "blocking" parents, unblock those at zero, clear the parent's `blocking` flag) in batches of 1000, max 100 batches/pass. Emits `flow`. `resolveFlow()` runs it on demand ungated. | only if `supervise` (immediate first run) | **Yes, if `flow()`/job dependencies are supported**: without it blocked children never run. Not needed otherwise. |
| **Registrar** (`registrar.ts`) | **Instance registry**: upserts a row in `instance` at start and every `instanceHeartbeatSeconds`, marks `stopped_on` at stop; counts crash restarts; prunes this name's dead rows (keep 20). Records allowlisted config, pool counts, workers, Nurse metrics. `getInstances()` reads it (live = not stopped and heartbeat within 3 beats). | if `registerInstance` | **No.** Observability only ("Nothing on the job path waits for it", `registrar.ts:36-41`). It does nothing for job ownership/failover. |
| **Nurse** (`nurse.ts`) | Process vitals sampler for the registry heartbeat: CPU %, cgroup v1/v2 CPU quota and memory limit, throttling, RSS, V8 heap, event-loop delay p99/max and utilization. Never throws; fields null if unreadable. | each heartbeat | **No.** Node-specific; Go equivalent would be runtime/metrics + cgroup reads. |
| **Drifter** (`drifter.ts`) | Pure functions comparing the live catalog (indexes incl. key/INCLUDE/WHERE normalization, functions, enum, tables, columns, constraints) with the expected schema; used by `detectSchemaDrift()` and CLI `doctor`. No timer. | on demand | **No.** Ops tooling. |
| **Bam** (`bam.ts`) | "Background async migrations": runs commands that migrations enqueued into the `bam` table via `job_table_run_async()` (e.g. `CREATE INDEX CONCURRENTLY` fanned out to `job_common` and every partitioned queue table, data backfills). Claims `version.bam_on`, then claims rows (advisory lock `bamClaim`, liveness via `pg_stat_progress_create_index`), runs them back to back, marks completed/failed; complex stop semantics (abandon/cancel/drop). `getBamStatus()`/`getBamEntries()` read it. | only if `migrate` | **Only for upgrades of an existing schema.** A fresh install of the latest version has no pending rows. A Go port that only installs the current schema (or requires a migrated schema) can skip it; in a mixed fleet the Node instances run it. |
| **Telemetry** (`telemetry.ts`, skimmed) | OpenTelemetry tracing and metrics using messaging semconv: spans `send/insert/upsert/flow/publish {queue}` (producer), `receive` (client), `process` (consumer), `complete/fail/cancel/delete` (client); metrics `messaging.client.sent.messages`, `messaging.client.consumed.messages`, `messaging.client.operation.duration`, `messaging.process.duration`, observable gauge `pgboss.queue.jobs` by state from the queue cache. Optional trace-context propagation stored on the job (`trace_context` column). No-op without an SDK. | inline | No. |
| **CLI** (`cli.ts`, skimmed) | `pg-boss` binary: `migrate`, `create`, `version`, `doctor` (drift, exit 1 on drift), `plans` (print SQL), `reindex` (bloated-index REINDEX CONCURRENTLY, `--dry-run`), `rollback`, `uninstall`; connection via flags or env. Runs migrations inline (inlining `job_table_run_async` into direct DDL). | manual | No. |
| **Clock** (`clock.ts`) | `systemClock` and `TestClock` (manual time; overrides `job_now()` via a `__pgboss_test_clock` table for sessions with `SET pgboss.test_clock='on'`). | tests | No, but the indirection (all timers + `now` through an interface, all SQL through `job_now()`) is worth keeping for testability. |

---

## 6. Core vs peripheral (opinion for a v1 Go port)

**Core (port first):**
1. Lifecycle: config/defaults, install (or check) schema, start/stop with graceful drain and
   `failWip` on timeout, start retry with backoff.
2. Queue cache refresh (other components read policy/table/notify from it).
3. Supervision, the subset that is load-bearing for correctness:
   - per-queue monitor claim + **active-job expiry by `expire_seconds` and by heartbeat** (without
     it, jobs of a crashed worker stay `active` forever and singleton/stately policies stay blocked);
   - per-queue maintain claim + **retention deletion** walk (without it, `keep_until` never expires
     queued jobs and the table grows forever), with claim hand-back;
   - `job_dependency` cleanup if flows are supported.
4. ClaimTimer semantics (anchor after the claim; loser retry timing for cron).
5. Cron scheduling at minute precision: claim, due-window evaluation, per-instant DST matching,
   `sent_on` CAS send statement, `schedule()` upsert with cursor reset rule, `missed: skip|once`.
6. Navigator, **if** `flow()`/dependencies are in v1 (it is the only thing that unblocks children).

**Important caveat for mixed Node/Go fleets on one schema:** whichever instance wins a claim does
the work for everyone. A Go instance that wins the cron claim but cannot evaluate RRULE or
second-precision rows silently stops those schedules for that interval; one that wins a monitor or
maintain claim must perform the same bookkeeping (retained_count, stats columns) or the counts
drift. Either implement full parity for claimed work, or run Go with `schedule:false` /
`supervise:false` in mixed fleets, or keep the Go library in its own schema.

**Peripheral (defer):** queue stats aggregate + persisted queue_stats + true-up (needed only for
`getQueue` counts, backlog warnings, and the `burstWhenReadyExceeds` worker option; a v1 must
still stamp `monitor_claim_on` and can leave counts at 0 - document it), monitor backoff, vacuum
diagnosis, reindex, warning persistence and retention, instance registry + Nurse + crash counting,
drift detection, CLI, BAM (unless supporting upgrades from older schemas), OpenTelemetry,
second-precision schedules, RRULE (but see mixed-fleet caveat), the send-it rolling-upgrade bridge,
clock skew monitor (can be replaced by using `claimedOn`/DB time read in the claim statement).

None of nurse/drifter/registrar/bam/telemetry is load-bearing for job correctness. Navigator is the
only "small" one that is, and only for flows.

---

## 7. Go mapping notes

- **Lifecycle:** `type Boss struct` with `Start(ctx, StartOptions{Attempts})` and
  `Stop(ctx, StopOptions{Graceful, Close, Timeout})`. Root `context.WithCancel` for background
  loops; each loop is a goroutine tracked by a `sync.WaitGroup`. Mirror the Node split:
  cancelling stops *scheduling new work*, but an in-flight pass should finish its current
  statement and exit at the next batch boundary (check `ctx.Err()` between batches) rather than
  having its SQL cancelled mid-transaction. Add a Go-side upper bound (Node has none for
  supervise/cron passes). Use `sync.Once`/mutex + a shared start future to coalesce concurrent
  Start/Stop like `#startingPromise`/`#stoppingPromise`.
- **Timers:** a `Clock` interface (`Now() time.Time`, `AfterFunc`/`NewTimer`) for tests. ClaimTimer
  = goroutine with `timer := clock.NewTimer(interval)`; after the claim statement, reset to
  `interval` (winner) or `remaining + min(1s, interval/4)` (cron loser). Chained timers for skew
  and heartbeat are plain `time.Ticker`-free loops.
- **Claims:** send the exact SQL from 3.3; read `claimed_on` / `claimed` with pgx into
  `pgtype.Timestamptz` / `bool`. Keep using `job_now()`.
- **Advisory-locked batches:** prefer an explicit `pgx.Tx`: `BEGIN`, `SET LOCAL lock_timeout =
  30000`, `SET LOCAL idle_in_transaction_session_timeout = 30000`, `SELECT pg_advisory_xact_lock(<same
  SQL key expression>)`, the statement (with real bind params), `COMMIT`. Node sends it as one
  multi-statement simple-protocol string because its adapter interface lacks transactions; the
  key must be the identical SQL expression to interoperate.
- **Cron parser:** `github.com/robfig/cron/v3` with
  `cron.NewParser(cron.SecondOptional | cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)`
  matches the 5/6-field shape (seconds first, optional). Gaps vs cron-parser: no `L`, `W`, `#`;
  no `@secondly`, `@minutely`, `@weekdays`, `@weekends` (add a small alias table); verify DOW `7`
  handling. Recommended: use robfig only to **parse** into `*cron.SpecSchedule` (exported bitmask
  fields `Second, Minute, Hour, Dom, Month, Dow` + `Location`) and write your own
  `matches(instant, loc)` (with robfig's DOM/DOW star-bit OR rule), `prev`, `next`, and the
  `keepsRepeatedHour` / repeated-span logic. robfig has no `prev()`, and its `Next()` does its own
  DST normalization that differs from pg-boss's rules, so do not use `Next()` for firing
  decisions. If `L/W/#` parity is required, evaluate `github.com/adhocore/gronx` (has
  `IsDue(expr, time)`, supports `L W #`; confirm its seconds-field handling) or port the matcher
  yourself.
- **"Is due" for minute precision** can be done without `prev()`: scan whole seconds (or minutes,
  when the seconds field is `{0}`) in `(windowStart, now]` from newest to oldest with `matches()`;
  that is at most 60 (or 1-2) checks per schedule per pass.
- **Timezones:** `time.LoadLocation(tz)` and blank-import `time/tzdata` so zone data does not depend
  on the host. Treat `""`/NULL as UTC. Skipped local times never appear when converting an instant
  to local fields, which gives pg-boss's "no job on spring-forward night" for free. Detect the
  repeated span by comparing `t.In(loc).Zone()` offsets at `t-3h` and `t` and bisecting.
- **RRULE:** `github.com/teambition/rrule-go` (`rrule.StrToRRuleSet` for DTSTART/RRULE/RDATE/EXDATE
  lines; `Between(after, until, inc)` for the due window, `Before(t, inc)` for catch-up). Default
  DTSTART: floating `1970-01-01T00:00:00` in the schedule zone. Re-implement pg-boss's strict
  validation (unknown parts, out-of-range values, duplicate parts) since parsers drop them silently.
- **JSON recordsets:** build `$1`/`$2` as `[]byte` JSON and pass as text (`$1::text::json`); keep
  camelCase keys (`scheduleKey`, `singletonKey`, `__traceContext`, ...). The definition match uses
  `s.data IS NOT DISTINCT FROM d.data` and `s.options IS NOT DISTINCT FROM d.options` on jsonb, so
  send back exactly the `data`/`options` values read from the row (jsonb equality is semantic, so
  re-marshalled Go maps are fine).
- **Transaction isolation:** the exactly-once CAS relies on READ COMMITTED row-lock re-check of a
  single statement. Do not run the cron statement inside a REPEATABLE READ/SERIALIZABLE
  transaction on Postgres (it would raise 40001 instead; treat 40001 as "lost race" like the
  CockroachDB path).
- **Events:** replace EventEmitter with an `OnError func(error)` / `OnWarning func(Warning)` hook
  set or a buffered channel; never let a missing listener crash a loop (Node goes to lengths to
  avoid `ERR_UNHANDLED_ERROR`).

---

## Open points / discrepancies noticed

1. `unschedule(name)` docs say it removes all schedules for the queue; code deletes only key `''`
   (`plans.ts:2028-2034`, `timekeeper.ts:1796-1799`).
2. `warning.id` is `uuid` in code, `serial` in docs/sql/warning-table.md.
3. `queue_backlog` re-emits on every monitor pass while over threshold (no latch); `queue_paused`
   is hourly-latched. Intentional? Matters for persisted warning volume.
4. The supervise timer has no immediate first run (first pass after `superviseIntervalSeconds`),
   while cron, flow and BAM run immediately at start.
5. Cron-parser extended syntax (`L`, `W`, `#`, `H`) support set was taken from library knowledge,
   not verified against cron-parser 5.10.7 source (not vendored in the clone).

Not read in depth: `bam.ts` after line ~260, `nurse.ts` cgroup parsing, `drifter.ts` body,
`rrule.ts` body (validation details), `notifier.ts`, `telemetry.ts` and `cli.ts` beyond skims;
tests were consulted by name only except `multiMasterTest.ts`.
