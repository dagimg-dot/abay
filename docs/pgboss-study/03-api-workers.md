# 03 - pg-boss 12.41.0: public API surface and worker runtime

Scope: application-side behavior of `PgBoss` (src/index.ts), `Manager` (src/manager.ts), `Worker`
(src/worker.ts), option validation (src/attorney.ts), LISTEN/NOTIFY wake-ups (src/notifier.ts,
src/db.ts `listen`), spies, adapters. SQL text is out of scope: plan builders in src/plans.ts are
named (e.g. `plans.fetchNextJob`) where the behavior depends on them.

Citations are `file:line` against the clone. "Throws" below means the returned promise rejects
(or a synchronous throw for sync methods). Most validation uses `node:assert`, so validation
failures are `AssertionError`s; that matters because `start({attempts})` never retries an
AssertionError (index.ts:221).

---------------------------------------------------------------------------------------------------

## 0. Object model in one paragraph

`PgBoss` is an EventEmitter facade. Its constructor resolves config (`Attorney.getConfig`), builds
one `Db` (built-in pg pool, or the caller's `db` adapter), and wires components: Contractor
(schema install/migrate), Manager (everything job/queue/worker), Boss (supervisor/maintenance),
Timekeeper (cron), Bam (async migrations), Navigator (flow resolver), Notifier (LISTEN), Registrar
(instance registry). Each component is its own EventEmitter; PgBoss re-emits each component's
declared events (`#promoteEvents`, index.ts:165-169). Almost every public method is a one-line
delegate to Manager (index.ts:473-805).

Queues must exist before you send to or fetch from them (Manager resolves the queue's table,
policy and notify flag through an in-memory queue cache, manager.ts:1256-1274; a miss reads the
DB, and a still-missing queue throws `Queue X does not exist` with `code: 'PGBOSS_QUEUE_NOT_FOUND'`).

---------------------------------------------------------------------------------------------------

## 1. API inventory

Legend: **[core]** = a v1 Go port must have it; **[sec]** = secondary, port soon; **[niche]** =
can wait or be dropped. `db` = per-call `ConnectionOptions.db` (an `IDatabase`, see section 4).
Every `name` argument is validated by `assertQueueName` = non-empty string matching
`^[\w.\-/]+$` (attorney.ts:105-107, 761-765).

### 1.1 Lifecycle

| Method | Signature | Notes |
|---|---|---|
| constructor [core] | `new PgBoss(connectionString)` / `new PgBoss(options: ConstructorOptions)` | Validates config synchronously (throws AssertionError). Generates instance id (uuid); if `registerInstance` and no `db` and no `application_name`, sets `application_name = 'pgboss:' + id[0:8]` (index.ts:107-111). Does not connect. |
| `start(opts?)` [core] | `start({ attempts?: int = 1 }): Promise<this>` | `attempts` integer >= 1 (index.ts:174). Sequence (index.ts:249-300): opens pool -> optional YugabyteDB detection warning -> `contractor.start()` (install/migrate) if `migrate` else `contractor.check()` -> warn `schema_newer` if DB schema newer -> attach TestClock -> `manager.start()` (initial queue cache load, queue-cache interval, wip interval) -> `notifier.start()` if `useListenNotify` -> boss/navigator/timekeeper(if `schedule`)/bam(if `migrate`)/registrar start. Retries: waits 1s doubling to 30s between attempts (index.ts:225); AssertionError never retried; first failure emits `warning` type `start_retry` once. Concurrent `start()` calls share one promise (index.ts:185-187). Idempotent once started. A `stop()` during the retry wait cancels it and start rejects with the last error. |
| `stop(opts?)` [core] | `stop({ close?: bool = true, graceful?: bool = true, timeout?: int ms = 30000 }): Promise<void>` | `timeout` is **milliseconds** (only ms-unit option in the API), floored to 1000 (index.ts:376). Full algorithm in section 3.10. Emits `stopped`. Idempotent; a second `stop()` after `stop({close:false})` only closes the pool (index.ts:362-370). |
| `getDb()` [sec] | `getDb(): IDatabase` | The db pg-boss uses (built-in pool wrapper or caller's adapter). |
| `isInstalled()` [niche] | `Promise<boolean>` | Contractor. |
| `schemaVersion()` [niche] | `Promise<number|null>` | Contractor. |
| `detectSchemaDrift()` [niche] | `Promise<SchemaDriftReport>` | Contractor; ops tooling. |

ConstructorOptions (defaults from attorney.ts:506-969, db.ts:31-43, types.ts:91-733):

| Option | Type | Default | Range / notes |
|---|---|---|---|
| connectionString, host, port, database, user, password (string or fn), ssl, options, application_name | pg conn | - | passed to `pg.Pool`. `application_name` default `pgboss:<8>` (registerInstance) else `pgboss` |
| max | int | 10 (pg default) | pool size; also used for transactional headroom warning (manager.ts:1645) |
| connectionTimeoutMillis | int ms | 10000 | pool checkout timeout (db.ts:37) |
| db | IDatabase | - | bring-your-own connection; bypasses all pool options. Must return results of every statement for multi-statement texts (docs/api/constructor.md:86) |
| schema | string | `pgboss` | bare: `\w` only, not starting with digit; quoted `"..."`: no `" ' % $ . \` or control chars; <= 50 bytes (attorney.ts:690-723) |
| backend | `postgres`/`cockroachdb`/`yugabytedb`(deprecated)/`citus`/`pglite` | `postgres` | expands to compatibility flags (attorney.ts:45-103, 610-662) |
| migrate / createSchema / supervise / schedule | bool | true / true / true / true | |
| useListenNotify | bool | false | |
| notifyHeartbeatIntervalMs / notifyHeartbeatTimeoutMs / notifyKeepAliveInitialDelayMs | int ms | 10000 / 5000 / 10000 | LISTEN connection health (db.ts:11-13) |
| superviseIntervalSeconds | s | 60 | >=1, <=86400 |
| maintenanceIntervalSeconds | s | 86400 | >=1, <=86400 |
| monitorIntervalSeconds | s | 60 | >=1, <=86400 (also bounds heartbeat-failure detection latency) |
| queueCacheIntervalSeconds | s | 60 | >=1, <=86400 (refresh of the in-memory queue cache) |
| reindex | bool or ReindexOptions | true | `force` rejected here |
| reindexIntervalSeconds | s | 86400 | >=1, <=86400 |
| monitorVacuum | bool | true | |
| flowIntervalSeconds | s | 5 | >=1 |
| bamIntervalSeconds | s | 60 | >=10 |
| clockMonitorIntervalSeconds | s | 600 | 1..600 |
| cronMonitorIntervalSeconds | s | 30 | 1..45 |
| cronWorkerIntervalSeconds | s | - | deprecated no-op, still range-checked 1..45 |
| warningQueueSize | int | (boss default) | >=1; instance-level backlog threshold used when a queue has none (boss.ts:197, 505) |
| warningSlowQuerySeconds | s | - | >=1 |
| persistWarnings | bool | false | |
| warningRetentionDays | int days | 365 | 1..365 |
| persistQueueStats | bool | false | |
| queueStatRetentionDays | int days | 7 | 1..365 |
| registerInstance | bool | true | |
| instanceName | string | - | non-empty |
| instanceHeartbeatSeconds | int s | 30 | 1..3600 |
| allowSchemaCaseVariant | bool | false | |
| openTelemetry | object | enabled | niche |
| clock | Clock | systemClock | must implement now/setTimeout/clearTimeout/setInterval/clearInterval |
| `__test__enableSpies` | bool | false | enables `getSpy` |

### 1.2 Queues

| Method | Signature | Behavior / errors |
|---|---|---|
| `createQueue` [core] | `createQueue(name, options?: Omit<Queue,'name'>): Promise<void>` | policy must be one of `standard, short, singleton, stately, exclusive, key_strict_fifo` (manager.ts:3250). Validates queue options (attorney.ts:109-123). If `deadLetter` set: valid name, not itself (`notStrictEqual`), and the DLQ queue must already exist (`getQueueCache(deadLetter)` throws otherwise, manager.ts:3254-3258). SQL is `INSERT ... ON CONFLICT DO NOTHING` (plans.ts:1110-1150): **creating an existing queue is a silent no-op and does not update its options.** Reloads the cache entry. |
| `updateQueue` [core] | `updateQueue(name, options: UpdateQueueOptions): Promise<void>` | At least one key (asserts `no properties found to update`). `policy` or `partition` present -> throws. `deadLetter`, `retryDelayMax`, `heartbeatSeconds` accept `null` to clear. Partial: only supplied keys change (plans `COALESCE(new, old)`). Existing jobs keep the values they were created with (inheritance is a snapshot, see 2). |
| `deleteQueue` [core] | `deleteQueue(name): Promise<void>` | Missing queue -> no-op. Shared-table queue: refuses if another queue or any job names it as dead letter queue; deletes jobs in batches, then the queue. Partitioned queue: drops its table with NOWAIT locks, retried up to 12 times with 25ms doubling to 400ms plus jitter (~3s), then throws `Queue X was not deleted: its tables stayed locked...` (manager.ts:3378-3422). |
| `getQueue` [core] | `getQueue(name): Promise<QueueResult|null>` | |
| `getQueues` [sec] | `getQueues(names?: string[], { limit=1000 (1..100000), after?: queueName }): Promise<QueueResult[]>` | sorted by name; keyset paging. |
| `pauseQueue` / `resumeQueue` [sec] | `(name): Promise<void>` | Pause makes fetch return nothing (read live from the queue row, not the cache); sends/active jobs/maintenance continue. Missing queue throws `Queue X does not exist`. `resumeQueue` also NOTIFYs (if queue `notify`) and wakes this instance's workers on that queue (manager.ts:3356-3370). |
| `getQueueStats` [sec] | `getQueueStats(name, QueueStatsOptions): Promise<QueueStats[]>` | Two modes: `persistQueueStats` on -> recorded series (`from`,`to`,`limit` 1..100000 default 1000, `bucketSeconds` or `maxDataPoints` + `aggregate` max/min/avg, `percentiles` 1..100); off -> one cached snapshot, refreshed if older than max(3600s, monitor/supervise interval), or 60s with `force` (manager.ts:3502-3652). |
| `getBlockedKeys` [niche] | `getBlockedKeys(name, ListOptions<string>): Promise<string[]>` | only `key_strict_fifo` queues, else throws. |
| `deleteQueuedJobs` / `deleteStoredJobs` [sec] | `(name): Promise<number>` | batched, non-atomic; queued = created/retry; stored = completed/failed/cancelled. |
| `deleteAllJobs` [sec] | `(name?): Promise<number|null>` | no name: TRUNCATE all, returns null; partitioned queue: TRUNCATE, null; else batched count. |

Queue options table: see section 2.

### 1.3 Sending

All send variants: options validated by `checkSendArgs` (attorney.ts:144-192). `send` resolves
`string` job id or `null` when the insert was skipped by `ON CONFLICT DO NOTHING` (dedupe by id,
throttle slot, or queue policy unique index).

| Method | Signature | Behavior / errors |
|---|---|---|
| `send` [core] | `send(name, data?: object|null, options?: SendOptions): Promise<string|null>`; also `send({name, data?, options?})` (exactly 1 arg) | Throws if data is a function (`Did you intend to use work()?`), missing name, options not object, invalid options, `key_strict_fifo` queue without `singletonKey`, queue missing. Insert errors translated (section 7). Debounce second try described in 5.5. |
| `sendAfter` [core] | `sendAfter(name, data, options|null, after: Date|string|number)` | = send with `startAfter = after`. |
| `sendThrottled` [sec] | `sendThrottled(name, data, options|null, seconds, key?)` | = send with `singletonSeconds=seconds, singletonNextSlot=false, singletonKey=key`. |
| `sendDebounced` [sec] | `sendDebounced(name, data, options|null, seconds, key?)` | = send with `singletonSeconds=seconds, singletonNextSlot=true, singletonKey=key`. |
| `insert` [core] | `insert(name, jobs: JobInsert[], { db?, returnId?: bool=false }): Promise<string[]|null>` | Raw bulk path, one INSERT, skips most validation (only `group` validated and zoneless startAfter pinned to UTC, manager.ts:2331, 2384-2386). Duplicate `id` within the batch throws. Conflicting rows are skipped silently; returned ids may be fewer and NOT positionally aligned. Returns null without `returnId`, or when nothing was inserted (never `[]`). No debounce second try. `priority` default is applied in SQL (`COALESCE(priority,0)`). |
| `update` [sec] | `update(name, data: object|null|undefined, options: UpdateOptions)` or `update({name,data?,options})`: `Promise<{jobs: string[], updated: number}>` | Edits created/retry jobs only. Exactly one of `options.id` / `options.singletonKey` (asserted). `match: 'newest'(default)|'oldest'|'all'` only with singletonKey. Partial: absent keys untouched; `data: undefined` keeps payload, `null` clears it. `startAfter` numeric 0 or negative is honored (unlike send). Never inserts. Notifies if the updated job becomes runnable on a notify queue. |
| `upsert` [niche] | same args as update: `Promise<{jobs, updated, inserted}>` | In one transaction (pg-boss's own, or caller's db): update; if nothing matched, insert; if insert skipped by conflict, update again (manager.ts:2249-2267). On CockroachDB a 40001 is retried up to 3 attempts only when pg-boss owns the transaction. `key_strict_fifo` requires singletonKey. |
| `flow` [sec] | `flow(jobs: FlowJob[], { db? }): Promise<Record<ref, jobId>>` | DAG insert; see 5.3. |
| `publish` [sec] | `publish(event, data?, options?: SendOptions): Promise<void>` | see 5.1. |
| `schedule` / `unschedule` / `getSchedules` / `getSchedule` / `previewSchedule` [sec, other reader] | `schedule(name, cron, data?, ScheduleOptions)`; `unschedule(name, key?, {db?})`; `getSchedules(name?, key?, ListOptions<{name,key}>)`; `getSchedule(name, key?)`; `previewSchedule(cron, {tz?, from?, count? 1..1000 default 5}): Date[]` (sync) | ScheduleOptions = SendOptions + `tz` (default UTC), `key` (multiple schedules per queue), `missed: 'skip'|'once'` (default skip), `precision: 'minute'|'second'` (default minute). Cron semantics belong to the Timekeeper reader. |

### 1.4 Fetching and completing

| Method | Signature | Behavior / errors |
|---|---|---|
| `fetch` [core] | `fetch(name, FetchOptions): Promise<Job[] | JobWithMetadata[]>` | Options (attorney.ts:496-504, types.ts:1225-1265, 1315-1320): `batchSize` int>=1 default 1; `includeMetadata` bool default false; `ignoreStartAfter` bool default false; `minPriority`/`maxPriority` ints with min<=max; `groupConcurrency` number or `{default, tiers}`; `ignoreGroups: string[]` (group ids to skip); `db`. Deprecated `priority` / `orderByCreatedOn` accepted and ignored; `false` emits a Node DeprecationWarning once. Returns `[]` when nothing ready or queue paused. Claimed jobs move to `active`; `retryCount` increments at claim if the job had started before (plans.ts:2916). Tolerates SQLSTATE 23505 as an empty fetch, rethrows anything else (manager.ts:2604-2613). groupConcurrency post-claim recount and give-back: 3.6. The returned jobs do **not** carry a meaningful `signal` (only work() sets it). |
| `complete` [core] | `complete(name, id: string|string[]|JobAttempt|JobAttempt[], data?: object|null, { db?, includeQueued?: bool=false }): Promise<CommandResponse>` | Only `active` jobs (or created/retry/active with `includeQueued`). Output serialization: 3.5. Returns `{jobs: requested ids, requested, affected, settled?: ids actually settled}`; a job that could not be completed lowers `affected`, never rejects. Rejects on missing queue / SQL errors. |
| `fail` [core] | `fail(name, id(s)|attempt(s), data?: unknown, { db? })` | Active or queued (created/retry) jobs. Moves to `retry` (with delay/backoff) if `retry_count < retry_limit`, else `failed` and copies to dead letter queue if configured. |
| `touch` [core for heartbeats] | `touch(name, id(s)|attempt(s), { db? }): Promise<CommandResponse>` | Refreshes `heartbeat_on` on active jobs. Fenced when given attempts. |
| `cancel` [core] | `cancel(name, id(s)|attempt(s), { db? })` | created/retry/active -> cancelled. Best effort per id. |
| `resume` [sec] | `resume(name, id|id[], { db? })` | cancelled -> created; startAfter moved up to now if earlier. Plain ids only. |
| `retry` [sec] | `retry(name, id|id[], { db? })` | failed -> retry. Plain ids only. |
| `deleteJob` [core] | `deleteJob(name, id(s)|attempt(s), { db? })` | Any state. |
| `restore` [internal] | `restore(name, id|id[], { db? })` | Not on PgBoss; Manager-only: active -> created without spending an attempt (clears started_on). Used for localGroupConcurrency excess and groupConcurrency give-back. |

`JobAttempt = { id, retryCount }`. Passing jobs (or attempts) instead of plain ids fences the call
to the fetched attempt (`plans.attemptPairs`): if the job has since been retried/reclaimed, it is
left alone and not counted. Mixing strings and objects in one array is rejected (manager.ts:2707-2724).
Plain ids are unfenced. `work()` always settles and touches by attempt.

### 1.5 Workers

| Method | Signature | Behavior |
|---|---|---|
| `work` [core] | `work(name, handler)` or `work(name, options: WorkOptions, handler): Promise<string>` | Returns the first spawned worker's id, which is also the `workId` shared by all `localConcurrency` workers of this call (manager.ts:1452, 1588-1597). Throws `Workers are disabled. pg-boss is stopped` after `stop()` (allowed before `start()`; workers then emit `error` per poll until started). Throws on invalid options (attorney.ts:437-494). Does not require the queue to exist (polls emit `error` until it does), except `transactional` paths that read it. |
| `offWork` [core] | `offWork(name, { id?: string, wait?: bool = true })` | Stops all workers on `name`, or those whose `id` or `workId` equals `options.id`. `wait:true` awaits current batches; `wait:false` registers the cleanup for `stop()` to await. Does not wait for an overrunning handler (3.8). Note: passing `{ id }` without `wait` makes `wait` undefined -> falsy -> does NOT wait (the default object `{wait:true}` only applies when no options are passed at all, manager.ts:1706). |
| `notifyWorker` [sec] | `notifyWorker(workerId): void` | Skips the current polling delay for that worker (Worker.notify). |
| `drain` [sec] | `drain(name?, { timeoutSeconds?: number > 0 }) : Promise<{processed, failed, timedOut}>` | Runs registered workers back to back until every covered worker's fetch, started after the last handled batch, comes back empty; then a flow pass, and another round if the pass resolved parents (manager.ts:1764-1904). Does not wait for deferred jobs/backoff retries. Workers keep polling afterwards. |
| `getWipData` [sec] | `getWipData({ includeInternal?: bool=false }): WipData[]` | sync snapshot of non-stopped workers. |

WorkOptions (attorney.ts:437-494, 806-837; manager.ts:1403-1421):

| Option | Type | Default | Valid | Meaning |
|---|---|---|---|---|
| batchSize | int | 1 | >=1 | jobs per fetch and per handler call |
| includeMetadata | bool | false | | full JobWithMetadata |
| minPriority / maxPriority | int | - | min<=max | fetch filter |
| pollingIntervalSeconds | number s | 2 | >=0.5 | base poll |
| notifyPollingIntervalSeconds | number s | max(30, pollingInterval) | >=0.5 and >= pollingIntervalSeconds | poll while NOTIFY active |
| burstWhenReadyExceeds | int | - | >=1 | burst trigger on cached readyCount |
| burstWhenBatchFull | bool | false | | burst trigger on full batch (ignored at batchSize 1) |
| localConcurrency | int | 1 | >=1 | number of independent worker loops in this process |
| localGroupConcurrency | int or {default, tiers} | - | ints >=1, each <= localConcurrency; exclusive with groupConcurrency | per-process per-group cap |
| groupConcurrency | int or {default, tiers} | - | ints >=1; exclusive with localGroupConcurrency | global per-group cap (DB) |
| heartbeatRefreshSeconds | number s | heartbeatSeconds/2 | >0 (docs say "< heartbeatSeconds" but **not enforced**, attorney.ts:799-804) | touch cadence |
| perJobResults | bool | false | not with transactional | handler returns JobResult[] |
| transactional | bool | false | needs `db.beginTransaction` | handler + completion in one tx |
| transactionTimeoutSeconds | int s | expireInSeconds + 5 (computed as maxExpiration*1000 + 5000 ms) | 0..2147483; only with transactional; required if a job's expireInSeconds > 86400 | DB-side tx bound; 0 = unbounded |
| priority / orderByCreatedOn | bool | | deprecated, ignored | |

Handler shapes (types.ts:1327-1388): `(jobs: Job<T>[]) => Promise<any>`;
transactional: `(jobs, tx: IDatabase) => Promise<any>`; perJobResults: must resolve `JobResult[]`
(`{id, status: 'completed'|'failed'|'deadletter', output?}`). The handler always receives an
**array**, even with batchSize 1.

Job shape handed to handlers (types.ts:1441-1455): `{ id, name, data, expireInSeconds,
heartbeatSeconds|null, retryCount, signal: AbortSignal, groupId?, groupTier? }` plus all metadata
with `includeMetadata` (types.ts:1457-1512).

### 1.6 Pub/sub

| Method | Signature | Notes |
|---|---|---|
| `subscribe` [sec] | `subscribe(event, queueName): Promise<void>` | Upsert of (event, name). Asserts both non-empty only (queue existence not checked here). |
| `unsubscribe` [sec] | `unsubscribe(event, queueName)` | |
| `publish` [sec] | `publish(event, data?, options?)` | 5.1 |
| `getSubscriptions` [niche] | `getSubscriptions(event?, { limit 1..100000=1000, after?: {event, name} })` | |

### 1.7 Inspection

| Method | Signature | Notes |
|---|---|---|
| `findJobs` [core] | `findJobs(name, { id?, key?: singletonKey, data?: object (top-level containment), queued?: bool=false, limit 1..100000 = 1000, after?: uuid, db? }): Promise<JobWithMetadata[]>` | oldest first; `after` must still exist, else throws (manager.ts:3696-3701). |
| `getJobById` [sec, deprecated] | `getJobById(name, id, { db? }): Promise<JobWithMetadata|null>` | |
| `getDependencies` / `getDependents` [niche] | `(name, id, { db?, limit, after?: {name,id} }): Promise<{name,id}[]>` | flow edges. |
| `getWipData` | see 1.5 | |
| `getInstances` [niche] | `getInstances({limit, after?: uuid}): Promise<Instance[]>` | Registrar. |
| `getWarnings` [niche] | `getWarnings({ type?, limit, after?: uuid })` | persisted warnings. |
| `getBamStatus` / `getBamEntries` [niche] | | async-migration status. |
| `previewRedrive` [sec] | 5.2 | |
| `isMaintaining` / `isBamWorking` / `isResolvingFlow` / `isCheckingSkew` / `isTimekeeping` [niche] | `(): boolean` | in-flight flags. |
| `getSpy` / `clearSpies` [sec for tests] | 5.4 | |

### 1.8 Ops

| Method | Notes |
|---|---|
| `supervise(name?, { reindex? })` [sec] | One maintenance pass now (expiry, heartbeat failure, retention, monitoring). Needed for scale-to-zero deployments. |
| `resolveFlow()` [sec] | One flow-resolution pass now. |
| `redrive(name, RedriveOptions)` [sec] | 5.2 |
| `getReindexCommands(opts)` [niche] | |
| Module exports [niche] | `getConstructionPlans`, `getMigrationPlans`, `getRollbackPlans`, `getUninstallPlans`, `getIndexBloatPlans`, `states`, `policies`, `events`, `addBins`, `percentile`, `TestClock`, `systemClock`, adapters `fromKnex/fromKysely/fromDrizzle/fromPrisma/fromPglite/fromBunSql` (index.ts:22-68, 819-951). |

List methods share `assertListLimit` (int 1..100000, default 1000) and `after` validation (uuid for
id-paged reads, row object for row-paged reads) (attorney.ts:725-759).

---------------------------------------------------------------------------------------------------

## 2. Queue options and send options

### 2.1 Queue options (createQueue / updateQueue)

Stored on the `queue` row with hard defaults at creation (plans.ts:117-126, 1110-1150).

| Option | Type | Default | Valid (attorney) | updateQueue | Meaning |
|---|---|---|---|---|---|
| policy | enum | `standard` | one of 6 | no (throws) | uniqueness rules (unique indexes over singletonKey per state set) |
| partition | bool | false | | no (throws) | dedicated job table |
| deadLetter | string | null | queue name, must exist, not self | yes, `null` clears | DLQ for terminal failures |
| retryLimit | int | 2 | int >= 0 | yes | retries after the first attempt (max runs = retryLimit+1) |
| retryDelay | int s | 0 | int >= 0 | yes | fixed delay, or backoff base |
| retryBackoff | bool | false | bool | yes | exponential with jitter; base `max(retryDelay,1)` |
| retryDelayMax | int s | null (no cap) | int >= 0, **only if retryBackoff === true in the same object** | yes, `null` clears | backoff cap |
| expireInSeconds | number s | 900 | >= 1, <= 1,209,600 (14 d) | yes | max active time per attempt; also the in-process handler timeout |
| retentionSeconds | number s | 1,209,600 (14 d) | >= 1 | yes | max time in created/retry, counted from startAfter |
| deleteAfterSeconds | int s | 604,800 (7 d) | >= 0 (0 = never delete) | yes | how long completed/failed/cancelled jobs are kept |
| heartbeatSeconds | int s | null (off) | int >= 10 or null | yes, `null` clears | heartbeat contract |
| warningQueueSize | int | 0 (= use instance threshold) | (queue-level not validated beyond SQL) | yes | backlog warning threshold |
| notify | bool | false | bool | yes | emit pg_notify on runnable inserts |

Caveat: `validateRetryConfig` requires `retryBackoff: true` in the *same* options object for
`retryDelayMax` (attorney.ts:790), so `updateQueue(q, { retryDelayMax: 60 })` alone fails even if
the queue already has backoff on.

### 2.2 Send options (send / sendAfter / sendThrottled / sendDebounced; JobInsert for insert/flow)

| Option | Type | Default | Valid | Inherits from queue? |
|---|---|---|---|---|
| id | uuid string | generated (`gen_random_uuid()` in SQL) | - | no |
| priority | int | 0 (higher runs first) | integer | no |
| startAfter | int seconds / string / Date | now | Date -> ISO; number > 0 -> seconds as interval string; string: ISO date-time without zone is pinned to UTC (attorney.ts:131-142), otherwise a Postgres interval (`'5 minutes'`, `'90'`). `0`/negative number -> ignored (now) | no |
| singletonKey | string | null | | no |
| singletonSeconds | int | - | | no (throttle slot width) |
| singletonNextSlot | bool | false | | no (debounce) |
| group | `{id: non-empty string, tier?: non-empty string}` | - | attorney.ts:262-269 | no |
| deadLetter | string | - | | **yes** (COALESCE job -> queue) |
| retryLimit, retryDelay, retryBackoff, retryDelayMax | as 2.1 | | as 2.1 | **yes** |
| expireInSeconds, retentionSeconds, deleteAfterSeconds | as 2.1 | | as 2.1 | **yes** |
| heartbeatSeconds | int >= 10 | | as 2.1 | **yes** |
| db | IDatabase | pool | | n/a |

Default resolution (plans.ts:3212-3241, `jobInsertValues`): each inheritable column is
`COALESCE(<job option>, <queue column>, <hard default>)` evaluated **in SQL at insert time** via
`LEFT JOIN queue q`. So:

- job option wins; else the queue's current setting; else the hard default (expire 900, retention 14 d,
  deletion 7 d, retryLimit 2, retryDelay 0, retryBackoff false; retryDelayMax / heartbeatSeconds /
  deadLetter stay null).
- There is **no constructor-level job default** in this version (the constructor only has
  instance-level `warningQueueSize`). The chain is effectively job -> queue -> built-in constant.
- The resolved values are copied onto the job row. Later `updateQueue` does not touch existing jobs;
  a DLQ copy and a redriven job take the destination queue's *current* config, not the original job's
  overrides.
- `policy` always comes from the queue.

---------------------------------------------------------------------------------------------------

## 3. Worker runtime

### 3.1 Structure

`work()` creates `localConcurrency` independent `Worker` objects (manager.ts:1588-1595). Each Worker
is one sequential async loop: fetch -> run handler on the whole batch -> settle -> wait -> repeat.
There is **no prefetch and no internal job queue**: a worker never fetches while its batch is being
handled. Max jobs in flight per `work()` call = `localConcurrency * batchSize`; max concurrent
handler invocations = `localConcurrency`. That is the entire backpressure mechanism.

Worker ids: every worker gets `randomUUID()`; worker 0's id is returned and doubles as `workId` for
all of them (manager.ts:1452, 1590-1591). `offWork({id})` matches either.

### 3.2 The polling loop (worker.ts:80-140)

```
state = active
while !stopping:
    started = wallclock()                  // real time even under a TestClock
    fetchedCount = 0
    try:
        beenNotified = false               // reset BEFORE the fetch
        jobs = fetch()                     // Manager.#fetch with this worker's options
        lastFetchedOn = clock.now()
        fetchedCount = len(jobs)
        worker.jobs = jobs
        onFetch(jobs)                      // returns immediately if empty; else handles + settles the batch
        lastJobEndedOn = clock.now(); worker.jobs = []
    catch err:                             // fetch errors, settle errors that escaped, local-group restore errors
        lastError/lastErrorOn = ...
        err.message += " (Queue: <name>, Worker: <id>)"
        emit 'error' {...err, message, stack, queue, worker}   // manager.ts:1559-1561
    duration = wallclock() - started       // INCLUDES handler time
    interval = resolveInterval(fetchedCount)
    if !stopping && !beenNotified && interval - duration > 100ms:
        sleep(interval - duration)         // abortable by notify() / stop()
state = stopped
```

Consequences a port must keep:
- The interval is measured from the **start of the previous fetch**, not from its end. A handler
  that ran longer than the interval leads to an immediate refetch. Gaps < 100 ms are skipped.
- A notification that arrives at any time during the fetch or the handler (after `beenNotified` was
  reset) makes the loop skip the next sleep entirely.
- A failing fetch (DB down) is not retried faster: it emits `error` and sleeps the normal interval
  (fetchedCount stays 0, so no burst).

### 3.3 Interval selection (manager.ts:1456-1479, attorney.ts:806-837)

```
resolveInterval(lastFetchCount):
    full  = lastFetchCount >= batchSize
    burst = full && ((burstWhenReadyExceeds set && cachedReadyCount(queue) > burstWhenReadyExceeds)
                     || (burstWhenBatchFull && batchSize > 1))
    if burst: return 0
    if notifier.available && queueCache[name].notify: return notifyPollingInterval   // default 30s
    return pollingInterval                                                             // default 2s
```

`cachedReadyCount` comes from the queue cache (refreshed every `queueCacheIntervalSeconds`, counts
written by the monitor), so it lags. Re-evaluated every iteration, so `updateQueue(notify)` and the
listener coming up/down take effect without restarting workers.

### 3.4 How LISTEN/NOTIFY shortens the wait

- Producer side: when the queue has `notify: true` and the backend supports it, the insert statement
  wraps in a CTE that calls `pg_notify(channel, queueName)` once if any inserted row is runnable now
  (`start_after <= job_now()`), so the notify commits atomically with the insert, including inside a
  caller transaction (plans.ts:3330-3350). `update`, `flow`, `resumeQueue`, groupConcurrency give-back
  also notify. Future-dated and blocked jobs never notify.
- Listener side (notifier.ts, db.ts:192-340): one dedicated non-pooled connection runs
  `LISTEN "<channel>"` (channel derived per schema). Each notification payload is a queue name ->
  `manager.notifyQueue(name)` -> `worker.notify()` on every worker of that queue in this process, which
  sets `beenNotified` and aborts the sleep. NOTIFY is only a hint; the normal locking fetch decides.
- Health: every `notifyHeartbeatIntervalMs` (10 s) the listener runs
  `SELECT ... pg_listening_channels()` with a `notifyHeartbeatTimeoutMs` (5 s) timeout; failure or lost
  registration -> drop the connection, emit `error`, reconnect with backoff 1 s doubling to 30 s
  (tools.ts:187-189). After each successful (re)connect it calls `onReconnect` ->
  `forceFetchLnWorkers()` which wakes every worker on a notify-enabled queue once, to recover
  notifications missed during the outage.
- First-establish failure: Notifier emits (and persists) `warning` `listen_notify_unavailable` once
  per start and retries with the same backoff until established; emits `listening {attempts}` when it
  succeeds. While not established, `available` is false so workers use the base interval.
- Backend without LISTEN (`noListenNotify`, CockroachDB) or adapter without `listen`: warning (event
  only), polling only.

### 3.5 Handler result -> complete / fail (manager.ts:721-951)

Non-perJobResults, non-transactional:
1. Build per-batch AbortController `ac` and per-job claim controllers; `job.signal =
   AbortSignal.any([ac.signal, claim_i.signal])` (manager.ts:740-749).
2. Start heartbeat timer if any job has heartbeatSeconds (3.7).
3. `result = race(handler(jobs), timeout(max(expireInSeconds over batch), min 1 s))`
   (tools.ts:83-96). Timeout rejects with `Error("handler execution exceeded Ns")`.
4. Success: `complete(name, jobs, output)` where `output = result` **only if the batch has exactly
   one job**, else nothing is stored (manager.ts:881). Completion is fenced by attempt and retried on
   connection errors (3.9).
5. Throw / reject / timeout: `fail(name, jobs, err)` for **all jobs of the batch** (fenced, retried on
   connection errors). The handler error is NOT emitted as an `error` event; it only lands in the
   job's `output`. Retry vs terminal failure vs DLQ is decided in SQL by retry_count vs retry_limit.
6. If `fail()`/`complete()` itself throws after its retries, the exception escapes to the worker loop
   and is emitted as `error` (the jobs are then left active until expiry).

Output serialization (`mapCompletionDataArg`, manager.ts:2738-2746) used by complete and fail:
- `null`, `undefined`, or a function -> SQL NULL (no output).
- plain object (non-array) -> `serializeError(obj)` (the `serialize-error` package): for an `Error`
  produces `{ name, message, stack, ...own enumerable props (e.g. code), cause? }` recursively; for a
  plain object it is a JSON-safe deep copy.
- anything else (array, string, number, boolean) -> `{ value: <it> }`.
So a thrown `Error('boom')` becomes `{"name":"Error","message":"boom","stack":"..."}`; a handler that
returns `42` stores `{"value":42}`.

perJobResults (manager.ts:525-590): result must be an array, else the whole batch is failed with
`perJobResults handler must resolve with an array of job results`. Entries with an id from the batch
and a valid status are indexed (last one wins). Jobs with no valid entry are failed with
`Error('no disposition returned by handler')`. Completed jobs are settled in one statement
(`completeJobsWithOutputs`), failed in one (`failJobsByIdWithOutputs`), deadletter in one
(`deadLetterJobsByIdWithOutputs`, terminal + DLQ, skips retries). Each carries its own output and its
own `retryCount` fence. Throwing still fails the whole batch.

Handler abandoned by shutdown (failWip aborted `ac`): the abort *resolves* the race with `undefined`
(tools.ts:62-65), so the code then attempts `complete()`, which finds the jobs already failed by
failWip and affects 0. Transactional workers detect this via `worker.aborted` and roll back instead
(manager.ts:865-867).

Note: `ac` is also aborted on every normal completion (resolveWithinSeconds clears its timer through
the same controller), so `job.signal.aborted` is true after any handler returns. Harmless but
observable.

### 3.6 Group concurrency inside the worker

- `localGroupConcurrency` (manager.ts:369-422, 670-706, 1522-1554): in-memory `map[queue][groupId]
  activeCount`. Before each fetch, groups whose count >= max(default, tiers...) are passed as
  `ignoreGroups`. After the fetch, each job is admitted if `count < limit(tier)`; excess jobs are
  `restore()`d to `created` (no attempt spent) and removed from `worker.jobs`. Counts decrement when
  the batch settles, or when an abandoned overrunning handler finally settles. Validation: every
  limit <= localConcurrency.
- `groupConcurrency` (manager.ts:2620-2660): the fetch SQL limits by group; then, because concurrent
  fetches cannot see each other's uncommitted claims, it re-counts active jobs per group after commit
  and gives back (restore) the excess from the end of the batch. If everything was given back, it
  retries the fetch up to 3 attempts total with a random 0-50 ms pause (not when inside a caller
  `db`). Given-back jobs trigger a NOTIFY (if enabled) and a local `notifyQueue`. A `restore` that
  hits 23505 (policy index) is retried per id; refused ids stay claimed and run.

### 3.7 Heartbeats (manager.ts:734-792)

- Who: the worker process itself, during `#processJobs`, only when some job in the batch has
  `heartbeatSeconds` (job or inherited from queue). `fetch()` users must call `touch()` themselves.
- Cadence: `heartbeatRefreshSeconds ?? min(heartbeatSeconds over batch)/2` seconds, an interval
  timer on the configured clock. Minimum over the batch, because each job is judged against its own.
- Each tick: `touch(name, heldJobs)` fenced by attempt for jobs whose claim signal is not yet aborted.
  For every held job whose id is NOT in `touched.settled`, abort that job's claim signal with
  `job <id> is no longer active under this worker's claim` (it was completed/failed/cancelled/deleted
  elsewhere, by the handler itself, or expired/retried). Other jobs in the batch continue.
- A `touch` that throws (DB down) emits `error` and aborts nothing.
- Missed heartbeat: detected by the **supervisor** (boss.ts `failJobsByHeartbeat`, every monitor
  pass, default 60 s): an active job whose `heartbeat_on` is older than its `heartbeat_seconds` is
  failed with output `{ value: { message: 'job heartbeat timeout' } }` and follows normal retry/DLQ
  (manager.ts:2875-2878 shows the distributed twin; expiry analog `'job timed out'`). Detection
  latency = heartbeatSeconds + up to monitorIntervalSeconds.
- The heartbeat does not extend `expireInSeconds`.

### 3.8 Handler timeout and overrun

- Timeout = max `expireInSeconds` over the batch (min 1 s). On expiry the batch is failed, all
  signals abort, and the worker emits nothing yet.
- The timeout only stops *waiting*. If the handler promise is still pending after the batch was
  settled, `#awaitHandlerOverrun` (manager.ts:958-985) runs after the batch's telemetry span:
  sets `worker.jobs = []` (so wip shows count 0 and shutdown does not fail them again), emits
  `warning` `{type:'handler_overrun', instance, queue, jobs, expireInSeconds}`, records/persists it
  (first per queue immediately, then one aggregated row per queue per hour, manager.ts:991-1063), and
  **blocks the worker until the handler settles or the worker is stopped** (stopSignal). This keeps
  localConcurrency honest and stops the worker fetching the retry of its own still-running job.
- `offWork`/`stop` end that wait but cannot stop the handler; local group slots of an abandoned
  handler are only released when it settles.
- The supervisor independently fails jobs past `expireInSeconds` (`'job timed out'`), covering dead
  processes.

### 3.9 Settle retries and attempt fencing

`#settleRetrying` (manager.ts:506-516): complete/fail run by the worker are retried after 250 ms and
1000 ms (2 retries) when `isConnectionError(err)` (tools.ts:149-183: SQLSTATE class 08, 57P01-03,
ECONNRESET, etc., or "Connection terminated"). Safe because each run is fenced to the fetched attempt.
A transactional completion is not retried (its writes were on the dead connection).

### 3.10 Shutdown: offWork and stop

`offWork(name, {id?, wait})` (manager.ts:1706-1741): for each matching worker, `Worker.stop()`
(set `stopping`, abort stopSignal, abort the sleep, await the loop promise, which includes the
in-flight batch), then remove it. `wait:true` awaits; otherwise the cleanup is tracked for stop().

`stop({close=true, graceful=true, timeout=30000ms})` (index.ts:339-460, manager.ts:1334-1392):
1. Cancel a start retry wait; await an in-flight start.
2. Stop notifier, then `manager.stop()`: clear intervals, `offWork(name, {wait:false})` for every
   user queue (workers stop fetching; current batches continue), flush overrun tallies. Then stop
   timekeeper, boss, navigator, bam (bam bounded by `timeout` if graceful, else immediately).
3. graceful: wait for all worker cleanups OR `timeout` ms (real time), whichever first.
   not graceful: skip the wait.
4. `failWip()`: mark every worker `graceExpired` (a claim that lands later throws
   `pg-boss shut down before the handler started` and is failed), then for each worker with jobs in
   hand: `fail(name, jobs, 'pg-boss shut down while active')` (fenced; stored as
   `{value:'pg-boss shut down while active'}`), then abort its batch AbortController so handlers see
   `signal.aborted`. A failing fail emits `error` (and swallows a throw from emit).
5. `settleCleanups()` again, **unbounded**: waits for every worker loop to exit (abort resolves the
   handler race, so non-overrunning loops exit promptly; overrun waits end via stopSignal). Can make
   stop exceed `timeout`.
6. Registrar stop, detach TestClock, close pool if `close`, mark stopped, emit `stopped`.

So: in-flight jobs get up to `timeout` to finish naturally; after that they are failed (spending an
attempt, going to retry if any remain) and their signals are aborted; handlers that ignore the signal
keep running in the background but their later complete affects nothing.

### 3.11 drain() (manager.ts:1747-1904)

Bookkeeping: a global epoch increments when a drain starts and after every batch handled while any
drain is open; each worker's fetch records the epoch it began in; an empty fetch marks the worker
idle for that epoch; a drain round closes when all covered, non-stopping workers are idle in the
current epoch. Starting a round and each handled batch calls `notify()` on every covered worker
(so they skip their poll delay). Batches are counted into every open drain covering the queue if
they started before the drain closed. After a round that processed jobs, `navigator.resolveNow()`;
if it resolved >0 parents, run another round. `timeoutSeconds` closes the round early with
`timedOut: true` and does not wait for running batches.

### 3.12 Events from the worker runtime

- `error`: fetch failures, settle failures that escaped retries, heartbeat touch failures, failWip
  fail failures, queue-cache refresh failures (only on the interval, manager.ts:1245-1254).
- `warning`: `handler_overrun`, `transactional_pool_headroom` (work() time), `transaction_timeout_probe`.
- `wip`: `WipData[]` at most every 2 s: at batch start/end if >2 s since last emit (manager.ts:1671-1680),
  and from a 2 s interval when some worker holds jobs (manager.ts:1229-1240). Excludes internal queues.

---------------------------------------------------------------------------------------------------

## 4. Transaction integration

### 4.1 The `db` option (caller-owned transaction)

`IDatabase` (types.ts:22-61) is the whole abstraction: `executeSql(text, values?) -> {rows}`,
optional `listen`, `beginTransaction`, `setSessionStatements`, `poolCounts`. Any method that accepts
`{ db }` runs its statement(s) on that object instead of the pool (`assertDb`, manager.ts:3747-3757):
`send/sendAfter/sendThrottled/sendDebounced` (via options), `insert`, `update`, `upsert`, `flow`,
`publish` (subscription lookup and each send), `fetch`, `complete`, `fail`, `touch`, `cancel`,
`resume`, `retry`, `deleteJob`, `findJobs`, `getJobById`, `getDependencies/Dependents`,
`redrive/previewRedrive`, `schedule/unschedule`.

Rules that matter for the port:
- pg-boss never issues BEGIN/COMMIT on a caller db. Multi-statement operations that pg-boss would
  normally wrap (`ensureTransaction`, manager.ts:2794-2800) run inline on the caller's db; `flow()`
  joins statements with `;` and relies on the caller's transaction for atomicity (manager.ts:2522-2525).
- Errors inside a caller transaction are never "recovered" by pg-boss (no 40001 retry in upsert, no
  groupConcurrency refetch, `QUEUE_NOT_FOUND` code not set so `publish` reports it, retained-count
  bookkeeping skipped).
- NOTIFY commits with the caller's transaction.
- With the default partitioned layout, a missing queue in a caller tx may only surface at COMMIT as
  a FK violation (deferred constraint).
- `complete({db})`: caller must check `affected` before committing.
- ORM adapters (src/adapters/*) just translate `$n` placeholders and result shapes:
  knex `?` placeholders with literal `?` escaped, kysely `executeQuery`, prisma `$queryRawUnsafe`,
  drizzle `sql` tag. Kysely/Prisma cannot be the constructor `db` because they mishandle multi-statement
  texts.

Go equivalent: define
```go
type Querier interface { // satisfied by *pgxpool.Pool, *pgx.Conn, pgx.Tx
    Exec(ctx, sql string, args ...any) (pgconn.CommandTag, error)
    Query(ctx, sql string, args ...any) (pgx.Rows, error)
    QueryRow(ctx, sql string, args ...any) pgx.Row
}
```
and an option `WithTx(q Querier)` / field `DB Querier` on every per-call options struct. Avoid
multi-statement texts in the port (pgx extended protocol rejects them) so any `pgx.Tx` works; that
removes the "adapter must return every statement's rows" requirement. A `database/sql` shim
(`*sql.Tx`) is a second, optional adapter.

### 4.2 Transactional workers (pg-boss-owned transaction)

Requires `db.beginTransaction()` returning `{db, commit, rollback}` (types.ts:75-89; built-in at
db.ts:351-435). Flow per batch (manager.ts:811-933):
1. Claim happens outside the transaction (normal fetch), so jobs are visibly active, heartbeats and
   expiry keep working.
2. Reject if the backend has `noTransactionalHeartbeat` and any job has heartbeat; reject if a job's
   expireInSeconds > 86400 without `transactionTimeoutSeconds`.
3. Probe once per process (memoized; 60 s cooldown on failure) which GUC bounds a transaction:
   `transaction_timeout` (PG17+) else `idle_in_transaction_session_timeout`.
4. `BEGIN` on a dedicated pooled connection; first statement sets the GUC LOCAL to
   `LEAST(timeoutMs, existing non-zero setting)` (never widens an existing bound).
5. Handler gets `(jobs, tx)`. Settles the handler performs through `tx` (complete/fail/cancel/deleteJob
   with `{db: tx}`) are recorded per transaction and auto-fenced to the batch's attempts.
6. pg-boss runs `complete(jobs, output, {db: tx})`; if `affected + handlerSettled < len(jobs)` the claim
   was lost -> throw -> rollback (no duplicate side effects).
7. `COMMIT`. On any throw: `ROLLBACK` (bounded to 5 s, else drop the connection), then `fail()` on a
   pooled connection. If the error is 25P02, the message is extended to explain the handler swallowed
   a SQL error.
8. Warn at `work()` time if transactional workers would pin >= pool max connections.

Go: `pool.Begin(ctx)` -> `pgx.Tx`; handler signature `func(ctx, jobs []Job[T], tx pgx.Tx) error`;
use `SET LOCAL`-equivalent via `set_config(..., true)`; context deadline gives the in-process bound.

---------------------------------------------------------------------------------------------------

## 5. Pub/sub, dead letter + redrive, flows, spy, throttling

### 5.1 Pub/sub (manager.ts:1933-1985)

`subscribe(event, queue)` stores a (event, name) row. `publish(event, data, options)` reads all
subscribed queue names (on `options.db` if given) and runs `send(name, data, options)` for each **in
parallel, independently** (`Promise.allSettled`). Sends whose queue was deleted (QUEUE_NOT_FOUND code,
only set when pg-boss owns the connection) are skipped silently. Any other failures -> one
`AggregateError` listing `queue: message` after all sends settle; successful sends stay committed
(not atomic unless a caller tx is passed). No subscribers -> no-op.

```
subscribe('user.signed-up', 'email-welcome'); subscribe('user.signed-up', 'crm-sync')
publish('user.signed-up', {userId: 1})   // one job in each queue; two ids discarded (returns void)
```
Note the `options` (including `id`) are shared by all sends: a fixed `id` would collide.

### 5.2 Dead letter and redrive

- When `fail` lands a job in terminal `failed` (retries exhausted, or perJobResults `deadletter`, or
  expiry/heartbeat failure with no retries left) and the job's `dead_letter` is set, a new job is
  inserted into the DLQ queue in the same statement: same `data`, `priority`, `singletonKey`, group;
  the DLQ queue's retry/expiry/retention/policy; `output` empty; provenance `sourceName` (original
  queue), `sourceId` (original job id), `sourceCreatedOn`, `sourceRetryCount`, `sourceOutput`
  (original output, e.g. the error), `sourceRootId` (first job id in the chain, preserved forever).
  Example: queue `orders` (retryLimit 2, deadLetter `orders-dlq`) -> 3 failed runs -> `orders` job
  `failed`, new `orders-dlq` job `created` with `sourceName: 'orders'`.
- `redrive(dlqName, { destination?, sourceName?, data?, createdBefore?: Date, ids?: string[] non-empty,
  limit?: int >= 1 = 1000, db? }): Promise<number>` moves created/retry DLQ jobs, oldest first, back to
  `sourceName` (or `destination`) as fresh jobs (new id, retry count 0, output cleared, destination
  queue's current config, priority/singletonKey/group kept, `sourceRootId` kept), deletes them from the
  DLQ, and re-points flow dependency rows. Jobs with no source and no destination, or whose source
  queue is gone, stay. A copy refused by the destination's policy (short/stately/exclusive singleton
  key taken) is marked `failed` in the DLQ with output `{reason:'redrive_conflict', destination,
  policy, singletonKey, message}`. Returns count moved (can be 0 while candidates remain).
- `previewRedrive(dlqName, same filters, limit 1..100000=1000)` -> `{ total, destinations: [{name,
  count}] sorted desc, unroutable }`, read-only.

### 5.3 Flows (job dependencies) (manager.ts:2422-2534, attorney.ts:271-367)

Validation: array of >= 2 jobs; unique non-empty `ref`; valid `name`; at least one job with
`dependsOn`; no self-dependency; every dep ref exists; acyclic (Kahn's algorithm; error names the
cycle). Each job's `options` validated like `send` (`Omit<JobInsert,'data'>`).

Insert: ids pre-generated client-side (`options.id` or uuid). Children get `blocked=true`,
`pendingDependencies = count(unique deps)`; parents get `blocking=true`. Per queue one guarded insert
(a skipped row aborts the whole flow with `one or more jobs could not be created...`), optional NOTIFY,
then one dependency insert. All in one transaction (`plans.transaction`) unless `db` given.

Unblocking is asynchronous: the Navigator (every `flowIntervalSeconds`, default 5 s, when supervise
is on; or `resolveFlow()`) decrements children of completed blocking parents and unblocks those at 0,
emitting `flow {table, resolved}`. A child's `startAfter` is moved up to the unblock time if earlier.
A parent that fails or is cancelled leaves children blocked forever (until cancelled/failed manually,
or the parent is redriven from a DLQ and completes).

```
flow([{ref:'a', name:'extract'}, {ref:'b', name:'extract'},
      {ref:'c', name:'load', dependsOn:['a','b']}])  // -> {a: id1, b: id2, c: id3}; c runs after a and b complete
```

### 5.4 Spy testing helper (spy.ts, manager.ts:350-500)

Enabled only by `__test__enableSpies` (else `getSpy` throws). `getSpy(queue)` returns a per-queue
`JobSpy` storing snapshots keyed `id:state` with states `created | active | completed | failed`.
Recorded transitions:
- `created`: `send`/`sendAfter`/... (`createJob`), `insert` (forces ids client-side so they can be
  attributed), `upsert` when it inserted, scheduled jobs.
- `active`: only when a **work()** worker starts a batch (`onFetch`), not on `fetch()`.
- `completed`: after a worker completes; output = handler result for single-job batches. If
  `affected < len(jobs)` it re-reads each job and records its real state.
- `failed`: after a worker fails a batch, only for jobs whose persisted state is terminal `failed`
  (re-read via getJobById); a job going to `retry` is not recorded. perJobResults records directly.
- Not recorded: manual `complete()/fail()` calls, supervisor expiry, cancel.
`waitForJob(dataSelector, state)` / `waitForJobWithId(id, state)` resolve immediately if a matching
snapshot exists, else register a waiter resolved on the next matching `addJob`. No timeout, no
rejection; data and output are deep-cloned. `spy.clear()` / `clearSpies()` drop data and pending
waiters (pending promises then never resolve).

Go: `Spy[T]` with `WaitForJob(ctx, func(T) bool, state) (SpyJob[T], error)` so ctx gives the timeout.

### 5.5 Throttling, debouncing, rate/concurrency limits

- **Throttle** (`singletonSeconds`, `sendThrottled`): in SQL `singleton_on = epoch + secs *
  floor((now + offset)/secs)` (plans.ts:3222); a unique index on (name, singleton_on, coalesce(key))
  across every state except cancelled makes the second send in the same slot return `null`. Completed
  jobs keep holding their slot (so deleting jobs re-opens slots).
  `sendThrottled('sync', d, null, 60, 'user-1')` x2 within one minute -> id, null.
- **Debounce** (`singletonNextSlot`, `sendDebounced`) (manager.ts:2135-2152, 2536-2551): if the first
  insert returned nothing, insert again with `singletonOffset = secs` (next slot) and
  `startAfter = (secs - floor((now - slotStart)/1000)) || 1`, plus 1 if secs > 1, where
  `now = clock.now() + timekeeper.clockSkew` (DB clock offset). If the next slot is also taken ->
  `null`. Net effect: at most one job per slot, the overflow deferred to the start of the next slot.
- **Queue policies** for uniqueness by singletonKey per state (short/singleton/stately/exclusive/
  key_strict_fifo): violations make `send` return `null` and fetch skip jobs that cannot become active.
- **Concurrency limits**: `localConcurrency`, `localGroupConcurrency`, `groupConcurrency` (3.6),
  `minPriority/maxPriority` to reserve workers.
- There is no token-bucket / jobs-per-second rate limiter.

---------------------------------------------------------------------------------------------------

## 6. Events

All emitted on the PgBoss instance (types.ts:3-20, 1936-1944):

| Event | Payload | When |
|---|---|---|
| `error` | `Error` or plain object `{...err, message, stack, queue?, worker?}` | Worker loop errors (fetch, settle that escaped retries) with ` (Queue: q, Worker: id)` appended to message; heartbeat touch failures; queue-cache refresh failures (interval only); failWip fail failure; supervisor/maintenance/cron/bam/flow pass errors; pool `error` and LISTEN connection drops (built-in Db, db.ts:64, 237); persisted-warning write failures; retained-count update failures. Node crashes the process if `error` has no listener; pg-boss guards a few emits against that. |
| `warning` | `{ message, data: { type, ... } }` | Health and config warnings. Persistable types: `slow_query, queue_backlog, queue_paused, clock_skew, listen_notify_unavailable (listener failed), index_bloat, xmin_horizon, autovacuum_disabled, monitor_backoff, handler_overrun, invalid_schedule`. Event-only: `listen_notify_unavailable (unsupported), transactional_pool_headroom, transaction_timeout_probe, start_retry, schema_newer`, YugabyteDB detection (docs/api/events.md:73-103). |
| `wip` | `WipData[]` `{id, workId, name, options, state, count, createdOn, lastFetchedOn, lastJobStartedOn, lastJobEndedOn, lastJobDuration, lastError, lastErrorOn}` (epoch ms) | At most every 2 s while workers hold jobs (3.12). |
| `stopped` | none | End of `stop()`. Not re-emitted by a later closing `stop()`. |
| `listening` | `{ attempts }` | LISTEN established (first time per start or after first-establish retries). Not on later self-healing reconnects. |
| `bam` | `{id, name, status, queue?, table, error?, commandSha256?}` | Async migration command status change. |
| `flow` | `{table, resolved}` | Flow resolver unblocked children. |

---------------------------------------------------------------------------------------------------

## 7. Error handling philosophy

Thrown / rejected to the caller:
- All argument/option validation (AssertionError) - synchronously inside the async method, so as a
  rejected promise. Constructor validation throws synchronously.
- Queue missing: `Queue X does not exist` (code `PGBOSS_QUEUE_NOT_FOUND` when on pg-boss's own
  connection). Insert-time FK on a queue deleted elsewhere is rewritten to the same message and evicts
  the cache entry; `undefinedTable`/`checkViolation` re-read queues (manager.ts:1285-1319).
- DLQ FK violation -> `Dead letter queue X does not exist`.
- Insert guard (division_by_zero from flow/guarded inserts) -> `one or more jobs could not be created.
  This usually means a job id was duplicated...` with `cause` (manager.ts:234-241).
- `key_strict_fifo` without singletonKey; `getBlockedKeys` on other policies; `updateQueue` of policy/
  partition; DLQ in use on deleteQueue; partitioned deleteQueue lock timeout.
- `publish` -> AggregateError.
- Any DB error from direct API calls (send, fetch, complete, ...) is passed through unchanged.
- `Database not opened` assertion before start / after stop with close.
- `work()` after stop.

NOT thrown, reported in return values:
- `send` -> `null` on dedupe/throttle/policy conflict.
- `complete/fail/cancel/deleteJob/touch/resume/retry` -> `affected < requested` for jobs not in an
  eligible state, unknown ids, lapsed claims.
- `update` -> `updated: 0`; `insert` -> fewer ids / null.

Emitted as `error` events, never thrown (background paths):
- Worker fetch failures (each poll), settle failures, heartbeat failures, cache refresh, maintenance,
  cron, flow, bam, LISTEN drops, warning persistence failures, failWip failures.

Swallowed and retried:
- Worker settles on connection errors: 2 retries (250 ms, 1000 ms), fenced.
- Fetch 23505 treated as empty.
- groupConcurrency all-given-back fetch: up to 3 attempts.
- upsert 40001 (pg-boss-owned tx): up to 3 attempts.
- LISTEN establish/reconnect: forever with 1-30 s backoff.
- Transaction timeout probe: 60 s cooldown.
- start(): only with `attempts > 1`.
- Handler errors: never rethrown; converted to job failure (output) and the job's retry policy.

---------------------------------------------------------------------------------------------------

## 8. Node-isms and Go equivalents

| Node construct | Why it exists | Go port |
|---|---|---|
| EventEmitter (`error`, `warning`, `wip`, ...) with promotion from components | Node's async notification idiom; `error` without listener kills the process | Pluggable hooks: `Options.OnError func(error)`, `OnWarning func(Warning)`, `OnWIP`, or one `Events chan Event` (non-blocking send, drop on full). Default `OnError` = `slog`. No crash semantics. |
| `AbortController` / `job.signal` (batch + per-job claim) | cooperative cancellation | `context.Context` per job: `jobCtx, cancel := context.WithCancelCause(batchCtx)`; batch ctx gets `WithTimeout(expireInSeconds)`; heartbeat loss -> `cancel(ErrClaimLost)`; shutdown -> cancel batch ctx with `ErrShutdown`. Handler `func(ctx, []Job[T]) error`. |
| `resolveWithinSeconds` race (cannot kill a promise) | JS cannot preempt | Same limitation: goroutines cannot be killed. Keep the overrun rule: after timeout fail the jobs, cancel ctx, and keep the worker slot occupied until the handler goroutine returns (wait on a done channel or worker stop). |
| N `Worker` loops for `localConcurrency`, single-threaded batches | event loop | N goroutines each running the fetch->handle->sleep loop; same no-prefetch semantics. Sleep = `select { case <-timer.C: case <-notifyCh: case <-stopCh: }` with `notifyCh` a buffered(1) channel (the `beenNotified` flag). |
| `Promise.allSettled` in publish / offWork | | `errgroup` without cancel, or WaitGroup + `errors.Join`. |
| `db` adapters for Knex/Kysely/Prisma/Drizzle, `IDatabase.executeSql` | ORM ecosystem, `$n` translation, multi-statement texts | One `Querier` interface (pgx Pool/Conn/Tx); avoid multi-statement SQL. Optional `database/sql` adapter. |
| `beginTransaction()` handle settled from another frame | promise flow | `pgx.Tx` from `pool.Begin(ctx)`; `defer tx.Rollback(ctx)` with a bounded ctx. |
| `WeakMap` keyed by tx for handler-settle tracking | can't attach state to adapters | Pass a wrapper `*TxHandle` (embeds pgx.Tx + claim map) to the handler, or detect via `context.Value`. |
| Generics only at the type level (`Job<T>`, `WorkHandlerFor`) | TS conditional types pick handler shapes | Real generics: `Work[T any](b *Boss, q string, opts WorkOptions, h Handler[T])`, separate `WorkTx[T]` and `WorkPerJob[T]` registration functions instead of option-driven handler types. JSON decode `data` into T at fetch. |
| `Clock` interface + `TestClock` + activity tracking | fake timers for tests | `Clock` interface (Now, NewTimer, NewTicker) e.g. a small internal clock or `benbjohnson/clock`; DB-side fake time is a separate feature (job_now override) - consider deferring. |
| `serialize-error` output shape | JSON of Error | Define `{"name": fmt.Sprintf("%T"), "message": err.Error(), "stack"?: ...}`; keep `{value: x}` wrapping for non-objects for cross-language compatibility. |
| AssertionError vs other errors | start() retry classification | Sentinel `ErrInvalidConfig` / `errors.Is` checks. |
| Spies with never-rejecting promises | test helper | channel/ctx-based waiters. |

---------------------------------------------------------------------------------------------------

## Appendix: files read

Read fully: src/types.ts, src/index.ts, src/manager.ts, src/worker.ts, src/attorney.ts,
src/notifier.ts, src/claimTimer.ts, src/latency.ts, src/activity.ts, src/spy.ts, src/tools.ts,
src/warning.ts, docs/api/{jobs,workers,queues,pubsub,events,testing,adapters,utils}.md.
Read partially: src/db.ts (pool, listen, beginTransaction), docs/api/ops.md (start/stop/supervise),
docs/api/constructor.md (db, max, schema), docs/api/scheduling.md (intro, schedule()),
src/plans.ts (insertJobs, jobInsertValues, QUEUE_DEFAULTS, createQueue only), src/adapters/{knex,kysely,prisma}.ts,
src/boss.ts (grep only, for heartbeat/expiry ownership). Tests: grep of heartbeatTest and
handlerOverrunTest names only; no test needed to resolve an ambiguity beyond those.
Not read: src/timekeeper.ts, src/navigator.ts, src/registrar.ts, src/telemetry.ts, src/bam.ts,
src/contractor.ts (other areas); src/adapters/{drizzle,pglite,bun}.ts; concurrency*/workTest files.
