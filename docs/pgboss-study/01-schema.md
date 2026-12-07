# pg-boss 12.41.0: schema, storage design, install and migration

Source: pg-boss 12.41.0 (`package.json:3`), schema version **48** (`package.json:88`, `"pgboss": { "schema": 48 }`).
All paths are relative to the clone root. `${schema}` is the configured schema name (default `pgboss`, `src/plans.ts:28`), interpolated verbatim into SQL text (it may be given quoted, e.g. `'"My-Schema"'`).

Two install shapes exist, chosen by the backend profile:

- **Partitioned** (stock PostgreSQL, Citus, PGlite): `job` is `PARTITION BY LIST (name)`, with a DEFAULT partition `job_common` and optional per-queue partitions.
- **Non-partitioned** (`noTablePartitioning`, set for CockroachDB and YugabyteDB, `src/attorney.ts:44-90`): `job` is one plain table carrying all indexes; no `job_table_*` helper functions.

A Go v1 on plain PostgreSQL 13+ should treat the **partitioned** shape as "the" schema, but note in section 6 that the non-partitioned shape is a legitimate simplification.

---

## 1. Complete current schema (fresh install, plain PostgreSQL)

### 1.1 Install order (`src/plans.ts:185-240`)

`create()` emits, in this order, all inside ONE transaction holding the global advisory lock (section 3):

1. `CREATE SCHEMA IF NOT EXISTS ${schema}` (only when `createSchema`, default true for live start)
2. `CREATE TYPE ${schema}.job_state` (enum)
3. `CREATE FUNCTION ${schema}.job_now()`
4. tables `version`, `queue`, `schedule`, `subscription`, `bam`
5. functions `job_table_format`, `job_table_run`, `job_table_run_async` (partitioned only)
6. table `job` (partitioned parent), `ALTER TABLE job ADD PRIMARY KEY (name, id)`
7. `job_common` (LIKE job) + its PK, FKs, all indexes, CHECK, then `ATTACH PARTITION ... DEFAULT`
8. `warning` + `warning_i1`
9. `queue_stats` (partitioned by RANGE on captured_on) + `queue_stats_i1`, then today's and tomorrow's daily partitions
10. `job_dependency` + `job_dep_parent_idx`
11. `instance`
12. functions `create_queue`, `delete_queue`
13. `INSERT INTO ${schema}.version(version) VALUES ('48')`

Ordering constraints: the enum must precede `job`; `job_now()` must precede `create_queue` (its body names it); `job_table_format/run` must precede `job_common` (job_common's indexes are created by calling `job_table_run`); `queue` must precede the FKs. The version row is last, so "version table exists" implies a fully committed install.

### 1.2 Enum `job_state` (`src/plans.ts:276-289`)

```sql
CREATE TYPE ${schema}.job_state AS ENUM (
  'created',
  'retry',
  'active',
  'completed',
  'cancelled',
  'failed'
)
```

**Order is load-bearing** (comment at `plans.ts:277-278`, `plans.ts:5883-5885`). Queries and index predicates use ordinal comparisons:

| Predicate | Matches | Used by |
|---|---|---|
| `state < 'active'` | created, retry ("queued") | fetch index i11, i10, i17, deletion of unstarted jobs |
| `state <= 'active'` | created, retry, active | stately i3, exclusive i6 |
| `state > 'active'` | completed, cancelled, failed | `deleteStoredJobs` (`plans.ts:4314-4316`) |
| `state IN ('created','retry','active','failed')` | "live" | i14; failed counts as live (`plans.ts:128-133`) |
| `state IN ('completed','cancelled')` | "retained" | retained_count |

Go note: if you ever add a state you must append it in a position that keeps these comparisons true; enum values can only be added, never reordered, without a type rewrite.

Job state meaning: `created` = waiting; `retry` = waiting after a failure with retries left; `active` = fetched by a worker; `completed`; `cancelled`; `failed` = terminal failure (retries exhausted). `failed` is "live" for counts and blocks `key_strict_fifo` keys until handled.

### 1.3 Table `version` (`src/plans.ts:380-391`)

```sql
CREATE TABLE ${schema}.version (
  version int primary key,
  cron_on timestamp with time zone,
  bam_on timestamp with time zone,
  flow_on timestamp with time zone,
  reindex_on timestamp with time zone,
  monitor_backoff_on timestamp with time zone
)
```

Exactly one row. Columns:

| Column | Meaning |
|---|---|
| `version` | installed schema version (48). Read by `SELECT version from ${schema}.version` (`plans.ts:2564-2566`), written by `UPDATE ... SET version = 'N'` (`plans.ts:2568-2570`) |
| `cron_on` | last time an instance claimed the scheduler (cron) pass |
| `bam_on` | last time an instance claimed the BAM poll |
| `flow_on` | last time an instance claimed the flow/dependency resolver pass |
| `reindex_on` | last time an instance claimed the index-bloat reindex pass |
| `monitor_backoff_on` | a *deadline*, not a last-run stamp: no instance may start another queue-stats aggregate before it (protects autovacuum's xmin horizon) |

The `*_on` columns implement **cluster-wide interval claims** ("leader per interval" without a leader): every instance runs

```sql
UPDATE ${schema}.version
SET ${column} = ${schema}.job_now()
WHERE EXTRACT( EPOCH FROM (${schema}.job_now() - COALESCE(${column}, ${schema}.job_now() - interval '1 week') ) ) >= ${seconds}
RETURNING ${column} as claimed_on
```

(`plans.ts:1700-1707`). Whoever's UPDATE returns a row owns the interval; row lock serialization makes it exclusive. `>=` rather than `>` is deliberate for fake clocks (`plans.ts:1690-1695`). Runtime roles need `GRANT UPDATE (cron_on, flow_on, reindex_on, monitor_backoff_on)` (`docs/install.md`).

### 1.4 Table `queue` (`src/plans.ts:417-463`)

```sql
CREATE TABLE ${schema}.queue (
  name text NOT NULL,
  policy text NOT NULL,
  retry_limit int NOT NULL,
  retry_delay int NOT NULL,
  retry_backoff bool NOT NULL,
  retry_delay_max int,
  expire_seconds int NOT NULL,
  retention_seconds int NOT NULL,
  deletion_seconds int NOT NULL,
  dead_letter text REFERENCES ${schema}.queue (name) CHECK (dead_letter IS DISTINCT FROM name),
  partition bool NOT NULL,
  table_name text NOT NULL,
  deferred_count int NOT NULL default 0,
  blocked_count int NOT NULL default 0,
  queued_count int NOT NULL default 0,
  ready_count int NOT NULL default 0,
  warning_queued int NOT NULL default 0,
  active_count int NOT NULL default 0,
  failed_count int NOT NULL default 0,
  total_count int NOT NULL default 0,
  retained_count int,
  retained_on timestamp with time zone,
  created_delta int NOT NULL default 0,
  completed_delta int NOT NULL default 0,
  failed_delta int NOT NULL default 0,
  delta_on timestamp with time zone,
  delta_seconds int,
  wait_bins int[],
  run_bins int[],
  ready_oldest_seconds int,
  ready_history int[] NOT NULL default '{}',
  heartbeat_seconds int,
  notify bool NOT NULL DEFAULT false,
  paused_on timestamp with time zone,
  singletons_active text[],
  monitor_claim_on timestamp with time zone,
  monitor_on timestamp with time zone,
  maintain_on timestamp with time zone,
  created_on timestamp with time zone not null default now(),
  updated_on timestamp with time zone not null default now(),
  PRIMARY KEY (name)
)
```

Constraints (from manifest `src/schema.json:1437-1448`): `PRIMARY KEY (name)`, `FOREIGN KEY (dead_letter) REFERENCES queue(name)` (NO ACTION), `CHECK (dead_letter IS DISTINCT FROM name)`. Note `policy` has **no CHECK**; validity is enforced in TS.

Columns, grouped:

*Configuration (copied onto each job at insert as defaults, `plans.ts:3212-3241`):*
- `policy`: `standard | short | singleton | stately | exclusive | key_strict_fifo` (`plans.ts:60-67`).
- `retry_limit` (count), `retry_delay` (seconds), `retry_backoff` (exponential if true), `retry_delay_max` (seconds cap on backoff, nullable).
- `expire_seconds`: max time a job may stay `active` before it is failed as timed out.
- `retention_seconds`: how long a job may wait un-started; job.`keep_until = start_after + retention_seconds`.
- `deletion_seconds`: how long a completed/cancelled/failed job is kept after `completed_on` before deletion; `0` = never delete (`plans.ts:4299-4306`).
- `dead_letter`: queue that terminally failed jobs are copied to.
- `heartbeat_seconds`: default job heartbeat interval; null = heartbeats off.
- `warning_queued`: `warningQueueSize` threshold for the `queue_backlog` warning; 0 = off.
- `notify`: when true, inserts `pg_notify` a channel so LISTENing workers wake (`plans.ts:1310-1318`).
- `paused_on`: set by `pauseQueue()`; fetch reads it live (`plans.ts:413-415`).

*Storage routing:*
- `partition`: queue has its own partition table.
- `table_name`: physical table that holds this queue's rows: `'job_common'` (shared default partition), `'j' || encode(sha224(name::bytea),'hex')` (own partition, 57 chars), or `'job'` in the non-partitioned shape. **DML writes straight into `${schema}.${table_name}`, not through the parent** (`plans.ts:3312`), and the TS keeps a queue cache of name to table.

*Monitor-cached gauges (written by the monitor pass, read by dashboards/`getQueueStats`):*
`deferred_count` (start_after in future), `blocked_count` (flow-blocked), `queued_count` (created+retry), `ready_count` (queued and due), `active_count`, `failed_count`, `total_count` (live + retained), `retained_count`/`retained_on` (completed+cancelled jobs counted up to `retained_on`; null until first maintenance pass), `created_delta`/`completed_delta`/`failed_delta` + `delta_on`/`delta_seconds` (throughput over the window between passes), `wait_bins`/`run_bins` (latency histograms, `LATENCY_SLOTS = 48` slots, `plans.ts:4795-4797`), `ready_oldest_seconds`, `ready_history` (rolling ready counts, `READY_HISTORY_SIZE = 60`, `plans.ts:5038`), `singletons_active` (active singleton keys seen by the last pass).

*Per-queue interval claims (same pattern as version.*_on, but row-per-queue, locked `ORDER BY name FOR NO KEY UPDATE [SKIP LOCKED]` to avoid deadlocks, `plans.ts:1731-1741`):*
- `monitor_claim_on`: claim of a monitor pass; `monitor_on`: when counts were actually written (only the aggregate stamps it) (`plans.ts:393-397`).
- `maintain_on`: claim of the maintenance (deletion/retention) pass (`plans.ts:1620-1622`), released on unfinished passes (`plans.ts:1628-1646`).

`created_on`/`updated_on`: column defaults are `now()` but every pg-boss write names `job_now()` explicitly (see 2.1).

### 1.5 Table `job` (`src/plans.ts:960-1014`)

```sql
CREATE TABLE ${schema}.job (
  id uuid not null default gen_random_uuid(),
  name text not null,
  priority integer not null default(0),
  data jsonb,
  state ${schema}.job_state not null default 'created',
  retry_limit integer not null default 2,
  retry_count integer not null default 0,
  retry_delay integer not null default 0,
  retry_backoff boolean not null default false,
  retry_delay_max integer,
  expire_seconds int not null default 900,
  deletion_seconds int not null default 604800,
  singleton_key text,
  singleton_on timestamp without time zone,
  group_id text,
  group_tier text,
  start_after timestamp with time zone not null default now(),
  created_on timestamp with time zone not null default now(),
  started_on timestamp with time zone,
  completed_on timestamp with time zone,
  keep_until timestamp with time zone NOT NULL default now() + interval '1209600',
  output jsonb,
  dead_letter text,
  policy text,
  heartbeat_on timestamp with time zone,
  heartbeat_seconds int,
  blocked boolean not null default false,
  blocking boolean not null default false,
  pending_dependencies int not null default 0,
  source_name text,
  source_id uuid,
  source_created_on timestamp with time zone,
  source_retry_count int,
  source_output jsonb,
  source_root_id uuid,
  trace_context jsonb,
  upsert_by_key bool
) PARTITION BY LIST (name)
```

(The TS interpolates `QUEUE_DEFAULTS`, `plans.ts:117-126`: 2, 0, false, 900, 604800, and `interval '1209600'` which Postgres reads as 1209600 seconds = 14 days. I substituted the literal values above.) Followed by:

```sql
ALTER TABLE ${schema}.job ADD PRIMARY KEY (name, id)
```

(`plans.ts:1369-1371`). PK includes `name` because a partitioned table's unique keys must include the partition key. **Consequence: every job lookup must supply `name` (queue) together with `id`**; the public API always does.

Column meanings:

| Column | Meaning |
|---|---|
| `id` | job uuid (client may supply) |
| `name` | queue name; partition key |
| `priority` | higher runs first (fetch orders `priority DESC, created_on`) |
| `data` | payload |
| `state` | see enum |
| `retry_limit/count/delay/backoff/delay_max` | retry policy (copied from queue at insert) and attempts used |
| `expire_seconds` | active timeout |
| `deletion_seconds` | post-completion retention |
| `singleton_key` | key for singleton/stately/exclusive/short/key_strict_fifo policies and throttling |
| `singleton_on` | throttle slot: `'epoch' + singletonSeconds * floor(epoch(now)+offset / singletonSeconds)` (`plans.ts:3220-3224`). **timestamp WITHOUT time zone**, deliberate (a slot label, not an instant) |
| `group_id`, `group_tier` | group-concurrency limiting (tier selects a per-tier limit) |
| `start_after` | not fetchable before this time |
| `created_on`, `started_on`, `completed_on` | lifecycle stamps (`completed_on` is also set for failed/cancelled) |
| `keep_until` | `start_after + retention_seconds`; a job still queued after it is deleted; moved together with start_after on retry (`plans.ts:3564-3569`) |
| `output` | handler result or error |
| `dead_letter` | DLQ name copied from queue/send option |
| `policy` | copied from queue at insert so partial unique indexes can gate on it |
| `heartbeat_on`, `heartbeat_seconds` | worker heartbeat; missed beat fails the job |
| `blocked`, `blocking`, `pending_dependencies` | flows (job dependencies): `blocked` child waits for parents; `blocking` parent has dependents; counter of unfinished parents |
| `source_*` | dead-letter provenance: original queue, id, created_on, retry_count, output; `source_root_id` = first job in a DLQ/redrive chain |
| `trace_context` | OpenTelemetry propagation |
| `upsert_by_key` | set only by `upsert()` inserts so i13 enforces one waiting job per key |

Docs `docs/sql/job-table.md` show an older, incomplete DDL; trust the code.

### 1.6 `job_common` default partition (`src/plans.ts:1050-1077`)

```sql
CREATE TABLE ${schema}.job_common (LIKE ${schema}.job INCLUDING GENERATED INCLUDING DEFAULTS);

SELECT ${schema}.job_table_run($cmd$ALTER TABLE ${schema}.job ADD PRIMARY KEY (name, id)$cmd$, 'job_common');
SELECT ${schema}.job_table_run($cmd$<q_fkey>$cmd$, 'job_common');
SELECT ${schema}.job_table_run($cmd$<dlq_fkey>$cmd$, 'job_common');
SELECT ${schema}.job_table_run($cmd$<job_i1>$cmd$, 'job_common');
... i2, i3, i6, i8, i10, key_strict_fifo CHECK, i4, i11, i7, i9, i12, i13, i14, i15, i16, i17 ...
ALTER TABLE ${schema}.job ATTACH PARTITION ${schema}.job_common DEFAULT;
```

Each `<...>` is the builder text from 1.7, rewritten by `job_table_format` so `${schema}.job` becomes `${schema}.job_common` and `job_iN` becomes `job_common_iN`. `job_common` carries **all** policy indexes (it holds every non-partitioned queue's rows). The rows/indexes are built on the plain table before ATTACH; ATTACH then adopts `job_common_pkey` into the parent's partitioned PK index.

### 1.7 Job indexes and constraints (`src/plans.ts:1369-1509`)

Builders are written against `${schema}.job` / `job_iN` and rewritten per physical table. Final names: `job_common_iN` on job_common, `j<hash>_iN` on a queue partition, `job_iN` in the non-partitioned shape. **i5 is retired (replaced by i11 in v40); the number is not reused** (`plans.ts:5835-5839`).

Constraints:

```sql
ALTER TABLE ${schema}.job ADD CONSTRAINT q_fkey FOREIGN KEY (name) REFERENCES ${schema}.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED
ALTER TABLE ${schema}.job ADD CONSTRAINT dlq_fkey FOREIGN KEY (dead_letter) REFERENCES ${schema}.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED
ALTER TABLE ${schema}.job ADD CONSTRAINT job_key_strict_fifo_singleton_key_check CHECK (NOT (policy = 'key_strict_fifo' AND singleton_key IS NULL))
```

FKs and the CHECK live on each **physical** table (job_common, each partition), never on the partitioned parent. On stock Postgres both FKs are `DEFERRABLE INITIALLY DEFERRED` in both shapes (`plans.ts:1373-1381`; the parameter is misleadingly named `noPartitioning` but receives `noDeferrableConstraints`, which is false on Postgres; manifest `schema.json:1414-1419`). Inserting a job into a queue row takes a KEY SHARE lock on the queue row via the FK, which is why queue-row claims use `FOR NO KEY UPDATE` (`plans.ts:1737-1738`).

Indexes:

| Name | DDL | Purpose / query served |
|---|---|---|
| i1 | `CREATE UNIQUE INDEX job_i1 ON ${schema}.job (name, COALESCE(singleton_key, '')) WHERE state = 'created' AND policy = 'short'` | `short` policy: at most one *waiting* job per key (insert ON CONFLICT DO NOTHING drops duplicates) |
| i2 | `CREATE UNIQUE INDEX job_i2 ON ${schema}.job (name, COALESCE(singleton_key, '')) WHERE state = 'active' AND policy = 'singleton'` | `singleton`: at most one *active* job per key (enforced at fetch) |
| i3 | `CREATE UNIQUE INDEX job_i3 ON ${schema}.job (name, state, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'stately'` | `stately`: at most one job per state (created, retry, active) per key |
| i4 | `CREATE UNIQUE INDEX job_i4 ON ${schema}.job (name, singleton_on, COALESCE(singleton_key, '')) WHERE state <> 'cancelled' AND singleton_on IS NOT NULL` | throttle/debounce: one job per time slot per key (any policy) |
| i6 | `CREATE UNIQUE INDEX job_i6 ON ${schema}.job (name, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'exclusive'` | `exclusive`: one job per key across created+retry+active |
| i7 | `CREATE INDEX job_i7 ON ${schema}.job (name, group_id) WHERE state = 'active' AND group_id IS NOT NULL` | counting active jobs per group for group concurrency at fetch |
| i8 | `CREATE UNIQUE INDEX job_i8 ON ${schema}.job (name, singleton_key) WHERE state IN ('active', 'retry', 'failed') AND policy = 'key_strict_fifo'` | `key_strict_fifo`: a key is blocked while one of its jobs is active, retrying or failed |
| i9 | `CREATE INDEX job_i9 ON ${schema}.job (name, id) WHERE blocking AND state = 'completed'` | flow resolver: find completed blocking parents to release children (`plans.ts:1459-1465`) |
| i10 | `CREATE INDEX job_i10 ON ${schema}.job (name, singleton_key, state DESC, created_on, id) INCLUDE (start_after) WHERE state < 'active' AND NOT blocked AND policy = 'key_strict_fifo'` | key_strict_fifo fetch: DISTINCT ON head-per-key scan; `state DESC` puts retry before created; INCLUDE makes it index-only (`plans.ts:1435-1449`) |
| i11 | `CREATE INDEX job_i11 ON ${schema}.job (name, priority DESC, created_on, start_after) WHERE state < 'active' AND NOT blocked` | **the main fetch index**: matches `ORDER BY priority DESC, created_on`; `start_after` as trailing key so not-yet-due rows are filtered in-index; `id` deliberately not a key (random uuid bloats it) (`plans.ts:1399-1425`) |
| i12 | `CREATE INDEX job_i12 ON ${schema}.job (source_root_id) WHERE source_root_id IS NOT NULL` | DLQ lineage lookup across queues |
| i13 | `CREATE UNIQUE INDEX job_i13 ON ${schema}.job (name, singleton_key) WHERE state = 'created' AND upsert_by_key` | `upsert()`: concurrent upserts of a key converge on one job |
| i14 | `CREATE INDEX job_i14 ON ${schema}.job (name, state, blocked, start_after) WHERE state IN ('created', 'retry', 'active', 'failed')` | monitor gauges counted index-only over live jobs |
| i15 | `CREATE INDEX job_i15 ON ${schema}.job (name, created_on)` | created_delta windows, true-up recount, `findJobs` ordering |
| i16 | `CREATE INDEX job_i16 ON ${schema}.job (name, completed_on) WHERE completed_on IS NOT NULL` | completed/failed deltas, latency histograms, retained_count, deletion by completed_on |
| i17 | `CREATE INDEX job_i17 ON ${schema}.job (name, singleton_key, created_on) WHERE state < 'active' AND singleton_key IS NOT NULL` | `update()`/`upsert()` by singletonKey on queued jobs |

Policy-gated indexes (i1, i2, i3, i6, i8, i10 and the key_strict_fifo CHECK) exist on job_common/non-partitioned `job` all at once, but a per-queue partition gets **only its own policy's** (`plans.ts:1232-1244`, `plans.ts:5823-5839`). Base indexes on every physical job table: i4, i7, i9, i11, i12, i13, i14, i15, i16, i17 plus the PK and FKs.

Note there is no index on `job.dead_letter`; `getDeadLetterReferrer` scans (`plans.ts:1320-1331`).

### 1.8 Per-queue partitions (`partition: true`)

Created by `create_queue()` (section 2.3) only when the queue row was newly inserted and `options->>'partition' = 'true'`:

1. `CREATE TABLE ${schema}.j<sha224hex> (LIKE ${schema}.job INCLUDING DEFAULTS)`
2. PK, q_fkey, dlq_fkey, base indexes, policy indexes (via `job_table_format`)
3. `ALTER TABLE ... ADD CONSTRAINT cjc CHECK (name='<queue>')`
4. `ALTER TABLE ${schema}.job ATTACH PARTITION ... FOR VALUES IN ('<queue>')`

Building indexes before ATTACH avoids locking the parent during the index builds. The `cjc` CHECK lets ATTACH skip scanning the new partition for its partition constraint. (I believe ATTACH still has to verify the DEFAULT partition `job_common` holds no rows for that value, which is a scan under lock; the code does not comment on it. Open question.)

Dropped by `delete_queue()` with `DROP TABLE IF EXISTS` (section 2.4). Partitions are never created or dropped for any other reason. Table name is a hash so any queue name (up to the allowed charset) maps to a legal identifier under 63 bytes.

With `partition: false` (the default, `QUEUE_DEFAULTS.partition`, `plans.ts:125`): the queue's rows go to `job_common`; `table_name = 'job_common'`. In the non-partitioned shape, `create_queue` ignores `partition` and always sets `table_name = 'job'`, `partition = false` (`plans.ts:1104-1153`).

### 1.9 Table `schedule` (`src/plans.ts:480-497`)

```sql
CREATE TABLE ${schema}.schedule (
  name text REFERENCES ${schema}.queue ON DELETE CASCADE,
  key text not null DEFAULT '',
  kind text not null DEFAULT 'cron' CHECK (kind IN ('cron', 'rrule')),
  cron text not null,
  timezone text DEFAULT 'UTC',
  data jsonb,
  options jsonb,
  created_on timestamp with time zone not null default now(),
  updated_on timestamp with time zone not null default now(),
  last_job_id uuid,
  sent_on timestamp with time zone,
  PRIMARY KEY (name, key)
)
```

Cron/RRULE schedules per queue (`key` allows several per queue). `cron` holds either format; `kind` says which. `options` jsonb includes missed-run policy (`skip|once`) and precision (`minute|second`) (`plans.ts:82-115`). `last_job_id` intentionally has no FK (job is subject to retention). `sent_on` = latest *occurrence* sent, not wall time (`plans.ts:474-478`). Deleted with its queue (CASCADE).

### 1.10 Table `subscription` (`src/plans.ts:502-512`)

```sql
CREATE TABLE ${schema}.subscription (
  event text not null,
  name text not null REFERENCES ${schema}.queue ON DELETE CASCADE,
  created_on timestamp with time zone not null default now(),
  updated_on timestamp with time zone not null default now(),
  PRIMARY KEY(event, name)
)
```

Pub/sub fan-out: `publish(event)` inserts a job into every subscribed queue.

### 1.11 Table `job_dependency` (`src/plans.ts:558-568`, `813-815`)

```sql
CREATE TABLE ${schema}.job_dependency (
  child_name text NOT NULL,
  child_id uuid NOT NULL,
  parent_name text NOT NULL,
  parent_id uuid NOT NULL,
  PRIMARY KEY (child_name, child_id, parent_name, parent_id)
)
CREATE INDEX IF NOT EXISTS job_dep_parent_idx ON ${schema}.job_dependency (parent_name, parent_id)
```

Edges for flows. No FKs to job (jobs are deleted and re-inserted on failure, and live in partitions). Cleaned up in batches by `cleanupDependencies` (`plans.ts:5399`).

### 1.12 Table `bam` (`src/plans.ts:520-536`)

```sql
CREATE TABLE ${schema}.bam (
  id uuid PRIMARY KEY default gen_random_uuid(),
  name text NOT NULL,
  version int NOT NULL,
  status text NOT NULL DEFAULT 'pending',
  queue text,
  table_name text NOT NULL,
  command text NOT NULL,
  error text,
  created_on timestamp with time zone NOT NULL DEFAULT clock_timestamp(),
  started_on timestamp with time zone,
  completed_on timestamp with time zone
)
```

Queue of post-migration DDL commands. `status`: `pending | in_progress | completed | failed | rejected` (no CHECK). `created_on` uses `clock_timestamp()` (not `now()`/`job_now()`) so several enqueues in one transaction keep insertion order (`plans.ts:514-516`). See section 4.

### 1.13 Table `warning` (`src/plans.ts:540-554`)

```sql
CREATE TABLE ${schema}.warning (
  id uuid PRIMARY KEY default gen_random_uuid(),
  type text NOT NULL,
  message text NOT NULL,
  data jsonb,
  created_on timestamp with time zone NOT NULL DEFAULT now()
)
CREATE INDEX warning_i1 ON ${schema}.warning (created_on DESC)
```

(`docs/sql/warning-table.md` says `id serial`; the code uses uuid.) See section 4.

### 1.14 Table `queue_stats` (`src/plans.ts:2141-2186`)

```sql
CREATE TABLE ${schema}.queue_stats (
  id uuid NOT NULL DEFAULT gen_random_uuid(),
  name text NOT NULL,
  deferred_count int NOT NULL DEFAULT 0,
  queued_count   int NOT NULL DEFAULT 0,
  ready_count    int NOT NULL DEFAULT 0,
  active_count   int NOT NULL DEFAULT 0,
  failed_count   int NOT NULL DEFAULT 0,
  total_count    int NOT NULL DEFAULT 0,
  created_delta   int,
  completed_delta int,
  failed_delta    int,
  delta_seconds   int,
  delta_on        timestamptz,
  wait_bins       int[],
  run_bins        int[],
  ready_oldest_seconds int,
  captured_on timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (id, captured_on)
) PARTITION BY RANGE (captured_on)

CREATE INDEX queue_stats_i1 ON ${schema}.queue_stats (name, captured_on DESC) INCLUDE (deferred_count, queued_count, ready_count, active_count, failed_count, total_count)
```

Non-partitioned shape: `PRIMARY KEY (id)`, no `PARTITION BY`, plus `CREATE INDEX queue_stats_i2 ON ${schema}.queue_stats (captured_on, id)` for batched retention deletes.

History of queue snapshots, written only when `persistQueueStats` is on (default off), by `insertQueueStats` copying from `queue` (`plans.ts:2296-2309`). No FK to queue.

**Daily partitions** `queue_stats_YYYYMMDD` (UTC day), created by this DO block at install and at the start of every supervise pass when `persistQueueStats` (`src/boss.ts:370-377`):

```sql
DO $$
DECLARE
  d date;
  i int;
  part_name text;
BEGIN
  FOR i IN 0..1 LOOP
    d := (${schema}.job_now() AT TIME ZONE 'UTC')::date + i;
    part_name := 'queue_stats_' || to_char(d, 'YYYYMMDD');
    IF NOT EXISTS (
      SELECT 1 FROM pg_class c
      JOIN pg_namespace n ON n.oid = c.relnamespace
      WHERE n.nspname = <resolved schema literal> AND c.relname = part_name
    ) THEN
      LOCK TABLE ONLY ${schema}.queue_stats IN ACCESS EXCLUSIVE MODE;
      EXECUTE format(
        'CREATE TABLE IF NOT EXISTS ${schema}.%I PARTITION OF ${schema}.queue_stats FOR VALUES FROM (%L) TO (%L)',
        part_name,
        to_char(d, 'YYYY-MM-DD') || ' 00:00:00+00',
        to_char(d + 1, 'YYYY-MM-DD') || ' 00:00:00+00'
      );
    END IF;
  END LOOP;
END;
$$
```

(`plans.ts:2196-2224`.) Bounds are explicit `+00` literals so session TimeZone cannot shift them. There is no DEFAULT partition, so an insert on a day with no partition fails. Dropped in maintenance by `dropOldQueueStatsPartitions` (DO block iterating `pg_inherits`, dropping `queue_stats_YYYYMMDD` older than `queueStatRetentionDays`, default 7) (`plans.ts:2226-2254`, `boss.ts:325-338`).

### 1.15 Table `instance` (`src/plans.ts:828-858`)

```sql
CREATE TABLE ${schema}.instance (
  id uuid PRIMARY KEY,
  name text,
  host text NOT NULL,
  pid int NOT NULL,
  version text NOT NULL,
  node_version text NOT NULL,
  application_name text,
  heartbeat_seconds int NOT NULL,
  supervise bool NOT NULL,
  schedule bool NOT NULL,
  migrate bool NOT NULL,
  persist_queue_stats bool NOT NULL,
  persist_warnings bool NOT NULL,
  pool_max int,
  pool_total int,
  pool_idle int,
  pool_waiting int,
  workers jsonb NOT NULL DEFAULT '[]'::jsonb,
  metrics jsonb,
  config jsonb NOT NULL DEFAULT '{}'::jsonb,
  crash_restarts int NOT NULL DEFAULT 0,
  crash_restarts_since timestamptz,
  started_on timestamptz NOT NULL DEFAULT now(),
  heartbeat_on timestamptz NOT NULL DEFAULT now(),
  stopped_on timestamptz
)
```

No secondary indexes. See section 4.

### 1.16 Objects not created by install

- `${schema}.__pgboss_test_clock (now timestamptz NOT NULL)`: created only by a `TestClock` attaching (`src/clock.ts:184`, `plans.ts:310-312`).
- Per-queue partitions and daily queue_stats partitions (dynamic, above).

### 1.17 Uninstall (`src/plans.ts:5870-5881`)

`DROP FUNCTION IF EXISTS <all functions>; DROP TABLE IF EXISTS <all tables>; DROP TYPE IF EXISTS ${schema}.job_state;`. Dropping `job` takes all partitions. Normally users `DROP SCHEMA ... CASCADE` (`docs/install.md`).

---

## 2. SQL functions installed

Six on the partitioned shape, three (`job_now`, `create_queue`, `delete_queue`) on the non-partitioned one (`src/schema.json:1594-1619`, `2960-2973`).

### 2.1 `job_now()` (`src/plans.ts:302`, `359-369`)

```sql
CREATE FUNCTION ${schema}.job_now()
RETURNS timestamp with time zone AS
$$
  SELECT pg_catalog.now();
$$
LANGUAGE sql STABLE;
```

Purpose: the **single source of "now"** for every pg-boss statement (enqueue, fetch, expiry, claims, partitions). Single-statement STABLE SQL function with no SET clause, so the planner inlines it to `now()`; zero cost in production. It exists so a test clock can swap the body to

```sql
SELECT COALESCE(CASE WHEN current_setting('pgboss.test_clock', true) = 'on' THEN (SELECT c.now FROM ${schema}.__pgboss_test_clock c LIMIT 1) END, pg_catalog.now());
```

(`plans.ts:316-318`), which only sessions that ran `SET pgboss.test_clock = 'on'` observe (set on every pooled connection via `setSessionStatements`, `src/index.ts:254-259`, `src/db.ts:58-62`). Column defaults deliberately stay on `now()`, not `job_now()` (`plans.ts:296-301`). Note `now()` is transaction start time, so all rows in one transaction share it. Callers: almost every DML statement in `plans.ts`, plus `create_queue`.

### 2.2 `job_table_format(command, table_name)` (partitioned only, `src/plans.ts:866-881`)

```sql
CREATE FUNCTION ${schema}.job_table_format(command text, table_name text)
RETURNS text AS
$$
  SELECT format(
    regexp_replace(
      regexp_replace(command, '\.job\y', '.%1$I', 'g'),
      '\yjob_i(\d+)', '%1$s_i\1', 'g'
    ),
    table_name
  );
$$
LANGUAGE sql IMMUTABLE;
```

(Shown as stored; the TS source doubles the backslashes.) Rewrites DDL written against `schema.job` / `job_iN` to target a physical table: `.job` becomes `.<quoted table>`, `job_i7` becomes `<table>_i7`. Anchored regexes so a schema named e.g. `job_intake` is not mangled (fixed in v37). Called by `job_table_run`, `job_table_run_async`, `create_queue`. Mirrored in TS as `formatJobTable` (`src/migrationStore.ts:35-43`).

### 2.3 `job_table_run(command, tbl_name, queue_name)` (partitioned only, `src/plans.ts:883-910`)

```sql
CREATE FUNCTION ${schema}.job_table_run(command text, tbl_name text DEFAULT NULL, queue_name text DEFAULT NULL)
RETURNS VOID AS
$$
DECLARE
  tbl RECORD;
BEGIN
  IF queue_name IS NOT NULL THEN
    SELECT table_name INTO tbl_name FROM ${schema}.queue WHERE name = queue_name;
  END IF;

  IF tbl_name IS NOT NULL THEN
    EXECUTE ${schema}.job_table_format(command, tbl_name);
    RETURN;
  END IF;

  EXECUTE ${schema}.job_table_format(command, 'job_common');

  FOR tbl IN SELECT table_name FROM ${schema}.queue WHERE partition = true
  LOOP
    EXECUTE ${schema}.job_table_format(command, tbl.table_name);
  END LOOP;
END;
$$
LANGUAGE plpgsql;
```

Runs a job-table DDL synchronously on one table, or fans out to job_common + every partition. Callers: install (`createTableJobCommon`), migration install/uninstall steps (e.g. `SELECT ${schema}.job_table_run($cmd$DROP INDEX IF EXISTS ${schema}.job_i12$cmd$)`).

### 2.4 `job_table_run_async(command_name, version, command, tbl_name, queue_name)` (partitioned only, `src/plans.ts:912-957`)

```sql
CREATE FUNCTION ${schema}.job_table_run_async(command_name text, version int, command text, tbl_name text DEFAULT NULL, queue_name text DEFAULT NULL)
RETURNS VOID AS
$$
BEGIN
  IF queue_name IS NOT NULL THEN
    SELECT table_name INTO tbl_name FROM ${schema}.queue WHERE name = queue_name;
  END IF;

  IF tbl_name IS NOT NULL THEN
    INSERT INTO ${schema}.bam (name, version, status, queue, table_name, command)
    VALUES (
      command_name,
      version,
      'pending',
      queue_name,
      tbl_name,
      ${schema}.job_table_format(command, tbl_name)
    );
    RETURN;
  END IF;

  INSERT INTO ${schema}.bam (name, version, status, queue, table_name, command)
  SELECT
    command_name,
    version,
    'pending',
    NULL,
    'job_common',
    ${schema}.job_table_format(command, 'job_common')
  UNION ALL
  SELECT
    command_name,
    version,
    'pending',
    queue.name,
    queue.table_name,
    ${schema}.job_table_format(command, queue.table_name)
  FROM ${schema}.queue
  WHERE partition = true;
END;
$$
LANGUAGE plpgsql;
```

Same fan-out as `job_table_run`, but instead of executing it **enqueues** one `bam` row per target table, to be run later (outside the migration transaction) by BAM. Callers: migration `async` steps (`src/migrationStore.ts:138-173`).

### 2.5 `create_queue(queue_name text, options jsonb)` (`src/plans.ts:1104-1252`)

Partitioned body (verbatim from the manifest with defaults substituted, `src/schema.json:1597`):

```sql
CREATE FUNCTION ${schema}.create_queue(queue_name text, options jsonb)
RETURNS VOID AS
$$
DECLARE
  tablename varchar := CASE WHEN options->>'partition' = 'true'
                        THEN 'j' || encode(sha224(queue_name::bytea), 'hex')
                        ELSE 'job_common'
                        END;
  queue_created_on timestamptz;
BEGIN

  WITH q as (
    INSERT INTO ${schema}.queue (
      name, policy, retry_limit, retry_delay, retry_backoff, retry_delay_max,
      expire_seconds, retention_seconds, deletion_seconds, warning_queued,
      dead_letter, partition, table_name, heartbeat_seconds, notify,
      created_on, updated_on
    )
    VALUES (
      queue_name,
      options->>'policy',
      COALESCE((options->>'retryLimit')::int, 2),
      COALESCE((options->>'retryDelay')::int, 0),
      COALESCE((options->>'retryBackoff')::bool, false),
      (options->>'retryDelayMax')::int,
      COALESCE((options->>'expireInSeconds')::int, 900),
      COALESCE((options->>'retentionSeconds')::int, 1209600),
      COALESCE((options->>'deleteAfterSeconds')::int, 604800),
      COALESCE((options->>'warningQueueSize')::int, 0),
      options->>'deadLetter',
      COALESCE((options->>'partition')::bool, false),
      tablename,
      (options->>'heartbeatSeconds')::int,
      COALESCE((options->>'notify')::bool, false),
      ${schema}.job_now(),
      ${schema}.job_now()
    )
    ON CONFLICT DO NOTHING
    RETURNING created_on
  )
  SELECT created_on into queue_created_on from q;

  IF queue_created_on IS NULL OR options->>'partition' IS DISTINCT FROM 'true' THEN
    RETURN;
  END IF;

  EXECUTE format('CREATE TABLE ${schema}.%I (LIKE ${schema}.job INCLUDING DEFAULTS)', tablename);

  EXECUTE ${schema}.job_table_format($cmd$ALTER TABLE ${schema}.job ADD PRIMARY KEY (name, id)$cmd$, tablename);
  EXECUTE ${schema}.job_table_format($cmd$<q_fkey DDL>$cmd$, tablename);
  EXECUTE ${schema}.job_table_format($cmd$<dlq_fkey DDL>$cmd$, tablename);

  EXECUTE ${schema}.job_table_format($cmd$<job_i11>$cmd$, tablename);
  EXECUTE ${schema}.job_table_format($cmd$<job_i4>$cmd$, tablename);
  EXECUTE ${schema}.job_table_format($cmd$<job_i7>$cmd$, tablename);
  EXECUTE ${schema}.job_table_format($cmd$<job_i9>$cmd$, tablename);
  EXECUTE ${schema}.job_table_format($cmd$<job_i12>$cmd$, tablename);
  EXECUTE ${schema}.job_table_format($cmd$<job_i13>$cmd$, tablename);
  EXECUTE ${schema}.job_table_format($cmd$<job_i14>$cmd$, tablename);
  EXECUTE ${schema}.job_table_format($cmd$<job_i15>$cmd$, tablename);
  EXECUTE ${schema}.job_table_format($cmd$<job_i16>$cmd$, tablename);
  EXECUTE ${schema}.job_table_format($cmd$<job_i17>$cmd$, tablename);

  IF options->>'policy' = 'short' THEN
    EXECUTE ${schema}.job_table_format($cmd$<job_i1>$cmd$, tablename);
  ELSIF options->>'policy' = 'singleton' THEN
    EXECUTE ${schema}.job_table_format($cmd$<job_i2>$cmd$, tablename);
  ELSIF options->>'policy' = 'stately' THEN
    EXECUTE ${schema}.job_table_format($cmd$<job_i3>$cmd$, tablename);
  ELSIF options->>'policy' = 'exclusive' THEN
    EXECUTE ${schema}.job_table_format($cmd$<job_i6>$cmd$, tablename);
  ELSIF options->>'policy' = 'key_strict_fifo' THEN
    EXECUTE ${schema}.job_table_format($cmd$<job_i8>$cmd$, tablename);
    EXECUTE ${schema}.job_table_format($cmd$<job_i10>$cmd$, tablename);
    EXECUTE ${schema}.job_table_format($cmd$<key_strict_fifo CHECK>$cmd$, tablename);
  END IF;

  EXECUTE format('ALTER TABLE ${schema}.%I ADD CONSTRAINT cjc CHECK (name=%L)', tablename, queue_name);
  EXECUTE format('ALTER TABLE ${schema}.job ATTACH PARTITION ${schema}.%I FOR VALUES IN (%L)', tablename, queue_name);
END;
$$
LANGUAGE plpgsql;
```

The `<...>` placeholders are exactly the 1.7 DDL strings, inlined as `$cmd$...$cmd$` literals (the manifest has them spelled out in full). Non-partitioned body: the same INSERT with `partition = false`, `table_name = 'job'`, no `notify` column in the list (defaults false), `ON CONFLICT DO NOTHING`, nothing else (`plans.ts:1105-1152`).

Behavior: idempotent (`ON CONFLICT DO NOTHING`; a re-create with different options is silently a no-op; `updateQueue` changes options). Option keys are the camelCase JS names. Caller: `plans.createQueue` wraps it as `SELECT ${schema}.create_queue(<literal>, <json literal>::jsonb)` inside `locked(..., 'create-queue')` (`plans.ts:1290-1293`; manager `src/manager.ts:3260`). Also documented as a public SQL API (`docs/sql/queue-functions.md`).

### 2.6 `delete_queue(queue_name text)` (`src/plans.ts:1254-1288`)

```sql
CREATE FUNCTION ${schema}.delete_queue(queue_name text)
RETURNS VOID AS
$$
DECLARE
  v_table varchar;
  v_partition bool;
BEGIN
  SELECT table_name, partition
  FROM ${schema}.queue
  WHERE name = queue_name
  INTO v_table, v_partition;

  IF v_partition THEN
    EXECUTE format('DROP TABLE IF EXISTS ${schema}.%I', v_table);
  ELSE
    EXECUTE format('DELETE FROM ${schema}.%I WHERE name = %L', v_table, queue_name);
  END IF;

  DELETE FROM ${schema}.queue WHERE name = queue_name;
END;
$$
LANGUAGE plpgsql;
```

Non-partitioned body: `DELETE FROM ${schema}.job WHERE name = queue_name; DELETE FROM ${schema}.queue WHERE name = queue_name;`.

Caller: `plans.deleteQueue` (`plans.ts:1340-1367`). On the partitioned shape it wraps the call in a DO block that first takes `LOCK TABLE job_common, <partition>, job IN ACCESS EXCLUSIVE MODE NOWAIT` (only for an own-partition queue) and afterwards deletes that table's non-completed `bam` rows. NOWAIT avoids deadlocks with inserts/queries that take the same locks in other orders; the TS retries on SQLSTATE `55P03` with jittered backoff (`src/manager.ts:3407-3419`). For shared-table queues the TS first deletes jobs in batches of 10000 and refuses if any queue or job still names this queue as `dead_letter` (`manager.ts:3392-3405`). Advisory key `'delete-queue'`.

---

## 3. Install and migration flow

### 3.1 Statement execution model

Every schema operation is built as one **multi-statement SQL string** and sent with a single simple-protocol query (`db.executeSql` with no parameters, `src/db.ts:132-185`). `locked()` wraps statements as (`src/plans.ts:5221-5247`):

```sql
BEGIN;
SET LOCAL lock_timeout = 30000;
SET LOCAL idle_in_transaction_session_timeout = 30000;
SELECT pg_advisory_xact_lock(('x' || encode(sha224((current_database() || '.pgboss.' || '<schema>' || '<key>')::bytea), 'hex'))::bit(64)::bigint);
<statements joined by ';\n'>;
COMMIT;
```

- Advisory lock key = first 64 bits of `sha224(current_database() || '.pgboss.' || schema || key)` (`plans.ts:5241-5243`). Schema here is `normalizeSchemaName` (only strips redundant quotes; `src/tools.ts:145-147`), so all instances of all versions agree. Install and migrate use `key = ''` (undefined), i.e. one global "schema" lock. **A Go port that must coexist with Node instances on the same schema must compute byte-identical keys.**
- `lock_timeout 30s` bounds waits for DDL locks; failure aborts the transaction and `start()` retries with backoff 1, 2, 4... s (`src/index.ts:211-247`).
- On error node-postgres's `pool.query` discards the connection, so an aborted explicit transaction never leaks to the next user (`db.ts:128-130`). In Go with pgx, either use `BeginTx` properly or ROLLBACK/discard the conn on error of a multi-statement simple query.

### 3.2 `start()` decision (`src/contractor.ts:106-123`, `src/index.ts:267-271`)

```
if config.migrate (default true, attorney.ts:516):
    contractor.start():
        installed = (SELECT to_regclass('<schema>.version') IS NOT NULL)      # plans.ts:2572-2574
        if installed:
            v = SELECT version FROM <schema>.version                            # null if no row
            if v != null and 48 > v: migrate(v)
            return v                                                            # includes v > 48
        else:
            assertNoSchemaCaseVariant()                                         # contractor.ts:132-161
            create()
            return null
else:
    contractor.check():                                                         # contractor.ts:302-316
        not installed           -> throw "pg-boss is not installed"
        v null or v < 48        -> throw "pg-boss database requires migrations"
        v >= 48                 -> ok
then warnIfSchemaNewer(v): v > 48 -> emit warning 'schema_newer'                # index.ts:304-315
```

- **DB newer than library**: accepted silently except for a `schema_newer` warning; no migrate, no downgrade. Old code runs on new schema (rolling upgrade / app rollback). Forward-compatibility therefore requires every migration to be additive (nullable or defaulted columns), and docs warn older instances ignore newer features (e.g. paused queues) (`docs/install.md` "Upgrades").
- **Case-variant guard**: before installing, refuses if a schema differing only in case already holds a `version` table (prevents `MySchema` vs `"MySchema"` silently creating a second empty install). Escape hatch `allowSchemaCaseVariant`.
- BAM only starts when `migrate` is true (`index.ts:291-293`).

### 3.3 `create()` and the install race (`src/contractor.ts:318-325`)

```
try: executeSql(plans.create(schema, 48, installConfig))
catch err: assert err.message includes "already exists" else rethrow
```

Concurrent starts: both see "not installed"; both send the install script; the second blocks on `pg_advisory_xact_lock` until the first commits, then its `CREATE TYPE job_state` fails with `type "job_state" already exists`, the transaction aborts, and that error is swallowed (`plans.ts:30`). Note `CREATE SCHEMA IF NOT EXISTS` comes after the lock inside the transaction. Without the advisory lock the two would interleave DDL and could fail with other errors.

Subtle: *any* "already exists" error is swallowed, e.g. installing into a shared schema that already has an unrelated `queue` table rolls back the whole install silently and the later start-up fails elsewhere.

`installConfig()` (`contractor.ts:29-36`) only matters for CockroachDB inline syntax.

### 3.4 `migrate(v)` (`src/contractor.ts:327-334`, `src/migrationStore.ts:184-286`)

Migration records (`getAll`, `migrationStore.ts:1643-2485`) have shape:

```
{ release: '12.40.0', version: 48, previous: 47,
  install: string[],            // DDL run inside the migration transaction
  async?: (string | {name, command, table?, partitionPolicy?})[],   // CONCURRENTLY builds, run later by BAM
  uninstall: string[] }         // rollback DDL
```

Only versions 26..48 are kept; the oldest `previous` is 25. `migrateCommands(schema, v)`:

1. Refuse if `v < min(previous)` (25): "upgrade with an older release first" (`migrationStore.ts:239-244`).
2. Select migrations with `previous >= v`, sort by version, concatenate their `install` arrays. For each `async` entry, append an *enqueue* statement (`SELECT job_table_run_async(...)` or a direct `INSERT INTO bam` for table-pinned commands, `migrationStore.ts:138-173`) into the same transaction.
3. `flatten`: prepend `assertMigration`, append `setVersion(48)`, wrap in `locked()` (`migrationStore.ts:184-189`):

```sql
BEGIN; SET LOCAL ...; SELECT pg_advisory_xact_lock(<schema key>);
SELECT version::int/(version::int-48) from ${schema}.version;   -- assertMigration, plans.ts:5284-5287
<all install statements, v -> 48, in order>;
<bam enqueues>;
UPDATE ${schema}.version SET version = '48';
COMMIT;
```

So an N-step upgrade is **one transaction**, all-or-nothing.

Race handling: a second concurrent migrator waits on the advisory lock; when it proceeds, the version is already 48, so `assertMigration` divides by zero, the transaction aborts, and `contractor.migrate` swallows errors containing `division by zero` (`plans.ts:29`, `contractor.ts:331-333`). This is a deliberate trick to "assert version != target" in plain SQL.

Subtle gap: the assert only checks "not already at the target". If a *newer* release migrated the DB to 49 between this instance's version read (47) and its lock acquisition, `49/(49-48)` succeeds, the (idempotent `IF NOT EXISTS`) v48 steps re-run, and `setVersion` writes 48, moving the version backwards. A Go port should instead assert `version = <expected from>` (or re-read the version under the lock and recompute the plan).

`next(v)` / `rollback(v)` (`migrationStore.ts:191-223`) apply exactly one step forward/back with the same assert/lock wrapper; rollback also deletes that version's non-completed `bam` rows first so BAM does not rebuild an index the rollback dropped. Exposed through the CLI and static `getRollbackPlans`.

**Exported plans** (CLI / `getMigrationPlans`) use `inlineAsync: true`: async commands are emitted as plain `CREATE INDEX CONCURRENTLY IF NOT EXISTS` statements *after* the COMMIT, one per target table (`migrationStore.ts:96-136`, `contractor.ts:53-60`), since no BAM worker runs them.

### 3.5 Changelog of the last ten schema versions (`src/migrationStore.ts:2081-2483`)

| v | release | change |
|---|---|---|
| 39 | 12.29.0 | `version.reindex_on` (index-bloat reindex claim) |
| 40 | 12.30.0 | `version.monitor_backoff_on`, `queue.monitor_claim_on` (seeded from monitor_on); new fetch index **i11** via BAM, then BAM drops old **i5** (ordered build-then-retire) |
| 41 | 12.31.0 | `schedule.kind` (cron/rrule) with CHECK + relabel UPDATE; null timezones backfilled to UTC and default `'UTC'`; `schedule.last_job_id` |
| 42 | 12.33.0 | `job_now()` function introduced; `create_queue` rewritten to use it |
| 43 | 12.35.0 | throughput deltas on `queue` and `queue_stats`; `job.source_output`, `job.source_root_id`; index **i12** via BAM |
| 44 | 12.36.0 | `instance` table; `queue.blocked_count`, `wait_bins`, `run_bins`, `ready_oldest_seconds` (also on queue_stats); `job.trace_context` |
| 45 | 12.37.0 | `job.upsert_by_key`; unique index **i13** (BAM on partitioned; inline on non-partitioned) |
| 46 | 12.38.0 | `queue.retained_count`, `retained_on`; indexes **i14, i15, i16, i17** via BAM (and `queue_stats_i2` non-partitioned) |
| 47 | 12.39.0 | `schedule.sent_on` |
| 48 | 12.40.0 | `queue.paused_on` |

Older: v27 introduced BAM, `job_table_*` functions, group_id/tier, i7; v28 key_strict_fifo (i8 + CHECK); v29 warning table; v30 heartbeats; v31 flows (blocked/blocking/pending_dependencies, job_dependency); v32 queue.notify, failed/ready counts; v33 flow_on, i9, bam.created_on default clock_timestamp(); v34 source_*; v35 queue_stats + ready_history; v36 bam default carried; v37 anchored job_table_format; v38 i10.

Patterns worth copying: every column add is nullable or has a constant default (no table rewrite); index builds on existing tables go through BAM as `CONCURRENTLY`; every change to job-table DDL also re-issues `create_queue` so *new* partitions get the new shape while BAM retrofits existing ones (the `createQueueFn[N]` snapshot map, `migrationStore.ts:288-1418`).

---

## 4. BAM, instance table, warning table, job_now

### 4.1 BAM ("background async migrations")

Name is not expanded in code; it is the `bam` table plus `src/bam.ts`. Purpose: run DDL that **cannot or should not run inside the migration transaction**, chiefly `CREATE INDEX CONCURRENTLY` / `DROP INDEX CONCURRENTLY` on large job tables. History: v33 originally built indexes synchronously and deadlocked live workers during rolling deploys (`migrationStore.ts:1920-1924`). Fresh installs never create `bam` rows (indexes are built directly on empty tables).

Flow (`src/bam.ts:206-411`):

1. Every `bamIntervalSeconds` (default 60, `attorney.ts:960`) each `migrate: true` instance tries the `version.bam_on` claim. The winner processes commands back to back.
2. Claim (`plans.ts:5475-5620`), inside `locked(..., 'bamClaim')`: pick one row, ordered `pending` first then `failed`/stale `in_progress`, by `created_on`; only versions within the instance's known migration range; only if **no other row is genuinely in progress anywhere** (one command at a time cluster-wide); only if no earlier row of the same version on the same table is incomplete (ordered pairs like v40 build-then-drop). `FOR UPDATE OF c SKIP LOCKED`. Sets `status='in_progress', started_on=job_now()`.
3. Liveness (Postgres): an `in_progress` row is stale if older than 5 minutes AND no granted `ShareUpdateExclusiveLock` on its table exists in `pg_locks` (a running CONCURRENTLY build holds one for its whole duration; `pg_locks` is visible across roles, unlike `pg_stat_progress_create_index`) (`plans.ts:5544-5572`). Fallback without liveness: 24h (`BAM_STALE_SECONDS`, `plans.ts:43`).
4. Security: a row runs only if its command text exactly matches what a known migration would have enqueued for that name/version/table (`migrationStore.ts:58-83`, `bam.ts:416-420`); otherwise status `rejected`. Prevents a role with INSERT on `bam` from running arbitrary SQL with the migrator's privileges.
5. Re-attempt healing: before re-running a CONCURRENTLY build, probe `pg_index.indisvalid`; if an INVALID stub exists, `DROP INDEX CONCURRENTLY IF EXISTS` it first; if a VALID index exists, just mark completed (`bam.ts:305-331`, `plans.ts:5622-5652`). After the build, re-probe; missing/invalid means fail the row.
6. Mark `completed` (clears error) / `failed` / `rejected`. Statements are prefixed `/* pgboss bam <id> */` so stop() can `pg_cancel_backend` them (`plans.ts:5701-5723`).

Go v1 opinion: with fresh installs only at v48 there are no async commands, so BAM is unnecessary until the Go port ships its own schema migrations that build indexes on populated tables.

### 4.2 Instance table

A registry of live pg-boss processes sharing the schema, for operators and the dashboard: one row per PgBoss object, upserted at `start()` and every heartbeat, `stopped_on` set at `stop()` (`plans.ts:722-760`, `docs/sql/instance-table.md`). Live = `stopped_on IS NULL AND heartbeat_on >= job_now() - heartbeat_seconds * 3 seconds` (`INSTANCE_QUIET_BEATS = 3`, `plans.ts:572`, `801`). It also derives `crash_restarts` (lives on the same name/host that ended without stop) (`plans.ts:620-701`). Maintenance deletes rows with no heartbeat for 7 days and trims dead rows to the newest 20 per name and 1000 overall (`plans.ts:573-581`, `boss.ts:311-318`). Nothing in job processing reads it; purely observability. Optional via `registerInstance: false`.

### 4.3 Warning table

Persistence of runtime warnings (`queue_backlog`, slow queries, monitor backoff, paused queue, etc.) when `persistWarnings` is on, for the dashboard and `getWarnings()` (`plans.ts:2091-2134`). Pruned after `warningRetentionDays` (default and max 365, `attorney.ts:598-604`, `boss.ts:299-306`). Not needed by the queue.

### 4.4 Why `job_now()` exists

See 2.1: a seam for deterministic test clocks (pg-boss issue #689). It must be a plain inlinable SQL function so production plans are identical to `now()`. In Go, the same seam is cheap and worth keeping if you want fake-time tests against a real database; otherwise call `now()` directly.

---

## 5. Defaults and limits in the schema

| Item | Value | Unit | Where |
|---|---|---|---|
| `retry_limit` default | 2 | retries | `plans.ts:121`, job column default, create_queue COALESCE |
| `retry_delay` default | 0 | seconds | `plans.ts:122` |
| `retry_backoff` default | false | bool | `plans.ts:124` |
| `retry_delay_max` default | NULL (no cap) | seconds | |
| `expire_seconds` default | 900 (15 min) | seconds | `plans.ts:31`, `118` |
| expire max (config assert) | 14 days | days | `attorney.ts:8`, `783` |
| `retention_seconds` default | 1209600 (14 days) | seconds; `keep_until = start_after + retention` | `plans.ts:32`, `119`, `995` |
| `deletion_seconds` default | 604800 (7 days); 0 = never | seconds after `completed_on` | `plans.ts:33`, `120`, `4300-4304` |
| `warning_queued` default | 0 (off) | jobs | `plans.ts:123` |
| `partition` default | false | | `plans.ts:125` |
| `priority` default | 0 | higher first | job column |
| `heartbeat_seconds` default | NULL (off) | seconds | |
| `notify` default | false | | |
| instance live threshold | 3 missed heartbeats | beats | `plans.ts:572` |
| instance retention | 7 | days | `plans.ts:573` |
| dead instances kept | 20 per name, 1000 total | rows | `plans.ts:580-581` |
| warning retention | 365 default and max | days | `attorney.ts:10`, `604` |
| queue_stats retention | 7 default, max 365 | days | `attorney.ts:872-879` |
| queue_stats partitions | today + tomorrow (UTC) | days | `plans.ts:2204` |
| BAM poll | 60 | seconds | `attorney.ts:960` |
| BAM stale fallback | 86400 (24h) | seconds | `plans.ts:43` |
| BAM liveness grace | 300 (5 min) | seconds | `plans.ts:49` |
| schema txn `lock_timeout` / `idle_in_transaction_session_timeout` | 30000 | ms | `plans.ts:5226-5227` |
| expiry batch | 1000 | jobs | `plans.ts:3486` |
| deletion / dependency cleanup batch | 10000 | rows | `plans.ts:4293`, `5391` |
| latency histogram | 46 bins + 2 = 48 slots, min 0.01 s | | `plans.ts:4795-4797` |
| ready_history length | 60 | samples | `plans.ts:5038` |
| claim COALESCE fallback | `job_now() - 1 week` (first claim always passes) | | `plans.ts:1704` |
| monitor interval default | 60 | seconds | `attorney.ts:859` |
| maintenance / reindex interval default | 24h (also the max) | hours | `attorney.ts:851`, `909` |
| delete_queue NOWAIT retry | backoff 25 ms doubling, jittered | ms | `manager.ts:3417` |

---

## 6. Core vs peripheral (and what a Go v1 can drop)

### Essential to a working queue

- `job_state` enum (exact order).
- `queue` table: config columns (`name, policy, retry_*, expire_seconds, retention_seconds, deletion_seconds, dead_letter, partition, table_name, heartbeat_seconds, notify, paused_on, created_on, updated_on`) and `maintain_on` / `monitor_claim_on` claims if you keep multi-instance maintenance.
- `job` table: all columns through `upsert_by_key` that back features you ship. Minimum: `id, name, priority, data, state, retry_*, expire_seconds, deletion_seconds, singleton_key, singleton_on, start_after, created_on, started_on, completed_on, keep_until, output, dead_letter, policy` (+ heartbeat, group, flow, source columns per feature).
- PK `(name, id)`, `q_fkey`, `dlq_fkey`, key_strict_fifo CHECK.
- Indexes: i11 (fetch, mandatory), i1/i2/i3/i4/i6/i8/i10 (policy semantics are *implemented* by these unique partial indexes; a policy without its index silently stops being enforced), i7 (if group concurrency), i9 + `job_dependency` (if flows), i13/i17 (if upsert/update by key), i16 (deletion and stats by completed_on).
- `version` table (version + `cron_on`/`flow_on` claims).
- `create_queue` / `delete_queue` functions (or equivalent Go code; the functions are also a public SQL API).
- `job_now()` (cheap; keep if you want SQL compatibility and fake-time tests).
- Advisory-lock install/migrate protocol and the "already at version" assert.
- `schedule` (if cron), `subscription` (if pub/sub).

### Distributed-backend support only (drop for PG 13+)

- `inlineTableIndexes` / `createInline`, `noDeferrableConstraints`, `noCoveringIndexes`, `noAdvisoryLocks`, `noAddColumnBackfill`, `noIndexProgressView` code paths (`plans.ts:151-183`, `242-270`, `src/attorney.ts:44-100`).
- The non-partitioned install variant, *unless* you choose it as the simpler v1 design (see below).
- BAM's timeout-only claim variant.

### Dashboard / telemetry / ops

- `queue` stats columns (`*_count`, deltas, bins, `ready_history`, `singletons_active`, `retained_*`, `monitor_on`) and the monitor machinery; `version.monitor_backoff_on`.
- `queue_stats` table and its daily partitions, `queue_stats_i1/i2`.
- `warning` table.
- `instance` table.
- Indexes i14, i15 (stats/true-up; i15 also used by `findJobs` ordering), i12 (DLQ lineage lookup).
- `version.reindex_on` and the bloat/reindex subsystem.
- `job.trace_context` (OpenTelemetry).

### Test clocks

- `job_now()` override body, `__pgboss_test_clock`, `pgboss.test_clock` session setting.

### Migration machinery

- `bam` table, `job_table_run_async`, BAM runner, `version.bam_on`: only needed to retrofit indexes on populated tables during upgrades.
- `job_table_format` / `job_table_run`: only needed for the partitioned fan-out.

### Opinion for a Go v1

1. **Decide interop first.** If Go and Node instances must share one schema, the Go port must reproduce schema v48 byte-for-byte (functions, index names, advisory-lock key hash, notify channel hash `'pgboss_' || left(encode(sha224(schema),'hex'),24)` from `plans.ts:1310-1312`) and treat the version number as shared, refusing to migrate. If not, the Go port can own its own versioning and can simplify freely.
2. **Partitioning**: per-queue partitions buy cheap `DROP TABLE` queue deletion and isolation of hot queues, at the cost of dynamic DDL in `create_queue`, `job_table_format`/`run` fan-out, `NOWAIT` lock dance on delete, and per-partition index management. A v1 could ship the non-partitioned shape on Postgres (one `job` table with all indexes; FKs can stay DEFERRABLE) and add partitioning later. If you keep partitioning, keep `job_common` as the DEFAULT partition and write DML directly to the physical table named in `queue.table_name`.
3. Leave out for v1: `instance`, `warning`, `queue_stats` (+ partitions), monitor stats columns beyond what `getQueueStats` minimally needs, reindex subsystem, BAM (no async migrations yet), test-clock override, all non-Postgres compatibility flags. Keep the columns in the DDL if interop matters; otherwise drop them.
4. Keep: enum order, every policy unique index, i11 exactly as defined, the `version` row interval-claim pattern, `locked()` semantics (advisory xact lock + `lock_timeout`), the single-transaction migrate with a version assert (but assert the *from* version, not just "not the target").

---

## Open questions

- Why the job FKs are `DEFERRABLE INITIALLY DEFERRED` is not explained anywhere in the code or docs; my guess is to allow inserting a job and its queue (or DLQ) in either order inside one user transaction.
- Whether `ATTACH PARTITION ... FOR VALUES IN (...)` scans `job_common` (the DEFAULT partition) under an ACCESS EXCLUSIVE lock on each partitioned `createQueue`. Postgres normally validates the default partition on attach; the code adds `cjc` only to the new partition. Not verified.
- `singletons_active` is written by the monitor and returned by `getQueues`; I did not trace a consumer beyond the dashboard.
- Pre-v26 schema history (where `singletons_active`, `maintain_on` etc. came from) is not in the clone; irrelevant for a fresh v48 install.
