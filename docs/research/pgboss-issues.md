# pg-boss issue tracker: what hurts, what is changing, what abay should do

Research notes on `timgit/pg-boss`, read on 2026-12-05 against release 12.41.0 (schema 48), the version abay ports (`docs/DESIGN.md`).

Sources: all 10 open issues and 6 open pull requests (bodies, comments, diffs); 82 closed issues opened, chosen from the 468 closed issues by comment count, topic and recency; the 60 most recently merged pull requests; release notes for every 12.x release; 5 of the 62 GitHub Discussions. "#N" is an issue or pull request number on `timgit/pg-boss`. Release versions are pg-boss versions. Statements marked **(inference)** are my reading. Nothing in the tracker states them.

Vocabulary used below:
- **SQL fix**: the fix is in a statement, index or function in `src/plans.ts` / the schema at 12.41.0. A port that copies the 12.41.0 SQL statement for statement (DESIGN D4) inherits it.
- **Runtime fix**: the fix is in TypeScript control flow (`manager.ts`, `worker.ts`, `timekeeper.ts`, `db.ts`, `boss.ts`). Copying the SQL does not bring it. abay has to reimplement it.

---

## 0. The short version

1. **The 2026 bugs are concurrency bugs, and roughly half were fixed outside the SQL.** **(inference: my count of the fixes listed in §3.1 and §3.2)** Fencing a stale worker (#925), over-claiming group slots (#976, #1023), concurrent upserts (#942), deadlocks in supervision (#926), bulk inserts (#1015), shutdown racing a claim (#951). The SQL parts come with the port. The runtime parts (give-back loops, retry counters, abort-on-lost-claim, timers anchored to another instance's claim) do not, and they are easy to miss because the SQL looks complete without them.
2. **The schema moves fast.** Schema 40 shipped on 2026-09-03 and schema 48 on 2026-11-25: eight versions in under three months, and open PR #1022 adds v49. Pinning abay to v48 (D1) is right, but abay will usually run against a newer schema, so it has to tolerate one deliberately.
3. **Silent success is the most common way users lose work.** `publish()` resolved when every send failed (#870). `complete()`/`fail()` resolve with `affected: 0` when nothing was settled (#999). `send()` returned `null` for a deleted queue, the same value as a throttle refusal (fixed in 12.37.0). A retrying job was deleted by retention with no event (#994). `deleteAllJobs(name)` truncated every queue (#593). The maintainer plans to make `complete()`/`fail()` reject in the next major. abay can choose the stricter behaviour from day one.
4. **Group concurrency is the feature that costs the most right now.** It was over-claimed (#976), it left slots idle (#1023), it flipped query plans (#842), and it reads a busy group's whole backlog on every fetch (#984, open). PR #1022, the fix for the backlog read, is the largest change in flight. It changes the fetch into two statements plus in-process state.
5. **Wake-ups and liveness are still being built.** Deferred jobs wait for the next poll even with LISTEN/NOTIFY (#969, accepted, not yet built). A half-open LISTEN socket was undetected (#850). A listener that failed to start stayed down until restart (#1028, fixed in 12.41.0). A Go runtime can get all three right from the start at low cost.

---

## 1. Open issues (10)

### #1035 `send()` rejects job options set to `undefined`
- **Reported:** `send(q, data, { priority: undefined })` throws "priority must be an integer". The same happens for `retryLimit`, `expireInSeconds`, `retentionSeconds` and `deleteAfterSeconds`, because the checks in `attorney.ts` use `'key' in options`.
- **Maintainer:** "I'm in favor of ignoring undefined. A PR is welcome."
- **Status:** PR #1036 is open. #1034 is the same fix for constructor options.
- **For abay:** does not apply. The problem is JavaScript's `undefined` versus a missing key. abay's pointer-for-optional rule (D5) already separates "unset" from "zero". One related trap remains: a `time.Duration` field whose zero value means "unset" can never be set to zero on purpose. Use a pointer wherever pg-boss distinguishes `0` from unset, for example `retryDelay: 0` on a queue versus inheriting it.

### #1027 Server-side ordering for `findJobs()`
- **Reported:** `findJobs()` returns matches oldest first by `created_on` (bounded and paged since 12.38.0, #961). A caller who wants the most recently *started* completed run has to page through the history. Asks for `orderBy: { field: 'createdOn'|'startedOn', direction }` and a `state` filter applied before `limit`.
- **Maintainer:** no reply yet.
- **Status:** PR #1029 is open.
- **For abay:** applies as is, but there is nothing to do yet. Keep abay's `FindJobs` options in a struct so ordering can be added without breaking callers.

### #1021 Flow children stay blocked when the parent fails or is cancelled
- **Reported:** `flow()` children wait for ever if their parent fails or is cancelled, which can also hold a `singletonKey` slot.
- **Maintainer:** the current behaviour stays the default, because `retry()` or `resume()` on the parent still releases the children. An opt-in `flow()` option to cancel blocked children "looks worth adding". Redriving a failed parent from its dead letter queue did not release children, because the redriven job has a new id.
- **Status:** the redrive half is fixed in 12.40.1 (#1025 moves the dependency rows to the redriven job). The cancel option is unbuilt. A contributor proposed storing the flag in a new column on `job_dependency`, which would be a schema change. The maintainer has not answered whether that change is acceptable.
- **For abay:** the redrive fix is in the 12.41.0 redrive SQL, so the port inherits it if it copies that statement. **Do not** add the cancel-children option before pg-boss settles its schema. A column of abay's own would break D1.

### #984 Group concurrency reads every waiting job of a group it skips
- **Reported:** when a group is at its limit, `fetchNextJob` filters it out *after* the `job_i11` scan (`group_id <> ALL(...)`, or the active-group probe), so every fetch reads that group's whole backlog. Measured by the maintainer on Postgres 18 with one busy group ahead of 50 others: 0.21 ms / 24 buffers without group options, and 70 ms / 6,794 buffers with `groupConcurrency: 1` and a 200k backlog. The cost is paid on every poll and every NOTIFY.
- **Maintainer:** wants it fixed, covering both `groupConcurrency` and `localGroupConcurrency`. Agreed a design over several rounds: a new partial index `job_i18` (built in the background), a bounded first read of `job_i11`, then a bounded "group hop" (a recursive loose index scan) with a rotating per-process cursor, and a once-a-minute full scan per queue and process so ungrouped jobs behind the backlog are not starved.
- **Status:** PR #1022 implements it (next section).
- **For abay:** applies as is. Copying the 12.41.0 fetch SQL brings this cost with it. Group concurrency is M5. See the #1022 entry for what to do.

### #973 Run workers until the queue is empty, then return
- **Reported:** for cron, serverless and scale-to-zero processes, asks for `drain()`, and for the time the next deferred job becomes due (`nextDeferredAt`).
- **Maintainer:** prefers `drain()` over changing `work()`. Wants the next-due lookup to come from #969, not from `getQueueStats()`.
- **Status:** `drain()` shipped in 12.39.0 (#974). The issue is still open, presumably for the next-due lookup **(inference)**.
- **For abay:** an opportunity. Go programs often run as jobs or tests. `Drain(ctx, queues...)` with a context deadline is cheap once the M2 worker runtime exists, and the next-due lookup is one indexed `SELECT min(start_after)`. Later milestone.

### #972 Dashboard: Redrive action for dead letter jobs
- Dashboard UI only. The maintainer says a paid "Pro" dashboard with this feature is coming in a few weeks. **Does not apply** (abay has no dashboard). One related point: the pg-boss dashboard is built for one schema version (see §3.4), which qualifies D1's "pg-boss's dashboard can read an abay database".

### #969 Deferred jobs still rely on polling with LISTEN/NOTIFY
- **Reported:** with `useListenNotify` and `notify: true`, a job sent with `startAfter: 2` can wait almost 30 s (`notifyPollingIntervalSeconds`), because NOTIFY fires only for jobs runnable now. Lowering the interval brings back idle polling.
- **Maintainer:** "in favor of adding this". Reviewing the contributor's plan, the maintainer said a NOTIFY carrying the due time misses retries (`retryDelay` writes a future `start_after` without notifying), jobs that existed before the worker started, and notifies lost during a reconnect. The read-based option matters more: after each fetch, read the queue's next future `start_after` and set one timer.
- **Status:** a contributor will implement both, with the read as the base. No PR yet.
- **For abay:** an opportunity to do better from day one, and it needs no schema change. In the M2 worker, after each fetch on a notify-enabled queue, run one indexed `SELECT min(start_after) ... WHERE state < 'active' AND start_after > job_now()` and arm a `time.Timer` for it. The timer only shortens the poll wait and never replaces polling. Do not add a due time to the NOTIFY payload until pg-boss defines one: per the contributor's analysis, an older pg-boss listener would look up `name|...` as a queue name. That is harmless, but it is a protocol change.

### #761 Dashboard pub/sub page
- Dashboard UI only. The maintainer said it would be in "v2" of the dashboard. **Does not apply.**

### #692 Stricter typing between `send()` and `work()` payloads
- **Reported:** payloads are typed `object`, and nothing ties the type a producer sends to the type a worker receives.
- **Maintainer:** agrees. The design is in progress in PR #707. The goal is to connect `send()`'s payload type to `work()`'s, which typing `send()` alone does not do.
- **Status:** open since 2025, no implementation.
- **For abay:** an opportunity. Go generics can do this with a typed queue handle, for example `q := abay.NewQueue[EmailJob](boss, "email")` with `q.Send(ctx, EmailJob{...})` and `q.Work(func(ctx, []*abay.TypedJob[EmailJob]) error)`. Methods cannot take type parameters, so it has to be a generic type or generic functions. It can sit on top of the `json.RawMessage` core API, so it can come in a later milestone.

### #420 Use pg-boss with postgres.js
- **Reported:** a request to support the `postgres` driver instead of `pg`. A commenter's adapter had to reserve a connection, because pg-boss runs multi-statement transactions, and had to `JSON.parse` string parameters, because pg-boss binds JSON as text into `json_to_recordset($1::json)`.
- **Maintainer:** "leaning towards removing pg as dep", following drizzle's pattern of supporting both `pg` and `postgres`.
- **For abay:** the request itself is JavaScript-specific. Its lesson applies to the later `database/sql` adapter. Driver differences show up in how JSON parameters are encoded: Bun SQL double-encoded JSON in #880 and #936, and #938 "cast the remaining stringified json parameters through text". Bind JSON as text with an explicit `$n::text::jsonb` (or `::json`) cast everywhere, so behaviour does not depend on the driver's type mapping. D3's "no multi-statement SQL strings" already avoids the connection-reservation problem.

---

## 2. Open pull requests (6)

### #1036 `send()`/`update()` treat options set to `undefined` as not set (closes #1035)
- **Changes:** `attorney.ts` copies options through a `withoutUndefined()` filter, plus two tests.
- **Likely to merge:** yes. The maintainer asked for it in #1035.
- **Adopt in abay:** nothing to adopt. JavaScript-specific.

### #1034 Constructor options set to `undefined` use their defaults
- **Changes:** `getConfig()` uses `=== undefined` instead of `'key' in config` for `schedule`, `supervise`, `migrate`, `createSchema`, `useListenNotify` and `reindex`. Before this, `schedule: undefined` meant the timekeeper never started and cron jobs never fired.
- **Likely to merge:** yes **(inference: same author and shape as #1036, which the maintainer requested)**.
- **Adopt in abay:** JavaScript-specific. The general lesson still holds: a boolean that defaults to `true` (`Supervise`, `Schedule`) cannot be a plain `bool` in a Go config struct, because the zero value is `false`. Use `*bool`, or invert the name (`NoSupervise`). **Design it in now** for `Config`.

### #1033 CLI exits with an error when `--config` names a missing file
- CLI only. **Does not apply.** If abay ever reads a config file, a file the user names explicitly must exist.

### #1032 Store a `Date` returned by a worker as job output
- **Changes:** `mapCompletionDataArg` wraps a non-object output in `{ value }` before serializing. A `Date` is an object whose `toJSON()` returns a string, so a bare JSON string reached a `jsonb` column, `complete()` threw, and a successful handler was retried until it failed. The fix decides on the serialized value.
- **Likely to merge:** probable **(inference: small, tested, no maintainer comment yet)**.
- **Adopt in abay:** yes, **design it in now**. Go has the same trap: `json.Marshal(time.Now())` produces a JSON string, and any type with a `MarshalJSON` method can produce a non-object. Decide on the *marshaled bytes*: an object (`{`) is stored as is, `null` becomes SQL NULL, and anything else is wrapped as `{"value": <bytes>}`. pg-boss also wraps arrays. Do not decide on the Go type.

### #1029 Server-side ordering for `findJobs()` (closes #1027)
- **Changes:** adds `orderBy` (`createdOn`/`startedOn`, asc/desc, `started_on NULLS LAST`, id tie-break), an exact `state` filter, and a cursor for the new order. No migration. AI-assisted, as the description says.
- **Likely to merge:** uncertain. There is no maintainer review yet. No index covers `started_on`, so a `startedOn` order on a big queue sorts every matching row **(inference from the diff)**. The maintainer has asked for EXPLAIN output on other fetch changes (#984), so expect the same here.
- **Adopt in abay:** not now. Add it if it merges.

### #1022 Fetch past a skipped group's backlog through a bounded window and a group hop (closes #984)
- **Changes:** schema **v49**, a new index `job_i18 ON job (name, group_id, priority DESC, created_on, start_after) WHERE state < 'active' AND NOT blocked AND group_id IS NOT NULL`, built by BAM, and a new `create_queue` function version so new partitions get it. A group-limited fetch becomes:
  1. a bounded read of at most `max(500, 4 x batch)` rows of `job_i11`, with a status computed only on a short batch;
  2. when group filtering left the batch short, a second statement: either the hop over `job_i18` (up to 50 groups that can take a job, or 500 visits, starting after a per-process rotating cursor), or today's full scan. The full scan runs at most once a minute per queue and process, and again on the next short batch when it found an ungrouped job.
  
  Readiness reads `indisvalid` through `to_regclass` without caching. Measured: 21 ms falls to about 1 ms for a 200k backlog. It costs more than today for small skewed backlogs (under about 10k jobs) and adds about 30 % to inserting grouped jobs.
- **Likely to merge:** likely. The maintainer called it "close" and asked for two changes (starvation of ungrouped jobs, skipped groups using up the hop's budget). The contributor pushed both. The maintainer said "the remaining items are small and will land on master after the merge."
- **Adopt in abay:** **not now**, but plan for it:
  - Most of the logic is runtime: the choice between hop and full scan, the rotating cursor, the per-queue full-scan timer, folding step one's claims into `localGroupConcurrency` counts. A port that copies only the SQL gets none of it.
  - It is a schema change. abay on v48 cannot use `job_i18`. abay's current fetch keeps working on a v49 database, just as slowly as today. Under D1 that is acceptable, but it reinforces that abay must expect newer schemas.
  - Keep abay's fetch behind one internal function that can run more than one statement and keep per-queue state, so this can be added in M5 or later without changing the API.

---

## 3. Recurring themes from closed issues

Each line: issue, one-line description, how and when pg-boss resolved it, and whether a port that copies 12.41.0 SQL inherits the fix ("SQL") or must rebuild it ("runtime").

### 3.1 Correctness: duplicates, lost jobs, exactly-once

| Issue | What happened | Resolution | Where |
|---|---|---|---|
| #925 | A worker that lost its claim (missed heartbeats) completed the *newer* attempt of its job, which another worker had claimed. That worker's own `complete()` then affected 0 rows. | 12.35.0 (#928): settle and touch are fenced by `retry_count`. The handler's signal is aborted when a heartbeat finds the claim gone. | Fence: SQL. Abort on lost claim: runtime. |
| #942 | Two concurrent `upsert()` calls with the same `singletonKey` on `standard`/`singleton` queues each inserted a job (300 of 300 pairs duplicated). | 12.37.0 (#949): schema v45 adds `upsert_by_key` and the unique index `job_i13`. The upsert is update, then insert with `upsert_by_key`, then a retry update, retried on `40001` on CockroachDB. | Index: SQL. The three-step sequence and the `upsert_by_key` flag: runtime. A Node upsert dedupes against an abay upsert only if abay sets the flag. |
| #1015 | Two `insert()` batches with overlapping singleton keys in opposite orders deadlocked (`short`, `stately`, `exclusive`, or `singletonSeconds`). | 12.39.0: rows inserted sorted by `singleton_key` inside the statement. | SQL. |
| #926 | Supervisor deadlocks (`40P01`) between the monitor claim, the maintenance claim and `cacheQueueStats` when several instances supervise. | 12.35.0 (#931): queue rows locked in name order, with `SKIP LOCKED` on the claims. | SQL. |
| #956 | A `stately`/`singleton` queue stopped fetching for up to 39 minutes in production, because the fetch excluded keys from a stale `queue.singletons_active` cache. | 12.37.1 (#957): the fetch checks active keys live. | SQL. Do not port any use of `singletons_active` as a fetch filter. |
| #535, #610 | Batch fetch on a `stately` queue claimed two jobs of one key and hit a unique violation for ever. Jobs in `retry` were treated as active. | 11.0.0 (#535: a window function takes one job per key) and 11.0.8 (#610: `retry` removed from the check). | SQL. |
| #976 | `groupConcurrency` was exceeded by up to the number of concurrent fetchers (4 active against a limit of 1), because each fetch's `NOT EXISTS` probe reads its own snapshot. | 12.38.1 (#983, #993): after the claim commits, recount the groups and give back the excess, with up to 3 tries after a random pause of up to 50 ms. The maintainer refused an advisory lock on fetches. | Runtime loop around SQL (`getActiveGroupCounts`, `restoreJobs`). Does not cover `fetch()` inside a caller's transaction. |
| #1023 | After a give-back, no worker was woken, so a free group slot sat idle until the next poll (30 s). | 12.40.1 (#1024): a fetch that gives back jobs wakes local workers and sends NOTIFY. | Runtime. |
| #994 | A job waiting for a retry was deleted by retention before the retry ran, with no event and no dead letter copy. | 12.38.2: a failure moves the deletion time forward with the start time. | SQL. |
| #593 | `deleteAllJobs('queue')` on a non-partitioned queue ran `TRUNCATE job_common` and deleted every queue's jobs. | 11.0.x (#595). | Runtime branch. abay must never `TRUNCATE job_common` for one queue. |
| #870, #937 | `publish()` resolved when every send failed (`Promise.allSettled`, results discarded). Later, `publish()` rejected when a subscriber queue was deleted mid-fan-out. | 12.28.1 rejects with an `AggregateError`. 12.37.0 skips queues that no longer exist. | Runtime. |
| #592 | Calling `unschedule()` then `schedule()` across two processes ran a cron job twice. | 11.0.3. | Superseded by the `sent_on` compare-and-set (schema v47, 12.39.0/12.40.0). SQL. |
| #555, #581 | An expired job kept running while its retry started elsewhere: two concurrent runs of a `stately` job. | AbortSignal on jobs (#622), and in 12.38.0 the worker waits for an overrunning handler before fetching again (`handler_overrun` warning). | Runtime. Go cannot kill a goroutine either: same design. |
| #521 | About 1M queued jobs "disappeared" after a week. | Not a bug: the default retention deleted them. | Defaults. Document retention prominently. |

### 3.2 Liveness: stuck jobs, heartbeats, shutdown

- #436 (16 comments, 2023 to 2026): crashed workers held jobs until `expireInSeconds`. The maintainer resisted for two years ("tune the expiration", SQS-style). Heartbeats eventually landed (issue closed 2026-02-16) (`heartbeatSeconds`, `touch()`, a supervisor pass that fails jobs with a missed heartbeat). Detection: SQL. The heartbeat timer and the abort when a heartbeat affects 0 rows: runtime.
- #579: asked for "touch to extend expiry". Answered by heartbeats.
- #303: asked `stop()` to release active jobs instead of leaving them for expiry. Closed not planned in 2025, but today's `stop()` fails jobs still in hand after its timeout (`failWip`, spending an attempt). Runtime.
- #951 / #953 / #955 (12.37.0): a claim in flight when `stop()` began could start its handler after `stop()` resolved. Fixed by settling pending claims before stop completes. Runtime.
- #741: `stop()` did not wait for an in-flight supervise, BAM or timekeeper pass. Fixed by #742 (issue closed 2026-03-30). Runtime.
- #631, #646, #935: `start()` then `stop()` immediately hung or took 500 to 1000 ms minimum. Runtime, JavaScript timer-specific.
- 12.40.0: a worker whose `complete()`/`fail()` loses its connection retries up to two more times. The retry is safe because the settle is fenced to the fetched attempt. Runtime.

### 3.3 Performance and scale

- #418 (2023): high database CPU while working a 1M-row backlog. The fetch sort had no matching index. Index work has been ongoing since; the current fetch index is `job_i11`. SQL.
- #842: with `groupConcurrency`, a 10k backlog in one group made the planner misestimate the `active_group_counts` CTE as 1 row and choose a nested loop: 4 ms became 400 ms and database CPU went to 100 %. Fixed in 12.26.3 (#845). SQL.
- #984 / PR #1022: the group backlog read (open, §1, §2).
- #824: flow completion CTEs made `completeJobs` go from about 30 ms to 1.5 s with about 1,000 partitions. 12.22.0 moved flow resolution to a background resolver (`flowIntervalSeconds`, `resolveFlow()`). Runtime loop over SQL.
- 12.38.0 (#961): retention, expiry and bulk deletes now run in batches, each in its own transaction, so an outage does not become one long transaction that holds locks and the xmin horizon. List reads are bounded to 1,000 rows by default and paged. A runtime loop over batched SQL, and abay must keep it batched.
- #876: job indexes bloat on a busy table even with autovacuum (one user's `job_common_i5` grew to 130 MB where about 136 kB was expected, which drained RDS IO burst credit). pg-boss added a periodic rebuild of bloated job indexes to the supervise pass (`reindex`, `reindexIntervalSeconds`, default daily, claimed on `version.reindex_on`, `boss.ts:1064`). Runtime pass that issues `REINDEX ... CONCURRENTLY`.
- #475: v10's worker loop skipped its sleep when `interval - duration <= 500 ms` and spun the CPU. JavaScript-specific, but the lesson holds: always sleep a minimum.
- #674: an option to skip `created_on` ordering was added, then deprecated in 12.30.0 ("Jobs are always fetched in creation order").
- #439: UUIDv7 ids. Not planned: "wait until this becomes more widely available in postgres" (native in PG 18). The schema uses `gen_random_uuid()`.

### 3.4 Operations, upgrades, schema versions

- **No automatic upgrade across majors** (#590, #668, #706, #614): v10 to v11/v12 needs a manual migration into a new schema, or a reinstall. Recurring support load. For abay this sets the floor: abay can attach only to databases at v48 or later.
- **Online migration hazards:** #832, a v33 index operation ran synchronously and deadlocked against live workers during a rolling deploy (12.24.1). #704 and #766, indexes built by the background migration runner (BAM) could be missing (permissions, a race), which led to `detectSchemaDrift()` and a CLI `doctor` in 12.26. 12.38.0 notes: "Until it finishes, the reads it speeds up work as they did before". **For abay (inference):** a v48 database can be missing an index that is still building in BAM. abay's start-up check should report missing or invalid (`indisvalid = false`) indexes as a warning, not assume they exist.
- **Newer-schema tolerance** (#1031): with `migrate: false`, pg-boss refused to start on a newer schema, which broke rolling deploys and rollbacks. 12.41.0 accepts newer and emits a `schema_newer` warning. Older 12.x releases still refuse, so they must move to 12.41.0 before the next schema change. abay's D1 already matches 12.41.0.
- **Roles and privileges** (#686, #605, #704): users run the application as a role that cannot create objects. Hence `migrate: false`, a `createSchema` option, and exported SQL plans. 12.41.0 fixed a security issue in this setup: a migrating instance ran SQL stored in the `bam` table, which a runtime role could write (GHSA-hv8m-hv26-jwwv). abay never runs BAM (DESIGN §5), so it is not exposed.
- **SQL injection through queue options** (12.40.1, GHSA-p8x9-v595-qp53): `createQueue()` wrote its options object into SQL as a literal without escaping quotes. pg-boss still interpolates many literals (`sqlLiteral(...)` in `plans.ts`). abay should call `SELECT <schema>.create_queue($1, $2::jsonb)` with bound values.
- **Schema names** (#700): only `[A-Za-z0-9_]` was allowed. 12.x now accepts quoted names, rejects control characters and limits names to 50 bytes (`attorney.ts:690`). DESIGN D4 says "schema by pg-boss's rule": use the 12.41.0 rule, not the old one.
- **Dashboard pinned to the schema** (12.39.0 notes): dashboard 1.13.x is built for schema 46. Against schema 47 its lists load, but opening, cancelling, resuming or deleting a job fails with "requires migrations". D1's "pg-boss's dashboard and CLI can read an abay database" holds only with the dashboard release built for v48.

### 3.5 Connection handling and lifecycle

- #365 (17 comments), #381 (24 comments), #577: the Node process crashed on database restarts or serverless connection drops, through unhandled promise rejections inside `pg` and un-awaited calls. JavaScript-specific in form. The lesson for Go: no background loop may panic or exit on a database error. It reports, backs off and continues. pgxpool reconnects by itself.
- #850: a half-open LISTEN socket (failover behind a proxy, NAT drop) went undetected, and notify-driven workers silently fell back to the 30 s poll. Fixed with TCP keepalive on the listener connection, a periodic check of `pg_listening_channels()`, reconnect with capped backoff and a "reconnected" hook that makes workers fetch (`db.ts:206-287`). Runtime.
- #1028 (12.41.0): a listener that failed to *start* was never retried. Now it retries with 1 s to 30 s backoff and emits `listening`. Runtime.
- #768, #793: a failure inside `start()` left the instance unusable ("Queue cache is not initialized", or a second `start()` returning immediately). Fixed in 12.16 and later. #510 and 12.37.0 added `start({ attempts })`. Runtime.
- #438, #602: `executeSql` returned `undefined` when the pool was not open, so `send()` returned `null` silently. It now throws "Database not opened". Runtime.
- #576: two-phase shutdown (stop workers but keep the pool so shutdown hooks can still send jobs, then close). Accepted: `stop({ close: false })` followed by `stop({ close: true })`. Runtime.
- #773: stale reads in application tables from a worker process behind Supabase's transaction-mode pooler. Not planned (reported against v10). Root cause not established. A transaction-mode pooler is a plausible factor **(inference)**.
- #872 (Discussion): users cannot tell transient errors (database restarting) from real ones on the single `error` event. The maintainer's rule: every internal path is in try/catch and emits `error`. Nothing classifies them.

### 3.6 Scheduling, cron, time zones

- #427 (20 comments, 2023 to 2026): no schedule faster than once a minute. Shipped in 12.39.0 as `precision: 'second'` (#962). Runtime (timekeeper lease and per-second tick) plus SQL (`schedule.sent_on`, schema v47).
- #557, #530: missed occurrences during outages or deploys, and serverless schedulers invoked less than once a minute. 12.31.0 added `missed: 'once'` catch-up. 12.40.0: the cron pass creates jobs itself (the `__pgboss__send-it` worker was removed) and sends only occurrences after a schedule was stored or last changed.
- #914: when the instance holding the cron claim stopped, the next pass could come up to two intervals later, past the 60 s due window, so an occurrence was never sent under `missed: 'skip'`. Fixed by anchoring a losing instance's retry on the claimed row's age (`timekeeper.ts:790-806`). Runtime.
- #985, #1007 (12.38.1, 12.39.0): DST fall-back. A daily `tz` schedule sent twice in the repeated hour. Then the fix stopped `*/5 0-3 * * *` from sending for an hour. 12.40.0 pinned `cron-parser` 5.10.6 because an upstream change would drop jobs in the repeated hour. 12.40.1 unpinned it. Runtime (cron evaluation in JavaScript).
- #947, #954: an empty cron expression ran every minute. Now rejected, and stored ones are skipped with a warning. Runtime validation.
- Discussion #948: `cron-parser` accepts Jenkins-style `H` tokens and resolves them to a random minute on every parse. The maintainer chose to reject `H`. Runtime.
- #945: `schedule()` stored the `db` option in the schedule row. Fixed in 12.37.0. Runtime.

### 3.7 API ergonomics

- #999: `complete()`/`fail()` resolve `{ affected: 0 }` when nothing was settled, which matters most inside a caller's transaction. The maintainer: "reject by default in the next major", and only a docs fix for now.
- #684, #438: users confused by a `null` job id with no reason given (throttle, singleton, not started).
- #474: one failure in a batch failed the whole batch. Declined in 2024 ("handle it yourself with fetch/complete/fail"). Later solved by `perJobResults` handlers, which return a status per job, including `deadletter`.
- #516: no way to fail a job without retrying. Declined in 2024 ("delete it" or `cancel`). The `perJobResults` `deadletter` status now covers it inside `work()`.
- #548: replace a queued job by key instead of dropping the new one ("debounce" is leading-edge in pg-boss). Shipped as `update()`/`upsert()` in 12.25.
- #545: fetch ignoring `startAfter`. Shipped in 10.2 (`ignoreStartAfter`).
- #467: `createQueue()` on an existing queue threw. Made idempotent.
- #659: concurrency settings (`localConcurrency`, `groupConcurrency`, tiers) live in each instance's memory, not on the queue. Two deployments with different settings behave unpredictably. The maintainer acknowledged it as a trade-off and documented it.
- #840 (34 KB thread): `Date`/`Map`/`Set` in payloads come back as strings. The maintainer suggested schema codecs and versioned queue names (`queue-v2`). In Go, typed unmarshalling into structs with `time.Time` round-trips, so the payload problem does not apply. The output problem in PR #1032 does.

### 3.8 Feature gaps closed in the last year (context for abay's milestones)

Heartbeats (#436), pause/resume queue (#551, 12.40.0, schema v48 `paused_on`, gated live in the fetch SQL), flows/dependencies (#745), group concurrency and tiers (#659), dead-letter redrive (12.34), OpenTelemetry (#637, 12.36.0), per-second cron (#427), `drain()` (#973), transactional workers (12.32.0), injectable clock for tests (#689, 12.33.0), `getSubscriptions()` (#996).

---

## 4. Declined or unresolved requests

| Issue | Request | Outcome and stated reason |
|---|---|---|
| #409 | Worker-side job filter on the payload (two workers on one queue, different payloads) | Not planned (closed as stale, 2025). "The data column is not indexed" and indexing payloads globally would hurt writes. The maintainer floated per-queue indexes via partitioning, never built. |
| #570 | Job lifecycle events (`job-started`, `job-completed`), optionally an events table | Not planned. "Events are instance-bound" (instance A's events do not reach B), and an events table "could become a bottleneck in high-volume use cases". |
| #702 | Deadline-based worker scheduling instead of polling | Not planned. "Very difficult to make this perfect for all use cases", use LISTEN/NOTIFY. The deferred-job half came back as #969, now accepted. |
| #439 | UUIDv7 job ids | Not planned. "Wait until this becomes more widely available in postgres." |
| #644 | `createQueue()` upserts the policy of an existing queue | Not planned. Changing a policy with jobs present can lose them. Check policies in a test or script and delete/recreate deliberately. |
| #483 | Restore v9's `teamConcurrency`/`teamRefill` | Not planned in 2024 ("complexity"; call `work()` N times). Partly reversed in 2025 with `localConcurrency` (#659). |
| #474, #516 | Partial batch failure; fail without retry | Declined in 2024. Later covered by `perJobResults` (`deadletter` status). |
| #303 | `stop()` releases active jobs | Not planned (2025). In effect done: `stop()` fails jobs still in hand after its timeout. |
| #674 | Skip `created_on` ordering for speed | Added, then deprecated in 12.30.0. Fetch is always priority then creation order. |
| #773 | Stale reads through a transaction pooler | Not planned (v10 unmaintained, no repro on v12). |
| #976 alternative | Advisory lock to make `groupConcurrency` strict | Declined: "I want to avoid advisory locks on all job fetch use cases." The give-back was chosen instead. |
| #937 proposal | Make `publish()` fan-out atomic | Declined as too broad (transactions on every publish, lock traffic on the hot path). Narrow fix chosen. |
| #999 option 2 | Opt-in "reject when not settled" flag | Declined in favour of making it the default in the next major. |
| #1021 | Cancel flow children when the parent fails | Unresolved. Opt-in accepted in principle, but the schema question is open. |
| #692 | Typed producer/consumer link | Unresolved since 2025 (design in PR #707). |
| #420 | Drop the hard `pg` dependency, support `postgres.js` | Unresolved. The maintainer leans towards it. |
| #1027 | Order `findJobs()` by `startedOn` | Unresolved (PR #1029 unreviewed). |

---

## 5. Recommendations for abay, ranked

Each item is labelled **design it in now** (cheap now, expensive later), **later milestone**, or **do not do**. Group A keeps full database compatibility with pg-boss: nothing on disk differs, and Node and Go instances can share the database. Group B would break compatibility, and is listed for completeness.

### A. Compatible with the pg-boss database

1. **Treat "newer schema" as the normal case and test against it.** Design it in now. Eight schema versions shipped in under three months, and v49 is close (#1022). D1 already accepts `version >= 48` with a warning (as pg-boss 12.41.0 does, #1031). Add: (a) always call the database's own functions (`create_queue`, `delete_queue`, `job_now`) and never inline their bodies, so partitions created by abay get whatever indexes the installed version defines (#1022 ships a new `create_queue`); (b) a CI job that installs the newest pg-boss schema with pg-boss's own CLI and runs abay's integration suite against it; (c) a start-up check that warns about expected indexes that are missing or invalid, since BAM may still be building them (#704, #766, 12.38.0 notes). #1031, #1022, #766.
2. **Settling an attempt that was not settled is an error by default.** Design it in now. `Complete`/`Fail` with a fenced job return a result (`Requested`, `Affected`) *and* an error wrapping a sentinel such as `ErrNotSettled` when `Affected < Requested`. A caller's transaction then rolls back without extra code. pg-boss plans the same default for its next major. Changing this after release would break callers. Inside abay's own worker loop, the same result (the job expired or was re-claimed while the handler ran) is reported as a warning, not as an error. #999, #925.
3. **Rebuild the runtime halves of the 2026 concurrency fixes, not only the SQL.** Design it in now: write each as a named item in the M2/M3/M5 plans with a test taken from the issue's reproduction.
   - Abort the job's context when a heartbeat `touch` affects 0 rows (#925).
   - Retry a settle that lost its connection, at most twice. This is safe only because the settle is fenced to the attempt (12.40.0).
   - `Stop` settles a claim that was in flight when shutdown began (#951, #953, #955).
   - The worker waits for an overrunning handler before fetching again, with a warning (12.38.0, #555).
   - Group give-back loop plus wake-up (#976, #1023).
   - The cron claim's retry is anchored on the claimed row's age (#914).
   - The three-step upsert that sets `upsert_by_key` (#942). Without the flag, mixed fleets dedupe wrongly.
   - Retention, expiry and bulk deletes in batches, each in its own transaction (12.38.0).
4. **Bind every value. Never build SQL literals from caller input.** Design it in now (D4 already says so). Specifically call `create_queue($1, $2::jsonb)` and bind JSON as text with explicit casts. pg-boss shipped a SQL injection through `createQueue()` options in 12.40.1, and driver JSON encoding has broken it three times (#880, #936, #938).
5. **Output wrapping decided on the marshaled JSON.** Design it in now. `{` stored as is, `null` becomes SQL NULL, anything else becomes `{"value": ...}`. A `time.Time` or a custom `MarshalJSON` must not reach `jsonb` as a bare string. PR #1032.
6. **Config booleans that default to true are `*bool` or inverted names.** Design it in now. A plain `bool` defaulting to false is the Go version of #1034, where `schedule: undefined` silently disabled cron.
7. **A reliable LISTEN connection.** In M2 (design the shape now). Use a dedicated `pgx.Conn` outside the pool, TCP keepalive, a periodic `pg_listening_channels()` check, reconnect with 1 s to 30 s backoff, retry when the first connect fails, and wake every worker after a reconnect. #850, #1028.
8. **Deferred-job wake-up without a protocol change.** In M2: after each fetch on a notify-enabled queue, read the next future `start_after` and arm one timer. Polling stays as the fallback. pg-boss accepted this but has not built it. #969, #702.
9. **Errors that say whether they are transient.** Design it in now. `OnError` receives an error carrying the operation, the queue and a `Transient()` classification (connection refused, admin shutdown, `40P01`, `40001`), so users can alert on real failures only. Background loops never exit on error. #872, #365, #381, #577.
10. **`Start` is retryable and never leaves a half-built client.** Design it in now. Initialise caches to empty, not nil. A failed `Start` can be called again. Provide an `Attempts`/backoff option or document a retry loop. #768, #793, #510.
11. **Never `TRUNCATE` a shared table on behalf of one queue.** Design it in now. Delete one queue's jobs from `job_common` in batches. `TRUNCATE` only a queue's own partition. #593, 12.38.0.
12. **Typed queue handles with generics.** Later milestone, additive. Link `Send` and `Work` payload types through `Queue[T]`. #692.
13. **`Drain(ctx, queues...)` and a next-due lookup.** Later milestone (after M2). #973, #974.
14. **`FindJobs` ordering by `startedOn`.** Later milestone, only if #1029 merges upstream. Keep `FindJobsOptions` a struct so it can be added. #1027.
15. **Group-backlog fetch (#1022).** Later milestone (M5 or after), when it is released upstream and abay supports v49. Until then document that group options cost a backlog scan, as pg-boss 12.41.0 does. Keep the fetch behind an internal strategy that can run two statements and hold per-queue state.
16. **A fail-without-retry helper.** Later milestone. pg-boss's answer is the `deadletter` status in `perJobResults` handlers (`deadLetterJobsByIdWithOutputs`). Port that statement, and expose it in Go as a wrapped error (`abay.DeadLetter(err)`) a handler can return for one job. This uses only existing pg-boss SQL. #516, #474. **(inference: the Go shape is my proposal. pg-boss exposes it only through `perJobResults`.)**
16a. **Index bloat maintenance.** Later milestone (M3 or M6). DESIGN's supervisor scope (expiry, heartbeat, retention) leaves out pg-boss's periodic reindex of bloated job indexes. In a mixed fleet, a Node instance claims and runs it. In a Go-only deployment nobody does, and #876 shows the cost. Either port the reindex pass (its claim is on `version.reindex_on`) or document that Go-only deployments must schedule `REINDEX INDEX CONCURRENTLY` themselves. #876.
17. **Do not reuse `queue.singletons_active` as a fetch filter.** Do not do: it was the cause of #956. Copy the live check in the 12.41.0 fetch.
18. **Do not take an advisory lock on every group fetch to make `groupConcurrency` strict.** Do not do. A contributor measured 8 workers draining a queue in about 3 s with the lock against about 0.75 s without it, and the maintainer rejected advisory locks on fetches. Mixed fleets would not share the lock either. #976.
19. **Do not add job lifecycle events backed by a table.** Do not do. Use `OnJob*` hooks in process, and OpenTelemetry later, if wanted. pg-boss declined a table because of write volume and instance-bound events. #570.

### B. Would break compatibility (listed, not recommended now)

20. **UUIDv7 ids** (#439). Do not do now. Changing the `id` default is a schema change. Inserting v7 ids from abay while the column default stays `gen_random_uuid()` is technically possible, since ids are client-supplied in `insert()`. It would gain insert locality only for abay's own rows. Not worth a divergence.
21. **Strict per-group limits through a counter table or lock** (#976). Do not do. It needs new schema, and Node instances would not respect it.
22. **Group concurrency stored on the queue row** (#659). Do not do. It would need a new column, and pg-boss keeps it per instance by design.
23. **Cancel-children-on-parent-failure flag on `job_dependency`** (#1021). Do not do. Wait for pg-boss's schema decision, then port it.

---

## 6. Where maintenance effort goes

Data: the 60 most recently merged PRs (2026-09-26 to 2026-12-03, about ten weeks) and the release list from 12.30.0 (2026-09-03) to 12.41.0 (2026-12-04).

- **Pace:** 25 core releases in three months (12.30.0 on 2026-09-03 to 12.41.0 on 2026-12-04), often several a week, and eight schema versions (40 to 48). 12.0.0 was 2025-11-09, so 12.x reached its 41st minor version in 13 months. There were also 23 dashboard and proxy releases in the same period.
- **Who:** 16 of 60 merged PRs are the maintainer's, 8 are Dependabot, and 36 come from 29 other people, most of whom contributed once. Several recent issues and PRs say they were written with AI help (#976 "Claude ... writing on behalf of", #937 "GPT-6 Astra", #1029 "OpenAI Codex"). The maintainer reviews with AI too (#984 "I had Claude do some additional work", #937). Reports now routinely include reproductions, EXPLAIN plans and proposed SQL. Reviews hold them to measured plans and tests per policy.
- **What (by count of the 60):** about 10 correctness fixes (redrive, retention, publish, upsert, singleton, stats partitions), 7 lifecycle and shutdown fixes (`stop()` races, start attempts, session setup, listener retry), 5 scheduling fixes or features (DST twice, empty cron, per-second precision, `db` option), 4 group-concurrency fixes, 8 features (pause/resume, `drain()`, `getSubscriptions()`, 14-day expiry, OpenTelemetry, instance registry and stats, bounded maintenance), 10 dashboard and proxy, 4 TypeScript declaration fixes, 3 docs, 8 dependency bumps.
- **Direction (inference):**
  - Operability at scale: bounded reads and batched maintenance, queue throughput stats and histograms, the instance registry, persisted warnings, schema drift detection, OpenTelemetry.
  - Strict concurrency semantics under multi-instance races, each found by an outside reproduction.
  - Workflow features: flows, dead-letter redrive, pause, drain.
  - A commercial "Pro" dashboard (#972).
  
  The cost is churn. The schema, defaults and behaviour change almost weekly. Several fixes changed observable behaviour in patch or minor releases: `findJobs()` capped at 1,000 rows (12.38.0), bulk deletes no longer atomic (12.38.0), cron's first occurrence after storing a schedule (12.40.0), CLI exit codes (12.40.0). The maintainer has named rejecting unsettled `complete()` as a next-major change "a few months" out (#999).
- **For abay:** follow releases, not master. Most 12.x releases carry at least one fix that touches either SQL abay copies or runtime behaviour abay reimplements. A cheap habit: on each pg-boss release, read the notes and diff `src/plans.ts` and the schema manifest against the ported copy, and record in DESIGN which pg-boss release abay's SQL matches. That record has to be an explicit decision, because "12.41.0" will be several releases old within weeks.

---

## Appendix: coverage

- Open issues read in full: #1035, #1027, #1021, #984, #973, #972, #969, #761, #692, #420.
- Open PRs read in full with diffs: #1036, #1034, #1033, #1032, #1029 (the `plans.ts` part of the diff in full, the rest by file list), #1022 (description and review thread in full; the 1,429-line diff by file list only).
- Closed issues opened (82). Read in full (73): #1031, #1023, #1015, #999, #987, #976, #956, #942, #926, #925, #914, #876, #870, #854, #850, #842, #832, #824, #793, #768, #766, #745, #741, #706, #704, #702, #700, #689, #686, #684, #674, #672, #669, #668, #667, #659, #644, #627, #614, #612, #610, #605, #597, #593, #592, #589, #581, #579, #577, #576, #570, #561, #557, #555, #551, #548, #545, #535, #522, #521, #516, #510, #483, #475, #474, #469, #467, #439, #438, #436, #427, #409, #303. Read in part (9; opening report and every maintainer reply, long logs and code skipped): #937, #840, #773, #631, #590, #584, #418, #381, #365.
- Release notes read: 12.30.0 to 12.41.0, the headline items of each, with 12.36.0, 12.37.0, 12.38.0 to 12.38.2, 12.39.0, 12.40.0, 12.40.1 and 12.41.0 in full. Only the matching lines of 12.22.0, 12.26.x and 12.26.3.
- Discussions read: #948, #872, #717, #415, #530 (of 62).
- Not covered: the other 385 closed issues (mostly 2016 to 2023, questions and support requests by title), Discussions beyond the five above, and the diff of PR #1022 beyond its description and review.
