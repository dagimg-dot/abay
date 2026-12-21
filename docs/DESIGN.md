# abay design

abay is a standalone PostgreSQL job queue for Go. Its design and SQL are derived from [pg-boss](https://github.com/timgit/pg-boss) (Node.js, MIT), studied at version 12.41.0, schema version 48. It is not a client for pg-boss databases and does not interoperate with pg-boss.

This document records the decisions. The detail behind them is in `docs/pgboss-study/` (four study notes with `file:line` citations) and in the pg-boss source kept locally at `.reference/pg-boss/` (git-ignored).

## 1. What pg-boss is, in one page

- **Everything is rows in Postgres.** A `queue` table holds queue configuration. A `job` table holds jobs. There is no broker and no leader.
- **Job states:** `created -> active -> completed`, with `retry`, `failed` and `cancelled`. The enum order `created < retry < active < completed < cancelled < failed` is load-bearing: SQL uses `state < 'active'` to mean "queued".
- **Claiming is `SELECT ... FOR UPDATE SKIP LOCKED`** ordered by `priority DESC, created_on`, served by one partial index (`job_i11`). Workers never block each other.
- **Queue policies are partial unique indexes, not code.** Each job row copies its queue's `policy`. Indexes over `(name, singleton_key)` restricted to certain states enforce "one queued job per key" (`short`), "one active job per key" (`singleton`), one per state (`stately`), one across queued and active (`exclusive`), and per-key strict FIFO (`key_strict_fifo`). An insert that would break a policy is dropped by `ON CONFLICT DO NOTHING` and `send` returns no id.
- **Throttle and debounce** are one more unique index on a time-slot column (`singleton_on`).
- **Options are inherited in SQL at insert time:** job option, else queue column, else a constant. The resolved values are copied onto the job row.
- **Fail is `DELETE` plus re-`INSERT`** in one statement. That lets a retry that would violate a policy index fall back to `failed`, and lets a terminally failed job be copied into a dead letter queue.
- **Attempt fencing:** a worker settles a job by `(id, retry_count)`. If the job was re-claimed since, the stale worker's complete/fail/heartbeat affects nothing.
- **Liveness:** `expire_seconds` bounds how long a job may stay active. Optional heartbeats detect a dead worker sooner. A background supervisor fails jobs that miss either.
- **Multi-instance coordination without a leader:** each instance tries a conditional `UPDATE` on a timestamp column (`version.cron_on`, `queue.monitor_claim_on`, `queue.maintain_on`). Whoever's update matches a row does that interval's work for the whole cluster.
- **Cron:** schedules live in a `schedule` table. Exactly-once firing comes from a compare-and-set on `schedule.sent_on` in the same statement that inserts the jobs.
- **Storage:** `job` is list-partitioned by queue name. `job_common` is the default partition. A queue created with `partition: true` gets its own table. DML targets the physical table named in `queue.table_name`.

## 2. Decisions

### D1. abay is a standalone Go project that starts from pg-boss's design

Owner's decisions, 2026-12-05: abay is for Go users only. It does not share a database with Node pg-boss and makes no promise to stay compatible with it. The schema is named `abay` by default, and abay's SQL functions (D7) live in that schema.

What that means:
- Everything is named `abay`: `abay.job`, `abay.queue`, `abay.send(...)`, the NOTIFY channel (`abay_` plus a hash of the schema name) and the advisory-lock key (a hash that includes `.abay.`). An abay instance and a pg-boss instance in the same database do not see each other's notifications or locks.
- The table layout begins as a copy of pg-boss schema 48, because that layout carries the behaviour (see "Why"). From here abay owns it. It may add, change or drop tables, columns and indexes when a feature needs it.
- `internal/schema/testdata/schema.json` began as pg-boss's manifest and is now abay's own. The manifest test compares the installed schema against it string for string, so every schema change is a deliberate edit to that file in the same change.
- pg-boss's dashboard and CLI are not expected to work against an abay database.

Why start from pg-boss's layout and SQL instead of a new design:
- The queue's behaviour lives in SQL. Porting that SQL as written keeps years of fixes for races and deadlocks. Rewriting it would reintroduce them.
- pg-boss's issue tracker and release notes stay useful as a source of bugs to check for and fixes to port, even with no compatibility promise.

Costs, accepted:
- abay carried pg-boss's background async migrations (BAM) unused: the `bam` table, the `job_table_run_async` function that fills it, and the `version.bam_on` claim column. They were dropped from schema version 1 before its release, so the drop needed no migration. `DeleteQueue` skips pg-boss's step that deletes a dropped table's unfinished `bam` rows. The `instance` table is used by the instance registry since M6c, and the `warning` table by warning persistence since M6c.
- Once version 1 is released, a copied object abay stops using is dropped in a numbered migration, not ad hoc.

Schema versions and migrations:
- abay numbers its own schema versions, starting at 1. Version 1 is the pg-boss 48 layout, `'every'` as a schedule kind, and the D7 functions, with `instance.go_version` where pg-boss has `node_version` (changed in M6c, before any release) and without BAM (dropped before any release).
- abay owns its migrations: `Start` installs on an empty database and upgrades an older abay schema step by step under the install advisory lock. A schema newer than the binary knows is refused with a clear error, because abay's own later versions are not guaranteed to be additive.
- abay calls the functions installed in the database (`create_queue`, `delete_queue`, `job_now`) and never inlines their bodies, so a queue partition always gets the indexes of the installed version.
- At start, abay warns about expected indexes that are missing or not yet valid.
- The ported SQL matches pg-boss **12.41.0**. On each pg-boss release, read the notes and diff `src/plans.ts` for race and deadlock fixes worth porting. This is for quality, not compatibility.

### D2. Coordination between abay instances

Whichever abay instance wins a claim does that work for every instance on the schema. Every instance runs the supervisor and scheduler by default (`Supervise` and `Schedule` are true), and the claims keep them from doing the same work twice. A deployment can turn either off on some instances, for example on short-lived workers. There is no mixed fleet with Node pg-boss to account for.

### D3. pgx v5 is the only runtime dependency

- `github.com/jackc/pgx/v5` with `pgxpool`. No ORM, no assertion library, no cron library, no RRULE library.
- Every data method accepts an optional caller-owned transaction. The abstraction is one small interface satisfied by `*pgxpool.Pool`, `*pgx.Conn` and `pgx.Tx`:

```go
type DB interface {
    Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
    Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
    QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}
```

- No multi-statement SQL strings at runtime, so any `pgx.Tx` works. Where pg-boss sends `BEGIN; ...; COMMIT` as one string, abay opens an explicit transaction and runs the same statements in order.
- abay never issues `BEGIN`/`COMMIT` on a caller's transaction.
- JSON parameters are bound as text with an explicit cast (`$n::text::jsonb` or `$n::text::json`), so behaviour does not depend on a driver's type mapping. pg-boss was broken three times by drivers encoding JSON differently.

### D4. SQL is ported statement for statement

- Keep each statement's structure, CTE shape, predicates, ordering and locking clauses as pg-boss has them for plain PostgreSQL. Do not "simplify" a statement: its shape usually encodes a race fix. The study notes explain the reason for most shapes.
- Drop the branches for CockroachDB, Citus, YugabyteDB and PGlite.
- Bind every value as a parameter, including where pg-boss interpolates a literal. pg-boss 12.40.1 fixed a SQL injection through `createQueue()` options. Queue creation is `SELECT <schema>.create_queue($1, $2::text::jsonb)`.
- Schema and table names are identifiers and must be interpolated, so they are validated first: schema by pg-boss 12.41.0's rule (bare names of word characters not starting with a digit, or quoted names without `" ' % $ . \` or control characters, at most 50 bytes), table name against `^(job_common|j[0-9a-f]{56})$`, queue names against `^[\w.\-/]+$`.
- All timestamps come from `<schema>.job_now()`, never `now()`.
- Never `TRUNCATE` a shared table on behalf of one queue. One queue's jobs are deleted from `job_common` in batches. Only a queue's own partition may be truncated.
- Maintenance work (expiry, retention, bulk deletes) runs in batches, each batch in its own transaction, so an outage never becomes one long transaction.

### D5. Go-shaped API, pg-boss semantics

The API is idiomatic Go, not a transliteration. Semantics, defaults, limits and error conditions follow pg-boss.

- `context.Context` first on every call. Cancellation replaces `AbortSignal`.
- Durations are `time.Duration` in the Go API and whole seconds in the database.
- Optional settings where "unset" differs from the zero value are pointers, with a helper `abay.Ptr(v)`.
- `Send` returns `(id string, err error)`. An empty id with a nil error means the job was dropped by a policy or throttle, which is pg-boss's `null`.
- Payloads go in as any JSON-marshalable value and come out as `json.RawMessage` with `job.Unmarshal(&v)`.
- Errors and warnings go to hooks on `Config` (`OnError`, `OnWarning`). A missing hook never crashes a loop. With `Config.PersistWarnings` the warnings are also written to the `warning` table (see "Warning table").
- Sentinel errors for conditions callers branch on, for example `ErrQueueNotFound`.

Rules taken from pg-boss's issue tracker (`docs/research/pgboss-issues.md`), where abay is stricter than pg-boss 12.41.0 on purpose:

- **Settling nothing is an error.** `Complete`, `Fail`, `Cancel` and `Touch` given fetched jobs return their result and an error wrapping `ErrNotSettled` when fewer jobs were settled than requested. A caller's transaction then rolls back without extra code. pg-boss returns `affected: 0` silently and plans this same change for its next major. Inside abay's own worker loop the same outcome is a warning, because it means the job expired or was re-claimed while the handler ran.
- **Booleans that default to true are never plain `bool` fields.** The zero value of `bool` is false, so a plain `Supervise bool` would silently disable supervision. Use an inverted name (`NoSupervise`) or `*bool`.
- **Job output is wrapped by its marshaled JSON, not its Go type.** A JSON object is stored as is. `null` is stored as SQL NULL. Anything else, including a `time.Time` or any type whose `MarshalJSON` yields a non-object, is stored as `{"value": ...}`.
- **Errors say whether they are transient.** The error passed to `OnError` carries the operation, the queue, and whether it is transient (connection loss, server shutdown, deadlock, serialization failure). No background loop exits on an error: it reports, backs off and continues.
- **`Start` can be retried.** A failed `Start` leaves the client in a state where `Start` can be called again. Caches start empty, never nil.
- **`FindJobs` and other list calls take an options struct**, so ordering and filters can be added later without breaking callers.

Sketch (names can be refined during implementation, semantics cannot):

```go
abayClient, err := abay.New(abay.Config{ConnString: "postgres://...", Schema: "abay"})   // Schema is optional; "abay" is the default
err = abayClient.Start(ctx)                 // installs or checks the schema, starts background loops
defer abayClient.Stop(ctx)                  // graceful: waits for in-flight jobs, then fails what is left

err = abayClient.CreateQueue(ctx, "email", abay.QueueOptions{RetryLimit: abay.Ptr(5)})
id, err := abayClient.Send(ctx, "email", payload, abay.SendOptions{StartAfter: 30 * time.Second})

// inside the caller's own transaction
id, err = abayClient.Send(ctx, "email", payload, abay.SendOptions{DB: tx})

workID, err := abayClient.Work("email", abay.WorkOptions{BatchSize: 10},
    func(ctx context.Context, jobs []*abay.Job) error { ... })

jobs, err := abayClient.Fetch(ctx, "email", abay.FetchOptions{BatchSize: 5})
res, err := abayClient.Complete(ctx, "email", jobs, output)   // fenced to the fetched attempt
```

### D6. Tests run against real PostgreSQL

- Integration tests connect to `ABAY_TEST_DATABASE_URL`, default `postgres://abay:abay@127.0.0.1:5466/abay?sslmode=disable` (the local `abay_testdb` container).
- Each test gets its own schema with a random name and drops it afterwards, so tests run in parallel and leave nothing behind.
- The installed schema is compared against abay's manifest (`internal/schema/testdata/schema.json`, which began as a copy of pg-boss's): tables, columns, constraints, index definitions, function bodies, enum order.
- The suite passes with the race detector on PostgreSQL 13.23, 14.25, 15.20, 16.16, 17.12 and 18.7 (the `postgres` Alpine images). No code change was needed for the older versions.
- CI (`.github/workflows/ci.yml`) runs the suite with the race detector on the current Alpine image of each major version from 13 to 18, one job per version, with the data directory on tmpfs. A lint job checks `gofmt`, `go vet` and `go mod tidy`.
- Behaviour tests follow pg-boss's test suite (`.reference/pg-boss/test/*Test.ts`) as the specification for edge cases.
- No mocks of the database.
- Timing tests must pass on slow, shared runners without proving less:
  - A wait for an outcome that must come allows 30 seconds and returns as soon as the outcome is seen.
  - A test of a fast path (a worker wake-up, a schedule reload, a flow release, a lease handover) asserts the outcome well before the slow path it replaces could produce it. The slow path is made long for this, such as a 30s polling or claim interval or an hour's flow interval, and the bound is usually a third of it. The measured latency is logged, not bounded.
  - A test that something does not happen uses a test clock where the package has one (`clocktest`, the `job_now()` test clock), or a window long enough to mean something.
  - A test that depends on the order of goroutines waits on the event itself, such as a hook, a fetch count or `pg_stat_activity`, never on a fixed sleep.

#### Side-by-side tests against pg-boss

`compat/` runs abay and pg-boss 12.41.0 side by side and compares them. It is opt-in: the test needs Node.js and is skipped unless `ABAY_PGBOSS_DIR` points at an install of the pinned pg-boss (the docs' "Development" page, `docs/src/content/docs/reference/development.md`). CI does not run it.

- A Node driver (`compat/driver.mjs`) runs pg-boss and takes one JSON request per line. The Go test runs abay in-process. Each sequence gives each side its own schema and drops both afterwards, failed or not.
- A seeded generator builds sequences over what both libraries have: queue create, update, delete, pause, resume and read; send, insert, fetch (batch, priority range, group filter, ignore start after), complete, fail, cancel, resume, retry, delete and touch, fenced or not, with output; job reads and searches; update and upsert by id and by key; subscribe, unsubscribe and publish; redrive and its preview; flows and flow resolution; maintenance passes; and moving the clock. The ids are the generator's, including some that repeat, a malformed one and one that matches nothing, and the queues cover every policy, partitions, dead letter queues, retries with backoff, expiry, retention and deletion.
- After every step the test compares the two results and then the rows of `job` (every partition), `queue`, `job_dependency` and `subscription`, column by column, and reports the first field that differs. A divergence is shrunk by delta debugging to a short list of steps that still diverges the same way.
- Time is the same on both sides. Both libraries read all time through `job_now()`; the test replaces it in both schemas with a function that returns a literal instant, moved one second before every step and further for a clock step, and sets pg-boss's JavaScript clock (its `clock` option) to the same instant. The monitor and maintenance intervals are one second, so the claim of each pass behaves the same.
- Ids are the same on both sides: a job the generator names gets the same uuid in both, a job a library names itself is labelled by the job it came from (a dead letter copy, a redriven job) or else by its queue and creation order, so the two labels meet. `random()`, which only the retry backoff jitter reads, returns 0.5 through a function earlier in the connection's `search_path`. Jobs of one queue created in the same instant get created times a microsecond apart in the same order on both sides, because both fetch by `created_on` with no tie-break.
- The driver runs with `TZ=UTC`, because node-postgres reads a `timestamp without time zone` (the throttle slot `singleton_on`) as local time.
- Normalized, as documented differences: a job's `data` cleared by an update (SQL NULL in abay, a jsonb `null` in pg-boss, "Update and upsert (M5d)"); `ErrNotSettled` from a fenced settle that settled nothing, compared as its result (D5); pg-boss's `insert` returning `null` where abay returns no ids; the error each library gives for the same refusal (a missing queue or dead letter queue, a queue in use, a `key_strict_fifo` job without a key, a duplicate id in a batch, a refused flow); the redrive result, of which only the count of moved jobs is pg-boss's; and the order of `singletons_active`, an `array_agg` with no `ORDER BY`.
- Skipped on both sides, so the two stay in step: an update or upsert in a queue whose queued job shares its id with a queued job of another queue on the same table (pg-boss edits both, "Update and upsert (M5d)"); an update or upsert that sets a group without a tier in a queue holding a queued job with a tier (abay clears the tier, pg-boss keeps it, the same section); a redrive or preview that would send a job with no singleton key to a `key_strict_fifo` queue ("Dead letter redrive (M5b)"); a publish of a job with no key to an event with a `key_strict_fifo` subscriber and another subscriber ("Pub/sub (M5c)").
- Not compared: what neither library guarantees across implementations, such as worker loops, LISTEN/NOTIFY, schedules, leader election, instance and warning tables, queue statistics history and index rebuilds.
- Kept as intentional differences, each checked for its own answer on both sides:
  - A malformed job id. abay checks every id is a uuid before it looks the queue up and refuses a malformed one with `ErrInvalidArgument`, for every call that takes ids. pg-boss reports a missing queue first, then lets PostgreSQL refuse the cast (SQLSTATE 22P02), and its update on a queue with no rows never casts and updates nothing. abay's answer names the mistake, the same for every call and every queue.
  - A maintenance pass over a queue that does not exist. `Client.Supervise` returns `ErrQueueNotFound`; pg-boss's `supervise(name)` runs a pass over nothing. A misspelt queue name fails instead of looking maintained.

#### Concurrency tests

`TestStress` (`stress_test.go`, `stress_load_test.go`, `stress_check_test.go`) runs randomized rounds of concurrent load and checks them afterwards. It lives in the root package to share its test helpers and to read the unexported outputs abay writes when it stops a job at shutdown. A short round runs with the suite; the long mode and its knobs are on the docs' "Development" page (`docs/src/content/docs/reference/development.md`).

- A round's seed picks its configuration: several clients (three by default, up to eight) with their own pools on one schema, some supervising, some resolving flows, some without LISTEN; and queues of every policy (standard, short, singleton, stately, exclusive, key_strict_fifo), with keys, priorities, partitions, group concurrency (global with tiers, and local), retries with and without backoff, a dead letter queue, deletion after completion, heartbeats, flows and a pub/sub event.
- The load, on the real clock with one and two second expiries and fast polling: producers send, insert, send in transactions that commit or roll back, defer jobs, upsert by key, update, publish, create flows (also depending on existing jobs), and cancel, resume, retry, delete, complete and fail jobs by id. A per-key producer feeds the key_strict_fifo queue and clears its failed keys. Manual fetchers fetch, touch and settle by hand. Maintenance runs `Supervise` from every client at once, pauses and resumes queues and changes queue options. Handlers succeed, fail once or every time, panic, set output, run past their expiry, block until their claim is lost, or sleep past it and then settle (a late settle); some retries run for a few hundred milliseconds so a late settle meets a live claim. Producers hold off a queue with 80 queued jobs (a key_strict_fifo key with 6), so a round of any length drains in bounded time. The round then resumes every queue and waits until nothing is left to run.
- What is recorded: each handler run (job, attempt, client, `Work` call, start and end), a tag it writes into the job's output or error, every producer operation and settle with its result, and, from an audit trigger on the job table, every insert, update and delete with its transaction. Row changes of one job are in commit order, since its row lock orders them. A fail is a delete and insert of the same id in one transaction and is read as one change. A sampler reads the policy conditions every 20 ms in one snapshot.
- Invariants, each a failure of the test:
  - No job lost: every committed send has an insert and no rolled-back send has one; at the end each job is completed, cancelled, failed or deleted (by the test, or by deletion after completion), or still queued only because a flow parent never completed or its key_strict_fifo key holds a failed job; no claim stays open; no client reports an error.
  - Each job's changes follow the state machine: a claim raises the retry count when the job ran before; an active job changes only by a heartbeat, a give-back, a settle or expiry; a cancelled job comes back only by a resume and a failed job only by a retry that raises its limit; a failure retries while attempts remain, waits within the retry delay or backoff bounds, and ends failed when none remain.
  - No job in two handlers at once: two runs of one job overlap only when the earlier claim was taken over (expired or timed out) and the later run is a later attempt.
  - Every claim reaches exactly one handler, except a job given back past a group limit, or one settled by id before the give-back.
  - Fencing: a fenced settle changes only the attempt it was fetched at. A late settle of a taken-over claim reports not settled and changes nothing.
  - Dead letters: each job failed for good on a queue with a dead letter queue gets exactly one copy, in the same transaction, naming its source and retry count.
  - Policies hold at every moment, both in the sampler and in a sweep over the handler runs whose claims were live: one active job per key on singleton, stately (one per state), exclusive and key_strict_fifo queues, one queued job per key on short queues, one queued upserted job per key; group limits (by tier) across all clients, and local limits per `Work` call.
  - key_strict_fifo: a key's job is first claimed only after every earlier job of the key finished, except a queued job failed by id, which moves to retry and so becomes its key's head.
  - Flows: a child is released only after all its parents completed, and a child still blocked has a parent that never completed.
- Proven to bite by breaking abay on purpose: an unfenced complete, a claim without row locks, a key_strict_fifo fetch that ignores the key's head, and a group fetch that skips its give-back each fail the test.

#### Crash tests

`crash/` checks that abay recovers from crashes without losing or wedging jobs. It is opt-in: it needs Docker and is skipped unless `ABAY_CRASH=1` (the docs' "Development" page, `docs/src/content/docs/reference/development.md`). CI does not run it. Each test starts its own server in a container named `abay_crash_*` on a port from 5520 to 5529, with fsync off. Every container and volume is removed when the test ends, failed or not, and the package removes leftovers of an interrupted run before it starts and after it ends. Nothing else is touched: every docker command names a container or volume of the package.

The scenarios:

- **A backend killed** (`TestBackendCrash`, on PostgreSQL 18 and 13). One backend gets SIGKILL, so the postmaster ends every session and runs crash recovery. Each kill is timed to land in a chosen statement: the killer holds a lock the statement needs, waits in `pg_stat_activity` until the statement waits on it, and kills that backend. That way it lands in a fetch, a complete batch, a fail batch, a supervise pass, a flow release, the scheduler's claim and a Leader renewal. A commit that is durable but never acknowledged is trapped the same way: `synchronous_standby_names` names a standby that does not exist, so the commit waits in `SyncRep` after its WAL is written. That covers a fetch, a complete and a caller's transaction holding a `Send`. A caller's transaction is also killed while open, and two more kills land in whatever runs. Three clients run a steady load meanwhile: sends, batch work with handlers that fail, caller transactions, flows, fetches that are never settled, manual fetch and fenced complete in a transaction, a Leader and a sub-second schedule.
- **The server restarted** (`TestServerRestart`), with its data on a small named volume. One fast shutdown (SIGINT) and one immediate one (SIGQUIT) for two seconds each, then an immediate shutdown that lasts four times the jobs' expiry. During that one a fourth client starts and has to wait for the server. A fifth client's three `Start` attempts end before the server is back: its `Start` must fail with a transient error and succeed when called again.
- **The server frozen** (`TestServerPause`). `docker pause` freezes it for longer than the jobs' expiry, a job heartbeat and the Leader lease. Nothing fails while it is frozen: statements and new connections hang. A client with workers and a Leader is stopped with `context.Background()` a second into the freeze.
- **A client process killed** (`TestClientKill`). The test binary runs again as a child process with a client that holds jobs in its handlers (some with heartbeats), has a transaction open with a `Send` and a `Fetch` in it, and holds a Leader lease and the scheduler's claim. The child gets SIGKILL, and a client in the test process has to take over. A second life of the child under the same name then has to count the crash.

What the scenarios check:

- Every job ends as its options say. Jobs without failures complete. A job that always fails is failed after its retries and copied once to its dead letter queue, where the copy completes. A job created in a caller's transaction exists exactly when the transaction committed, together with the row the transaction wrote. A commit whose outcome the caller never learned is checked for both together.
- Nothing stays active past its expiry plus a maintenance pass, and the test waits no longer than that, plus 30 seconds, for the last job.
- Nothing completes twice. A job settled in a transaction with a fenced `Complete` writes one row per attempt, and no job has rows from two completed attempts. A flow child never starts before its parent completed.
- Every client recovers by itself, timed from when the server accepts connections again. Workers handle new jobs, the LISTEN connection delivers a NOTIFY sent from SQL to a worker that polls once in ten minutes, a Leader ticks, the scheduler creates a job, a flow child is released and the registry records a heartbeat.
- A Leader whose lease ran out stops ticking: no tick starts more than one `LeaseTTL` into a freeze, and no two ticks run at once.
- A handler running when the server froze ends at its `ExpireIn` by the worker's clock, during the freeze, with cause `ErrHandlerTimeout`.
- A killed client's jobs are fetched again after their expiry or a missed heartbeat. A job fetched in its open transaction comes back as its first attempt. Its registry row goes quiet without being marked stopped.
- `Stop` with `context.Background()` returns, also while the server is frozen. It is bounded by `StopTimeout` plus `StopHandlerWait` plus the steps that run one after another: a Leader's release (`LeaseTTL`), and 5 s shared by every wait on the database after the handlers: the workers' flush, the supervisor's hand-back, the registry's stop mark, the warning writes and the closing of the pool. The test logs how long `Stop` spent in each step. Afterwards, once the server thaws, no goroutine of abay or pgx is left.
- Errors arrive through `OnError` and none is a panic.

Each test logs what it did: every kill with the statement it landed in, how long each part took to recover, and the accounting of jobs sent, completed, retried, failed and dead-lettered, takeovers and Leader ticks.

Two bugs were found this way and fixed, each with a regression test in the normal suite. A `Leader`'s release on `Stop` ran on `Stop`'s own context, so `Stop(context.Background())` hung while the server did not answer. The release now gets at most `LeaseTTL`. The registry waited for a heartbeat in flight until its 30 s timeout, and now cancels it.

Not covered: a cut network (`docker network disconnect`). For abay's statements it looks like the frozen server: they hang until a timeout or TCP gives up. What it adds is on the server: the backend of a vanished client that was idle in a transaction keeps its locks until TCP keepalive or `idle_in_transaction_session_timeout` ends it. Replica failover is not covered either. It would need a primary and a streaming replica, a promotion, and a connection string that follows the primary (several hosts with `target_session_attrs=read-write`), and it would add one question: whether a commit acknowledged by the old primary survives on the new one, which depends on synchronous replication, not on abay.

### D7. A SQL function that creates jobs (abay addition)

pg-boss has no SQL function for sending a job. Its installed functions are `create_queue`, `delete_queue`, `job_now` and three partition helpers. Its documentation (`docs/sql/job-table.md`) tells other clients and triggers to `INSERT` into the job table directly. A plain `INSERT` is wrong in ways that do not show until production:

| What `send()` does | What a plain `INSERT` does |
|---|---|
| Copies the queue's `policy` onto the job; the unique indexes that enforce singleton, short, stately, exclusive and strict FIFO only apply to rows that carry it | Leaves `policy` NULL, so the queue's policy is silently not enforced for that job |
| Resolves retry limit, retry delay and backoff, expiry, retention, heartbeat and dead letter from job option, then queue, then default | Uses the column defaults and ignores the queue's settings |
| Computes the throttle or debounce slot (`singleton_on`) | Leaves it NULL, so throttling does not apply |
| Returns no id when a policy or throttle drops the job | Raises a unique violation, which aborts the caller's transaction |
| Sends NOTIFY when the queue has `notify` and the job is due | Sends nothing, so workers wait for the next poll |

abay installs functions that run the same statements its Go `Send`, `Insert`, `Publish` and `Upsert` run:

```sql
SELECT abay.send('orders.assign', '{"orderId": 42}');                              -- returns the job id, or NULL when dropped
SELECT abay.send('orders.assign', '{"orderId": 42}', '{"startAfter": 30, "singletonKey": "42"}');
SELECT abay.send_batch('orders.assign', '[{"data": {...}}, {"data": {...}, "priority": 5}]');   -- returns the ids created
SELECT queue, id FROM abay.publish('user.signed-up', '{"userId": 7}');            -- one row per subscribed queue, id NULL when dropped
SELECT id, inserted FROM abay.upsert('article', '{"v": 2}', '{"singletonKey": "a-42"}');  -- the job edited or inserted
```

`publish(event text, data jsonb DEFAULT NULL, options jsonb DEFAULT NULL) RETURNS TABLE (queue text, id uuid)` was added in M5c, as part of schema version 1, which is not released yet. It returns the queue with each id rather than `SETOF uuid`: the `id` option, when given, is the job's id in every queue (the primary key is `(name, id)`), so ids alone cannot say which queue got a job, and a NULL id names the queue that dropped it, as `send` returns NULL.

`upsert(queue text, data jsonb DEFAULT NULL, options jsonb DEFAULT NULL) RETURNS TABLE (id uuid, inserted boolean)` was added in M5d, also as part of the unreleased schema version 1. It runs Go's `Upsert` loop inside the function: update, insert when nothing matched, update again when the insert was refused. It returns one row per job edited (`inserted` false) or the one job inserted (`inserted` true), modelled on pg-boss's `UpsertResponse` (`jobs`, `updated`, `inserted`). A row set rather than one id, because `match: "all"` edits several jobs, and no row when nothing matched and the queue refused the insert, as `send` returns NULL for a dropped job. No SQL `update` function is added: `upsert` covers editing from SQL, and an edit that must not insert is rare enough to leave to Go until someone asks.

Rules:

- **Inside the abay schema.** The functions are installed in the same schema as the tables (`abay` by default, or whatever `Config.Schema` names), so there is one schema to grant on, back up and drop. This is the owner's decision; an earlier draft kept them in a separate schema.
- **Installed with the schema.** They are part of schema version 1 and are created with the tables, always. There is no switch to leave them out.
- **One source.** The function body is generated from the same statement builder as Go's `Send` (`internal/plans`): `send` and `send_batch` embed `InsertJobs`, `publish` embeds `PublishJobs`, the statement of Go's `Publish`, and `upsert` embeds `InsertJobs` (with `upsert_by_key` when it targets a key) and `UpdateJob`, the latter as a `format()` template filled with the same parts Go's builder joins, which a unit test checks for every variant. Option keys are the ones those builders already read: `id`, `priority`, `startAfter`, `singletonKey`, `singletonSeconds`, `singletonNextSlot` (debounce, `send` and `publish` only), `groupId`, `groupTier`, `deadLetter`, `retryLimit`, `retryDelay`, `retryBackoff`, `retryDelayMax`, `expireInSeconds`, `retentionSeconds`, `deleteAfterSeconds`, `heartbeatSeconds`. `upsert` takes these without `singletonSeconds` and `singletonNextSlot` (an edit keeps the throttle slot, as pg-boss's `UpdateOptions` leaves them out), plus `match`. A JSON null is a missing key for every function, except in `upsert`'s `deadLetter`, `heartbeatSeconds` and `retryDelayMax` (`upsertClearKeys`). There a JSON null clears the value of an edited job, as Go's `Update` clears it, and an absent key keeps it. That is how pg-boss's `updateJob` reads its payload: `(o.data -> 'key') IS NOT NULL` holds for a JSON null. On an inserted job the null inherits the queue's setting, as Go's `Upsert` inserts it.
- **Transactional.** It is plain DML in the caller's transaction, so a trigger, a `pg_cron` entry, `psql`, or a service in any language can enqueue atomically with its own write. Jobs created this way are ordinary abay jobs, worked by Go workers like any other.
- **Errors.** Unknown queue or dead-letter queue raises SQLSTATE `QB001`. An unknown option key, a wrong type or an out-of-range value raises `22023` and names the key, so a typo is not ignored. A dropped job returns NULL and never raises. `publish` raises `22023` for an empty event, and for a job without `singletonKey` when a `key_strict_fifo` queue is subscribed (no queue then gets the job). An event nobody subscribes to returns no rows. `upsert` raises `22023` for both or neither of `id` and `singletonKey`, `match` without `singletonKey`, and a missing `singletonKey` on a `key_strict_fifo` queue.
- **Permissions.** `SECURITY INVOKER`. The minimal grant set, found by adding only what each permission error demanded and tested with a restricted role (each grant is revoked in turn and a call must fail), is:

  ```sql
  GRANT USAGE ON SCHEMA abay TO app;
  GRANT EXECUTE ON FUNCTION abay.send(text, jsonb, jsonb) TO app;
  GRANT EXECUTE ON FUNCTION abay.send_batch(text, jsonb) TO app;
  GRANT EXECUTE ON FUNCTION abay.job_now() TO app;
  GRANT SELECT ON abay.queue TO app;
  GRANT INSERT, SELECT (id, start_after) ON abay.job_common TO app;
  -- and, for each queue created with its own partition, the same grant on its table:
  -- SELECT table_name FROM abay.queue WHERE name = '<queue>';
  ```

  `publish` needs `USAGE`, `job_now` and `queue` from the set above, and:

  ```sql
  GRANT EXECUTE ON FUNCTION abay.publish(text, jsonb, jsonb) TO app;
  GRANT SELECT ON abay.subscription TO app;
  GRANT INSERT, SELECT (name, id, start_after) ON abay.job TO app;
  ```

  It inserts through the parent job table, and PostgreSQL checks privileges only on the table a statement names, so `publish` needs no grant per partition. Its column `SELECT` covers those three columns of every queue's jobs through the parent.

  `upsert` needs `send`'s grants on each table it upserts into, and:

  ```sql
  GRANT EXECUTE ON FUNCTION abay.upsert(text, jsonb, jsonb) TO app;
  GRANT SELECT (name, state, singleton_key, created_on, priority, keep_until, expire_seconds, deletion_seconds, retry_limit, retry_delay, retry_backoff, retry_delay_max, dead_letter, heartbeat_seconds, group_id, group_tier) ON abay.job_common TO app;
  GRANT UPDATE (data, priority, start_after, keep_until, expire_seconds, deletion_seconds, retry_limit, retry_delay, retry_backoff, retry_delay_max, dead_letter, heartbeat_seconds, group_id, group_tier) ON abay.job_common TO app;
  -- and the same SELECT and UPDATE on each partitioned queue's own table
  ```

  The update names the queue's own table, as the insert does, so the grants are per table. Each column `SELECT` is one the update matches on, orders by, returns or keeps (`col = COALESCE(new, job.col)` reads `col`). Each `UPDATE` column is one it assigns. `data` is assigned only when the call passes data and is never read, which is why the statement does not name `data` otherwise (see M5d): the role still cannot read other jobs' payloads. It can change the listed columns of any job of the table directly, which `UPDATE` on those columns allows and `SECURITY INVOKER` cannot prevent.

  The `SELECT` on the job table is column-level (`id` for `RETURNING`, `start_after` for the NOTIFY check, and for `publish` also `name`), so the role cannot read other jobs' data. The `EXECUTE` grants only matter once `EXECUTE` has been revoked from `PUBLIC`. The test reads these statements from `doc.go`, so documentation and test cannot drift apart, and revokes each privilege of the set, one column at a time for the column grants. A `SECURITY DEFINER` variant, which would let a role enqueue with `EXECUTE` alone, is left for later because it must come with `REVOKE ... FROM PUBLIC` and a pinned `search_path` to be safe.
- **Schema changes.** The functions belong to the schema version. A migration that changes the job table replaces them in the same step, so they cannot go stale.
- **Test.** For every policy and a matrix of options, a job created by `abay.send` must equal, column by column apart from id and timestamps, a job created by Go's `Send`. The same holds for each queue's job from `abay.publish` against Go's `Publish`, for each queue's job from Go's `Publish` against Go's `Send` to that queue, and for a job inserted or edited by `abay.upsert` against Go's `Upsert`.

### D8. Schedules faster than once a second (abay addition)

pg-boss's floor is one second (`precision: 'second'`, since 12.39.0). The instance that wins the cron claim holds a lease and ticks on a one-second grid while it lasts. Nothing below one second exists, and worker polling cannot go below 500 ms.

abay adds interval schedules:

```go
abayClient.ScheduleEvery(ctx, "dispatch.tick", 250*time.Millisecond, data, abay.ScheduleOptions{})
```

- **Occurrences** are the multiples of the interval since the Unix epoch, so every instance computes the same instants with no shared state. The lease holder runs one timer per distinct interval and files each occurrence with the same compare-and-set on `schedule.sent_on` that cron uses, so an occurrence is created at most once across a lease handoff.
- **Floor: 100 ms.** Each occurrence is one insert and one cursor update. Below that, a row per tick costs more than it is worth; see the last point.
- **Storage** is a `schedule` row with `kind = 'every'` and the interval as text in the `cron` column (`250ms`). The table's CHECK constraint gains `'every'` as a third kind. This is abay's first change to the copied layout and is part of schema version 1.
- **Missed ticks are skipped, always.** After a lease handoff (up to the cron claim interval, 30 s by default) the new holder starts from the current occurrence. It never files the backlog.
- **Schedule changes reach the holder at once.** The statements that store and remove schedules send a NOTIFY on the schema's channel with the payload `schedules:changed`, which no queue name can match because it holds a colon. It commits with the write, so a rolled-back transaction sends nothing. The holder's listener hands it to the scheduler, which reads every schedule again and replaces its caches without a new claim; a write on the holder's own pool, and `DeleteQueue` there, call the same reload directly. An instance without the lease ignores it. It is a hint: a lost notification, or `ListenNotify` off on the holder, leaves the change to the next claim. Reads that replace the caches are serialized with their swaps, so an older read never overwrites a newer one, and the compare-and-set on `sent_on` still guards every occurrence. pg-boss reads schedules only at the next pass.
- **Pickup latency** is what the worker adds on top. It depends on the wake-ups in "What wakes a worker": local send, NOTIFY on the queue, and a polling floor abay can set lower than pg-boss's 500 ms. An interval schedule requires the queue to have `notify` set, and `ScheduleEvery` says so in its error.
- **Overlap.** If a tick takes longer than the interval, jobs pile up. `ScheduleEvery` refuses a queue whose policy is `standard` unless `AllowBacklog` is set; `short` (at most one queued job) is the recommended policy, so a slow tick drops the next one instead of queueing it.
- **When a job per tick is the wrong tool.** For work that needs no durable record per tick (a dispatch loop that re-reads current state each time), `abayClient.Leader(ctx, name, interval, fn)` runs `fn` in process on whichever instance holds a lease, with no job rows at all. This is the better fit below 100 ms and for loops where a skipped tick is harmless.

How `Leader` works:
- **One row per name** in a new table `leader (name text primary key, holder uuid not null, expires_on timestamptz not null)`, part of schema version 1.
- **Claim and renew** are one statement: insert the row, or take it over when it is ours or has expired by `job_now()`. The lease lasts `LeaseTTL` (default 5 s) and the holder renews it every third of that. The tick interval is independent of the lease, so a 20 ms loop still writes to the database only about once every 1.7 s.
- **Ticks** run in process on a fixed grid while the lease is held. Ticks never overlap: a tick that is still running when the next is due makes that one skipped, and skipped ticks are not replayed.
- **Losing the lease** (a renewal fails, or does not confirm before the lease's own expiry by this process's monotonic clock, with a safety margin) cancels the context of a running tick and stops ticking until the lease is won again. This bounds, but cannot eliminate, the window in which two instances both believe they lead: `fn` must tolerate a rare overlapping run, as with any lease.
- **Failover** takes up to `LeaseTTL`. A clean `Stop` deletes the row so another instance takes over at its next attempt.
- **Errors and panics** from `fn` go to `OnError` and do not end leadership.

## 3. Package layout

Owner's decision, 2026-12-07: keep the layout as it is. The public package lives in the repository root, with its tests beside it. A restructure to a slim root was considered on 2026-12-05 and cancelled before any file moved.

The root has to hold the public package, because a Go package's import path is its directory, and users import `github.com/dagimg-dot/abay`. Keeping the package's source and tests there is the common layout for Go libraries. Root-level Go files on each project's default branch, counted through the GitHub API on 2026-12-07:

| Library | Go files in the root | Of them tests |
|---|---|---|
| redis/go-redis | 301 | 218 |
| riverqueue/river | 83 | 55 |
| gin-gonic/gin | 40 | 21 |
| hibiken/asynq | 38 | 18 |
| uber-go/zap | 38 | 22 |
| abay | 36 | 19 |
| jackc/pgx | 34 | 22 |
| nats-io/nats.go | 20 | 6 |
| go-chi/chi | 10 | 5 |

```
abay/
  NOTICE  go.mod
  doc.go  client.go  config.go  errors.go      the public package: exported types and Client methods,
  queue.go  cache.go  job.go  find.go          with each file's tests beside it (*_test.go)
  send.go  update.go  fetch.go  settle.go
  redrive.go  pubsub.go  flow.go
  worker.go  worker_manager.go  worker_loop.go
  schedule.go  leader.go  supervise.go  stats.go
  registry.go  instance_metrics.go
  internal/
    pgdb/                 DB interface, transaction helper, advisory-lock helper, error classification
    schema/               install SQL, versions and migrations, name validation
    plans/                SQL builders for every statement
    supervisor/           monitor pass (statistics, expiry, heartbeat), maintain pass (retention), vacuum check
    cron/                 cron expression parser and per-instant matcher, DST rules
    rrule/                RFC 5545 recurrence rule parser and evaluator, standard library only
    timekeeper/           schedule pass: claim, due evaluation, sent_on compare-and-set send
    leader/               lease engine behind Client.Leader
    listener/             LISTEN/NOTIFY connection with heartbeat and reconnect
    resolver/             flow resolver: interval claim, hinted passes, batches per table
    claimtimer/           pacing of the interval claims, with a fake clock for tests
    testdb/               test helper: connect, create a throwaway schema, clean up
  docs/
    DESIGN.md             this file
    pgboss-study/         study notes on pg-boss 12.41.0
    research/             tracker survey and the Go landscape briefing
```

Rules:
- Internal packages do not import the root package. The root wires them together. This keeps each area compilable and testable on its own.
- Anything that is not public API goes under `internal/`, so users cannot depend on it and it can change freely.
- Tests sit beside the code they test.

A started client runs its components in this order: queue cache, listener, supervisor, flow resolver, workers, scheduler, leaders, and last the instance registry. `Stop` stops them in reverse, except the registry, which stops after them all, so a draining client reads as live until its workers are done. The flow resolver stops after the workers, so a parent a draining worker completes is still passed on by this instance. `client.go` explains each step.

## 4. Milestones

| | Scope | State |
|---|---|---|
| M1a | Module, `pgdb`, `schema` (install v48, check, manifest test), `testdb`, `Config`, `Client` with `Start`/`Stop` skeleton, queue create/update/delete/get/list/pause/resume, queue cache | done |
| M1b | `plans` + root API: send, sendAfter, throttled, debounced, bulk insert, fetch (all six policies, pause, priority bounds), complete, fail (retry, backoff, dead letter), cancel, resume, retry, delete, touch, attempt fencing, getJob, findJobs | done |
| M1c | SQL API (D7): `abay.send`, `abay.send_batch` inside the abay schema, generated from the M1b insert builder, with the equality test against Go's `Send`; abay's own schema versions and migrations | done |
| M2 | Worker runtime: `Work`/`OffWork`, polling loop, local concurrency, handler timeout, heartbeats, graceful `Stop`, LISTEN/NOTIFY wake-ups | done |
| M3 | Supervisor: claim timer, per-queue monitor claim with expiry and heartbeat failure, per-queue maintain claim with retention deletes, manual `Supervise` | done |
| M4 | Scheduling: cron parser and matcher, `Schedule`/`Unschedule`/`GetSchedules`, cron pass with exactly-once send, time zones and DST, `missed: skip|once` | done, including second precision (moved up from M6), interval schedules and `Leader` (D8). RRULE came in M6c |
| M5a | Group concurrency: `GroupConcurrency` on fetch and work (default limit and tiers) with the post-commit give-back, `LocalGroupConcurrency` on work, wake-ups when a slot frees (see "Group concurrency" below) | done |
| M5b | Dead letter redrive: `Redrive` and `PreviewRedrive` with every pg-boss filter, policy conflicts failed in place, dependency rows moved to the redriven job, wake-ups of the destination queues (see "Dead letter redrive" below) | done |
| M5c | Pub/sub: `Subscribe`, `Unsubscribe`, `GetSubscriptions`, and `Publish` as one statement that sends to every subscribed queue, with the SQL function `publish` and wake-ups of the subscribed queues (see "Pub/sub" below) | done |
| M5d | Update and upsert: `Update` and `Upsert` by id or by singleton key with `match`, the #942 update, insert, update-again loop, the SQL function `upsert`, wake-ups when an edit makes a job due (see "Update and upsert" below) | done |
| M5e | Flows: `Flow` with parents in the call or existing, the flow resolver with its interval claim, `ResolveFlow`, `GetDependencies` and `GetDependents`, release within milliseconds through hints and NOTIFY (see "Flows" below) | done |
| M6a | Statistics cache and warnings: the monitor's count into the queue row under the stats try-lock, the monitor backoff, `GetQueueStats` from the cache, the backlog, paused-queue, backoff, xmin-horizon and autovacuum-disabled warnings (see "Queue statistics and monitor warnings" below) | done |
| M6b | Statistics history: `queue_stats` rows per count with their partitions and retention, the throughput counters (deltas, latency histograms, `ReadyOldestSeconds`) and the late-count true-up, history options on `GetQueueStats` (see "Queue statistics history" below) | done |
| M6c | Operations: instance registry, warnings table, RRULE, rebuild of bloated job indexes | done (see "Index rebuild", "Instance registry", "Warning table" and "RRULE schedules" below) |

### Runtime fixes that the SQL does not carry

About half of pg-boss's 2026 concurrency fixes live in its JavaScript, not its SQL. Copying the statements does not bring them. Each is a required item in its milestone, with a test built from the pg-boss issue's reproduction.

| Fix | pg-boss issue | Milestone |
|---|---|---|
| Cancel the job's context when a heartbeat finds the claim gone | #925 | M2 |
| Retry a settle that lost its connection, at most twice (safe only because settles are fenced) | 12.40.0 | M2 |
| `Stop` settles a claim that was in flight when shutdown began | #951 | M2 |
| Wait for an overrunning handler before fetching again, with a warning | #555 | M2 |
| LISTEN on a dedicated connection with keepalive, a periodic `pg_listening_channels()` check, reconnect with backoff, and a wake-up of every worker after reconnect | #850, #1028 | M2 |
| After each fetch on a notify queue, read the next future `start_after` and arm one timer, so deferred jobs do not wait for the next poll (pg-boss has accepted this but not built it) | #969 | M2 |
| A fetch on the client's own pool that deadlocks with another fetch (jobs of several policy keys added to the policy's unique index in different orders) claims again, three attempts in all, then counts as an empty fetch, as a unique violation does. The aborted statement claimed nothing. In a caller's transaction the deadlock is returned | abay | M2 |
| `Stop` waits a bounded time (`StopHandlerWait`, 3 s) for handlers it cancelled, then returns `ErrHandlersRunning` naming them and stops everything else. pg-boss waits without a bound | abay | M2 |
| `Stop`'s waits on the database after the handlers (the workers' last statements, the supervisor's hand-back, the registry's stop mark, the warning writes and the closing of a pool abay opened) share one 5 s budget, and `Stop` does not wait for `Pool.Close` past it. pgxpool's `Close` waits until every connection is closed, and pgx gives a connection to a server that does not answer 15 s to close, plus up to a minute while a ping of an abandoned `Acquire` holds it. Before this a frozen server held `Stop` for 30 to 75 s. `TestStopFrozenServer` freezes a TCP proxy in front of the test database and needs `Stop` within its bound | abay | M2 |
| Wake local workers after a fail, `Retry` or `Resume` on the client's own pool, including the dead letter queue's workers after a fail; the fail, retry and resume statements also send NOTIFY (see "What wakes a worker") | abay | M2 |
| The scheduler's lease holder reads its schedules again when a schedule is stored, changed or removed, instead of at the next claim (see D8) | abay | M4 |
| Expiry and retention in batches, one transaction per batch | 12.38.0 | M3 |
| A cron instance that lost the claim retries timed from the claimed row's age | #914 | M4 |
| Group concurrency give-back loop, and a wake-up after a give-back | #976, #1023 | M5a |
| Wake local workers after a complete, cancel or delete on the client's own pool that freed a group or policy slot, and after a local group slot frees; the settle statements also send NOTIFY (see "What wakes a worker") | abay | M5a |
| Wake local workers of each destination queue after a `Redrive` on the client's own pool; the redrive statement also sends NOTIFY (see "What wakes a worker") | abay | M5b |
| Wake local workers of each subscribed queue that received a job after a `Publish` on the client's own pool; the publish statement also sends NOTIFY (see "What wakes a worker") | abay | M5c |
| Upsert as update, insert with `upsert_by_key`, update again | #942 | M5d |
| Wake local workers after an `Upsert` that inserted, or an `Update` or `Upsert` that left a job due now, on the client's own pool, and set their next-due timer when an edit defers a job (see "What wakes a worker") | abay | M5d |
| Pass a completed flow parent on at once: a local hint from the complete on the client's own pool, and a NOTIFY `flows:resolve:<queue>` from the complete statement that hints every listening resolver, and a pass over every queue after each listener subscribe, a reconnect included. The interval claim stays as the backstop (see "Flows") | abay | M5e |
| Wake local workers of each queue in which a resolver pass released a child, or set their next-due timer; the resolver's statement also sends NOTIFY (see "What wakes a worker") | abay | M5e |
| Periodic rebuild of bloated job indexes at the tail of the supervise pass, claimed once per interval across instances (see "Index rebuild") | #876 | M6c |

### Group concurrency (M5a)

Ported from pg-boss 12.41.0:
- The fetch statement's group shapes (`fetchNextJob`): the live `NOT EXISTS` probe for a default limit of 1 without tiers; otherwise the `MATERIALIZED` JSONB map of active counts, the pre-filter in `next`, `group_ranking` over `next` or over the singleton ranking's survivors, and the UPDATE through `ARRAY(SELECT ...)`. The limits and the tiers object are bind parameters, as is the ignore-groups array.
- The give-back after the claim commits (`#fetch`, `#giveBack`, `getActiveGroupCounts`, `restoreJobs`): count the claimed groups, walk the batch from the end, restore what is past a limit without spending an attempt, retry ids one at a time on 23505 and keep the refused ones, refetch after a random 0 to 50 ms when everything went back (three attempts in all, not inside a caller's transaction), then NOTIFY and wake local workers.
- Local group concurrency (`#trackLocalGroupStart`, `#getGroupsAtLocalCapacity`): in-memory counts, the saturated groups (at the largest limit of any tier) passed to the fetch as ignore-groups, and the excess restored before its handler starts, with no wake.
- Validation (`attorney.ts`): limits at least 1, tier names non-empty, the two options exclusive, every local limit at most `LocalConcurrency`.

abay additions:
- Local counts are kept per `Work` call, shared by its workers. pg-boss keeps one per queue in the process.
- A worker counts only the jobs it handed to its handler when it decides whether its batch was full, so a batch given back to a local limit does not make it fetch again at once.
- On a caller's transaction each restore of the give-back runs in a savepoint (`pgdb.InTx` on its `Begin`), so a refused restore rolls back only that restore, the ids are retried one at a time as on abay's own pool, and the caller's transaction stays usable. pg-boss restores on the caller's transaction itself, where the first refusal aborts it. A caller's DB that cannot begin a savepoint gets the refusal back as an error.
- When a local give-back fails, the jobs it was giving back are left out of the batch and the rest of the batch runs. pg-boss runs none of the batch. Jobs the policy refuses to take back run, as with the global give-back.
- A give-back takes back only the attempt its fetch claimed, fenced by id and retry count as a settle is. A job cancelled, completed or failed by id between the claim and the give-back stays as it is and is left out of the batch, and so does one that was retried or resumed and claimed again meanwhile: only a restore clears `started_on`, so every later claim raises the retry count. pg-boss's `restoreJobs` has no guard and turns such a job back into created, so it runs again, a second time at once when another fetch holds it.
- The slot-freeing wake-ups below. pg-boss wakes nobody when a slot frees: a job held back by a group limit or a policy waits for the next poll.

### Dead letter redrive (M5b)

Ported from pg-boss 12.41.0:
- One statement (`plans.ts` `redriveJobs`, abay's `plans.RedriveJobs`). It locks up to `limit` candidates oldest first with `FOR UPDATE SKIP LOCKED`, gives each a new id up front, re-creates them in the queue each came from (`source_name`, or the `destination` override) with that queue's current settings through the parent job table with `ON CONFLICT DO NOTHING`, deletes the dead letter rows it re-created, and fails in place the ones a policy refused, with the `redrive_conflict` output (`redriveConflictSet`). In a `key_strict_fifo` dead letter queue only the oldest refused job per key is failed (`redriveConflictFailable`).
- The candidate predicate (`redriveWhere`), shared by the redrive and the preview, so a preview never counts a job the redrive would skip or skips one it would move. Only jobs not yet active are candidates, and a `key_strict_fifo` job whose key is held by an active, retrying or failed job is not one. The filters are `destination`, `sourceName`, `data` (containment), `createdBefore` and `ids`, each NULL when unset.
- The columns of a redriven job (`REDRIVE_INSERT_COLUMNS`, `redriveInsertValues`): data, priority, singleton key, group and trace context carried over, `source_root_id` carried on, every queue setting from the destination as configured now, `blocking` when the failed job still has dependents.
- The dependency move (`repointed`): `job_dependency` rows whose parent is the failed job point at the redriven job. Schema version 1 has `job_dependency` and the `blocking`, `blocked` and `pending_dependencies` columns. The port needed no schema change. M5b had no flow API, so its test wrote the rows directly. M5e added a test through `Flow`.
- `previewRedrive`: at most `limit` jobs a redrive would move and at most `limit` it would leave in place, unordered, grouped by destination in Go, most first.
- Validation (`manager.ts` `#redriveFilterValues`, `redrive`, `previewRedrive`): queue names checked, `data` a JSON object, `ids` non-empty, redrive limit at least 1 (default 1000), preview limit 1 to 100000 (default 1000).
- Skipped: the CockroachDB multi-statement path (`selectRedriveCandidates` and the statements after it).

abay additions:
- `Redrive` returns the jobs created per destination queue and the number failed in place, not only the count moved. The statement reports them from `ins` and `conflicted`.
- A job with no singleton key bound for a `key_strict_fifo` queue. That queue's CHECK constraint (`job_key_strict_fifo_singleton_key_check`) refuses it, and `ON CONFLICT DO NOTHING` skips only unique violations, so in pg-boss 12.41.0 one such job aborts the whole redrive. abay's insert leaves it out (`redriveKeyAllowed`), and `conflicted` fails it in place with the reason `redrive_key_required` (`RedriveKeyRequiredReason`) and the message "requires a singletonKey". It counts in `Conflicted`. A separate reason, because a Retry alone never resolves it. The preview counts it as unroutable (`redriveKeyRequired`), so it agrees with the redrive.
- The redrive statement sends one NOTIFY per destination queue that has `notify` set and received a job due now, joined to the live `queue.notify`, in the same statement. On the client's own pool `Redrive` also wakes this process's workers of every destination queue.
- One `RedriveOptions` type serves both calls. The same value gives the same match. Its `Limit` has each call's bounds.
- `ids` must be uuids, checked in Go. A malformed one is `ErrInvalidArgument`, not a database error.
- No SQL function for redrive. The SQL API (D7) is for creating jobs from other clients, and a function would belong to the schema version and its manifest. Redrive stays a Go call.

### Pub/sub (M5c)

Ported from pg-boss 12.41.0:
- `Subscribe` (`manager.ts` `subscribe`, `plans.ts` `subscribe`): an upsert of `(event, name)` into the `subscription` table that refreshes `updated_on`, so subscribing again is not an error. `Unsubscribe` (`unsubscribe`) deletes the row; a missing row is not an error.
- `GetSubscriptions` (`index.ts` `getSubscriptions`, `plans.ts` `getSubscriptions` and `getSubscriptionsByEvent`): every subscription in `(event, name)` order, or one event's in `name` order, keyset-paged with `after` on `(event, name)`. The limit is 1 to 100000, default 1000 (`attorney.ts` `assertListLimit`).
- Validation (`manager.ts` `subscribe`, `publish`): the event must not be empty. abay also checks the queue name by the queue name rule.
- The `subscription` table and its `ON DELETE CASCADE` to `queue` were already in schema version 1. `DeleteQueue` removes a queue's subscriptions with the queue row.
- What each queue's job is: what `send` would create there, with the queue's settings, policy and dead letter queue (pg-boss `publish` calls `send` per queue). A queue whose policy refuses the job does not affect the others. A subscribed queue deleted while `Publish` runs is skipped on abay's own pool, and reported on a caller's transaction, as pg-boss documents.

abay additions:
- `Publish` is one statement (`plans.PublishJobs`), not a read followed by one `send` per queue. It joins the event's subscriptions to their queue rows, builds each queue's row with `JobInsertValues` (the select list `InsertJobs` and the scheduler share), and inserts through the parent job table with `ON CONFLICT DO NOTHING`, so every queue, on the shared table or its own partition, gets its job or drops it in the same statement, and they all commit or none do. Rows go in queue name order, so two publishes reaching the same queues take their index entries in one order (the reason `InsertJobs` sorts by singleton key, pg-boss #1015). pg-boss's sends run in parallel and independently, and the ones that succeeded stay when another fails.
- Debounce in the same statement: a second insert tries each queue that took nothing in the next throttle slot, deferred by pg-boss's `getDebounceStartAfter` computed from `job_now()`, as the SQL `send` computes it.
- A `key_strict_fifo` queue requires a singleton key, as `Send` does. When one is subscribed and the job has none, the statement inserts nothing and reports the queue, and `Publish` returns `ErrInvalidArgument`. pg-boss would reject that queue's send and keep the others.
- `Publish` returns the job created in each queue and the queues that dropped it. pg-boss returns nothing. An event nobody subscribes to returns an empty result, not an error, as in pg-boss.
- A deleted subscriber is detected by the statement's foreign key (`q_fkey`, deferred, so at commit) or a dropped partition. On abay's own pool `Publish` runs the statement again, at most three times; the new snapshot no longer has the subscription, which went with the queue row.
- The wake-ups in "What wakes a worker": one NOTIFY per subscribed queue with `notify` set that received a job due now, in the statement, and on abay's own pool a local wake of each queue that received a job.
- The SQL function `publish` (D7).

### Update and upsert (M5d)

Ported from pg-boss 12.41.0:
- The update statement (`plans.ts` `updateJob`, abay's `plans.UpdateJob`): a `target` CTE that picks queued jobs (`state < 'active'`) by id, or by singleton key ordered by `created_on` with `LIMIT 1` for `newest` and `oldest`, served by `job_i17`; an UPDATE that sets each column from the payload only when its key is present and keeps it otherwise; `startAfter` resolved as the insert resolves it; `keep_until` moved by the job's retention window when only `startAfter` moves, or set from `retentionSeconds`; `state < 'active'` checked again on the locked row, so a job a concurrent fetch claimed is not edited; one NOTIFY on a notify queue when an edited job can run now.
- What an edit never changes: id, state, singleton key, throttle slot (`singleton_on`), policy and `upsert_by_key`. `ResumeJobs` and `RestoreJobs` already clear `upsert_by_key`, as pg-boss's do, so a resumed or restored job never collides in `job_i13` with a newer upserted job.
- `Upsert` (`manager.ts` `upsert`, issue #942): update; if nothing matched, insert with `upsert_by_key` when the target is a key (`job_i13` makes the second of two concurrent inserts wait and conflict); if the insert was skipped, update again. On the own pool the three run in one transaction, run again on a serialization failure (40001), three attempts in all (`UPSERT_ATTEMPTS`). A caller's DB gets no retry. A `key_strict_fifo` queue requires a singleton key.
- Validation (`attorney.ts` `checkUpdateArgs`): exactly one of id and singleton key, `match` only with a key and only `newest`, `oldest` or `all`, every `StartAfter` value kept (0 and negative pull the job forward), `retryDelayMax` only with `retryBackoff` true in the same call, the bounds of `Send` for every option.
- Results (`types.ts` `UpdateResponse`, `UpsertResponse`): `UpdateResult{Jobs, Updated}` and `UpsertResult{Jobs, Updated, Inserted}`. Nothing matching is not an error.

abay changes and additions:
- The UPDATE also matches `name`, so it finds its rows through the `(name, id)` primary key on a table shared by many queues. pg-boss matches `id` alone. On PostgreSQL 18 with 200,000 rows over 50 queue names, an UPDATE of one row by `id` alone took 101 index searches through skip scan and read about 340 buffers; with `name` it took one search and about 13 buffers. Before PostgreSQL 18 there is no skip scan, so `id` alone means a sequential scan.
- `data` is named in the UPDATE only when the call passes data, as `NULLIF(new, 'null'::jsonb)`, so clearing the payload stores SQL NULL, as `Send` stores no payload. pg-boss always names `data` (reading `job.data` back when the key is absent) and stores a jsonb `null`. Not naming it is also what lets the SQL `upsert` run without `SELECT` on `data`.
- Matching `name` also keeps the edit in the named queue. pg-boss picks its targets in the named queue and then updates every queued row of the table with a target's id, so a queued job of another queue on the same table with the same id is edited too, and appears twice in the result. abay keeps its behaviour; the side-by-side tests skip that case.
- `UpdateOptions.Group` sets the tier with the group, so a group without a tier clears the tier. pg-boss keeps the old tier when the new group has none.
- The queue name is a bind parameter (D4), and the statement returns `due_in` for the local wake.
- Go cannot express JavaScript's `undefined` versus `null` per field, so: untyped `nil` data keeps the payload and a value that marshals to `null` clears it; `Heartbeat: Ptr(0)` and `DeadLetter: Ptr("")` clear those columns; `ClearRetryDelayMax` clears the cap (pg-boss accepts `null`). A `Ptr(0)` sentinel cannot clear it, because 0 is a real cap (`LEAST` ignores only NULL). The flag follows `UpdateQueueOptions.ClearRetryDelayMax`, and like pg-boss it needs no `retryBackoff`.
- A caller's DB runs the loop on that DB as is, with no savepoint. None is needed under READ COMMITTED: the insert's `ON CONFLICT DO NOTHING` has no conflict target and so skips a conflict on any unique index, and the update writes no column of a unique index or of a partial index predicate, so neither statement can raise a unique violation that would abort the caller's transaction. A test holds an uncommitted upserted job in one transaction, runs a conflicting `Upsert` in a caller's transaction, commits the first, and uses the caller's transaction afterwards. Under REPEATABLE READ or SERIALIZABLE the conflicting insert raises 40001, which a savepoint could not fix, because the snapshot still cannot see the other job.
- The wake-ups in "What wakes a worker".
- The SQL function `upsert` (D7).

### Flows (M5e)

Ported from pg-boss 12.41.0:
- `Flow` (`manager.ts` `flow`): every job of the call inserted in one transaction, each through its queue's insert with its own options, then one `job_dependency` row per edge (`plans.ts` `insertDependencies`). A child is inserted with `blocked` set and `pending_dependencies` counting its distinct parents. A parent is inserted with `blocking` set. A queue that refuses a job (policy, throttle slot or existing id) aborts the flow (`ErrFlowRefused`). The return value maps each key to its id.
- Validation (`attorney.ts` `validateFlowJobs`, `findDependencyCycle`): at least one job and at least one dependency, every key non-empty and unique, every `DependsOn` key a job of the call, no cycle. Kahn's algorithm finds whether there is a cycle and a depth-first walk names one, as pg-boss does. Each job's options are checked as `Insert` checks them.
- The resolver (`navigator.ts` `Navigator`, abay's `internal/resolver`): an interval claim on `version.flow_on` (`plans.ts` `trySetFlowTime`), tried at `Start` and every `FlowInterval` (5 s, pg-boss `flowIntervalSeconds`; 1 s to 24 h) through `claimtimer`. The instance that wins runs a pass over every queue for the deployment. A pass reads the queues, groups them by physical table, walks each group in chunks of 100 names, and repeats the batch statement while it comes back full (`FLOW_BATCH_SIZE` 1000), at most 100 times per chunk (`MAX_BATCHES_PER_PASS`). A timed attempt that finds a pass running is skipped (pg-boss's busy flag).
- The batch statement (`plans.ts` `resolveFlowJobs`, `lockedChildrenCte`, `unblockChildrenUpdate`; abay's `plans.ResolveFlowJobs`): lock up to the batch size of completed parents with `blocking` set, `FOR UPDATE SKIP LOCKED` in `(name, id)` order; count, per child, how many of them it waits for; lock the children through the parent job table in `(name, id)` order; decrement `pending_dependencies` with `GREATEST(..., 0)`, unblock the children that reach zero and move their `start_after` up to now when it is earlier; clear `blocking` on the parents. Each parent is passed on once. Concurrent passes take disjoint parents.
- Failed and cancelled parents are never resolved. Their children stay blocked until they are settled by hand, or the parent is retried, resumed or redriven and completes. A cancelled child is still decremented, as in pg-boss: `lockedChildrenCte` has no state filter.
- `ResolveFlow` (`resolveFlow`, `navigator.ts` `resolveNow`): a pass over every queue now, without the claim. It returns the number of parents passed on.
- `GetDependencies` and `GetDependents` (`manager.ts` and `plans.ts` `getDependencies`, `getDependents`): one queue's job's parents or children in `(queue, id)` order, keyset-paged with `After`, the limit 1 to 100000, default 1000 (`assertListLimit`).
- What the rest of abay already did for flows: fetch and the next-due read skip blocked jobs (`job_i11`), redrive moves dependency rows to the redriven job and sets `blocking` (M5b), the supervisor's dependency cleanup removes rows of deleted jobs (`cleanupDependencies`), and `Complete` with `IncludeQueued` clears `blocked` and `pending_dependencies`. M5e added tests for each.
- Schema version 1 already had `job_dependency`, `version.flow_on` and the `blocked`, `blocking` and `pending_dependencies` columns. M5e changed no DDL and no manifest.
- Skipped: the CockroachDB path (`resolveFlowJobsDistributed`).

abay changes and additions:
- `ResolveFlows` is its own switch, default true. pg-boss runs its resolver when `supervise` is set.
- Fast release. A complete statement that completes a parent (a row with `blocking` set) sends one NOTIFY with the payload `flows:resolve:<queue>` (`schema.FlowNotifyPrefix`), whatever the queue's `notify` setting. A queue name cannot hold a colon, so the payload never collides with a queue's wake. A listener that receives it hints its resolver. On abay's own pool `Complete`, `CompleteByID` and a worker's completion also hint the local resolver directly. A hint is non-blocking: the hinted queues go into a set, and one goroutine runs a pass over them, without the claim and without stamping `flow_on`. Hints that arrive during a pass are coalesced into one pass after it. Every subscribe of the listener, a reconnect included, calls `HintAll`: the next hinted pass reads every queue, so parents whose notifications were lost while the listener was down are passed on at once, as `OnReconnect` already wakes every worker and reloads the schedules. A test cuts the listener's connection after a parent completed without a NOTIFY, and the child started 1.04 to 1.09 s later, the listener's reconnect backoff, with `FlowInterval` at an hour. The interval claim stays as the backstop for a notification lost while the listener was up, or a client without `ListenNotify`.
- The start window. The listener starts before the resolver, so the first subscribe's `HintAll`, and the hint of each flow NOTIFY received before the resolver runs, can find no resolver and be dropped. Once the resolver takes hints, `Start` asks it for one `HintAll`. A parent whose hint was dropped completed before that call, so the pass finds it, and every later hint reaches the resolver. This needs no new state: the pass covers whatever was dropped. It runs with `ResolveFlows` and `ListenNotify`, since without the listener nothing is dropped. A timed attempt at `Start` that finds this pass running is skipped and tried again one interval later, as any timed attempt is. A test holds a client's start after its listener subscribed, until the first subscribe's `HintAll` and the hint of a parent completed by another client were both dropped, with the claim at `Start` refused and `FlowInterval` at an hour. The child was released 19 to 46 ms after the complete, under the race detector. Without the pass it stayed blocked.
- Release wake-ups. The batch statement returns each queue in which it unblocked a child and how long until the earliest is due. It sends one NOTIFY per such queue with `notify` set that holds a released child due now, joined to the live `queue.notify`. The pass then wakes this process's workers of those queues, or sets their next-due timer. pg-boss emits a `flow` event and wakes nobody.
- Existing parents (`DependsOnJobs`). `Flow` locks them `FOR NO KEY UPDATE` in `(name, id)` order, which conflicts with the resolver's `FOR UPDATE`. A parent the resolver is passing on is read once that pass commits; a parent locked by the flow is skipped by the resolver until the flow commits. The resolver locks a batch's parents in one statement and reads their edges in a second one in the same transaction, whose snapshot is taken after the locks: a single statement, as in pg-boss, takes its snapshot before it reaches a parent, so a flow that committed its edge in between went unseen, the parent was passed on without it and the new child stayed blocked for good. A parent already completed and passed on (`completed`, not `blocking`) counts as done. Any other parent counts as pending and gets `blocking` set. One that does not exist is `ErrInvalidArgument`. A fail rewrites a job's row (a delete and an insert of the same id), and a lock that waited for one finds the old row gone and cannot see the new one, so the parents a statement did not find are locked again by a new statement, three passes in all. pg-boss takes parents from the same call only.
- A child failed while its parent is passed on. The resolver locks a batch's children `FOR UPDATE`, and a fail rewrites a row as a delete and an insert. Under READ COMMITTED, a resolver whose lock waited for that fail finds the old row deleted and skips it, and the new row is newer than its snapshot. The parent's `blocking` was cleared all the same, so no later pass looks at the child again: it kept its pending count and stayed blocked for good, and one left with retries never ran again. `ResolveFlowJobs` therefore also returns the children its snapshot shows blocked that it could not lock, and the resolver decrements them with `RedecrementFlowChildren`, a new statement in the same transaction whose snapshot sees the new rows. It repeats while a statement misses any, at most 8 times, after which the batch fails and the next pass runs it again. Under REPEATABLE READ the same race is a serialization failure, and the batch runs again at the next pass. `TestFlowChildFailedWhileResolving` holds the fail open until the resolver waits on the child's lock. pg-boss's fail and resolver statements, which these are ported from, lose the decrement the same way (read from the SQL, not run against pg-boss).
- Transactions. On abay's own pool `Flow` runs in one transaction and runs again on a deadlock (40P01) or serialization failure (40001), three attempts in all. `Insert` on abay's own pool runs again on a deadlock the same way: jobs of several keys can wait on another writer's uncommitted entries in a policy index while it waits on theirs, and the aborted statement inserted nothing. Only those two: after a lost connection the flow may have committed, and a retry with the same ids would report a false refusal. On a caller's DB that can begin, the flow runs in a savepoint, so a refused flow leaves the caller's transaction usable.
- Queues are inserted in name order, so two flows over the same queues take their index entries in one order. pg-boss inserts in the order the queues first appear.
- A NOTIFY on insert goes only to queues that got a job created unblocked, and on abay's own pool `Flow` wakes this process's workers for them, as `Insert` does.
- Stop cancels a pass's context. A statement in flight is cancelled and its batch rolls back for the next pass. pg-boss checks a flag between statements.
- The batch size is a bind parameter. pg-boss interpolates it.
- No SQL function for flows. The SQL API (D7) is for creating single jobs from other clients, and a flow function would join the schema version and its manifest without a known need.

Known limits:
- A `Flow` that locks existing parents can deadlock with a resolver pass that holds their children. PostgreSQL detects it: `Flow` on abay's own pool runs again, and the resolver reports the error through `OnError` and passes the parent on at its next pass.
- A hinted pass skips a parent another transaction holds, for example an in-flight `Flow` that names it. That parent waits for the next pass, at worst one `FlowInterval`.

### Queue statistics and monitor warnings (M6a)

Ported from pg-boss 12.41.0:
- The count (`boss.ts` `#monitor`, `plans.ts` `cacheQueueStats` with throughput off; abay's `plans.CacheQueueStats`). The monitor claim (`trySetQueueMonitorTime`) stamps `monitor_claim_on` and returns each claimed queue with `refreshStats`, `pausedOn` and the previous `queued_count`. When `refreshStats` is set (no backoff in force), one statement per chunk counts the claimed queues and writes their gauges to their rows: `deferred_count`, `blocked_count`, `queued_count`, `ready_count`, `active_count`, `failed_count`, `total_count`, `singletons_active`, and `ready_history` (the 60 newest ready counts, newest first). Only this statement and the recount stamp `monitor_on`; the claim stamps only `monitor_claim_on`.
- The try-lock (`tryAdvisoryLock` on `'queue-stats'`). The count runs under `pg_try_advisory_xact_lock`, shared by every instance. A statement that loses it scans nothing and its `released` CTE sets `monitor_claim_on` back to NULL, so the next pass of any instance counts those queues.
- The retained count. `total_count` is the live jobs plus `retained_count`, and each count adds the jobs that finished since `retained_on` up to ten seconds ago, moving the watermark, so a finished job is added once (`deltaWindowEnd`, the retained CTEs). The retention sweep sets the retained count after a full walk and reduces it after a partial one (M3).
- The monitor backoff (`#applyMonitorBackoff`, `setMonitorBackoff`). The pass adds up the seconds each count held the horizon (`pinSeconds`). When the total is over a tenth of `autovacuum_naptime`, `version.monitor_backoff_on` becomes a deadline `LEAST(GREATEST(2 * naptime, LEAST(elapsed, 600)), 3600)` seconds ahead, moved only outward, and the pass emits `WarningMonitorBackoff`. Until the deadline the claim returns `refreshStats` false on every instance; expiry and retention go on.
- `GetQueueStats`, the cache path (`manager.ts` `getQueueStats`, `getQueueStatsCache`, `refreshQueueStats`). It reads the row, serves it when it is younger than its budget (`QUEUE_STATS_CACHE_TTL`, an hour, raised to `MonitorInterval` or `SuperviseInterval` when either is longer; a minute with `Force`), and otherwise recounts the queue under the same try-lock and writes the row back. Under the backoff it serves the cache when there is one. A queue never counted is counted without the lock. A recount that loses the lock serves the cache.
- The backlog warning (`#monitor`, `WARNINGS.LARGE_QUEUE`). Every count that finds `queued_count` over the queue's `warning_queued`, or `Config.WarningQueueSize` (default 10000) when that is 0, emits `WarningQueueBacklog`. `Config.WarningQueueSize` must be at least 1 (`attorney.ts`), with 0 selecting the default.
- The paused warning (`#warnPaused`). A claimed queue that is paused and holds queued jobs warns at most once an hour per queue and instance, and at once when `paused_on` changes. A resumed queue forgets its entry. Under the backoff it uses the claim's previous count.
- The vacuum check (`#checkVacuum`, `getJobTableGarbage`, `#warnAutovacuumDisabled`, `#warnXminHorizon`, `getXminHorizon`, `#readXminHorizon`, `#narrowXminHorizonSources`, `#attributeXminHorizon`, `describeXminHolder`). Each pass reads every job table's live and dead rows from `pg_stat_user_tables` and its autovacuum budget (threshold plus scale factor times live rows, storage parameters first). A table over budget needs two observations. With autovacuum on, a vacuum that ran between them and left at least as many dead rows means the horizon is pinned, and a holder old enough to explain it must exist: `WarningXminHorizon`, naming the holder from backends, replication slots, standbys or prepared transactions. With autovacuum off, dead rows that grew with no vacuum mean nothing reclaims them: `WarningAutovacuumDisabled`. Each warns once per episode, which ends when no table of its kind is over budget. A role that cannot read some horizon sources is narrowed to the readable ones, named in later warnings; one that can read none warns once that the check is disabled and stops reading.
- Pass order: per chunk the monitor (claim, count, backlog warnings, paused warnings, expiry sweeps) then maintain; then the anchor, the backoff, the vacuum check.
- Schema version 1 already had every column (`monitor_claim_on`, `ready_history`, `blocked_count`, `version.monitor_backoff_on`) and index (`i14`, `i15`, `i16`) the count needs. M6a changed no DDL and no manifest.

abay changes and additions:
- A failed count is reported through `OnError`, and the paused warnings and expiry sweeps of its chunk still run. pg-boss rejects the pass. The same holds for the backoff, the garbage read and the horizon read: each failure stops only its own step.
- Every value is a bind parameter, including the queue names and the lock name.
- `WarningQueueBacklog` data carries `threshold`, the threshold applied, beside pg-boss's `warningQueueSize`, which is 0 when the queue has none of its own.
- `QueueOptions.WarningQueueSize` must be between 0 and the column's maximum (`ErrInvalidArgument`). pg-boss does not check it.
- `Config.MonitorVacuum` (default true) turns off the backoff and the vacuum check together. pg-boss has `__test__` switches only.
- A holding backend counts as this instance's own (`self` in the data) when its `application_name` is not empty and equals that of the pass's connection. Since M6c it also counts when both carry the `abay:` names of registered instances, as pg-boss matches its own pool names (see "Instance registry").
- `persistWarnings` arrived with the warning table in M6c: these warnings are written there too (see "Warning table").
- `GetQueueStats` returns a one-element slice, so the history (M6b) can return several snapshots from the same call, and `QueueStatsOptions` is a struct, so the history options join it without breaking callers. `CapturedOn` is `monitor_on`.
- `GetQueue` and `GetQueues` read the row, so they return the counts as last written. The queue cache's entries carry the counts as of their load and are not used for reading them.

The `queue_stats` history, the throughput counters and the true-up came in M6b (next section).

Measured on the test database (PostgreSQL 18.7 in Docker, tmpfs), one chunk of two queues in `job_common` with 101,000 jobs (40,000 ready, 10,000 deferred, 10,000 active, 10,000 failed, 30,000 completed): the count takes 14 ms after a `VACUUM` (index-only scan on `job_common_i14`, no heap fetches) and 25 ms when the visibility map is not set. A whole pass over those queues takes 20 to 32 ms.

### Queue statistics history (M6b)

Ported from pg-boss 12.41.0, all behind `Config.PersistQueueStats` (default false, as `persistQueueStats`):
- The throughput counters (`plans.ts` `getQueueStats` and `cacheQueueStats` with throughput on, `throughputAssignments`; abay's `plans.QueueStats` and `plans.CacheQueueStats` with `throughput`). The count's window runs from the queue's `delta_on` to `job_now()` minus 10 seconds (`DELTA_LAG`). It counts the jobs created (`job_i15`), completed and failed (`job_i16`) in it, the wait and run histograms of the finished jobs that started (48 slots, log-spaced by the square root of 2 from 10 ms, both slots packed in one integer so the aggregate collects one array), and the age of the oldest ready job. It writes `created_delta`, `completed_delta`, `failed_delta`, `delta_seconds`, `delta_on` (only forward), `wait_bins`, `run_bins` and `ready_oldest_seconds`. A window whose start is more than `DeltaResetMax` behind its end (two hours, or two of the longer of `MonitorInterval` and `SuperviseInterval`) starts afresh with NULL seconds. `RefreshQueueStats` (the `GetQueueStats` recount) never counts throughput and leaves `delta_on` alone.
- The snapshot (`boss.ts` `#monitor` lines 476-485, `insertQueueStats`). After a count that wrote rows, one statement copies those queues' rows into `queue_stats`, captured at `job_now()`, in a transaction under the blocking advisory lock `queue-stats-insert`. A count that lost the stats try-lock wrote nothing and inserts nothing, so no pass copies an earlier pass's counters into a second snapshot. Only the instance whose claim returned a queue counts it, so two instances never record one pass twice.
- The true-up (`boss.ts` lines 487-497, `trueUpQueueStats`, `trueUpSettled`, `trueUpWindows`, `trueUpAnchor`, `trueUpRetentionFloor`). The count recounts the jobs between the anchor (the newest snapshot at least an hour old, or one that started a fresh window, never before the queue's shorter of `deletion_seconds` and `retention_seconds`) and the newest window end, and flags the queue (`trueUp`) when they outnumber what those snapshots hold. For a flagged queue a second statement, under the stats try-lock, places each job in its window with `width_bucket` and raises the snapshots that fell short. Counters only rise. Its pin counts toward the monitor backoff.
- The partitions (`boss.ts` lines 320-323 and 370-377, `ensureQueueStatsPartitions`). Each pass with persistence creates today's and tomorrow's partitions by `job_now()`'s UTC date before any insert: the same DO block the install runs.
- Retention (`boss.ts` `#maintainQueueStats`, `dropOldQueueStatsPartitions`). At the pass's tail, after the vacuum check, the pass drops each `queue_stats_YYYYMMDD` partition whose day is before today minus `Config.QueueStatRetentionDays` (default 7, 1 to 365, as `queueStatRetentionDays`). A snapshot is kept for between that many days and one more.
- The reads (`manager.ts` `getQueueStats`, `getQueueStatsHistory`, `getQueueStatsHistoryBucketed`, `latency.ts` `percentile` and `addBins`). With persistence, `GetQueueStats` checks the queue exists and returns the snapshots newest first, bounded by `From` and `To` (inclusive) and `Limit` (default 1000, 1 to 100000). `Bucket` or `MaxDataPoints` downsamples into epoch-aligned buckets: counts by `captured_on` collapsed with `max`, `min` or rounded `avg`; deltas and seconds summed by `delta_on`; `readyOldestSeconds` the largest; a counter bucket with no snapshot folded into the newest bucket before it, or the first; histograms added slot by slot. `MaxDataPoints` derives the width from `From` and `To` narrowed to the recorded span and caps the buckets at the smaller of `Limit` and itself. `Bucket` wins over `MaxDataPoints`. `Percentiles` (1 to 100, each once, in order) are read from each result's histograms. Without persistence the cache path is unchanged, the history options are ignored, and every throughput field is nil (pg-boss's null), since the cached row is not a counted pass.
- Validation and errors follow `manager.ts`: limit, bucket width, data points, aggregate (checked only when downsampling), a non-empty percentile list, a missing queue.
- Schema version 1 already had `queue_stats`, `queue_stats_i1`, the install's partitions and the queue's throughput columns. M6b changed no DDL and no manifest. `schema.EnsureQueueStatsPartitions` exports the install's DO block so the pass runs the same text.

abay changes and additions:
- Every value is a bind parameter, including the queue names, the lock names, the reset threshold and the history options. The two DO blocks take none: the partition block embeds the schema literal, as the install does, and the retention block embeds the validated day count.
- The partition statements run in a transaction with the 30 s `lock_timeout`, so one waiting for the lock on `queue_stats` gives up instead of queueing every insert behind it. pg-boss runs them without a timeout.
- A failed partition statement, insert or true-up is reported through `OnError` and the pass goes on. A failed insert skips that chunk's true-up, and the next snapshot's window covers both passes. pg-boss rejects the pass.
- The throughput fields of `QueueStats` are pointers, nil where pg-boss returns null. `Bucket` is a `time.Duration` of whole seconds where pg-boss takes `bucketSeconds`. Zero `Limit`, `Bucket` and `MaxDataPoints` mean unset; pg-boss rejects an explicit 0.
- `Percentile` reports false, instead of throwing, for a `p` outside 1 to 100.
- Not ported: the unpartitioned shape's `deleteOldQueueStats` and `queue_stats_i2`, since abay installs only the partitioned shape. The `DeltaWindowOptions` test seams: the tests move `job_now()` instead.
- Partition upkeep and retention run on every pass of every instance with persistence, as in pg-boss. Both are idempotent and read only the catalog unless a partition is missing or due to go. The snapshot and the true-up run under the per-queue monitor claim.
- Instances whose passes cross UTC midnight together create the same partition and drop the same old one at the same moment. The partition block takes the `ACCESS EXCLUSIVE` lock on `queue_stats` before its `CREATE TABLE IF NOT EXISTS`, and the retention block drops with `IF EXISTS`, so neither fails. Without the lock the second create fails with SQLSTATE 42P07, `IF NOT EXISTS` or not. `TestHistoryInstancesAcrossMidnight` runs four instances through four midnights, with an unbounded reader of `queue_stats` alongside: no pass fails, each count leaves one snapshot, and the partitions are exactly the ones retention keeps.

Measured on the test database (PostgreSQL 18.7 in Docker, tmpfs):
- The count of two queues in `job_common` holding 101,000 jobs (the M6a workload), with every job created and 41,000 finished in the window, a heavy case: 11 ms without throughput, 38 ms with it (median of 11).
- With a week of history for 100 queues at one snapshot a minute (1,008,000 rows, 384 MB with indexes, after `VACUUM ANALYZE`), median of 21 runs: the insert of a chunk of 100 queues takes 1.8 ms, of one queue 0.5 ms. For one queue: the newest 1000 raw snapshots 8.5 ms; the last hour raw 1.9 ms; the last hour in 1-minute buckets 6 ms; the last day in 5-minute buckets 36 ms; the whole week with `MaxDataPoints: 300` or 1-hour buckets 175 ms. Most of the week's time is the histogram sum: 10,080 snapshots unnest to 484,000 slot rows (pg-boss's statement as written).

### Index rebuild (M6c)

Ported from pg-boss 12.41.0 (issue #876):
- The step (`boss.ts` `#reindex`, `#resolveReindexOptions`, `#executeDdl`). It is the last step of the pass, after the queue_stats retention, because a rebuild is DDL that can take seconds. It covers the job tables of the pass's queues, or every job table when the pass has none.
- The claim (`trySetReindexTime`). A pass that may rebuild stamps `version.reindex_on` when it is at least `Config.ReindexInterval` old (default and maximum 24 hours, minimum 1 second, as `reindexIntervalSeconds`). The instance whose statement returns a row runs that interval's check and rebuild. Schema version 1 already had the column, so this changed no DDL and no manifest.
- The check-only path (`#detectOnly`). A pass that cannot rebuild, because `Config.Reindex` is false or rebuilds proved unavailable, leaves the claim alone, so a peer that can rebuild still finds it free. It limits itself to one check per interval on its own instance, by the Supervisor's clock.
- The density check (`getBloatedIndexes`, `INDEX_WIDTH_JOIN`, `EXPECTED_PAGES`, `jobTableScope`, `REINDEX_DEFAULTS`). A valid leaf index of a job table is bloated when it has more than `MinPages` pages (128), fewer than `MaxEntriesPerPage` live entries a page (5), and more than `MinSizeRatio` (4) times the pages its live entries need by `pg_stats` widths. `reltuples` of -1 (never analyzed) never qualifies. Without a scope it covers every table a queue names plus `job` and `job_common`.
- The rebuild (`getJobIndexes`, `reindexIndex`). The targets are the bloated indexes, or every job index with `Force`, that the role owns (`pg_has_role(current_user, relowner, 'USAGE')`) and that are no larger than `MaxIndexBytes` (2 GiB). Each runs `REINDEX INDEX CONCURRENTLY` on its own, outside any transaction and outside the slow-query timer.
- The leftovers (`#dropReindexLeftovers`, `getReindexLeftovers`, `dropIndexConcurrently`). Before the first rebuild the pass drops each invalid `_ccnew` stub it owns, skipping a table with a build in `pg_stat_progress_create_index`. A failure there is reported and the rebuilds go on.
- SQLSTATE 25001 (`IN_TRANSACTION_ERROR`). A rebuild refused because it ran inside a transaction block stops the step, and rebuilds stay off for the life of the Supervisor. The check goes on.
- The warning (`#warnIndexBloat`, `WARNING_TYPES.INDEX_BLOAT`). `WarningIndexBloat` is emitted once per bloated index that was not rebuilt, with the reason in pg-boss's order: the rebuild's error, the role does not own the index, why rebuilds are unavailable, rebuilds are off, the size cap. An index leaves the warned set when a check no longer returns it, or is rebuilt.
- `Client.GetReindexCommands` (`getReindexCommands`, `buildReindexCommands`). It lists every stub's drop, of any owner, then every bloated index's rebuild, of any owner. It caps the size only when `MaxIndexBytes` is set. `Force` lists every job index. The list is empty when nothing is bloated.
- `Client.SuperviseWith` (`supervise(name, options)`). `SuperviseOptions.Reindex` and `ReindexOptions` override the configuration for one pass. `Force` skips the claim and the local limit. `Config.ReindexOptions` refuses `Force`, as `attorney.ts` does.

abay changes and additions:
- The options are Go fields where pg-boss takes `boolean | object`: `Config.Reindex` (`*bool`) and `Config.ReindexOptions`, and per pass `SuperviseOptions.Reindex` and `ReindexOptions`. `MinPages` and `MinSizeRatio` are pointers, because 0 is a valid threshold. A zero `MaxEntriesPerPage` or `MaxIndexBytes` means the default.
- A pass with `Reindex: true` and no thresholds of its own keeps `Config.ReindexOptions`. pg-boss uses the defaults there. With rebuilds off, the check uses the configured thresholds. pg-boss uses the defaults.
- `Force` with `Reindex` false is refused (`ErrInvalidArgument`). pg-boss cannot express it.
- Every threshold, the schema literal and the table list are bind parameters. Only the quoted index names are interpolated, into the DDL.
- A failed claim, check, forced list or leftover read is reported, and the pass ends normally. A failed rebuild is reported as an error (op `reindex`) as well as named in the warning. pg-boss only warns about it. A manual pass returns these errors.
- Stop cancels a rebuild in flight and returns at once. pgx sends the server a cancel request as it closes the connection, so the REINDEX stops on the server too. PostgreSQL then leaves an invalid `_ccnew` stub, which the next rebuild drops. While a rebuild still runs, the leftover sweep of another instance skips its table, so that pass does not wait behind the rebuild's lock. `TestStopDuringReindex` checks each of these with the rebuild stalled behind a transaction that holds `ROW EXCLUSIVE` on the table.
- `entries`, `bytes` and `pages` in the warning data are `int64`. pg-boss casts them to float8 because node-postgres returns int8 as text.
- Not ported: `noReindex` for CockroachDB and YugabyteDB, since abay runs on PostgreSQL only, and `noIndexProgressView`, since the progress view always exists there.
- Permissions are handled as pg-boss does: an index the role does not own is never a target, so it never issues a REINDEX it would be refused. Since PostgreSQL 17 a role with the `MAINTAIN` privilege could rebuild an index it does not own; the check treats it as not owned.

Measured on the test database (PostgreSQL 18.7 in Docker, tmpfs), a schema with 22 job tables and 252 indexes (`job_common` with 101,000 jobs, 28 MB with its indexes, and 20 queues with their own tables holding 1,000 jobs each), after `ANALYZE`, median of 21 runs:
- The check over every job table takes 0.43 ms, over `job_common` alone 0.32 ms. It reads only the catalog and `pg_stats`, never an index. With thresholds that let every index through the page and density gates, so the width estimate runs for all 252, it takes 30 ms.
- The claim takes 0.04 ms, the leftover read 0.09 ms and the forced list of every job index 1.1 ms.
- A drained backlog of 60,000 jobs on a queue's own table left its `_i11` at 4.1 MB and its primary key at 3.0 MB. `REINDEX INDEX CONCURRENTLY` of each of the three bloated indexes took 1.2 to 1.8 ms and left each at 8 kB. A rebuild of an index with live entries costs more: CONCURRENTLY scans the table twice and sorts the live entries.

### Instance registry (M6c)

Ported from pg-boss 12.41.0:
- The registry (`registrar.ts` `Registrar`, abay's `registry` and `registration` in `registry.go`). Each started client writes its row at `Start` (`registerInstance`), after every other component has started, and returns `started_on`. Then it counts its crash restarts (`countCrashRestarts`, `crashRecountAt`) and prunes the dead rows of its name, or of its host when it has no name, down to the newest 20 (`pruneInstanceLives`, `INSTANCE_DEAD_KEPT_PER_NAME`). A heartbeat every `Config.InstanceHeartbeat` refreshes the pool counts, workers and metrics (`heartbeatInstance`). It is an upsert, so a row deleted while the process was paused comes back with the start it registered. A heartbeat registers again while no registration has succeeded. Beats never stack. A crash count that finds a row still live without a beat since this start counts again a second after that row would go quiet.
- `Stop` (`registrar.ts` `stop`) ends the heartbeat after every other component has stopped, then marks the row stopped (`stopInstance`). Best effort and silent, as in pg-boss: a row that misses it goes quiet after three heartbeats, as a crashed one does.
- A failed registration, heartbeat or crash count is reported through `OnError` (ops `register instance`, `instance heartbeat`, `count crash restarts`, `prune instance lives`) and the next beat tries again. It never stops the client.
- The pass tail (`boss.ts` `#maintainInstances`). After the queue_stats retention and before the reindex, every pass deletes the rows whose heartbeat has not moved for 7 days (`deleteOldInstances`, `INSTANCE_RETENTION_DAYS`) and keeps the newest 1,000 dead rows (`trimDeadInstances`, `INSTANCE_DEAD_KEPT`), whether or not this client registers. The prunes rank before they lock and lock with `SKIP LOCKED`, so a registration and a pass cannot deadlock.
- Live and dead (`INSTANCE_QUIET_BEATS`): a row is live while it is not stopped and its heartbeat is at most three of its own intervals old.
- `Client.GetInstances` (`index.ts` and `registrar.ts` `getInstances`, `plans.ts` `getInstances`, `instanceExists`): every row in `(started_on, id)` order with `live`, the limit 1 to 100000 (default 1000), `After` an instance id. An empty page after an id whose row is gone is an error (`ErrInvalidArgument`), as pg-boss asserts.
- The connection name (`index.ts` constructor). A client that registers names the connections of the pool it opens `abay:` and the first 8 characters of its id, unless the connection settings (the connection string or `PGAPPNAME`) name them. The registration records the session's `application_name`. The xmin check (`isPgBossName`, `isPgBossHolder`, `describeXminHolder`) treats a holder as abay's own when it carries this connection's name, or when both carry `abay:` names, and names it "another abay instance's connection" in the second case.
- The instance id in warnings: `WarningHandlerOverrun` (`manager.ts`), `WarningListenNotifyUnavailable` (`notifier.ts`) and the `WarningXminHorizon` that says the check is disabled (`boss.ts` `#readXminHorizon`) carry `instance`.
- Validation (`attorney.ts` `applyInstanceConfig`): `InstanceHeartbeat` in whole seconds from 1 to 3600, default 30.
- Schema: the `instance` table was in schema version 1. Its `node_version` column became `go_version`, in the DDL and the manifest, the only DDL change of M6c. Every other column is pg-boss's.

abay changes and additions:
- `go_version` holds `runtime.Version()` and `version` the abay module version from the build information, `(devel)` when none is recorded.
- `metrics` holds the Go runtime's figures, not Node's: CPU cores used since the previous heartbeat (getrusage, on Linux, macOS and FreeBSD), the CPU limit (`GOMAXPROCS`, which follows a container's CPU quota since Go 1.25), the resident set size (`/proc/self/statm`, Linux), heap bytes in use, the `GOMEMLIMIT` limit, goroutines, and the p99 and worst scheduling latency since the previous heartbeat (`/sched/latencies:seconds`, Go's counterpart of event loop delay). Not ported: the cgroup reads of `nurse.ts` (`cgroup`, `cpuThrottled`, `memoryUsed`, `memoryLimit`) and event loop utilization.
- The pool counts are recorded for a caller's `Pool` too, since abay can read any `*pgxpool.Pool`. pg-boss records null for a pool it did not create. `pool_waiting` is always null: pgxpool does not count waiting acquires.
- `config` records the `Config` fields that are neither connection settings nor hooks, by their lowerCamelCase names, durations in seconds with a `Seconds` suffix, through an allowlist as in pg-boss. `adapter` is `abay` or `caller`, `poolMaxConns` the pool's size, `startAttempt` the attempt the registration came from when it was not the first. `persist_warnings` is `Config.PersistWarnings`, and `config` carries `persistWarnings` and `warningRetentionDays`, as pg-boss records them.
- A worker entry records the options `Work` was given (`pollingIntervalSeconds` only when set), its batch size, the jobs its workers hold, and the latest fetch, end of a batch and failed fetch of its workers. Times are UTC with milliseconds, as JavaScript's `toISOString` writes them.
- Registry statements have a 30 s timeout, and the stop mark 5 s, so `Stop` with an ended context still marks the row. pg-boss sets none.
- `Stop` cancels a heartbeat in flight rather than waiting for it, so a database that does not answer cannot hold `Stop` for the beat's 30 s timeout. A beat that lands after the stop mark leaves `stopped_on` alone. pg-boss waits for it.
- The two pass-tail statements run on their own: a failed delete is reported and the trim still runs. pg-boss skips the trim.
- Every value is a bind parameter, including the retention days and the kept counts pg-boss interpolates.
- An empty `InstanceName` means no name. pg-boss rejects an empty string.
- abay gives no `application_name` to a client that does not register. pg-boss names it `pgboss`.

Measured on the test database (PostgreSQL 18.7 in Docker, tmpfs, three runs of medians of 51 and 21 calls), a client with one `Work` call of four workers:
- Taking the metrics and building the parameters: 30 to 55 µs. One heartbeat, including that: 0.12 to 0.29 ms. A registration (the upsert, the crash count, its recount read and the prune): 0.5 to 1.0 ms.
- `GetInstances` with one row: 0.11 to 0.21 ms. With 1,000 rows: 18 to 30 ms, of which the query is 5.5 to 6.6 ms and the rest decoding the JSON columns. A row with one worker entry takes about 1.3 kB; 1,000 rows took 1.7 MB with the primary key.

### Worker snapshot

`Client.WipData` is pg-boss's `getWipData` (`manager.ts` `getWipData`, `worker.ts` `toWipData`): one entry per worker that has not ended, read from memory. It was missed in the first mapping and added after v0.3.0, for a health check that has to work while the database is down.

Differences from pg-boss:
- The last error itself (`lastError`) is not in the entry, only its time. `Config.OnError` receives the error.
- `LastErrorOn` is the last failed fetch, as in the instance registry. pg-boss also sets it for an error that escapes the settling of a batch.
- `LastJobDuration` is the last finished batch. pg-boss also overwrites it with the length of a fetch that found nothing.
- There is no `includeInternal`, since abay has no internal queues, and no `created` state, since a worker starts with its `Work` call.
- The `wip` event is not ported. Call `WipData` on a timer instead.

### Warning table (M6c)

Ported from pg-boss 12.41.0:
- The write (`warning.ts` `emitAndPersistWarning`, `persistWarning`; `plans.ts` `insertWarning`). Every warning abay emits goes through `Client.warn`. It hands the warning to `OnWarning` first, then, with `Config.PersistWarnings`, inserts `(type, message, data, created_on)` with `data` as JSON and `created_on` from `job_now()`. The write runs in the goroutine that warned and returns before the code that warned goes on, as pg-boss awaits it: a supervise, scheduler or listener step waits for its row. It runs on the client's pool under the runtime's context, never on a caller's `DB` or under a caller's context.
- The failure (`persistWarning`). A failed write goes to `OnError` as an `*OpError` with op `persist warning`, the type in the message and the queue when the data names one. It never reaches `OnWarning`, and the insert runs outside the supervisor's slow-query timer, so a failed or slow write cannot warn again.
- What is written (`events.md` "Warning Types" and "Startup and configuration warnings"). `slow_query`, `queue_backlog`, `queue_paused`, `clock_skew`, `invalid_schedule`, `monitor_backoff`, `xmin_horizon`, `autovacuum_disabled`, `index_bloat` and `listen_notify_unavailable` are written once each, as pg-boss writes them, with no rate limit beyond the once-per-episode rules their sources already have. `start_retry` is emitted only, as pg-boss's startup warnings are. A type `persistenceOf` does not list is never written, and a test fails when a `Warning*` constant is missing from it.
- The handler overrun tally (`manager.ts` `#recordOverrun`, `#closeOverrunWindow`, `#writeOverrun`, `#flushOverruns`, `HANDLER_OVERRUN_WINDOW_MS`, `HANDLER_OVERRUN_SAMPLE_JOBS`). The first `handler_overrun` of a queue is written at once, in its own goroutine, as a row with `count` 1 and equal `since` and `until`, and opens a one-hour window. Overruns in the window are counted, with the largest `expireInSeconds` and the newest 10 job ids. The window's end writes one row with the count, if there is one, and opens the next window. A window that counted none ends the tally, so the next overrun is written at once again. Once `Stop` begins nothing more is counted. Once every component has stopped, and before the pool closes, `Stop` writes each window's count and waits for the writes in flight. The count row's message is pg-boss's, reworded for contexts.
- `Client.GetWarnings` (`index.ts` `getWarnings`, `plans.ts` `getWarnings`, `warningExists`): newest first in `(created_on, id)` order, the type filter, the limit 1 to 100000 (default 1000), `After` a warning id read back to its row's `created_on`. An empty page after an id whose row is gone is an error (`ErrInvalidArgument`), as pg-boss asserts. It returns `ErrNotStarted` before `Start`.
- Retention (`boss.ts` `#maintainWarnings`, `plans.ts` `deleteOldWarnings`). With `PersistWarnings`, every pass of every instance deletes the rows created more than `WarningRetentionDays` before `job_now()`, with no claim. It runs after the vacuum check and before the queue_stats retention and the instance registry, in pg-boss's order.
- Validation (`attorney.ts` `validateWarningConfig`): `WarningRetentionDays` an integer from 1 to 365 (`POLICY.MAX_RETENTION_DAYS`), default 365. `PersistWarnings` defaults to false.
- Schema: the `warning` table and `warning_i1 (created_on DESC)` were in schema version 1, as pg-boss has them. This changed no DDL and no manifest.

abay changes and additions:
- `job_indexes` (abay's own) is not written: `Start` emits it, so it would repeat on every restart.
- `worker_queue_deleted` (abay's own) is written once per worker that stops on it.
- `job_not_settled` (abay's own) can fire on every batch, so it is tallied as `handler_overrun` is, per queue and op. Its rows carry `type`, `instance`, `queue`, `op`, `count`, `since`, `until` and up to 10 `jobs`.
- `listen_notify_unavailable` is written for a lost connection too, not only for a failed start: both are failures the database or the network caused. abay has no case of a backend without LISTEN, which pg-boss emits only.
- A failed retention is reported (op `supervise: warning retention`) and the pass goes on. In pg-boss it rejects the pass, which skips the queue_stats retention, the instance registry and the reindex.
- Each write is bounded by 5 s (`warningWriteTimeout`), the pool acquire included, so a hung database holds the code that warned for at most that long. Several warnings fire exactly when the database is unhealthy: a lost LISTEN connection, a slow query, a monitor backoff. A timed-out write is reported once to `OnError`; one cut short by `Stop` is not reported. pg-boss sets no bound.
- No warning is delivered while a lock is held. The scheduler finds broken rows while it holds the lock that serializes its schedule reads (`loadMu`), so it queues their `invalid_schedule` warnings and emits them once the lock is released. pg-boss emits them in place; its event loop holds no lock.
- `Stop` waits at most 5 s for the writes in flight, whatever its context. pg-boss waits without a bound.
- The retention days are a bind parameter. pg-boss interpolates them.
- `GetWarnings` decodes `data` into `map[string]any`, so numbers come back as `float64` and times as RFC 3339 strings. A `Type` of `""` means every type, where pg-boss rejects an empty string.
- Not ported: `getWarningsCount`, which no public pg-boss method runs.

Measured on the test database (PostgreSQL 18.7 in Docker, tmpfs, three runs), with 100,000 warnings over a year (60% `slow_query` with 330 characters of SQL in the data, 65 MB with the index), after `VACUUM ANALYZE`:
- A write through `Client.warn`, median of 51: 0.04 to 0.14 ms.
- `GetWarnings`, median of 21: 20 rows 0.11 to 0.13 ms; 20 rows after the 50,000th 0.20 to 0.46 ms; 20 rows of a type that is 10% of the table 0.17 to 0.56 ms; the default 1,000 rows 3.1 to 6.9 ms, of which the query is 1.5 to 3.7 ms and the rest decoding the JSON. A type with no rows walks the whole index: 20 ms.
- The retention with nothing to delete: 0.12 to 0.28 ms. Deleting a day's rows (about 270): 0.5 to 1.9 ms.

### RRULE schedules (M6c)

Ported from pg-boss 12.41.0:
- The format test (`rrule.ts` `isRrule`, `RRULE_SHAPE`), as `rrule.IsRule`. `Store` decides a schedule's kind with it once, when it writes the row (`timekeeper.ts` `schedule`), and every reader takes the kind from the row. Replacing a cron expression with a rule, or back, rewrites the kind.
- The validation (`rrule.ts` `toIcs`, `assertParts`, `assertDates`, `assertValues`, `assertRrule`), with pg-boss's messages. The expression is judged before the zone, and the zone is judged even when `DTSTART` names a `TZID`. The strict RFC 5545 checks pg-boss turns on (`buildRule`, `strict: true`) are rrule-temporal's `enforceStrictRfc`, with rrule-temporal's messages. A bad zone wraps `cron.ErrUnknownTimeZone`, in the words a cron schedule uses.
- The spent check (`rrule.ts` `assertRruleSends`, called from `schedule`). `Store` refuses a rule with no occurrence after `job_now()`, judged on the database's clock as the pass is.
- The anchor (`EPOCH_DTSTART`). A rule without `DTSTART` recurs from 1970-01-01T00:00:00, floating, in the schedule's zone.
- The zone (`buildRule`). A `TZID` on `DTSTART` decides it, else the schedule's zone. A UTC `DTSTART` is an instant whose local time in that zone the rule repeats.
- The due read (`timekeeper.ts` `readOccurrences`, `rrule.ts` `occurrencesInWindow`). The pass reads every occurrence of a rule in the 60-second window, where it reads only a cron expression's latest.
- The catch-up (`missedOccurrence`, `rrule.ts` `latestOccurrenceBefore`, `STEP_SECONDS`, `STEP_GROWTH`). Under `missed: once` the pass reads the latest occurrence in (max(last pass, `created_on`), window start] over windows that widen backwards from an hour, four times wider each step.
- The send (`minuteSend`, `firstOccurrenceOfMinute`). `cron.MinuteSend` is now shared by both formats: one job per UTC minute, compared with the cursor by the minute's first occurrence, the cursor moved to the newest occurrence, only the latest after a gap under `once`.
- The failures (`cron`). A due window or a minute that cannot be read skips the row with "could not be evaluated and was skipped". A catch-up that cannot be read warns "could not be caught up on the gap since the last cron pass" and still sends what is due now, since pg-boss keeps the two reads in separate tries. Both are `invalid_schedule` warnings, once per definition.
- Precision (`isSecondCron`). Only a cron row is ever second precision. A rule accepts `precision: 'second'` and is sent by the minute.
- Schema: `kind` and its `'rrule'` value were in schema version 1. This changed no DDL and no manifest.

The evaluator is abay's own (`internal/rrule`). pg-boss evaluates rules with rrule-temporal and the Temporal polyfill. abay keeps pgx as its only dependency (D3), so it parses and evaluates RFC 5545 itself, in about 1,600 lines of standard library Go. pg-boss's `test/rruleTest.ts` is the specification: every case that applies is ported, with its name. Where pg-boss says nothing and defers to rrule-temporal, abay follows RFC 5545, and the package doc lists each choice. The tests add 39 examples of RFC 5545 3.8.5.3, daylight saving in New York and London, leap years, `BYSETPOS`, negative `BYMONTHDAY`, a check that `Next`, `Between` and `Latest` agree over four zones, and a fuzz test of the parser.

The evaluator is cross-checked against python-dateutil 4.0.0, an independent RFC 5545 implementation. `internal/rrule/testdata/dateutil_corpus.py` draws 3,000 random valid rules (seed 5545) and records dateutil's first 20 to 40 occurrences of each in `testdata/dateutil_corpus.json`, so CI needs no Python. The rules cover every `FREQ`, `INTERVAL`, `COUNT` and `UNTIL`, every `BYxxx` part with negative values and `BYDAY` ordinals, `BYSETPOS` and `WKST`. They start from a UTC, `TZID`, floating or `DATE` `DTSTART`, in UTC, eight fixed-offset zones and six zones with daylight saving. `TestDateutilCorpus` checks `Next`, `Between` and `Latest` against them. All 2,613 rules compared (52,070 occurrences) agree. On 7 of the 460 rules with no occurrence, abay gives up with `ErrSearchLimit` instead of answering none, its documented bound. Two uncommitted runs of 30,000 rules each also agreed. No abay bug was found. Rules where dateutil departs from RFC 5545 are left out of the corpus, and `TestDateutilDeviations` or `TestDaylightSaving` pins abay's reading for each class:

- `BYDAY` mixing plain and ordinal days (`4TU,TH`). dateutil keeps only days matching both. RFC 5545 3.3.10 lists alternatives.
- `WEEKLY` with `BYSETPOS` from a `DTSTART` not on `WKST`. dateutil counts positions in the first week from `DTSTART`. RFC 5545 3.3.10 starts the set at the beginning of the interval.
- `BYWEEKNO` of 52, 53, -52 or -53. dateutil misnumbers weeks across New Year: 2039-01-01, ISO 2038-W52, is its week 53, and `BYWEEKNO=-52` misses 2012-12-31.
- A local time in a daylight saving gap that `BYSETPOS` counts. dateutil emits and counts it, and RFC 5545 3.3.10 drops it uncounted. Without `BYSETPOS`, the generator drops the gap time from dateutil's answer before applying `COUNT` and keeps the rule.
- `HOURLY`, `MINUTELY` and `SECONDLY` across a change of offset. dateutil steps wall-clock time and abay elapsed time. RFC 5545 does not say which.

Not cross-checked: `RDATE` and `EXDATE`, rules without `DTSTART`, and far-future daylight saving rules under a CI machine's different tzdata.

abay changes and additions:
- Daylight saving follows RFC 5545. A `DTSTART`, `RDATE`, `EXDATE` or floating `UNTIL` at a skipped local time means the instant the gap's length later (3.3.5), and one at a repeated local time its first instant. A generated occurrence at a skipped local time is dropped (3.3.10), as rrule-temporal and abay's cron do. One at a repeated local time happens once, at its first instant. `HOURLY`, `MINUTELY` and `SECONDLY` step in elapsed time, so a repeated hour holds occurrences in both copies.
- Every query is bounded by `rrule.MaxSteps`, a million periods, days or candidates, and fails with `rrule.ErrSearchLimit` past it. rrule-temporal stops at 10,000 iterations of its own. A rule with no occurrence in the next 401 years is spent: the Gregorian calendar repeats every 400 years.
- A rule that provably generates nothing has no occurrence rather than giving up (`Rule.never`, `internal/rrule/empty.go`). Three proofs: no day of a 400-year cycle passes the day filters; an `HOURLY`, `MINUTELY` or `SECONDLY` rule's steps never land on a time of day its `BYHOUR`, `BYMINUTE` and `BYSECOND` allow (in one offset from UTC its local times of day keep one remainder modulo the greatest common divisor of its step and a day, and every offset its zone uses from `DTSTART` to the horizon is tried); every `BYSETPOS` lies beyond the most candidates a period can hold. Each says empty only when the rule is. The answer is worked out when a search reaches `MaxSteps` and before `CheckSends` searches, so storing such a rule is refused at once, as spent, rather than after a million steps. dateutil proves the time-of-day case for a fixed offset. Before this the 3,000-rule corpus had 7 empty rules that gave up, and a 30,000-rule run (seed 11) 55. Now none does, and the corpus test fails if one gives up or if `never` holds for a rule dateutil finds occurrences of. Go's `ZoneBounds` stalls for about a day at each year's end once it works a zone's changes out from its rule: it returns an end at or before the instant it was given, so the offset walk steps an hour at a time there. A rule whose occurrences are only too far apart, such as every two seconds on an odd local second from 1910 in Dublin, whose local mean time (UTC-0:25:21) ended in 1916, still gives up.
- A `COUNT` rule counts its occurrences from `DTSTART` once per parsed rule. A pass parses each rule again, so a rule with a large `COUNT` pays the walk once a pass.
- `Latest` reads a finite rule back from its last occurrence rather than from the end of the range. The case pg-boss narrows its steps for, a per-second rule whose `UNTIL` passed days before the gap, answers at once.
- Refused where pg-boss accepts: `RSCALE` other than `GREGORIAN`, `SKIP=BACKWARD` and `SKIP=FORWARD`, which abay does not evaluate; `BYHOUR`, `BYMINUTE` or `BYSECOND` with a `DATE` `DTSTART`, which RFC 5545 forbids; a `BYDAY` ordinal beyond 53 or a `BYSETPOS` beyond 366 either way, which can never match.
- A `DTSTART` the rule does not produce is not an occurrence, as in rrule-temporal. RFC 5545 counts it as the first one.
- An `RDATE` `PERIOD` stands for its start.
- `Store` reads `job_now()` for the spent check, one extra round trip for a rule. pg-boss uses its cached database time.
- `ErrNotSupported` is no longer returned by any call. It stays exported so code that checks for it still compiles. The internal `timekeeper.ErrNotSupported` is gone. `StoreEvery`'s message for a precision now says "cron and RRULE schedules only".
- Not ported: the kind relabel (`dueOccurrences` reading a row the other way when its kind disagrees with its expression), which only rows written by older pg-boss releases need. `previewSchedule` came later; see Schedule preview.

Measured with `go test -bench` in `internal/rrule` (Go 1.27.4, an 8-core arm64 laptop, three runs of 300 ms each; ranges are the three results). The rules are a daily one, weekdays at two times, the last Friday of the month, the last weekday by `BYSETPOS`, `BYWEEKNO=20`, every 15 seconds, every second of the first of the month, a calendar entry with `EXDATE` and `RDATE`, and a daily `COUNT=1000`:
- `Next`, the read storing a rule makes: 0.09 to 1.0 µs for every rule but `BYWEEKNO`, which takes 29 to 35 µs because each candidate year is built day by day.
- The 60-second due window a pass reads: 0.05 to 1.8 µs, and 14 to 17 µs for `BYWEEKNO`.
- A 30-day `missed: once` catch-up: 0.25 to 14 µs, 98 to 105 µs for `BYWEEKNO`, and 3.9 to 4.8 ms for every second of the first of the month, whose last occurrence before the gap's end is a day of 86,400 occurrences read in full.
- Parsing and binding a rule, which a pass does for each rule row: 5 to 59 µs, most of it loading the zone.
- The first read of a `COUNT` rule, which walks from `DTSTART`: 38 to 54 µs for a daily `COUNT=1000`, 3.8 to 4.0 ms for a per-second `COUNT=100000`.
- Not measured: a pass over many rule rows on the database, and the extra round trip `Store` makes.

### Schedule preview

Ported from pg-boss 12.41.0 (`timekeeper.ts` `previewSchedule`, `occurrenceWalker`, `databaseTime`; `rrule.ts` `rruleWalker`; `types.ts` `PreviewScheduleOptions`), as `Client.PreviewSchedule` over `timekeeper.Preview`:
- The options: `TimeZone` (`tz`), `From` (`from`) and `Count` (`count`). The result is `[]time.Time` in UTC, oldest first, each strictly after `From`.
- The bounds: 5 occurrences by default (`PREVIEW_DEFAULT_COUNT`), at most 1000 (`PREVIEW_MAX_COUNT`, exported as `PreviewScheduleMaxCount`, as pg-boss exports `previewScheduleMaxCount`), and a one-second budget (`PREVIEW_TIME_BUDGET_MS`). A walk still short of its count after a second returns an error naming how far it got. It is not `ErrInvalidArgument`, as pg-boss's is not an assert.
- The format test and the validation are `Store`'s: `rrule.IsRule`, then `rrule.Validate` for a rule, or `cron.New` for a cron expression, the expression before the zone and both before the count. The messages are the ones `Schedule` returns, which a test checks for seven expressions. An empty zone is UTC.
- The walks. A cron expression is cron-parser's walk (`cron.Schedule.Walk`, shared with the existing `cron.Schedule.Preview`), including its readings of DST changes. A rule is built once and asked for the occurrence after the last one handed back.
- A finite rule lists what is left of it, possibly nothing. Only `Schedule` refuses a spent rule.
- The default `From`: database time as the scheduler reads it, this process's clock plus the skew the scheduler measured (`timekeeper.Timekeeper.Now`). The skew is measured only by a client started with `Config.Schedule`, so on any other client, and before `Start` or after `Stop`, the default is this process's clock. `PreviewSchedule` needs no `Start` and reads no database.
- Tests: every case of `test/scheduleReadTest.ts`'s three `previewSchedule` blocks that applies, with its name, in `schedule_preview_test.go` and, for the budget, `internal/timekeeper/preview_test.go`. Three have no Go form: an invalid `Date`, a fractional count and a non-string expression or zone. Count 0 is the default in Go, where pg-boss refuses it, so the low case is -1.

What it lists against what the pass sends, as pg-boss documents it ("The result describes the expression, not the delivery", and the `keepsRepeatedHour` note on runs). `TestPreviewAgreesWithSends` runs the pass on the `job_now()` test clock and compares the jobs' occurrences with the preview:
- Away from DST changes they agree, for cron expressions and rules at minute precision, and for a 6-field expression at second precision.
- At minute precision a 6-field expression lists every occurrence, and the pass sends one job per UTC minute, filed under the minute's first occurrence. A rule is always sent by the minute.
- When the clocks go back, an expression that keeps the repeated hour sends at both copies of it. cron-parser's walk lists both only when the expression names every hour, so `*/30 0-3 * * *` in New York lists 05:30Z then 07:00Z on 2026-11-01 and sends 06:00Z and 06:30Z as well. An hourly rule lists and sends both.
- When the clocks go forward, cron-parser lists a skipped time of day an hour later, `30 2 * * *` at 03:30 EDT on 2026-03-08 in New York, and the pass sends nothing that night. A rule drops it in both.

abay additions:
- `PreviewScheduleEvery` lists an interval schedule's ticks: the multiples of the interval since the Unix epoch, after `From`. The interval is checked as `ScheduleEvery` checks it, and a `TimeZone` is refused. The lease holder sends each listed tick, and skips the ones that pass while no client holds the lease.
- The budget's clock is a parameter of `timekeeper.Preview`, so its test moves a fake clock, as pg-boss's mocks `Date.now`.
- Measured with the real clock, 1000 occurrences of `0 0 29 2 *` take 13 to 68 ms, `0 0 1 1 *` 4 to 11 ms and `FREQ=YEARLY;BYMONTH=2;BYMONTHDAY=29` 18 to 38 ms, under the race detector. pg-boss's comment puts the first at about 6 seconds, so the budget only matters for a pathological rule.

### What wakes a worker (M2)

Users of pg-boss name polling latency as its main cost: a job waits up to one polling interval before a worker sees it, and a chain of jobs pays that at every step (see `docs/research/go-background-jobs.md` section 9.1). pg-boss 12.41.0 does not wake a local worker on `send`, and its LISTEN/NOTIFY support is off by default. abay keeps polling as the only thing correctness depends on, and adds the wake-ups below on top. None of them changes the schema.

| Wake-up | When | Limits |
|---|---|---|
| Local send | `Send`, `Insert`, `Publish` or `Upsert` in this process created a job that is due now, on the client's own pool (`Publish` wakes each queue that received a job, or sets its workers' next-due timer for a deferred one) | Not used when the caller passes its own transaction, because abay cannot know when it commits. Those sends rely on the next two rows |
| NOTIFY | Another process, or a caller transaction at commit, inserted into a queue that has `notify` set | A hint only. The payload is ignored beyond the queue name (the payload `schedules:changed` goes to the scheduler instead, see D8, and a payload starting `flows:resolve:` to the flow resolver, see "Flows"), a missed notification costs one polling interval, and the listener reconnects as in the table above |
| Next-due timer | The last fetch saw a job whose `start_after` is in the future | One timer per worker, re-armed after each fetch (#969) |
| Local fail, retry, resume | `Fail`, `FailByID`, a worker's fail or a supervisor expiry sweep on the client's own pool failed jobs; or `Retry` or `Resume` there moved jobs back to queued | The statements do not report which jobs were retried at once, retried later or dead lettered, so a fail wakes the queue's workers and those of the queue's dead letter queue (and of a job's own dead letter queue when the job was read with metadata). A worker that then finds nothing due reads the next due time and sets its timer. Not used on a caller's transaction |
| NOTIFY on fail, retry, resume | The fail statements (`FailJobsByID`, `FailJobsByTimeout`, `FailJobsByHeartbeat`) send one transactional NOTIFY per queue with `notify` set that now holds a job due at once: the job's queue for a retry without delay, the dead letter queue for a copy. `RetryJobs` and `ResumeJobs` do the same for their queue. Gated as `InsertJobs` is (`start_after <= job_now()`) | abay addition: pg-boss 12.41.0 sends no NOTIFY from these statements. A retry with a delay sends nothing; the next-due timer or the next poll finds it |
| Local slot freed (M5a) | `Complete`, `Cancel`, `DeleteJob` or their `ByID` variants, or a worker's completion, on the client's own pool settled a job with a `group_id` or a `singleton`, `stately` or `key_strict_fifo` policy (a delete counts only a job that was not completed or cancelled). The statements report this as a `freed` column. A fail already wakes the queue (above). With `LocalGroupConcurrency`, a handler that returns wakes the other workers of its `Work` call | abay addition. Not used on a caller's transaction. A completion wakes every worker of the queue in this process, as a NOTIFY does |
| NOTIFY on slot freed (M5a) | `CompleteJobs`, `CancelJobs` and `DeleteJobsByID` send one NOTIFY for their queue, in the same statement, when a settled row frees a slot as above. They are built with the notify CTE only when the client's cached queue has `notify` set, as `InsertJobs` is, so a queue without `notify` runs the statement it ran before plus the `freed` column. The fail statements add the queue of a failed job that was active and had a `group_id` or a `singleton` or `stately` policy to `failNotified`, behind its live `queue.notify` join. A `key_strict_fifo` job still holds its key once failed, so its fail adds nothing | abay addition. A NOTIFY for a slot nobody waits for costs each listening instance one fetch per worker of the queue |
| Local redrive (M5b) | `Redrive` on the client's own pool re-created jobs in one or more queues | abay addition. Every destination queue's workers wake, since a redriven job is due at once. Not used on a caller's transaction |
| NOTIFY on redrive (M5b) | The redrive statement sends one NOTIFY per destination queue with `notify` set that received a job due now (`start_after <= job_now()`), joined to the live `queue.notify` as `failNotified` is | abay addition: pg-boss 12.41.0 sends no NOTIFY from `redriveJobs` |
| Local update and upsert (M5d) | `Upsert` on the client's own pool inserted a job, as `Send` does; or `Update` or `Upsert` there edited jobs, of which one is due now. An edit that leaves every edited job deferred sets the workers' next-due timer for the earliest | abay addition. Not used on a caller's transaction |
| NOTIFY on update and upsert (M5d) | The update statement sends one NOTIFY for its queue when an edited job can run now (`start_after <= job_now()`), built with the notify CTE only when the client's cached queue has `notify` set, as `InsertJobs` is; an upsert that inserts sends `InsertJobs`'s NOTIFY. The SQL `upsert` reads `notify` from the live queue row | Ported: pg-boss's `updateJob` sends this NOTIFY. As in pg-boss, editing a job that was already due also sends it |
| Local flow release (M5e) | A flow resolver pass in this process unblocked children: the workers of each of their queues wake, or set their next-due timer when every released child of the queue is deferred. A `Flow` on the client's own pool wakes the queues of the jobs it created unblocked, as `Insert` does | abay addition. Works on any pass: interval, hinted or `ResolveFlow` |
| NOTIFY on flow release (M5e) | The resolver's batch statement sends one NOTIFY per queue with `notify` set that holds a child it released due now, joined to the live `queue.notify` | abay addition: pg-boss's resolver emits a `flow` event and wakes nobody |
| Flow parent completed (M5e) | Not a worker wake: the complete statement sends `flows:resolve:<queue>` when it completed a flow parent, and on the client's own pool the completion hints the local resolver. Either starts a pass that releases the children at once, which then wakes their workers as above. A reconnect of the listener starts a pass over every queue | abay addition. The interval pass (`FlowInterval`, 5 s) is the backstop. The listener routes this payload to the resolver, never to the queue's workers |
| NOTIFY on publish (M5c) | The publish statement sends one NOTIFY per subscribed queue with `notify` set that received a job due now, reading `notify` from the queue rows it joined, not from the client's cache as `InsertJobs` does | pg-boss's `publish` calls `send`, which notifies each queue with `notify` set. abay's statement does the same for all queues at once |

A wake-up only makes the worker fetch sooner. It never carries the job, so a duplicate or late wake-up is harmless.

Flows had a second source of delay: the resolver that releases the next step runs on an interval claim (5 seconds by default in pg-boss). Decided in M5e: the claim stays as pg-boss has it, and a completed parent starts a pass at once through a hint that never touches the claim (see "Flows"). A child released that way started 1 to 14 ms after its parent's completion in this project's tests, and a five-step chain ran in 28 to 78 ms.

### PgBouncer

abay was tested behind PgBouncer 1.26.1 (image `edoburu/pgbouncer`) in front of the PostgreSQL 18.7 test database, in each pool mode. Each row below is one run of `go test -race -count=1 -v ./...` with `ABAY_TEST_DATABASE_URL` pointing at PgBouncer. Counts are `--- PASS` and `--- FAIL` lines: top-level tests first, then every level with subtests and the parents of failed subtests. The same command on a direct connection passed 598 top-level tests (923 at every level) and failed 2 timing tests, which passed when rerun alone.

What abay relies on, read from the code:
- LISTEN on a dedicated connection (`internal/listener`). It is the only session feature abay uses.
- Advisory locks: only `pg_advisory_xact_lock` and `pg_try_advisory_xact_lock`. No session lock exists, and `Leader` holds a lease row.
- Timeouts: `SET LOCAL` inside the transaction (`pgdb`). No session `SET`, no temporary objects, no explicit `PREPARE`.
- `application_name`: a startup parameter on a pool abay opens, read back with `current_setting`.
- `REINDEX INDEX CONCURRENTLY` and `DROP INDEX CONCURRENTLY`: one statement each, outside a transaction.
- `pg_backend_pid()`: only in the xmin holder query, to leave out its own backend. A statement runs on one server connection in every mode, so it stays right.
- pgx: abay sets no query exec mode, so pgx's default applies (`QueryExecModeCacheStatement`, named prepared statements).

| Mode | Settings | Top-level pass / fail | Every level pass / fail |
|---|---|---|---|
| Session | Defaults (first run) | 596 / 4 | 921 / 4 |
| Session | Defaults, final code | 598 / 5 | 919 / 9 |
| Transaction | pgx defaults, `max_prepared_statements` 200, no listen URL, all tests | 468 / 132 | 734 / 183 |
| Transaction | The same, `TestReindexNonOwnerReports` skipped | 559 / 40 | 867 / 57 |
| Transaction | pgx defaults, `max_prepared_statements` 0 | 153 / 428 | 313 / 582 |
| Transaction | `exec`, `max_prepared_statements` 0, no listen URL | 555 / 44 | 860 / 64 |
| Transaction | pgx defaults, `max_prepared_statements` 200, `ListenConnString` direct | 598 / 4 | 923 / 4 |
| Transaction | `cache_describe`, `max_prepared_statements` 0, `ListenConnString` direct | 598 / 4 | 923 / 4 |
| Transaction | `exec`, `max_prepared_statements` 0, `ListenConnString` direct | 596 / 6 | 920 / 7 |
| Statement | pgx defaults, `ListenConnString` direct | 170 / 414 | 330 / 568 |

Every transaction and statement row after the first skips `TestReindexNonOwnerReports`. "Listen URL" is `ABAY_TEST_LISTEN_URL` (below).

Failures by cause, with the verdict:
- **LISTEN in transaction mode: configured.** LISTEN through the pooler succeeds, and no notification ever reaches the client. A probe saw the same server connection, still listening, deliver nothing while its client was idle. The listener's `pg_listening_channels()` check passes while it lands on a server connection that ran LISTEN. In a 2-minute run it failed once at 10 s, emitted `WarningListenNotifyUnavailable` once, resubscribed and passed from then on. The client then counts as listening, so workers on notify queues poll every `NotifyPollingInterval`. Measured with default worker settings and four jobs sent by another client: pickups after 8.0, 27.0, 23.0 and 19.0 s. With `ListenNotify` off they took 1.0 s each, and with a direct LISTEN connection 2 to 8 ms. LISTEN, abay's own or a test's, caused 32 top-level failures in the second transaction run, every listener test included. The fix is the new `Config.ListenConnString` (below) or `ListenNotify` off. pg-boss documents the same limit and has no listen URL. Its remedy is a `db` adapter whose `listen` opens its own connection. An end-to-end probe at subscribe (a NOTIFY from the pool, awaited on the listener) could detect the silent case. It was not built.
- **Named prepared statements with `max_prepared_statements` 0: configured.** Statements fail with `prepared statement "stmtcache_..." already exists` (42P05, 544 times) or `does not exist` (26000). `default_query_exec_mode=cache_describe` in the connection string passes the suite.
- **A statement that fails to parse, with named statements: configured.** PgBouncer 1.26.1 keeps the client's statement name registered after the server rejected the Parse. The statement's next run on that connection fails with `FATAL: prepared statement name is already in use` (08P01), and pgx closes the connection. A probe ran a query on a missing table three times on one connection: 42P01, then the FATAL, then `conn closed`. Directly, and with `cache_describe`, `describe_exec`, `exec` or `simple_protocol` through PgBouncer, it got 42P01 three times. `TestSQLAPIPermissions` hits it, since it repeats calls that fail with 42501 at parse time.
- **`exec` and `simple_protocol`: test harness.** `TestWarningWriteTimeout/locked_table` expected a warning write that timed out behind a table lock to leave no row. On a direct connection it failed 10 of 10 times with `exec`, 9 of 10 with `simple_protocol`, and 0 of 10 with `cache_describe`. The cause: on a deadline pgx returns at once and sends the cancel request from a goroutine (`pgconn.asyncClose`), and the test released the lock right after the call returned. With `exec` (Parse, Bind, Execute and Sync in one flight) and `simple_protocol` (one Query message) the server held the whole INSERT, so it ran as soon as the lock was gone, before the cancel landed. With `cache_describe` and `describe_exec` the INSERT waited in its Parse and Describe step and the Execute was never sent, and pgx's default prepared the statement there for the first time, the same way. A probe in `exec` mode stored the row 4 of 4 times with the lock released at once and 0 of 4 times with the lock released once `pg_stat_activity` showed the INSERT gone, 5 to 20 ms after the call returned. The earlier minimal probe paused before releasing the lock, which gave the cancel time to land. The test now releases the lock only once the server dropped the INSERT, and passes 20 of 20 runs in each of `exec`, `simple_protocol`, `cache_describe`, `describe_exec` and `cache_statement`. abay's code does not assume that a statement whose context ended did not commit: it runs a statement again only after a deadlock or serialization failure, settles again only fenced, and treats a failed give-back as possibly committed. The docs say so under "A call cut short by its context" (`docs/src/content/docs/reference/errors.md`). With that fix the full race suite passes on a direct connection in `exec` and in `simple_protocol` too. `simple_protocol` needed one more test fix: `TestInstanceStopCancelsStuckHeartbeat` found the stuck heartbeat in `pg_stat_activity` by its `ON CONFLICT` clause, and with the heartbeat's JSON parameters written into the text that clause lay past the first 1 kB (`track_activity_query_size`) the view keeps. It matches the statement's start now.
- **Statement mode: unsupported.** `Start` fails with `FATAL: transaction blocks not allowed in statement pooling mode` (08P01, 548 times), since the schema install and most operations run multi-statement transactions.
- **Session `SET ROLE` in a test: test harness.** `TestReindexNonOwnerReports` runs `SET ROLE` in its pool's `AfterConnect`. Outside session mode the role stays on PgBouncer's server connections and reaches other clients, the other test binaries included. The first transaction run failed 132 top-level tests with `permission denied` (42501), and its `DROP ROLE` cleanup failed, leaving a role and 22 schemas that were dropped by hand. The harness skips the test outside session mode.
- **Direct-connection assumptions of the tests: test harness.** `PgConn().PID()` is PgBouncer's key, not the backend's pid (`TestReconnectAfterTerminate`, `TestUpsertCallerTransaction`). In transaction mode an idle server connection carries its last client's `application_name`, so terminating backends by name finds none (`TestWorkReconnectWake`, `TestInstanceWarningData`, `TestFlowReleaseOnReconnect`, `TestWarningSourcesPersist/listen_notify_unavailable`, and sometimes `TestConnectionsTerminated`). A server connection outlives its client (`TestStopDuringReindex` waits for the backend to exit; `TestXminHorizonWarning/pinned` and `TestXminHorizonUnreadableSources/none` wait for table statistics flushed when a connection closes). PgBouncer refuses the startup parameter `default_transaction_isolation` (`TestUpsertSerializationFailure`).
- **Timing flakes: not PgBouncer.** `TestLeaderSlowFunctionSkipsTicks` and `TestStopCancelsBlockedClaim` also failed on the direct run. In the final session run `TestUpdateWakesWorkers/local` (2.0 s against a 1 s bound) and `TestUpsertWakesWorkers/deferred` (2.5 s against 2 s) failed, and both passed 3 of 3 when rerun alone through session mode.
- **One `FATAL: invalid server parameter` (08P01): not explained.** PgBouncer sent it during `Start` in `TestFailRetryDelays`, once in eight transaction runs. Ten reruns of that test beside `TestReleaseQueueDeletionTime`, which connects with other `DateStyle` and `TimeZone` settings, passed.

Code change: `Config.ListenConnString string`, an abay addition. When set, `New` parses it with `pgx.ParseConfig` (a bad string is `ErrInvalidConfig`), and the notifier opens the LISTEN connection from it instead of the pool's settings. Without an `application_name` of its own, it takes the pool's: abay's `abay:` name, or a `Pool`'s own name. Empty, the default, leaves the direct-connection path as it was. Tests: `TestListenConnStringName` (the naming, including a caller's `Pool`), `TestListenConnString` (the listener's backend carries the string's name, and a NOTIFY from another client wakes a worker in milliseconds), `TestListenConnStringUnreachable` (the pool works, the listener warns, and workers keep `PollingInterval`), and a bad string in `TestNewValidatesConfig`. With the notifier made to ignore the field, the two integration tests fail. Behind PgBouncer every test client got it through `ABAY_TEST_LISTEN_URL`, in the rows marked `ListenConnString` direct.

Test harness change: `internal/testdb` reads `ABAY_TEST_LISTEN_URL` (`ListenURL`, `ListenOrURL`). `testConfig` passes it as `ListenConnString`, empty unless set. The tests that LISTEN on a connection of their own open it from `ListenOrURL`, and so does the listener package's `setup`. `TestResumeNotifies` now listens on its own connection rather than one borrowed from the client's pool.

The harness started PgBouncer with host networking, `listen_addr` 127.0.0.1, `auth_type` scram-sha-256 (so the entrypoint stores the plain password PgBouncer needs to log in to a SCRAM server), `max_client_conn` 2000 and `default_pool_size` 80. Host networking reaches the database on 127.0.0.1:5466 without a Docker network. A host gateway address cannot reach it, since compose.yaml publishes the port on 127.0.0.1 only. PgBouncer is not in CI: its harness failures would need a skip list.

### Positioning and documentation duties

- abay is for durable work at low to moderate volume, with the job written in the same transaction as the business data. It is not a replacement for a broker under sustained high throughput. pg-boss publishes no throughput figures, so abay must measure its own (a benchmark in the repository) before the docs state any number.
- It needs no Postgres extension, so it runs on managed services. Keep it that way.
- The docs must say that a job can run more than once (a worker killed mid-run is retried after expiry or a missed heartbeat), that handlers therefore have to be safe to repeat, and how `Stop` behaves when the platform sends a shutdown signal.

Later additions that the tracker suggests and that need no schema change: typed queue handles with generics (`Queue[T]`, pg-boss #692), `Drain` for run-until-empty processes (#973), a handler error that sends one job straight to the dead letter queue (#516).

## 5. Not planned

What abay has of each public part of pg-boss, and which gaps are not decided yet: `docs/pgboss-study/05-coverage.md`.

- Backends other than PostgreSQL 13+.
- Sharing a database with Node pg-boss, reading or migrating a pg-boss schema, and the BAM background-migration runner.
- A web dashboard, HTTP proxy and CLI, for now.
- ORM adapters. `DB` covers pgx; a `database/sql` adapter can come later.
- Not in the first release, but no longer ruled out now that abay owns its schema: UUIDv7 ids, strict per-group counters, group limits stored on the queue row, a cancel-children flag for flows. Each needs a column or index beyond the copied layout and goes in as a numbered migration.
- Using `queue.singletons_active` as a fetch filter (it caused pg-boss #956), an advisory lock on every group fetch (rejected upstream as too slow), and a table of job lifecycle events (rejected upstream for write volume).

## 6. Attribution

The schema and SQL statements are derived from pg-boss, copyright (c) 2016 Tim Jones, MIT license. The notice is kept in `NOTICE`.
