# Background jobs in Go: the landscape, and whether a pg-boss port is needed

Research date: 2026-12-05. Every claim about a tool links to its source. Each tag says how far the claim was checked:

- **[P]**: checked today on a primary source: the project's own repository, README, docs, license file, pricing page, release list, GitHub API metadata, the pkg.go.dev importer page, the npm download API, or the original author's post.
- **[S]**: secondary source: a third-party article, a forum thread, a search-engine summary, or a vendor writing about a competitor.
- **[U]**: not verified today. It comes from general knowledge or a source I could not open. Treat it as a lead.

The GitHub figures (stars, last push, latest release, licence) were taken from the GitHub REST API on 2026-12-05 **[P]**. The importer counts are pkg.go.dev's "Known importing modules" figure on the same day **[P]**. That figure counts only public modules, so it understates private use badly. Use it to compare tools, not to count users.

---

## 0. The short version

- In 2026 most Go teams handle background work in one of three ways. Small or best-effort work runs in goroutines plus an in-process cron. A web app already on Postgres uses **River**. A team already running Redis uses **asynq**. Long multi-step processes go to a workflow engine (**Temporal**, or more and more often **DBOS** or **Hatchet**, both built on Postgres).
- The idea that a Go pg-boss port fills a Go-plus-Node gap is much weaker than it was a year ago. River now ships a **Node.js worker runtime**, along with Java, Rust and Ruby runtimes, all sharing one database protocol ([README](https://github.com/riverqueue/river), [js/README](https://github.com/riverqueue/river/tree/master/js)) **[P]**. **Workhorse**, a new Apache-2.0 Postgres queue, ships workers for TypeScript, Go and five other languages, and has most of pg-boss's queue-policy features ([features.md](https://github.com/stablemates/workhorse/blob/main/docs/features.md)) **[P]**. DBOS supports cross-language enqueueing as well ([docs](https://docs.dbos.dev/explanations/portable-workflows)) **[P]**.
- The features River keeps behind its paid tier (global concurrency limits, dead letter queue, durable cron, workflows) are available free in Go elsewhere: DBOS (MIT), Workhorse (Apache-2.0) and Hatchet (MIT, but it runs as a separate service). See section 12.
- The one real gap left is **interop with databases that already run pg-boss**. That gap has a large potential audience, since pg-boss shows about 5.7M npm downloads a week ([npm API](https://api.npmjs.org/downloads/point/last-week/pg-boss)) **[P]**. It is also expensive to serve. pg-boss moved from schema version 27 to version 48 during 2026 and shipped 93 releases this year (section 10.1) **[P]**. Both earlier ports of this kind stalled: que-go is now archived and pgboss-rs is pinned at schema 26.

---

## 1. Vocabulary in plain language

- **Job queue** (also "task queue" or "background jobs"): you record "do X later with these arguments". A worker picks the job up, runs it, and retries it if it fails. The library tracks each job's state (available, running, retrying, completed, failed or dead). Examples: River, asynq, pg-boss, Sidekiq.
- **Message queue or broker**: moves messages between services. It knows about delivery and acknowledgement, not about jobs, so retries with backoff, cron and uniqueness are left to you. Examples: RabbitMQ, NATS JetStream, Kafka, SQS, pgmq.
- **Workflow engine** (also "durable execution"): runs a function made of many steps and saves progress after each one. After a crash it resumes at the last completed step. It can sleep for days or wait for an outside signal. Examples: Temporal, Cadence, Restate, Inngest, DBOS, Hatchet.
- **At-least-once delivery**: every queue here can run a job twice, for example after a crash that happens after the work but before the acknowledgement. Handlers therefore need to be **idempotent**, meaning that running them twice is harmless.
- **Transactional enqueue**: the job is inserted in the same database transaction as your business data. If the transaction rolls back, the job disappears too, and the job never runs before the data it needs has committed. This works only when the queue lives in your application database, which is the main argument for Postgres-backed queues ([River docs](https://riverqueue.com/docs/transactional-enqueueing)) **[P]**.
- **`SELECT ... FOR UPDATE SKIP LOCKED`**: the Postgres feature behind modern SQL queues. Each worker locks a row and other workers skip rows that are already locked instead of waiting on them.
- **Transactional outbox**: the general form of transactional enqueue for systems whose broker lives outside the database. You write an "event" row in the business transaction, and a relay process later publishes it to Kafka, NATS or another broker.
- **Dead letter queue (DLQ)**: where a job goes after it has used up its retries, so a person can inspect it and replay ("redrive") it.

---

## 2. Comparison table

Legend: Y = built in and free; Pro or Ent = paid tier only; ~ = partial or do-it-yourself; N = no; ? = not verified. "Polyglot" means that services in other languages can enqueue jobs, work them, or both.

| Tool | Backend | License | Maintained? | Latest release (date) | Retries | Cron or scheduling | Uniqueness or dedupe | Concurrency limits | DLQ | Workflows | UI | Transactional enqueue | Polyglot |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| [River](https://github.com/riverqueue/river) OSS | Postgres or SQLite | MPL-2.0 | Very active | v0.51.2 (2026-11-09) | Y | Y (periodic jobs defined in code; not durable) | Y (by args, period, queue, state) | ~ per-client `MaxWorkers`; global limits are Pro | Pro | Pro | Y ([riverui](https://github.com/riverqueue/riverui)) | Y | Y: Go, JS/TS, Java, Ruby, Rust workers; Python insert-only |
| [River Pro](https://riverqueue.com/pro) | same | commercial, $125/month | active | n/a | Y | durable periodic jobs | Y + sequences | Y (global, partitioned) | Y | Y | Y | Y | Pro packages for Go, Ruby, Rust, TS ([docs](https://riverqueue.com/docs/pro)) |
| [Workhorse](https://github.com/stablemates/workhorse) | Postgres | Apache-2.0 | Active; one main author; new | v1.0.0 (2026-11-25) | Y | Y (schedules synchronized into the database) | Y (idempotency, keyed debounce, keyed throttle) | Y (keyed, fleet-wide, rate limits, budgets) | Y (with audited redrive) | ~ (task groups and dependencies; "workflow runtime" listed as not supported) | Y | Y | Y: TS, Python, Go, Rust, Ruby, JVM, .NET |
| [DBOS Transact Go](https://github.com/dbos-inc/dbos-transact-golang) | Postgres | MIT | Active | v1.10.0 (2026-11-24) | Y | Y (schedules stored in Postgres) | Y (dedup ID) | Y (per-worker, global, partitioned, rate limit) | ~ (ERROR state after max recovery attempts) | Y (durable workflows) | Paid console ([pricing](https://www.dbos.dev/pricing)) | Y (same database) | Y (portable JSON across Go, TS, Python, Java, PL/pgSQL) |
| [Hatchet](https://github.com/hatchet-dev/hatchet) | Postgres (RabbitMQ optional); separate engine service | MIT | Very active | v0.120.24 (2026-11-23) | Y | Y | ? | Y (dynamic keys, rate limits) | ? | Y (DAGs, durable tasks) | Y | N (separate service) | Y: Go, TS, Python, Ruby |
| [asynq](https://github.com/hibiken/asynq) | Redis | MIT | Low activity; community maintainer merges PRs | v0.26.0 (2026-02-03) | Y | Y (periodic tasks) | Y (unique option) | ~ per server | ~ ("archived" tasks, **[U]**) | N (most-requested open issue) | Y ([asynqmon](https://github.com/hibiken/asynqmon), last release 2022) | N | N (open request since 2020) |
| [Faktory](https://github.com/contribsys/faktory) | Own server (embedded Redis) | AGPL server; MPL-2.0 Go worker | Active | v1.10.0 (2026-08-10) | Y | Ent | Ent | Ent (throttling) | Y ("dead" set, **[U]**) | Ent (batches) | Y | N | Y by design |
| [machinery](https://github.com/RichardKnop/machinery) | Redis, AMQP, SQS, GCP Pub/Sub, DynamoDB | MPL-2.0 | Barely | v2.0.16 (2025-08-22) | Y | ? | ? | ? | ? | ~ (chains, groups, chords **[U]**) | N | N | N |
| [gocraft/work](https://github.com/gocraft/work) | Redis | MIT | Abandoned | v0.5.1 (2018-06-06) | Y | Y | Y | ~ | ~ (dead jobs) | N | Y | N | N |
| [gue](https://github.com/vgarvardt/gue) | Postgres | MIT | Small, maintained | v6.0.1 (2026-09-08) | Y (backoff) | N | ? | ~ per pool | N | N | N | Y | N |
| [neoq](https://github.com/acaloiaro/neoq) | memory, Postgres, Redis | MIT | Moved off GitHub; small | v0.72.0 (2026-08-10) | Y | Y | Y (payload fingerprint) | Y per queue | N | N | N | ? | N |
| [dataddo/pgq](https://github.com/dataddo/pgq) | Postgres (one table per queue) | Apache-2.0 | Small | no tagged releases; last commit 2026-07-14 | ~ | Y (scheduled messages) | N | ~ | N | N | N (SQL is the UI) | Y | ~ (just a table) |
| [que-go](https://github.com/bgentry/que-go) | Postgres | MIT | **Archived**; points to River | v1.0.1 (2023) | Y | N | N | ~ | N | N | N | Y | Was interoperable with Ruby Que |
| [pgmq](https://github.com/pgmq/pgmq) + [pgmq-go](https://github.com/craigpastro/pgmq-go) | Postgres extension or SQL | PostgreSQL / MIT | pgmq active; pgmq-go quiet | pgmq v1.13.2 (2026-11-18); pgmq-go v0.6.0 (2025-02-22) | ~ (visibility timeout) | N | N | N | ~ | N | N | Y | Y (SQL API) |
| [Temporal](https://github.com/temporalio/temporal) | Own cluster (Cassandra, Postgres or MySQL **[U]**) | MIT | Very active | server v1.32.2 (2026-11-02); Go SDK v1.52.0 (2026-11-24) | Y | Y | Y (workflow ID) | ~ | n/a | Y | Y | N | Y |
| [Watermill](https://github.com/ThreeDotsLabs/watermill) | many (Kafka, NATS, AMQP, SQL, Redis Streams and others) | MIT | Active | v1.5.3 (2026-08-25) | ~ (middleware) | N | ~ | ~ | ~ (poison queue middleware **[U]**) | N | N | Y (SQL pub/sub plus Forwarder) | via broker |
| [gocron v2](https://github.com/go-co-op/gocron) | in-process | MIT | Active | v2.23.2 (2026-11-18) | N | Y | N | ~ | N | N | N | N | N |
| [robfig/cron](https://github.com/robfig/cron) | in-process | MIT | Dormant since 2021 | v3.0.1 tag (last commit 2021-01-06) | N | Y | N | N | N | N | N | N | N |
| *Reference:* [pg-boss](https://github.com/timgit/pg-boss) (Node) | Postgres | MIT | Very active, one maintainer | 12.41.0 (2026-12-04) | Y | Y (cron, RRULE, stored in DB) | Y (queue policies, singleton, debounce or throttle) | Y (local, global group concurrency) | Y (with redrive) | Y (flows) | Y (dashboard) | Y | ~ ("SQL support for non-Node.js runtimes for most operations") |

Sources for the table cells are given in the sections below. Every row's metadata comes from the GitHub API **[P]**.

### Adoption signals (2026-12-05) [P]

| Tool | GitHub stars | pkg.go.dev known importing modules |
|---|---|---|
| robfig/cron/v3 | 14,200 | 6,557 |
| hibiken/asynq | 13,863 | 1,284 |
| ThreeDotsLabs/watermill | 9,983 | 647 |
| go-co-op/gocron/v2 | 7,203 | 645 |
| temporal (server) / sdk-go | 24,890 / 1,007 | 796 (`go.temporal.io/sdk/client`) |
| RichardKnop/machinery | 7,979 | 142 (v1) + 87 (v2) |
| gocraft/work | 2,524 | 220 |
| riverqueue/river | 5,975 | 216 |
| contribsys/faktory | 6,154 | 28 (Go worker) |
| restatedev/sdk-go | 70 | 23 |
| bgentry/que-go | 322 (archived) | 21 |
| dbos-transact-golang | 884 | 15 |
| inngest/inngestgo | 117 | 11 |
| maragudk/goqite (SQLite or Postgres) | 543 | 9 |
| vgarvardt/gue | 316 | 7 (v5) + 1 (v6) |
| hatchet Go SDK | 8,393 (whole repo) | 7 + 6 |
| acaloiaro/neoq | 340 | 3 |
| pgmq-go | 116 | 2 |
| dataddo/pgq | 139 | 1 |
| stablemates/workhorse (Go module) | 47 (whole repo) | 1 |

On the npm side, for comparison (week of 2026-11-28 to 2026-12-04) **[P]** ([npm downloads API](https://api.npmjs.org/downloads/point/last-week/pg-boss)): pg-boss 5,695,082; bullmq 14,539,629; graphile-worker 1,407,083; @dbos-inc/dbos-sdk 944,459; riverqueue (River's JS package) 20,895; @stablemates/workhorse 236. Download counts include CI runs and transitive installs, so they overstate how many teams use a package.

---

## 3. No library at all

**What it looks like.** A goroutine started from a request handler (`go sendEmail(...)`); a buffered channel feeding a worker pool; `errgroup` for fan-out with a cancellable context; a `time.Ticker` loop for periodic work; or an in-process cron library: [robfig/cron](https://github.com/robfig/cron), which is dormant but is still the most-imported Go scheduling package at 6,557 importing modules, or [go-co-op/gocron v2](https://github.com/go-co-op/gocron), which is active **[P]**.

**When it is enough.** Use it for work that is cheap to lose and safe to repeat: cache warming, best-effort notifications, metrics flushes, cleanups that run again next tick anyway. A 2026 Encore guide makes the same split. Its author calls a goroutine the right tool for work that is "cheap to lose" ([Encore, Ivan Cernja, 2026-11-09](https://encore.dev/articles/golang-background-jobs)) **[S]**. Encore sells a competing product, so read its comparisons with that in mind.

**What breaks, and when.**
1. **Process restarts and deploys.** Anything in memory is lost. Graceful shutdown (stop accepting work, then wait on a `sync.WaitGroup` or errgroup) helps with planned restarts but not with crashes or OOM kills.
2. **Retries.** You write the backoff, jitter and attempt limit yourself, and there is no record of what failed.
3. **Multiple replicas.** A `time.Ticker` or cron entry runs once per replica. Running three pods means the job runs three times. gocron addresses this with pluggable **Electors** (one leader runs everything) and **Lockers** (a lock per run, kept in Redis, etcd or Postgres) ([gocron README](https://github.com/go-co-op/gocron#distributed-instances-of-gocron)) **[P]**. The same point appears in the Encore article **[S]**.
4. **Visibility.** There is no UI, no list of pending or failed work, and no way to replay something.
5. **Back-pressure.** A full buffered channel blocks the request path, or you drop work without noticing.
6. **Request contexts.** A goroutine started with the request's `ctx` is cancelled when the response is sent. This classic bug comes up in most write-ups **[S]**.

A rule of thumb that most sources agree on **[S]**: once a job must survive a crash, needs retries, or must run exactly once across several replicas, you have outgrown goroutines and need durable storage. That storage could be a library, a broker or a database table.

---

## 4. Redis-backed queues

### hibiken/asynq: the default choice for Redis
- MIT; 13,863 stars; 1,284 importing modules, the most of any Go job queue **[P]**.
- Features listed in the [README](https://github.com/hibiken/asynq): at-least-once execution, scheduling, retries, recovery after a worker crash, weighted and strict priority queues, de-duplication through a unique option, per-task timeout and deadline, task aggregation (grouping), middleware, queue pause, periodic tasks, Redis Sentinel, Prometheus metrics, a web UI and a CLI **[P]**.
- **Status:** the README still says the project is pre-1.0 and "undergoing moderate development". Releases are sparse: v0.25.1 came out on 2024-12-11 and v0.26.0 on 2026-02-03. Recent commits are mostly community pull requests merged by a co-maintainer (`kamikazechaser`) ([commits](https://github.com/hibiken/asynq/commits/master)) **[P]**. The web UI, asynqmon, last released in 2022-05 ([asynqmon](https://github.com/hibiken/asynqmon)) **[P]**.
- **Complaints and gaps:** the most-reacted open issues are "Support Workflow" ([#244](https://github.com/hibiken/asynq/issues/244), 29 reactions), "Client in other languages" ([#105](https://github.com/hibiken/asynq/issues/105), 28), "Support other message brokers" ([#173](https://github.com/hibiken/asynq/issues/173)) and "Need maintainers?" ([#626](https://github.com/hibiken/asynq/issues/626), opened 2023) **[P]**. In a June 2026 HN thread, one user said asynq was "really solid" in production even though "development is not as active anymore" ([HN, TN1ck, 2026-06-23](https://news.ycombinator.com/item?id=48628338)) **[P]**.
- Durability depends on how Redis persistence is configured (AOF or RDB) **[S]** ([Encore](https://encore.dev/articles/golang-background-jobs)). Enqueue cannot share a transaction with your SQL data.

### RichardKnop/machinery
- MPL-2.0; supports Redis, AMQP, SQS, GCP Pub/Sub and DynamoDB, with result backends; v2 is the recommended module ([README](https://github.com/RichardKnop/machinery)) **[P]**.
- The last release was v2.0.16 on 2025-08-22; the last push was 2025-11; 247 open issues **[P]**. It is effectively in maintenance mode. Not a good choice for new projects.

### gocraft/work
- MIT, "Very similar to Sidekiq for Go": unique jobs, a web UI and cron-like scheduling ([README](https://github.com/gocraft/work)) **[P]**.
- The last release was in **2018** and the last push in 2024-06 **[P]**. It is abandoned, though 220 modules still import it.

### Faktory (contribsys, by the author of Sidekiq)
- A language-agnostic job server. Workers exist for many languages; the Go worker is [faktory_worker_go](https://github.com/contribsys/faktory_worker_go) (MPL-2.0, tag v1.7.0) **[P]**.
- The server is **AGPL** ("only the server is AGPL licensed") ([LICENSE](https://github.com/contribsys/faktory/blob/main/LICENSE)) **[P]**.
- Open source versus Enterprise: the [Faktory page](https://contribsys.com/faktory/) links Cron Jobs, Unique Jobs, Expiring Jobs, Queue Throttling, Batches/Workflows, Job Status and the Redis Gateway to "Ent-" wiki pages, which suggests they are Enterprise features. Enterprise costs **"Starting at $299/mo"** **[P]** for the price. The feature-to-tier mapping is **[S]**: the comparison table's checkmarks did not render, so I inferred it from the link names.
- v1.10.0 was released on 2026-08-10 **[P]**. Only 28 Go modules import the Go worker. Faktory is mostly used by Ruby shops, which come for the Sidekiq author.

### Others
- [vmihailenco/taskq](https://github.com/vmihailenco/taskq): Redis, SQS, IronMQ and in-memory backends; BSD-2; v5.0.1 (2026-11-18) **[P]**.

**When Go teams pick Redis:** when they already run Redis, need low enqueue latency and high throughput, and don't need transactional enqueue. Asynq is the usual pick **[S]** ([Encore](https://encore.dev/articles/golang-background-jobs)).

---

## 5. PostgreSQL-backed queues

### riverqueue/river: the de facto standard for Go on Postgres
- Built by Brandur Leach and Blake Gentry. Blake Gentry also wrote que-go, the archived Go port of Ruby's Que. Announced 2023-11-20 ([brandur.org/river](https://brandur.org/river)) **[P]**.
- **License:** MPL-2.0 ([LICENSE](https://github.com/riverqueue/river/blob/master/LICENSE)) **[P]**. MPL is a file-level weak copyleft: if you change River's own files and distribute them, you share those changes; your own code is unaffected. The license choice was questioned at launch ([#47](https://github.com/riverqueue/river/issues/47)) **[P]**.
- **Status:** 5,975 stars; last push 2026-12-04; v0.51.2 (2026-11-09). It is still **pre-1.0** **[P]**.
- **Open-source features** ([README](https://github.com/riverqueue/river)) **[P]**: transactional enqueue (`InsertTx`), batch insert through `COPY FROM`, cancelling, snoozing, error and panic handlers, multiple queues, periodic and cron jobs, scheduled jobs, subscriptions for telemetry, test helpers, transactional job completion, **unique jobs by args, period, queue and state**, a web UI, work functions, and resumable jobs (the `example_resumable_*` files in the repo). It runs on Postgres or SQLite.
- **New in 2026, and important for this decision: River is now polyglot with real workers.** The README says it has "support for Go, Java, JavaScript/TypeScript, Ruby, and Rust. All implementations are fully cross-compatible -- enqueue in one language and process in another." Python remains insert-only ([README](https://github.com/riverqueue/river)) **[P]**.
  - The JS/TS implementation (npm package `riverqueue`) ships a `Client` with `queues` and `workers`, plus drivers for node-postgres, Knex, Prisma and SQLite ([js/README](https://github.com/riverqueue/river/tree/master/js)) **[P]**. Release history: 0.1.0 on 2026-06-01, 0.2.0 on 2026-10-07, 0.3.0 on 2026-10-26, 0.3.2 on 2026-11-09 ([CHANGELOG](https://github.com/riverqueue/river/blob/master/js/CHANGELOG.md)) **[P]**. It **requires Node.js 24 or newer**, and on Node 24 it needs a `Temporal` polyfill **[P]**.
  - In mixed fleets, leader election and the maintenance services are shared across languages. "A stuck job whose kind the leading client has no worker for is discarded instead of retried" ([js/docs/deployment.md](https://github.com/riverqueue/river/blob/master/js/docs/deployment.md)) **[P]**. This is a sharp edge worth knowing about.
- **River Pro** ([riverqueue.com/pro](https://riverqueue.com/pro), [docs/pro](https://riverqueue.com/docs/pro)) **[P]**:
  - Pro-only features: **workflows, batching, sequences (strict ordering), concurrency limits (global and partitioned), dead letter queue, durable periodic jobs, encrypted jobs, ephemeral jobs, per-queue job retention**.
  - Price: **$125 USD per month** for Pro (up to 20 developers, email support). A Monthly/Yearly toggle shows "Save $300". Enterprise is "Custom" (unlimited developers, Slack support, SOC 2 report). **[P]** for the strings. My reading of "Save $300" as an annual price of about $1,200 a year is inference **[U]**.
  - Pro is distributed as private Go modules, gems, crates and npm packages. Java is not mentioned for Pro **[P]**.
  - The maintainers' position, from a June 2026 HN thread: River is "built around an entirely open core", basic background jobs are "good enough for most apps", and workflows are gated behind Pro ([HN, brandur, 2026-06-22](https://news.ycombinator.com/item?id=48628338)) **[P]**.
- **Benchmarks published by the maintainers:** about **46k jobs/sec** in a burn-down of 1,000,000 jobs on an 8-core 2022 M2 MacBook Air with 2,000 worker goroutines. The page warns against comparing these numbers with other systems ([riverqueue.com/docs/benchmarks](https://riverqueue.com/docs/benchmarks)) **[P]**. The 2023 launch post said "~10k trivial jobs a second" on a laptop, before any optimization ([brandur.org/river](https://brandur.org/river)) **[P]**.
- **Complaints:** the Pro gating is the main one. In the June 2026 HN thread, one user said "many features are locked behind Pro" and chose RabbitMQ instead ([HN, absoluteunit1](https://news.ycombinator.com/item?id=48628338)) **[P]**. Another said the gating made them "hesitant" ([HN, dwrodri](https://news.ycombinator.com/item?id=48628338)) **[P]**. In the issue tracker, people ask for an inspector or introspection API ([#781](https://github.com/riverqueue/river/issues/781)) and pointed out that periodic jobs must be configured on every client ([#658](https://github.com/riverqueue/river/issues/658)) **[P]**.

### stablemates/workhorse: the newest entrant, and the closest to what a Go pg-boss would be
- "A durable task queue for PostgreSQL, with TypeScript, Python, Go, Rust, Ruby, Java, Kotlin, and C# workers on one SQL protocol." The queue logic lives in "versioned SQL functions inside the database you already run" ([README](https://github.com/stablemates/workhorse)) **[P]**.
- **License:** Apache-2.0, with a CLA for contributors **[P]**.
- **Status:** repository created 2026-07-22; v1.0.0 released 2026-11-25; 47 stars; 1 importing Go module; 236 npm downloads a week. One author accounts for 2,226 commits and the next human contributor for 9 ([contributors](https://github.com/stablemates/workhorse/graphs/contributors)) **[P]**. The feature matrix is anchored to **schema version 109** **[P]**, which shows how much the schema has churned in four months.
- **Features** marked "Supported" in [docs/features.md](https://github.com/stablemates/workhorse/blob/main/docs/features.md) **[P]**: transactional and idempotent batch enqueue, FIFO `SKIP LOCKED` claims, leases, heartbeats and fencing, persisted retry policies, queue pause, resume and purge, OpenTelemetry, **fleet-wide concurrency policies (per queue and per key)**, **token-bucket rate limits (per queue and per key)**, cross-queue budgets, **keyed debounce and throttle**, enqueue idempotency, **dead letters with audited redrive**, **task groups with completion callbacks**, task dependencies, deadlines and timeouts, schedules synchronized into the database, and a dashboard.
- Listed as "not supported today": a workflow runtime, "Online production migration guarantees", and a public HTTP ingress API **[P]**.
- The [parity matrix](https://github.com/stablemates/workhorse/blob/main/docs/parity.md) marks **Go as "Supported" for every client capability**, including concurrency keys and policy management, rate limits, debounce, throttle and dependencies **[P]**.
- My view: it covers almost every pg-boss feature that River keeps behind Pro, for free, with Go as a first-class language. The risks are that it is very young, depends on one maintainer, and has no visible adoption yet.

### DBOS Transact for Go (also covered in section 7)
- MIT. A library, not a server: "durable workflow orchestration on top of Postgres" ([README](https://github.com/dbos-inc/dbos-transact-golang)) **[P]**. v1.10.0 (2026-11-24); 884 stars **[P]**.
- **Queues** ([queue tutorial](https://docs.dbos.dev/golang/tutorials/queue-tutorial)) **[P]**: per-process worker concurrency, **global concurrency across processes**, **rate limiting**, **deduplication IDs**, priority, and **partitioned queues** with per-partition concurrency and rate limits.
- **Durable cron:** `dbos.CreateSchedule` stores the schedule in Postgres ([README](https://github.com/dbos-inc/dbos-transact-golang)) **[P]**.
- **Dead letters:** there is no separate DLQ object. A workflow that exceeds its maximum recovery attempts moves to an ERROR state that can be inspected and restarted. **[S]** (from DBOS's TypeScript and Python docs as relayed by search; I did not open a Go page that states this).
- **Paid parts:** the library is free. The workflow management console and Conductor come with DBOS Pro ($99/month) or Teams ($499/month) ([pricing](https://www.dbos.dev/pricing)) **[P]**.
- The programming model is different: you register workflows and steps, and enqueue *workflows*, not job-args structs. Arguments must be deterministic and serializable.

### vgarvardt/gue
- MIT; it began as a fork of que-go, but v2 rewrote the table and queries and broke compatibility ([README](https://github.com/vgarvardt/gue)) **[P]**. It now claims jobs with `FOR UPDATE SKIP LOCKED` ([client.go](https://github.com/vgarvardt/gue/blob/master/client.go)) and supports exponential or constant backoff ([backoff.go](https://github.com/vgarvardt/gue/blob/master/backoff.go)) **[P]**.
- v6.0.1 (2026-09-08); 316 stars; few public importers **[P]**. A deliberately small library: no cron, no UI, no DLQ.

### acaloiaro/neoq
- MIT. It aims to be queue-agnostic, with in-memory, Postgres and Redis backends behind one handler API. It offers retries with backoff and jitter, uniqueness by payload fingerprint, timeouts, cron and per-queue concurrency ([README](https://github.com/acaloiaro/neoq)) **[P]**.
- The README says it "has been moved to code.adriano.fyi". The GitHub mirror shows v0.72.0 (2026-08-10) and 3 importing modules **[P]**.

### dataddo/pgq
- Apache-2.0. Each queue is a plain Postgres table that you own and can extend; consumers update a few required fields. It supports scheduled messages and is pitched at medium-to-long jobs and at observability through SQL ([README](https://github.com/dataddo/pgq)) **[P]**. There are no tagged releases; the last commit was 2026-07-14 **[P]**.

### bgentry/que-go: archived
- "que-go is unmaintained. Please check out River" ([README](https://github.com/bgentry/que-go)) **[P]**. It was "a fully interoperable Golang port" of Ruby's Que, so you could enqueue from Rails and work the jobs in Go **[P]**. This is the closest historical precedent to a Go pg-boss port (see section 12).

### pgmq, PgQue and others: message queues, not job frameworks
- **pgmq**: an SQS-like queue (visibility timeouts and archives) installed as a Postgres extension or as plain SQL. PostgreSQL license; v1.13.2 (2026-11-18) ([repo](https://github.com/pgmq/pgmq)) **[P]**. Its Go client, [pgmq-go](https://github.com/craigpastro/pgmq-go), is MIT with v0.6.0 from 2025-02 **[P]**. It has no cron, uniqueness or concurrency policies; you build those yourself.
- **PgQue** (Nikolay Samokhvalov, 2026): repackages Skype's PgQ in pure SQL. It promises "zero bloat" by batching on snapshots and rotating tables with TRUNCATE instead of deleting rows. Its README describes River, Que and pg-boss as "job queue frameworks" and itself as an "event/message queue" ([repo](https://github.com/NikolayS/pgque)) **[P]** (read through a fetch summary). It was discussed on HN on 2026-04-18 ([HN](https://news.ycombinator.com/item?id=47817349)) **[P]**.
- **goqite** (maragudk): an SQS-like queue on SQLite that "Also supports Postgres!"; MIT; v0.4.0 ([README](https://github.com/maragudk/goqite)) **[P]**.
- Many smaller libraries turn up on pkg.go.dev (kyu, pgqueue, go-pgxq, mergestat/pqueue and others) **[S]** (search results only). None show adoption.

---

## 6. Brokers and cloud queues used for jobs

Teams choose these when work has to cross service boundaries, when throughput or availability must not depend on the application database, when several consumers need the same events (fan-out or replay), or when the platform team already runs the infrastructure.

- **NATS JetStream**: Apache-2.0; nats-server v2.15.3 (2026-11-11) **[P]**. Durable streams with pull consumers, explicit acks, and `MaxAckPending` as a fleet-wide in-flight cap (default 1000) ([docs](https://docs.nats.io/nats-concepts/jetstream/consumers)) **[P]**. Redelivery limits, backoff, work-queue retention and dedupe windows exist but were not on the page I read **[U]**. Popular with Go developers because the server is itself written in Go and **can be embedded in a Go binary**. On HN in 2025, one developer described embedding NATS "for one server, one binary to deploy" ([HN, KingOfCoders, 2025-05-18](https://news.ycombinator.com/item?id=43993982)) **[P]**.
- **RabbitMQ**: a classic AMQP broker with per-queue DLX (dead letter exchanges), TTLs and priorities **[U]**. People still choose it for being "very reliable" and needing little babysitting ([HN, speedgoose, 2025-05-16](https://news.ycombinator.com/item?id=43993982)) **[P]**.
- **Kafka or Redpanda**: logs for high throughput, replay and many consumers. It is not a job queue: per-message retries and delays are left to you **[U]**.
- **AWS SQS**: dead letter queues through a redrive policy with `maxReceiveCount`, plus DLQ redrive back to the source queue ([AWS docs](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-dead-letter-queues.html)) **[P]**. One HN user's case for it: "Zero maintenance, zero cost when unused" ([HN, mlhpdx, 2025-05-18](https://news.ycombinator.com/item?id=43993982)) **[P]**. You still write the polling loop, concurrency control and shutdown handling yourself ([Encore](https://encore.dev/articles/golang-background-jobs)) **[S]**.
- **Google Cloud Tasks**: per-queue rate limits, retries, scheduled delivery, **deduplication by task name** (names are remembered for 24 hours after deletion), and HTTP targets with a deadline of 10 minutes by default and 30 at most ([docs](https://docs.cloud.google.com/tasks/docs/dual-overview)) **[P]**. **Pub/Sub** is for fan-out and events rather than jobs **[U]**.
- **ThreeDotsLabs/watermill**: MIT, v1.5.3 **[P]**. A Go library that puts one API over many pub/subs: SQS/SNS, Google Pub/Sub, Kafka, NATS JetStream, RabbitMQ, Redis Streams, **SQL (PostgreSQL, MySQL)**, SQLite, Go channels and others. Its **Forwarder** component implements the **outbox pattern** ([docs](https://watermill.io/advanced/forwarder/)) **[P]**. 647 importing modules **[P]**. If you want pg-boss-style **pub/sub fan-out on Postgres in Go**, this is the existing free answer.

---

## 7. Durable workflow engines

**How they differ from a job queue.** A job is a single function call: it succeeds, or it is retried from the start. A workflow is a program with many steps, and the engine saves the result of each step. After a crash it replays or resumes from the last completed step. It can sleep for weeks, wait for a webhook or a human approval, run steps in parallel, and compensate after a failure. Teams reach for one when "retry the whole job" stops being safe or cheap: payment flows, onboarding sequences, provisioning, LLM agent pipelines and similar.

| Engine | Model | License | Go support | Infrastructure |
|---|---|---|---|---|
| [Temporal](https://github.com/temporalio/temporal) | Deterministic replay of workflow code | MIT **[P]** | First-class ([sdk-go](https://github.com/temporalio/sdk-go), v1.52.0) **[P]** | Separate cluster (or Temporal Cloud) **[U]** for the details. Cloud pricing: pay-as-you-go from $0; Business from $500/month; $50 per million actions for the first 5M ([pricing](https://temporal.io/pricing)) **[P]** |
| [Cadence](https://github.com/cadence-workflow/cadence) | Temporal's predecessor (Uber) | Apache-2.0 **[P]** | Yes **[U]** | Separate cluster **[U]**; v1.4.5 (2026-10-30) **[P]** |
| [Hatchet](https://github.com/hatchet-dev/hatchet) | Durable tasks plus DAGs plus a queue | MIT **[P]** | Yes (Go, TS, Python, Ruby) **[P]** | An engine service backed by Postgres, with RabbitMQ optional ([self-hosting docs](https://docs.hatchet.run/self-hosting)) **[P]**. "load-tested up to 10k tasks/second", but uses more resources than Redis- or RabbitMQ-based systems ([README](https://github.com/hatchet-dev/hatchet)) **[P]** |
| [DBOS](https://github.com/dbos-inc/dbos-transact-golang) | A library that checkpoints steps into **your** Postgres | MIT **[P]** | Yes (v1.10.0) **[P]** | Just Postgres. A paid console and Conductor are optional **[P]** |
| [Restate](https://github.com/restatedev/restate) | A durable execution server | **BSL 1.1**: you may not offer it as "a Public Restate Platform Service"; each release converts to Apache-2.0 four years after it ships ([LICENSE](https://github.com/restatedev/restate/blob/main/LICENSE)) **[P]** | [sdk-go](https://github.com/restatedev/sdk-go) (MIT) **[P]** | Separate server |
| [Inngest](https://github.com/inngest/inngest) | Event-driven durable functions | **SSPL**, which becomes Apache-2.0 three years after each release ([LICENSE](https://github.com/inngest/inngest/blob/main/LICENSE.md)) **[P]** | [inngestgo](https://github.com/inngest/inngestgo) (Apache-2.0, v0.16.5) **[P]** | Separate server or Inngest Cloud |

Newer Postgres-native durable-execution projects worth knowing about: Microsoft's **pg_durable**, an in-database durable execution engine ([HN, 2026-06-05](https://news.ycombinator.com/item?id=48414367)) **[S]**, and Armin Ronacher's **Absurd** ([HN, 2025-11-03](https://news.ycombinator.com/item?id=45797228)) **[S]**. I saw only titles and discussion for both.

What the community says: "A beefy postgres instance... couple of worker nodes running dbos / river directly as a library... can go surprisingly far", "I'd def pick this simpler choice for 95% workloads" ([HN, havercosine, 2026-06-23](https://news.ycombinator.com/item?id=48628338)) **[P]**. On the DBOS Go launch, one commenter welcomed something that "can be used as a library" rather than as an external service ([HN, lordofgibbons, 2025-10-03](https://news.ycombinator.com/item?id=45412938)) **[P]**.

---

## 8. Patterns, and whether to use the database as a queue

### 8.1 Transactional outbox versus transactional enqueue
- **Outbox:** in the business transaction, write an `outbox` row. A relay process (for example Watermill's Forwarder, a CDC or logical-replication reader, or a poller) then publishes it to the broker. You get atomicity *and* an external broker, at the cost of one more moving part and some latency ([Watermill Forwarder](https://watermill.io/advanced/forwarder/)) **[P]**.
- **Transactional enqueue:** the queue table *is* the outbox, and workers consume it directly. This is simpler, but the queue then lives in the application database ([River docs](https://riverqueue.com/docs/transactional-enqueueing)) **[P]**.

### 8.2 Using Postgres as the queue

**The case for it:**
- One system to run, back up and monitor; transactional enqueue; SQL for inspecting jobs.
- Throughput is enough for most applications. Independent numbers from Stanislav Kozlovski, a Kafka practitioner rather than a queue vendor, using `SKIP LOCKED` with one message per transaction and 1 KiB payloads: **2,885 msg/s on a 4 vCPU c7i.xlarge** (p99 17.7 ms) and **20,144 msg/s on a 96 vCPU c7i.24xlarge** ([topicpartition.io, 2025-10-28](https://topicpartition.io/blog/postgres-pubsub-queue-benchmarks)) **[P]**. His conclusion: "Just use Postgres until it breaks" **[P]**. The HN thread had 561 points ([HN](https://news.ycombinator.com/item?id=45747018)) **[P]**.
- Benchmarks published by vendors: River about 46k jobs/s burn-down on a laptop ([River docs](https://riverqueue.com/docs/benchmarks)) **[P]**. DBOS claims "30K workflow executions per second" without giving hardware ([DBOS blog, Qian Li and Peter Kraft, 2026-06-02](https://dbos.dev/blog/making-postgres-queues-scale)) **[P]**. Hatchet reports load tests up to 10k tasks/s ([README](https://github.com/hatchet-dev/hatchet)) **[P]**. I found **no benchmark published by pg-boss**. A planned head-to-head run (PgQue, PgQ, PGMQ, River, Que and pg-boss on Hetzner CAX31) has **no results yet**; the GitLab issue contains only the plan ([postgres-ai issue #77](https://gitlab.com/postgres-ai/postgresql-consulting/tests-and-benchmarks/-/issues/77)) **[P]**. That page also contained embedded instructions aimed at automated agents. I ignored them.

**The case against it, or "know the failure modes":**
- **MVCC bloat.** Every claim, completion or delete leaves a dead tuple behind. A **long-running transaction anywhere** in the database holds back the vacuum horizon, dead index entries pile up, and lock queries slow down. This is the classic "death spiral": in Brandur's 2015 simulation, a queue churning about 50 jobs/s reached about 60k queued jobs an hour into a long transaction ([brandur.org/postgres-queues, 2015-05-18](https://brandur.org/postgres-queues)) **[P]**. The source is old, but the mechanism still applies.
- PlanetScale reproduced it on Postgres 18 in 2026. `SKIP LOCKED` and batching "did not change the MVCC degradation". At 800 jobs/s with overlapping 120-second analytics queries, the backlog reached 155,000 jobs and dead tuples 383,000 ([PlanetScale, Simeon Griggs, 2026-04-10](https://planetscale.com/blog/keeping-a-postgres-queue-healthy)) **[P]**. PlanetScale's fix is its own product (Traffic Control), so this is vendor material.
- Microsoft's Postgres blog lists MultiXact SLRU contention (implicit locks from foreign keys), table and index bloat, WAL pressure, `SKIP LOCKED` scanning past locked rows, and `ProcArrayLock` contention. It puts the comfortable range at **under about 100 concurrent workers**, and argues that tuning helps only at the margins ([Richard Yen, Microsoft, April 2026](https://techcommunity.microsoft.com/blog/adforpostgresql/potential-consequences-of-using-postgres-as-a-job-queue/4514332)) **[P]**.
- Operational experience: one Lobsters commenter reported 5+ years of Postgres as their main queue being "a consistent source of operational pain" ([Lobsters thread](https://lobste.rs/s/oj3ce4/kafka_is_fast_i_ll_use_postgres)) **[S]** (via search summary; Lobsters blocks automated reads).
- **Mitigations:** tune autovacuum per table; set `idle_in_transaction_session_timeout` and `statement_timeout`; partition and drop instead of deleting (pg-boss supports `partition: true` per queue, [queues docs](https://github.com/timgit/pg-boss/blob/master/docs/api/queues.md)) **[P]**; rotate tables with TRUNCATE (PgQue); keep analytics off the primary; keep the queue in its own database if it doesn't need to share transactions.
- **Connections:** every worker that holds a transaction holds a connection. pg-boss's own docs warn that "Every handler in flight holds a pool connection" for transactional workers ([workers docs](https://github.com/timgit/pg-boss/blob/master/docs/api/workers.md)) **[P]**. Workhorse needs at least 3 connections per worker pool because of its dedicated heartbeat connection ([features.md](https://github.com/stablemates/workhorse/blob/main/docs/features.md)) **[P]**.

**Rough conclusion:** for most applications (up to low thousands of jobs per second, tens of workers, a well-behaved database), Postgres is a sound choice and transactional enqueue is a real advantage. At high churn, with long analytical queries on the same primary, or with hundreds of workers, move to a broker, a separate queue database, or a design built around rotation.

---

## 9. What the community says (2025 and 2026, dated)

Reddit (r/golang) blocks automated access (HTTP 403), and Lobsters shows a bot challenge, so I couldn't read their threads directly. The quotes below come from Hacker News through its official Algolia API **[P]** unless marked otherwise. One Reddit thread, from r/node, was later supplied as pasted text and is summarised in section 9.1.

- **"River vs Pro gating" (HN, 2026-06-22, 44 points)** ([thread](https://news.ycombinator.com/item?id=48628338)): a skeptic said River avoids "distributed systems problems by making a system that is not distributed" (jeffbee). Brandur answered that most apps not built by superscalers are better off with transactional consistency. One user, asking r/golang for suggestions, was told about River but moved to RabbitMQ because of the Pro gating. Another praised asynq's stability despite slow development.
- **"Ask HN: What's your go-to message queue in 2025?" (2025-05-15)** ([thread](https://news.ycombinator.com/item?id=43993982)): answers split between RabbitMQ, SQS, NATS (embedded in Go), Redis Streams and "You can go an awfully long way with just SELECT … FOR UPDATE … SKIP LOCKED" (padjo).
- **"Kafka is Fast – I'll use Postgres" (2025-10-29, 561 points)** ([thread](https://news.ycombinator.com/item?id=45747018)): mostly agreement with "default to Postgres", with NATS JetStream suggested as the step up for Go developers.
- **"Keeping a Postgres Queue Healthy" (2026-04-11)** ([thread](https://news.ycombinator.com/item?id=47731838)): "I see people choose Kafka and SQS for things that Graphile Worker could do all day long" (sebmellen).
- **"Making Postgres queues scale" (DBOS, 2026-07-30)** ([thread](https://news.ycombinator.com/item?id=49113913)): an interview anecdote in which an AWS interviewer doubted Postgres at 1,000 concurrent jobs (hiyer).
- **"Job queues are deceptively tricky" (2026-07-14)** ([post](https://typesanitizer.com/blog/job-queues.html), [thread](https://news.ycombinator.com/item?id=48903733)): about scheduling semantics, mainly what to do when runs overlap (spawn in parallel, prefer the new run, wait, or prefer the old run), unbounded queues, and dedupe that is hard to retrofit. Useful background for anyone designing queue policies **[P]** (via fetch summary).
- **Lobsters** ([River thread, 2023](https://lobste.rs/s/gju6ox/river_fast_robust_job_queue_for_go); [Postgres as queue](https://lobste.rs/s/mvysit/postgres_as_queue)) **[S]**: the main reservation was Postgres operations on high-churn tables.
- **Go Forum (forum.golangbridge.org):** I found no relevant recent thread **[U]**.

### 9.1 Reddit, r/node: "Anyone used pg-boss?" (about a year old, added 2026-12-05)

This thread was supplied as pasted text, so it is first-hand reading of the comments but with no link and no vote counts. It is about pg-boss in Node, not Go. It is the only direct view of how people who run pg-boss talk about it.

What people who use it said:

- **Long-term satisfaction.** One commenter moved from BullMQ to pg-boss about five years earlier with no regrets, and is building a hosted commercial queue on top of it. Another wanted to drop BullMQ so that Redis could leave the stack.
- **The main complaint is polling latency.** The same long-term user named two downsides. First, workflows built from chained jobs feel slow, because each step can wait up to a polling interval (they cited 2 seconds) before a worker picks it up. Second, ESM packaging broke their Jest setup. The second is a Node problem and does not apply to Go.
- **Fit by volume.** One team is happy with it for durable business events and scheduled work at low volume, which they described as cron with retries, and uses RabbitMQ where the load is a sustained 150 or more messages a second.
- **No extension needed.** It runs on managed Postgres such as RDS, which extension-based queues like PGMQ cannot always do.
- **Missing features push people away.** One team moved from Graphile Worker to BullMQ for features the Postgres queue lacked.
- **A worry about jobs killed mid-run** when the platform stops a container during a cron job.
- **Bus-factor risk.** One commenter argued for writing your own queue, because pg-boss is one person's project and could be abandoned. The same commenter drew the line between a job queue (background work inside one service) and a message queue (messages between services), said Postgres queues scale further than people expect, and named enqueueing in the same transaction as the business write as the benefit Redis cannot give.

Two claims in the thread need correcting or qualifying:

- **"pg-boss only polls."** This was true when written. pg-boss now has an opt-in `useListenNotify` setting (off by default, `attorney.ts:518` in 12.41.0) **[P]**. With the default settings the claim still describes what most deployments run.
- **LISTEN/NOTIFY as the fix.** Graphile Worker's maintainer answered in the thread that notifications are not reliable on their own; Graphile uses them only to cut latency, with a small payload that says a job exists, and keeps polling as the backstop. That matches what pg-boss issues #850 and #1028 show about dropped listeners.

One thing I checked in the source because of this thread **[P]**: in pg-boss 12.41.0 a `send` does not wake a worker in the same process. The only local wake-ups in `manager.ts` are for drain, queue resume and group give-back (lines 1743, 1875, 1918, 1928). So a process that both sends and works a queue still waits for its next poll unless LISTEN/NOTIFY is turned on. The flow resolver that starts the next step of a workflow runs every 5 seconds by default (`attorney.ts:968`).

What this means for a Go port:

1. Latency is the place to be better than pg-boss without changing the schema: wake local workers on a local send, keep LISTEN/NOTIFY as a hint only, and arm a timer for the next deferred job.
2. The honest positioning is durable work at low to moderate volume with transactional enqueue. Sustained high throughput is a different tool's job. Neither pg-boss nor this thread gives a measured ceiling, so a port should publish its own benchmark instead of repeating numbers.
3. Needing no extension is a real advantage and a port that keeps pg-boss's schema inherits it.
4. The bus-factor argument applies with more force to a new one-person Go port than to pg-boss. It is a point for River in section 12.1, and a reason to keep the port's schema identical to pg-boss's so that users always have a maintained implementation to fall back on.
5. The killed-mid-run worry is answered by design (graceful stop, heartbeat, expiry, retry), but only if handlers are safe to run twice. That needs to be said plainly in the documentation.
- **Blogs:** Encore's guide (2026-11-09) recommends goroutines for best-effort work, River for Postgres apps at moderate volume, asynq for Redis shops and SQS for AWS platform teams ([Encore](https://encore.dev/articles/golang-background-jobs)) **[S]** (vendor).

---

## 10. Cross-language shared queues

**Is there demand?** Yes, and it is real, but in 2026 vendors are already meeting it:
- asynq's second most-reacted open issue is "Client in other languages", open since 2020 ([#105](https://github.com/hibiken/asynq/issues/105)) **[P]**.
- In 2026 River built full worker runtimes for JS, Java, Rust and Ruby. Investment like that suggests real demand **[P]**.
- Workhorse launched in 2026 as polyglot from day one, with seven SDKs **[P]**.
- DBOS added portable cross-language enqueueing: "A client in one language can connect to the system database of an application written in another language", with portable JSON serialization ([docs](https://docs.dbos.dev/explanations/portable-workflows)) **[P]**.
- Faktory and Temporal are polyglot by design ([Faktory](https://contribsys.com/faktory/), [Temporal](https://temporal.io/pricing)) **[P]**.
- pg-boss supports non-Node runtimes through its tables and a few SQL functions. Its docs say "most functionality is supported when working directly against the internal tables" ([job-table docs](https://github.com/timgit/pg-boss/blob/master/docs/sql/job-table.md)), and they document `pgboss.create_queue` and `pgboss.delete_queue` SQL functions ([queue-functions](https://github.com/timgit/pg-boss/blob/master/docs/sql/queue-functions.md)) **[P]**.

**Evidence of demand for pg-boss specifically in other languages:** thin. A search of pg-boss issues for "golang" or "python client" finds nothing; "rust" finds one issue ([#503](https://github.com/timgit/pg-boss/issues/503), 2024) **[P]**. That issue announced **pgboss-rs**, a Rust port that is "compatible with" pg-boss. Its status today: 12 stars, version 0.1.0-rc5 (2025-12-17), only dependabot commits since, and **pinned to pg-boss schema version 26** (`CURRENT_PGBOSS_APP_VERSION: u8 = 26` in [src/lib.rs](https://github.com/rustworthy/pgboss-rs/blob/main/src/lib.rs)) while pg-boss is at 48 ([crates.io](https://crates.io/crates/pgboss)) **[P]**. In that same issue, the pg-boss maintainer warned that v11 "will have a significant number of schema changes" **[P]**.

**What mixed-stack teams use today** **[S]**, inferred from the above: Temporal or Hatchet when they already want a platform; a broker (SQS, RabbitMQ, NATS) with each language's own client; and now River (Go plus Node 24+) or DBOS (Go plus TS) for Postgres-native setups.

### 10.1 How fast pg-boss's schema moves **[P]**
- Schema version by date: **27 on 2026-01-01**, **30 on 2026-06-01**, **48 today**. That is 21 schema versions in 11 months, 18 of them since June (read from `package.json` at commits on those dates).
- **93 GitHub releases in 2026**; 82 commits touched `src/migrationStore.ts` since 2025-12-01.
- Some behaviour changes inside minor versions: "Releases before 12.40 send a schedule's jobs through an internal queue... Later releases insert them directly" ([scheduling docs](https://github.com/timgit/pg-boss/blob/master/docs/api/scheduling.md)) **[P]**.
- Much of the logic lives in client code, not in SQL: `src/plans.ts` (SQL generation) is 6,402 lines, `src/manager.ts` 3,760, `src/migrationStore.ts` 2,497 and `src/timekeeper.ts` 1,802 **[P]**. Global group concurrency is enforced partly by the client ("Each fetch counts its groups again after claiming and gives the extra jobs back") ([workers docs](https://github.com/timgit/pg-boss/blob/master/docs/api/workers.md)) **[P]**. A Go port has to reimplement these semantics, not just read a table.
- With `migrate: true`, the default, a Node pg-boss instance migrates the schema forward on start. Older code is warned (`schema_newer`) but keeps running against a newer schema ([constructor docs](https://github.com/timgit/pg-boss/blob/master/docs/api/constructor.md)) **[P]**. So when a Node team upgrades pg-boss, the database moves under any Go port sharing it.

---

## 11. Decision guide

| Situation | What most Go teams would reasonably choose | Why |
|---|---|---|
| **Single binary with occasional async work** | Goroutines with graceful shutdown, plus gocron for schedules. If losing work matters, River on SQLite or Postgres, or goqite | Nothing extra to run. Move to durable storage when a lost job costs money or trust |
| **Web app already on Postgres** | **River (open source)** | Transactional enqueue, mature, a UI, most importers among Postgres options, active maintainers. Add DBOS if you need free global concurrency limits, rate limits or workflows |
| **High-throughput pipeline** (tens of thousands per second sustained, fan-out, replay) | **Kafka or Redpanda, NATS JetStream, or SQS/PubSub**, often through Watermill, with an outbox for atomicity | Avoids MVCC churn on the application database and scales independently |
| **Long multi-step business processes** | **Temporal** if a platform team can run it or pay for Cloud; **DBOS** if you want a library on your own Postgres; **Hatchet** if you want a self-hosted service with a UI on Postgres; River Pro workflows if you already use River | Retrying a whole job stops being safe; you need saved steps, durable sleeps and signals |
| **Mixed Node and Go stack, starting fresh** | **River** (Go workers plus Node 24+ workers), **DBOS** (portable workflows), or **Workhorse** (if you accept its youth). Or a broker with native clients | All three share one Postgres protocol and are free |
| **Mixed Node and Go stack, Node already on pg-boss** | Today: keep pg-boss in Node and either (a) have Go insert jobs into pg-boss tables with SQL and let Node work them, (b) put a bridge queue between them, or (c) migrate to River or Workhorse | This is the one situation with no ready-made Go answer (see section 12) |
| **Team already running Redis** | **asynq** | Mature features and a UI; accept the pre-1.0 label and the slow release pace |
| **AWS-only shop with a platform team** | **SQS** with a DLQ, and a thin worker loop | Managed, with no database load |

---

## 12. The case against and the case for a Go port of pg-boss

### 12.1 The strongest honest case that it is **not** needed

1. **Most of the gaps are already filled for free in Go on Postgres:**
   - Global or keyed concurrency limits, rate limits and dedupe: **DBOS** (MIT) ([queue tutorial](https://docs.dbos.dev/golang/tutorials/queue-tutorial)) and **Workhorse** (Apache-2.0) ([features](https://github.com/stablemates/workhorse/blob/main/docs/features.md)) **[P]**.
   - Durable cron stored in the database: **DBOS** `CreateSchedule` ([README](https://github.com/dbos-inc/dbos-transact-golang)) and Workhorse's synchronized schedules **[P]**.
   - Dead letters with redrive: **Workhorse** **[P]**; DBOS's ERROR state partly covers it **[S]**.
   - Job dependencies and flows: **Workhorse** task dependencies and groups, **DBOS** workflows, **Hatchet** DAGs **[P]**.
   - Pub/sub fan-out on Postgres: **Watermill** SQL pub/sub ([docs](https://watermill.io/advanced/forwarder/)) **[P]**.
   - Uniqueness, singleton and debounce-like behaviour: **River open source** unique jobs by args, period, queue and state ([README](https://github.com/riverqueue/river)) **[P]**.
2. **The cross-language argument has mostly gone.** River works the same jobs from Go and Node (and Java, Rust and Ruby); Workhorse covers seven languages; DBOS covers four. All of them are maintained by their own authors, who keep the protocol consistent **[P]**.
3. **"Pg-boss compatible" means chasing a fast-moving target maintained by one person.** There were 21 schema versions in 2026 alone, behaviour changes inside minor versions, more than 14k lines of SQL-generating and migration code, and part of the semantics is enforced by the client (section 10.1) **[P]**. Any Node team that upgrades pg-boss migrates the shared database under you. I found no commitment from pg-boss to a stable protocol for other runtimes. Its README describes it as "a job queue built in Node.js", "maintained by one person", and promises only "SQL support for non-Node.js runtimes for most operations" ([README](https://github.com/timgit/pg-boss)) **[P]**.
4. **The precedents are not encouraging.** que-go, an interoperable Go port of Ruby Que, is archived, and its author went on to co-build River, which is now natively polyglot. gue had to *break* Que compatibility to make progress ([README](https://github.com/vgarvardt/gue)). pgboss-rs stalled at schema 26 **[P]**.
5. **Adoption is concentrated.** Among Postgres queues, River has 216 public importing modules; the next best (que-go, archived) has 21, gue about 8, neoq 3 **[P]**. Go developers who want Postgres jobs have already converged on River, and a new library has to win them over.
6. **The user-facing question is usually not "which queue".** For many applications a goroutine plus a cron leader lock is enough, and a well-tuned River setup covers the rest (sections 3 and 11).

### 12.2 The strongest honest case that it **is** needed

1. **A large installed base with no Go path.** pg-boss shows about 5.7M npm downloads a week ([npm](https://api.npmjs.org/downloads/point/last-week/pg-boss)) **[P]**, against about 21k for River's JS package. Even if only a tiny fraction of pg-boss teams add Go services, that is a real number of teams who want **Go workers on their existing queue without a migration**. River, Workhorse and DBOS all require moving to *their* schema. A sponsor list that includes Supabase hints at platform-level use ([README](https://github.com/timgit/pg-boss)) **[P]**.
2. **pg-boss's feature set is the most complete fully free set in any Postgres queue,** and it has years of production use behind it: queue policies (`short`, `singleton`, `stately`, `exclusive`, `key_strict_fifo`), local and global group concurrency, DLQ with redrive, cron and RRULE stored in the database, pub/sub, flows, heartbeats, partitioning, OpenTelemetry and a dashboard ([README](https://github.com/timgit/pg-boss), [queues](https://github.com/timgit/pg-boss/blob/master/docs/api/queues.md), [workers](https://github.com/timgit/pg-boss/blob/master/docs/api/workers.md)) **[P]**. River's equivalents of DLQ, global concurrency, sequences (≈ `key_strict_fifo`), durable cron and workflows are **paid** ([riverqueue.com/pro](https://riverqueue.com/pro)) **[P]**.
3. **The free alternatives each have a catch:**
   - DBOS uses a workflow programming model and charges for its console ([pricing](https://www.dbos.dev/pricing)) **[P]**.
   - Hatchet is a separate service, not a library, so it cannot do transactional enqueue in your database **[P]**.
   - Workhorse is four months old, has one main author and almost no adoption **[P]**.
   - River JS needs Node 24+ and is at 0.3 **[P]**. pg-boss supports Node 22.12+ ([README](https://github.com/timgit/pg-boss)) **[P]**.
4. **Licensing:** pg-boss is MIT and says "always will be" ([README](https://github.com/timgit/pg-boss)) **[P]**. River is MPL-2.0 open core, and some users steer clear of open-core tools on principle ([HN](https://news.ycombinator.com/item?id=48628338)) **[P]**.

### 12.3 Gap-by-gap: what a Go pg-boss port would actually fill

| Gap | Missing, or exists with complaints? | Evidence | Free Go-on-Postgres alternatives | Plausible audience |
|---|---|---|---|---|
| **Go workers on an existing pg-boss database** | **Missing.** No maintained Go client; the Rust port stalled at schema 26 | [pg-boss issues search](https://github.com/timgit/pg-boss/issues?q=golang) (0 hits), [pgboss-rs](https://github.com/rustworthy/pgboss-rs) **[P]** | None (River, Workhorse and DBOS need their own schema) | **Narrow but real:** pg-boss users adding Go. No direct demand signal was found in pg-boss issues |
| Global or keyed concurrency limits | Missing from River open source (paid); **exists free** in DBOS, Workhorse and Hatchet | [River Pro](https://riverqueue.com/pro); [DBOS](https://docs.dbos.dev/golang/tutorials/queue-tutorial); [Workhorse](https://github.com/stablemates/workhorse/blob/main/docs/features.md) **[P]** | DBOS, Workhorse | Medium. Most often asked for in multi-tenant SaaS |
| Dead letter queue with redrive | Missing from River open source (paid); exists free in Workhorse; partial in DBOS | as above **[P]**, DBOS **[S]** | Workhorse; or a DIY "discarded jobs" query in River | Medium; often a "nice to have" |
| Cron stored in the database (durable) | River open source has in-code periodic jobs; durable periodic jobs are Pro | [River Pro](https://riverqueue.com/pro) **[P]** | DBOS `CreateSchedule`; Workhorse | Small: in-code cron with leader election covers most needs |
| Strict FIFO per key (`key_strict_fifo`) | River: Pro "sequences" | [River Pro](https://riverqueue.com/pro) **[P]** | Workhorse concurrency key = 1 (**[U]** whether ordering is strict); DBOS partition concurrency = 1 (**[U]**) | Small to medium (per-account ordering) |
| Pub/sub fan-out | Not in River; exists in Watermill | [Watermill](https://watermill.io/advanced/forwarder/) **[P]** | Watermill SQL | Small; most teams use a broker for fan-out |
| Job dependency flows | River: Pro workflows | [River Pro](https://riverqueue.com/pro) **[P]** | Workhorse dependencies; DBOS workflows; Hatchet DAGs | Medium, though people needing this often want a real workflow engine |
| Debounce, throttle, singleton | **Exists** in River open source (unique by period and state) | [River README](https://github.com/riverqueue/river) **[P]** | River | Already served |
| Fully MIT, no paid tier | River is open core | [River Pro](https://riverqueue.com/pro) **[P]** | Workhorse (Apache-2.0), DBOS library (MIT), gue, neoq | **Exists, with complaints:** some users avoid River on principle |

---

## 13. Verdict

**For Go developers in general: no, a new Postgres job queue is not needed.** River is the default and covers what most apps need for free. The paid River features are available free elsewhere (DBOS, Workhorse, Hatchet, Watermill), and the cross-language story that would have justified a pg-boss port a year ago has been taken up by River, Workhorse and DBOS during 2026. A new general-purpose Go queue would be a fifth or sixth option in a crowded field, and its main differentiator (pg-boss's feature set) is something Workhorse is already giving away under Apache-2.0.

**For one specific niche: possibly yes, but only as a narrowly scoped *interop client*, not as a general Go queue.** The niche is teams that already run pg-boss in Node and want Go services to enqueue and work jobs in the same database without migrating. No maintained tool serves it. It is costly to serve, because pg-boss's schema and semantics move fast and the only previous attempt in another language stalled.

If the project continues, the evidence suggests:
1. Pin to one pg-boss major version and schema range. Refuse to start when the schema version is unknown. Track upstream through a CI matrix that runs Node pg-boss and the Go client against the same database, with cross-language conformance tests in both directions.
2. Talk to the pg-boss maintainer first. The best outcome would be upstream SQL functions for claim, complete and fail (pg-boss already has a few SQL functions), so that a Go client becomes thin and the semantics stay upstream.
3. Market it as "Go for pg-boss shops", not as "a Go job queue".

**What would flip the verdict:**
- *Towards "build it":*
  - The pg-boss maintainer endorses a Go client or commits to a stable SQL protocol.
  - Concrete demand shows up: pg-boss issues or discussions asking for Go, or several teams committing to use it.
  - Workhorse stalls (it has a single maintainer).
  - River moves more features into Pro or changes license.
  - River JS turns out unusable for Node teams on Node 22.
- *Towards "stop":*
  - pg-boss keeps migrating its schema at the 2026 rate with no protocol commitment.
  - River JS reaches 1.0 and pg-boss users start migrating to it.
  - Workhorse gains adoption and a second maintainer.
- *Independent of the market:* building it is a good way to learn queue internals. That is a valid reason on its own, as long as it is not presented to users as filling a market gap.

### 13.1 What was decided after this verdict (2026-12-05)

The owner chose the path this verdict argues against as a market bet: abay is a standalone Go queue for Go users, with its own schema named `abay`, and does not interoperate with Node pg-boss. The interop niche above is therefore not what abay serves, and points 1 to 3 of "If the project continues" no longer apply.

What that leaves as abay's case, stated plainly:
- It competes with River (the default), Workhorse and DBOS, not with nothing. The comparison in sections 2, 5 and 12 stands.
- Its differences are concrete, and each must be shown, not claimed: queue policies and dead-letter queues without a paid tier, a SQL function that creates jobs correctly from triggers or any language (`abay.send`), schedules below one second, and wake-ups that remove most of the polling latency. Two of these come from the owner's production experience with pg-boss on a delivery platform.
- The bus-factor risk in section 9.1 is fully abay's own now, because there is no maintained pg-boss implementation to fall back on for an abay schema.
- Dropping compatibility removes the largest cost named in section 12.1: tracking pg-boss's schema, which changed 21 times in 2026.

---

## 14. What I could not verify

- **Reddit (r/golang)** returned HTTP 403 to automated requests, and **Lobsters** showed a bot challenge. Community views from those sites are second-hand (search summaries) or missing, apart from the one r/node thread in section 9.1. No r/golang thread was read. I found nothing relevant on the Go Forum.
- **River Pro's annual price:** the page says "$125 USD per month" and "Save $300" with a Monthly/Yearly toggle. About $1,200 a year is my inference.
- **Faktory feature tiers:** inferred from "Ent-" link names because the comparison checkmarks didn't render. Whether the open-source "dead" set counts as a DLQ is **[U]**.
- **DBOS dead-letter behaviour in Go** (ERROR after max recovery attempts): taken from DBOS's TS and Python docs as relayed by search, not from a Go page.
- **asynq "archived" tasks as a DLQ**, **machinery workflow primitives**, **Temporal's backing stores**, **RabbitMQ and Kafka feature details**, and **JetStream redelivery and dedupe settings**: from general knowledge, not opened today.
- **Whether Workhorse or DBOS guarantee strict per-key FIFO** comparable to pg-boss `key_strict_fifo` or River sequences.
- **No pg-boss throughput benchmark** was found. The planned postgres-ai head-to-head benchmark has no results yet.
- **The PgQue README** was read through a fetch summary. Its claims of zero dead tuples and a 35% throughput drop for SKIP LOCKED queues are the PgQue author's own measurements.
- **pkg.go.dev importer counts** cover public modules only. npm download counts include CI and transitive installs. Neither is a count of users.
- **The Hacker News quotes** come from the official Algolia API. I did not open them on news.ycombinator.com itself.
