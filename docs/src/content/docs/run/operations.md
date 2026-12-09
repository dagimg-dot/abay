---
title: "Operations"
---

**Supervision.** The supervisor counts each queue's jobs (see Queue statistics below), fails active jobs that ran past their `ExpireIn` or missed their heartbeat, so they are retried, and deletes jobs past their retention (`Retention`: how long a job may wait to start; `DeleteAfter`: how long a finished job is kept). It runs every `SuperviseInterval` in every started client unless `Supervise` is false, checks each queue at most every `MonitorInterval` for statistics and expiry and every `MaintenanceInterval` for retention, and deletes in batches, each in its own transaction. `abayClient.Supervise(ctx, queues...)` runs a pass on demand, and `abayClient.SuperviseWith` runs one with options for the index rebuild (see Index maintenance below).

**Several instances.** Every instance may run supervision and scheduling. They coordinate through claims in the database (a conditional update on a timestamp column), so no job is failed or deleted twice and each schedule occurrence is sent once. You can turn either off on some instances, for example short-lived ones, with `Supervise: abay.Ptr(false)` or `Schedule: abay.Ptr(false)`.

**Connections.** With `ListenNotify` on (the default), each started client holds one dedicated connection for LISTEN, opened outside the pool from the same connection settings, or from `ListenConnString` when it is set. It checks every 10 seconds that it is still listening, and reconnects with backoff when it is not. Turn it off with `ListenNotify: abay.Ptr(false)`; workers then rely on local sends, timers and polling.

**Schema and versions.** `Config.Schema` names the schema (default `abay`). At `Start`:

| The schema holds | `Start` does |
|---|---|
| Nothing | Installs the current version (`abay.SchemaVersion`), or fails with `ErrSchemaNotInstalled` when `Migrate` is false. |
| The current version | Runs on it. It warns (`WarningJobIndexes`) about job indexes that are missing or not valid yet. |
| An older abay version | Upgrades it step by step under an advisory lock, or fails with `ErrSchemaTooOld` when `Migrate` is false. |
| A newer version, or a pg-boss schema | Fails with `ErrSchemaTooNew`, whatever `Migrate` says. |

Several instances starting at once are safe: the install and upgrades run under one advisory lock.

**Dead rows.** Every claim, completion and delete leaves dead rows that autovacuum must clean up, as in any PostgreSQL queue. In an early version of the benchmark below, one fetch and complete at a time on the shared table fell from about 2,000 to 370 jobs a second when earlier runs had filled the same table and deleted their queues, leaving dead rows behind. Keep autovacuum able to keep up (no long-running transactions on the same database) and consider `Partition` for a high-volume queue. The supervisor watches for this: on each pass it compares every job table's dead rows with its autovacuum budget, and warns with `WarningXminHorizon` when a vacuum ran but reclaimed nothing because something holds the transaction horizon back (it names the holder), or with `WarningAutovacuumDisabled` when a table with `autovacuum_enabled = false` keeps growing dead rows. `MonitorVacuum: abay.Ptr(false)` turns the check off.

**Index maintenance.** Autovacuum frees the dead rows of a job table but never shrinks a btree, so a job index keeps the size of the largest backlog its queue ever held, and every later vacuum reads all of its pages. The supervisor rebuilds such indexes. As the last step of a pass, at most once per `ReindexInterval` (default a day) across every instance, it reads the catalog statistics of the job indexes and finds the bloated ones: more than 128 pages, fewer than 5 live entries a page (a fresh job index holds 140 to 170), and more than 4 times the pages their live entries need. It rebuilds each with `REINDEX INDEX CONCURRENTLY`, which does not block sends, fetches or settles, after dropping any invalid `_ccnew` index an interrupted rebuild left. A healthy installation never rebuilds anything. On the test database the check took 0.4 ms on a schema with 22 job tables and 252 indexes. `ReindexOptions` changes the thresholds, and an index over `MaxIndexBytes` (default 2 GiB) is left to you.

Each bloated index the pass does not rebuild emits `WarningIndexBloat` once, with the reason: `Reindex` is false, the connected role does not own the index, the index is over `MaxIndexBytes`, or the rebuild failed. `GetReindexCommands` returns the statements to run by hand, for example as the owning role:

```go
commands, err := abayClient.GetReindexCommands(ctx, abay.ReindexOptions{})
if err != nil {
	return err
}
for _, sql := range commands {
	fmt.Println(sql) // REINDEX INDEX CONCURRENTLY abay."job_common_i11", ...
}
```

Each statement must run outside a transaction block. `abayClient.SuperviseWith(ctx, abay.SuperviseOptions{ReindexOptions: &abay.ReindexOptions{Force: true}})` rebuilds every job index now, bloated or not, whatever the interval.

**Queue statistics.** Each monitor pass, every `MonitorInterval` per queue, counts the queue's jobs and writes the counts to its row: `QueuedCount` (created and retry), split into `DeferredCount`, `BlockedCount` and `ReadyCount`, then `ActiveCount`, `FailedCount` and `TotalCount`. `GetQueue` and `GetQueues` return the counts the last count wrote. `GetQueueStats` returns them with the time they were taken, and counts the queue again first when they are older than an hour, or than the longer of `MonitorInterval` and `SuperviseInterval`:

```go
stats, err := abayClient.GetQueueStats(ctx, "emails", abay.QueueStatsOptions{})
if err != nil {
	return err
}
fmt.Println(stats[0].ReadyCount, "ready, counted at", stats[0].CapturedOn)
```

`Force: true` recounts counts older than a minute. Only one count runs at a time across all instances; a count that finds another running skips, and `GetQueueStats` then returns the cached counts. A count holds back vacuum while it scans, so when one takes longer than a tenth of `autovacuum_naptime`, counting pauses on every instance for between twice the naptime and an hour, and the supervisor emits `WarningMonitorBackoff`. Expiry and retention go on meanwhile. A queue with more queued jobs than its `WarningQueueSize` (default `Config.WarningQueueSize`, 10000) emits `WarningQueueBacklog`, and a paused queue that holds jobs emits `WarningQueuePaused`.

**Statistics history.** Set `PersistQueueStats: true` to keep a history. Each count then also measures throughput over the window since the queue's previous count: `CreatedDelta`, `CompletedDelta` and `FailedDelta` (jobs created, completed and failed for good), `DeltaSeconds` (how long the window is), `WaitBins` and `RunBins` (how long the finished jobs waited and ran, as histograms of 48 log-spaced slots) and `ReadyOldestSeconds` (how long the oldest ready job has waited). `GetQueue` returns the latest of these. Each count also stores a snapshot of the queue's row in the `queue_stats` table, one partition per UTC day, and the supervisor drops a day's partition once it is more than `QueueStatRetentionDays` (default 7) days old. With the option on, `GetQueueStats` returns that history, newest first:

```go
// The last 24 hours, about 300 points, each the peak of its bucket, with the p95 wait and run.
series, err := abayClient.GetQueueStats(ctx, "emails", abay.QueueStatsOptions{
	From:          time.Now().Add(-24 * time.Hour),
	MaxDataPoints: 300,
	Aggregate:     abay.AggregateMax,
	Percentiles:   []float64{95},
})
if err != nil {
	return err
}
for _, s := range series {
	if s.CompletedDelta != nil && s.DeltaSeconds != nil && *s.DeltaSeconds > 0 {
		fmt.Println(s.CapturedOn, float64(*s.CompletedDelta)/float64(*s.DeltaSeconds)*60, "jobs a minute")
	}
}
```

`From`, `To` and `Limit` (default 1000) bound the snapshots. `Bucket` (a whole number of seconds) or `MaxDataPoints` downsamples them into buckets aligned to the Unix epoch, with counts collapsed by `Aggregate` and deltas summed. A window ends 10 seconds behind its count, so a job committed a little late still lands in it, and a job committed later than that is added to its snapshot by a later count for up to an hour (or the queue's `DeleteAfter` or `Retention`, if shorter): recent snapshots can rise, never fall. Rates are delta over `DeltaSeconds`, since counts are not evenly spaced. The throughput fields are nil wherever no count measured them, including every result while the option is off on the calling client. `abay.Percentile` and `abay.AddBins` read a percentile over several snapshots or queues. Turn the option on for the instances that supervise and for the ones that read the history. The throughput part of a count costs more than the rest: on the test database, a count of two queues with 101,000 jobs took 38 ms with it and 11 ms without, when every job fell in the window.

**Instances.** Each started client records itself in the schema's instance registry: a row written at `Start`, refreshed every `InstanceHeartbeat` (default 30s), and marked stopped by `Stop`. The row says who the client is (`InstanceName`, host, pid, abay and Go versions), what it runs (`Supervise`, `Schedule` and the rest of its settings, and one entry per `Work` call with the jobs in hand and when it last fetched), its pool counts and its Go runtime figures (CPU, resident and heap memory, goroutines, scheduling latency). `GetInstances` lists every instance on the schema, oldest first:

```go
instances, err := abayClient.GetInstances(ctx, abay.GetInstancesOptions{})
if err != nil {
	return err
}
for _, in := range instances {
	if in.Live {
		fmt.Println(in.Name, in.Host, in.PID, len(in.Workers), "work calls, last heard", in.HeartbeatOn)
	}
}
```

A crashed process never marks its row stopped: `Live` turns false once it has missed three heartbeats, and `CrashRestarts` counts the lives in a row on the same name and host that ended that way. Call `Stop` on `SIGTERM` so a deploy reads as stopped rather than crashed. The supervise pass deletes rows whose heartbeat has not moved for 7 days and keeps the 1,000 newest dead rows; a registering client keeps the 20 newest dead rows of its name (of its host when it has no name). On a pool abay opens, its connections carry `application_name` `abay:` and the first 8 characters of `abayClient.InstanceID()`, so `pg_stat_activity` joins to the row, unless the connection string or `PGAPPNAME` names them. A `Pool` you pass keeps its own name. Set `RegisterInstance: abay.Ptr(false)` for short-lived processes. On the test database a heartbeat takes 0.1 to 0.3 ms and listing 1,000 instances 18 to 30 ms.

**Monitoring.** Use `GetQueueStats` or `GetQueue` for counts, `GetInstances` for the running clients, `FindJobs`, `GetJob`, or SQL on the job table to inspect jobs, `OnError` and `OnWarning` to see background trouble, and `GetWarnings` for past warnings when `PersistWarnings` is set (see [Errors and warnings](/reference/errors/)).

## PgBouncer

abay's full test suite ran behind PgBouncer 1.26.1 in each pool mode (see [`docs/DESIGN.md`](https://github.com/dagimg-dot/abay/blob/main/docs/DESIGN.md), "PgBouncer").

| Pool mode | Works | Settings |
|---|---|---|
| Session | Yes | None. |
| Transaction | Yes, with settings | `ListenConnString` that reaches the database directly, or `ListenNotify: abay.Ptr(false)`. `default_query_exec_mode=cache_describe` in the connection string when `max_prepared_statements` is 0 or PgBouncer is older than 1.21. |
| Statement | No | None works. abay runs multi-statement transactions, which statement mode refuses, so `Start` fails with `transaction blocks not allowed in statement pooling mode`. |

abay keeps no session state on its pool. Its timeouts are `SET LOCAL`, its advisory locks are transaction-scoped, and `Leader` holds a lease row rather than a session lock. `REINDEX INDEX CONCURRENTLY` runs as a single statement outside a transaction, which both session and transaction mode allow. In session mode each client connection holds a server connection, so `default_pool_size` must cover every client's `pool_max_conns` plus one LISTEN connection per client.

In transaction mode:

- **LISTEN.** Set `ListenConnString` to the same database reached directly, or through a session-mode pool. Without it, LISTEN through the pooler succeeds but no notification arrives. The listener's check can still pass, so workers on notify queues poll only every `NotifyPollingInterval`: measured pickups took 8 to 27 seconds instead of 2 to 8 ms with a direct LISTEN connection. `ListenNotify: abay.Ptr(false)` is the other choice, and workers then poll every `PollingInterval`.
- **Prepared statements.** pgx prepares and caches named statements by default. PgBouncer 1.21 and later keeps them working in transaction mode while `max_prepared_statements` is above 0 (200 by default in 1.26.1). With `max_prepared_statements = 0` they fail with `prepared statement ... already exists` (SQLSTATE 42P05). Then set `default_query_exec_mode=cache_describe` in the connection string, which uses unnamed statements.
- **Statements that fail to parse.** With named statements, a statement the server rejects while parsing (a missing table, a missing privilege) breaks it on that connection. Its next run there fails with `FATAL: prepared statement name is already in use` (SQLSTATE 08P01), and pgx closes the connection. `cache_describe` avoids this.
- **application_name.** PgBouncer sets each client's `application_name` on the server connection for each transaction, so the registry records the right name. An idle server connection keeps the name of its last client in `pg_stat_activity`, so joining `GetInstances` to `pg_stat_activity` by name is approximate.
- **Your own session settings.** A session-level setting, such as `SET ROLE` in an `AfterConnect` hook, stays on the server connection and reaches other clients. PgBouncer also refuses startup parameters it does not track, such as `default_transaction_isolation` in the URL; set those on the role with `ALTER ROLE ... SET` instead.
