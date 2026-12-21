---
title: "Operations"
---

Run abay on several instances, watch its queues and instances, and keep its tables healthy. Most of the upkeep is done for you by the supervisor, which every started client runs by default.

## What to watch

| To see | Use |
|---|---|
| How many jobs each queue holds | `GetQueueStats`, `GetQueue` |
| Throughput and wait times over time | `GetQueueStats` with `Config.PersistQueueStats` |
| Trouble in the background | `Config.OnError`, `Config.OnWarning`, and `GetWarnings` with `Config.PersistWarnings` |
| The running clients | `GetInstances` |
| The workers of this process, without the database | `WipData` |
| Single jobs | `FindJobs`, `GetJob`, or SQL on the job table |

See [Errors and warnings](/reference/errors/) for every error and warning type.

## Supervision

The supervisor runs in every started client unless `Config.Supervise` is false. It:

- fails active jobs that ran past their `ExpireIn` or missed their heartbeat, so they are retried;
- deletes jobs past their retention (`Retention`: how long a job may wait to start; `DeleteAfter`: how long a finished job is kept);
- counts each queue's jobs (see [Queue statistics](#queue-statistics)) and emits warnings;
- rebuilds bloated job indexes (see [Index maintenance](#index-maintenance)).

A pass runs every `SuperviseInterval` (60 seconds by default). It counts and checks each queue at most every `MonitorInterval` (60 seconds) and enforces retention every `MaintenanceInterval` (24 hours). `abayClient.Supervise(ctx, queues...)` runs a pass now.

## Several instances

Every instance may run supervision and scheduling. They coordinate through the database, so no job is failed or deleted twice and each schedule occurrence is sent once. You can turn either off on some instances, for example short-lived ones, with `Supervise: abay.Ptr(false)` or `Schedule: abay.Ptr(false)`. The flow resolver has its own switch, `ResolveFlows`.

## Process roles

Many services split API servers, which only send jobs, from worker processes, which run them. These are the three usual `Config`s; every one of them still calls `Start`, and any of them may install or upgrade the schema.

An API server sends jobs, often in its own `pgx.Tx`, on the pool it already has:

<!-- example: example_config_test.go api -->
```go
// An API server that sends jobs, often inside its own pgx.Tx, and runs no workers.
api := abay.Config{
	Pool:         pool,            // the server's own *pgxpool.Pool
	InstanceName: "api",           // its row in GetInstances
	Supervise:    abay.Ptr(false), // leave the upkeep to the workers
	Schedule:     abay.Ptr(false), // and the schedules
	ResolveFlows: abay.Ptr(false), // and the flow resolver
	ListenNotify: abay.Ptr(false), // no workers here, so no LISTEN connection
}
```

A worker process runs everything, and its `StopTimeout` fits the platform's shutdown grace period:

<!-- example: example_config_test.go worker -->
```go
// A worker process: everything on, with errors and warnings logged.
worker := abay.Config{
	ConnString:   databaseURL,
	InstanceName: "billing-worker",
	// Kubernetes kills a pod 30 s after SIGTERM by default. Stop lets handlers run 20 s, then
	// fails their jobs and waits at most abay.StopHandlerWait (3 s) more.
	StopTimeout: 20 * time.Second,
	OnError:     func(err error) { slog.Error("abay", "err", err) },
	OnWarning: func(w abay.Warning) {
		slog.Warn("abay", "type", w.Type, "msg", w.Message, "data", w.Data)
	},
}
```

A command-line tool or cron job leaves no instance row behind:

<!-- example: example_config_test.go cli -->
```go
// A command-line tool or cron job that sends a few jobs and exits.
cli := abay.Config{
	ConnString:       databaseURL,
	Supervise:        abay.Ptr(false),
	Schedule:         abay.Ptr(false),
	ResolveFlows:     abay.Ptr(false),
	ListenNotify:     abay.Ptr(false),
	RegisterInstance: abay.Ptr(false), // its short-lived rows would read as crashed instances
}
```

`databaseURL` stands for your connection string, for example `os.Getenv("DATABASE_URL")`. Run at least one process with `Supervise`, `Schedule` and `ResolveFlows` on, and create the queues that take sends from other processes with `Notify: true`, so their workers hear about new jobs at once. On a shutdown signal, call `Stop` with a fresh context that outlasts `StopTimeout` plus `abay.StopHandlerWait`, as the [quick start](/start/quick-start/) does.

## Connections

With `ListenNotify` on (the default), each started client holds one connection for LISTEN on top of its pool. Count it when you size the database's connection limit. It reconnects on its own when the connection drops. With `ListenNotify: abay.Ptr(false)`, workers rely on local sends, timers and polling (see [Latency](/run/latency/)).

## Schema and versions

`Config.Schema` names the schema (default `abay`). At `Start`:

| The schema holds | `Start` does |
|---|---|
| Nothing | Installs the current version (`abay.SchemaVersion`), or fails with `ErrSchemaNotInstalled` when `Migrate` is false. |
| The current version | Runs on it. It warns (`WarningJobIndexes`) about job indexes that are missing or not valid yet. |
| An older abay version | Upgrades it step by step under an advisory lock, or fails with `ErrSchemaTooOld` when `Migrate` is false. |
| A newer version, or a pg-boss schema | Fails with `ErrSchemaTooNew`, whatever `Migrate` says. |

Several instances starting at once are safe: the install and upgrades run under one advisory lock.

## Queue statistics

The supervisor counts each queue's jobs into the queue's row, and `GetQueueStats` reads those counts:

<!-- example: example_ops_test.go stats -->
```go
// Run a supervise pass now. The background pass counts each queue about once a minute.
if err := abayClient.Supervise(ctx, "emails"); err != nil {
	log.Fatal(err)
}

stats, err := abayClient.GetQueueStats(ctx, "emails", abay.QueueStatsOptions{})
if err != nil {
	log.Fatal(err)
}
s := stats[0]
fmt.Printf("%d queued: %d ready, %d deferred; %d active\n", s.QueuedCount, s.ReadyCount, s.DeferredCount, s.ActiveCount)
```

Output:

<!-- output: example_ops_test.go ExampleClient_GetQueueStats -->
```text
3 queued: 2 ready, 1 deferred; 0 active
```

- **The counts.** `QueuedCount` is the jobs waiting to run (created and retry): `ReadyCount` can run now, `DeferredCount` waits for its start time, and the rest are flow jobs waiting for their parents (`BlockedCount` on `GetQueue`). Then `ActiveCount`, `FailedCount` and `TotalCount`.
- **How fresh.** `CapturedOn` says when the counts were taken. Without `PersistQueueStats`, `GetQueueStats` usually counts the queue again first when they are older than an hour, or than the longer of `MonitorInterval` and `SuperviseInterval`. `Force: true` recounts counts older than a minute.
- **Backlog warning.** A queue with more queued jobs than its `WarningQueueSize` (default `Config.WarningQueueSize`, 10000) emits `WarningQueueBacklog`, and a paused queue that holds jobs emits `WarningQueuePaused`.

## Statistics history

Set `PersistQueueStats: true`, on the instances that supervise and on those that read the history, to keep a history: each count also stores a snapshot and measures throughput since the previous count. `GetQueueStats` then returns the snapshots, newest first:

<!-- example: example_ops_test.go history -->
```go
// The last 24 hours as at most 300 points, each the peak of its bucket.
series, err := abayClient.GetQueueStats(ctx, "emails", abay.QueueStatsOptions{
	From:          time.Now().Add(-24 * time.Hour),
	MaxDataPoints: 300,
	Aggregate:     abay.AggregateMax,
	Percentiles:   []float64{95}, // the p95 wait and run time, in each point's Percentiles
})
if err != nil {
	log.Fatal(err)
}
for _, s := range series {
	fmt.Println(s.QueuedCount, "queued")
	// The throughput fields are nil until a count has measured them.
	if s.CompletedDelta != nil && s.DeltaSeconds != nil && *s.DeltaSeconds > 0 {
		fmt.Println(float64(*s.CompletedDelta)/float64(*s.DeltaSeconds)*60, "jobs a minute")
	}
}
```

Output:

<!-- output: example_ops_test.go ExampleClient_GetQueueStats_history -->
```text
2 queued
```

- **Rates.** `CreatedDelta`, `CompletedDelta` and `FailedDelta` count jobs over `DeltaSeconds`; divide by it, since counts are not evenly spaced. `abay.Percentile` reads a percentile from `WaitBins` or `RunBins`, and `abay.AddBins` adds several first.
- **Recent points can rise.** A job committed a little late is added to its snapshot by a later count, so recent snapshots can rise, never fall.
- **Retention.** Snapshots are kept for `QueueStatRetentionDays` (default 7) days.

## Warnings

`OnWarning` receives each warning as it happens. With `PersistWarnings`, warnings are also stored, for `GetWarnings` to read later:

<!-- example: example_ops_test.go warnings -->
```go
abayClient, err := abay.New(abay.Config{
	ConnString:      url,
	PersistWarnings: true, // also store warnings, for GetWarnings
	OnWarning: func(w abay.Warning) {
		log.Printf("abay warning %s: %s", w.Type, w.Message)
	},
})
```

Later, after a supervise pass found the `emails` queue over its `WarningQueueSize`, `GetWarnings` returns that warning:

<!-- example: example_ops_test.go get-warnings -->
```go
warnings, err := abayClient.GetWarnings(ctx, abay.GetWarningsOptions{Type: abay.WarningQueueBacklog})
if err != nil {
	log.Fatal(err)
}
for _, w := range warnings {
	fmt.Println(w.Type, w.Data["name"], w.Data["queuedCount"])
}
```

Output:

<!-- output: example_ops_test.go ExampleClient_GetWarnings -->
```text
queue_backlog emails 2
```

Stored warnings are kept for `WarningRetentionDays` (default 365). The ones an operator acts on most are `WarningQueueBacklog`, `WarningXminHorizon`, `WarningIndexBloat` and `WarningSlowQuery`.

## Dead rows and vacuum

Every claim, completion and delete leaves dead rows that autovacuum must clean up, as in any PostgreSQL queue, and a table full of them makes fetches slower. Keep autovacuum able to keep up (no long-running transactions on the same database) and consider `Partition` for a high-volume queue.

The supervisor watches for this. It warns with `WarningXminHorizon` when a vacuum ran but reclaimed nothing because something holds the transaction horizon back (it names the holder), and with `WarningAutovacuumDisabled` when a table with `autovacuum_enabled = false` keeps growing dead rows. `MonitorVacuum: abay.Ptr(false)` turns the check off.

## Index maintenance

A job index never shrinks on its own after a large backlog. The supervisor finds bloated job indexes at most once a `ReindexInterval` (default a day) and rebuilds them with `REINDEX INDEX CONCURRENTLY`, which does not block sends, fetches or settles. A healthy installation never rebuilds anything.

When the pass cannot rebuild an index (`Reindex` is false, the connected role does not own it, it is over `MaxIndexBytes`, default 2 GiB, or the rebuild failed), it emits `WarningIndexBloat`. `GetReindexCommands` then returns the statements to run by hand:

<!-- example: example_ops_test.go reindex -->
```go
commands, err := abayClient.GetReindexCommands(ctx, abay.ReindexOptions{})
if err != nil {
	log.Fatal(err)
}
if len(commands) == 0 {
	fmt.Println("no bloated indexes")
}
for _, sql := range commands {
	fmt.Println(sql) // run each outside a transaction, as the indexes' owner
}
```

Output:

<!-- output: example_ops_test.go ExampleClient_GetReindexCommands -->
```text
no bloated indexes
```

Each statement must run outside a transaction block. `abayClient.SuperviseWith(ctx, abay.SuperviseOptions{ReindexOptions: &abay.ReindexOptions{Force: true}})` rebuilds every job index now, bloated or not, whatever the interval.

## Instances

Each started client records itself in the schema's instance registry: who it is, its settings, its `Work` calls, its pool and its Go runtime figures. The row is refreshed every `InstanceHeartbeat` (default 30 seconds). `GetInstances` lists every instance on the schema, oldest first:

<!-- example: example_ops_test.go instances -->
```go
instances, err := abayClient.GetInstances(ctx, abay.GetInstancesOptions{})
if err != nil {
	log.Fatal(err)
}
for _, in := range instances {
	// Also in Instance: Host, PID, versions, settings, Work calls, pool and runtime figures.
	fmt.Printf("%s live=%t supervise=%t crash restarts=%d\n", in.Name, in.Live, in.Supervise, in.CrashRestarts)
}
```

Output:

<!-- output: example_ops_test.go ExampleClient_GetInstances -->
```text
billing-worker live=true supervise=true crash restarts=0
```

- **Crashes.** A crashed process never marks its row stopped: `Live` turns false once it has missed three heartbeats, and `CrashRestarts` counts the lives in a row on the same name and host that ended that way. Call `Stop` on `SIGTERM` so a deploy reads as stopped rather than crashed.
- **`pg_stat_activity`.** On a pool abay opens, its connections are named `abay:` and the first 8 characters of `abayClient.InstanceID()`, unless the connection string or `PGAPPNAME` names them. A `Pool` you pass keeps its own name.
- **Short-lived processes.** Set `RegisterInstance: abay.Ptr(false)`, so their rows do not read as crashes.

## Worker health

`WipData` lists the workers of this process, one entry per worker, so a `Work` call with `LocalConcurrency: 4` has four. It reads memory and never the database, so a health check built on it still works while the database is down. Use `GetInstances` for the workers of every process.

<!-- example: example_ops_test.go wip -->
```go
// A health check of this process's workers. It reads memory only, so it works while the database is down.
for _, w := range abayClient.WipData() {
	// The loop last turned at the latest of these: a fetch, a failed fetch, the end of a batch.
	turned := w.CreatedOn
	for _, t := range []*time.Time{w.LastFetchedOn, w.LastErrorOn, w.LastJobEndedOn} {
		if t != nil && t.After(turned) {
			turned = *t
		}
	}
	// An idle worker fetches at least every 30 seconds by default, and a failing one retries as often.
	stuck := w.Active == 0 && time.Since(turned) > 3*time.Minute
	fmt.Printf("%s: %s, %d jobs, stuck=%t\n", w.Queue, w.State, w.Active, stuck)
}
```

Output:

<!-- output: example_ops_test.go ExampleClient_WipData -->
```text
invoice.render: active, 0 jobs, stuck=false
invoice.render: active, 0 jobs, stuck=false
```

- **Is the loop turning?** Take the latest of `LastFetchedOn`, `LastErrorOn` and `LastJobEndedOn`. The last one matters after a long job, when the last fetch is old. A failed fetch counts: while the database is down a healthy worker keeps trying, at least every 30 seconds with the default options.
- **How long to allow.** A statement to a database that hangs can take a minute, and a worker can run two of them between those times. With the default options allow more than 2 minutes, and more if you raise `PollingInterval` or `NotifyPollingInterval`.
- **A worker with jobs** (`Active` above 0) is running a handler or settling its jobs, and does not fetch meanwhile.
- **A handler that ignores its timeout** leaves its worker with `Active` 0 and no fetches until it returns, since its jobs were already failed. The check above reports such a worker as stuck.
- **Missing workers.** A worker that has ended is not listed. Check that each queue you expect has one: a worker ends when its queue is deleted.

`State` is `stopping` after `OffWork` or `Stop`, until the worker's last batch is done. `LastJobStartedOn`, `LastJobEndedOn` and `LastJobDuration` describe its latest batch. The text of an error is not in the entry; `Config.OnError` receives it.

## PgBouncer

abay's full test suite ran behind PgBouncer 1.26.1 in each pool mode (see [`docs/DESIGN.md`](https://github.com/dagimg-dot/abay/blob/main/docs/DESIGN.md), "PgBouncer").

| Pool mode | Works | Settings |
|---|---|---|
| Session | Yes | None. |
| Transaction | Yes, with settings | `ListenConnString` that reaches the database directly, or `ListenNotify: abay.Ptr(false)`. `default_query_exec_mode=cache_describe` in the connection string when `max_prepared_statements` is 0 or PgBouncer is older than 1.21. |
| Statement | No | None works. abay runs multi-statement transactions, which statement mode refuses, so `Start` fails with `transaction blocks not allowed in statement pooling mode`. |

- **LISTEN in transaction mode.** Set `ListenConnString` to the same database reached directly, or through a session-mode pool. Without it, no notification arrives, and workers on `Notify` queues find new jobs only every `NotifyPollingInterval` (30 seconds).
- **Session mode.** Each client connection holds a server connection, so `default_pool_size` must cover every client's `pool_max_conns` plus one LISTEN connection per client.
- **Your own session settings.** In transaction mode, a session-level setting such as `SET ROLE` in an `AfterConnect` hook reaches other clients. Set those on the role with `ALTER ROLE ... SET` instead.

How the supervisor's claims, counts and index checks work, and the PgBouncer details: [How it works: operations](/run/how-it-works/#operations).
