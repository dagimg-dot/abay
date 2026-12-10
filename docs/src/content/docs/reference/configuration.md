---
title: "Configuration"
description: "Every field of Config, with its type, default and meaning."
---

Exactly one of `ConnString` and `Pool` must be set. Every other field is optional, and its zero value selects the default. A field set out of range makes `New` fail with an error wrapping `ErrInvalidConfig`.

## Connection and schema

| Field | Type | Default | Meaning |
|---|---|---|---|
| `ConnString` | `string` | none | PostgreSQL connection string, in any form `pgxpool.ParseConfig` accepts. abay opens its own pool from it at `Start` and closes it at `Stop`. Pool settings such as `pool_max_conns` go in the string. |
| `Pool` | `*pgxpool.Pool` | none | A pool you own, used instead of `ConnString`. abay never closes it. |
| `Schema` | `string` | `"abay"` | Schema holding abay's tables and functions. A bare name holds letters, digits and underscores and is folded to lower case; write it in double quotes to use it verbatim. At most 50 bytes. |
| `Migrate` | `*bool` | true | Lets `Start` install a missing schema and upgrade an older one. When false, `Start` only checks the version. |
| `CreateSchema` | `*bool` | true | Lets the install run `CREATE SCHEMA IF NOT EXISTS`. When false the schema must exist. |
| `AllowSchemaCaseVariant` | `bool` | false | Installs even when a schema whose name differs only by case already holds abay. Otherwise `Start` fails with `ErrSchemaCaseVariant`. |

## Background work

| Field | Type | Default | Meaning |
|---|---|---|---|
| `Supervise` | `*bool` | true | Runs the supervisor (queue statistics, expiry, heartbeat failure, retention, index rebuilds) in this process. |
| `Schedule` | `*bool` | true | Runs the scheduler (cron and interval schedules) in this process. |
| `ResolveFlows` | `*bool` | true | Runs the flow resolver in this process: its interval pass, and a pass at once when a parent completes. `ResolveFlow` works either way. |
| `SuperviseInterval` | `time.Duration` | 60s | How often the supervisor runs a pass. 1s to 24h. |
| `MonitorInterval` | `time.Duration` | 60s | How often each queue's statistics are counted and its expired and heartbeat-lost jobs failed. 1s to 24h. |
| `MaintenanceInterval` | `time.Duration` | 24h | How often each queue's retention is enforced. 1s to 24h. |

## Warnings and statistics

| Field | Type | Default | Meaning |
|---|---|---|---|
| `SlowQueryWarning` | `time.Duration` | 30s | A supervisor statement slower than this emits `WarningSlowQuery`. At least 1s. |
| `WarningQueueSize` | `int` | 10000 | A queue with more queued jobs than this emits `WarningQueueBacklog`, unless its `QueueOptions.WarningQueueSize` sets its own threshold. At least 1. |
| `PersistWarnings` | `bool` | false | Also writes warnings to the schema's warning table, which `GetWarnings` reads. `WarningStartRetry` and `WarningJobIndexes` are not written. |
| `WarningRetentionDays` | `int` | 365 | How many days of warnings the supervisor keeps when `PersistWarnings` is set. 1 to 365. |
| `MonitorVacuum` | `*bool` | true | Checks on each supervise pass that vacuum keeps up with the job tables, and pauses statistics counts that hold vacuum back too long. When false, counts run every `MonitorInterval` whatever they cost. |
| `PersistQueueStats` | `bool` | false | Measures each queue's throughput on every count and keeps a history of snapshots, which `GetQueueStats` then returns. |
| `QueueStatRetentionDays` | `int` | 7 | How many days of statistics history the supervisor keeps, one partition per UTC day. 1 to 365. |

## Index maintenance

| Field | Type | Default | Meaning |
|---|---|---|---|
| `Reindex` | `*bool` | true | Rebuilds bloated job indexes with `REINDEX INDEX CONCURRENTLY` at the end of a supervise pass. When false, the check still runs and emits `WarningIndexBloat`. |
| `ReindexOptions` | `ReindexOptions` | 128 pages, 5 entries a page, ratio 4, 2 GiB | Thresholds of the bloat check (`MinPages`, `MaxEntriesPerPage`, `MinSizeRatio`) and the size above which an index is never rebuilt (`MaxIndexBytes`). `Force` is refused here. |
| `ReindexInterval` | `time.Duration` | 24h | How often the index check and rebuild run, on one instance per interval. 1s to 24h. |

## Background timing

| Field | Type | Default | Meaning |
|---|---|---|---|
| `QueueCacheInterval` | `time.Duration` | 60s | How often the in-memory queue cache is reloaded. 1s to 24h. |
| `CronMonitorInterval` | `time.Duration` | 30s | How often each instance tries the scheduler's claim, and how long a won claim lasts. Whole seconds, 1s to 45s. |
| `ClockMonitorInterval` | `time.Duration` | 10m | How often the scheduler compares this machine's clock with the database's. 1s to 10m. |
| `FlowInterval` | `time.Duration` | 5s | How often each instance tries the flow resolver's claim. The winner runs a pass over every queue. 1s to 24h. |

## Start, LISTEN and stop

| Field | Type | Default | Meaning |
|---|---|---|---|
| `StartAttempts` | `int` | 1 | How many times `Start` tries before returning the last error, waiting 1s, doubling to at most 30s, between attempts. |
| `ListenNotify` | `*bool` | true | Keeps a dedicated LISTEN connection so a NOTIFY on a queue with `Notify` wakes this process's workers. |
| `ListenConnString` | `string` | none | Connection string for the LISTEN connection alone, in any form `pgx.ParseConfig` accepts. Without it, the LISTEN connection uses the pool's settings. Set it to reach the database directly when the pool goes through PgBouncer in transaction mode (see [PgBouncer](/run/operations/#pgbouncer)). |
| `StopTimeout` | `time.Duration` | 30s | How long `Stop` lets running handlers finish before failing their jobs. 1s to 24h. |

## Instance registry

| Field | Type | Default | Meaning |
|---|---|---|---|
| `RegisterInstance` | `*bool` | true | Records this client in the instance registry that `GetInstances` reads. When abay opens the pool and the connection settings name no `application_name`, its connections are named `abay:` and the start of `InstanceID()`. Turn it off for short-lived processes. |
| `InstanceName` | `string` | none | Labels this client in the registry, such as `api`. Need not be unique. Instances with the same name share the pruning of their dead rows and the crash restart count. |
| `InstanceHeartbeat` | `time.Duration` | 30s | How often the registry row is refreshed. The instance reads as dead after three missed heartbeats. Whole seconds, 1s to 1h. |

## Hooks

| Field | Type | Default | Meaning |
|---|---|---|---|
| `OnError` | `func(error)` | nil | Receives errors from background work as `*abay.OpError`. Errors from method calls are returned instead. |
| `OnWarning` | `func(Warning)` | nil | Receives warnings (`abay.Warning`). |

A panic in `OnError` or `OnWarning` is recovered. Worker settings (`BatchSize`, `LocalConcurrency`, `PollingInterval`, `NotifyPollingInterval`, `HeartbeatRefresh`, priority bounds, group limits) are in [`WorkOptions`](https://pkg.go.dev/github.com/dagimg-dot/abay#WorkOptions), queue settings in [`QueueOptions`](https://pkg.go.dev/github.com/dagimg-dot/abay#QueueOptions), job settings in [`SendOptions`](https://pkg.go.dev/github.com/dagimg-dot/abay#SendOptions), and schedule settings in [`ScheduleOptions`](https://pkg.go.dev/github.com/dagimg-dot/abay#ScheduleOptions).
