---
title: abay and River
description: What abay and River each offer, feature by feature, and which editions of River have them.
---

[River](https://github.com/riverqueue/river) is the default choice for background jobs in Go on PostgreSQL. It is mature, has a web UI and several maintainers, and comes in two editions: open-source River (MPL-2.0) and [River Pro](https://riverqueue.com/pro), a paid subscription. abay is younger, has one maintainer and no production track record, and has no paid tier. If you have no specific reason to pick abay, pick River.

This page compares the two feature by feature. River's column is taken from its [documentation](https://riverqueue.com/docs) and [Pro page](https://riverqueue.com/pro) as checked in December 2026, at River v0.51.2. If something here is out of date, please [open an issue](https://github.com/dagimg-dot/abay/issues).

## Feature by feature

| | abay | River | River Pro |
|---|---|---|---|
| Enqueue in your own transaction | Yes, in a `pgx.Tx` | Yes (`InsertTx`) | Yes |
| Go drivers | pgx v5 | pgx v5, `database/sql` | Same as River |
| Typed payloads | `TypedQueue[T]`, optional | Typed job args, required | Same as River |
| Retries with backoff | Yes, per queue and job (2 retries, no delay by default) | Yes, per job kind (25 attempts, `attempt⁴` seconds by default) | Same as River |
| Uniqueness | Queue policies (`short`, `singleton`, `stately`, `exclusive`), keys, throttle and debounce | Unique jobs by args, period, queue and state | Same as River |
| Dead letter queue | Yes, with redrive | No | Yes |
| Strict per-key order | `key_strict_fifo` policy | No | Sequences |
| Jobs that wait for other jobs | `Flow` | No | Workflows |
| Concurrency limit per key across processes | `GroupConcurrency` | No | Global concurrency limits |
| Several jobs in one handler call | `Work` with `BatchSize` | No | Batching |
| Periodic jobs | Cron, RRULE and intervals down to 100 ms, stored in the database | Cron and intervals, held in memory by the leader | Durable periodic jobs |
| Pause a queue, cancel, priority, run at a time | Yes | Yes | Yes |
| Snooze a job | No | Yes | Yes |
| Create jobs from SQL | SQL functions (`abay.send` and others) | Documented SQL inserts | Same as River |
| Clients in other languages | No; other languages use the SQL functions | Python, Ruby, Java, Rust, TypeScript | Same as River |
| Wake-ups | LISTEN/NOTIFY, local sends and due-time timers, with polling as the fallback | LISTEN/NOTIFY with polling as the fallback | Same as River |
| Encrypted payloads | No | No | Yes |
| OpenTelemetry | No | Yes (`otelriver`) | Yes |
| Test helpers | No package; see [Testing](/guides/testing/) | `rivertest` | Same as River |
| Web UI | No | River UI, open source | River UI Pro |
| License | MIT | MPL-2.0 | Subscription |

## Where abay is ahead

- **No paid tier.** Dead letter queues, strict per-key order, flows, cross-process concurrency limits, batches and durable schedules are all in the one MIT-licensed package. In River they are Pro features.
- **Queue policies.** Six policies decide, per key, which jobs may exist at once, enforced by unique indexes in the database. See [Queues and policies](/guides/queues-and-policies/).
- **Schedules in the database.** Cron, RRULE and interval schedules are rows in the database, not in a leader's memory, so they outlive restarts and a change of instance, and intervals go down to 100 ms. See [Scheduling](/guides/scheduling/).
- **SQL functions.** `abay.send`, `send_batch`, `publish` and `upsert` create jobs correctly from triggers or `pg_cron`. See [Creating jobs from SQL](/guides/sql/).
- **More wake-ups.** Besides NOTIFY, workers wake on local sends, at the next due time of a delayed job, when a slot frees up and when a flow child is released. See [Latency](/run/latency/).

## Where River is ahead

- **Maturity.** River runs in production at many companies and has several maintainers. abay has neither.
- **Web UI.** River UI is open source. abay has none; read its state with `GetQueueStats`, `FindJobs` and SQL.
- **Other languages.** River has clients for Python, Ruby, Java, Rust and TypeScript. abay is Go only, with SQL functions for everything else.
- **Ecosystem.** `database/sql` support, OpenTelemetry, `rivertest` helpers, job snoozing and encrypted payloads (Pro).

## Moving between them

The two use different schemas and cannot share jobs. Both can live in one database side by side, so a service can send new jobs to one while the other drains.
