---
title: Improvements over pg-boss
description: What abay adds to pg-boss 12.41.0, and the pg-boss bugs it does not have.
---

abay's design and SQL come from [pg-boss](https://github.com/timgit/pg-boss) 12.41.0. These are the places where it goes further. The [design notes](https://github.com/dagimg-dot/abay/blob/main/docs/DESIGN.md) list each one with the pg-boss code it replaces.

## New features

- **SQL functions for creating jobs.** `abay.send`, `send_batch`, `publish` and `upsert` create jobs correctly from triggers, `pg_cron` or any language. pg-boss tells other clients to `INSERT` into its job table directly, which goes wrong in ways that only show in production. See [Creating jobs from SQL](/guides/sql/).
- **Typed payloads.** `TypedQueue[T]` ties a queue to one Go type: what you send is checked by the compiler, and handlers get the payload decoded. A payload another writer put there that does not decode fails that job alone, not its batch, and for good instead of burning its retries. pg-boss payloads are untyped JavaScript values. See [Typed queues](/guides/typed-queues/).
- **Schedules faster than once a second.** Interval schedules go down to 100 ms. See [Scheduling](/guides/scheduling/).
- **Workers wake up instead of waiting for the next poll:** at once on a local send, on a timer for the next deferred job (pg-boss accepted this as issue #969 but has not built it), when a slot frees up, and on fail, retry, resume, redrive and flow release. In pg-boss a job mostly waits for the polling interval, and a chain of jobs waits at every step. See [Latency](/run/latency/).
- **Flows release children within milliseconds** of their last parent completing. pg-boss's resolver emits an event and wakes nobody. See [Flows](/guides/flows/).
- **`Publish` is one statement,** so every queue's job commits together, and it returns what each queue got. pg-boss sends to each queue separately and returns nothing. See [Pub/sub](/guides/pubsub/).
- **`Redrive` reports what it did:** the jobs created per queue and the number failed in place. In pg-boss one dead-lettered job with no key, bound for a `key_strict_fifo` queue, aborts the whole redrive; abay fails just that job. See [Redriving dead letter jobs](/guides/redrive/).

## Bugs abay does not have

- **A job given back cannot run twice.** pg-boss's `restoreJobs` has no guard, so a job claimed again in the meantime is reset and runs a second time. abay gives back only the attempt its own fetch claimed.
- **A flow child failed while its parent is being passed on is still released.** A fail rewrites the job's row, and with pg-boss's statements, which abay's are ported from, a resolver waiting for that row loses its decrement: the child stays blocked for good, even after a retry. abay decrements the rewritten row in the same transaction.
- **A give-back inside your transaction cannot break it.** Each restore runs in a savepoint. In pg-boss the first refused restore aborts your whole transaction.
- **A failed local give-back keeps the batch:** the rest of the batch still runs. pg-boss runs none of it.
- **Settling nothing is an error.** `Complete`, `Fail`, `Cancel` and `Touch` return `ErrNotSettled` when fewer jobs were settled than asked for. pg-boss returns `affected: 0` silently, and plans the same change for its next major version.
- **RRULE handling is stricter.** abay refuses rules it cannot evaluate correctly, which pg-boss accepts, and answers at once for a rule that can never match instead of searching a million steps.

## Robustness

- **`Stop` always returns.** It waits 3 s for handlers, then returns `ErrHandlersRunning` naming them. With the database frozen it still returns, in about 9 to 13 s. pg-boss can wait without a bound on handlers, heartbeats and warning writes.
- **Errors say whether they are transient** (connection loss, deadlock and the like), and no background loop exits on an error. A failed `Start` can be retried.
- **PgBouncer in transaction mode works.** `ListenConnString` gives the listener a direct connection. pg-boss documents the same limit and has no way around it. See [Operations](/run/operations/#pgbouncer).

## Where pg-boss is ahead

abay has no web UI, no production track record and one maintainer.
