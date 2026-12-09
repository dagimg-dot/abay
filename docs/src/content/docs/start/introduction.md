---
title: "Introduction"
---

abay is a job queue for Go that stores its queues and jobs in PostgreSQL. Your code sends a job, a worker in any of your processes runs it, and if it fails it is retried, so the work is not lost when a process restarts or a dependency is briefly down.

It suits durable background work at low to moderate volume: emails, webhooks, exports, scheduled tasks, follow-up work after a write. It is not a message broker and not built for sustained high throughput; for that, use a broker such as NATS JetStream, Kafka or SQS.

## The moving parts

- **Queue**: a named stream of jobs, made with `CreateQueue`. Its options set retries, expiry, retention, and a [policy](/guides/queues-and-policies/) for duplicates.
- **Job**: one piece of work with a JSON payload, sent with [`Send`](/guides/sending/). It can be delayed, prioritized, [scheduled](/guides/scheduling/) or made to wait for other jobs in a [flow](/guides/flows/).
- **Worker**: your handler for a queue, started with [`Work` or `WorkJob`](/guides/workers/). Returning nil completes the job; returning an error fails it, and it is retried.
- **Client**: one `abay.Client` per process, started once and stopped at shutdown. Any number of processes can run one against the same database.

## What to expect

- **Jobs run at least once.** A job whose worker died or timed out is retried, so a handler can run twice for the same job. Make handlers safe to repeat. See [Delivery guarantees](/run/delivery-guarantees/).
- **Jobs can be part of your own transactions.** A job sent in your transaction exists only if the transaction commits. See [Sending](/guides/sending/).
- **Workers do not block each other.** Many workers, in many processes, can share a queue, and each gets different jobs.
- **You own the queue.** Everything is rows in one PostgreSQL schema: no broker and no extra service to run.

## Job states

```text
created ──► active ──► completed
              │
              ├──► retry ──► active (again)
              └──► failed ──► copy in the dead letter queue, if the queue has one

created, retry or active ──► cancelled
```

## Requirements and install

- Go 1.25 or later.
- PostgreSQL 13 to 18. The test suite passes on each of them, and CI runs it on each for every release.
- No PostgreSQL extension is needed, so managed services such as Amazon RDS work.
- The only dependency is [pgx v5](https://github.com/jackc/pgx).

```sh
go get github.com/dagimg-dot/abay
```

On first `Start`, abay creates the schema `abay` (or the one you configure) with its tables and functions. The database role needs permission to create a schema. Otherwise create the schema beforehand, let the role create tables in it, and set `CreateSchema` to false (see the [configuration reference](/reference/configuration/)).

## Where it comes from

The design and SQL are derived from the Node.js library [pg-boss](https://github.com/timgit/pg-boss) (see [Credits](/reference/credits/)). abay is a standalone Go library: it does not share a database with pg-boss and cannot read a pg-boss schema. Next: the [Quick start](/start/quick-start/).
