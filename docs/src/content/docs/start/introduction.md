---
title: "Introduction"
---

abay is a job queue for Go that stores its queues and jobs in PostgreSQL. You send a job (a JSON payload for a named queue), and workers in any of your processes fetch it, run your handler, and mark it completed or failed. Failed jobs are retried, and jobs that keep failing can go to a dead letter queue. There is no broker and no extra service: everything is rows in one PostgreSQL schema, so a job can be written in the same transaction as the business data it belongs to.

abay is for durable background work at low to moderate volume: emails, webhooks, exports, scheduled tasks, follow-up work after a write. It is not a message broker and not built for sustained high throughput; for that, use a broker such as NATS JetStream, Kafka or SQS.

The design and SQL are derived from the Node.js library [pg-boss](https://github.com/timgit/pg-boss) (see [Credits](/reference/credits/)). abay is a standalone Go library: it does not share a database with pg-boss and cannot read a pg-boss schema.

## Requirements and install

- Go 1.25 or later.
- PostgreSQL 13 to 18. The test suite passes on each of them, and CI runs it on each for every release.
- No PostgreSQL extension is needed, so managed services such as Amazon RDS work.
- The only dependency is [pgx v5](https://github.com/jackc/pgx).

```sh
go get github.com/dagimg-dot/abay
```

On first `Start`, abay creates the schema `abay` (or the one you configure) with its tables and functions. The database role needs permission to create a schema. Otherwise create the schema beforehand, let the role create tables in it, and set `CreateSchema` to false (see the [configuration reference](/reference/configuration/)).
