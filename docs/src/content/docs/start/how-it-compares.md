---
title: "How it compares"
description: "How abay compares with River and the other job queues for Go, and when to pick which."
---

[River](https://github.com/riverqueue/river) is the default choice for background jobs in Go on PostgreSQL. It is mature, has a web UI, a larger community and active maintainers, and its open-source edition covers what most applications need. If you have no specific reason to pick abay, pick River. [abay and River](/vs-river/) compares the two feature by feature.

## What abay has that differs


- Queue policies (`short`, `singleton`, `stately`, `exclusive`, `key_strict_fifo`) and dead letter queues, with no paid tier. River keeps its dead letter queue, strict per-key ordering (sequences) and durable periodic jobs in River Pro.
- SQL functions (`abay.send`, `abay.send_batch`, `abay.publish`, `abay.upsert`) that create jobs correctly from triggers, `pg_cron` or any language.
- `Publish` sends to every subscribed queue in one statement, so the jobs commit together.
- `Flow` creates jobs that wait for each other, across queues and on existing jobs, and releases a child within milliseconds of its last parent's completion.
- Schedules stored in the database, including interval schedules down to 100 ms, and `Leader` for in-process loops on one instance.
- Wake-ups on local sends, NOTIFY and the next due time, so most jobs do not wait for a polling interval.

## What abay lacks

A web UI, a production track record, and more than one maintainer.

## Other options

Other free options with features River keeps in Pro include [Workhorse](https://github.com/stablemates/workhorse) (Apache-2.0, PostgreSQL, workers in several languages, young), [DBOS Transact](https://github.com/dbos-inc/dbos-transact-golang) (MIT, durable workflows and queues on your PostgreSQL) and, if you already run Redis, [asynq](https://github.com/hibiken/asynq) (which cannot enqueue in a transaction with your SQL data).
