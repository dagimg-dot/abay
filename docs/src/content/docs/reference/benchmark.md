---
title: "Benchmark"
description: "Throughput and latency of the main paths, measured against a real database."
---

`bench_test.go` measures the main paths against a real database. Each run starts a client with default settings (and a pool of up to 32 connections) on a new schema and an empty queue, either in the shared job table or with its own partition, and handlers do nothing. Figures are jobs per second of measured time, measured on this machine in one run of `go test -run '^$' -bench . -benchtime 3s .`:

| Benchmark | What one iteration does | Shared table | Own partition |
|---|---|---|---|
| `Send` | send one job | 3,004 | 2,889 |
| `Insert100` | insert 100 jobs in one call | 36,015 | 33,674 |
| `FetchComplete` | fetch one job, complete it | 1,531 | 2,199 |
| `FetchComplete100` | fetch 100 jobs, complete them | 19,152 | 18,385 |
| `WorkBacklog`, 1 worker | work off a queue filled beforehand, one job per fetch | 1,422 | 1,517 |
| `Work`, 1 worker | insert and work at the same time, one job per fetch | 615 | 804 |
| `Work`, 4 workers | as above | 774 | 1,060 |
| `Work`, 16 workers | as above | 1,589 | 2,133 |

## Reading the results

`WorkBacklog` is the row to compare with `FetchComplete`: the queue is filled before the clock starts, and each job costs the same two statements, a fetch and a complete. The worker loop runs no other statement for a full batch, and one more (the read of the next due time) after a fetch that came back short. Counted with a pgx tracer over 2,000 jobs, that is 2.0 statements per job with one job per fetch and 0.02 with 100 per fetch. A CPU profile showed the process idle most of the time, waiting for the database. In three runs of the shared-table pair, made one after the other on this machine, `FetchComplete` measured 1,507 to 1,764 jobs per second and `WorkBacklog` 1,458 to 1,622, so the worker loop's own cost is small next to this machine's noise. The `Work` rows measure something else: they insert the jobs in batches of 100 while the workers run, so the clock includes the inserts, and the fetches compete with them on the same table and index. They stop the clock when the last job is completed.

## The machine

The machine: an Apple M1 Pro (8 cores: 6 performance, 2 efficiency) with 16 GB of RAM, running Arch Linux ARM (Linux 7.2), Go 1.27.4 for linux/arm64. PostgreSQL 18.7 (the `postgres:18.7-alpine` image) runs in Docker on the same machine with its data on tmpfs and default settings. The machine was in ordinary desktop use, with memory under pressure, and repeated runs of the same benchmark differed by as much as 40 percent, more than most differences between the two columns. tmpfs makes writes faster than a real disk would, so these figures are upper bounds for this machine, not a promise for yours.
