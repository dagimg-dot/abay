---
title: "Latency"
---

A worker picks up a job within milliseconds when something wakes it, and at its next poll otherwise. This page lists what wakes a worker and what to set for fast pickups across processes.

## Polling

An idle worker fetches every `WorkOptions.PollingInterval` (2 seconds by default, at least 100 ms). Polling is what correctness depends on: wake-ups only make a worker fetch sooner. A wake-up never carries the job, so a duplicate or late one is harmless.

## Fast pickup across processes

A send in the same process wakes its workers at once. For a send from another process, or in your own transaction, to wake workers at once:

1. Create the queue with `QueueOptions.Notify` set. Each send to it then sends a PostgreSQL NOTIFY, committed with the job.
2. Keep `Config.ListenNotify` on (the default), so each client listens for those notifications.

While the client listens, its workers on a `Notify` queue poll only every `WorkOptions.NotifyPollingInterval` (30 seconds by default). Behind PgBouncer in transaction mode, see [Operations: PgBouncer](/run/operations/#pgbouncer).

## What wakes a worker

| Wake-up | When |
|---|---|
| Local send | `Send`, `Insert` or `Publish` in this process, on abay's own pool, created a job that is due now. |
| NOTIFY | Any process, or your transaction at commit, inserted a job into a queue that has `Notify` set. |
| Next-due timer | A deferred job comes due. The worker saw it at its last fetch, or a local send created it. |
| `ResumeQueue` | The queue was resumed after a pause. |
| Fail, retry or redrive | `Fail`, `Retry`, `Resume`, `Redrive` or the supervisor's expiry made jobs runnable again, or copied a job to a dead letter queue. |
| `Update`, `Upsert` | An `Upsert` inserted a job, or an `Update` or `Upsert` edited one, that is due now. |
| Flow release | A [flow](/guides/flows/) job's last parent completed. |
| A slot freed | A job that held a slot another job waits for, in a [group](/guides/group-concurrency/) or in a singleton, stately or strict FIFO queue, was completed, cancelled, deleted, failed or expired. |

Most of these wake this process's workers when the call ran on abay's own pool, and other processes' workers through a NOTIFY when the queue has `Notify` set.

## Measured times

Measured by this project's tests on one development machine against a local database, with the notify polling interval at 30 seconds so that polling did not help. These are observations, not guarantees:

| Path | Time from send to the handler starting |
|---|---|
| Send in the same process | 3 to 12 ms |
| NOTIFY from another client | 6 to 43 ms |
| A job sent with a 1 second delay | picked up 1.01 to 1.03 s after the send |
| A flow child, once its last parent is completed | 1 to 14 ms after the complete |

## Good to know

- **Your own transaction.** A job sent with `SendOptions.DB` does not wake this process's workers directly, because abay cannot know when your transaction commits. With `Notify` set, the NOTIFY at commit wakes them; otherwise the next poll finds the job.
- **Delayed retries.** A retry with a delay sends no NOTIFY, since nothing can run yet. Workers find it through their next-due timer or their next poll.
- **Without LISTEN.** With `ListenNotify` off, workers rely on local sends, timers and polling.

Every wake-up's exact rules and the full table of measured times: [How it works: latency](/run/how-it-works/#latency).
