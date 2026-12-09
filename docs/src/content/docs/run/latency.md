---
title: "Latency"
---

Polling is what correctness depends on: an idle worker fetches every `WorkOptions.PollingInterval` (2 seconds by default, at least 100 ms). These wake-ups make it fetch sooner. A wake-up never carries the job, so a duplicate or late wake-up is harmless.

| Wake-up | When |
|---|---|
| Local send | `Send`, `Insert` or `Publish` in this process created a job that is due now, on abay's own pool (`Publish` wakes each queue that received one). Not when you pass your own transaction, because abay cannot know when it commits. |
| NOTIFY | Any process, or your transaction at commit, inserted into a queue that has `Notify` set, and this client's LISTEN connection is up (`Config.ListenNotify`, on by default). While it is up, workers on notify queues poll only every `NotifyPollingInterval` (30 seconds by default). |
| Next-due timer | The worker's last fetch, or a local send, saw a job whose start time is in the future. One timer per worker. |
| `ResumeQueue` | The queue was resumed after a pause. |
| Fail, `Retry`, `Resume` | On abay's own pool: `Fail`, `FailByID`, a worker's fail or the supervisor's expiry sweep failed jobs of the queue (the workers of the queue and of its dead letter queue wake), or `Retry` or `Resume` made jobs runnable again. From any process, or your transaction at commit: the same statements send a NOTIFY for a queue with `Notify` set that now holds a job due at once, a retry without delay or a dead letter copy. |
| `Update`, `Upsert` | An `Upsert` inserted a job, or an `Update` or `Upsert` edited a job, that is due now. On abay's own pool the queue's workers wake, and an edit that defers a job sets their next-due timer. From any process, or your transaction at commit: the statement sends a NOTIFY for a queue with `Notify` set. |
| `Redrive` | `Redrive` moved jobs back to their queues. On abay's own pool the workers of each of those queues wake. From any process, or your transaction at commit: the statement sends a NOTIFY for each of those queues with `Notify` set. |
| Flow release | A flow resolver pass in this process unblocked children. The workers of their queues wake, or set their next-due timer for a child deferred past its release. The pass's statement also sends a NOTIFY for each queue with `Notify` set that got a child due now, whichever process ran it. The pass itself starts when a parent completes (see [Flows](/guides/flows/)). `Flow` wakes workers for the jobs it creates unblocked as `Insert` does. |
| A slot freed | A job that held a slot another job waits for was completed, cancelled, deleted, failed or expired: a job of a [group](/guides/group-concurrency/), or one of a `PolicySingleton`, `PolicyStately` or `PolicyKeyStrictFIFO` queue (a failed `PolicyKeyStrictFIFO` job still holds its key). On abay's own pool the queue's workers wake. From any process, or your transaction at commit: the statement sends a NOTIFY for a queue with `Notify` set. With `LocalGroupConcurrency`, a handler that returns also wakes the other workers of its `Work` call. |

Measured by this project's tests on one development machine against a local database, with the notify polling interval at 30 seconds so that polling did not help. These are observations, not guarantees:

| Path | Time from send to the handler starting |
|---|---|
| Send in the same process | 3 to 12 ms |
| NOTIFY from another client | 6 to 43 ms |
| A job sent with a 1 second delay | picked up 1.01 to 1.03 s after the send |
| A 250 ms interval schedule | handled about 1 ms after its grid instant typically, at most 9 ms |
| A failed job retried without delay, or its dead letter copy | 2 to 95 ms after the fail, whether by `Fail` in the same process, by NOTIFY after a `Fail` in another client, or after a supervisor expiry sweep |
| A failed job retried with a 1 second delay | picked up 1.01 s after the fail |
| A job held back by a group limit or a singleton key, once the job holding the slot is completed, cancelled, deleted, failed or expired | 1 to 21 ms after the call, in the same process or by NOTIFY from another client |
| A job moved back by `Redrive` | 4 to 39 ms after the call, in the same process or by NOTIFY from another client |
| A job `Publish` sent to two subscribed queues, one with its own table | 4 to 29 ms after the call for each queue, in the same process or by NOTIFY from another client |
| A job `Upsert` inserted, or a deferred job an `Update` or `Upsert` made due now, on the shared table or a queue's own table | 2 to 21 ms after the call, in the same process or by NOTIFY from another client |
| A job `Upsert` inserted with a 1 second delay, or an `Update` deferred to 1 second from now | picked up 1.00 to 1.02 s after the call |
| A flow child, once its last parent is completed, with the resolver's interval at 5 seconds | 1 to 14 ms after the complete, in the same process or through a resolver in another client. A chain of five steps over two queues ran in 28 to 78 ms. With the hints off, the interval pass released it 5.0 s after the complete |
| A new 250 ms interval schedule, stored on the lease holder, by another client, or in a transaction | first job 10 to 185 ms after `ScheduleEvery` returned or the transaction committed (at the schedule's next grid instant), with the default 30 second claim interval |

A retry with a delay sends no NOTIFY, because nothing can run yet: a worker woken by the fail in the same process reads the next due time and sets its timer, and other processes' workers find it at their next poll or through their own next-due timer. A dead letter queue named only on the job (`SendOptions.DeadLetter`), and not read back with the job, is not woken in the same process; its NOTIFY (with `Notify` set) or its next poll covers it.
