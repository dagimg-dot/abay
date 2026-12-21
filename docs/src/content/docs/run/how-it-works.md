---
title: "How it works"
description: "The finer rules behind each feature: policies, fetching, wake-ups, settling, flows, schedules, the SQL functions and table upkeep."
tableOfContents:
  maxHeadingLevel: 2
---

The guides show how to use each feature. This page explains what happens underneath, for when you run several instances, debug a surprise, or depend on exact timing.

## Queues and policies

See the [Queues and policies guide](/guides/queues-and-policies/) for how to use them.

A queue must be created before jobs are sent to it. `CreateQueue` on an existing queue does nothing; `UpdateQueue` changes its settings for jobs sent afterwards. Queue names may hold letters, digits, underscores, hyphens, periods and slashes.

A queue's policy decides which jobs may exist side by side for the same singleton key (`SendOptions.SingletonKey`). Each policy is a unique partial index in the database, so it holds across every process. A send the policy refuses is dropped: `Send` returns an empty id and a nil error. The policy and `Partition` cannot change after the queue is created.

| Policy | Meaning |
|---|---|
| `PolicyStandard` | No limit. The default. |
| `PolicyShort` | At most one waiting (created) job per key. |
| `PolicySingleton` | At most one active job per key. |
| `PolicyStately` | At most one job per key in each of the created, retry and active states. |
| `PolicyExclusive` | At most one job per key across the created, retry and active states. |
| `PolicyKeyStrictFIFO` | The jobs of each key run one at a time, in creation order. A key is blocked while one of its jobs is active, waiting for a retry, or failed. Every job needs a singleton key. |

Jobs without a singleton key all count as one key, so a `PolicyShort` queue holds at most one waiting job without a key. `PolicyKeyStrictFIFO` queues refuse jobs without a key: `Send` and `Insert` return `ErrInvalidArgument`.

- **Fetch too.** An insert or fetch that would break the policy's index is dropped rather than failing. On a `PolicySingleton` or `PolicyStately` queue, a fetch skips a waiting job while another job of its key is active, and takes at most one job per key at a time.
- **Created everywhere at once.** A new queue is usable at once on every instance. A dead letter queue named in `QueueOptions.DeadLetter` must already exist, or the error wraps `ErrQueueNotFound`, and it must not be the queue itself.
- **Updating a missing queue.** `UpdateQueue` on a queue that does not exist changes nothing and returns nil, as in pg-boss.

`Partition: true` gives a queue its own job table instead of the shared `job_common` table. Deleting such a queue drops its table. Every duration on a queue or job is stored in whole seconds and must be a whole number of seconds. The one exception is `SendOptions.StartAfter`, which may hold fractions of a second.

## Sending

See the [Sending guide](/guides/sending/) for how to use it.

### Options and the id

- **Where unset options come from.** The retry, expiry, retention, deletion, heartbeat and dead letter settings fall back to the queue's when left unset, and to pg-boss's defaults when the queue has none; the resolved values are copied onto the job when it is inserted. Every duration is stored in whole seconds and must be a whole number of seconds, except `StartAfter`.
- **An empty id.** An empty id with a nil error means the job was not inserted: the queue's policy, a throttle slot or an existing job with the same `ID` refused it. A queue that does not exist is `ErrQueueNotFound`. With `SendOptions.DB` set, a queue deleted elsewhere meanwhile can surface only at COMMIT, as a foreign key violation.
- **Start time.** `SendAfter` and `SendAt` override `StartAfter` and `StartAt`, which cannot both be set.
- **Throttling.** `Throttle` (or `SendThrottled`) allows one job per singleton key in each time slot of this width, slots being aligned to the Unix epoch (pg-boss's `singletonSeconds`). A job sent into a slot that already holds a job of its key, in any state but cancelled, is not inserted. The key may be `""`.
- **Debouncing.** `SendDebounced` is `SendThrottled` that, when the current slot is taken, sends the job into the next slot instead, deferred to that slot's start (pg-boss's `singletonNextSlot`). It returns `""` only when both slots are taken. The next slot is computed from the database's clock.

```go
// At most one job per key in each one-minute slot (slots are aligned to the Unix epoch).
abayClient.SendThrottled(ctx, "reindex", data, time.Minute, "account-42", abay.SendOptions{})

// As SendThrottled, but a job refused by the current slot goes into the next one, deferred to its
// start. It returns "" only when both slots are taken.
abayClient.SendDebounced(ctx, "reindex", data, time.Minute, "account-42", abay.SendOptions{})
```

### Insert

`Insert` sends many jobs in one statement and returns the ids of those inserted. Jobs a policy refuses are skipped, so the ids can be fewer than the jobs and are not in their order.

An id given twice in one `Insert` call is `ErrInvalidArgument`. `Insert` has no debounce.

### Your transaction

**Sending inside your own transaction.** Pass a `pgx.Tx` (or any `abay.DB`: `*pgxpool.Pool`, `*pgx.Conn`, `pgx.Tx`) as `SendOptions.DB`. The job then exists only if your transaction commits, and it is never visible to workers before the data it refers to. abay never begins, commits or rolls back your transaction.

`Insert`, `Fetch`, `Complete`, `Fail`, `Schedule` and the other data methods take the same `DB` option. A job sent in your transaction does not wake this process's workers directly, because abay cannot see when you commit; on a queue with `Notify` set, the NOTIFY sent at commit wakes them (see [Latency](/run/latency/)).

**Deadlocks in your transaction.** On a queue with a policy other than `PolicyStandard`, every job takes an entry in the policy's unique index, and an entry not yet committed makes another writer of the same key wait. So two transactions that each send, `Insert` or `Fetch` jobs of several singleton keys can wait on each other's keys, and PostgreSQL ends one of them with a deadlock error (SQLSTATE `40P01`, `abay.IsTransient` is true). On abay's own pool `Send`, `Insert`, `Flow` and `Fetch` run again by themselves, since the aborted statement changed nothing. In your transaction abay cannot: the deadlock aborted the whole transaction, so the call returns the error and you roll back and run the transaction again. Two ways to make it rare: send each transaction's keys in one sorted order (one `Insert` with the jobs sorted by key, or `Send` calls in key order), and keep transactions that write a policy queue short.

## Workers

See the [Workers guide](/guides/workers/) for how to use it.

### The worker loop

`Work` starts workers that fetch jobs, call your handler and settle the jobs by what it returns: `nil` completes them, an error fails them, and a panic is recovered and fails them with a `*abay.PanicError`.

- **Fetch, handle, settle.** Each of the `LocalConcurrency` workers fetches up to `BatchSize` jobs, passes them to the handler, completes or fails them by what it returns, and fetches again: at once when the batch was full, otherwise when woken or when its polling interval has passed. A worker never fetches while its batch is being handled.
- **Fenced settles.** A complete or fail acts only on the attempt the worker fetched. A job that expired or was claimed again while the handler ran is left to its newer attempt, and abay emits `WarningJobNotSettled`. A handler may complete, fail, cancel or delete its own jobs: pass it the handler's `ctx`, and the worker does not warn about them. A settle that fails for a passing reason is tried again; one that still fails goes to `Config.OnError`. When it was a completion, for example because the database rejects the output, the jobs are then failed with that error, so they are retried as after a handler error. Jobs whose fail cannot be stored either are left to expire.
- **Polling.** `PollingInterval` (2 s by default, at least 100 ms) is counted from the start of the previous fetch. While the queue has `Notify` set and the client's LISTEN connection is up, `NotifyPollingInterval` replaces it (by default the larger of 30 s and `PollingInterval`).
- **Wake-ups.** A worker is woken early by a `Send` or `Insert` of a due job on this client's own pool (not one made in your transaction), by a fail, `Retry` or `Resume` there that may have made a job of the queue runnable (a fail also wakes the workers of the queue's dead letter queue), by a complete, cancel or delete there that freed a slot (of a job in a concurrency group, or on a singleton, stately or key_strict_fifo queue), by a NOTIFY for the queue (`Config.ListenNotify`), by a timer set for the earliest deferred job its last fetch saw, and by `ResumeQueue`. `NotifyWorker(id)` wakes the workers of one `Work` call. Wake-ups only make a worker fetch sooner; polling alone is enough for correctness. See [Latency](/run/latency/).
- **Stop.** `Stop` lets running handlers finish for `Config.StopTimeout` (30 s by default). It then fails their jobs, so they are retried, and cancels their contexts with `abay.ErrShutdown`.

### Concurrency, timeouts, heartbeats and output

- **Concurrency.** Each of the `LocalConcurrency` workers handles one batch at a time, so at most `LocalConcurrency` handlers of one `Work` call run at once in this process. Every process that calls `Work` adds its own workers; `SELECT ... FOR UPDATE SKIP LOCKED` keeps them from claiming the same job.
- **Handler timeout.** A handler's context ends when the batch has run longer than the largest `ExpireIn` of its jobs (15 minutes by default). The jobs are failed, and `context.Cause(ctx)` is `abay.ErrHandlerTimeout`. A handler that ignores its context keeps its worker from fetching until it returns, and abay emits `WarningHandlerOverrun`.
- **Heartbeats.** On a queue or job with `Heartbeat` set (at least 10 seconds), the worker touches the running jobs every half heartbeat (`WorkOptions.HeartbeatRefresh`). The supervisor fails an active job whose heartbeat is late, so a dead worker is noticed sooner than `ExpireIn`. When a touch finds that a job is no longer held by this worker, that job's context is cancelled with `abay.ErrClaimLost` (`abay.JobContext` gives each job's own context in a batch).
- **Output.** `abay.SetOutput(ctx, v)` stores `v` on the jobs when the handler returns nil. A handler error is stored as the output of a failed job. A JSON object is stored as it is, `null` as no output, and anything else as `{"value": ...}`.
- **Claims lost in a batch.** A batch handler's own context is cancelled with `abay.ErrClaimLost` only once every job of the batch is lost; `abay.JobContext(ctx, job)` gives each job's own context. abay does not settle a job whose claim is lost.

## Typed queues

See the [Typed queues guide](/guides/typed-queues/) for how to use them.

The `Client` methods take a payload as `any` and hand it back as raw JSON (`Job.Data`), so nothing stops a job of the wrong shape from reaching a queue, and every handler decodes by hand. A `TypedQueue[T]` ties a queue's name to one payload type, once: see the example in the [Typed queues guide](/guides/typed-queues/).

abay addition: pg-boss's payloads are untyped JavaScript values.

### The wrapped methods

A `TypedQueue` keeps no state and does not create its queue (use `CreateQueue`), so declare it wherever it is convenient. Each method wraps the `Client` method of the same name and works the same way, except for payloads that do not decode (below): `Send`, `SendAfter`, `SendAt`, `SendThrottled`, `SendDebounced`, `Insert`, `Schedule`, `ScheduleEvery`, `Update`, `Upsert`, `Work`, `WorkJob`, `Fetch`, `GetJob` and `FindJobs`. `Client()` returns the client for everything else.

Any number of `TypedQueue` values may name the same queue. `T` is encoded and decoded with `encoding/json`, as the untyped methods do.

**`TypedJob[T]`** embeds the `*Job`, so `job.ID`, `job.RetryCount` and the metadata fields read as before. Pass `job.Job` wherever a `*Job` is taken: `Complete`, `Fail`, `Touch`, `JobContext`. `job.Data` is the decoded `T`, and `job.Job.Data` still holds the JSON.

**Insert and flows.** `Insert` takes `[]abay.TypedInsert[T]`: the payload in `Data`, and the job's settings in the embedded `JobInsert`, whose own `Data` must stay nil (`Insert` returns `ErrInvalidArgument` otherwise; the compiler cannot check this one). `FlowJob(key, data)` returns an `abay.FlowJob` bound for this queue with the payload set; add its `DependsOn` and pass it to `Client.Flow`.

A job with no payload, and a nil pointer, map or slice sent as `T`, decodes as the zero value of `T`. Outputs (`Complete`, `SetOutput`, `Job.Output`) and `Publish` stay untyped.

### Payloads that do not decode

T describes what Go sends, but other writers can still put any JSON on the queue: a pg-boss client, the [SQL API](/guides/sql/), or the untyped `Client` methods. A payload that does not decode into `T` is described by a `*abay.DecodeError`, which holds the queue, the type, the job as read (payload still in `Job.Data`) and the `encoding/json` error.

Such a job would fail the same way on every attempt, so a typed queue fails it **for good**: it skips its remaining retries, ends `failed` with the `DecodeError` as its output, and, when the queue has a dead letter queue, a copy goes there with the payload intact, ready to inspect, fix and [redrive](/guides/redrive/).

- **`Work` and `WorkJob`** fail that job on its own before the handler runs. The rest of the batch still reaches the handler, and the handler is not called when nothing is left.
- **`Fetch`** fails such a job at once, fenced to the attempt it fetched, and leaves it out of the result. With `FetchOptions.DB` the fail runs in your transaction, and if it errors `Fetch` returns that error, since your transaction is then aborted. On abay's own pool such an error goes to `OnError` and the decoded jobs are returned all the same.
- **`GetJob` and `FindJobs`** only read, so they never fail over a payload: the job comes back with `DecodeErr` set and `Data` left at its zero value. `FindJobs` keeps every job in order, so paging by the last id works as usual.

On abay's own pool, a job whose fail errored in `Fetch` stays active until it expires. Jobs failed by `Work` or `Fetch` for a payload that does not decode are among the jobs `FindJobs` returns until retention deletes them. Stored as a failed job's output, a `DecodeError` marshals to `{"name": "DecodeError", "message": ...}`.

## Retries and dead letters

See the [Retries and dead letters guide](/guides/retries/) for how to use them.

### Retries

A failed job with retries left moves to the `retry` state and runs again after its retry delay; otherwise it ends `failed`. `RetryLimit` (default 2) counts retries, so a job runs at most `RetryLimit + 1` times. `Job.RetryCount` tells the handler which attempt is running (0 for the first).

- **Retry delay.** Without `RetryBackoff`, a retry is due `RetryDelay` after the failure (0 by default, so at once). A job waiting for its retry is not deleted by retention: its retention deadline moves with its start time.
- **Refused retries.** A retry that the queue's policy refuses (a stately key that already has a job waiting for a retry) fails the job for good instead, skipping its remaining retries.
- **Timeouts and lost heartbeats.** The supervisor fails a job that stays active past its `ExpireIn`, or misses its `Heartbeat`, the same way: with retries left it moves to `retry`.
- **Retrying by hand.** `Retry` raises each job's retry limit by one, so the manual retry does not need a retry left. `Resume` moves cancelled jobs back to `created`. On a stately queue whose key already has a job waiting for a retry, `Retry` fails with a unique violation; `Resume` does the same for a job whose policy slot another job holds.

### Backoff and dead letters

With `RetryBackoff`, the delay before retry number `c+1` is drawn at random from `[base * 2^c, base * 2^(c+1))` seconds, where `base` is `RetryDelay` (at least one second), capped by `RetryDelayMax`. A job that fails for the last time on a queue with a dead letter queue is copied there as a new job with the same data; the copy's `SourceName`, `SourceID`, `SourceRetryCount` and `SourceOutput` say where it came from (read them with `IncludeMetadata`). `Retry` moves failed jobs back to `retry` by id, and `Resume` brings back cancelled ones.

- **The exact draw.** For `c` = `RetryCount` of the failed attempt, the delay is `base * 2^c * (1 + random())` seconds, where `2^c` stops growing at `2^15`, then capped by `RetryDelayMax`. A `RetryDelayMax` of 0 is a real cap of 0; no `RetryDelayMax` is no cap.
- **The dead letter copy.** The copy is a new `created` job with the dead letter queue's own settings. It keeps the job's data, priority, singleton key and group, and takes no policy, dead letter queue, retry cap, throttle slot or output of its own. `SourceRootID` names the first job of a chain of dead letter copies and redrives.

## Redrive

See the [Redrive guide](/guides/redrive/) for how to use it.

### What a redrive moves

Once the cause of the failures is fixed, `Redrive` moves the jobs waiting in a dead letter queue back to the queue each came from (its `SourceName`). Each moved job is a new job with a new id, retry count 0 and no output. It takes that queue's current retry, expiry, retention, deletion, heartbeat, policy and dead letter settings, and keeps its data, priority, singleton key and group. Settings the original `Send` set on the job are not restored. `SourceRootID` still names the job `Send` created, however many trips it has made.

- **What moves.** Only jobs still waiting in the dead letter queue (created, or retry). A job its workers already failed stays.
- **Filters.** `SourceName`, `Data` (payload containment, as in `FindJobs`), `CreatedBefore` and `IDs` narrow what moves. `Destination` sends every matched job to one queue instead, and is the only way to move a job with no source queue. `Limit` caps one call (default 1000), oldest jobs first.

Every filter that is set must match, and the zero `RedriveOptions` matches every job still waiting in the dead letter queue and routes each to its source queue. `Data` must marshal to a JSON object. `IDs` are the jobs' ids in the dead letter queue; a non-nil empty slice is `ErrInvalidArgument`, because it would match nothing. Pass the same `CreatedBefore` to every call of a draining loop, so jobs dead-lettered while it runs are never swept in. A `Destination` that does not exist leaves every job in place. A job whose source queue was deleted stays where it is. `Limit` is at least 1 for `Redrive`, with no upper bound. The moved job is removed from the dead letter queue, and a moved flow parent's dependents follow it to the new job.

### Preview

- **Preview.** `PreviewRedrive` with the same options uses the same matching. It reports the queues the jobs would go to (`Destinations`, with counts) and the jobs a redrive would not move (`Unroutable`: no source queue and no `Destination`, a queue that no longer exists, or no singleton key and a `key_strict_fifo` destination). It reads at most `Limit` jobs of each kind instead of counting them all.

For `PreviewRedrive`, `Limit` defaults to 1000 and must be 1 to 100000; a count that reaches it means at least that many. `Total` is every matching job read, routable or not.

### Conflicts and missing keys

- **Conflicts.** A job the destination's `short`, `stately` or `exclusive` policy refuses, because a job with the same singleton key is already there or moved earlier in the same call, stays in the dead letter queue as failed. Its `Output` says why (`"reason": "redrive_conflict"`, the constant `abay.RedriveConflictReason`). `Retry` it after the job it collided with has finished, and the next redrive moves it. The result's `Conflicted` counts these. The preview cannot see them ahead of time.
- **Missing keys.** A `key_strict_fifo` destination requires a singleton key. A job without one stays in the dead letter queue as failed, with `"reason": "redrive_key_required"` (`abay.RedriveKeyRequiredReason`), and `Conflicted` counts it. The rest of the call still moves. The preview counts such jobs as `Unroutable`. To move one, `Retry` it and redrive it with a `Destination` of another policy. In pg-boss one such job aborts the whole redrive.

When the dead letter queue itself has the `key_strict_fifo` policy, only the oldest refused job per key is failed, and jobs whose key is held by an active, retrying or failed job are not candidates.

### Concurrency, transactions and wake-ups

- **Safety.** Redrives running at once on one dead letter queue take different jobs. With `RedriveOptions.DB` the move commits or rolls back with your transaction.
- **Wake-ups.** Workers of the queues that received jobs wake at once (see [Latency](/run/latency/)).

Concurrent redrives take disjoint jobs with `FOR UPDATE SKIP LOCKED`. A destination queue with `Notify` set that received a job gets one NOTIFY, committed with the redrive. On abay's own pool the call also wakes this process's workers of every destination queue (abay addition). `RedriveResult.Destinations` lists the queues that received jobs, most first, then by name, and its counts add up to `Moved` (abay addition: pg-boss reports only the total).

## Manual fetch and settle

See the [Manual fetch and settle guide](/guides/manual-fetch/) for how to use it.

Without a worker loop, `Fetch` claims jobs and you settle them with `Complete`, `Fail`, `Cancel` or `DeleteJob` before their `ExpireIn` passes (and `Touch` them within their `Heartbeat`, if they have one).

### What a fetch claims

`Fetch` claims up to `BatchSize` jobs (default 1) that are ready to run: created or waiting for a retry, not blocked, due, and allowed by the queue's policy. They become active, with `RetryCount` raised by one when the job ran before. Jobs are claimed in priority order, then oldest first; the jobs of one batch come back in no particular order. An empty result with a nil error means nothing was ready, the queue is paused, or a concurrent fetch won a policy slot this one also reached. A job not settled in time is failed by the supervisor.

`IncludeMetadata` reads every column of the claimed jobs. On a `key_strict_fifo` queue, `MinPriority` and `MaxPriority` cannot skip a key's head: a key whose next job is out of bounds yields nothing. With `GroupConcurrency`, fetches that run at once can claim past a group's limit together; each fetch counts its groups again once its claim has committed and gives back the jobs past a limit, without spending their attempt (see [Group concurrency](/guides/group-concurrency/)). On abay's own pool a fetch that deadlocks with another runs again, up to three times; inside your transaction the deadlock is returned.

### Attempt fencing

**Attempt fencing.** A fetched `*Job` carries the attempt it was fetched at (`RetryCount`). `Complete`, `Fail`, `Cancel`, `Touch` and `DeleteJob` act only on that attempt. If the job expired, failed or was claimed again since, the call changes nothing for that job and returns an error wrapping `ErrNotSettled`, so inside your transaction you can roll back. The `ByID` variants (`CompleteByID`, `FailByID` and so on) act on whatever attempt is current and are not fenced. Fetching or settling inside your transaction works through `FetchOptions.DB` and the `DB` field of the settle options.

`ErrNotSettled` also covers a job that was not in a state the call settles. The error is a `*NotSettledError` naming the call, the queue and the jobs that were not settled, and the call's `SettleResult` comes back beside it. `CompleteByID` completes active jobs, and with `CompleteOptions.IncludeQueued` created and retry ones too; `FailByID` also fails created and retry jobs; `CancelByID` cancels created, retry and active jobs; `DeleteJobByID` deletes jobs in any state.

### Settling

`Complete` and `Fail` store `output` on each job: a JSON object as it is, `null` as no output, anything else as `{"value": ...}`, and an `error` as `{"name", "message"}`. `Fail` moves a job with retries left to `retry`; otherwise it moves to `failed` and, when it has a dead letter queue, a copy goes there. A retry that the queue's policy refuses (a stately key that already has a job waiting for a retry) fails the job for good instead. `Cancel` frees the job's policy and throttle slots, and `Resume` undoes it.

Completing, cancelling or deleting a job of a concurrency group, or of a singleton, stately or key_strict_fifo queue, frees a slot another job may be waiting for: on a queue with `Notify` set the call sends a NOTIFY, committed with it, and on abay's own pool it also wakes this process's workers of the queue. A fail announces a retry due at once and a dead letter copy the same way. Completing a flow parent starts a flow resolver pass at once.

## Group concurrency

See the [Group concurrency guide](/guides/group-concurrency/) for how to use it.

### The rules

A group is a set of jobs that may only run a limited number at a time, such as the jobs of one tenant or one account. Put a job in a group with `SendOptions.Group` (from SQL, the `groupId` and `groupTier` keys). Jobs without a group are never limited.

- A tier's limit applies to the jobs whose `Group.Tier` it names. Every other job of a group gets `Default`.
- Limits are options of the call, not settings of the queue. Give every worker and fetch on the queue the same limits: a fetch without them ignores groups.
- `GroupConcurrency`: fetches that run at the same moment cannot see each other's claims and can claim past a limit together. Each fetch counts its groups again once its claim has committed and gives the excess back before any handler sees it. A given-back job returns to created without spending an attempt. A `Fetch` inside your own transaction gives back inside it, each restore in a savepoint, so a restore the queue's policy refuses leaves your transaction usable. It cannot keep to the limit exactly, because other fetches do not see its claim until you commit. The limit may exceed `LocalConcurrency`.
- `LocalGroupConcurrency`: each process keeps its own count, so with several processes a group can run more jobs at once than the limit. Each limit must not exceed `LocalConcurrency`. A job claimed past its group's limit goes back before its handler starts. The two options cannot be combined.
- A batch can come back smaller than `BatchSize` while other groups have jobs waiting: a fetch looks at the first `BatchSize` jobs within the limits, in priority order, and keeps as many of each group as it has free slots.
- Completing, failing, cancelling or deleting a job of a group frees its slot and wakes the workers waiting for it (see [Latency](/run/latency/)).

### How a fetch keeps to the limit

- **Local limits and tiers.** A worker with `LocalGroupConcurrency` skips the groups at the largest limit of any tier: a group below that may still have room for a job of a higher tier.
- **Retries after a give-back.** A `GroupConcurrency` fetch that gave back its whole batch waits a random 0 to 50 ms and tries again, at most three times in all. A give-back wakes this process's workers and, on a queue with `Notify` set, sends a NOTIFY. A job the queue's policy refuses to take back stays claimed and is returned.
- **Local give-backs.** A job that `LocalGroupConcurrency` gives back wakes no worker and sends no NOTIFY: it went back because this process is busy with its group. Other processes find it at their next poll. A handler that returns frees its group's slot and wakes the call's other workers.
- **In your transaction.** With `FetchOptions.DB`, a `Fetch` is not tried again after a give-back. A DB that cannot begin a transaction or savepoint returns an error for a refused restore instead, since a transaction around it is aborted.

## Scheduling

See the [Scheduling guide](/guides/scheduling/) for how to use it.

### Who sends the jobs

Schedules are stored in the database. Every started client with `Config.Schedule` (the default) takes part: every `CronMonitorInterval` (30 seconds by default) each instance tries one claim, and the winner sends what is due for the whole deployment and holds a lease until the next claim. Each occurrence is sent at most once, because the statement that inserts its jobs also moves the schedule's cursor. A schedule you store, change or remove takes effect at once on the instance that holds the lease: the statement that writes it also sends a NOTIFY, and that instance reads its schedules again when it arrives (and right away when the write ran on its own pool). Without LISTEN (`ListenNotify` off on the lease holder), or when the notification is lost, the change takes effect at the next claim, up to `CronMonitorInterval` later. A schedule written in your transaction takes effect when it commits. Cron schedules at the default minute precision are evaluated at each claim, so they are sent up to `CronMonitorInterval` after their minute begins, as before.

### Cron

- Expressions have 5 fields (minute hour day-of-month month day-of-week) or 6 with seconds first.
- When both day fields are restricted, a day matches if either does. Only `*` and `?` leave a field unrestricted: `0 0 * * 1` runs on Mondays, but `0 0 1-31 * 1` runs every day.
- `Precision: abay.PrecisionSecond` evaluates the schedule every second on the lease holder, so a 6-field expression can fire several times a minute. The default, `PrecisionMinute`, sends at most one job per minute.
- `Missed` decides what happens to occurrences that came due while no instance was scheduling: `MissedSkip` sends nothing for them, `MissedOnce` sends one job for all of them.
- `Unschedule` removes a schedule, `GetSchedules` lists them, and `DeleteQueue` removes a queue's schedules with it.

### RRULE

`Schedule` also takes an RFC 5545 recurrence rule, for calendars cron cannot express. abay tells one from a cron expression as pg-boss does: an iCalendar property at the start of a line, or a `FREQ=` part. `GetSchedules` reports it with `Kind` `abay.ScheduleKindRRule` and the rule in `Cron`.

- A rule is either the RRULE value on its own or the `DTSTART`, `RRULE`, `RDATE` and `EXDATE` lines of a calendar entry. Every `FREQ`, `INTERVAL`, `COUNT`, `UNTIL`, `WKST` and BYxxx part is supported. `RSCALE` is accepted only as `GREGORIAN`.
- A rule without `DTSTART` recurs from midnight on 1970-01-01 in `TimeZone`, so an `INTERVAL` has the same phase on every instance. `COUNT` needs a `DTSTART` to count from.
- A `DTSTART` with a `TZID` decides the zone the rule is read in. `TimeZone` must still be a valid zone.
- Daylight saving follows RFC 5545. A daily or coarser rule keeps its local time, skips an occurrence whose local time the clocks skip, and sends a repeated local time once, at its first instant. An hourly, minutely or secondly rule counts elapsed time, so it keeps running through both copies of a repeated hour.
- A rule is sent by the minute: one job for each UTC minute that holds an occurrence. `PrecisionSecond` is accepted and changes nothing.
- `Missed` works as for cron: `MissedOnce` sends one job for the latest occurrence of the gap.
- `Schedule` refuses a rule pg-boss refuses, with pg-boss's messages, and a rule with no occurrence left after the database's clock, which would never send a job (`ErrInvalidArgument`). That includes a rule that can never match, such as `FREQ=MINUTELY;INTERVAL=22;BYMINUTE=31` from minute 0, which only reaches even minutes. A search for an occurrence stops after a million steps. A rule whose next occurrence lies further than that, and that abay cannot prove empty, is refused as one whose evaluation gave up. A stored rule that runs out sends nothing more and stays in the table until you remove it.
- abay evaluates the rules itself, with no dependency. Every read is bounded and gives up after a million steps. `Schedule` refuses a rule whose next occurrence takes more than that to find. The pass skips a rule whose due window does, and reports it with `WarningInvalidSchedule`. A catch-up that does is reported the same way, and the occurrences due now are still sent.

### Interval schedules

`ScheduleEvery` sends a job at every multiple of an interval since the Unix epoch, so every instance computes the same instants. The lease holder ticks each interval on its own timer.

- The floor is 100 ms (`abay.MinScheduleEvery`), and the interval must be a whole number of milliseconds. Each tick is one insert and one cursor update.
- The queue must have `Notify` set. Pickup below a second depends on NOTIFY waking workers; polling alone would add up to a polling interval to every tick.
- The queue must not have `PolicyStandard` unless you set `AllowBacklog`. With `PolicyShort`, if handling a tick takes longer than the interval, the next tick is dropped instead of queued behind it.
- Missed ticks are always skipped. After a pause or a handoff of the claim (up to `CronMonitorInterval`), the schedule resumes from the current occurrence and never sends a backlog.

### Previewing a schedule

`PreviewSchedule` lists the next occurrences of a cron expression or an RRULE, as pg-boss's `previewSchedule` does. It stores nothing and reads no database, so it works before `Start`.

- Occurrences are strictly after `From`, oldest first, in UTC. Pass the last one back as `From` for the next page.
- `From` defaults to database time as the client's scheduler reads it: this process's clock plus the skew the scheduler measured. Only a client started with `Config.Schedule` measures the skew. On any other client, and before `Start`, the default is this process's clock. Set `From` when the reference point must be exact.
- The expression and zone are checked as `Schedule` checks them, with the same messages (`ErrInvalidArgument`), so anything it lists can be stored. A finite rule lists what is left of it, possibly nothing.
- A walk that would take more than a second returns an error. Ask for fewer and page with `From`.
- The list describes the expression, not the delivery. A minute-precision schedule sends at most one job per UTC minute, at or shortly after its occurrence. A 6-field expression or a rule that names several instants in one minute lists each of them. Cron expressions are listed as pg-boss lists them, which differs from what is sent on the nights the clocks change. In New York, when they go back, a run such as `*/30 0-3 * * *` is listed in the first copy of the repeated hour only, and sent in both. When they go forward, `30 2 * * *` is listed at 03:30, and nothing is sent.
- `PreviewScheduleEvery` lists an interval schedule's ticks: the multiples of the interval since the Unix epoch (abay addition).

### Leader

The lease lasts `LeaseTTL` (5 seconds by default) and is renewed every third of that, so the database sees about one write every 1.7 seconds however short the interval. Runs never overlap, and skipped ticks are not replayed. A holder that cannot renew steps down by its own clock before another instance can take over, and cancels the running function's context with cause `abay.ErrLeaseLost`. Failover after a crash takes up to `LeaseTTL`; a clean `Stop` hands over within a third of it. A rare overlapping run on two instances is still possible (for example after a long process pause), so the function must tolerate it. Errors and panics from the function go to `OnError` and do not end leadership.

## Pub/sub

See the [Pub/sub guide](/guides/pubsub/) for how to use it.

- **Each queue as `Send` would.** The job takes each queue's settings, policy and dead letter queue. The `SendOptions` apply to every queue; `ID`, when set, is the job's id in each of them. A queue that drops the job does not stop the others from getting it.
- **One statement.** The jobs for all subscribed queues are created by one statement, so they commit together or not at all. With `SendOptions.DB` they commit with your transaction. pg-boss sends to each queue separately; this is an abay addition.
- **Dropped jobs.** `PublishResult.Dropped` names, in name order, the subscribed queues that took no job: the queue's policy, a throttle slot or an existing job with the same `ID` refused it, as when `Send` returns `""`. With `SendOptions.Debounce`, each queue whose slot refused the job gets it in the next slot, as `SendDebounced` does.
- **`PolicyKeyStrictFIFO` queues** need a `SingletonKey`. When one is subscribed and the key is unset, `Publish` creates no job in any queue and returns an error wrapping `ErrInvalidArgument`.
- **Managing subscriptions.** Subscribing again is not an error. `Unsubscribe` removes one subscription, and `DeleteQueue` removes a queue's subscriptions with it. `GetSubscriptions` lists them in event and queue order, filtered by `Event` and paged with `Limit` and `After`. All of them take a `DB` option.
- **Subscribing.** Subscribing a queue that does not exist is `ErrQueueNotFound`. Subscribing again keeps the subscription and refreshes its `UpdatedOn`. Removing a subscription that does not exist is not an error.
- **Wake-ups.** Workers of the queues that received a job wake at once (see [Latency](/run/latency/)).
- **Notifications.** Each queue with `Notify` set that received a job due now gets one NOTIFY, committed with the jobs. On abay's own pool `Publish` also wakes this process's workers of every queue that received a job, or, for a deferred job, sets their next-due timer.
- **A queue deleted meanwhile.** On abay's own pool, a subscribed queue deleted while `Publish` runs is skipped: the statement fails at its foreign key and runs again, at most three times, without that queue. With `SendOptions.DB` nothing is retried, because a failed statement aborts your transaction. There the foreign keys are checked at your `COMMIT`, as for `Send`, so a queue deleted meanwhile, or a missing dead letter queue, surfaces only then, as a foreign key violation.

## Update and upsert

See the [Update and upsert guide](/guides/update-and-upsert/) for how to use it.

### Which jobs, and what changes

- **Which jobs.** Set exactly one of `ID` and `SingletonKey`. Several queued jobs can share a key, for example on a `PolicyStandard` queue or under throttling. `Match` picks among them by creation time: `MatchNewest` (the default), `MatchOldest` or `MatchAll`.
- **Only queued jobs.** A job in state `created` or `retry` can be edited. A job already fetched, or finished, is not, and `Update` then returns an empty result, not an error. `Update` never inserts.
- **Partial edit.** Only the fields you set change: `Priority`, `StartAfter` or `StartAt`, `Group`, `DeadLetter`, `RetryLimit`, `RetryDelay`, `RetryBackoff`, `RetryDelayMax`, `ExpireIn`, `Retention`, `DeleteAfter` and `Heartbeat`. The job's id, state, singleton key and throttle slot never change. `StartAfter: abay.Ptr(time.Duration(0))` makes a deferred job due now. Moving the start time moves the retention deadline with it. `Heartbeat: abay.Ptr(time.Duration(0))` turns heartbeats off, and `DeadLetter: abay.Ptr("")` clears the dead letter queue. `ClearRetryDelayMax: true` removes the backoff cap, since `RetryDelayMax: abay.Ptr(time.Duration(0))` is a cap of 0.
- **The payload.** `nil` keeps it. Any other value replaces it whole; it is never merged into the stored JSON. A value that marshals to JSON `null`, such as `json.RawMessage("null")`, clears it.

`Match` is only valid with `SingletonKey`, and `ID` must be a uuid. `StartAfter` and `StartAt` cannot both be set; a negative `StartAfter` also makes the job due now. A `Group` without `Tier` clears the tier (abay change: pg-boss keeps the old tier). `RetryDelayMax` is only valid with `RetryBackoff` set to true in the same call. `ExpireIn` and `Retention` at 0 leave the job's value; otherwise `ExpireIn` is 1 s to 14 days and `Retention` at least 1 s. `DeleteAfter: abay.Ptr(time.Duration(0))` keeps the finished job forever, and `Heartbeat` is at least 10 s. A queue that does not exist, or a `DeadLetter` queue that does not exist, is `ErrQueueNotFound` (with `UpdateOptions.DB`, a foreign key violation at your COMMIT).

### Upsert and concurrency

- **Upsert and concurrency.** `Upsert` updates; if nothing matched it inserts; if the queue refused that insert it updates again (pg-boss #942). Concurrent `Upsert` calls with one `SingletonKey` agree on one job on every policy: one inserts and the others edit that job. This holds between upserts only. A `Send` with the same key still adds a job wherever the policy allows. On a `PolicyKeyStrictFIFO` queue `Upsert` needs `SingletonKey`.

An inserted job is built from the data and options as `Send` would build it, with `ID` or `SingletonKey`, and inherits the queue's setting for everything unset or cleared. An insert by `SingletonKey` marks the job as upserted by key, and a unique index allows one created job per key among those, so a second concurrent insert waits for the first, conflicts, and the second update edits the first's job. The insert can also be refused for good (an active job holding the key on a `PolicyExclusive` queue, or a job with the `ID` that is no longer queued); the result is then empty, with no error. An `Upsert` by `ID` on a `PolicyKeyStrictFIFO` queue is `ErrInvalidArgument`.

### Transactions

- **Transactions.** With `UpdateOptions.DB` the change commits with your transaction. An `Upsert` that meets another transaction's new job of the key waits for it and then edits that job, and your transaction stays usable. Under `REPEATABLE READ` or `SERIALIZABLE` it fails with SQLSTATE `40001` instead, for you to retry. On abay's own pool `Upsert` runs in one transaction and retries a `40001` itself, three attempts in all.

abay issues no BEGIN or COMMIT on `UpdateOptions.DB`. Under `READ COMMITTED` a conflicting insert never aborts your transaction: it is skipped by `ON CONFLICT DO NOTHING`, and the update writes no column of a unique index.

### Wake-ups and SQL

- **Wake-ups.** An `Upsert` that inserts wakes workers as `Send` does. An edit that leaves a job due now wakes them too, and an edit that defers a job sets their next-due timer (see [Latency](/run/latency/)).
- **From SQL.** `abay.upsert` does the same from a trigger or any client (see [Creating jobs from SQL](/guides/sql/)).

On a queue with `Notify` set, an edited job that can run now sends one NOTIFY, committed with the edit. The local wake and the next-due timer apply on abay's own pool.

## Flows

See the [Flows guide](/guides/flows/) for how to use them.

- **Each job as `Insert` would.** Each job names its own queue, payload and options. `Key` names it within the call; `DependsOn` lists the keys of its parents in the call, in any order. The result maps each key to the job's id.
- **Parents that already exist.** `DependsOnJobs` names jobs created earlier, by queue and id. Each must exist. One that has completed, and whose completion was passed on, counts as done. pg-boss takes parents from the same call only; this is an abay addition.
- **Checked before anything is written.** An empty key, a duplicate key, a `DependsOn` key that names no job of the call, a cycle (the error names it), a flow without any dependency, or a parent in `DependsOnJobs` that does not exist: each is `ErrInvalidArgument`. A queue that does not exist is `ErrQueueNotFound`.
- **All or nothing.** A queue that refuses a job (its policy, a throttle slot, or an existing job with the same `ID`) makes `Flow` create nothing. The error wraps `ErrFlowRefused`. With `FlowOptions.DB` the flow commits with your transaction. It runs in a savepoint, so a refused flow leaves your transaction usable.
- **Release.** The flow resolver passes a completed parent on to its children. A child whose last parent completed is unblocked. It can run from then on, or at its own start time if that is later. Completing a parent on abay's own pool starts a pass in this process at once. The complete statement also sends a NOTIFY that starts one in every listening client, so a released child usually starts within milliseconds (see [Latency](/run/latency/)). Every `FlowInterval` (5 seconds by default) one instance wins a claim and runs a pass over every queue. That pass is the backstop for a lost notification. When a client's LISTEN connection reconnects, the client runs a pass over every queue, for the notifications it missed. A starting client runs one too, once its resolver is up, for the notifications that arrived before it. `ResolveFlow` runs a pass now.
- **Parents that do not complete.** A parent that fails for good, is cancelled or is deleted never releases its children, as in pg-boss. They stay blocked until you cancel, delete or complete them (`CompleteOptions.IncludeQueued`). A parent that is retried, resumed or redriven from a dead letter queue releases them once it completes.
- **Blocked jobs.** No fetch or worker takes a blocked job. `Update` and `Upsert` can edit it; it stays blocked. Its retention deadline is set when it is created and does not move at release. A child still blocked at that deadline is deleted by the supervisor, as any queued job would be.
- **Reading the graph.** `GetDependencies` lists a job's parents and `GetDependents` its children, in queue and id order, paged with `Limit` and `After`. The supervisor removes the rows of deleted jobs.
- **Several instances.** Resolver passes are safe on several instances at once: each locks the parents it passes on and skips those another pass holds. Turn the resolver off on some instances with `ResolveFlows: abay.Ptr(false)`.
- **No SQL function.** Flows are created from Go only. `abay.send` and the other functions create single jobs.

## Creating jobs from SQL

See the [Creating jobs from SQL guide](/guides/sql/) for how to use it.

### What the functions do

Every abay schema has functions that create jobs with the same statements `Send`, `Insert`, `Publish` and `Upsert` run. A trigger, a `pg_cron` entry, `psql`, or a service in another language can use them to enqueue in its own transaction. Use them rather than inserting into the job table: they copy the queue's policy onto the job, inherit the queue's settings, compute throttle slots, skip a job a policy refuses instead of failing the transaction, and send NOTIFY on a notify queue.

Jobs created this way are ordinary jobs, worked by Go workers like any other. `send` returning NULL is the case where `Send` returns `""`, and `send_batch` returns its ids as `Insert` does.

### Return values

`send` returns the new job's id, or NULL when a policy, a throttle slot or an existing id refused the job. `send_batch` returns the ids it created, which may be fewer than the jobs and are not in their order. `publish` sends one job to every queue subscribed to the event, as [`Publish`](/guides/pubsub/) does, and returns one row per subscribed queue in name order, with `id` NULL where that queue refused the job. An event nobody subscribes to returns no rows. It returns the queue with each id because the `id` option, when given, is the job's id in every queue. `upsert` does what [`Upsert`](/guides/update-and-upsert/) does. It returns one row per job it edited, with `inserted` false, or one row for the job it inserted, with `inserted` true. It returns several rows with `match` `"all"`, and none when nothing matched and the queue refused the insert. The functions live in the configured schema: `myschema.send` for `Schema: "myschema"`.

### Upsert arguments

`upsert` takes these keys except `singletonSeconds` and `singletonNextSlot`, since an edit keeps the job's throttle slot. Exactly one of `id` and `singletonKey` selects the job; on a `key_strict_fifo` queue it must be `singletonKey`. On an edited job a key that is present is changed, and a missing key leaves the value as it is. A JSON null also leaves it, except in `deadLetter`, `heartbeatSeconds` and `retryDelayMax`: there it clears the value, as `Update` clears it with `DeadLetter: abay.Ptr("")`, `Heartbeat: abay.Ptr(time.Duration(0))` and `ClearRetryDelayMax`. A JSON null in `retryDelayMax` needs no `retryBackoff`. On an inserted job a JSON null inherits the queue's setting, as a missing key does. A `groupId` without `groupTier` clears the tier. A NULL `data` keeps an edited job's payload and inserts none; a JSON `null` clears it.

### Permissions

**Permissions.** The functions are `SECURITY INVOKER`, so they run with the caller's privileges. This is the minimal set a role needs to call `send` and `send_batch`, here for schema `abay` and role `app`. A test revokes each grant in turn and checks that the call then fails.

The `EXECUTE` grants matter only where `EXECUTE` was revoked from `PUBLIC`; PostgreSQL grants it to `PUBLIC` by default. The column-level `SELECT` is what the insert's `RETURNING` reads, so the role cannot read other jobs' data. `job_common` holds every queue created without `Partition`. A queue with `Partition` has its own table, which needs the same grant after `CreateQueue`:

Only on a queue with `Notify` set does the insert read `start_after`. The grant on a partitioned queue's own table can only be given after `CreateQueue`, which creates that table.

`publish` needs the `USAGE`, `job_now` and `queue` grants above, and these three. It inserts through the parent job table, and PostgreSQL checks privileges only on that table, so `publish` needs no grant per partition. Its column `SELECT` is what its `RETURNING` reads. Through the parent it covers those three columns of every queue's jobs, never their data.

`upsert` needs every grant `send` needs, on each table it upserts into, and the three below. Its update reads the columns it matches on and keeps, and writes the columns it edits, on the queue's own table. A queue with `Partition` needs the same `SELECT` and `UPDATE` on its table. `data` is written but never read, so the role still cannot read other jobs' data. It can change the listed columns of any job in that table directly, as `UPDATE` allows.

### Errors

| SQLSTATE | When |
|---|---|
| `22023` (`invalid_parameter_value`) | An unknown key, a value of the wrong type or out of range, a missing required key, or a malformed argument. The message names the key. For `publish` also an empty event, or no `singletonKey` while a `key_strict_fifo` queue is subscribed; then no queue gets a job. For `upsert` also both or neither of `id` and `singletonKey`, or `match` without `singletonKey`. |

A job a policy or throttle refuses never raises.

## Delivery guarantees

See [Delivery guarantees](/run/delivery-guarantees/) for what to do about them.

**At least once.** abay runs every job until it is completed, cancelled, deleted, or out of retries, and it can run a job more than once:

- A worker is killed, or loses its connection, after doing the work but before recording it. The job stays active until its `ExpireIn` passes (or its heartbeat is late, with `Heartbeat` set), the supervisor fails it, and it is retried.
- A handler runs past its timeout. Its job is failed and retried, possibly while the first run is still going if the handler ignores its context.
- The supervisor fails a job whose heartbeat was late although its worker was only slow.

So **handlers must be safe to repeat**: check whether the work was already done, use an idempotency key with external services, or make the effect idempotent.

**What attempt fencing protects.** Settling is keyed on the job id and the attempt (`RetryCount`) a fetch handed out. A stale worker whose job was failed and claimed again cannot complete it, fail it or touch its heartbeat: the call affects nothing. In `Work` that shows up as `WarningJobNotSettled`; in `Complete` and the other fenced calls as `ErrNotSettled`. Fencing does not stop the stale handler's own side effects. Two runs of the same job can overlap in time, which is why handlers must be safe to repeat.

**What `Stop` does.** `Stop` first stops the leaders and the scheduler, so this instance creates no more jobs. Then workers stop fetching at once and their running handlers get `Config.StopTimeout` (30 seconds by default) to finish. Jobs still held after that, or when `Stop`'s context ends sooner, are failed so they are retried at once rather than after `ExpireIn`, and the handlers' contexts are cancelled with cause `abay.ErrShutdown`. `Stop` then waits for the handlers to return for at most `abay.StopHandlerWait` (3 seconds), or until its context ends. A handler that has not returned by then is left running in its goroutine, and `Stop` returns an error wrapping `abay.ErrHandlersRunning` (a `*abay.HandlersRunningError` with the count and the queues). In every case `Stop` closes the listener, the supervisor and the pool if abay opened it, and the client can be started again. So with `context.Background()`, `Stop` returns after at most `StopTimeout` plus `StopHandlerWait`, plus a few seconds for statements in flight. When the database answers nothing at all, those few seconds are at most `LeaseTTL` for a Leader's release plus 5 seconds shared by every wait on the database after the handlers: the workers' last statements, the supervisor's hand-back, the stop mark in the instance registry, the warning writes and the closing of the pool. A pool abay opened that has not closed by then finishes closing in the background: pgx gives each connection to a server that does not answer up to 15 seconds, and longer while it is still pinging one.

**Wiring it to signals.** A context that is already done is a fast path: `Stop` skips the grace period, fails the held jobs at once, cancels the handlers and does not wait for them. The context from `signal.NotifyContext` is done once the signal arrives, so passing it to `Stop` takes that fast path by accident. Call `Stop` with a fresh context whose deadline is longer than `StopTimeout`, as the [quick start](/start/quick-start/) does. Container platforms send SIGTERM and kill the process after their own grace period (30 seconds on Kubernetes by default), so keep `StopTimeout` plus `StopHandlerWait` shorter than that.

## Latency

See [Latency](/run/latency/) for what wakes a worker and what to set.

### Wake-ups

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

A retry with a delay sends no NOTIFY, because nothing can run yet: a worker woken by the fail in the same process reads the next due time and sets its timer, and other processes' workers find it at their next poll or through their own next-due timer. A dead letter queue named only on the job (`SendOptions.DeadLetter`), and not read back with the job, is not woken in the same process; its NOTIFY (with `Notify` set) or its next poll covers it.

### Measured times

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

## Operations

See [Operations](/run/operations/) for what to set and watch.

### Supervision

**Supervision.** The supervisor counts each queue's jobs (see Queue statistics below), fails active jobs that ran past their `ExpireIn` or missed their heartbeat, so they are retried, and deletes jobs past their retention (`Retention`: how long a job may wait to start; `DeleteAfter`: how long a finished job is kept). It runs every `SuperviseInterval` in every started client unless `Supervise` is false, checks each queue at most every `MonitorInterval` for statistics and expiry and every `MaintenanceInterval` for retention, and deletes in batches, each in its own transaction. `abayClient.Supervise(ctx, queues...)` runs a pass on demand, and `abayClient.SuperviseWith` runs one with options for the index rebuild (see Index maintenance below).

### Several instances

**Several instances.** Every instance may run supervision and scheduling. They coordinate through claims in the database (a conditional update on a timestamp column), so no job is failed or deleted twice and each schedule occurrence is sent once. You can turn either off on some instances, for example short-lived ones, with `Supervise: abay.Ptr(false)` or `Schedule: abay.Ptr(false)`.

### Connections

**Connections.** With `ListenNotify` on (the default), each started client holds one dedicated connection for LISTEN, opened outside the pool from the same connection settings, or from `ListenConnString` when it is set. It checks every 10 seconds that it is still listening, and reconnects with backoff when it is not. Turn it off with `ListenNotify: abay.Ptr(false)`; workers then rely on local sends, timers and polling.

### Dead rows

**Dead rows.** Every claim, completion and delete leaves dead rows that autovacuum must clean up, as in any PostgreSQL queue. In an early version of the benchmark below, one fetch and complete at a time on the shared table fell from about 2,000 to 370 jobs a second when earlier runs had filled the same table and deleted their queues, leaving dead rows behind. Keep autovacuum able to keep up (no long-running transactions on the same database) and consider `Partition` for a high-volume queue. The supervisor watches for this: on each pass it compares every job table's dead rows with its autovacuum budget, and warns with `WarningXminHorizon` when a vacuum ran but reclaimed nothing because something holds the transaction horizon back (it names the holder), or with `WarningAutovacuumDisabled` when a table with `autovacuum_enabled = false` keeps growing dead rows. `MonitorVacuum: abay.Ptr(false)` turns the check off.

### Index maintenance

**Index maintenance.** Autovacuum frees the dead rows of a job table but never shrinks a btree, so a job index keeps the size of the largest backlog its queue ever held, and every later vacuum reads all of its pages. The supervisor rebuilds such indexes. As the last step of a pass, at most once per `ReindexInterval` (default a day) across every instance, it reads the catalog statistics of the job indexes and finds the bloated ones: more than 128 pages, fewer than 5 live entries a page (a fresh job index holds 140 to 170), and more than 4 times the pages their live entries need. It rebuilds each with `REINDEX INDEX CONCURRENTLY`, which does not block sends, fetches or settles, after dropping any invalid `_ccnew` index an interrupted rebuild left. A healthy installation never rebuilds anything. On the test database the check took 0.4 ms on a schema with 22 job tables and 252 indexes. `ReindexOptions` changes the thresholds, and an index over `MaxIndexBytes` (default 2 GiB) is left to you.

Each bloated index the pass does not rebuild emits `WarningIndexBloat` once, with the reason: `Reindex` is false, the connected role does not own the index, the index is over `MaxIndexBytes`, or the rebuild failed. `GetReindexCommands` returns the statements to run by hand, for example as the owning role:

(The [Operations page](/run/operations/#index-maintenance) shows a tested example.)

Each statement must run outside a transaction block. `abayClient.SuperviseWith(ctx, abay.SuperviseOptions{ReindexOptions: &abay.ReindexOptions{Force: true}})` rebuilds every job index now, bloated or not, whatever the interval.

### Queue statistics

**Queue statistics.** Each monitor pass, every `MonitorInterval` per queue, counts the queue's jobs and writes the counts to its row: `QueuedCount` (created and retry), split into `DeferredCount`, `BlockedCount` and `ReadyCount`, then `ActiveCount`, `FailedCount` and `TotalCount`. `GetQueue` and `GetQueues` return the counts the last count wrote. `GetQueueStats` returns them with the time they were taken, and counts the queue again first when they are older than an hour, or than the longer of `MonitorInterval` and `SuperviseInterval`:

(The [Operations page](/run/operations/#queue-statistics) shows a tested example.)

`Force: true` recounts counts older than a minute. Only one count runs at a time across all instances; a count that finds another running skips, and `GetQueueStats` then returns the cached counts. A count holds back vacuum while it scans, so when one takes longer than a tenth of `autovacuum_naptime`, counting pauses on every instance for between twice the naptime and an hour, and the supervisor emits `WarningMonitorBackoff`. Expiry and retention go on meanwhile. A queue with more queued jobs than its `WarningQueueSize` (default `Config.WarningQueueSize`, 10000) emits `WarningQueueBacklog`, and a paused queue that holds jobs emits `WarningQueuePaused`.

### Statistics history

**Statistics history.** Set `PersistQueueStats: true` to keep a history. Each count then also measures throughput over the window since the queue's previous count: `CreatedDelta`, `CompletedDelta` and `FailedDelta` (jobs created, completed and failed for good), `DeltaSeconds` (how long the window is), `WaitBins` and `RunBins` (how long the finished jobs waited and ran, as histograms of 48 log-spaced slots) and `ReadyOldestSeconds` (how long the oldest ready job has waited). `GetQueue` returns the latest of these. Each count also stores a snapshot of the queue's row in the `queue_stats` table, one partition per UTC day, and the supervisor drops a day's partition once it is more than `QueueStatRetentionDays` (default 7) days old. With the option on, `GetQueueStats` returns that history, newest first:

(The [Operations page](/run/operations/#statistics-history) shows a tested example.)

`From`, `To` and `Limit` (default 1000) bound the snapshots. `Bucket` (a whole number of seconds) or `MaxDataPoints` downsamples them into buckets aligned to the Unix epoch, with counts collapsed by `Aggregate` and deltas summed. A window ends 10 seconds behind its count, so a job committed a little late still lands in it, and a job committed later than that is added to its snapshot by a later count for up to an hour (or the queue's `DeleteAfter` or `Retention`, if shorter): recent snapshots can rise, never fall. Rates are delta over `DeltaSeconds`, since counts are not evenly spaced. The throughput fields are nil wherever no count measured them, including every result while the option is off on the calling client. `abay.Percentile` and `abay.AddBins` read a percentile over several snapshots or queues. Turn the option on for the instances that supervise and for the ones that read the history. The throughput part of a count costs more than the rest: on the test database, a count of two queues with 101,000 jobs took 38 ms with it and 11 ms without, when every job fell in the window.

### Instances

**Instances.** Each started client records itself in the schema's instance registry: a row written at `Start`, refreshed every `InstanceHeartbeat` (default 30s), and marked stopped by `Stop`. The row says who the client is (`InstanceName`, host, pid, abay and Go versions), what it runs (`Supervise`, `Schedule` and the rest of its settings, and one entry per `Work` call with the jobs in hand and when it last fetched), its pool counts and its Go runtime figures (CPU, resident and heap memory, goroutines, scheduling latency). `GetInstances` lists every instance on the schema, oldest first:

(The [Operations page](/run/operations/#instances) shows a tested example.)

A crashed process never marks its row stopped: `Live` turns false once it has missed three heartbeats, and `CrashRestarts` counts the lives in a row on the same name and host that ended that way. Call `Stop` on `SIGTERM` so a deploy reads as stopped rather than crashed. The supervise pass deletes rows whose heartbeat has not moved for 7 days and keeps the 1,000 newest dead rows; a registering client keeps the 20 newest dead rows of its name (of its host when it has no name). On a pool abay opens, its connections carry `application_name` `abay:` and the first 8 characters of `abayClient.InstanceID()`, so `pg_stat_activity` joins to the row, unless the connection string or `PGAPPNAME` names them. A `Pool` you pass keeps its own name. Set `RegisterInstance: abay.Ptr(false)` for short-lived processes. On the test database a heartbeat takes 0.1 to 0.3 ms and listing 1,000 instances 18 to 30 ms.

### Monitoring

**Monitoring.** Use `GetQueueStats` or `GetQueue` for counts, `GetInstances` for the running clients, `WipData` for the workers of this process, `FindJobs`, `GetJob`, or SQL on the job table to inspect jobs, `OnError` and `OnWarning` to see background trouble, and `GetWarnings` for past warnings when `PersistWarnings` is set (see [Errors and warnings](/reference/errors/)).

### PgBouncer

The pool modes and their settings are in the table on the [Operations page](/run/operations/#pgbouncer).

abay keeps no session state on its pool. Its timeouts are `SET LOCAL`, its advisory locks are transaction-scoped, and `Leader` holds a lease row rather than a session lock. `REINDEX INDEX CONCURRENTLY` runs as a single statement outside a transaction, which both session and transaction mode allow. In session mode each client connection holds a server connection, so `default_pool_size` must cover every client's `pool_max_conns` plus one LISTEN connection per client.

In transaction mode:

- **LISTEN.** Set `ListenConnString` to the same database reached directly, or through a session-mode pool. Without it, LISTEN through the pooler succeeds but no notification arrives. The listener's check can still pass, so workers on notify queues poll only every `NotifyPollingInterval`: measured pickups took 8 to 27 seconds instead of 2 to 8 ms with a direct LISTEN connection. `ListenNotify: abay.Ptr(false)` is the other choice, and workers then poll every `PollingInterval`.
- **Prepared statements.** pgx prepares and caches named statements by default. PgBouncer 1.21 and later keeps them working in transaction mode while `max_prepared_statements` is above 0 (200 by default in 1.26.1). With `max_prepared_statements = 0` they fail with `prepared statement ... already exists` (SQLSTATE 42P05). Then set `default_query_exec_mode=cache_describe` in the connection string, which uses unnamed statements.
- **Statements that fail to parse.** With named statements, a statement the server rejects while parsing (a missing table, a missing privilege) breaks it on that connection. Its next run there fails with `FATAL: prepared statement name is already in use` (SQLSTATE 08P01), and pgx closes the connection. `cache_describe` avoids this.
- **application_name.** PgBouncer sets each client's `application_name` on the server connection for each transaction, so the registry records the right name. An idle server connection keeps the name of its last client in `pg_stat_activity`, so joining `GetInstances` to `pg_stat_activity` by name is approximate.
- **Your own session settings.** A session-level setting, such as `SET ROLE` in an `AfterConnect` hook, stays on the server connection and reaches other clients. PgBouncer also refuses startup parameters it does not track, such as `default_transaction_isolation` in the URL; set those on the role with `ALTER ROLE ... SET` instead.
