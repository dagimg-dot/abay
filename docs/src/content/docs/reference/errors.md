---
title: "Errors and warnings"
description: "Every error sentinel and warning type abay returns or emits, with what to do about each."
---

## Errors

Errors returned by abay wrap these sentinels. Test them with `errors.Is`.

| Error | Meaning and what to do |
|---|---|
| `ErrInvalidConfig` | `New` rejected the `Config`. Fix the configuration; `Start` never retries it. |
| `ErrInvalidArgument` | A method rejected an argument, such as a queue name or an option out of range. Fix the call. |
| `ErrNotStarted` | The method needs a started client: call `Start` first, or do not call it after `Stop`. |
| `ErrQueueNotFound` | The queue, or a dead letter queue it names, does not exist. Create it with `CreateQueue`. |
| `ErrQueueInUse` | `DeleteQueue` refused a queue that another queue or job names as its dead letter queue. Change or delete those first. |
| `ErrQueueBusy` | `DeleteQueue` could not lock a partitioned queue's table within about three seconds. The queue is left in place; try again. |
| `ErrNotSettled` | A fenced `Complete`, `Fail`, `Cancel`, `Touch` or `DeleteJob` settled fewer jobs than given: they expired or were claimed again. The result lists the jobs settled; `errors.As` with `*abay.NotSettledError` gives the missing ids. Roll back your transaction if it depends on them. |
| `ErrFlowRefused` | A queue refused a job of a `Flow` (its policy, a throttle slot or an existing id), so `Flow` created nothing. Change the jobs, or wait for the job holding the slot. |
| `ErrNotSupported` | The feature is not implemented. No call returns it at present; it is kept for code that checks for it. |
| `ErrLeaseLost` | Cause of a `Leader` function's context when this instance lost the lease. Stop the current run. |
| `ErrHandlersRunning` | `Stop` cancelled handlers that had not returned `StopHandlerWait` later. Their jobs were failed and everything else was stopped; `errors.As` with `*abay.HandlersRunningError` gives the count and the queues. Make the handlers return when their context is done. |
| `ErrSchemaNotInstalled` | `Start` with `Migrate` false found no abay schema. Install it with a client that may migrate. |
| `ErrSchemaTooOld` | The schema is older than this release and was not upgraded. Start with `Migrate` on. |
| `ErrSchemaTooNew` | The schema was installed by a newer abay release, or by pg-boss. Use that release or another schema. |
| `ErrSchemaCaseVariant` | Another schema whose name differs only by case holds abay. Check `Schema`, or set `AllowSchemaCaseVariant`. |

## Payloads that do not decode

A `TypedQueue` describes a payload that does not decode into its type with a `*abay.DecodeError`, which holds the queue, the type, the job as read and the `encoding/json` error. Its workers and `Fetch` fail that job for good, with the error as its output, and its reads set it on the job's `DecodeErr`; see [Typed queues](/guides/typed-queues/).

## Why a handler's context ended

A handler's context is cancelled with one of these causes, read with `context.Cause(ctx)`: `ErrHandlerTimeout` (the batch ran past its `ExpireIn`), `ErrClaimLost` (a heartbeat found the job no longer held), `ErrShutdown` (`Stop` ran out of time).

## Transient errors

`abay.IsTransient(err)` reports whether an error is a failure that clears up on its own: a lost or refused connection, a server shutdown, a deadlock or a serialization failure. Retrying the same call later is reasonable for those. Background errors reach `OnError` as `*abay.OpError`, which names the operation and the queue and has a `Transient` field; no background loop stops on an error.

## A call cut short by its context

When a call's context ends while its statement runs, the call returns the context's error at once, and pgx asks the server to cancel the statement in the background.

- **The outcome is unknown.** The cancel lands a few milliseconds later, and until then the server can still finish the statement and commit it. So a `Send` that returned `context.DeadlineExceeded` may have created its job, and a `Complete` may have completed it.
- **Treat it as after a lost connection:** check, or repeat the call in a way that is safe to repeat (an `ID` or a singleton key on `Send`; settles are fenced to the attempt).
- **How likely it is depends on pgx's query exec mode.** With `exec` or `simple_protocol`, and with a statement already prepared on that connection, the server holds the whole statement, so one that was waiting on a lock runs as soon as the lock goes.
- **abay retries only where it is safe.** It runs a statement again on its own only after a deadlock or a serialization failure, where the server rolled it back, and settles again only fenced.

## Warnings

Warnings reach `OnWarning` as `abay.Warning` with a `Type` (one of the `Warning*` constants), a message and data. The data of `WarningHandlerOverrun`, `WarningListenNotifyUnavailable` and the `WarningXminHorizon` that says the check is disabled carry `instance`, the client's `InstanceID()`, as pg-boss's do. The package documentation lists each type's data keys.

### Runtime warnings

| Warning | When | What to do |
|---|---|---|
| `WarningStartRetry` | A `Start` attempt failed and attempts are left (`StartAttempts`). | Usually nothing: `Start` tries again. If it repeats, check that the database is reachable. |
| `WarningJobIndexes` | `Start` found job indexes missing or not valid yet, for example while one is still being built concurrently. `Start` carries on. | Wait for the build to finish. If an index stays invalid, rebuild it. |
| `WarningSlowQuery` | A supervisor statement took longer than `SlowQueryWarning`. | Look at the database's load, and at large or bloated job tables. |
| `WarningClockSkew` | This instance's clock and the database's differ by a minute or more. Scheduling still runs on database time. | Fix the host's time sync. |
| `WarningInvalidSchedule` | A stored schedule cannot be evaluated, a missed RRULE occurrence could not be caught up, or a schedule's jobs could not be sent. Once per schedule. | Check the schedule's queue exists, and set the schedule again with `Schedule`, or remove it with `Unschedule`. |
| `WarningHandlerOverrun` | A handler is still running after its timeout: its jobs were failed and its context cancelled. The worker fetches nothing until it returns. | Make the handler return when its context is done, or raise the queue's `ExpireIn`. |
| `WarningJobNotSettled` | A worker's `Complete` or `Fail` settled fewer jobs than it held: they expired, were claimed again or were settled elsewhere while the handler ran. Jobs the handler settled itself, with its own `ctx`, do not count. | Usually the handler outran `ExpireIn` or its heartbeat. Raise `ExpireIn`, or set `Heartbeat`. |
| `WarningWorkerQueueDeleted` | A worker stopped because its queue no longer exists. | Create the queue and call `WorkJob` or `Work` again, or drop the worker. |
| `WarningListenNotifyUnavailable` | The LISTEN connection could not be opened or was lost. Workers poll until it is back. | Check the connection. Behind PgBouncer in transaction mode, set `ListenConnString`. |

### Supervisor warnings

| Warning | When | How often | What to do |
|---|---|---|---|
| `WarningQueueBacklog` | A count found more queued (created and retry) jobs than the queue's `WarningQueueSize`, or `Config.WarningQueueSize` when that is 0. | On every count while it lasts. | Add workers or `LocalConcurrency`, look for failing handlers, or raise the threshold. |
| `WarningQueuePaused` | A monitor pass found a paused queue that holds queued jobs. | At most once an hour per queue and client, and at once when the queue is paused again. | `ResumeQueue`, unless the pause is meant. |
| `WarningMonitorBackoff` | A pass's counts took longer than a tenth of `autovacuum_naptime`, so counting pauses until `backoffUntil`. | Each time a pass sets the pause. | Usually nothing. If it repeats, look for large or bloated job tables. |
| `WarningXminHorizon` | A job table is over its autovacuum budget, a vacuum ran and reclaimed nothing, and something holds the transaction horizon back. The data names the holder; `self` is true when it is this client's own connection or another registered abay instance's. | Once until no table is over budget, then again. Once only, with `error` in the data, when the role can read none of the places a holder can be. | End the holder: a long transaction, a session idle in a transaction, a replication slot or a prepared transaction. |
| `WarningAutovacuumDisabled` | A job table with `autovacuum_enabled = false` is over its autovacuum budget and its dead rows grew with no vacuum. | Once until no such table is over budget, then again. | Turn autovacuum back on for the table, or vacuum it yourself. |
| `WarningIndexBloat` | A job index is bloated and the pass did not rebuild it. The message names the reason. | Once per index while it stays bloated, then again if it bloats again. | Turn `Reindex` on, let the role own the index, or run the statements `GetReindexCommands` lists. |

## Warning history

With `PersistWarnings: true`, abay also writes each warning to the schema's `warning` table, with its type, message, data as JSON and the time. `GetWarnings` reads them newest first, optionally of one type, and pages with `After`:

```go
warnings, err := abayClient.GetWarnings(ctx, abay.GetWarningsOptions{Type: abay.WarningSlowQuery, Limit: 20})
if err != nil {
	return err
}
for _, w := range warnings {
	log.Printf("%s %s: %s %v", w.CreatedOn.Format(time.RFC3339), w.Type, w.Message, w.Data)
}
next, err := abayClient.GetWarnings(ctx, abay.GetWarningsOptions{Type: abay.WarningSlowQuery, Limit: 20, After: warnings[len(warnings)-1].ID})
```

- **What is written.** Every type except `WarningStartRetry` and `WarningJobIndexes`, which describe a start and would repeat on every restart.
- **When.** Right after `OnWarning`, on abay's own pool, never in your transaction. Most writes run in the code that warned. The LISTEN connection's warnings and the counted rows below are written in the background, so a slow database never stalls the listener or a worker. `Stop` waits for writes in flight.
- **Failures.** A write gives up after 5 seconds. A failed or timed-out write goes to `OnError` (op `persist warning`) and never fails the code that warned.
- **Frequent warnings are counted.** `WarningHandlerOverrun` and `WarningJobNotSettled` can fire on every batch, so a queue's first one is written at once, the rest are counted, and one row an hour carries `count`, `since`, `until` and up to 10 `jobs` while they continue. `Stop` writes the count so far.
- **Retention.** Each supervise pass deletes the warnings older than `WarningRetentionDays` (default 365). `GetWarnings` reads the table whether or not this client writes to it.
- **Cost.** On the test database a write takes 0.04 to 0.14 ms, and on a table of 100,000 warnings (65 MB) `GetWarnings` takes 0.1 to 0.6 ms for 20 rows of any page and 3 to 7 ms for the default 1,000.
