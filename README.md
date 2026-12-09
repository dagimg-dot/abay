# abay

abay is a job queue for Go that stores its queues and jobs in PostgreSQL. You send a job (a JSON payload for a named queue), and workers in any of your processes fetch it, run your handler, and mark it completed or failed. Failed jobs are retried, and jobs that keep failing can go to a dead letter queue. There is no broker and no extra service: everything is rows in one PostgreSQL schema, so a job can be written in the same transaction as the business data it belongs to.

abay is for durable background work at low to moderate volume: emails, webhooks, exports, scheduled tasks, follow-up work after a write. It is not a message broker and not built for sustained high throughput; for that, use a broker such as NATS JetStream, Kafka or SQS.

The design and SQL are derived from the Node.js library [pg-boss](https://github.com/timgit/pg-boss) (see [Credits](#credits)). abay is a standalone Go library: it does not share a database with pg-boss and cannot read a pg-boss schema.

abay is pre-release. See [Status](#status).

## Contents

- [Requirements and install](#requirements-and-install)
- [Quick start](#quick-start)
- [Core concepts](#core-concepts)
- [Group concurrency](#group-concurrency)
- [Scheduling](#scheduling)
- [Pub/sub](#pubsub)
- [Updating and upserting jobs](#updating-and-upserting-jobs)
- [Flows](#flows)
- [Creating jobs from SQL](#creating-jobs-from-sql)
- [Delivery guarantees](#delivery-guarantees)
- [Latency](#latency)
- [Operations](#operations)
- [Configuration reference](#configuration-reference)
- [Errors and warnings](#errors-and-warnings)
- [Benchmark](#benchmark)
- [How it compares](#how-it-compares)
- [Status](#status)
- [Development](#development)
- [Credits](#credits)
- [License](#license)

## Requirements and install

- Go 1.25 or later.
- PostgreSQL 13 to 18. The test suite passes on each of them, and CI runs it on each.
- No PostgreSQL extension is needed, so managed services such as Amazon RDS work.
- The only dependency is [pgx v5](https://github.com/jackc/pgx).

```sh
go get github.com/dagimg-dot/abay
```

On first `Start`, abay creates the schema `abay` (or the one you configure) with its tables and functions. The database role needs permission to create a schema. Otherwise create the schema beforehand, let the role create tables in it, and set `CreateSchema` to false (see the [configuration reference](#configuration-reference)).

## Quick start

This program connects, starts abay, creates a queue, starts a worker, sends one job, and stops cleanly on Ctrl-C or SIGTERM. Run it with `DATABASE_URL` set to a PostgreSQL connection string.

<!-- program: example_quickstart_test.go -->
```go
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/dagimg-dot/abay"
)

func main() {
	// ctx is cancelled on Ctrl-C (SIGINT) or SIGTERM.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// For example postgres://user:password@localhost:5432/app
	cfg := abay.Config{ConnString: os.Getenv("DATABASE_URL")}
	if err := run(ctx, cfg); err != nil {
		log.Fatal(err)
	}
}

// welcome is the job's payload. It is stored as JSON.
type welcome struct {
	Email string `json:"email"`
}

func run(ctx context.Context, cfg abay.Config) error {
	abayClient, err := abay.New(cfg)
	if err != nil {
		return err
	}
	// Start connects, installs the schema on first use and starts the background work.
	if err := abayClient.Start(ctx); err != nil {
		return err
	}
	defer func() {
		// ctx is already cancelled here. Stop with a fresh context that outlasts
		// Config.StopTimeout (30s by default), so running handlers get that long to finish.
		stopCtx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
		defer cancel()
		if err := abayClient.Stop(stopCtx); err != nil {
			log.Print(err)
		}
	}()

	// Creating a queue that exists already does nothing.
	if err := abayClient.CreateQueue(ctx, "welcome-email", abay.QueueOptions{}); err != nil {
		return err
	}

	// A job can run more than once, so the handler must be safe to repeat.
	_, err = abayClient.WorkJob(ctx, "welcome-email", func(ctx context.Context, job *abay.Job) error {
		var w welcome
		if err := job.Unmarshal(&w); err != nil {
			return err
		}
		fmt.Println("sending welcome email to", w.Email)
		return nil // nil completes the job; an error fails it and it is retried
	}, abay.WorkOptions{})
	if err != nil {
		return err
	}

	if _, err := abayClient.Send(ctx, "welcome-email", welcome{Email: "ada@example.com"}, abay.SendOptions{}); err != nil {
		return err
	}

	<-ctx.Done() // work until a signal arrives
	return nil
}
```

The same program is kept in [`example_quickstart_test.go`](example_quickstart_test.go), where the test suite runs it against a real database, and a test checks that this block matches it. More examples, each run by the test suite, are in the `example_*_test.go` files and on the package documentation.

A `Client` is safe for concurrent use. Create one per process and share it. Every method takes a `context.Context` first, and durations are `time.Duration`. Optional settings whose unset state differs from their zero value are pointers; `abay.Ptr(v)` makes one, for example `RetryLimit: abay.Ptr(0)`.

## Core concepts

### Queues and policies

A queue must be created before jobs are sent to it. `CreateQueue` on an existing queue does nothing; `UpdateQueue` changes its settings for jobs sent afterwards. Queue names may hold letters, digits, underscores, hyphens, periods and slashes.

```go
err := abayClient.CreateQueue(ctx, "invoice.render", abay.QueueOptions{
	Policy:     abay.PolicyStandard,
	RetryLimit: abay.Ptr(5),
	RetryDelay: 10 * time.Second,
	ExpireIn:   5 * time.Minute,
	Notify:     true,
})
```

A queue's policy decides which jobs may exist side by side for the same singleton key (`SendOptions.SingletonKey`). Each policy is a unique partial index in the database, so it holds across every process. A send the policy refuses is dropped: `Send` returns an empty id and a nil error. The policy and `Partition` cannot change after the queue is created.

| Policy | Meaning |
|---|---|
| `PolicyStandard` | No limit. The default. |
| `PolicyShort` | At most one waiting (created) job per key. |
| `PolicySingleton` | At most one active job per key. |
| `PolicyStately` | At most one job per key in each of the created, retry and active states. |
| `PolicyExclusive` | At most one job per key across the created, retry and active states. |
| `PolicyKeyStrictFIFO` | The jobs of each key run one at a time, in creation order. A key is blocked while one of its jobs is active, waiting for a retry, or failed. Every job needs a singleton key. |

Jobs without a singleton key all count as one key, so a `PolicyShort` queue holds at most one waiting job without a key. `PolicyKeyStrictFIFO` queues refuse jobs without a key.

`Partition: true` gives a queue its own job table instead of the shared `job_common` table. Deleting such a queue drops its table. Every duration on a queue or job is stored in whole seconds and must be a whole number of seconds.

### Sending

`Send` returns the new job's id. The payload is any value `encoding/json` can marshal.

```go
id, err := abayClient.Send(ctx, "invoice.render", invoice{ID: 1001}, abay.SendOptions{
	Priority:     10,               // higher is fetched first; default 0
	StartAfter:   30 * time.Second, // or StartAt: a time.Time
	SingletonKey: "invoice-1001",   // the key the queue's policy applies to
	RetryLimit:   abay.Ptr(3),      // unset options inherit the queue's settings
})
if err != nil {
	return err
}
if id == "" {
	// The queue's policy, a throttle slot or an existing id refused the job.
}
```

Shorthands for common options:

```go
abayClient.SendAfter(ctx, "reminder", data, time.Hour, abay.SendOptions{})
abayClient.SendAt(ctx, "reminder", data, tomorrow9am, abay.SendOptions{})

// At most one job per key in each one-minute slot (slots are aligned to the Unix epoch).
abayClient.SendThrottled(ctx, "reindex", data, time.Minute, "account-42", abay.SendOptions{})

// As SendThrottled, but a job refused by the current slot goes into the next one, deferred to its
// start. It returns "" only when both slots are taken.
abayClient.SendDebounced(ctx, "reindex", data, time.Minute, "account-42", abay.SendOptions{})
```

`Insert` sends many jobs in one statement and returns the ids of those inserted. Jobs a policy refuses are skipped, so the ids can be fewer than the jobs and are not in their order.

```go
ids, err := abayClient.Insert(ctx, "thumbnails", []abay.JobInsert{
	{Data: image{ID: 1}},
	{Data: image{ID: 2}, Priority: 5},
}, abay.InsertOptions{})
```

**Sending inside your own transaction.** Pass a `pgx.Tx` (or any `abay.DB`: `*pgxpool.Pool`, `*pgx.Conn`, `pgx.Tx`) as `SendOptions.DB`. The job then exists only if your transaction commits, and it is never visible to workers before the data it refers to. abay never begins, commits or rolls back your transaction.

```go
tx, err := pool.Begin(ctx)
if err != nil {
	return err
}
defer tx.Rollback(ctx)

if _, err := tx.Exec(ctx, `INSERT INTO invoices (id, total) VALUES ($1, $2)`, 1001, 4200); err != nil {
	return err
}
if _, err := abayClient.Send(ctx, "invoice.email", invoice{ID: 1001}, abay.SendOptions{DB: tx}); err != nil {
	return err
}
return tx.Commit(ctx)
```

`Insert`, `Fetch`, `Complete`, `Fail`, `Schedule` and the other data methods take the same `DB` option. A job sent in your transaction does not wake this process's workers directly, because abay cannot see when you commit; on a queue with `Notify` set, the NOTIFY sent at commit wakes them (see [Latency](#latency)).

**Deadlocks in your transaction.** On a queue with a policy other than `PolicyStandard`, every job takes an entry in the policy's unique index, and an entry not yet committed makes another writer of the same key wait. So two transactions that each send, `Insert` or `Fetch` jobs of several singleton keys can wait on each other's keys, and PostgreSQL ends one of them with a deadlock error (SQLSTATE `40P01`, `abay.IsTransient` is true). On abay's own pool `Send`, `Insert`, `Flow` and `Fetch` run again by themselves, since the aborted statement changed nothing. In your transaction abay cannot: the deadlock aborted the whole transaction, so the call returns the error and you roll back and run the transaction again. Two ways to make it rare: send each transaction's keys in one sorted order (one `Insert` with the jobs sorted by key, or `Send` calls in key order), and keep transactions that write a policy queue short.

### Workers

`Work` starts workers that fetch jobs, call your handler and settle the jobs by what it returns: `nil` completes them, an error fails them, and a panic is recovered and fails them with a `*abay.PanicError`.

```go
// A batch handler: up to BatchSize jobs per call.
id, err := abayClient.Work(ctx, "thumbnails", func(ctx context.Context, jobs []*abay.Job) error {
	for _, job := range jobs {
		var img image
		if err := job.Unmarshal(&img); err != nil {
			return err // fails every job of the batch
		}
		// ...
	}
	return nil // completes every job of the batch
}, abay.WorkOptions{
	BatchSize:        10, // jobs per fetch and per handler call; default 1
	LocalConcurrency: 4,  // worker loops in this process; default 1
})

// A single-job handler.
id, err = abayClient.WorkJob(ctx, "invoice.render", func(ctx context.Context, job *abay.Job) error {
	// Record a result on the completed job.
	return abay.SetOutput(ctx, map[string]string{"pdf": "invoices/1001.pdf"})
}, abay.WorkOptions{})
```

- **Concurrency.** Each of the `LocalConcurrency` workers handles one batch at a time, so at most `LocalConcurrency` handlers of one `Work` call run at once in this process. Every process that calls `Work` adds its own workers; `SELECT ... FOR UPDATE SKIP LOCKED` keeps them from claiming the same job.
- **Handler timeout.** A handler's context ends when the batch has run longer than the largest `ExpireIn` of its jobs (15 minutes by default). The jobs are failed, and `context.Cause(ctx)` is `abay.ErrHandlerTimeout`. A handler that ignores its context keeps its worker from fetching until it returns, and abay emits `WarningHandlerOverrun`.
- **Heartbeats.** On a queue or job with `Heartbeat` set (at least 10 seconds), the worker touches the running jobs every half heartbeat (`WorkOptions.HeartbeatRefresh`). The supervisor fails an active job whose heartbeat is late, so a dead worker is noticed sooner than `ExpireIn`. When a touch finds that a job is no longer held by this worker, that job's context is cancelled with `abay.ErrClaimLost` (`abay.JobContext` gives each job's own context in a batch).
- **Output.** `abay.SetOutput(ctx, v)` stores `v` on the jobs when the handler returns nil. A handler error is stored as the output of a failed job. A JSON object is stored as it is, `null` as no output, and anything else as `{"value": ...}`.
- **Stopping workers.** `OffWork(ctx, queueOrID)` stops the workers of one queue or of one `Work` call and waits until their last batch is settled. `Stop` stops all of them.

### Retries, backoff and dead letter queues

A failed job with retries left moves to the `retry` state and runs again after its retry delay; otherwise it ends `failed`. `RetryLimit` (default 2) counts retries, so a job runs at most `RetryLimit + 1` times. `Job.RetryCount` tells the handler which attempt is running (0 for the first).

```go
err := abayClient.CreateQueue(ctx, "email.dead", abay.QueueOptions{})
err = abayClient.CreateQueue(ctx, "email", abay.QueueOptions{
	RetryLimit:    abay.Ptr(5),
	RetryDelay:    10 * time.Second,           // the delay, or the base of the backoff
	RetryBackoff:  true,                       // exponential delays with jitter
	RetryDelayMax: abay.Ptr(10 * time.Minute), // cap on the backoff delay
	DeadLetter:    "email.dead",               // must already exist
})
```

With `RetryBackoff`, the delay before retry number `c+1` is drawn at random from `[base * 2^c, base * 2^(c+1))` seconds, where `base` is `RetryDelay` (at least one second), capped by `RetryDelayMax`. A job that fails for the last time on a queue with a dead letter queue is copied there as a new job with the same data; the copy's `SourceName`, `SourceID`, `SourceRetryCount` and `SourceOutput` say where it came from (read them with `IncludeMetadata`). `Retry` moves failed jobs back to `retry` by id, and `Resume` brings back cancelled ones.

### Redriving dead letter jobs

Once the cause of the failures is fixed, `Redrive` moves the jobs waiting in a dead letter queue back to the queue each came from (its `SourceName`). Each moved job is a new job with a new id, retry count 0 and no output. It takes that queue's current retry, expiry, retention, deletion, heartbeat, policy and dead letter settings, and keeps its data, priority, singleton key and group. Settings the original `Send` set on the job are not restored. `SourceRootID` still names the job `Send` created, however many trips it has made.

```go
// Move back what is in the dead letter queue now, 500 jobs per call.
opts := abay.RedriveOptions{CreatedBefore: time.Now(), Limit: 500}
for {
	res, err := abayClient.Redrive(ctx, "email.dead", opts)
	if err != nil {
		return err
	}
	if res.Moved+res.Conflicted == 0 {
		break
	}
}
left, err := abayClient.PreviewRedrive(ctx, "email.dead", opts)
// left.Unroutable jobs have no source queue to go back to.
```

- **Filters.** `SourceName`, `Data` (payload containment, as in `FindJobs`), `CreatedBefore` and `IDs` narrow what moves. `Destination` sends every matched job to one queue instead, and is the only way to move a job with no source queue. `Limit` caps one call (default 1000), oldest jobs first.
- **Preview.** `PreviewRedrive` with the same options uses the same matching. It reports the queues the jobs would go to (`Destinations`, with counts) and the jobs a redrive would not move (`Unroutable`: no source queue and no `Destination`, a queue that no longer exists, or no singleton key and a `key_strict_fifo` destination). It reads at most `Limit` jobs of each kind instead of counting them all.
- **What moves.** Only jobs still waiting in the dead letter queue (created, or retry). A job its workers already failed stays.
- **Conflicts.** A job the destination's `short`, `stately` or `exclusive` policy refuses, because a job with the same singleton key is already there or moved earlier in the same call, stays in the dead letter queue as failed. Its `Output` says why (`"reason": "redrive_conflict"`, the constant `abay.RedriveConflictReason`). `Retry` it after the job it collided with has finished, and the next redrive moves it. The result's `Conflicted` counts these. The preview cannot see them ahead of time.
- **Missing keys.** A `key_strict_fifo` destination requires a singleton key. A job without one stays in the dead letter queue as failed, with `"reason": "redrive_key_required"` (`abay.RedriveKeyRequiredReason`), and `Conflicted` counts it. The rest of the call still moves. The preview counts such jobs as `Unroutable`. To move one, `Retry` it and redrive it with a `Destination` of another policy. In pg-boss one such job aborts the whole redrive.
- **Safety.** Redrives running at once on one dead letter queue take different jobs. With `RedriveOptions.DB` the move commits or rolls back with your transaction.
- **Wake-ups.** Workers of the queues that received jobs wake at once (see [Latency](#latency)).

### Manual fetch and settle

Without a worker loop, `Fetch` claims jobs and you settle them with `Complete`, `Fail`, `Cancel` or `DeleteJob` before their `ExpireIn` passes (and `Touch` them within their `Heartbeat`, if they have one).

```go
jobs, err := abayClient.Fetch(ctx, "exports", abay.FetchOptions{BatchSize: 10})
if err != nil {
	return err
}
for _, job := range jobs {
	// ...
}
res, err := abayClient.Complete(ctx, "exports", jobs, nil, abay.CompleteOptions{})
if errors.Is(err, abay.ErrNotSettled) {
	// Some jobs expired or were claimed again since this fetch; res.Settled lists the others.
}
```

**Attempt fencing.** A fetched `*Job` carries the attempt it was fetched at (`RetryCount`). `Complete`, `Fail`, `Cancel`, `Touch` and `DeleteJob` act only on that attempt. If the job expired, failed or was claimed again since, the call changes nothing for that job and returns an error wrapping `ErrNotSettled`, so inside your transaction you can roll back. The `ByID` variants (`CompleteByID`, `FailByID` and so on) act on whatever attempt is current and are not fenced. Fetching or settling inside your transaction works through `FetchOptions.DB` and the `DB` field of the settle options.

## Group concurrency

A group is a set of jobs that may only run a limited number at a time, such as the jobs of one tenant or one account. Put a job in a group with `SendOptions.Group` (from SQL, the `groupId` and `groupTier` keys). Jobs without a group are never limited.

```go
_, err := abayClient.Send(ctx, "reports", report, abay.SendOptions{
	Group: &abay.Group{ID: "tenant-42", Tier: "enterprise"}, // Tier is optional
})

_, err = abayClient.WorkJob(ctx, "reports", renderReport, abay.WorkOptions{
	LocalConcurrency: 10,
	// At most one running job per tenant across every process; three for enterprise tenants.
	GroupConcurrency: &abay.GroupLimit{Default: 1, Tiers: map[string]int{"enterprise": 3}},
})
```

| Option | Limits the jobs of a group running | Counted |
|---|---|---|
| `GroupConcurrency` on `WorkOptions` or `FetchOptions` | across every process | in the database, at each fetch |
| `LocalGroupConcurrency` on `WorkOptions` | in the workers of one `Work` call | in memory, with no extra statement |

- A tier's limit applies to the jobs whose `Group.Tier` it names. Every other job of a group gets `Default`.
- Limits are options of the call, not settings of the queue. Give every worker and fetch on the queue the same limits: a fetch without them ignores groups.
- `GroupConcurrency`: fetches that run at the same moment cannot see each other's claims and can claim past a limit together. Each fetch counts its groups again once its claim has committed and gives the excess back before any handler sees it. A given-back job returns to created without spending an attempt. A `Fetch` inside your own transaction gives back inside it, each restore in a savepoint, so a restore the queue's policy refuses leaves your transaction usable. It cannot keep to the limit exactly, because other fetches do not see its claim until you commit. The limit may exceed `LocalConcurrency`.
- `LocalGroupConcurrency`: each process keeps its own count, so with several processes a group can run more jobs at once than the limit. Each limit must not exceed `LocalConcurrency`. A job claimed past its group's limit goes back before its handler starts. The two options cannot be combined.
- A batch can come back smaller than `BatchSize` while other groups have jobs waiting: a fetch looks at the first `BatchSize` jobs within the limits, in priority order, and keeps as many of each group as it has free slots.
- Completing, failing, cancelling or deleting a job of a group frees its slot and wakes the workers waiting for it (see [Latency](#latency)).

## Scheduling

Schedules are stored in the database. Every started client with `Config.Schedule` (the default) takes part: every `CronMonitorInterval` (30 seconds by default) each instance tries one claim, and the winner sends what is due for the whole deployment and holds a lease until the next claim. Each occurrence is sent at most once, because the statement that inserts its jobs also moves the schedule's cursor. A schedule you store, change or remove takes effect at once on the instance that holds the lease: the statement that writes it also sends a NOTIFY, and that instance reads its schedules again when it arrives (and right away when the write ran on its own pool). Without LISTEN (`ListenNotify` off on the lease holder), or when the notification is lost, the change takes effect at the next claim, up to `CronMonitorInterval` later. A schedule written in your transaction takes effect when it commits. Cron schedules at the default minute precision are evaluated at each claim, so they are sent up to `CronMonitorInterval` after their minute begins, as before.

### Cron

```go
err := abayClient.Schedule(ctx, "digest", "0 7 * * 1-5", digest{Edition: "morning"}, abay.ScheduleOptions{
	Key:      "weekday-morning", // several schedules per queue; default ""
	TimeZone: "Europe/Berlin",   // IANA zone, default UTC; daylight saving is handled as cron does
	Missed:   abay.MissedOnce,   // default MissedSkip
	Job:      abay.SendOptions{Priority: 5},
})
```

- Expressions have 5 fields (minute hour day-of-month month day-of-week) or 6 with seconds first.
- `Precision: abay.PrecisionSecond` evaluates the schedule every second on the lease holder, so a 6-field expression can fire several times a minute. The default, `PrecisionMinute`, sends at most one job per minute.
- `Missed` decides what happens to occurrences that came due while no instance was scheduling: `MissedSkip` sends nothing for them, `MissedOnce` sends one job for all of them.
- `Unschedule` removes a schedule, `GetSchedules` lists them, and `DeleteQueue` removes a queue's schedules with it.

### RRULE

`Schedule` also takes an RFC 5545 recurrence rule, for calendars cron cannot express. abay tells one from a cron expression as pg-boss does: an iCalendar property at the start of a line, or a `FREQ=` part. `GetSchedules` reports it with `Kind` `abay.ScheduleKindRRule` and the rule in `Cron`.

```go
// 17:00 on the last weekday of every month, New York time.
err := abayClient.Schedule(ctx, "invoices", "FREQ=MONTHLY;BYDAY=MO,TU,WE,TH,FR;BYSETPOS=-1;BYHOUR=17;BYMINUTE=0", nil, abay.ScheduleOptions{
	Key:      "month-end",
	TimeZone: "America/New_York",
})

// The recurrence lines of a calendar entry: weekdays at 09:00 Berlin time from September,
// except Christmas Eve, plus one Sunday.
err = abayClient.Schedule(ctx, "standup", strings.Join([]string{
	"DTSTART;TZID=Europe/Berlin:20260901T090000",
	"RRULE:FREQ=WEEKLY;BYDAY=MO,TU,WE,TH,FR",
	"EXDATE;TZID=Europe/Berlin:20261224T090000",
	"RDATE;TZID=Europe/Berlin:20261227T100000",
}, "\n"), nil, abay.ScheduleOptions{Key: "weekdays", Missed: abay.MissedOnce})
```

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

```go
err := abayClient.CreateQueue(ctx, "dispatch.tick", abay.QueueOptions{Policy: abay.PolicyShort, Notify: true})
err = abayClient.ScheduleEvery(ctx, "dispatch.tick", 250*time.Millisecond, nil, abay.ScheduleOptions{})
```

- The floor is 100 ms (`abay.MinScheduleEvery`), and the interval must be a whole number of milliseconds. Each tick is one insert and one cursor update.
- The queue must have `Notify` set. Pickup below a second depends on NOTIFY waking workers; polling alone would add up to a polling interval to every tick.
- The queue must not have `PolicyStandard` unless you set `AllowBacklog`. With `PolicyShort`, if handling a tick takes longer than the interval, the next tick is dropped instead of queued behind it.
- Missed ticks are always skipped. After a pause or a handoff of the claim (up to `CronMonitorInterval`), the schedule resumes from the current occurrence and never sends a backlog.

### Previewing a schedule

`PreviewSchedule` lists the next occurrences of a cron expression or an RRULE, as pg-boss's `previewSchedule` does. It stores nothing and reads no database, so it works before `Start`.

```go
upcoming, err := abayClient.PreviewSchedule("0 7 * * 1-5", abay.PreviewScheduleOptions{
	TimeZone: "Europe/Berlin", // default UTC
	Count:    3,               // default 5, at most abay.PreviewScheduleMaxCount (1000)
})

// A stored schedule, from what GetSchedules reports.
s := schedules[0]
upcoming, err = abayClient.PreviewSchedule(s.Cron, abay.PreviewScheduleOptions{TimeZone: s.TimeZone})
```

- Occurrences are strictly after `From`, oldest first, in UTC. Pass the last one back as `From` for the next page.
- `From` defaults to database time as the client's scheduler reads it: this process's clock plus the skew the scheduler measured. Only a client started with `Config.Schedule` measures the skew. On any other client, and before `Start`, the default is this process's clock. Set `From` when the reference point must be exact.
- The expression and zone are checked as `Schedule` checks them, with the same messages (`ErrInvalidArgument`), so anything it lists can be stored. A finite rule lists what is left of it, possibly nothing.
- A walk that would take more than a second returns an error. Ask for fewer and page with `From`.
- The list describes the expression, not the delivery. A minute-precision schedule sends at most one job per UTC minute, at or shortly after its occurrence. A 6-field expression or a rule that names several instants in one minute lists each of them. Cron expressions are listed as pg-boss lists them, which differs from what is sent on the nights the clocks change. In New York, when they go back, a run such as `*/30 0-3 * * *` is listed in the first copy of the repeated hour only, and sent in both. When they go forward, `30 2 * * *` is listed at 03:30, and nothing is sent.
- `PreviewScheduleEvery` lists an interval schedule's ticks: the multiples of the interval since the Unix epoch (abay addition).

### Leader

`Leader` runs a function in process, every interval, on whichever started client holds a named lease. It creates no jobs.

```go
l, err := abayClient.Leader(ctx, "dispatcher", 20*time.Millisecond, func(ctx context.Context) error {
	return dispatchOnce(ctx) // re-read current state and act on it
}, abay.LeaderOptions{})
if err != nil {
	return err
}
defer l.Stop(context.Background())
```

The lease lasts `LeaseTTL` (5 seconds by default) and is renewed every third of that, so the database sees about one write every 1.7 seconds however short the interval. Runs never overlap, and skipped ticks are not replayed. A holder that cannot renew steps down by its own clock before another instance can take over, and cancels the running function's context with cause `abay.ErrLeaseLost`. Failover after a crash takes up to `LeaseTTL`; a clean `Stop` hands over within a third of it. A rare overlapping run on two instances is still possible (for example after a long process pause), so the function must tolerate it. Errors and panics from the function go to `OnError` and do not end leadership.

### Which one to use

| You need | Use |
|---|---|
| Work at fixed wall-clock times (daily, hourly, weekdays at 07:00), in a time zone | `Schedule` (cron) |
| A calendar cron cannot express (the last weekday of the month, every other Tuesday, with exceptions) | `Schedule` (RRULE) |
| A durable job every N seconds or milliseconds, retried on failure and visible in the job table | `ScheduleEvery` |
| An in-process loop on one instance, where a skipped tick is harmless, or an interval below 100 ms | `Leader` |

## Pub/sub

`Subscribe` stores that a queue receives a job whenever an event is published. `Publish` sends one job to every queue subscribed to the event.

```go
for _, queue := range []string{"email.welcome", "crm.sync"} {
	if err := abayClient.Subscribe(ctx, "user.signed-up", queue, abay.SubscribeOptions{}); err != nil {
		return err
	}
}

res, err := abayClient.Publish(ctx, "user.signed-up", signup{UserID: 7}, abay.SendOptions{SingletonKey: "user-7"})
if err != nil {
	return err
}
for _, job := range res.Jobs {
	// job.Queue received the job job.ID.
}
// res.Dropped names the queues whose policy, a throttle slot or an existing id refused the job.
```

- **Each queue as `Send` would.** The job takes each queue's settings, policy and dead letter queue. The `SendOptions` apply to every queue; `ID`, when set, is the job's id in each of them. A queue that drops the job does not stop the others from getting it.
- **One statement.** The jobs for all subscribed queues are created by one statement, so they commit together or not at all. With `SendOptions.DB` they commit with your transaction. pg-boss sends to each queue separately; this is an abay addition.
- **No subscribers.** Publishing an event no queue subscribes to is not an error. The result is empty.
- **`PolicyKeyStrictFIFO` queues** need a `SingletonKey`. When one is subscribed and the key is unset, `Publish` creates no job in any queue and returns an error wrapping `ErrInvalidArgument`.
- **Managing subscriptions.** Subscribing again is not an error. `Unsubscribe` removes one subscription, and `DeleteQueue` removes a queue's subscriptions with it. `GetSubscriptions` lists them in event and queue order, filtered by `Event` and paged with `Limit` and `After`. All of them take a `DB` option.
- **Wake-ups.** Workers of the queues that received a job wake at once (see [Latency](#latency)).
- **From SQL.** `abay.publish` does the same from a trigger or any client (see [Creating jobs from SQL](#creating-jobs-from-sql)).

## Updating and upserting jobs

`Update` edits jobs that are still queued. `Upsert` edits them too, and inserts a job when none is queued.

```go
// Keep one queued job per article, carrying the latest body.
res, err := abayClient.Upsert(ctx, "article.publish", article{ID: 42, Body: body}, abay.UpdateOptions{
	SingletonKey: "article-42",
})
if err != nil {
	return err
}
// res.Inserted is 1 for the first call; later calls edit that job and report res.Updated.

// Change one option of a job and keep its payload.
_, err = abayClient.Update(ctx, "article.publish", nil, abay.UpdateOptions{ID: id, Priority: abay.Ptr(5)})
```

- **Which jobs.** Set exactly one of `ID` and `SingletonKey`. Several queued jobs can share a key, for example on a `PolicyStandard` queue or under throttling. `Match` picks among them by creation time: `MatchNewest` (the default), `MatchOldest` or `MatchAll`.
- **Only queued jobs.** A job in state `created` or `retry` can be edited. A job already fetched, or finished, is not, and `Update` then returns an empty result, not an error. `Update` never inserts.
- **Partial edit.** Only the fields you set change: `Priority`, `StartAfter` or `StartAt`, `Group`, `DeadLetter`, `RetryLimit`, `RetryDelay`, `RetryBackoff`, `RetryDelayMax`, `ExpireIn`, `Retention`, `DeleteAfter` and `Heartbeat`. The job's id, state, singleton key and throttle slot never change. `StartAfter: abay.Ptr(time.Duration(0))` makes a deferred job due now. Moving the start time moves the retention deadline with it. `Heartbeat: abay.Ptr(time.Duration(0))` turns heartbeats off, and `DeadLetter: abay.Ptr("")` clears the dead letter queue. `ClearRetryDelayMax: true` removes the backoff cap, since `RetryDelayMax: abay.Ptr(time.Duration(0))` is a cap of 0.
- **The payload.** `nil` keeps it. Any other value replaces it whole; it is never merged into the stored JSON. A value that marshals to JSON `null`, such as `json.RawMessage("null")`, clears it.
- **Upsert and concurrency.** `Upsert` updates; if nothing matched it inserts; if the queue refused that insert it updates again (pg-boss #942). Concurrent `Upsert` calls with one `SingletonKey` agree on one job on every policy: one inserts and the others edit that job. This holds between upserts only. A `Send` with the same key still adds a job wherever the policy allows. On a `PolicyKeyStrictFIFO` queue `Upsert` needs `SingletonKey`.
- **Transactions.** With `UpdateOptions.DB` the change commits with your transaction. An `Upsert` that meets another transaction's new job of the key waits for it and then edits that job, and your transaction stays usable. Under `REPEATABLE READ` or `SERIALIZABLE` it fails with SQLSTATE `40001` instead, for you to retry. On abay's own pool `Upsert` runs in one transaction and retries a `40001` itself, three attempts in all.
- **Wake-ups.** An `Upsert` that inserts wakes workers as `Send` does. An edit that leaves a job due now wakes them too, and an edit that defers a job sets their next-due timer (see [Latency](#latency)).
- **From SQL.** `abay.upsert` does the same from a trigger or any client (see [Creating jobs from SQL](#creating-jobs-from-sql)).

## Flows

`Flow` creates jobs and the dependencies between them in one transaction. A job with parents is created blocked. It runs once every parent has completed.

```go
ids, err := abayClient.Flow(ctx, []abay.FlowJob{
	{Key: "extract-a", Queue: "extract", Data: file{Name: "1.csv"}},
	{Key: "extract-b", Queue: "extract", Data: file{Name: "2.csv"}},
	{Key: "load", Queue: "load", Data: report{Output: "report.csv"}, DependsOn: []string{"extract-a", "extract-b"}},
}, abay.FlowOptions{})
if err != nil {
	return err
}
// ids["load"] is the id of the load job. It waits for both extract jobs.
```

- **Each job as `Insert` would.** Each job names its own queue, payload and options. `Key` names it within the call; `DependsOn` lists the keys of its parents in the call, in any order. The result maps each key to the job's id.
- **Parents that already exist.** `DependsOnJobs` names jobs created earlier, by queue and id. Each must exist. One that has completed, and whose completion was passed on, counts as done. pg-boss takes parents from the same call only; this is an abay addition.
- **Checked before anything is written.** An empty key, a duplicate key, a `DependsOn` key that names no job of the call, a cycle (the error names it), a flow without any dependency, or a parent in `DependsOnJobs` that does not exist: each is `ErrInvalidArgument`. A queue that does not exist is `ErrQueueNotFound`.
- **All or nothing.** A queue that refuses a job (its policy, a throttle slot, or an existing job with the same `ID`) makes `Flow` create nothing. The error wraps `ErrFlowRefused`. With `FlowOptions.DB` the flow commits with your transaction. It runs in a savepoint, so a refused flow leaves your transaction usable.
- **Release.** The flow resolver passes a completed parent on to its children. A child whose last parent completed is unblocked. It can run from then on, or at its own start time if that is later. Completing a parent on abay's own pool starts a pass in this process at once. The complete statement also sends a NOTIFY that starts one in every listening client, so a released child usually starts within milliseconds (see [Latency](#latency)). Every `FlowInterval` (5 seconds by default) one instance wins a claim and runs a pass over every queue. That pass is the backstop for a lost notification. When a client's LISTEN connection reconnects, the client runs a pass over every queue, for the notifications it missed. A starting client runs one too, once its resolver is up, for the notifications that arrived before it. `ResolveFlow` runs a pass now.
- **Parents that do not complete.** A parent that fails for good, is cancelled or is deleted never releases its children, as in pg-boss. They stay blocked until you cancel, delete or complete them (`CompleteOptions.IncludeQueued`). A parent that is retried, resumed or redriven from a dead letter queue releases them once it completes.
- **Blocked jobs.** No fetch or worker takes a blocked job. `Update` and `Upsert` can edit it; it stays blocked. Its retention deadline is set when it is created and does not move at release. A child still blocked at that deadline is deleted by the supervisor, as any queued job would be.
- **Reading the graph.** `GetDependencies` lists a job's parents and `GetDependents` its children, in queue and id order, paged with `Limit` and `After`. The supervisor removes the rows of deleted jobs.
- **Several instances.** Resolver passes are safe on several instances at once: each locks the parents it passes on and skips those another pass holds. Turn the resolver off on some instances with `ResolveFlows: abay.Ptr(false)`.
- **No SQL function.** Flows are created from Go only. `abay.send` and the other functions create single jobs.

## Creating jobs from SQL

Every abay schema has functions that create jobs with the same statements `Send`, `Insert`, `Publish` and `Upsert` run. A trigger, a `pg_cron` entry, `psql`, or a service in another language can use them to enqueue in its own transaction. Use them rather than inserting into the job table: they copy the queue's policy onto the job, inherit the queue's settings, compute throttle slots, skip a job a policy refuses instead of failing the transaction, and send NOTIFY on a notify queue.

```sql
abay.send(queue text, data jsonb DEFAULT NULL, options jsonb DEFAULT NULL) RETURNS uuid
abay.send_batch(queue text, jobs jsonb) RETURNS SETOF uuid
abay.publish(event text, data jsonb DEFAULT NULL, options jsonb DEFAULT NULL) RETURNS TABLE (queue text, id uuid)
abay.upsert(queue text, data jsonb DEFAULT NULL, options jsonb DEFAULT NULL) RETURNS TABLE (id uuid, inserted boolean)
```

```sql
SELECT abay.send('orders.assign', '{"orderId": 42}');
SELECT abay.send('orders.assign', '{"orderId": 42}', '{"startAfter": 30, "singletonKey": "42"}');
SELECT abay.send_batch('orders.assign', '[{"data": {"orderId": 1}}, {"data": {"orderId": 2}, "priority": 5}]');
SELECT queue, id FROM abay.publish('user.signed-up', '{"userId": 7}');
SELECT id, inserted FROM abay.upsert('article.publish', '{"articleId": 42}', '{"singletonKey": "article-42"}');
```

`send` returns the new job's id, or NULL when a policy, a throttle slot or an existing id refused the job. `send_batch` returns the ids it created, which may be fewer than the jobs and are not in their order. `publish` sends one job to every queue subscribed to the event, as [`Publish`](#pubsub) does, and returns one row per subscribed queue in name order, with `id` NULL where that queue refused the job. An event nobody subscribes to returns no rows. It returns the queue with each id because the `id` option, when given, is the job's id in every queue. `upsert` does what [`Upsert`](#updating-and-upserting-jobs) does. It returns one row per job it edited, with `inserted` false, or one row for the job it inserted, with `inserted` true. It returns several rows with `match` `"all"`, and none when nothing matched and the queue refused the insert. The functions live in the configured schema: `myschema.send` for `Schema: "myschema"`.

The options object of `send` and `publish`, and each job object of `send_batch`, take these keys. A missing key or a JSON null inherits the queue's setting, then the default. Durations are whole seconds.

| Key | Value | Go equivalent |
|---|---|---|
| `id` | uuid | `SendOptions.ID` |
| `priority` | integer, higher is fetched first | `Priority` |
| `startAfter` | seconds as a number, an interval such as `"5 minutes"`, or a timestamp such as `"2026-12-05T10:00:00Z"` | `StartAfter`, `StartAt` |
| `singletonKey` | non-empty string; required on a `key_strict_fifo` queue | `SingletonKey` |
| `singletonSeconds` | throttle slot width, at least 1 | `Throttle` |
| `singletonNextSlot` | true or false; `send` and `publish` only | `Debounce` |
| `groupId`, `groupTier` | concurrency group; `groupTier` needs `groupId` | `Group` |
| `deadLetter` | name of an existing queue | `DeadLetter` |
| `retryLimit` | at least 0 | `RetryLimit` |
| `retryDelay` | at least 0 | `RetryDelay` |
| `retryBackoff` | true or false | `RetryBackoff` |
| `retryDelayMax` | at least 0, only with `retryBackoff` true | `RetryDelayMax` |
| `expireInSeconds` | 1 to 1209600 (14 days) | `ExpireIn` |
| `retentionSeconds` | at least 1 | `Retention` |
| `deleteAfterSeconds` | at least 0; 0 keeps the job forever | `DeleteAfter` |
| `heartbeatSeconds` | at least 10 | `Heartbeat` |
| `data` | the payload; `send_batch` job objects only | the `data` argument |
| `match` | `"newest"` (default), `"oldest"` or `"all"`; `upsert` only, with `singletonKey` | `UpdateOptions.Match` |

`upsert` takes these keys except `singletonSeconds` and `singletonNextSlot`, since an edit keeps the job's throttle slot. Exactly one of `id` and `singletonKey` selects the job; on a `key_strict_fifo` queue it must be `singletonKey`. On an edited job a key that is present is changed, and a missing key leaves the value as it is. A JSON null also leaves it, except in `deadLetter`, `heartbeatSeconds` and `retryDelayMax`: there it clears the value, as `Update` clears it with `DeadLetter: abay.Ptr("")`, `Heartbeat: abay.Ptr(time.Duration(0))` and `ClearRetryDelayMax`. A JSON null in `retryDelayMax` needs no `retryBackoff`. On an inserted job a JSON null inherits the queue's setting, as a missing key does. A `groupId` without `groupTier` clears the tier. A NULL `data` keeps an edited job's payload and inserts none; a JSON `null` clears it.

Errors raise and abort the statement, and with it the caller's transaction:

| SQLSTATE | When |
|---|---|
| `QB001` | The queue, or the `deadLetter` queue, does not exist. |
| `22023` (`invalid_parameter_value`) | An unknown key, a value of the wrong type or out of range, a missing required key, or a malformed argument. The message names the key. For `publish` also an empty event, or no `singletonKey` while a `key_strict_fifo` queue is subscribed; then no queue gets a job. For `upsert` also both or neither of `id` and `singletonKey`, or `match` without `singletonKey`. |

A job a policy or throttle refuses never raises.

The functions run in the caller's transaction, so a job sent from a trigger commits or rolls back with the row that fired it:

```sql
CREATE FUNCTION app.enqueue_order() RETURNS trigger AS $$
BEGIN
  PERFORM abay.send('orders.assign', jsonb_build_object('orderId', NEW.id),
                    jsonb_build_object('singletonKey', NEW.id::text));
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER enqueue_order AFTER INSERT ON app.orders
  FOR EACH ROW EXECUTE FUNCTION app.enqueue_order();
```

**Permissions.** The functions are `SECURITY INVOKER`, so they run with the caller's privileges. This is the minimal set a role needs to call `send` and `send_batch`, here for schema `abay` and role `app`. A test revokes each grant in turn and checks that the call then fails.

```sql
GRANT USAGE ON SCHEMA abay TO app;
GRANT EXECUTE ON FUNCTION abay.send(text, jsonb, jsonb) TO app;
GRANT EXECUTE ON FUNCTION abay.send_batch(text, jsonb) TO app;
GRANT EXECUTE ON FUNCTION abay.job_now() TO app;
GRANT SELECT ON abay.queue TO app;
GRANT INSERT, SELECT (id, start_after) ON abay.job_common TO app;
```

The `EXECUTE` grants matter only where `EXECUTE` was revoked from `PUBLIC`; PostgreSQL grants it to `PUBLIC` by default. The column-level `SELECT` is what the insert's `RETURNING` reads, so the role cannot read other jobs' data. `job_common` holds every queue created without `Partition`. A queue with `Partition` has its own table, which needs the same grant after `CreateQueue`:

```sql
SELECT table_name FROM abay.queue WHERE name = 'orders.assign';
GRANT INSERT, SELECT (id, start_after) ON abay.<table_name> TO app;
```

`publish` needs the `USAGE`, `job_now` and `queue` grants above, and these three. It inserts through the parent job table, and PostgreSQL checks privileges only on that table, so `publish` needs no grant per partition. Its column `SELECT` is what its `RETURNING` reads. Through the parent it covers those three columns of every queue's jobs, never their data.

```sql
GRANT EXECUTE ON FUNCTION abay.publish(text, jsonb, jsonb) TO app;
GRANT SELECT ON abay.subscription TO app;
GRANT INSERT, SELECT (name, id, start_after) ON abay.job TO app;
```

`upsert` needs every grant `send` needs, on each table it upserts into, and the three below. Its update reads the columns it matches on and keeps, and writes the columns it edits, on the queue's own table. A queue with `Partition` needs the same `SELECT` and `UPDATE` on its table. `data` is written but never read, so the role still cannot read other jobs' data. It can change the listed columns of any job in that table directly, as `UPDATE` allows.

```sql
GRANT EXECUTE ON FUNCTION abay.upsert(text, jsonb, jsonb) TO app;
GRANT SELECT (name, state, singleton_key, created_on, priority, keep_until, expire_seconds, deletion_seconds,
              retry_limit, retry_delay, retry_backoff, retry_delay_max, dead_letter, heartbeat_seconds, group_id, group_tier)
  ON abay.job_common TO app;
GRANT UPDATE (data, priority, start_after, keep_until, expire_seconds, deletion_seconds,
              retry_limit, retry_delay, retry_backoff, retry_delay_max, dead_letter, heartbeat_seconds, group_id, group_tier)
  ON abay.job_common TO app;
```

Jobs created this way are ordinary jobs, worked by Go workers like any other.

## Delivery guarantees

**At least once.** abay runs every job until it is completed, cancelled, deleted, or out of retries, and it can run a job more than once:

- A worker is killed, or loses its connection, after doing the work but before recording it. The job stays active until its `ExpireIn` passes (or its heartbeat is late, with `Heartbeat` set), the supervisor fails it, and it is retried.
- A handler runs past its timeout. Its job is failed and retried, possibly while the first run is still going if the handler ignores its context.
- The supervisor fails a job whose heartbeat was late although its worker was only slow.

So **handlers must be safe to repeat**: check whether the work was already done, use an idempotency key with external services, or make the effect idempotent.

**What attempt fencing protects.** Settling is keyed on the job id and the attempt (`RetryCount`) a fetch handed out. A stale worker whose job was failed and claimed again cannot complete it, fail it or touch its heartbeat: the call affects nothing. In `Work` that shows up as `WarningJobNotSettled`; in `Complete` and the other fenced calls as `ErrNotSettled`. Fencing does not stop the stale handler's own side effects. Two runs of the same job can overlap in time, which is why handlers must be safe to repeat.

**What `Stop` does.** `Stop` first stops the leaders and the scheduler, so this instance creates no more jobs. Then workers stop fetching at once and their running handlers get `Config.StopTimeout` (30 seconds by default) to finish. Jobs still held after that, or when `Stop`'s context ends sooner, are failed so they are retried at once rather than after `ExpireIn`, and the handlers' contexts are cancelled with cause `abay.ErrShutdown`. `Stop` then waits for the handlers to return for at most `abay.StopHandlerWait` (3 seconds), or until its context ends. A handler that has not returned by then is left running in its goroutine, and `Stop` returns an error wrapping `abay.ErrHandlersRunning` (a `*abay.HandlersRunningError` with the count and the queues). In every case `Stop` closes the listener, the supervisor and the pool if abay opened it, and the client can be started again. So with `context.Background()`, `Stop` returns after at most `StopTimeout` plus `StopHandlerWait`, plus a few seconds for statements in flight. When the database answers nothing at all, those few seconds are at most `LeaseTTL` for a Leader's release plus 5 seconds shared by every wait on the database after the handlers: the workers' last statements, the supervisor's hand-back, the stop mark in the instance registry, the warning writes and the closing of the pool. A pool abay opened that has not closed by then finishes closing in the background: pgx gives each connection to a server that does not answer up to 15 seconds, and longer while it is still pinging one.

**Wiring it to signals.** A context that is already done is a fast path: `Stop` skips the grace period, fails the held jobs at once, cancels the handlers and does not wait for them. The context from `signal.NotifyContext` is done once the signal arrives, so passing it to `Stop` takes that fast path by accident. Call `Stop` with a fresh context whose deadline is longer than `StopTimeout`, as the [quick start](#quick-start) does. Container platforms send SIGTERM and kill the process after their own grace period (30 seconds on Kubernetes by default), so keep `StopTimeout` plus `StopHandlerWait` shorter than that.

## Latency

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
| Flow release | A flow resolver pass in this process unblocked children. The workers of their queues wake, or set their next-due timer for a child deferred past its release. The pass's statement also sends a NOTIFY for each queue with `Notify` set that got a child due now, whichever process ran it. The pass itself starts when a parent completes (see [Flows](#flows)). `Flow` wakes workers for the jobs it creates unblocked as `Insert` does. |
| A slot freed | A job that held a slot another job waits for was completed, cancelled, deleted, failed or expired: a job of a [group](#group-concurrency), or one of a `PolicySingleton`, `PolicyStately` or `PolicyKeyStrictFIFO` queue (a failed `PolicyKeyStrictFIFO` job still holds its key). On abay's own pool the queue's workers wake. From any process, or your transaction at commit: the statement sends a NOTIFY for a queue with `Notify` set. With `LocalGroupConcurrency`, a handler that returns also wakes the other workers of its `Work` call. |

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

## Operations

**Supervision.** The supervisor counts each queue's jobs (see Queue statistics below), fails active jobs that ran past their `ExpireIn` or missed their heartbeat, so they are retried, and deletes jobs past their retention (`Retention`: how long a job may wait to start; `DeleteAfter`: how long a finished job is kept). It runs every `SuperviseInterval` in every started client unless `Supervise` is false, checks each queue at most every `MonitorInterval` for statistics and expiry and every `MaintenanceInterval` for retention, and deletes in batches, each in its own transaction. `abayClient.Supervise(ctx, queues...)` runs a pass on demand, and `abayClient.SuperviseWith` runs one with options for the index rebuild (see Index maintenance below).

**Several instances.** Every instance may run supervision and scheduling. They coordinate through claims in the database (a conditional update on a timestamp column), so no job is failed or deleted twice and each schedule occurrence is sent once. You can turn either off on some instances, for example short-lived ones, with `Supervise: abay.Ptr(false)` or `Schedule: abay.Ptr(false)`.

**Connections.** With `ListenNotify` on (the default), each started client holds one dedicated connection for LISTEN, opened outside the pool from the same connection settings, or from `ListenConnString` when it is set. It checks every 10 seconds that it is still listening, and reconnects with backoff when it is not. Turn it off with `ListenNotify: abay.Ptr(false)`; workers then rely on local sends, timers and polling.

**Schema and versions.** `Config.Schema` names the schema (default `abay`). At `Start`:

| The schema holds | `Start` does |
|---|---|
| Nothing | Installs the current version (`abay.SchemaVersion`), or fails with `ErrSchemaNotInstalled` when `Migrate` is false. |
| The current version | Runs on it. It warns (`WarningJobIndexes`) about job indexes that are missing or not valid yet. |
| An older abay version | Upgrades it step by step under an advisory lock, or fails with `ErrSchemaTooOld` when `Migrate` is false. |
| A newer version, or a pg-boss schema | Fails with `ErrSchemaTooNew`, whatever `Migrate` says. |

Several instances starting at once are safe: the install and upgrades run under one advisory lock.

**Dead rows.** Every claim, completion and delete leaves dead rows that autovacuum must clean up, as in any PostgreSQL queue. In an early version of the benchmark below, one fetch and complete at a time on the shared table fell from about 2,000 to 370 jobs a second when earlier runs had filled the same table and deleted their queues, leaving dead rows behind. Keep autovacuum able to keep up (no long-running transactions on the same database) and consider `Partition` for a high-volume queue. The supervisor watches for this: on each pass it compares every job table's dead rows with its autovacuum budget, and warns with `WarningXminHorizon` when a vacuum ran but reclaimed nothing because something holds the transaction horizon back (it names the holder), or with `WarningAutovacuumDisabled` when a table with `autovacuum_enabled = false` keeps growing dead rows. `MonitorVacuum: abay.Ptr(false)` turns the check off.

**Index maintenance.** Autovacuum frees the dead rows of a job table but never shrinks a btree, so a job index keeps the size of the largest backlog its queue ever held, and every later vacuum reads all of its pages. The supervisor rebuilds such indexes. As the last step of a pass, at most once per `ReindexInterval` (default a day) across every instance, it reads the catalog statistics of the job indexes and finds the bloated ones: more than 128 pages, fewer than 5 live entries a page (a fresh job index holds 140 to 170), and more than 4 times the pages their live entries need. It rebuilds each with `REINDEX INDEX CONCURRENTLY`, which does not block sends, fetches or settles, after dropping any invalid `_ccnew` index an interrupted rebuild left. A healthy installation never rebuilds anything. On the test database the check took 0.4 ms on a schema with 22 job tables and 252 indexes. `ReindexOptions` changes the thresholds, and an index over `MaxIndexBytes` (default 2 GiB) is left to you.

Each bloated index the pass does not rebuild emits `WarningIndexBloat` once, with the reason: `Reindex` is false, the connected role does not own the index, the index is over `MaxIndexBytes`, or the rebuild failed. `GetReindexCommands` returns the statements to run by hand, for example as the owning role:

```go
commands, err := abayClient.GetReindexCommands(ctx, abay.ReindexOptions{})
if err != nil {
	return err
}
for _, sql := range commands {
	fmt.Println(sql) // REINDEX INDEX CONCURRENTLY abay."job_common_i11", ...
}
```

Each statement must run outside a transaction block. `abayClient.SuperviseWith(ctx, abay.SuperviseOptions{ReindexOptions: &abay.ReindexOptions{Force: true}})` rebuilds every job index now, bloated or not, whatever the interval.

**Queue statistics.** Each monitor pass, every `MonitorInterval` per queue, counts the queue's jobs and writes the counts to its row: `QueuedCount` (created and retry), split into `DeferredCount`, `BlockedCount` and `ReadyCount`, then `ActiveCount`, `FailedCount` and `TotalCount`. `GetQueue` and `GetQueues` return the counts the last count wrote. `GetQueueStats` returns them with the time they were taken, and counts the queue again first when they are older than an hour, or than the longer of `MonitorInterval` and `SuperviseInterval`:

```go
stats, err := abayClient.GetQueueStats(ctx, "emails", abay.QueueStatsOptions{})
if err != nil {
	return err
}
fmt.Println(stats[0].ReadyCount, "ready, counted at", stats[0].CapturedOn)
```

`Force: true` recounts counts older than a minute. Only one count runs at a time across all instances; a count that finds another running skips, and `GetQueueStats` then returns the cached counts. A count holds back vacuum while it scans, so when one takes longer than a tenth of `autovacuum_naptime`, counting pauses on every instance for between twice the naptime and an hour, and the supervisor emits `WarningMonitorBackoff`. Expiry and retention go on meanwhile. A queue with more queued jobs than its `WarningQueueSize` (default `Config.WarningQueueSize`, 10000) emits `WarningQueueBacklog`, and a paused queue that holds jobs emits `WarningQueuePaused`.

**Statistics history.** Set `PersistQueueStats: true` to keep a history. Each count then also measures throughput over the window since the queue's previous count: `CreatedDelta`, `CompletedDelta` and `FailedDelta` (jobs created, completed and failed for good), `DeltaSeconds` (how long the window is), `WaitBins` and `RunBins` (how long the finished jobs waited and ran, as histograms of 48 log-spaced slots) and `ReadyOldestSeconds` (how long the oldest ready job has waited). `GetQueue` returns the latest of these. Each count also stores a snapshot of the queue's row in the `queue_stats` table, one partition per UTC day, and the supervisor drops a day's partition once it is more than `QueueStatRetentionDays` (default 7) days old. With the option on, `GetQueueStats` returns that history, newest first:

```go
// The last 24 hours, about 300 points, each the peak of its bucket, with the p95 wait and run.
series, err := abayClient.GetQueueStats(ctx, "emails", abay.QueueStatsOptions{
	From:          time.Now().Add(-24 * time.Hour),
	MaxDataPoints: 300,
	Aggregate:     abay.AggregateMax,
	Percentiles:   []float64{95},
})
if err != nil {
	return err
}
for _, s := range series {
	if s.CompletedDelta != nil && s.DeltaSeconds != nil && *s.DeltaSeconds > 0 {
		fmt.Println(s.CapturedOn, float64(*s.CompletedDelta)/float64(*s.DeltaSeconds)*60, "jobs a minute")
	}
}
```

`From`, `To` and `Limit` (default 1000) bound the snapshots. `Bucket` (a whole number of seconds) or `MaxDataPoints` downsamples them into buckets aligned to the Unix epoch, with counts collapsed by `Aggregate` and deltas summed. A window ends 10 seconds behind its count, so a job committed a little late still lands in it, and a job committed later than that is added to its snapshot by a later count for up to an hour (or the queue's `DeleteAfter` or `Retention`, if shorter): recent snapshots can rise, never fall. Rates are delta over `DeltaSeconds`, since counts are not evenly spaced. The throughput fields are nil wherever no count measured them, including every result while the option is off on the calling client. `abay.Percentile` and `abay.AddBins` read a percentile over several snapshots or queues. Turn the option on for the instances that supervise and for the ones that read the history. The throughput part of a count costs more than the rest: on the test database, a count of two queues with 101,000 jobs took 38 ms with it and 11 ms without, when every job fell in the window.

**Instances.** Each started client records itself in the schema's instance registry: a row written at `Start`, refreshed every `InstanceHeartbeat` (default 30s), and marked stopped by `Stop`. The row says who the client is (`InstanceName`, host, pid, abay and Go versions), what it runs (`Supervise`, `Schedule` and the rest of its settings, and one entry per `Work` call with the jobs in hand and when it last fetched), its pool counts and its Go runtime figures (CPU, resident and heap memory, goroutines, scheduling latency). `GetInstances` lists every instance on the schema, oldest first:

```go
instances, err := abayClient.GetInstances(ctx, abay.GetInstancesOptions{})
if err != nil {
	return err
}
for _, in := range instances {
	if in.Live {
		fmt.Println(in.Name, in.Host, in.PID, len(in.Workers), "work calls, last heard", in.HeartbeatOn)
	}
}
```

A crashed process never marks its row stopped: `Live` turns false once it has missed three heartbeats, and `CrashRestarts` counts the lives in a row on the same name and host that ended that way. Call `Stop` on `SIGTERM` so a deploy reads as stopped rather than crashed. The supervise pass deletes rows whose heartbeat has not moved for 7 days and keeps the 1,000 newest dead rows; a registering client keeps the 20 newest dead rows of its name (of its host when it has no name). On a pool abay opens, its connections carry `application_name` `abay:` and the first 8 characters of `abayClient.InstanceID()`, so `pg_stat_activity` joins to the row, unless the connection string or `PGAPPNAME` names them. A `Pool` you pass keeps its own name. Set `RegisterInstance: abay.Ptr(false)` for short-lived processes. On the test database a heartbeat takes 0.1 to 0.3 ms and listing 1,000 instances 18 to 30 ms.

**Monitoring.** Use `GetQueueStats` or `GetQueue` for counts, `GetInstances` for the running clients, `FindJobs`, `GetJob`, or SQL on the job table to inspect jobs, `OnError` and `OnWarning` to see background trouble, and `GetWarnings` for past warnings when `PersistWarnings` is set (see [Errors and warnings](#errors-and-warnings)).

### PgBouncer

abay's full test suite ran behind PgBouncer 1.26.1 in each pool mode (see [`docs/DESIGN.md`](docs/DESIGN.md), "PgBouncer").

| Pool mode | Works | Settings |
|---|---|---|
| Session | Yes | None. |
| Transaction | Yes, with settings | `ListenConnString` that reaches the database directly, or `ListenNotify: abay.Ptr(false)`. `default_query_exec_mode=cache_describe` in the connection string when `max_prepared_statements` is 0 or PgBouncer is older than 1.21. |
| Statement | No | None works. abay runs multi-statement transactions, which statement mode refuses, so `Start` fails with `transaction blocks not allowed in statement pooling mode`. |

abay keeps no session state on its pool. Its timeouts are `SET LOCAL`, its advisory locks are transaction-scoped, and `Leader` holds a lease row rather than a session lock. `REINDEX INDEX CONCURRENTLY` runs as a single statement outside a transaction, which both session and transaction mode allow. In session mode each client connection holds a server connection, so `default_pool_size` must cover every client's `pool_max_conns` plus one LISTEN connection per client.

In transaction mode:

- **LISTEN.** Set `ListenConnString` to the same database reached directly, or through a session-mode pool. Without it, LISTEN through the pooler succeeds but no notification arrives. The listener's check can still pass, so workers on notify queues poll only every `NotifyPollingInterval`: measured pickups took 8 to 27 seconds instead of 2 to 8 ms with a direct LISTEN connection. `ListenNotify: abay.Ptr(false)` is the other choice, and workers then poll every `PollingInterval`.
- **Prepared statements.** pgx prepares and caches named statements by default. PgBouncer 1.21 and later keeps them working in transaction mode while `max_prepared_statements` is above 0 (200 by default in 1.26.1). With `max_prepared_statements = 0` they fail with `prepared statement ... already exists` (SQLSTATE 42P05). Then set `default_query_exec_mode=cache_describe` in the connection string, which uses unnamed statements.
- **Statements that fail to parse.** With named statements, a statement the server rejects while parsing (a missing table, a missing privilege) breaks it on that connection. Its next run there fails with `FATAL: prepared statement name is already in use` (SQLSTATE 08P01), and pgx closes the connection. `cache_describe` avoids this.
- **application_name.** PgBouncer sets each client's `application_name` on the server connection for each transaction, so the registry records the right name. An idle server connection keeps the name of its last client in `pg_stat_activity`, so joining `GetInstances` to `pg_stat_activity` by name is approximate.
- **Your own session settings.** A session-level setting, such as `SET ROLE` in an `AfterConnect` hook, stays on the server connection and reaches other clients. PgBouncer also refuses startup parameters it does not track, such as `default_transaction_isolation` in the URL; set those on the role with `ALTER ROLE ... SET` instead.

## Configuration reference

Exactly one of `ConnString` and `Pool` must be set. Every other field is optional, and its zero value selects the default. A field set out of range makes `New` fail with an error wrapping `ErrInvalidConfig`.

| Field | Type | Default | Meaning |
|---|---|---|---|
| `ConnString` | `string` | none | PostgreSQL connection string, in any form `pgxpool.ParseConfig` accepts. abay opens its own pool from it at `Start` and closes it at `Stop`. Pool settings such as `pool_max_conns` go in the string. |
| `Pool` | `*pgxpool.Pool` | none | A pool you own, used instead of `ConnString`. abay never closes it. |
| `Schema` | `string` | `"abay"` | Schema holding abay's tables and functions. A bare name holds letters, digits and underscores and is folded to lower case; write it in double quotes to use it verbatim. At most 50 bytes. |
| `Migrate` | `*bool` | true | Lets `Start` install a missing schema and upgrade an older one. When false, `Start` only checks the version. |
| `CreateSchema` | `*bool` | true | Lets the install run `CREATE SCHEMA IF NOT EXISTS`. When false the schema must exist. |
| `AllowSchemaCaseVariant` | `bool` | false | Installs even when a schema whose name differs only by case already holds abay. Otherwise `Start` fails with `ErrSchemaCaseVariant`. |
| `Supervise` | `*bool` | true | Runs the supervisor (queue statistics, expiry, heartbeat failure, retention, index rebuilds) in this process. |
| `Schedule` | `*bool` | true | Runs the scheduler (cron and interval schedules) in this process. |
| `ResolveFlows` | `*bool` | true | Runs the flow resolver in this process: its interval pass, and a pass at once when a parent completes. `ResolveFlow` works either way. |
| `SuperviseInterval` | `time.Duration` | 60s | How often the supervisor runs a pass. 1s to 24h. |
| `MonitorInterval` | `time.Duration` | 60s | How often each queue's statistics are counted and its expired and heartbeat-lost jobs failed. 1s to 24h. |
| `MaintenanceInterval` | `time.Duration` | 24h | How often each queue's retention is enforced. 1s to 24h. |
| `SlowQueryWarning` | `time.Duration` | 30s | A supervisor statement slower than this emits `WarningSlowQuery`. At least 1s. |
| `WarningQueueSize` | `int` | 10000 | A queue with more queued jobs than this emits `WarningQueueBacklog`, unless its `QueueOptions.WarningQueueSize` sets its own threshold. At least 1. |
| `PersistWarnings` | `bool` | false | Also writes warnings to the schema's warning table, which `GetWarnings` reads. `WarningStartRetry` and `WarningJobIndexes` are not written. |
| `WarningRetentionDays` | `int` | 365 | How many days of warnings the supervisor keeps when `PersistWarnings` is set. 1 to 365. |
| `MonitorVacuum` | `*bool` | true | Checks on each supervise pass that vacuum keeps up with the job tables, and pauses statistics counts that hold vacuum back too long. When false, counts run every `MonitorInterval` whatever they cost. |
| `PersistQueueStats` | `bool` | false | Measures each queue's throughput on every count and keeps a history of snapshots, which `GetQueueStats` then returns. |
| `QueueStatRetentionDays` | `int` | 7 | How many days of statistics history the supervisor keeps, one partition per UTC day. 1 to 365. |
| `Reindex` | `*bool` | true | Rebuilds bloated job indexes with `REINDEX INDEX CONCURRENTLY` at the end of a supervise pass. When false, the check still runs and emits `WarningIndexBloat`. |
| `ReindexOptions` | `ReindexOptions` | 128 pages, 5 entries a page, ratio 4, 2 GiB | Thresholds of the bloat check (`MinPages`, `MaxEntriesPerPage`, `MinSizeRatio`) and the size above which an index is never rebuilt (`MaxIndexBytes`). `Force` is refused here. |
| `ReindexInterval` | `time.Duration` | 24h | How often the index check and rebuild run, on one instance per interval. 1s to 24h. |
| `QueueCacheInterval` | `time.Duration` | 60s | How often the in-memory queue cache is reloaded. 1s to 24h. |
| `CronMonitorInterval` | `time.Duration` | 30s | How often each instance tries the scheduler's claim, and how long a won claim lasts. Whole seconds, 1s to 45s. |
| `ClockMonitorInterval` | `time.Duration` | 10m | How often the scheduler compares this machine's clock with the database's. 1s to 10m. |
| `FlowInterval` | `time.Duration` | 5s | How often each instance tries the flow resolver's claim. The winner runs a pass over every queue. 1s to 24h. |
| `StartAttempts` | `int` | 1 | How many times `Start` tries before returning the last error, waiting 1s, doubling to at most 30s, between attempts. |
| `ListenNotify` | `*bool` | true | Keeps a dedicated LISTEN connection so a NOTIFY on a queue with `Notify` wakes this process's workers. |
| `ListenConnString` | `string` | none | Connection string for the LISTEN connection alone, in any form `pgx.ParseConfig` accepts. Without it, the LISTEN connection uses the pool's settings. Set it to reach the database directly when the pool goes through PgBouncer in transaction mode (see [PgBouncer](#pgbouncer)). |
| `StopTimeout` | `time.Duration` | 30s | How long `Stop` lets running handlers finish before failing their jobs. 1s to 24h. |
| `RegisterInstance` | `*bool` | true | Records this client in the instance registry that `GetInstances` reads. When abay opens the pool and the connection settings name no `application_name`, its connections are named `abay:` and the start of `InstanceID()`. Turn it off for short-lived processes. |
| `InstanceName` | `string` | none | Labels this client in the registry, such as `api`. Need not be unique. Instances with the same name share the pruning of their dead rows and the crash restart count. |
| `InstanceHeartbeat` | `time.Duration` | 30s | How often the registry row is refreshed. The instance reads as dead after three missed heartbeats. Whole seconds, 1s to 1h. |
| `OnError` | `func(error)` | nil | Receives errors from background work as `*abay.OpError`. Errors from method calls are returned instead. |
| `OnWarning` | `func(Warning)` | nil | Receives warnings (`abay.Warning`). |

A panic in `OnError` or `OnWarning` is recovered. Worker settings (`BatchSize`, `LocalConcurrency`, `PollingInterval`, `NotifyPollingInterval`, `HeartbeatRefresh`, priority bounds, group limits) are in `WorkOptions`, and queue settings in `QueueOptions`; see the package documentation.

## Errors and warnings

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

A handler's context is cancelled with one of these causes, read with `context.Cause(ctx)`: `ErrHandlerTimeout` (the batch ran past its `ExpireIn`), `ErrClaimLost` (a heartbeat found the job no longer held), `ErrShutdown` (`Stop` ran out of time).

`abay.IsTransient(err)` reports whether an error is a failure that clears up on its own: a lost or refused connection, a server shutdown, a deadlock or a serialization failure. Retrying the same call later is reasonable for those. Background errors reach `OnError` as `*abay.OpError`, which names the operation and the queue and has a `Transient` field; no background loop stops on an error.

**A call cut short by its context.** When a call's context ends while its statement runs, the call returns the context's error at once, and pgx asks the server to cancel the statement in the background. The cancel lands a few milliseconds later, and until then the server can still finish the statement and commit it. So a `Send` that returned `context.DeadlineExceeded` may have created its job, and a `Complete` may have completed it. Treat that error as an unknown outcome, as after a lost connection: check, or repeat the call in a way that is safe to repeat (an `ID` or a singleton key on `Send`; settles are fenced to the attempt). How likely it is depends on pgx's query exec mode. With `exec` or `simple_protocol`, and with a statement already prepared on that connection, the server holds the whole statement, so one that was waiting on a lock runs as soon as the lock goes. abay itself runs a statement again on its own only after a deadlock or a serialization failure, where the server rolled it back, and settles again only fenced.

Warnings reach `OnWarning` as `abay.Warning` with a `Type`, a message and data. The types are the `Warning*` constants: `WarningStartRetry`, `WarningJobIndexes`, `WarningSlowQuery`, `WarningClockSkew`, `WarningInvalidSchedule`, `WarningHandlerOverrun`, `WarningJobNotSettled`, `WarningWorkerQueueDeleted`, `WarningListenNotifyUnavailable`, and the supervisor's warnings below. The data of `WarningHandlerOverrun`, `WarningListenNotifyUnavailable` and the `WarningXminHorizon` that says the check is disabled carry `instance`, the client's `InstanceID()`, as pg-boss's do. In `WarningXminHorizon`, `self` is true when the holder is this client's own connection or another registered abay instance's.

| Warning | When | How often |
|---|---|---|
| `WarningQueueBacklog` | A count found more queued (created and retry) jobs than the queue's `WarningQueueSize`, or `Config.WarningQueueSize` when that is 0. | On every count while it lasts. |
| `WarningQueuePaused` | A monitor pass found a paused queue that holds queued jobs. | At most once an hour per queue and client, and at once when the queue is paused again. |
| `WarningMonitorBackoff` | A pass's counts took longer than a tenth of `autovacuum_naptime`, so counting pauses until `backoffUntil`. | Each time a pass sets the pause. |
| `WarningXminHorizon` | A job table is over its autovacuum budget, a vacuum ran and reclaimed nothing, and something holds the transaction horizon back. The data names the holder. | Once until no table is over budget, then again. Once only, with `error` in the data, when the role can read none of the places a holder can be. |
| `WarningAutovacuumDisabled` | A job table with `autovacuum_enabled = false` is over its autovacuum budget and its dead rows grew with no vacuum. | Once until no such table is over budget, then again. |
| `WarningIndexBloat` | A job index is bloated and the pass did not rebuild it. The message names the reason. | Once per index while it stays bloated, then again if it bloats again. |

**Warning history.** With `PersistWarnings: true`, abay also writes each warning to the schema's `warning` table, with its type, message, data as JSON and the time. `GetWarnings` reads them newest first, optionally of one type, and pages with `After`:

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

Every type is written except `WarningStartRetry` and `WarningJobIndexes`, which describe a start and would repeat on every restart. The write runs right after `OnWarning`, on abay's own pool, never in your transaction, and gives up after 5 seconds. A failed or timed-out write goes to `OnError` (op `persist warning`) and never fails the code that warned. `WarningHandlerOverrun` and `WarningJobNotSettled` can fire on every batch, so a queue's first one is written at once, the rest are counted, and one row an hour carries `count`, `since`, `until` and up to 10 `jobs` while they continue; `Stop` writes the count so far. Each supervise pass deletes the warnings older than `WarningRetentionDays` (default 365). `GetWarnings` reads the table whether or not this client writes to it. On the test database a write takes 0.04 to 0.14 ms, and on a table of 100,000 warnings (65 MB) `GetWarnings` takes 0.1 to 0.6 ms for 20 rows of any page and 3 to 7 ms for the default 1,000.

## Benchmark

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

`WorkBacklog` is the row to compare with `FetchComplete`: the queue is filled before the clock starts, and each job costs the same two statements, a fetch and a complete. The worker loop runs no other statement for a full batch, and one more (the read of the next due time) after a fetch that came back short. Counted with a pgx tracer over 2,000 jobs, that is 2.0 statements per job with one job per fetch and 0.02 with 100 per fetch. A CPU profile showed the process idle most of the time, waiting for the database. In three runs of the shared-table pair, made one after the other on this machine, `FetchComplete` measured 1,507 to 1,764 jobs per second and `WorkBacklog` 1,458 to 1,622, so the worker loop's own cost is small next to this machine's noise. The `Work` rows measure something else: they insert the jobs in batches of 100 while the workers run, so the clock includes the inserts, and the fetches compete with them on the same table and index. They stop the clock when the last job is completed.

The machine: an Apple M1 Pro (8 cores: 6 performance, 2 efficiency) with 16 GB of RAM, running Arch Linux ARM (Linux 7.2), Go 1.27.4 for linux/arm64. PostgreSQL 18.7 (the `postgres:18.7-alpine` image) runs in Docker on the same machine with its data on tmpfs and default settings. The machine was in ordinary desktop use, with memory under pressure, and repeated runs of the same benchmark differed by as much as 40 percent, more than most differences between the two columns. tmpfs makes writes faster than a real disk would, so these figures are upper bounds for this machine, not a promise for yours.

## How it compares

[River](https://github.com/riverqueue/river) is the default choice for background jobs in Go on PostgreSQL. It is mature, has a web UI, a larger community and active maintainers, and its open-source edition covers what most applications need. If you have no specific reason to pick abay, pick River.

What abay has that differs:

- Queue policies (`short`, `singleton`, `stately`, `exclusive`, `key_strict_fifo`) and dead letter queues, with no paid tier. River keeps its dead letter queue, strict per-key ordering (sequences) and durable periodic jobs in River Pro.
- SQL functions (`abay.send`, `abay.send_batch`, `abay.publish`, `abay.upsert`) that create jobs correctly from triggers, `pg_cron` or any language.
- `Publish` sends to every subscribed queue in one statement, so the jobs commit together.
- `Flow` creates jobs that wait for each other, across queues and on existing jobs, and releases a child within milliseconds of its last parent's completion.
- Schedules stored in the database, including interval schedules down to 100 ms, and `Leader` for in-process loops on one instance.
- Wake-ups on local sends, NOTIFY and the next due time, so most jobs do not wait for a polling interval.

What abay lacks: a web UI, any production track record, and more than one maintainer.

Other free options with features River keeps in Pro include [Workhorse](https://github.com/stablemates/workhorse) (Apache-2.0, PostgreSQL, workers in several languages, young), [DBOS Transact](https://github.com/dbos-inc/dbos-transact-golang) (MIT, durable workflows and queues on your PostgreSQL) and, if you already run Redis, [asynq](https://github.com/hibiken/asynq) (which cannot enqueue in a transaction with your SQL data).

## Status

Pre-release. The API and the database schema may change without notice before a first tagged release, and abay has not been used in production yet. The test suite (unit and integration tests against a real PostgreSQL) passes with the race detector.

## Development

The tests need a PostgreSQL database. `compose.yaml` starts one on `127.0.0.1:5466` with its data on tmpfs:

```sh
docker compose up -d
go test -race ./...
```

Tests connect to `ABAY_TEST_DATABASE_URL`, by default `postgres://abay:abay@127.0.0.1:5466/abay?sslmode=disable`. Each test creates a schema with a random name and drops it afterwards, so tests run in parallel and leave nothing behind. Tests skip when the database is unreachable; the examples cannot skip, so they fail. Benchmarks run only when asked for: `go test -run '^$' -bench . -benchtime 3s .`

Timing tests are written to pass on slow, shared CI runners. They wait up to 30 seconds for an outcome that must come. A fast path, such as a wake-up, is checked against a slow alternative made long on purpose, not against a small fixed bound. `go test -v` logs the measured latencies.

To run the suite through PgBouncer, start one in front of the test database and point the tests at it. `ABAY_TEST_LISTEN_URL` sends the tests' LISTEN connections, and the test clients' `ListenConnString`, to the database directly:

```sh
docker run -d --name abay_pgbouncer --network host \
  -e DATABASE_URL=postgres://abay:abay@127.0.0.1:5466/abay \
  -e LISTEN_ADDR=127.0.0.1 -e LISTEN_PORT=6466 -e POOL_MODE=transaction \
  -e AUTH_TYPE=scram-sha-256 -e MAX_CLIENT_CONN=2000 -e DEFAULT_POOL_SIZE=80 \
  edoburu/pgbouncer:latest
ABAY_TEST_DATABASE_URL='postgres://abay:abay@127.0.0.1:6466/abay?sslmode=disable' \
ABAY_TEST_LISTEN_URL='postgres://abay:abay@127.0.0.1:5466/abay?sslmode=disable' \
  go test -race -count=1 -skip '^TestReindexNonOwnerReports$' ./...
docker rm -f abay_pgbouncer
```

Host networking needs Linux. Outside session mode, skip `TestReindexNonOwnerReports`: its `SET ROLE` would stay on PgBouncer's server connections and reach other tests. A few tests fail behind PgBouncer because they assume a direct connection; [`docs/DESIGN.md`](docs/DESIGN.md) lists them under "PgBouncer".

The side-by-side tests in `compat/` run random sequences of operations on abay and on pg-boss 12.41.0 against the test database and compare every result and the job and queue tables after every step. They need Node.js and are skipped unless `ABAY_PGBOSS_DIR` names a directory with pg-boss in `node_modules`. `compat/package-lock.json` pins it:

```sh
(cd compat && npm ci --ignore-scripts)
ABAY_PGBOSS_DIR=$PWD/compat go test -count=1 ./compat
```

By default the test runs 200 sequences of 60 steps, four at a time, in about a minute. `ABAY_COMPAT_RUNS`, `ABAY_COMPAT_STEPS` and `ABAY_COMPAT_PARALLEL` change that. A divergence is reported with its seed, shrunk to a short list of operations, with the first field that differs; `ABAY_COMPAT_SEED` replays one sequence. [`docs/DESIGN.md`](docs/DESIGN.md) lists what is compared and what is left out under "Side-by-side tests against pg-boss".

`TestStress` runs several clients on one schema under random load and checks every handler run and every row change afterwards. By default it runs one round of about two seconds of load as part of the suite. `ABAY_STRESS_DURATION` (such as `20m`) runs rounds back to back for that long, each with `ABAY_STRESS_ROUND` of load (default 30s). `ABAY_STRESS_SEED` sets the first round's seed, `ABAY_STRESS_CLIENTS` the number of clients (up to 8) and `ABAY_STRESS_AUDIT=off` leaves out the audit trigger that most checks read. A failed round prints its seed and configuration. The seed fixes the queues and option mixes, not the interleaving, so a rerun may need a few rounds. [`docs/DESIGN.md`](docs/DESIGN.md) lists what it checks under "Concurrency tests".

```sh
ABAY_STRESS_DURATION=20m go test -race -count=1 -timeout 30m -run '^TestStress$' -v .
```

The crash tests in `crash/` start their own PostgreSQL containers and kill backends, restart and pause the server, and kill a client process, then check that every job still ends as its options say and that every client recovers by itself. They need Docker with the `postgres:18.7-alpine` and `postgres:13-alpine` images and are skipped unless `ABAY_CRASH=1`:

```sh
ABAY_CRASH=1 go test -race -count=1 -v -timeout 60m ./crash
```

The containers and one small volume have names starting with `abay_crash_`, and the servers listen on `127.0.0.1:5520` to `5529`. Each is removed afterwards, also after a failure, and a run first removes any that an interrupted run left behind. [`docs/DESIGN.md`](docs/DESIGN.md) lists the scenarios and checks under "Crash tests".

CI ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)) runs `go test -race ./...` against PostgreSQL 13, 14, 15, 16, 17 and 18, one job per version. It also checks `gofmt`, `go vet` and `go mod tidy`. On macOS and Windows, where GitHub runs no database, it builds, vets and runs the tests that need none. The database tests skip there, and the root package runs only its `Test` functions, since its examples need a database.

The public package is in the repository root with its tests beside it, and everything else is under `internal/` (SQL builders, schema install, supervisor, scheduler, leader, listener). Design decisions are in [`docs/DESIGN.md`](docs/DESIGN.md).

## Credits

abay's design and SQL are derived from [pg-boss](https://github.com/timgit/pg-boss) by Tim Jones, MIT license, studied at version 12.41.0. "Derived" means that abay's schema (tables, indexes, the job state enum) began as a copy of pg-boss's schema version 48, and that abay's SQL statements are ported from pg-boss statement for statement, keeping the fixes for races and deadlocks they carry. The Go code, the API, and the additions (the SQL send and publish functions, the one-statement publish, interval schedules, `Leader`, the wake-ups) are abay's own. abay does not interoperate with pg-boss. The pg-boss license notice is in [`NOTICE`](NOTICE).

## License

abay is released under the MIT license. See [`LICENSE`](LICENSE). The pg-boss notice for the derived schema and SQL is in [`NOTICE`](NOTICE).
