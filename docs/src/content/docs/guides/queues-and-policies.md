---
title: "Queues and policies"
---

Create a queue before sending to it. Its options apply to its jobs, and its policy limits which jobs with the same key may exist at once.

<!-- example: example_queue_test.go queue -->
```go
err = abayClient.CreateQueue(ctx, "account.sync", abay.QueueOptions{
	Policy:     abay.PolicyStately, // per key: one job waiting, one retrying, one running
	RetryLimit: abay.Ptr(5),
	RetryDelay: 10 * time.Second,
	ExpireIn:   5 * time.Minute, // a job running longer fails as timed out
})
if err != nil {
	log.Fatal(err)
}

// The policy applies per SingletonKey.
opts := abay.SendOptions{SingletonKey: "account-42"}

first, err := abayClient.Send(ctx, "account.sync", accountSync{Account: 42}, opts)
if err != nil {
	log.Fatal(err)
}
fmt.Println("first send created a job:", first != "")

second, err := abayClient.Send(ctx, "account.sync", accountSync{Account: 42}, opts)
if err != nil {
	log.Fatal(err)
}
fmt.Println("second send created a job:", second != "")

// Fetching the first job makes it active, so the key has no waiting job any more.
if _, err := abayClient.Fetch(ctx, "account.sync", abay.FetchOptions{}); err != nil {
	log.Fatal(err)
}
third, err := abayClient.Send(ctx, "account.sync", accountSync{Account: 42}, opts)
if err != nil {
	log.Fatal(err)
}
fmt.Println("third send created a job:", third != "")
```

Output:

<!-- output: example_queue_test.go ExampleClient_CreateQueue -->
```text
first send created a job: true
second send created a job: false
third send created a job: true
```

## What happens

1. `CreateQueue` creates `account.sync` with the stately policy, 5 retries 10 seconds apart, and at most 5 minutes per attempt.
2. The first `Send` with the key `account-42` creates a waiting job.
3. The second is refused, because the key already has a waiting job. `Send` returns `""` and no error.
4. `Fetch` makes the first job active.
5. The key has no waiting job now, so the third `Send` creates one.

## Good to know

- **Create once.** `CreateQueue` on an existing queue does nothing. `UpdateQueue` changes its settings for jobs sent afterwards.
- **Defaults.** 2 retries without delay, 15 minutes per attempt, and finished jobs kept for 7 days. A job still waiting 14 days after its start time is deleted.
- **Fixed at creation.** `Policy` and `Partition` (a job table of the queue's own) cannot change later.
- **Names and durations.** Names may hold letters, digits, `_`, `-`, `.` and `/`. Durations must be whole seconds.

## Policies

A policy limits the jobs of each singleton key (`SendOptions.SingletonKey`). A send the policy refuses creates nothing: `Send` returns `""` and no error.

| Policy | Per key | Pick it when you want to |
|---|---|---|
| `PolicyStandard` | No limit. The default. | Run every job you send. |
| `PolicyShort` | At most one created (waiting) job. | Not queue duplicates: a send while one is already waiting is dropped, but one may wait while another runs. |
| `PolicySingleton` | At most one active job. | Run the jobs of a key one at a time, and keep every one you send. |
| `PolicyStately` | At most one job in each of the created, retry and active states. | Coalesce bursts: while one runs, keep at most one more waiting, for example a refresh. |
| `PolicyExclusive` | At most one job across those three states. | Never overlap two runs for a key, and drop new sends until the current one finishes. |
| `PolicyKeyStrictFIFO` | One job at a time, in creation order. A failed job blocks the key. Every job needs a key. | Process a key's events strictly in order, and stop that key when one fails for good. |

- Jobs without a singleton key all count as one key.
- With `PolicySingleton` and `PolicyStately`, a waiting job is not fetched while another job of its key is active.

## `Notify` and `Partition`

Two queue options are worth deciding when you create the queue:

- **`Notify: true`** makes every send to the queue, from any process or from the SQL functions, send a PostgreSQL NOTIFY at commit, so idle workers in every process fetch it within milliseconds. Without it, a job sent from another process, or in your own `pgx.Tx`, waits for the next poll (2 seconds by default). Set it on queues where pickup latency matters; `ScheduleEvery` requires it. See [Latency](/run/latency/).
- **`Partition: true`** gives the queue its own job table instead of the shared `job_common` table. Consider it for a high-volume queue, so its dead rows and vacuuming stay apart from the other queues; deleting the queue then drops the table. It cannot change later.

How policies hold across instances, and the finer rules: [How it works: queues and policies](/run/how-it-works/#queues-and-policies).
