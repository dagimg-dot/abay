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

A policy limits the jobs of each singleton key (`SendOptions.SingletonKey`):

| Policy | Per key |
|---|---|
| `PolicyStandard` | No limit. The default. |
| `PolicyShort` | At most one created (waiting) job. |
| `PolicySingleton` | At most one active job. |
| `PolicyStately` | At most one job in each of the created, retry and active states. |
| `PolicyExclusive` | At most one job across those three states. |
| `PolicyKeyStrictFIFO` | One job at a time, in creation order. A failed job blocks the key. Every job needs a key. |

- Jobs without a singleton key all count as one key.
- With `PolicySingleton` and `PolicyStately`, a waiting job is not fetched while another job of its key is active.

How policies hold across instances, and the finer rules: [How it works: queues and policies](/run/how-it-works/#queues-and-policies).
