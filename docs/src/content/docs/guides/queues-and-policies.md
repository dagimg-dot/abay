---
title: "Queues and policies"
---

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
