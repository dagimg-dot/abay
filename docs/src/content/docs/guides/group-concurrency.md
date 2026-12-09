---
title: "Group concurrency"
---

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
- Completing, failing, cancelling or deleting a job of a group frees its slot and wakes the workers waiting for it (see [Latency](/run/latency/)).
