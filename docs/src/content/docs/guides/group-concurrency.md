---
title: "Group concurrency"
---

Limit how many jobs of one group run at once, such as the jobs of one tenant or one account. Put a job in a group with `SendOptions.Group`, and give the workers a limit. Jobs without a group are never limited.

<!-- example: example_work_test.go groups -->
```go
// Each tenant is a group: four reports for acme, an enterprise tenant, and three for globex.
acme := abay.Group{ID: "acme", Tier: "enterprise"}
globex := abay.Group{ID: "globex"} // no tier
for _, group := range []abay.Group{acme, acme, acme, acme, globex, globex, globex} {
	_, err := abayClient.Send(ctx, "reports", monthlyReport{Tenant: group.ID}, abay.SendOptions{Group: &group})
	if err != nil {
		log.Fatal(err)
	}
}

// At most 1 running report per tenant across every process, 2 for enterprise tenants.
_, err = abayClient.WorkJob(ctx, "reports", renderReport, abay.WorkOptions{
	LocalConcurrency: 4,
	GroupConcurrency: &abay.GroupLimit{Default: 1, Tiers: map[string]int{"enterprise": 2}},
})
if err != nil {
	log.Fatal(err)
}

rendered.Wait() // until renderReport has run for all 7
fmt.Println("acme ran at most 2 at once:", mostAtOnce["acme"] <= 2)
fmt.Println("globex ran at most 1 at once:", mostAtOnce["globex"] <= 1)
```

Output:

<!-- output: example_work_test.go ExampleClient_Work_groupConcurrency -->
```text
acme ran at most 2 at once: true
globex ran at most 1 at once: true
```

## What happens

1. Each `Send` puts a report in its tenant's group. acme's jobs have the tier `enterprise`, and globex's have none.
2. `WorkJob` starts 4 workers with `GroupConcurrency`: at most 1 running job per group, or 2 for jobs of the `enterprise` tier, counted across every process that works the queue.
3. A job waits while its group is at its limit, so at most 2 acme reports and 1 globex report run at once, even with 4 workers.
4. When a report finishes, its group's slot is free, and the workers are woken to take the next one.
5. Once all 7 have run, the example prints whether each tenant stayed within its limit.

## Good to know

- **Tiers.** A tier's limit applies to the jobs whose `Group.Tier` it names. Every other job of a group gets `Default`.
- **Same limits everywhere.** Limits are options of the call, not settings of the queue. Give every worker and fetch on the queue the same limits: a fetch without them ignores groups.
- **Above `LocalConcurrency`.** A `GroupConcurrency` limit may be larger than `LocalConcurrency`, since the workers of other processes count too.
- **Smaller batches.** A batch can come back smaller than `BatchSize` while other groups have jobs waiting.
- **In your transaction.** A `Fetch` with `GroupConcurrency` and `FetchOptions.DB` can go past the limit, because other fetches do not see its claim until you commit.
- **From SQL.** The [SQL functions](/guides/sql/) take the group in the `groupId` and `groupTier` options.

## Counted per process

`LocalGroupConcurrency` limits the jobs of a group within one `Work` call, counted in memory:

<!-- example: example_work_test.go local-groups -->
```go
// At most 2 running exports per account in this Work call.
_, err = abayClient.WorkJob(ctx, "exports", exportAccount, abay.WorkOptions{
	LocalConcurrency:      4,
	LocalGroupConcurrency: &abay.GroupLimit{Default: 2},
})
if err != nil {
	log.Fatal(err)
}
```

| Option | Limits the jobs of a group running | Counted |
|---|---|---|
| `GroupConcurrency` on `WorkOptions` or `FetchOptions` | across every process | in the database, at each fetch |
| `LocalGroupConcurrency` on `WorkOptions` | in the workers of one `Work` call | in memory, with no extra statement |

- Each process keeps its own count, so with several processes a group can run more jobs at once than the limit.
- Each limit must not exceed `LocalConcurrency`. The two options cannot be combined.

How concurrent fetches keep to the limit, and the finer rules: [How it works: group concurrency](/run/how-it-works/#group-concurrency).
