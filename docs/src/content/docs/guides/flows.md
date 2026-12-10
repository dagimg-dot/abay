---
title: "Flows"
---

Run jobs in order: a job with parents waits until every parent has completed. `Flow` creates the jobs and their dependencies in one transaction.

<!-- example: example_flow_test.go flow -->
```go
// load runs only after both extract jobs have completed.
ids, err := abayClient.Flow(ctx, []abay.FlowJob{
	{Key: "extract-a", Queue: "extract", Data: csvFile{Name: "1.csv"}},
	{Key: "extract-b", Queue: "extract", Data: csvFile{Name: "2.csv"}},
	{Key: "load", Queue: "load", Data: report{Output: "report.csv"}, DependsOn: []string{"extract-a", "extract-b"}},
}, abay.FlowOptions{})
if err != nil {
	log.Fatal(err)
}

parents, err := abayClient.GetDependencies(ctx, "load", ids["load"], abay.DependencyOptions{})
if err != nil {
	log.Fatal(err)
}
fmt.Printf("load waits for %d jobs\n", len(parents))

// Workers handle flow jobs like any other jobs.
var extracted atomic.Int32
_, err = abayClient.WorkJob(ctx, "extract", func(ctx context.Context, job *abay.Job) error {
	extracted.Add(1) // extract the file named in job.Data
	return nil
}, abay.WorkOptions{})
if err != nil {
	log.Fatal(err)
}

loaded := make(chan string, 1)
_, err = abayClient.WorkJob(ctx, "load", func(ctx context.Context, job *abay.Job) error {
	var r report
	if err := job.Unmarshal(&r); err != nil {
		return err
	}
	loaded <- fmt.Sprintf("wrote %s after %d extracts", r.Output, extracted.Load())
	return nil
}, abay.WorkOptions{})
if err != nil {
	log.Fatal(err)
}
fmt.Println(<-loaded)
```

Output:

<!-- output: example_flow_test.go ExampleClient_Flow -->
```text
load waits for 2 jobs
wrote report.csv after 2 extracts
```

## What happens

```text
extract-a ──┐
            ├──► load      load is blocked until both extracts have completed
extract-b ──┘

extract-b fails, is retried and completes  ──►  load runs
extract-b fails for good or is cancelled   ──►  load stays blocked
```

1. `Flow` creates all three jobs in one transaction. `load` has parents, so it starts **blocked**: no worker can fetch it yet.
2. `GetDependencies` shows the two jobs `load` waits for.
3. The `extract` worker takes `extract-a` and `extract-b` and completes them.
4. When the second one completes, `load` is unblocked, usually within milliseconds.
5. The `load` worker runs. Both extracts have already completed, so it reports 2.

`ids` maps each `Key` to its job's id. `GetDependencies` reads a job's parents, and `GetDependents` its children.

## Good to know

- **Parents created earlier.** `DependsOnJobs` names jobs that already exist, by queue and id. One that already completed counts as done.
- **All or nothing.** If any queue refuses a job (its policy, a throttle slot, an existing `ID`), `Flow` creates nothing and the error wraps `ErrFlowRefused`. Bad keys or a cycle are `ErrInvalidArgument`.
- **In your transaction.** With `FlowOptions.DB`, the flow commits with your transaction.
- **A parent that never completes.** If a parent fails for good, is cancelled or is deleted, its children stay blocked until you cancel, delete or complete them. If the parent is retried and completes, they run.
- **Go only.** There is no SQL function for flows.

How children are released across instances, and the finer rules: [How it works: flows](/run/how-it-works/#flows).
