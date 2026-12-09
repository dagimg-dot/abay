---
title: "Manual fetch and settle"
---

Take jobs yourself instead of running a worker: `Fetch` returns up to `BatchSize` jobs that are ready to run, and you settle each one with `Complete`, `Fail`, `Cancel` or `DeleteJob`.

<!-- example: example_fetch_test.go fetch -->
```go
jobs, err := abayClient.Fetch(ctx, "exports", abay.FetchOptions{BatchSize: 10})
if err != nil {
	log.Fatal(err)
}

var done []*abay.Job
for _, job := range jobs {
	if exportErr := writeExport(ctx, job); exportErr != nil {
		fmt.Println("failed:", exportErr)
		// Fail stores the error as the job's output; the job is retried if it has retries left.
		if _, err := abayClient.Fail(ctx, "exports", []*abay.Job{job}, exportErr, abay.SettleOptions{}); err != nil {
			log.Fatal(err)
		}
		continue
	}
	done = append(done, job)
}

// Complete the rest in one call, before their ExpireIn passes.
if len(done) > 0 {
	res, err := abayClient.Complete(ctx, "exports", done, nil, abay.CompleteOptions{})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("completed", res.Affected)
}
```

Output:

<!-- output: example_fetch_test.go ExampleClient_Fetch -->
```text
failed: unknown format "xls"
completed 2
```

## What happens

1. `Fetch` claims up to 10 ready jobs of `exports`. They are now active, so no worker or other fetch gets them.
2. The loop does the work for each job. The jobs of a batch come back in no particular order.
3. The `xls` export fails, so `Fail` records it, with the error as the job's output. The queue's default `RetryLimit` is 2, so the job can be fetched again after its retry delay.
4. `Complete` marks the `csv` and `json` exports completed in one call.

## Good to know

- **Settle in time.** Settle each job before its `ExpireIn` passes, and `Touch` it within its `Heartbeat` if it has one. Otherwise abay fails it.
- **Empty result.** An empty result with a nil error usually means nothing was ready, or the queue is paused. A queue that does not exist is `ErrQueueNotFound`.
- **At least one job.** `Complete`, `Fail` and the other settle calls need at least one job: an empty slice is `ErrInvalidArgument`.
- **Choosing jobs.** `FetchOptions` can claim only a range of priorities (`MinPriority`, `MaxPriority`), claim jobs before they are due (`IgnoreStartAfter`) and limit active jobs per concurrency group (`GroupConcurrency`).
- **In your transaction.** `FetchOptions.DB`, and the `DB` field of the settle options, run the call in your transaction, so the claim or the settle commits with it.

## Stale attempts

A job is settled only by the attempt that fetched it. If it expired, failed or was fetched again since, `Complete`, `Fail`, `Cancel`, `Touch` and `DeleteJob` leave it alone and return an error wrapping `ErrNotSettled`:

<!-- example: example_fetch_test.go stale -->
```go
// stale holds the job as fetched at attempt 0. It has since been failed and fetched again.
_, err = abayClient.Complete(ctx, "exports", stale, nil, abay.CompleteOptions{})
if errors.Is(err, abay.ErrNotSettled) {
	fmt.Println("attempt", stale[0].RetryCount, "no longer holds the job")
}

// The current attempt can complete it.
res, err := abayClient.Complete(ctx, "exports", current, nil, abay.CompleteOptions{})
if err != nil {
	log.Fatal(err)
}
fmt.Println("attempt", current[0].RetryCount, "completed", res.Affected)
```

- **The rest still settle.** Given several jobs, the call settles the others and returns its result beside the error; `res.Settled` lists them. In your transaction, roll back on this error to undo what else it did with the job.
- **By id.** `CompleteByID`, `FailByID` and the other `ByID` variants act on whatever attempt is current. They never return `ErrNotSettled`; a short `Affected` count shows what they left alone.

What a fetch claims, attempt fencing and how settling wakes workers: [How it works: manual fetch and settle](/run/how-it-works/#manual-fetch-and-settle).
