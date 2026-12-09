---
title: "Workers"
---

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

To get payloads already decoded into a Go type, and to have the compiler check what you send, use a [typed queue](/guides/typed-queues/).

- **Concurrency.** Each of the `LocalConcurrency` workers handles one batch at a time, so at most `LocalConcurrency` handlers of one `Work` call run at once in this process. Every process that calls `Work` adds its own workers; `SELECT ... FOR UPDATE SKIP LOCKED` keeps them from claiming the same job.
- **Handler timeout.** A handler's context ends when the batch has run longer than the largest `ExpireIn` of its jobs (15 minutes by default). The jobs are failed, and `context.Cause(ctx)` is `abay.ErrHandlerTimeout`. A handler that ignores its context keeps its worker from fetching until it returns, and abay emits `WarningHandlerOverrun`.
- **Heartbeats.** On a queue or job with `Heartbeat` set (at least 10 seconds), the worker touches the running jobs every half heartbeat (`WorkOptions.HeartbeatRefresh`). The supervisor fails an active job whose heartbeat is late, so a dead worker is noticed sooner than `ExpireIn`. When a touch finds that a job is no longer held by this worker, that job's context is cancelled with `abay.ErrClaimLost` (`abay.JobContext` gives each job's own context in a batch).
- **Output.** `abay.SetOutput(ctx, v)` stores `v` on the jobs when the handler returns nil. A handler error is stored as the output of a failed job. A JSON object is stored as it is, `null` as no output, and anything else as `{"value": ...}`.
- **Stopping workers.** `OffWork(ctx, queueOrID)` stops the workers of one queue or of one `Work` call and waits until their last batch is settled. `Stop` stops all of them.
