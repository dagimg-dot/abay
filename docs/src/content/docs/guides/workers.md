---
title: "Workers"
---

Run your code on the jobs of a queue: `Work` starts workers that fetch jobs and pass them to your handler. Returning `nil` completes the jobs; returning an error fails them, and they are [retried](/guides/retries/) if they have retries left.

<!-- example: example_work_test.go work -->
```go
// Each handler call gets up to 10 jobs, and up to 2 calls run at once in this process.
_, err = abayClient.Work(ctx, "thumbnails", func(ctx context.Context, jobs []*abay.Job) error {
	for _, job := range jobs {
		var img image
		if err := job.Unmarshal(&img); err != nil {
			return err // fails every job of the batch
		}
		resize(img)
	}
	return nil // completes every job of the batch
}, abay.WorkOptions{BatchSize: 10, LocalConcurrency: 2})
if err != nil {
	log.Fatal(err)
}

// Insert sends many jobs in one statement.
uploads := make([]abay.JobInsert, 25)
for i := range uploads {
	uploads[i] = abay.JobInsert{Data: image{Path: fmt.Sprintf("uploads/%d.png", i+1), KB: i + 1}}
}
ids, err := abayClient.Insert(ctx, "thumbnails", uploads, abay.InsertOptions{})
if err != nil {
	log.Fatal(err)
}
fmt.Println("inserted", len(ids))

resized.Wait() // until resize has run for all 25
fmt.Printf("resized %d images, %d KB\n", count.Load(), kb.Load())
```

Output:

<!-- output: example_work_test.go ExampleClient_Work -->
```text
inserted 25
resized 25 images, 325 KB
```

## What happens

1. `Work` starts 2 workers on `thumbnails` (`LocalConcurrency: 2`). Each fetches up to 10 jobs at a time (`BatchSize: 10`) and passes them to the handler in one call.
2. `Insert` sends the 25 jobs in one statement, and the idle workers in this process wake up at once.
3. Each handler call decodes every job's payload with `job.Unmarshal` and resizes the image. It returns `nil`, so every job of its batch is completed. An error would fail every job of the batch.
4. The jobs arrive in batches of at most 10. A worker whose batch was full fetches again at once. An idle worker waits to be woken, or fetches again after its `PollingInterval` (2 s by default).
5. Once all 25 are resized, the example prints their count and total size.

## Good to know

- **Concurrency.** Each worker handles one batch at a time, so at most `LocalConcurrency` handlers of one `Work` call run at once in this process. Every process that calls `Work` adds its own workers, and each job goes to one of them.
- **Panics.** A panic in the handler is recovered and fails the batch with a `*abay.PanicError`.
- **Handler timeout.** The handler's context ends when the batch has run longer than the largest `ExpireIn` of its jobs (15 minutes by default). The jobs are failed, and `context.Cause(ctx)` is `abay.ErrHandlerTimeout`. Return when the context is done: the worker fetches nothing until the handler returns.
- **Safe to repeat.** A job may run more than once, for example after a timeout or a crash, so make handlers safe to repeat.
- **Heartbeats.** With `Heartbeat` set on the queue or job (at least 10 seconds), the worker reports that its jobs are alive, so the jobs of a dead worker fail sooner than `ExpireIn`.
- **Stopping workers.** `OffWork(ctx, queueOrID)` stops the workers of one queue or of one `Work` call and waits until their last batch is settled. `Stop` stops all of them.

## One job at a time

`WorkJob` takes a handler for a single job (`BatchSize` 0 or 1). `abay.SetOutput` stores a result on the job when the handler returns `nil`:

<!-- example: example_work_test.go workjob -->
```go
_, err = abayClient.WorkJob(ctx, "invoice.render", func(ctx context.Context, job *abay.Job) error {
	var inv invoice
	if err := job.Unmarshal(&inv); err != nil {
		return err
	}
	// Render the PDF, then store where it is on the completed job.
	return abay.SetOutput(ctx, map[string]string{"pdf": fmt.Sprintf("invoices/%d.pdf", inv.Number)})
}, abay.WorkOptions{})
if err != nil {
	log.Fatal(err)
}
```

- `SetOutput` stores a JSON object as it is, and any other value as `{"value": ...}`. A handler error is stored as the output of a failed job. Read either in `Job.Output`.
- To get payloads already decoded into a Go type, and to have the compiler check what you send, use a [typed queue](/guides/typed-queues/).

How workers fetch, wake up and settle jobs, and the finer rules: [How it works: workers](/run/how-it-works/#workers).
