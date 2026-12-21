---
title: "Workers"
---

Run your code on the jobs of a queue: `WorkJob` starts workers that fetch jobs and pass each one to your handler. Returning `nil` completes the job; returning an error fails it, and it is [retried](/guides/retries/) if it has retries left.

<!-- example: example_work_test.go workjob -->
```go
// One handler call per job; up to 4 run at once in this process.
_, err = abayClient.WorkJob(ctx, "invoice.render", func(ctx context.Context, job *abay.Job) error {
	var inv invoice
	if err := job.Unmarshal(&inv); err != nil {
		return err // fails the job; it is retried if it has retries left
	}
	// Render the PDF, then store where it is on the completed job.
	return abay.SetOutput(ctx, map[string]string{"pdf": fmt.Sprintf("invoices/%d.pdf", inv.Number)})
}, abay.WorkOptions{LocalConcurrency: 4})
if err != nil {
	log.Fatal(err)
}

id, err := abayClient.Send(ctx, "invoice.render", invoice{Number: 1001}, abay.SendOptions{})
if err != nil {
	log.Fatal(err)
}

// Once a worker has run it:
job, err := abayClient.GetJob(ctx, "invoice.render", id, abay.GetJobOptions{})
if err != nil {
	log.Fatal(err)
}
fmt.Println(job.State, string(job.Output))
```

Output:

<!-- output: example_work_test.go ExampleClient_WorkJob -->
```text
completed {"pdf": "invoices/1001.pdf"}
```

## What happens

1. `WorkJob` starts 4 workers on `invoice.render` (`LocalConcurrency: 4`). Each fetches one job at a time and passes it to the handler.
2. `Send` creates the job, and the idle workers in this process wake up at once.
3. The handler decodes the payload with `job.Unmarshal`, renders the invoice and returns `abay.SetOutput(...)`, which is `nil`, so the job is completed with that output.
4. An idle worker waits to be woken, or fetches again after its `PollingInterval` (2 s by default).
5. `GetJob` reads the completed job and its output.

- `SetOutput` stores a JSON object as it is, and any other value as `{"value": ...}`. A handler error is stored as the output of a failed job. Read either in `Job.Output`.
- To get payloads already decoded into a Go type, and to have the compiler check what you send, use a [typed queue](/guides/typed-queues/).

## Good to know

- **Concurrency.** Each worker handles one job (or one batch) at a time, so at most `LocalConcurrency` handlers of one `WorkJob` or `Work` call run at once in this process. Every process that calls it adds its own workers, and each job goes to one of them.
- **Panics.** A panic in the handler is recovered and fails the job with a `*abay.PanicError`.
- **Handler timeout.** The handler's context ends when the job has run longer than its `ExpireIn` (15 minutes by default). The job is failed, and `context.Cause(ctx)` is `abay.ErrHandlerTimeout`. Return when the context is done: the worker fetches nothing until the handler returns.
- **Safe to repeat.** A job may run more than once, for example after a timeout or a crash, so make handlers safe to repeat.
- **Heartbeats.** With `Heartbeat` set on the queue or job (at least 10 seconds), the worker reports that its jobs are alive, so the jobs of a dead worker fail sooner than `ExpireIn`.
- **Stopping workers.** `OffWork(ctx, queueOrID)` stops the workers of one queue or of one `WorkJob` or `Work` call and waits until their last job is settled. `Stop` stops all of them.
- **Watching workers.** `WipData()` lists the workers of this process and what each did last, without a query. See [Worker health](/run/operations/#worker-health).

## Batches (`Work`)

`Work` passes up to `BatchSize` jobs to one handler call. **Returning an error fails every job of the batch**, and returning `nil` completes them all. Use `Work` when the handler really processes the jobs together, for example in one bulk insert; otherwise use `WorkJob` with `LocalConcurrency`.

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

1. `Work` starts 2 workers on `thumbnails` (`LocalConcurrency: 2`). Each fetches up to 10 jobs at a time (`BatchSize: 10`) and passes them to the handler in one call.
2. `Insert` sends the 25 jobs in one statement, and the idle workers in this process wake up at once.
3. The jobs arrive in batches of at most 10. A worker whose batch was full fetches again at once.
4. A batch's handler context ends when the batch has run longer than the largest `ExpireIn` of its jobs.

How workers fetch, wake up and settle jobs, and the finer rules: [How it works: workers](/run/how-it-works/#workers).
