---
title: "Retries and dead letters"
---

A job whose handler fails runs again, up to the queue's `RetryLimit`. After its last failure it ends `failed`, and can be copied to a dead letter queue.

<!-- example: example_work_test.go retry -->
```go
// A job of this queue runs at most 4 times: the first attempt and 3 retries.
err = abayClient.CreateQueue(ctx, "charge", abay.QueueOptions{RetryLimit: abay.Ptr(3)})
if err != nil {
	log.Fatal(err)
}

_, err = abayClient.WorkJob(ctx, "charge", func(ctx context.Context, job *abay.Job) error {
	attempt := job.RetryCount + 1 // RetryCount is 0 on the first attempt
	if attempt == 1 {
		fmt.Println("attempt 1: provider unavailable")
		return errors.New("provider unavailable") // fails this attempt
	}
	fmt.Printf("attempt %d: charged\n", attempt)
	return nil
}, abay.WorkOptions{})
if err != nil {
	log.Fatal(err)
}

if _, err := abayClient.Send(ctx, "charge", payment{Order: 1001}, abay.SendOptions{}); err != nil {
	log.Fatal(err)
}
```

Output:

<!-- output: example_work_test.go ExampleClient_WorkJob_retry -->
```text
attempt 1: provider unavailable
attempt 2: charged
```

## What happens

1. `RetryLimit: 3` allows 3 retries, so a job of `charge` runs at most 4 times (`RetryLimit + 1`). The default is 2.
2. `Send` creates the job, and the worker runs it. `job.RetryCount` is 0: this is the first attempt.
3. The handler returns an error. The job has retries left, so it moves to the `retry` state rather than `failed`.
4. With no `RetryDelay` (the default), the retry is due at once. The worker runs the job again with `RetryCount` 1. This time the handler returns `nil`, and the job is completed.

## Good to know

- **Every failure counts.** A handler that returns an error, panics or times out fails its jobs, and the supervisor fails a job still active after its `ExpireIn`. Each is retried the same way. The one exception: a [typed queue](/guides/typed-queues/) fails a job whose payload does not decode for good, without retries.
- **Per job.** `SendOptions` has the same four retry fields, for one job. A job copies its queue's settings when it is sent, so a queue change affects only jobs sent afterwards.
- **By hand.** `Retry` moves failed jobs back to `retry` by id, even with no retries left, and `Resume` brings back cancelled ones.

## Backoff

`RetryBackoff` makes each delay about twice the one before, with jitter:

<!-- example: example_work_test.go backoff -->
```go
err = abayClient.CreateQueue(ctx, "webhooks", abay.QueueOptions{
	RetryLimit:    abay.Ptr(5),
	RetryDelay:    10 * time.Second,           // the base delay
	RetryBackoff:  true,                       // about doubles with each retry, with jitter
	RetryDelayMax: abay.Ptr(10 * time.Minute), // and never waits longer than this
})
if err != nil {
	log.Fatal(err)
}
```

- The first retry waits 10 to 20 seconds here, the second 20 to 40, the third 40 to 80, and so on, never more than `RetryDelayMax`.
- `RetryDelayMax` is only valid with `RetryBackoff`. Durations must be whole seconds.

## Dead letter queues

A job that fails for the last time is copied, as a new job with the same data, to its queue's `DeadLetter` queue:

<!-- example: example_work_test.go dead-letter -->
```go
// The dead letter queue must exist first.
if err := abayClient.CreateQueue(ctx, "email.dead", abay.QueueOptions{}); err != nil {
	log.Fatal(err)
}
err = abayClient.CreateQueue(ctx, "email", abay.QueueOptions{
	RetryLimit: abay.Ptr(1),
	DeadLetter: "email.dead", // gets a copy of each job that fails for the last time
})
if err != nil {
	log.Fatal(err)
}

// The Source fields say where a copy came from. They are metadata, read with IncludeMetadata.
_, err = abayClient.WorkJob(ctx, "email.dead", func(ctx context.Context, job *abay.Job) error {
	fmt.Printf("dead letter from %s after %d attempts: %s\n",
		job.SourceName, *job.SourceRetryCount+1, job.Data)
	return nil
}, abay.WorkOptions{IncludeMetadata: true})
if err != nil {
	log.Fatal(err)
}
```

- The dead letter queue must already exist, and cannot be the queue itself.
- The copy's `SourceName`, `SourceID`, `SourceRetryCount` and `SourceOutput` say where it came from (read them with `IncludeMetadata`). `SourceOutput` is what the job failed with.
- Once the cause is fixed, [Redrive](/guides/redrive/) sends the copies back to their queues.

How the retry delay is drawn, and the finer rules: [How it works: retries and dead letters](/run/how-it-works/#retries-and-dead-letters).
