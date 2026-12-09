---
title: "Retries and dead letters"
---

A failed job with retries left moves to the `retry` state and runs again after its retry delay; otherwise it ends `failed`. `RetryLimit` (default 2) counts retries, so a job runs at most `RetryLimit + 1` times. `Job.RetryCount` tells the handler which attempt is running (0 for the first).

```go
err := abayClient.CreateQueue(ctx, "email.dead", abay.QueueOptions{})
err = abayClient.CreateQueue(ctx, "email", abay.QueueOptions{
	RetryLimit:    abay.Ptr(5),
	RetryDelay:    10 * time.Second,           // the delay, or the base of the backoff
	RetryBackoff:  true,                       // exponential delays with jitter
	RetryDelayMax: abay.Ptr(10 * time.Minute), // cap on the backoff delay
	DeadLetter:    "email.dead",               // must already exist
})
```

With `RetryBackoff`, the delay before retry number `c+1` is drawn at random from `[base * 2^c, base * 2^(c+1))` seconds, where `base` is `RetryDelay` (at least one second), capped by `RetryDelayMax`. A job that fails for the last time on a queue with a dead letter queue is copied there as a new job with the same data; the copy's `SourceName`, `SourceID`, `SourceRetryCount` and `SourceOutput` say where it came from (read them with `IncludeMetadata`). `Retry` moves failed jobs back to `retry` by id, and `Resume` brings back cancelled ones.
