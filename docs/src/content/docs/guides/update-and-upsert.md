---
title: "Updating and upserting"
---

`Update` edits jobs that are still queued. `Upsert` edits them too, and inserts a job when none is queued.

```go
// Keep one queued job per article, carrying the latest body.
res, err := abayClient.Upsert(ctx, "article.publish", article{ID: 42, Body: body}, abay.UpdateOptions{
	SingletonKey: "article-42",
})
if err != nil {
	return err
}
// res.Inserted is 1 for the first call; later calls edit that job and report res.Updated.

// Change one option of a job and keep its payload.
_, err = abayClient.Update(ctx, "article.publish", nil, abay.UpdateOptions{ID: id, Priority: abay.Ptr(5)})
```

- **Which jobs.** Set exactly one of `ID` and `SingletonKey`. Several queued jobs can share a key, for example on a `PolicyStandard` queue or under throttling. `Match` picks among them by creation time: `MatchNewest` (the default), `MatchOldest` or `MatchAll`.
- **Only queued jobs.** A job in state `created` or `retry` can be edited. A job already fetched, or finished, is not, and `Update` then returns an empty result, not an error. `Update` never inserts.
- **Partial edit.** Only the fields you set change: `Priority`, `StartAfter` or `StartAt`, `Group`, `DeadLetter`, `RetryLimit`, `RetryDelay`, `RetryBackoff`, `RetryDelayMax`, `ExpireIn`, `Retention`, `DeleteAfter` and `Heartbeat`. The job's id, state, singleton key and throttle slot never change. `StartAfter: abay.Ptr(time.Duration(0))` makes a deferred job due now. Moving the start time moves the retention deadline with it. `Heartbeat: abay.Ptr(time.Duration(0))` turns heartbeats off, and `DeadLetter: abay.Ptr("")` clears the dead letter queue. `ClearRetryDelayMax: true` removes the backoff cap, since `RetryDelayMax: abay.Ptr(time.Duration(0))` is a cap of 0.
- **The payload.** `nil` keeps it. Any other value replaces it whole; it is never merged into the stored JSON. A value that marshals to JSON `null`, such as `json.RawMessage("null")`, clears it.
- **Upsert and concurrency.** `Upsert` updates; if nothing matched it inserts; if the queue refused that insert it updates again (pg-boss #942). Concurrent `Upsert` calls with one `SingletonKey` agree on one job on every policy: one inserts and the others edit that job. This holds between upserts only. A `Send` with the same key still adds a job wherever the policy allows. On a `PolicyKeyStrictFIFO` queue `Upsert` needs `SingletonKey`.
- **Transactions.** With `UpdateOptions.DB` the change commits with your transaction. An `Upsert` that meets another transaction's new job of the key waits for it and then edits that job, and your transaction stays usable. Under `REPEATABLE READ` or `SERIALIZABLE` it fails with SQLSTATE `40001` instead, for you to retry. On abay's own pool `Upsert` runs in one transaction and retries a `40001` itself, three attempts in all.
- **Wake-ups.** An `Upsert` that inserts wakes workers as `Send` does. An edit that leaves a job due now wakes them too, and an edit that defers a job sets their next-due timer (see [Latency](/run/latency/)).
- **From SQL.** `abay.upsert` does the same from a trigger or any client (see [Creating jobs from SQL](/guides/sql/)).
