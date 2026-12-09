---
title: "Typed queues"
---

The `Client` methods take a payload as `any` and hand it back as raw JSON (`Job.Data`), so nothing stops a job of the wrong shape from reaching a queue, and every handler decodes by hand. A `TypedQueue[T]` ties a queue's name to one payload type, once:

```go
type welcomeEmail struct {
	To   string `json:"to"`
	Name string `json:"name"`
}

welcome := abay.NewTypedQueue[welcomeEmail](abayClient, "welcome")

// Send takes a welcomeEmail and nothing else: any other type does not compile.
id, err := welcome.Send(ctx, welcomeEmail{To: "ada@example.com", Name: "Ada"}, abay.SendOptions{})

// The handler receives the payload already decoded.
_, err = welcome.WorkJob(ctx, func(ctx context.Context, job *abay.TypedJob[welcomeEmail]) error {
	return mailer.Send(ctx, job.Data.To, "Welcome, "+job.Data.Name)
}, abay.WorkOptions{})
```

A `TypedQueue` keeps no state and does not create its queue (use `CreateQueue`), so declare it wherever it is convenient. Each method wraps the `Client` method of the same name and works the same way, except for payloads that do not decode (below): `Send`, `SendAfter`, `SendAt`, `SendThrottled`, `SendDebounced`, `Insert`, `Schedule`, `ScheduleEvery`, `Update`, `Upsert`, `Work`, `WorkJob`, `Fetch`, `GetJob` and `FindJobs`. `Client()` returns the client for everything else.

**`TypedJob[T]`** embeds the `*Job`, so `job.ID`, `job.RetryCount` and the metadata fields read as before. Pass `job.Job` wherever a `*Job` is taken: `Complete`, `Fail`, `Touch`, `JobContext`. `job.Data` is the decoded `T`, and `job.Job.Data` still holds the JSON.

```go
jobs, err := welcome.Fetch(ctx, abay.FetchOptions{BatchSize: 10})
for _, job := range jobs {
	// ... use job.Data ...
	_, err = abayClient.Complete(ctx, welcome.Name(), []*abay.Job{job.Job}, nil, abay.CompleteOptions{})
}
```

**Insert and flows.** `Insert` takes `[]abay.TypedInsert[T]`: the payload in `Data`, and the job's settings in the embedded `JobInsert`, whose own `Data` must stay nil (`Insert` returns `ErrInvalidArgument` otherwise; the compiler cannot check this one). `FlowJob(key, data)` returns an `abay.FlowJob` bound for this queue with the payload set; add its `DependsOn` and pass it to `Client.Flow`.

```go
ids, err := welcome.Insert(ctx, []abay.TypedInsert[welcomeEmail]{
	{Data: welcomeEmail{To: "ada@example.com"}},
	{Data: welcomeEmail{To: "alan@example.com"}, JobInsert: abay.JobInsert{Priority: 5}},
}, abay.InsertOptions{})
```

**Update and Upsert** take `*T`: `nil` leaves the stored payload as it is, and any other value replaces it whole.

## Payloads that do not decode

T describes what Go sends, but other writers can still put any JSON on the queue: a pg-boss client, the [SQL API](/guides/sql/), or the untyped `Client` methods. A payload that does not decode into `T` is described by a `*abay.DecodeError`, which holds the queue, the type, the job as read (payload still in `Job.Data`) and the `encoding/json` error.

Such a job would fail the same way on every attempt, so a typed queue fails it **for good**: it skips its remaining retries, ends `failed` with the `DecodeError` as its output, and, when the queue has a dead letter queue, a copy goes there with the payload intact, ready to inspect, fix and [redrive](/guides/redrive/).

- **`Work` and `WorkJob`** fail that job on its own before the handler runs. The rest of the batch still reaches the handler, and the handler is not called when nothing is left.
- **`Fetch`** fails such a job at once, fenced to the attempt it fetched, and leaves it out of the result. With `FetchOptions.DB` the fail runs in your transaction, and if it errors `Fetch` returns that error, since your transaction is then aborted. On abay's own pool such an error goes to `OnError` and the decoded jobs are returned all the same.
- **`GetJob` and `FindJobs`** only read, so they never fail over a payload: the job comes back with `DecodeErr` set and `Data` left at its zero value. `FindJobs` keeps every job in order, so paging by the last id works as usual.

```go
jobs, err := welcome.FindJobs(ctx, abay.FindJobsOptions{})
for _, job := range jobs {
	if job.DecodeErr != nil {
		log.Printf("job %s has a bad payload: %s", job.ID, job.Job.Data)
	}
}
```

A job with no payload, and a nil pointer, map or slice sent as `T`, decodes as the zero value of `T`. Outputs (`Complete`, `SetOutput`, `Job.Output`) and `Publish` stay untyped.
