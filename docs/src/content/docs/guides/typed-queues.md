---
title: "Typed queues"
---

A `TypedQueue[T]` ties a queue to one Go payload type: `Send` takes only a `T`, and handlers receive it already decoded.

<!-- example: example_typed_test.go typed -->
```go
type welcomeEmail struct {
	To   string `json:"to"`
	Name string `json:"name"`
}
welcome := abay.NewTypedQueue[welcomeEmail](abayClient, "welcome")

// Send takes a welcomeEmail and nothing else: any other type does not compile.
_, err = welcome.Send(ctx, welcomeEmail{To: "ada@example.com", Name: "Ada"}, abay.SendOptions{})
if err != nil {
	log.Fatal(err)
}

// The handler receives the payload already decoded.
sent := make(chan string, 1)
_, err = welcome.WorkJob(ctx, func(ctx context.Context, job *abay.TypedJob[welcomeEmail]) error {
	sent <- fmt.Sprintf("to %s: Welcome, %s (attempt %d)", job.Data.To, job.Data.Name, job.RetryCount+1)
	return nil
}, abay.WorkOptions{})
if err != nil {
	log.Fatal(err)
}
fmt.Println(<-sent)
```

Output:

<!-- output: example_typed_test.go ExampleTypedQueue -->
```text
to ada@example.com: Welcome, Ada (attempt 1)
```

## What happens

1. `NewTypedQueue` ties the existing `welcome` queue to `welcomeEmail`. It does not create the queue.
2. `Send` sends the `welcomeEmail` as JSON. A value of another type does not compile.
3. The `WorkJob` handler receives a `TypedJob` with the decoded payload in `job.Data`.
4. The rest of the job comes from the embedded `*Job`, such as `job.RetryCount`.

## Good to know

- **The same methods.** `Send`, `SendAfter`, `SendAt`, `SendThrottled`, `SendDebounced`, `Insert`, `Schedule`, `ScheduleEvery`, `Update`, `Upsert`, `Work`, `WorkJob`, `Fetch`, `GetJob` and `FindJobs` work as on `Client`. `Client()` returns the client for the rest.
- **Pass `job.Job` on** to `Complete`, `Fail`, `Touch` and `JobContext`. `job.Job.Data` still holds the JSON.
- **No state.** Declare a `TypedQueue` wherever it is convenient.
- **Insert and flows.** `Insert` takes `[]abay.TypedInsert[T]`; leave its embedded `JobInsert.Data` nil. `FlowJob(key, data)` returns a job for `Client.Flow`.
- **Update and Upsert** take `*T`: `nil` keeps the stored payload, anything else replaces it.
- **Untyped outputs.** Outputs (`Complete`, `SetOutput`, `Job.Output`) and `Publish` stay untyped.

## Payloads that do not decode

Other writers, such as the [SQL API](/guides/sql/) or the untyped `Client` methods, can put any JSON on the queue. A job whose payload does not decode into `T` is failed **for good**, without retries, since every attempt would fail the same way:

<!-- example: example_typed_test.go decode -->
```go
// An untyped send can put any JSON on the queue: "to" is not a string here.
if _, err := abayClient.Send(ctx, "welcome", map[string]any{"to": 42}, abay.SendOptions{}); err != nil {
	log.Fatal(err)
}

// Once the welcome worker has fetched it:
jobs, err := welcome.FindJobs(ctx, abay.FindJobsOptions{})
if err != nil {
	log.Fatal(err)
}
for _, job := range jobs {
	if job.DecodeErr != nil {
		fmt.Printf("%s after %d attempt, payload %s\n", job.State, job.RetryCount+1, job.Job.Data)
	}
}
```

Output:

<!-- output: example_typed_test.go ExampleTypedQueue_decodeError -->
```text
failed after 1 attempt, payload {"to": 42}
```

- `Work`, `WorkJob` and `Fetch` fail such a job alone, with a `*abay.DecodeError` as its output, and hand out the others. A dead letter queue gets a copy to fix and [redrive](/guides/redrive/).
- `GetJob` and `FindJobs` only read: they return it with `DecodeErr` set and `Data` left empty.

How such jobs are failed, also in your transaction: [How it works: typed queues](/run/how-it-works/#typed-queues).
