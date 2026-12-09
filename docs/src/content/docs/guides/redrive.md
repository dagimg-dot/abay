---
title: "Redriving dead letter jobs"
---

Send dead letter jobs back to work once the cause of their failures is fixed: `Redrive` moves the jobs waiting in a dead letter queue back to the queue each came from.

<!-- example: example_redrive_test.go redrive -->
```go
// The mail server is back: move what is in email.dead now back to email, 500 jobs per call.
opts := abay.RedriveOptions{CreatedBefore: time.Now(), Limit: 500}
for {
	res, err := abayClient.Redrive(ctx, "email.dead", opts)
	if err != nil {
		log.Fatal(err)
	}
	if res.Moved+res.Conflicted == 0 {
		break
	}
	for _, d := range res.Destinations {
		fmt.Printf("moved %d to %s\n", d.Count, d.Name)
	}
}

// The email worker takes the moved job as a new job, with the same data.
sent := make(chan string, 1)
_, err = abayClient.WorkJob(ctx, "email", func(ctx context.Context, job *abay.Job) error {
	var m outgoingEmail
	if err := job.Unmarshal(&m); err != nil {
		return err
	}
	sent <- "sent to " + m.To
	return nil
}, abay.WorkOptions{})
if err != nil {
	log.Fatal(err)
}
fmt.Println(<-sent)
```

Output:

<!-- output: example_redrive_test.go ExampleClient_Redrive -->
```text
moved 1 to email
sent to ada@example.com
```

## What happens

1. The `email` queue has `DeadLetter: "email.dead"` and no retries, so a job that failed while the mail server was down waits in `email.dead`.
2. Each `Redrive` call moves up to `Limit` jobs, oldest first, back to `email`. Each one becomes a new job there, with a new id, retry count 0 and no output. `CreatedBefore` keeps jobs that reach `email.dead` while the loop runs out of it.
3. `res.Destinations` says how many jobs each queue received. The loop stops when a call neither moves nor refuses a job.
4. The `email` worker takes the new job like any other job and sends the mail.

## Good to know

- **What the new job keeps.** It keeps its data, priority, singleton key and group. Retries, expiry, retention and the other settings come from the destination queue as it is now, not from the original `Send`.
- **Choosing jobs.** `SourceName`, `Data` (payload containment, as in `FindJobs`), `CreatedBefore` and `IDs` narrow what moves. `Destination` sends every matched job to one queue instead; `Limit` defaults to 1000.
- **Check first.** `PreviewRedrive` with the same options moves nothing and reports where the jobs would go (`Destinations`) and how many would stay (`Unroutable`), such as jobs with no source queue and no `Destination`.
- **Only waiting jobs.** Only jobs still waiting in the dead letter queue (created, or retry) move. A job its workers already failed stays.
- **Refused jobs.** A job the destination refuses, because its policy already holds a job with the same singleton key, usually stays in the dead letter queue as failed, and `res.Conflicted` counts it. Its `Output` has `"reason": "redrive_conflict"`: `Retry` it once the other job has finished, and the next redrive moves it.
- **In your transaction.** With `RedriveOptions.DB` the move commits or rolls back with your transaction. Redrives running at once on one dead letter queue take different jobs.

Which jobs move, conflicts, `PolicyKeyStrictFIFO` destinations and wake-ups: [How it works: redrive](/run/how-it-works/#redrive).
