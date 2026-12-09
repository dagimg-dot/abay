---
title: "Sending"
---

`Send` stores a job on a queue and returns its id. The payload is any value `encoding/json` can marshal.

<!-- example: example_send_test.go send -->
```go
id, err := abayClient.Send(ctx, "invoice.render", invoice{ID: 1001}, abay.SendOptions{
	Priority:   10,               // higher is fetched first; default 0
	StartAfter: 30 * time.Second, // or StartAt: a time.Time
	RetryLimit: abay.Ptr(3),      // unset options come from the queue
})
if err != nil {
	log.Fatal(err)
}

job, err := abayClient.GetJob(ctx, "invoice.render", id, abay.GetJobOptions{})
if err != nil {
	log.Fatal(err)
}
fmt.Printf("%s, priority %d, %d retries\n", job.State, job.Priority, job.RetryLimit)
fmt.Println("starts", job.StartAfter.Sub(job.CreatedOn).Round(time.Second), "after it was sent")
```

Output:

<!-- output: example_send_test.go ExampleClient_Send -->
```text
created, priority 10, 3 retries
starts 30s after it was sent
```

## What happens

1. `Send` stores a job with the payload `{"id": 1001}` on the `invoice.render` queue, which must already exist.
2. `Priority`, `StartAfter` and `RetryLimit` apply to this job only. Options left unset come from the queue.
3. The job waits as `created` for 30 seconds. Then workers fetch it ahead of jobs with a lower priority.
4. `GetJob` reads it back, with the settings it was sent with.

## Good to know

- **An empty id.** `""` with a nil error means no job was created: the queue's [policy](/guides/queues-and-policies/), a throttle slot or an existing job with the same `ID` refused it.
- **Errors.** A queue that does not exist is `ErrQueueNotFound`. A bad option or payload is `ErrInvalidArgument`.
- **Settings are copied.** A later `UpdateQueue` does not change jobs already sent. Durations must be whole seconds, except `StartAfter`.
- **Shortcuts.** `SendAfter` and `SendAt` set the start time. `SendThrottled` allows one job per key in each time slot, and `SendDebounced` moves a job its slot refuses to the next slot.

## Many jobs at once

`Insert` sends many jobs in one statement:

<!-- example: example_send_test.go insert -->
```go
ids, err := abayClient.Insert(ctx, "thumbnails", []abay.JobInsert{
	{Data: image{ID: 1}},
	{Data: image{ID: 2}, Priority: 5}, // each job takes its own options
}, abay.InsertOptions{})
if err != nil {
	log.Fatal(err)
}
fmt.Println("inserted", len(ids), "jobs")
```

It returns the ids of the jobs inserted. Refused jobs are skipped, so there can be fewer ids than jobs, and they are not in the jobs' order.

## In your transaction

Pass your transaction as `SendOptions.DB`, and the job exists only if it commits:

<!-- example: example_send_test.go transaction -->
```go
tx, err := pool.Begin(ctx)
if err != nil {
	log.Fatal(err)
}
defer tx.Rollback(ctx) // does nothing after Commit

if _, err := tx.Exec(ctx, `INSERT INTO invoices (id, total) VALUES ($1, $2)`, 1001, 4200); err != nil {
	log.Fatal(err)
}
// The email job commits, or rolls back, with the invoice.
id, err := abayClient.Send(ctx, "invoice.email", invoice{ID: 1001}, abay.SendOptions{DB: tx})
if err != nil {
	log.Fatal(err)
}
if err := tx.Commit(ctx); err != nil {
	log.Fatal(err)
}
```

- abay never commits or rolls back your transaction. `Insert`, `Fetch`, `Complete` and the other data methods take the same `DB` option.
- Your commit wakes workers only on a queue with `Notify` set. Otherwise they find the job at their next poll (see [Latency](/run/latency/)).
- With a policy other than `PolicyStandard`, two transactions that send several singleton keys can deadlock. Roll back and run yours again.

Throttle slots, transactions and deadlocks in detail: [How it works: sending](/run/how-it-works/#sending).
