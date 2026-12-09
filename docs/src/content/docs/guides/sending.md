---
title: "Sending"
---

`Send` returns the new job's id. The payload is any value `encoding/json` can marshal.

```go
id, err := abayClient.Send(ctx, "invoice.render", invoice{ID: 1001}, abay.SendOptions{
	Priority:     10,               // higher is fetched first; default 0
	StartAfter:   30 * time.Second, // or StartAt: a time.Time
	SingletonKey: "invoice-1001",   // the key the queue's policy applies to
	RetryLimit:   abay.Ptr(3),      // unset options inherit the queue's settings
})
if err != nil {
	return err
}
if id == "" {
	// The queue's policy, a throttle slot or an existing id refused the job.
}
```

Shorthands for common options:

```go
abayClient.SendAfter(ctx, "reminder", data, time.Hour, abay.SendOptions{})
abayClient.SendAt(ctx, "reminder", data, tomorrow9am, abay.SendOptions{})

// At most one job per key in each one-minute slot (slots are aligned to the Unix epoch).
abayClient.SendThrottled(ctx, "reindex", data, time.Minute, "account-42", abay.SendOptions{})

// As SendThrottled, but a job refused by the current slot goes into the next one, deferred to its
// start. It returns "" only when both slots are taken.
abayClient.SendDebounced(ctx, "reindex", data, time.Minute, "account-42", abay.SendOptions{})
```

`Insert` sends many jobs in one statement and returns the ids of those inserted. Jobs a policy refuses are skipped, so the ids can be fewer than the jobs and are not in their order.

```go
ids, err := abayClient.Insert(ctx, "thumbnails", []abay.JobInsert{
	{Data: image{ID: 1}},
	{Data: image{ID: 2}, Priority: 5},
}, abay.InsertOptions{})
```

**Sending inside your own transaction.** Pass a `pgx.Tx` (or any `abay.DB`: `*pgxpool.Pool`, `*pgx.Conn`, `pgx.Tx`) as `SendOptions.DB`. The job then exists only if your transaction commits, and it is never visible to workers before the data it refers to. abay never begins, commits or rolls back your transaction.

```go
tx, err := pool.Begin(ctx)
if err != nil {
	return err
}
defer tx.Rollback(ctx)

if _, err := tx.Exec(ctx, `INSERT INTO invoices (id, total) VALUES ($1, $2)`, 1001, 4200); err != nil {
	return err
}
if _, err := abayClient.Send(ctx, "invoice.email", invoice{ID: 1001}, abay.SendOptions{DB: tx}); err != nil {
	return err
}
return tx.Commit(ctx)
```

`Insert`, `Fetch`, `Complete`, `Fail`, `Schedule` and the other data methods take the same `DB` option. A job sent in your transaction does not wake this process's workers directly, because abay cannot see when you commit; on a queue with `Notify` set, the NOTIFY sent at commit wakes them (see [Latency](/run/latency/)).

**Deadlocks in your transaction.** On a queue with a policy other than `PolicyStandard`, every job takes an entry in the policy's unique index, and an entry not yet committed makes another writer of the same key wait. So two transactions that each send, `Insert` or `Fetch` jobs of several singleton keys can wait on each other's keys, and PostgreSQL ends one of them with a deadlock error (SQLSTATE `40P01`, `abay.IsTransient` is true). On abay's own pool `Send`, `Insert`, `Flow` and `Fetch` run again by themselves, since the aborted statement changed nothing. In your transaction abay cannot: the deadlock aborted the whole transaction, so the call returns the error and you roll back and run the transaction again. Two ways to make it rare: send each transaction's keys in one sorted order (one `Insert` with the jobs sorted by key, or `Send` calls in key order), and keep transactions that write a policy queue short.
