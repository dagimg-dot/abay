---
title: "Updating and upserting"
---

Change jobs that are still waiting to run: `Update` edits queued jobs in place, and `Upsert` edits them too, or inserts a job when none is queued.

<!-- example: example_upsert_test.go upsert -->
```go
// Keep one queued job per article, carrying the latest body,
// and publish a minute after the last edit.
for _, body := range []string{"draft", "final"} {
	res, err := abayClient.Upsert(ctx, "article.publish", article{ID: 42, Body: body}, abay.UpdateOptions{
		SingletonKey: "article-42",
		StartAfter:   abay.Ptr(time.Minute),
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("%s: inserted %d, updated %d\n", body, res.Inserted, res.Updated)
}

// Change one option of that job and keep its payload (data nil).
res, err := abayClient.Update(ctx, "article.publish", nil, abay.UpdateOptions{
	SingletonKey: "article-42",
	Priority:     abay.Ptr(5),
})
if err != nil {
	log.Fatal(err)
}

job, err := abayClient.GetJob(ctx, "article.publish", res.Jobs[0], abay.GetJobOptions{})
if err != nil {
	log.Fatal(err)
}
fmt.Printf("updated %d: priority %d, data %s\n", res.Updated, job.Priority, job.Data)
```

Output:

<!-- output: example_upsert_test.go ExampleClient_Upsert -->
```text
draft: inserted 1, updated 0
final: inserted 0, updated 1
updated 1: priority 5, data {"id": 42, "body": "final"}
```

## What happens

1. The first `Upsert` finds no queued job with the key `article-42`, so it inserts one, due in a minute.
2. The second `Upsert` finds that job and edits it: the new article replaces the payload, and the start time moves to a minute from now.
3. `Update` with `nil` data finds the job by its `SingletonKey` and changes only its priority.
4. `GetJob` shows priority 5 and the final body.

## Good to know

- **Which jobs.** Set exactly one of `ID` and `SingletonKey`. When several queued jobs share a key, `Match` picks the newest (`MatchNewest`, the default), the oldest (`MatchOldest`) or all of them (`MatchAll`).
- **Only queued jobs.** Only jobs in state `created` or `retry` can be edited. For a job already fetched, or finished, `Update` returns an empty result, not an error; it never inserts.
- **Partial edit.** Only the fields you set change, and the job's id, state, singleton key and throttle slot never do. `StartAfter: abay.Ptr(time.Duration(0))` makes a deferred job due now.
- **The payload.** `nil` keeps it. Any other value replaces it whole; it is never merged into the stored JSON.
- **One job per key.** Concurrent `Upsert` calls with one `SingletonKey` agree on one job: one inserts and the others edit it. A `Send` with the same key can still add a job wherever the queue's policy allows.
- **In your transaction.** With `UpdateOptions.DB` the change commits with your transaction. Under `REPEATABLE READ` or `SERIALIZABLE`, a concurrent `Upsert` of the same key can fail it with SQLSTATE `40001`, for you to retry.

From SQL, `abay.upsert` does the same as `Upsert`, from a trigger or any client (see [Creating jobs from SQL](/guides/sql/)).

Every field `Update` can change, how upserts agree on one job, and wake-ups: [How it works: update and upsert](/run/how-it-works/#update-and-upsert).
