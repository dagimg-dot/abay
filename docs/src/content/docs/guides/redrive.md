---
title: "Redriving dead letter jobs"
---

Once the cause of the failures is fixed, `Redrive` moves the jobs waiting in a dead letter queue back to the queue each came from (its `SourceName`). Each moved job is a new job with a new id, retry count 0 and no output. It takes that queue's current retry, expiry, retention, deletion, heartbeat, policy and dead letter settings, and keeps its data, priority, singleton key and group. Settings the original `Send` set on the job are not restored. `SourceRootID` still names the job `Send` created, however many trips it has made.

```go
// Move back what is in the dead letter queue now, 500 jobs per call.
opts := abay.RedriveOptions{CreatedBefore: time.Now(), Limit: 500}
for {
	res, err := abayClient.Redrive(ctx, "email.dead", opts)
	if err != nil {
		return err
	}
	if res.Moved+res.Conflicted == 0 {
		break
	}
}
left, err := abayClient.PreviewRedrive(ctx, "email.dead", opts)
// left.Unroutable jobs have no source queue to go back to.
```

- **Filters.** `SourceName`, `Data` (payload containment, as in `FindJobs`), `CreatedBefore` and `IDs` narrow what moves. `Destination` sends every matched job to one queue instead, and is the only way to move a job with no source queue. `Limit` caps one call (default 1000), oldest jobs first.
- **Preview.** `PreviewRedrive` with the same options uses the same matching. It reports the queues the jobs would go to (`Destinations`, with counts) and the jobs a redrive would not move (`Unroutable`: no source queue and no `Destination`, a queue that no longer exists, or no singleton key and a `key_strict_fifo` destination). It reads at most `Limit` jobs of each kind instead of counting them all.
- **What moves.** Only jobs still waiting in the dead letter queue (created, or retry). A job its workers already failed stays.
- **Conflicts.** A job the destination's `short`, `stately` or `exclusive` policy refuses, because a job with the same singleton key is already there or moved earlier in the same call, stays in the dead letter queue as failed. Its `Output` says why (`"reason": "redrive_conflict"`, the constant `abay.RedriveConflictReason`). `Retry` it after the job it collided with has finished, and the next redrive moves it. The result's `Conflicted` counts these. The preview cannot see them ahead of time.
- **Missing keys.** A `key_strict_fifo` destination requires a singleton key. A job without one stays in the dead letter queue as failed, with `"reason": "redrive_key_required"` (`abay.RedriveKeyRequiredReason`), and `Conflicted` counts it. The rest of the call still moves. The preview counts such jobs as `Unroutable`. To move one, `Retry` it and redrive it with a `Destination` of another policy. In pg-boss one such job aborts the whole redrive.
- **Safety.** Redrives running at once on one dead letter queue take different jobs. With `RedriveOptions.DB` the move commits or rolls back with your transaction.
- **Wake-ups.** Workers of the queues that received jobs wake at once (see [Latency](/run/latency/)).
