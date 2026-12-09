---
title: "Pub/sub"
---

`Subscribe` stores that a queue receives a job whenever an event is published. `Publish` sends one job to every queue subscribed to the event.

```go
for _, queue := range []string{"email.welcome", "crm.sync"} {
	if err := abayClient.Subscribe(ctx, "user.signed-up", queue, abay.SubscribeOptions{}); err != nil {
		return err
	}
}

res, err := abayClient.Publish(ctx, "user.signed-up", signup{UserID: 7}, abay.SendOptions{SingletonKey: "user-7"})
if err != nil {
	return err
}
for _, job := range res.Jobs {
	// job.Queue received the job job.ID.
}
// res.Dropped names the queues whose policy, a throttle slot or an existing id refused the job.
```

- **Each queue as `Send` would.** The job takes each queue's settings, policy and dead letter queue. The `SendOptions` apply to every queue; `ID`, when set, is the job's id in each of them. A queue that drops the job does not stop the others from getting it.
- **One statement.** The jobs for all subscribed queues are created by one statement, so they commit together or not at all. With `SendOptions.DB` they commit with your transaction. pg-boss sends to each queue separately; this is an abay addition.
- **No subscribers.** Publishing an event no queue subscribes to is not an error. The result is empty.
- **`PolicyKeyStrictFIFO` queues** need a `SingletonKey`. When one is subscribed and the key is unset, `Publish` creates no job in any queue and returns an error wrapping `ErrInvalidArgument`.
- **Managing subscriptions.** Subscribing again is not an error. `Unsubscribe` removes one subscription, and `DeleteQueue` removes a queue's subscriptions with it. `GetSubscriptions` lists them in event and queue order, filtered by `Event` and paged with `Limit` and `After`. All of them take a `DB` option.
- **Wake-ups.** Workers of the queues that received a job wake at once (see [Latency](/run/latency/)).
- **From SQL.** `abay.publish` does the same from a trigger or any client (see [Creating jobs from SQL](/guides/sql/)).
