---
title: "Pub/sub"
---

Send a job to every queue subscribed to an event. `Subscribe` adds a queue to an event, and `Publish` sends to all of them at once.

<!-- example: example_pubsub_test.go publish -->
```go
// crm.sync keeps at most one waiting job per SingletonKey.
if err := abayClient.CreateQueue(ctx, "email.welcome", abay.QueueOptions{}); err != nil {
	log.Fatal(err)
}
if err := abayClient.CreateQueue(ctx, "crm.sync", abay.QueueOptions{Policy: abay.PolicyShort}); err != nil {
	log.Fatal(err)
}

// Both queues get a job whenever user.signed-up is published.
for _, queue := range []string{"email.welcome", "crm.sync"} {
	if err := abayClient.Subscribe(ctx, "user.signed-up", queue, abay.SubscribeOptions{}); err != nil {
		log.Fatal(err)
	}
}

res, err := abayClient.Publish(ctx, "user.signed-up", userSignup{UserID: 7}, abay.SendOptions{SingletonKey: "user-7"})
if err != nil {
	log.Fatal(err)
}
for _, job := range res.Jobs {
	fmt.Println("job in", job.Queue)
}

// The same event again: crm.sync still holds a waiting job for user-7, so it drops this one.
res, err = abayClient.Publish(ctx, "user.signed-up", userSignup{UserID: 7}, abay.SendOptions{SingletonKey: "user-7"})
if err != nil {
	log.Fatal(err)
}
fmt.Printf("created %d, dropped by %v\n", len(res.Jobs), res.Dropped)
```

Output:

<!-- output: example_pubsub_test.go ExampleClient_Publish -->
```text
job in crm.sync
job in email.welcome
created 1, dropped by [crm.sync]
```

## What happens

1. `crm.sync` has `PolicyShort`: at most one waiting job per `SingletonKey`.
2. `Subscribe` stores each subscription in the database.
3. `Publish` creates a job in each subscribed queue, as `Send` would, and lists them in `res.Jobs`.
4. The second `Publish` adds a job to `email.welcome`. `crm.sync` already holds one for `user-7`, so it drops this one, and `res.Dropped` names it.

## Good to know

- **Each queue applies its own rules.** The job takes each queue's settings, policy and dead letter queue. The `SendOptions` apply to every queue.
- **All or nothing.** The jobs commit together, and with `SendOptions.DB`, with your transaction.
- **No subscribers.** Publishing an event no queue subscribes to is not an error. The result is empty.
- **`PolicyKeyStrictFIFO` queues** need a `SingletonKey`, or `Publish` creates no job in any queue and returns an error wrapping `ErrInvalidArgument`.
- **Managing subscriptions.** `Unsubscribe` removes one, `GetSubscriptions` lists them, and `DeleteQueue` removes a queue's subscriptions with it.
- **From SQL.** `abay.publish` does the same from a trigger or any client (see [Creating jobs from SQL](/guides/sql/)).

How `Publish` creates the jobs, wakes workers and handles a queue deleted meanwhile: [How it works: pub/sub](/run/how-it-works/#pubsub).
