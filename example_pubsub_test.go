package abay_test

import (
	"context"
	"fmt"
	"log"

	"github.com/dagimg-dot/abay"
)

// Two queues subscribe to an event, and one Publish sends a job to each in one statement. Each
// queue applies its own policy: crm.sync has the short policy and already holds a queued job for
// the key, so it drops the second publish while email.welcome takes it.
func ExampleClient_Publish() {
	url, schema, cleanup := exampleDB() // the test database and a throwaway schema
	defer cleanup()
	ctx := context.Background()

	abayClient, err := abay.New(abay.Config{ConnString: url, Schema: schema})
	if err != nil {
		log.Fatal(err)
	}
	if err := abayClient.Start(ctx); err != nil {
		log.Fatal(err)
	}
	defer abayClient.Stop(ctx)

	if err := abayClient.CreateQueue(ctx, "email.welcome", abay.QueueOptions{}); err != nil {
		log.Fatal(err)
	}
	if err := abayClient.CreateQueue(ctx, "crm.sync", abay.QueueOptions{Policy: abay.PolicyShort}); err != nil {
		log.Fatal(err)
	}
	for _, queue := range []string{"email.welcome", "crm.sync"} {
		if err := abayClient.Subscribe(ctx, "user.signed-up", queue, abay.SubscribeOptions{}); err != nil {
			log.Fatal(err)
		}
	}
	subs, err := abayClient.GetSubscriptions(ctx, abay.GetSubscriptionsOptions{Event: "user.signed-up"})
	if err != nil {
		log.Fatal(err)
	}
	for _, s := range subs {
		fmt.Printf("%s -> %s\n", s.Event, s.Queue)
	}

	signup := map[string]int{"userId": 7}
	res, err := abayClient.Publish(ctx, "user.signed-up", signup, abay.SendOptions{SingletonKey: "user-7"})
	if err != nil {
		log.Fatal(err)
	}
	for _, j := range res.Jobs {
		fmt.Printf("job in %s\n", j.Queue)
	}
	res, err = abayClient.Publish(ctx, "user.signed-up", signup, abay.SendOptions{SingletonKey: "user-7"})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("created %d, dropped by %v\n", len(res.Jobs), res.Dropped)

	// Output:
	// user.signed-up -> crm.sync
	// user.signed-up -> email.welcome
	// job in crm.sync
	// job in email.welcome
	// created 1, dropped by [crm.sync]
}
