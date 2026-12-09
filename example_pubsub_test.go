package abay_test

import (
	"context"
	"fmt"
	"log"

	"github.com/dagimg-dot/abay"
)

type userSignup struct {
	UserID int `json:"userId"`
}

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

	// docs:begin publish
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
	// docs:end publish

	// Output:
	// job in crm.sync
	// job in email.welcome
	// created 1, dropped by [crm.sync]
}
