package abay_test

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/dagimg-dot/abay"
)

// A job that failed for the last time waits in the dead letter queue. Once the cause is fixed,
// PreviewRedrive says what a redrive would move, and Redrive moves the jobs back to the queue each
// came from as new jobs with fresh attempts.
func ExampleClient_Redrive() {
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

	if err := abayClient.CreateQueue(ctx, "email.dead", abay.QueueOptions{}); err != nil {
		log.Fatal(err)
	}
	if err := abayClient.CreateQueue(ctx, "email", abay.QueueOptions{RetryLimit: abay.Ptr(0), DeadLetter: "email.dead"}); err != nil {
		log.Fatal(err)
	}
	id, err := abayClient.Send(ctx, "email", map[string]string{"to": "ada@example.com"}, abay.SendOptions{})
	if err != nil {
		log.Fatal(err)
	}
	// The job fails with no retries left, so a copy goes to email.dead.
	if _, err := abayClient.FailByID(ctx, "email", []string{id}, "smtp down", abay.SettleOptions{}); err != nil {
		log.Fatal(err)
	}

	// Drain the jobs that are in the dead letter queue now, 500 at a time.
	opts := abay.RedriveOptions{CreatedBefore: time.Now(), Limit: 500}
	preview, err := abayClient.PreviewRedrive(ctx, "email.dead", opts)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("would move %d, unroutable %d\n", preview.Total-preview.Unroutable, preview.Unroutable)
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

	// Output:
	// would move 1, unroutable 0
	// moved 1 to email
}
