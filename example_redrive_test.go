package abay_test

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/dagimg-dot/abay"
)

type outgoingEmail struct {
	To string `json:"to"`
}

// A job that failed for the last time waits in the dead letter queue. Once the cause is fixed,
// Redrive moves the jobs back to the queue each came from as new jobs with fresh attempts, and the
// queue's workers take them like any other job.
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
	if err := abayClient.CreateQueue(ctx, "email", abay.QueueOptions{RetryLimit: abay.Ptr(0), DeadLetter: "email.dead", Notify: true}); err != nil {
		log.Fatal(err)
	}
	id, err := abayClient.Send(ctx, "email", outgoingEmail{To: "ada@example.com"}, abay.SendOptions{})
	if err != nil {
		log.Fatal(err)
	}
	// The job fails with no retries left, so a copy goes to email.dead.
	if _, err := abayClient.FailByID(ctx, "email", []string{id}, "smtp down", abay.SettleOptions{}); err != nil {
		log.Fatal(err)
	}

	// docs:begin redrive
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
	// docs:end redrive

	// Output:
	// moved 1 to email
	// sent to ada@example.com
}
