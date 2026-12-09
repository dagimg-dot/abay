package abay_test

import (
	"context"
	"fmt"
	"log"

	"github.com/dagimg-dot/abay"
)

// A TypedQueue ties a queue to its payload type: Send takes a welcomeEmail and nothing else, and
// the handler receives it already decoded. The embedded *Job carries the rest of the job.
func ExampleTypedQueue() {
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

	if err := abayClient.CreateQueue(ctx, "welcome", abay.QueueOptions{}); err != nil {
		log.Fatal(err)
	}

	// docs:begin typed
	type welcomeEmail struct {
		To   string `json:"to"`
		Name string `json:"name"`
	}
	welcome := abay.NewTypedQueue[welcomeEmail](abayClient, "welcome")

	// Send takes a welcomeEmail and nothing else: any other type does not compile.
	_, err = welcome.Send(ctx, welcomeEmail{To: "ada@example.com", Name: "Ada"}, abay.SendOptions{})
	if err != nil {
		log.Fatal(err)
	}

	// The handler receives the payload already decoded.
	sent := make(chan string, 1)
	_, err = welcome.WorkJob(ctx, func(ctx context.Context, job *abay.TypedJob[welcomeEmail]) error {
		sent <- fmt.Sprintf("to %s: Welcome, %s (attempt %d)", job.Data.To, job.Data.Name, job.RetryCount+1)
		return nil
	}, abay.WorkOptions{})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(<-sent)
	// docs:end typed

	// Output:
	// to ada@example.com: Welcome, Ada (attempt 1)
}

// A payload another writer put on a typed queue that does not decode into its type fails its job
// for good, without retries. Reads return the job with DecodeErr set.
func ExampleTypedQueue_decodeError() {
	url, schema, cleanup := exampleDB()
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

	if err := abayClient.CreateQueue(ctx, "welcome", abay.QueueOptions{RetryLimit: abay.Ptr(3)}); err != nil {
		log.Fatal(err)
	}
	type welcomeEmail struct {
		To   string `json:"to"`
		Name string `json:"name"`
	}
	welcome := abay.NewTypedQueue[welcomeEmail](abayClient, "welcome")
	_, err = welcome.WorkJob(ctx, func(ctx context.Context, job *abay.TypedJob[welcomeEmail]) error {
		fmt.Println("the handler never sees the bad job")
		return nil
	}, abay.WorkOptions{})
	if err != nil {
		log.Fatal(err)
	}

	// docs:begin decode
	// An untyped send can put any JSON on the queue: "to" is not a string here.
	if _, err := abayClient.Send(ctx, "welcome", map[string]any{"to": 42}, abay.SendOptions{}); err != nil {
		log.Fatal(err)
	}
	// docs:end decode
	waitForJobs(url, schema, "welcome", "failed", 1)

	// docs:begin decode

	// Once the welcome worker has fetched it:
	jobs, err := welcome.FindJobs(ctx, abay.FindJobsOptions{})
	if err != nil {
		log.Fatal(err)
	}
	for _, job := range jobs {
		if job.DecodeErr != nil {
			fmt.Printf("%s after %d attempt, payload %s\n", job.State, job.RetryCount+1, job.Job.Data)
		}
	}
	// docs:end decode

	// Output:
	// failed after 1 attempt, payload {"to": 42}
}
