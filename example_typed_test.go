package abay_test

import (
	"context"
	"fmt"
	"log"

	"github.com/dagimg-dot/abay"
)

type welcomeEmail struct {
	To   string `json:"to"`
	Name string `json:"name"`
}

// A TypedQueue ties a queue to its payload type: Send takes a welcomeEmail and nothing else, and
// the handler receives it already decoded. The embedded *Job carries the rest of the job.
func ExampleTypedQueue() {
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

	if err := abayClient.CreateQueue(ctx, "welcome", abay.QueueOptions{}); err != nil {
		log.Fatal(err)
	}
	welcome := abay.NewTypedQueue[welcomeEmail](abayClient, "welcome")

	sent := make(chan struct{})
	_, err = welcome.WorkJob(ctx, func(ctx context.Context, job *abay.TypedJob[welcomeEmail]) error {
		fmt.Printf("to %s: welcome, %s (attempt %d)\n", job.Data.To, job.Data.Name, job.RetryCount+1)
		close(sent)
		return nil
	}, abay.WorkOptions{})
	if err != nil {
		log.Fatal(err)
	}

	if _, err := welcome.Send(ctx, welcomeEmail{To: "ada@example.com", Name: "Ada"}, abay.SendOptions{}); err != nil {
		log.Fatal(err)
	}
	<-sent

	// Output:
	// to ada@example.com: welcome, Ada (attempt 1)
}
