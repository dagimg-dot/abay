package abay_test

import (
	"context"
	"errors"
	"fmt"
	"log"

	"github.com/dagimg-dot/abay"
)

// Fetch claims jobs without a worker loop; the caller settles them with Complete or Fail before
// their ExpireIn passes.
func ExampleClient_Fetch() {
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

	if err := abayClient.CreateQueue(ctx, "exports", abay.QueueOptions{}); err != nil {
		log.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		if _, err := abayClient.Send(ctx, "exports", map[string]int{"export": i}, abay.SendOptions{}); err != nil {
			log.Fatal(err)
		}
	}

	jobs, err := abayClient.Fetch(ctx, "exports", abay.FetchOptions{BatchSize: 10})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("fetched", len(jobs))

	// Do the work, then record it.
	res, err := abayClient.Complete(ctx, "exports", jobs, nil, abay.CompleteOptions{})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("completed", res.Affected)

	// Output:
	// fetched 3
	// completed 3
}

// Settling is fenced to the attempt a fetch handed out. Here the first attempt stalls and the job
// is failed and claimed again, as expiry would do; the stale attempt can then no longer complete
// it, and Complete says so with ErrNotSettled.
func ExampleClient_Complete() {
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

	if err := abayClient.CreateQueue(ctx, "exports", abay.QueueOptions{}); err != nil {
		log.Fatal(err)
	}
	id, err := abayClient.Send(ctx, "exports", nil, abay.SendOptions{})
	if err != nil {
		log.Fatal(err)
	}

	stale, err := abayClient.Fetch(ctx, "exports", abay.FetchOptions{})
	if err != nil {
		log.Fatal(err)
	}
	if _, err := abayClient.FailByID(ctx, "exports", []string{id}, "worker stalled", abay.SettleOptions{}); err != nil {
		log.Fatal(err)
	}
	current, err := abayClient.Fetch(ctx, "exports", abay.FetchOptions{})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("attempts:", stale[0].RetryCount, current[0].RetryCount)

	_, err = abayClient.Complete(ctx, "exports", stale, nil, abay.CompleteOptions{})
	fmt.Println("stale attempt not settled:", errors.Is(err, abay.ErrNotSettled))

	res, err := abayClient.Complete(ctx, "exports", current, nil, abay.CompleteOptions{})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("current attempt completed:", res.Affected)

	// Output:
	// attempts: 0 1
	// stale attempt not settled: true
	// current attempt completed: 1
}
