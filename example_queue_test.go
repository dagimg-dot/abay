package abay_test

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/dagimg-dot/abay"
)

// A stately queue keeps at most one job per singleton key in each of the created, retry and active
// states. A second waiting job of a key is refused, Send returning an empty id and no error, and one
// is accepted again once the waiting job has become active.
func ExampleClient_CreateQueue() {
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

	type accountSync struct {
		Account int `json:"account"`
	}

	// docs:begin queue
	err = abayClient.CreateQueue(ctx, "account.sync", abay.QueueOptions{
		Policy:     abay.PolicyStately, // per key: one job waiting, one retrying, one running
		RetryLimit: abay.Ptr(5),
		RetryDelay: 10 * time.Second,
		ExpireIn:   5 * time.Minute, // a job running longer fails as timed out
	})
	if err != nil {
		log.Fatal(err)
	}

	// The policy applies per SingletonKey.
	opts := abay.SendOptions{SingletonKey: "account-42"}

	first, err := abayClient.Send(ctx, "account.sync", accountSync{Account: 42}, opts)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("first send created a job:", first != "")

	second, err := abayClient.Send(ctx, "account.sync", accountSync{Account: 42}, opts)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("second send created a job:", second != "")

	// Fetching the first job makes it active, so the key has no waiting job any more.
	if _, err := abayClient.Fetch(ctx, "account.sync", abay.FetchOptions{}); err != nil {
		log.Fatal(err)
	}
	third, err := abayClient.Send(ctx, "account.sync", accountSync{Account: 42}, opts)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("third send created a job:", third != "")
	// docs:end queue

	// Output:
	// first send created a job: true
	// second send created a job: false
	// third send created a job: true
}
