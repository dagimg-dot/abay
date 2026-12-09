package abay_test

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/dagimg-dot/abay"
)

type article struct {
	ID   int    `json:"id"`
	Body string `json:"body"`
}

// Upsert keeps one queued job per article carrying the latest body: the first call inserts it, the
// next edits it in place. Update then changes one option of that job and leaves its payload alone.
func ExampleClient_Upsert() {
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

	if err := abayClient.CreateQueue(ctx, "article.publish", abay.QueueOptions{}); err != nil {
		log.Fatal(err)
	}

	// docs:begin upsert
	// Keep one queued job per article, carrying the latest body,
	// and publish a minute after the last edit.
	for _, body := range []string{"draft", "final"} {
		res, err := abayClient.Upsert(ctx, "article.publish", article{ID: 42, Body: body}, abay.UpdateOptions{
			SingletonKey: "article-42",
			StartAfter:   abay.Ptr(time.Minute),
		})
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("%s: inserted %d, updated %d\n", body, res.Inserted, res.Updated)
	}

	// Change one option of that job and keep its payload (data nil).
	res, err := abayClient.Update(ctx, "article.publish", nil, abay.UpdateOptions{
		SingletonKey: "article-42",
		Priority:     abay.Ptr(5),
	})
	if err != nil {
		log.Fatal(err)
	}

	job, err := abayClient.GetJob(ctx, "article.publish", res.Jobs[0], abay.GetJobOptions{})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("updated %d: priority %d, data %s\n", res.Updated, job.Priority, job.Data)
	// docs:end upsert

	// Output:
	// draft: inserted 1, updated 0
	// final: inserted 0, updated 1
	// updated 1: priority 5, data {"id": 42, "body": "final"}
}
