package abay_test

import (
	"context"
	"fmt"
	"log"
	"sync/atomic"

	"github.com/dagimg-dot/abay"
)

// A flow creates jobs and the dependencies between them in one transaction. The load job is
// created blocked and runs once both extract jobs have completed: the completion of the last one
// starts a flow resolver pass at once, which releases the load job and wakes its worker.
func ExampleClient_Flow() {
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

	for _, name := range []string{"extract", "load"} {
		if err := abayClient.CreateQueue(ctx, name, abay.QueueOptions{Notify: true}); err != nil {
			log.Fatal(err)
		}
	}

	var extracted atomic.Int32
	loaded := make(chan string, 1)
	if _, err := abayClient.Work(ctx, "extract", func(ctx context.Context, jobs []*abay.Job) error {
		extracted.Add(1)
		return nil
	}, abay.WorkOptions{}); err != nil {
		log.Fatal(err)
	}
	if _, err := abayClient.Work(ctx, "load", func(ctx context.Context, jobs []*abay.Job) error {
		var data struct{ Output string }
		if err := jobs[0].Unmarshal(&data); err != nil {
			return err
		}
		loaded <- fmt.Sprintf("wrote %s after %d extracts", data.Output, extracted.Load())
		return nil
	}, abay.WorkOptions{}); err != nil {
		log.Fatal(err)
	}

	ids, err := abayClient.Flow(ctx, []abay.FlowJob{
		{Key: "extract-a", Queue: "extract", Data: map[string]string{"file": "1.csv"}},
		{Key: "extract-b", Queue: "extract", Data: map[string]string{"file": "2.csv"}},
		{Key: "load", Queue: "load", Data: map[string]string{"output": "report.csv"}, DependsOn: []string{"extract-a", "extract-b"}},
	}, abay.FlowOptions{})
	if err != nil {
		log.Fatal(err)
	}
	parents, err := abayClient.GetDependencies(ctx, "load", ids["load"], abay.DependencyOptions{})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("load waits for %d jobs\n", len(parents))
	fmt.Println(<-loaded)

	// Output:
	// load waits for 2 jobs
	// wrote report.csv after 2 extracts
}
