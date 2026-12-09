package abay_test

import (
	"context"
	"fmt"
	"log"
	"sync/atomic"

	"github.com/dagimg-dot/abay"
)

type csvFile struct {
	Name string `json:"name"`
}

type report struct {
	Output string `json:"output"`
}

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

	// docs:begin flow
	// load runs only after both extract jobs have completed.
	ids, err := abayClient.Flow(ctx, []abay.FlowJob{
		{Key: "extract-a", Queue: "extract", Data: csvFile{Name: "1.csv"}},
		{Key: "extract-b", Queue: "extract", Data: csvFile{Name: "2.csv"}},
		{Key: "load", Queue: "load", Data: report{Output: "report.csv"}, DependsOn: []string{"extract-a", "extract-b"}},
	}, abay.FlowOptions{})
	if err != nil {
		log.Fatal(err)
	}

	parents, err := abayClient.GetDependencies(ctx, "load", ids["load"], abay.DependencyOptions{})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("load waits for %d jobs\n", len(parents))

	// Workers handle flow jobs like any other jobs.
	var extracted atomic.Int32
	_, err = abayClient.WorkJob(ctx, "extract", func(ctx context.Context, job *abay.Job) error {
		extracted.Add(1) // extract the file named in job.Data
		return nil
	}, abay.WorkOptions{})
	if err != nil {
		log.Fatal(err)
	}

	loaded := make(chan string, 1)
	_, err = abayClient.WorkJob(ctx, "load", func(ctx context.Context, job *abay.Job) error {
		var r report
		if err := job.Unmarshal(&r); err != nil {
			return err
		}
		loaded <- fmt.Sprintf("wrote %s after %d extracts", r.Output, extracted.Load())
		return nil
	}, abay.WorkOptions{})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(<-loaded)
	// docs:end flow

	// Output:
	// load waits for 2 jobs
	// wrote report.csv after 2 extracts
}
