package abay_test

import (
	"context"
	"errors"
	"fmt"
	"log"

	"github.com/dagimg-dot/abay"
)

type exportRequest struct {
	Format string `json:"format"`
}

// writeExport stands in for the real work: it refuses a format it does not know.
func writeExport(ctx context.Context, job *abay.Job) error {
	var r exportRequest
	if err := job.Unmarshal(&r); err != nil {
		return err
	}
	if r.Format != "csv" && r.Format != "json" {
		return fmt.Errorf("unknown format %q", r.Format)
	}
	return nil
}

// Fetch claims jobs without a worker loop; the caller settles them with Complete or Fail before
// their ExpireIn passes.
func ExampleClient_Fetch() {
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

	if err := abayClient.CreateQueue(ctx, "exports", abay.QueueOptions{}); err != nil {
		log.Fatal(err)
	}
	for _, format := range []string{"csv", "json", "xls"} {
		if _, err := abayClient.Send(ctx, "exports", exportRequest{Format: format}, abay.SendOptions{}); err != nil {
			log.Fatal(err)
		}
	}

	// docs:begin fetch
	jobs, err := abayClient.Fetch(ctx, "exports", abay.FetchOptions{BatchSize: 10})
	if err != nil {
		log.Fatal(err)
	}

	var done []*abay.Job
	for _, job := range jobs {
		if exportErr := writeExport(ctx, job); exportErr != nil {
			fmt.Println("failed:", exportErr)
			// Fail stores the error as the job's output; the job is retried if it has retries left.
			if _, err := abayClient.Fail(ctx, "exports", []*abay.Job{job}, exportErr, abay.SettleOptions{}); err != nil {
				log.Fatal(err)
			}
			continue
		}
		done = append(done, job)
	}

	// Complete the rest in one call, before their ExpireIn passes.
	if len(done) > 0 {
		res, err := abayClient.Complete(ctx, "exports", done, nil, abay.CompleteOptions{})
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println("completed", res.Affected)
	}
	// docs:end fetch

	// Output:
	// failed: unknown format "xls"
	// completed 2
}

// Settling is fenced to the attempt a fetch handed out. Here the first attempt stalls and the job
// is failed and claimed again, as expiry would do; the stale attempt can then no longer complete
// it, and Complete says so with ErrNotSettled.
func ExampleClient_Complete() {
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

	if err := abayClient.CreateQueue(ctx, "exports", abay.QueueOptions{}); err != nil {
		log.Fatal(err)
	}
	id, err := abayClient.Send(ctx, "exports", exportRequest{Format: "csv"}, abay.SendOptions{})
	if err != nil {
		log.Fatal(err)
	}

	stale, err := abayClient.Fetch(ctx, "exports", abay.FetchOptions{})
	if err != nil {
		log.Fatal(err)
	}
	// The attempt stalls; the job is failed and claimed again, as expiry and a retry would do.
	if _, err := abayClient.FailByID(ctx, "exports", []string{id}, "worker stalled", abay.SettleOptions{}); err != nil {
		log.Fatal(err)
	}
	current, err := abayClient.Fetch(ctx, "exports", abay.FetchOptions{})
	if err != nil {
		log.Fatal(err)
	}

	// docs:begin stale
	// stale holds the job as fetched at attempt 0. It has since been failed and fetched again.
	_, err = abayClient.Complete(ctx, "exports", stale, nil, abay.CompleteOptions{})
	if errors.Is(err, abay.ErrNotSettled) {
		fmt.Println("attempt", stale[0].RetryCount, "no longer holds the job")
	}

	// The current attempt can complete it.
	res, err := abayClient.Complete(ctx, "exports", current, nil, abay.CompleteOptions{})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("attempt", current[0].RetryCount, "completed", res.Affected)
	// docs:end stale

	// Output:
	// attempt 0 no longer holds the job
	// attempt 1 completed 1
}
