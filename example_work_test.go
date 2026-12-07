package abay_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dagimg-dot/abay"
)

// Work hands each worker a batch of up to BatchSize jobs. Returning nil completes the whole batch;
// returning an error fails it. Insert sends many jobs in one statement.
func ExampleClient_Work() {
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

	if err := abayClient.CreateQueue(ctx, "thumbnails", abay.QueueOptions{}); err != nil {
		log.Fatal(err)
	}

	type image struct {
		Size int `json:"size"`
	}
	var handled sync.WaitGroup
	handled.Add(25)
	var total atomic.Int64

	_, err = abayClient.Work(ctx, "thumbnails", func(ctx context.Context, jobs []*abay.Job) error {
		defer handled.Add(-len(jobs))
		for _, job := range jobs {
			var img image
			if err := job.Unmarshal(&img); err != nil {
				return err // fails every job of the batch
			}
			total.Add(int64(img.Size))
		}
		return nil // completes every job of the batch
	}, abay.WorkOptions{BatchSize: 10, LocalConcurrency: 2})
	if err != nil {
		log.Fatal(err)
	}

	jobs := make([]abay.JobInsert, 25)
	for i := range jobs {
		jobs[i] = abay.JobInsert{Data: image{Size: i + 1}}
	}
	ids, err := abayClient.Insert(ctx, "thumbnails", jobs, abay.InsertOptions{})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("inserted", len(ids))

	handled.Wait()
	fmt.Println("total size", total.Load())

	// Output:
	// inserted 25
	// total size 325
}

// GroupConcurrency limits how many jobs of one group run at once, across every process that works
// the queue. Here each tenant is a group: an enterprise tenant may run two reports at once, any
// other tenant one. Jobs without a group are not limited.
func ExampleClient_Work_groupConcurrency() {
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

	if err := abayClient.CreateQueue(ctx, "reports", abay.QueueOptions{}); err != nil {
		log.Fatal(err)
	}

	var mu sync.Mutex
	running := map[string]int{}
	most := map[string]int{}
	var handled sync.WaitGroup
	handled.Add(7)

	_, err = abayClient.WorkJob(ctx, "reports", func(ctx context.Context, job *abay.Job) error {
		defer handled.Done()
		mu.Lock()
		running[job.GroupID]++
		most[job.GroupID] = max(most[job.GroupID], running[job.GroupID])
		mu.Unlock()

		time.Sleep(20 * time.Millisecond) // render the report

		mu.Lock()
		running[job.GroupID]--
		mu.Unlock()
		return nil
	}, abay.WorkOptions{
		LocalConcurrency: 4,
		GroupConcurrency: &abay.GroupLimit{Default: 1, Tiers: map[string]int{"enterprise": 2}},
	})
	if err != nil {
		log.Fatal(err)
	}

	send := func(n int, group abay.Group) {
		for range n {
			if _, err := abayClient.Send(ctx, "reports", nil, abay.SendOptions{Group: &group}); err != nil {
				log.Fatal(err)
			}
		}
	}
	send(4, abay.Group{ID: "acme", Tier: "enterprise"})
	send(3, abay.Group{ID: "globex"})
	handled.Wait()

	mu.Lock()
	defer mu.Unlock()
	fmt.Println("acme ran at most 2 at once:", most["acme"] <= 2)
	fmt.Println("globex ran at most 1 at once:", most["globex"] <= 1)

	// Output:
	// acme ran at most 2 at once: true
	// globex ran at most 1 at once: true
}

// WorkJob takes one job at a time. A handler error fails the job, and the queue's RetryLimit
// decides whether it runs again; Job.RetryCount says which attempt is running. SetOutput stores a
// result on the completed job.
func ExampleClient_WorkJob() {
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

	if err := abayClient.CreateQueue(ctx, "charge", abay.QueueOptions{RetryLimit: abay.Ptr(3)}); err != nil {
		log.Fatal(err)
	}

	charged := make(chan struct{})
	_, err = abayClient.WorkJob(ctx, "charge", func(ctx context.Context, job *abay.Job) error {
		attempt := job.RetryCount + 1
		if attempt == 1 {
			fmt.Println("attempt 1: provider unavailable")
			return errors.New("provider unavailable")
		}
		fmt.Printf("attempt %d: charged\n", attempt)
		defer close(charged)
		return abay.SetOutput(ctx, map[string]string{"receipt": "r-1001"})
	}, abay.WorkOptions{})
	if err != nil {
		log.Fatal(err)
	}

	id, err := abayClient.Send(ctx, "charge", map[string]int{"order": 1001}, abay.SendOptions{})
	if err != nil {
		log.Fatal(err)
	}
	<-charged
	// OffWork stops the queue's workers and waits until their last batch is settled.
	if err := abayClient.OffWork(ctx, "charge"); err != nil {
		log.Fatal(err)
	}

	job, err := abayClient.GetJob(ctx, "charge", id, abay.GetJobOptions{})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(job.State, string(job.Output))

	// Output:
	// attempt 1: provider unavailable
	// attempt 2: charged
	// completed {"receipt": "r-1001"}
}

// A job that fails for the last time is copied to its queue's dead letter queue, where another
// worker can look at it. Here every attempt fails, and RetryLimit 1 allows two attempts.
func ExampleClient_CreateQueue_deadLetter() {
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

	// The dead letter queue must exist first.
	if err := abayClient.CreateQueue(ctx, "email.dead", abay.QueueOptions{}); err != nil {
		log.Fatal(err)
	}
	err = abayClient.CreateQueue(ctx, "email", abay.QueueOptions{
		RetryLimit: abay.Ptr(1),
		DeadLetter: "email.dead",
	})
	if err != nil {
		log.Fatal(err)
	}

	_, err = abayClient.WorkJob(ctx, "email", func(ctx context.Context, job *abay.Job) error {
		fmt.Printf("attempt %d failed\n", job.RetryCount+1)
		return errors.New("smtp: connection refused")
	}, abay.WorkOptions{})
	if err != nil {
		log.Fatal(err)
	}

	dead := make(chan struct{})
	_, err = abayClient.WorkJob(ctx, "email.dead", func(ctx context.Context, job *abay.Job) error {
		// The Source fields are metadata, read with IncludeMetadata.
		fmt.Printf("dead letter from %s after %d attempts: %s\n",
			job.SourceName, *job.SourceRetryCount+1, job.Data)
		close(dead)
		return nil
	}, abay.WorkOptions{IncludeMetadata: true})
	if err != nil {
		log.Fatal(err)
	}

	if _, err := abayClient.Send(ctx, "email", map[string]string{"to": "ada@example.com"}, abay.SendOptions{}); err != nil {
		log.Fatal(err)
	}
	<-dead

	// Output:
	// attempt 1 failed
	// attempt 2 failed
	// dead letter from email after 2 attempts: {"to": "ada@example.com"}
}
