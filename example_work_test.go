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
		Path string `json:"path"`
		KB   int    `json:"kb"`
	}
	// resize stands in for the real work: it counts the images and their size.
	var resized sync.WaitGroup
	resized.Add(25)
	var count, kb atomic.Int64
	resize := func(img image) {
		count.Add(1)
		kb.Add(int64(img.KB))
		resized.Done()
	}

	// docs:begin work
	// Each handler call gets up to 10 jobs, and up to 2 calls run at once in this process.
	_, err = abayClient.Work(ctx, "thumbnails", func(ctx context.Context, jobs []*abay.Job) error {
		for _, job := range jobs {
			var img image
			if err := job.Unmarshal(&img); err != nil {
				return err // fails every job of the batch
			}
			resize(img)
		}
		return nil // completes every job of the batch
	}, abay.WorkOptions{BatchSize: 10, LocalConcurrency: 2})
	if err != nil {
		log.Fatal(err)
	}

	// Insert sends many jobs in one statement.
	uploads := make([]abay.JobInsert, 25)
	for i := range uploads {
		uploads[i] = abay.JobInsert{Data: image{Path: fmt.Sprintf("uploads/%d.png", i+1), KB: i + 1}}
	}
	ids, err := abayClient.Insert(ctx, "thumbnails", uploads, abay.InsertOptions{})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("inserted", len(ids))

	resized.Wait() // until resize has run for all 25
	fmt.Printf("resized %d images, %d KB\n", count.Load(), kb.Load())
	// docs:end work

	// Output:
	// inserted 25
	// resized 25 images, 325 KB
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

	type monthlyReport struct {
		Tenant string `json:"tenant"`
	}
	// renderReport stands in for the real work: it records the most reports of each tenant that
	// ran at once.
	var mu sync.Mutex
	running := map[string]int{}
	mostAtOnce := map[string]int{}
	var rendered sync.WaitGroup
	rendered.Add(7)
	renderReport := func(ctx context.Context, job *abay.Job) error {
		defer rendered.Done()
		mu.Lock()
		running[job.GroupID]++
		mostAtOnce[job.GroupID] = max(mostAtOnce[job.GroupID], running[job.GroupID])
		mu.Unlock()

		time.Sleep(20 * time.Millisecond)

		mu.Lock()
		running[job.GroupID]--
		mu.Unlock()
		return nil
	}

	// docs:begin groups
	// Each tenant is a group: four reports for acme, an enterprise tenant, and three for globex.
	acme := abay.Group{ID: "acme", Tier: "enterprise"}
	globex := abay.Group{ID: "globex"} // no tier
	for _, group := range []abay.Group{acme, acme, acme, acme, globex, globex, globex} {
		_, err := abayClient.Send(ctx, "reports", monthlyReport{Tenant: group.ID}, abay.SendOptions{Group: &group})
		if err != nil {
			log.Fatal(err)
		}
	}

	// At most 1 running report per tenant across every process, 2 for enterprise tenants.
	_, err = abayClient.WorkJob(ctx, "reports", renderReport, abay.WorkOptions{
		LocalConcurrency: 4,
		GroupConcurrency: &abay.GroupLimit{Default: 1, Tiers: map[string]int{"enterprise": 2}},
	})
	if err != nil {
		log.Fatal(err)
	}

	rendered.Wait() // until renderReport has run for all 7
	fmt.Println("acme ran at most 2 at once:", mostAtOnce["acme"] <= 2)
	fmt.Println("globex ran at most 1 at once:", mostAtOnce["globex"] <= 1)
	// docs:end groups

	// Output:
	// acme ran at most 2 at once: true
	// globex ran at most 1 at once: true
}

// LocalGroupConcurrency limits how many jobs of one group the workers of one Work call run at once,
// counted in memory. Each process keeps its own count.
func ExampleClient_Work_localGroupConcurrency() {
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

	// exportAccount stands in for the real work: it records the most exports of each account that
	// ran at once.
	var mu sync.Mutex
	running := map[string]int{}
	mostAtOnce := map[string]int{}
	var exported sync.WaitGroup
	exported.Add(6)
	exportAccount := func(ctx context.Context, job *abay.Job) error {
		defer exported.Done()
		mu.Lock()
		running[job.GroupID]++
		mostAtOnce[job.GroupID] = max(mostAtOnce[job.GroupID], running[job.GroupID])
		mu.Unlock()

		time.Sleep(20 * time.Millisecond)

		mu.Lock()
		running[job.GroupID]--
		mu.Unlock()
		return nil
	}
	for range 6 {
		if _, err := abayClient.Send(ctx, "exports", nil, abay.SendOptions{Group: &abay.Group{ID: "account-7"}}); err != nil {
			log.Fatal(err)
		}
	}

	// docs:begin local-groups
	// At most 2 running exports per account in this Work call.
	_, err = abayClient.WorkJob(ctx, "exports", exportAccount, abay.WorkOptions{
		LocalConcurrency:      4,
		LocalGroupConcurrency: &abay.GroupLimit{Default: 2},
	})
	if err != nil {
		log.Fatal(err)
	}
	// docs:end local-groups

	exported.Wait()
	fmt.Println("account-7 ran at most 2 at once:", mostAtOnce["account-7"] <= 2)

	// Output:
	// account-7 ran at most 2 at once: true
}

// WorkJob takes one job at a time. SetOutput stores a result on the completed job.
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

	if err := abayClient.CreateQueue(ctx, "invoice.render", abay.QueueOptions{}); err != nil {
		log.Fatal(err)
	}

	type invoice struct {
		Number int `json:"number"`
	}

	// docs:begin workjob
	// One handler call per job; up to 4 run at once in this process.
	_, err = abayClient.WorkJob(ctx, "invoice.render", func(ctx context.Context, job *abay.Job) error {
		var inv invoice
		if err := job.Unmarshal(&inv); err != nil {
			return err // fails the job; it is retried if it has retries left
		}
		// Render the PDF, then store where it is on the completed job.
		return abay.SetOutput(ctx, map[string]string{"pdf": fmt.Sprintf("invoices/%d.pdf", inv.Number)})
	}, abay.WorkOptions{LocalConcurrency: 4})
	if err != nil {
		log.Fatal(err)
	}

	id, err := abayClient.Send(ctx, "invoice.render", invoice{Number: 1001}, abay.SendOptions{})
	if err != nil {
		log.Fatal(err)
	}
	// docs:end workjob
	waitForJobs(url, schema, "invoice.render", "completed", 1)

	// docs:begin workjob

	// Once a worker has run it:
	job, err := abayClient.GetJob(ctx, "invoice.render", id, abay.GetJobOptions{})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(job.State, string(job.Output))
	// docs:end workjob

	// Output:
	// completed {"pdf": "invoices/1001.pdf"}
}

// A handler error fails the job, and the queue's RetryLimit decides whether it runs again;
// Job.RetryCount says which attempt is running.
func ExampleClient_WorkJob_retry() {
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

	type payment struct {
		Order int `json:"order"`
	}

	// docs:begin retry
	// A job of this queue runs at most 4 times: the first attempt and 3 retries.
	err = abayClient.CreateQueue(ctx, "charge", abay.QueueOptions{RetryLimit: abay.Ptr(3)})
	if err != nil {
		log.Fatal(err)
	}

	_, err = abayClient.WorkJob(ctx, "charge", func(ctx context.Context, job *abay.Job) error {
		attempt := job.RetryCount + 1 // RetryCount is 0 on the first attempt
		if attempt == 1 {
			fmt.Println("attempt 1: provider unavailable")
			return errors.New("provider unavailable") // fails this attempt
		}
		fmt.Printf("attempt %d: charged\n", attempt)
		return nil
	}, abay.WorkOptions{})
	if err != nil {
		log.Fatal(err)
	}

	if _, err := abayClient.Send(ctx, "charge", payment{Order: 1001}, abay.SendOptions{}); err != nil {
		log.Fatal(err)
	}
	// docs:end retry
	waitForJobs(url, schema, "charge", "completed", 1)

	// Output:
	// attempt 1: provider unavailable
	// attempt 2: charged
}

// RetryBackoff makes the delays between retries grow exponentially, with jitter, from RetryDelay up
// to RetryDelayMax.
func ExampleClient_CreateQueue_retryBackoff() {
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

	// docs:begin backoff
	err = abayClient.CreateQueue(ctx, "webhooks", abay.QueueOptions{
		RetryLimit:    abay.Ptr(5),
		RetryDelay:    10 * time.Second,           // the base delay
		RetryBackoff:  true,                       // about doubles with each retry, with jitter
		RetryDelayMax: abay.Ptr(10 * time.Minute), // and never waits longer than this
	})
	if err != nil {
		log.Fatal(err)
	}
	// docs:end backoff

	q, err := abayClient.GetQueue(ctx, "webhooks")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("retry limit %d, delay %s, backoff %t, max %s\n", q.RetryLimit, q.RetryDelay, q.RetryBackoff, *q.RetryDelayMax)

	// Output:
	// retry limit 5, delay 10s, backoff true, max 10m0s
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

	type emailMessage struct {
		To string `json:"to"`
	}

	// docs:begin dead-letter
	// The dead letter queue must exist first.
	if err := abayClient.CreateQueue(ctx, "email.dead", abay.QueueOptions{}); err != nil {
		log.Fatal(err)
	}
	err = abayClient.CreateQueue(ctx, "email", abay.QueueOptions{
		RetryLimit: abay.Ptr(1),
		DeadLetter: "email.dead", // gets a copy of each job that fails for the last time
	})
	if err != nil {
		log.Fatal(err)
	}
	// docs:end dead-letter

	_, err = abayClient.WorkJob(ctx, "email", func(ctx context.Context, job *abay.Job) error {
		fmt.Printf("attempt %d failed\n", job.RetryCount+1)
		return errors.New("smtp: connection refused")
	}, abay.WorkOptions{})
	if err != nil {
		log.Fatal(err)
	}

	// docs:begin dead-letter

	// The Source fields say where a copy came from. They are metadata, read with IncludeMetadata.
	_, err = abayClient.WorkJob(ctx, "email.dead", func(ctx context.Context, job *abay.Job) error {
		fmt.Printf("dead letter from %s after %d attempts: %s\n",
			job.SourceName, *job.SourceRetryCount+1, job.Data)
		return nil
	}, abay.WorkOptions{IncludeMetadata: true})
	if err != nil {
		log.Fatal(err)
	}
	// docs:end dead-letter

	if _, err := abayClient.Send(ctx, "email", emailMessage{To: "ada@example.com"}, abay.SendOptions{}); err != nil {
		log.Fatal(err)
	}
	waitForJobs(url, schema, "email.dead", "completed", 1)

	// Output:
	// attempt 1 failed
	// attempt 2 failed
	// dead letter from email after 2 attempts: {"to": "ada@example.com"}
}
