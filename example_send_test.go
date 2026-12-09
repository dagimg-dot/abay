package abay_test

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dagimg-dot/abay"
)

// Send stores one job and returns its id. Options left unset come from the queue; the job keeps
// the values it was sent with.
func ExampleClient_Send() {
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

	if err := abayClient.CreateQueue(ctx, "invoice.render", abay.QueueOptions{}); err != nil {
		log.Fatal(err)
	}
	type invoice struct {
		ID int `json:"id"`
	}

	// docs:begin send
	id, err := abayClient.Send(ctx, "invoice.render", invoice{ID: 1001}, abay.SendOptions{
		Priority:   10,               // higher is fetched first; default 0
		StartAfter: 30 * time.Second, // or StartAt: a time.Time
		RetryLimit: abay.Ptr(3),      // unset options come from the queue
	})
	if err != nil {
		log.Fatal(err)
	}

	job, err := abayClient.GetJob(ctx, "invoice.render", id, abay.GetJobOptions{})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("%s, priority %d, %d retries\n", job.State, job.Priority, job.RetryLimit)
	fmt.Println("starts", job.StartAfter.Sub(job.CreatedOn).Round(time.Second), "after it was sent")
	// docs:end send

	// Output:
	// created, priority 10, 3 retries
	// starts 30s after it was sent
}

// Insert sends many jobs in one statement and returns the ids of those inserted.
func ExampleClient_Insert() {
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
		ID int `json:"id"`
	}

	// docs:begin insert
	ids, err := abayClient.Insert(ctx, "thumbnails", []abay.JobInsert{
		{Data: image{ID: 1}},
		{Data: image{ID: 2}, Priority: 5}, // each job takes its own options
	}, abay.InsertOptions{})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("inserted", len(ids), "jobs")
	// docs:end insert

	// Output:
	// inserted 2 jobs
}

// Sending with SendOptions.DB writes the job in the caller's transaction: it exists if the
// transaction commits and is gone if it rolls back.
func ExampleClient_Send_transaction() {
	url, schema, cleanup := exampleDB()
	defer cleanup()
	ctx := context.Background()

	// The application's own pool, shared with abay. Its tables live in the example's schema.
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		log.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema + ",public"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	abayClient, err := abay.New(abay.Config{Pool: pool, Schema: schema})
	if err != nil {
		log.Fatal(err)
	}
	if err := abayClient.Start(ctx); err != nil {
		log.Fatal(err)
	}
	defer abayClient.Stop(ctx)

	if err := abayClient.CreateQueue(ctx, "invoice.email", abay.QueueOptions{}); err != nil {
		log.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `CREATE TABLE invoices (id int PRIMARY KEY, total int)`); err != nil {
		log.Fatal(err)
	}
	type invoice struct {
		ID int `json:"id"`
	}
	exists := func(id string) bool {
		job, err := abayClient.GetJob(ctx, "invoice.email", id, abay.GetJobOptions{})
		if err != nil {
			log.Fatal(err)
		}
		return job != nil
	}

	// docs:begin transaction
	tx, err := pool.Begin(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer tx.Rollback(ctx) // does nothing after Commit

	if _, err := tx.Exec(ctx, `INSERT INTO invoices (id, total) VALUES ($1, $2)`, 1001, 4200); err != nil {
		log.Fatal(err)
	}
	// The email job commits, or rolls back, with the invoice.
	id, err := abayClient.Send(ctx, "invoice.email", invoice{ID: 1001}, abay.SendOptions{DB: tx})
	if err != nil {
		log.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		log.Fatal(err)
	}
	// docs:end transaction
	fmt.Println("after commit, job exists:", exists(id))

	// The same send in a transaction that rolls back leaves no job.
	tx2, err := pool.Begin(ctx)
	if err != nil {
		log.Fatal(err)
	}
	id, err = abayClient.Send(ctx, "invoice.email", invoice{ID: 1002}, abay.SendOptions{DB: tx2})
	if err != nil {
		log.Fatal(err)
	}
	if err := tx2.Rollback(ctx); err != nil {
		log.Fatal(err)
	}
	fmt.Println("after rollback, job exists:", exists(id))

	// Output:
	// after commit, job exists: true
	// after rollback, job exists: false
}
