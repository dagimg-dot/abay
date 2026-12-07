package abay_test

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dagimg-dot/abay"
)

// A short queue keeps at most one waiting job per singleton key, so a second send with the same key
// is dropped: Send returns an empty id and no error.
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

	if err := abayClient.CreateQueue(ctx, "reports", abay.QueueOptions{Policy: abay.PolicyShort}); err != nil {
		log.Fatal(err)
	}

	type report struct {
		Account int `json:"account"`
	}
	opts := abay.SendOptions{
		SingletonKey: "account-42",
		Priority:     5,           // higher is fetched first
		StartAfter:   time.Minute, // not before a minute from now
	}

	id, err := abayClient.Send(ctx, "reports", report{Account: 42}, opts)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("first send created a job:", id != "")

	id, err = abayClient.Send(ctx, "reports", report{Account: 42}, opts)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("second send created a job:", id != "")

	// Output:
	// first send created a job: true
	// second send created a job: false
}

// Sending with SendOptions.DB writes the job in the caller's transaction: it exists if the
// transaction commits and is gone if it rolls back.
func ExampleClient_Send_transaction() {
	url, schema, cleanup := exampleDB()
	defer cleanup()
	ctx := context.Background()

	// The application's own pool, shared with abay.
	pool, err := pgxpool.New(ctx, url)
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

	sendInTx := func(commit bool) string {
		tx, err := pool.Begin(ctx)
		if err != nil {
			log.Fatal(err)
		}
		defer tx.Rollback(ctx) // does nothing after a commit

		// Write the invoice with tx.Exec here, then enqueue the email in the same transaction.
		id, err := abayClient.Send(ctx, "invoice.email", map[string]int{"invoice": 1001}, abay.SendOptions{DB: tx})
		if err != nil {
			log.Fatal(err)
		}
		if commit {
			if err := tx.Commit(ctx); err != nil {
				log.Fatal(err)
			}
		}
		return id
	}

	for _, commit := range []bool{true, false} {
		id := sendInTx(commit)
		job, err := abayClient.GetJob(ctx, "invoice.email", id, abay.GetJobOptions{})
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("commit %t: job exists %t\n", commit, job != nil)
	}

	// Output:
	// commit true: job exists true
	// commit false: job exists false
}
