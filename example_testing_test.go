package abay_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dagimg-dot/abay"
	"github.com/dagimg-dot/abay/internal/testdb"
)

// This file holds the tests of the docs' Testing guide. They run in the test suite like any other
// test. testDatabaseURL stands for the test database a reader's own tests connect to.
var testDatabaseURL = testdb.URL()

// docs:begin helper
// newTestClient starts a client on a schema of its own, which is dropped when the test ends.
func newTestClient(t *testing.T) *abay.Client {
	t.Helper()
	ctx := context.Background()
	schema := fmt.Sprintf("test_%x", rand.Uint64())
	abayClient, err := abay.New(abay.Config{
		ConnString:       testDatabaseURL,
		Schema:           schema,
		Supervise:        abay.Ptr(false), // no background passes to race with the test
		Schedule:         abay.Ptr(false),
		ListenNotify:     abay.Ptr(false), // workers still wake on this client's own sends
		RegisterInstance: abay.Ptr(false),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := abayClient.Start(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := abayClient.Stop(ctx); err != nil {
			t.Error(err)
		}
		conn, err := pgx.Connect(ctx, testDatabaseURL)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close(ctx)
		if _, err := conn.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	return abayClient
}

// docs:end helper

// docs:begin handler
type welcomeEmail struct {
	To string `json:"to"`
}

// welcomeHandler is the code under test: a WorkJob handler that emails with send.
func welcomeHandler(send func(to string) error) func(context.Context, *abay.Job) error {
	return func(ctx context.Context, job *abay.Job) error {
		var w welcomeEmail
		if err := job.Unmarshal(&w); err != nil {
			return err
		}
		return send(w.To)
	}
}

// docs:end handler

// docs:begin fetch
func TestWelcomeEmail(t *testing.T) {
	ctx := context.Background()
	abayClient := newTestClient(t)
	if err := abayClient.CreateQueue(ctx, "welcome-email", abay.QueueOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := abayClient.Send(ctx, "welcome-email", welcomeEmail{To: "ada@example.com"}, abay.SendOptions{}); err != nil {
		t.Fatal(err)
	}

	// Take the job as a worker would, and run the handler on it in the test's own goroutine.
	jobs, err := abayClient.Fetch(ctx, "welcome-email", abay.FetchOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != 1 {
		t.Fatalf("fetched %d jobs, want 1", len(jobs))
	}
	var sentTo []string
	handler := welcomeHandler(func(to string) error {
		sentTo = append(sentTo, to)
		return nil
	})
	if err := handler(ctx, jobs[0]); err != nil {
		t.Fatal(err)
	}
	if _, err := abayClient.Complete(ctx, "welcome-email", jobs, nil, abay.CompleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if len(sentTo) != 1 || sentTo[0] != "ada@example.com" {
		t.Fatalf("sent to %v, want [ada@example.com]", sentTo)
	}
}

// docs:end fetch

// docs:begin worker
func TestWelcomeEmailWorker(t *testing.T) {
	ctx := context.Background()
	abayClient := newTestClient(t)
	if err := abayClient.CreateQueue(ctx, "welcome-email", abay.QueueOptions{}); err != nil {
		t.Fatal(err)
	}
	sent := make(chan string, 1)
	handler := welcomeHandler(func(to string) error {
		sent <- to
		return nil
	})
	if _, err := abayClient.WorkJob(ctx, "welcome-email", handler, abay.WorkOptions{}); err != nil {
		t.Fatal(err)
	}

	if _, err := abayClient.Send(ctx, "welcome-email", welcomeEmail{To: "ada@example.com"}, abay.SendOptions{}); err != nil {
		t.Fatal(err)
	}
	select {
	case to := <-sent:
		if to != "ada@example.com" {
			t.Fatalf("sent to %s, want ada@example.com", to)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the worker did not run the job")
	}
}

// docs:end worker
