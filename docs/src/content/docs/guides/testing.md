---
title: "Testing your jobs"
---

Test handlers against a real PostgreSQL: give each test a schema of its own, and turn off the background work a test does not need. The tests on this page run in abay's own test suite.

<!-- example: example_testing_test.go helper -->
```go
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

```

`testDatabaseURL` stands for your test database, for example from an environment variable. A throwaway PostgreSQL in Docker is enough.

## The code under test

Build the handler so that its dependencies can be swapped, here the function that sends the email:

<!-- example: example_testing_test.go handler -->
```go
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

```

## Run the handler yourself

`Fetch` takes the job as a worker would, and the test calls the handler in its own goroutine. Nothing runs in the background, so the test needs no waiting:

<!-- example: example_testing_test.go fetch -->
```go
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

```

This checks what the job carries as stored, after the JSON round trip, and the handler's result. `Fail` instead of `Complete` tests what your code does with a failed job, and `GetJob` reads the job's state afterwards.

## Run it through a worker

To test the whole path, start a worker and wait for the handler on a channel, with a timeout:

<!-- example: example_testing_test.go worker -->
```go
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

```

## Good to know

- **One schema per test.** Tests on separate schemas do not see each other's jobs, so they can run with `t.Parallel()`. Installing a fresh schema takes a fraction of a second.
- **Background work off.** With `Supervise` and `Schedule` off, no pass expires, deletes or schedules jobs while a test runs. Turn `Schedule` on in a test of schedules, or call `Supervise(ctx)` to run one supervise pass when the test chooses.
- **No LISTEN.** Workers still wake at once on sends from the same client. A test that sends from a second client, or in its own transaction, needs `ListenNotify` on and a queue with `Notify: true`, or waits for the worker's next poll.
- **Retries.** `RetryLimit: abay.Ptr(0)` on the queue makes a failing handler fail the job for good at once, so a test of failures does not wait for retries.
