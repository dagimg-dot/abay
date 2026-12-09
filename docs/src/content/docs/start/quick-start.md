---
title: "Quick start"
---

This program connects, starts abay, creates a queue, starts a worker, sends one job, and stops cleanly on Ctrl-C or SIGTERM. Run it with `DATABASE_URL` set to a PostgreSQL connection string.

<!-- program: example_quickstart_test.go -->
```go
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/dagimg-dot/abay"
)

func main() {
	// ctx is cancelled on Ctrl-C (SIGINT) or SIGTERM.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// For example postgres://user:password@localhost:5432/app
	cfg := abay.Config{ConnString: os.Getenv("DATABASE_URL")}
	if err := run(ctx, cfg); err != nil {
		log.Fatal(err)
	}
}

// welcome is the job's payload. It is stored as JSON.
type welcome struct {
	Email string `json:"email"`
}

func run(ctx context.Context, cfg abay.Config) error {
	abayClient, err := abay.New(cfg)
	if err != nil {
		return err
	}
	// Start connects, installs the schema on first use and starts the background work.
	if err := abayClient.Start(ctx); err != nil {
		return err
	}
	defer func() {
		// ctx is already cancelled here. Stop with a fresh context that outlasts
		// Config.StopTimeout (30s by default), so running handlers get that long to finish.
		stopCtx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
		defer cancel()
		if err := abayClient.Stop(stopCtx); err != nil {
			log.Print(err)
		}
	}()

	// Creating a queue that exists already does nothing.
	if err := abayClient.CreateQueue(ctx, "welcome-email", abay.QueueOptions{}); err != nil {
		return err
	}

	// A job can run more than once, so the handler must be safe to repeat.
	_, err = abayClient.WorkJob(ctx, "welcome-email", func(ctx context.Context, job *abay.Job) error {
		var w welcome
		if err := job.Unmarshal(&w); err != nil {
			return err
		}
		fmt.Println("sending welcome email to", w.Email)
		return nil // nil completes the job; an error fails it and it is retried
	}, abay.WorkOptions{})
	if err != nil {
		return err
	}

	if _, err := abayClient.Send(ctx, "welcome-email", welcome{Email: "ada@example.com"}, abay.SendOptions{}); err != nil {
		return err
	}

	<-ctx.Done() // work until a signal arrives
	return nil
}
```

## What happens

1. `Start` connects and, on first use, installs abay's tables in their own schema.
2. `CreateQueue` creates the `welcome-email` queue. Creating it again does nothing.
3. `WorkJob` starts a worker. It waits for jobs and calls the handler with each one.
4. `Send` stores a job with `{"email": "ada@example.com"}`. The worker wakes, runs the handler, which prints `sending welcome email to ada@example.com`, and the job is completed because the handler returned nil.
5. On Ctrl-C or SIGTERM, `Stop` lets a running handler finish and shuts down cleanly.

## Good to know

- **One client per process.** A `Client` is safe for concurrent use: create one and share it.
- **Handlers can run twice.** If a worker dies mid-job, the job is retried, so make handlers safe to repeat.
- **Conventions.** Every method takes a `context.Context` first, and durations are `time.Duration`.
- **Optional settings are pointers** when their unset state differs from their zero value: `abay.Ptr(v)` makes one, for example `RetryLimit: abay.Ptr(0)`.
- **This program is tested.** It is kept in [`example_quickstart_test.go`](https://github.com/dagimg-dot/abay/blob/main/example_quickstart_test.go), which the test suite runs against a real database, and a test checks that this block matches it. More examples, each run by the test suite, are in the `example_*_test.go` files and on the package documentation.

Next: [Sending](/guides/sending/) and [Workers](/guides/workers/).
