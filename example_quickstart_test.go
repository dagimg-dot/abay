package abay_test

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

// Example runs the quick start program of the docs against a throwaway schema: it cancels the
// program's context, as a signal would, once the job has been completed. The docs' quick start page
// (docs/src/content/docs/start/quick-start.md) shows this file without this function, with
// "package main" as its first line.
func Example() {
	url, schema, cleanup := exampleDB()
	defer cleanup()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, abay.Config{ConnString: url, Schema: schema}) }()

	waitForJobs(url, schema, "welcome-email", string(abay.JobCompleted), 1)
	cancel()
	if err := <-done; err != nil {
		fmt.Println(err)
	}
	// Output:
	// sending welcome email to ada@example.com
}
