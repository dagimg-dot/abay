package abay_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/dagimg-dot/abay"
)

// The examples of the "Running in production" pages: stopping cleanly, queue statistics and their
// history, warnings, index maintenance and the instance registry.

// handlerStopped receives the cause of buildReport's context when it ends.
var handlerStopped = make(chan error, 1)

// buildReport stands for a long handler that honours its context: it returns once ctx ends.
func buildReport(ctx context.Context, job *abay.Job) error {
	<-ctx.Done()
	handlerStopped <- context.Cause(ctx)
	return ctx.Err()
}

// Stop gives running handlers Config.StopTimeout to finish, then fails their jobs so they are
// retried and cancels the handlers' contexts with ErrShutdown.
func ExampleClient_Stop() {
	url, schema, cleanup := exampleDB()
	defer cleanup()
	ctx := context.Background()

	// StopTimeout is 30s by default; 1s keeps the example short.
	abayClient, err := abay.New(abay.Config{ConnString: url, Schema: schema, StopTimeout: time.Second})
	if err != nil {
		log.Fatal(err)
	}
	if err := abayClient.Start(ctx); err != nil {
		log.Fatal(err)
	}
	if err := abayClient.CreateQueue(ctx, "reports", abay.QueueOptions{}); err != nil {
		log.Fatal(err)
	}
	started := make(chan struct{})
	_, err = abayClient.WorkJob(ctx, "reports", func(ctx context.Context, job *abay.Job) error {
		close(started)
		return buildReport(ctx, job) // returns when ctx ends
	}, abay.WorkOptions{})
	if err != nil {
		log.Fatal(err)
	}
	id, err := abayClient.Send(ctx, "reports", nil, abay.SendOptions{})
	if err != nil {
		log.Fatal(err)
	}
	<-started

	// docs:begin stop
	// On shutdown, call Stop with a fresh context: a signal context is already done,
	// and a done context makes Stop fail the running jobs without waiting.
	stopCtx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	err = abayClient.Stop(stopCtx)
	var running *abay.HandlersRunningError
	if errors.As(err, &running) {
		log.Print(err) // handlers that ignored their context; their jobs were failed and will be retried
	} else if err != nil {
		log.Fatal(err)
	}
	// docs:end stop
	fmt.Println("handler stopped:", errors.Is(<-handlerStopped, abay.ErrShutdown))

	// Start again to read the job: Stop failed it, so it waits for a retry.
	if err := abayClient.Start(ctx); err != nil {
		log.Fatal(err)
	}
	defer abayClient.Stop(ctx)
	job, err := abayClient.GetJob(ctx, "reports", id, abay.GetJobOptions{})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("job state:", job.State)

	// Output:
	// handler stopped: true
	// job state: retry
}

// The supervisor counts each queue's jobs into its row, and GetQueueStats reads those counts.
func ExampleClient_GetQueueStats() {
	url, schema, cleanup := exampleDB()
	defer cleanup()
	ctx := context.Background()

	// No background pass, so the example decides when the counts are taken.
	abayClient, err := abay.New(abay.Config{ConnString: url, Schema: schema, Supervise: abay.Ptr(false)})
	if err != nil {
		log.Fatal(err)
	}
	if err := abayClient.Start(ctx); err != nil {
		log.Fatal(err)
	}
	defer abayClient.Stop(ctx)

	if err := abayClient.CreateQueue(ctx, "emails", abay.QueueOptions{}); err != nil {
		log.Fatal(err)
	}
	for _, opts := range []abay.SendOptions{{}, {}, {StartAfter: time.Hour}} {
		if _, err := abayClient.Send(ctx, "emails", nil, opts); err != nil {
			log.Fatal(err)
		}
	}

	// docs:begin stats
	// Run a supervise pass now. The background pass counts each queue about once a minute.
	if err := abayClient.Supervise(ctx, "emails"); err != nil {
		log.Fatal(err)
	}

	stats, err := abayClient.GetQueueStats(ctx, "emails", abay.QueueStatsOptions{})
	if err != nil {
		log.Fatal(err)
	}
	s := stats[0]
	fmt.Printf("%d queued: %d ready, %d deferred; %d active\n", s.QueuedCount, s.ReadyCount, s.DeferredCount, s.ActiveCount)
	// docs:end stats

	// Output:
	// 3 queued: 2 ready, 1 deferred; 0 active
}

// With Config.PersistQueueStats, each count also stores a snapshot, and GetQueueStats returns that
// history, downsampled on request.
func ExampleClient_GetQueueStats_history() {
	url, schema, cleanup := exampleDB()
	defer cleanup()
	ctx := context.Background()

	abayClient, err := abay.New(abay.Config{
		ConnString:        url,
		Schema:            schema,
		Supervise:         abay.Ptr(false), // the example runs the pass itself
		PersistQueueStats: true,
	})
	if err != nil {
		log.Fatal(err)
	}
	if err := abayClient.Start(ctx); err != nil {
		log.Fatal(err)
	}
	defer abayClient.Stop(ctx)

	if err := abayClient.CreateQueue(ctx, "emails", abay.QueueOptions{}); err != nil {
		log.Fatal(err)
	}
	for range 2 {
		if _, err := abayClient.Send(ctx, "emails", nil, abay.SendOptions{}); err != nil {
			log.Fatal(err)
		}
	}
	if err := abayClient.Supervise(ctx, "emails"); err != nil {
		log.Fatal(err)
	}

	// docs:begin history
	// The last 24 hours as at most 300 points, each the peak of its bucket.
	series, err := abayClient.GetQueueStats(ctx, "emails", abay.QueueStatsOptions{
		From:          time.Now().Add(-24 * time.Hour),
		MaxDataPoints: 300,
		Aggregate:     abay.AggregateMax,
		Percentiles:   []float64{95}, // the p95 wait and run time, in each point's Percentiles
	})
	if err != nil {
		log.Fatal(err)
	}
	for _, s := range series {
		fmt.Println(s.QueuedCount, "queued")
		// The throughput fields are nil until a count has measured them.
		if s.CompletedDelta != nil && s.DeltaSeconds != nil && *s.DeltaSeconds > 0 {
			fmt.Println(float64(*s.CompletedDelta)/float64(*s.DeltaSeconds)*60, "jobs a minute")
		}
	}
	// docs:end history

	// Output:
	// 2 queued
}

// With Config.PersistWarnings, warnings are also stored, and GetWarnings reads them back.
func ExampleClient_GetWarnings() {
	url, schema, cleanup := exampleDB()
	defer cleanup()
	ctx := context.Background()

	// docs:begin warnings
	abayClient, err := abay.New(abay.Config{
		ConnString:      url,
		PersistWarnings: true, // also store warnings, for GetWarnings
		OnWarning: func(w abay.Warning) {
			log.Printf("abay warning %s: %s", w.Type, w.Message)
		},
		// docs:end warnings
		Schema:    schema,
		Supervise: abay.Ptr(false), // the example runs the pass itself
		// docs:begin warnings
	})
	// docs:end warnings
	if err != nil {
		log.Fatal(err)
	}
	if err := abayClient.Start(ctx); err != nil {
		log.Fatal(err)
	}
	defer abayClient.Stop(ctx)

	// A queue that warns above one queued job, holding two.
	if err := abayClient.CreateQueue(ctx, "emails", abay.QueueOptions{WarningQueueSize: 1}); err != nil {
		log.Fatal(err)
	}
	for range 2 {
		if _, err := abayClient.Send(ctx, "emails", nil, abay.SendOptions{}); err != nil {
			log.Fatal(err)
		}
	}
	if err := abayClient.Supervise(ctx, "emails"); err != nil {
		log.Fatal(err)
	}

	// docs:begin get-warnings
	warnings, err := abayClient.GetWarnings(ctx, abay.GetWarningsOptions{Type: abay.WarningQueueBacklog})
	if err != nil {
		log.Fatal(err)
	}
	for _, w := range warnings {
		fmt.Println(w.Type, w.Data["name"], w.Data["queuedCount"])
	}
	// docs:end get-warnings

	// Output:
	// queue_backlog emails 2
}

// GetReindexCommands lists the statements that rebuild bloated job indexes, for an operator to run
// when the supervisor cannot.
func ExampleClient_GetReindexCommands() {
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

	// docs:begin reindex
	commands, err := abayClient.GetReindexCommands(ctx, abay.ReindexOptions{})
	if err != nil {
		log.Fatal(err)
	}
	if len(commands) == 0 {
		fmt.Println("no bloated indexes")
	}
	for _, sql := range commands {
		fmt.Println(sql) // run each outside a transaction, as the indexes' owner
	}
	// docs:end reindex

	// Output:
	// no bloated indexes
}

// Each started client records itself in the instance registry, which GetInstances reads.
func ExampleClient_GetInstances() {
	url, schema, cleanup := exampleDB()
	defer cleanup()
	ctx := context.Background()

	abayClient, err := abay.New(abay.Config{ConnString: url, Schema: schema, InstanceName: "billing-worker"})
	if err != nil {
		log.Fatal(err)
	}
	if err := abayClient.Start(ctx); err != nil {
		log.Fatal(err)
	}
	defer abayClient.Stop(ctx)

	// docs:begin instances
	instances, err := abayClient.GetInstances(ctx, abay.GetInstancesOptions{})
	if err != nil {
		log.Fatal(err)
	}
	for _, in := range instances {
		// Also in Instance: Host, PID, versions, settings, Work calls, pool and runtime figures.
		fmt.Printf("%s live=%t supervise=%t crash restarts=%d\n", in.Name, in.Live, in.Supervise, in.CrashRestarts)
	}
	// docs:end instances

	// Output:
	// billing-worker live=true supervise=true crash restarts=0
}

// WipData lists the workers of this process from memory, one entry each, for a health check that
// does not depend on the database.
func ExampleClient_WipData() {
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
	render := func(ctx context.Context, job *abay.Job) error { return nil }
	if _, err := abayClient.WorkJob(ctx, "invoice.render", render, abay.WorkOptions{LocalConcurrency: 2}); err != nil {
		log.Fatal(err)
	}

	// docs:begin wip
	// A health check of this process's workers. It reads memory only, so it works while the database is down.
	for _, w := range abayClient.WipData() {
		// The loop last turned at the latest of these: a fetch, a failed fetch, the end of a batch.
		turned := w.CreatedOn
		for _, t := range []*time.Time{w.LastFetchedOn, w.LastErrorOn, w.LastJobEndedOn} {
			if t != nil && t.After(turned) {
				turned = *t
			}
		}
		// An idle worker fetches at least every 30 seconds by default, and a failing one retries as often.
		stuck := w.Active == 0 && time.Since(turned) > 3*time.Minute
		fmt.Printf("%s: %s, %d jobs, stuck=%t\n", w.Queue, w.State, w.Active, stuck)
	}
	// docs:end wip

	// Output:
	// invoice.render: active, 0 jobs, stuck=false
	// invoice.render: active, 0 jobs, stuck=false
}
