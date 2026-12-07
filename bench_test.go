package abay_test

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dagimg-dot/abay"
	"github.com/dagimg-dot/abay/internal/testdb"
)

// Benchmarks against the real test database (ABAY_TEST_DATABASE_URL). They do not run with a plain
// go test; run them with
//
//	go test -run '^$' -bench . -benchtime 3s .
//
// Each reports jobs/s, the jobs handled per second of measured time. Every sub-benchmark runs once
// on a queue in the shared job table and once on a queue with its own partition. Each run starts a
// client with default settings on a new schema, so no run sees the dead rows of an earlier one.

// benchClient starts a client with default settings on a throwaway schema, stopped and dropped when
// the run ends. The pool may hold up to 32 connections, so 16 workers do not wait for one.
func benchClient(b *testing.B) *abay.Client {
	b.Helper()
	url := testdb.URL()
	sep := "?"
	if strings.Contains(url, "?") {
		sep = "&"
	}
	abayClient, err := abay.New(abay.Config{
		ConnString: url + sep + "pool_max_conns=32",
		Schema:     testdb.Schema(b),
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := abayClient.Stop(ctx); err != nil {
			b.Error(err)
		}
	})
	if err := abayClient.Start(context.Background()); err != nil {
		b.Fatal(err)
	}
	return abayClient
}

// onEachTable runs fn as two sub-benchmarks, "shared" and "partitioned". Each run of fn gets a new
// client and an empty queue named "bench", created with Partition set or not.
func onEachTable(b *testing.B, fn func(b *testing.B, abayClient *abay.Client, queue string)) {
	for _, partition := range []bool{false, true} {
		name := "shared"
		if partition {
			name = "partitioned"
		}
		b.Run(name, func(b *testing.B) {
			abayClient := benchClient(b)
			if err := abayClient.CreateQueue(context.Background(), "bench", abay.QueueOptions{Partition: partition}); err != nil {
				b.Fatal(err)
			}
			fn(b, abayClient, "bench")
		})
	}
}

func reportJobsPerSec(b *testing.B, jobs int) {
	if s := b.Elapsed().Seconds(); s > 0 {
		b.ReportMetric(float64(jobs)/s, "jobs/s")
	}
}

// insertN inserts n jobs with empty payloads in batches of 100.
func insertN(b *testing.B, abayClient *abay.Client, queue string, n int) {
	ctx := context.Background()
	for n > 0 {
		size := min(n, 100)
		if _, err := abayClient.Insert(ctx, queue, make([]abay.JobInsert, size), abay.InsertOptions{}); err != nil {
			b.Fatal(err)
		}
		n -= size
	}
}

// BenchmarkSend sends one job per call.
func BenchmarkSend(b *testing.B) {
	onEachTable(b, func(b *testing.B, abayClient *abay.Client, queue string) {
		ctx := context.Background()
		b.ResetTimer()
		for range b.N {
			if _, err := abayClient.Send(ctx, queue, nil, abay.SendOptions{}); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
		reportJobsPerSec(b, b.N)
	})
}

// BenchmarkInsert100 sends 100 jobs per call with Insert.
func BenchmarkInsert100(b *testing.B) {
	batch := make([]abay.JobInsert, 100)
	onEachTable(b, func(b *testing.B, abayClient *abay.Client, queue string) {
		ctx := context.Background()
		b.ResetTimer()
		for range b.N {
			if _, err := abayClient.Insert(ctx, queue, batch, abay.InsertOptions{}); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
		reportJobsPerSec(b, 100*b.N)
	})
}

// BenchmarkFetchComplete fetches one job and completes it, per iteration, from a queue filled
// beforehand.
func BenchmarkFetchComplete(b *testing.B) {
	onEachTable(b, func(b *testing.B, abayClient *abay.Client, queue string) {
		benchFetchComplete(b, abayClient, queue, 1)
	})
}

// BenchmarkFetchComplete100 fetches 100 jobs and completes them, per iteration.
func BenchmarkFetchComplete100(b *testing.B) {
	onEachTable(b, func(b *testing.B, abayClient *abay.Client, queue string) {
		benchFetchComplete(b, abayClient, queue, 100)
	})
}

func benchFetchComplete(b *testing.B, abayClient *abay.Client, queue string, batch int) {
	ctx := context.Background()
	insertN(b, abayClient, queue, batch*b.N)
	b.ResetTimer()
	for range b.N {
		jobs, err := abayClient.Fetch(ctx, queue, abay.FetchOptions{BatchSize: batch})
		if err != nil {
			b.Fatal(err)
		}
		if len(jobs) != batch {
			b.Fatalf("fetched %d jobs, want %d", len(jobs), batch)
		}
		if _, err := abayClient.Complete(ctx, queue, jobs, nil, abay.CompleteOptions{}); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	reportJobsPerSec(b, batch*b.N)
}

// BenchmarkWork measures jobs from enqueue to completed through Work: b.N jobs are inserted in
// batches of 100 while LocalConcurrency workers, fetching one job at a time with a handler that
// does nothing, work them off. The clock stops once every job is completed. The measured time
// includes the inserts, and the workers' fetches run against a table that is being inserted into,
// so it is not comparable with BenchmarkFetchComplete; BenchmarkWorkBacklog is.
func BenchmarkWork(b *testing.B) {
	for _, workers := range []int{1, 4, 16} {
		b.Run(fmt.Sprintf("workers=%d", workers), func(b *testing.B) {
			onEachTable(b, func(b *testing.B, abayClient *abay.Client, queue string) {
				ctx := context.Background()
				var handled atomic.Int64
				target := int64(b.N)
				done := make(chan struct{})
				_, err := abayClient.Work(ctx, queue, func(context.Context, []*abay.Job) error {
					if handled.Add(1) == target {
						close(done)
					}
					return nil
				}, abay.WorkOptions{LocalConcurrency: workers})
				if err != nil {
					b.Fatal(err)
				}
				b.ResetTimer()
				insertN(b, abayClient, queue, b.N)
				select {
				case <-done:
				case <-time.After(5 * time.Minute):
					b.Fatalf("handled %d of %d jobs in 5 minutes", handled.Load(), b.N)
				}
				// OffWork returns once the workers' last batches are settled, so every job is
				// completed when the clock stops.
				if err := abayClient.OffWork(ctx, queue); err != nil {
					b.Fatal(err)
				}
				b.StopTimer()
				reportJobsPerSec(b, b.N)
			})
		})
	}
}

// BenchmarkWorkBacklog measures Work alone: b.N jobs are inserted before the clock starts, then one
// worker, fetching one job at a time with a handler that does nothing, works them off. Each job
// costs the same two statements as one iteration of BenchmarkFetchComplete (a fetch and a
// complete), so the two figures differ only by the worker loop's own overhead. The clock stops once
// every job is completed.
func BenchmarkWorkBacklog(b *testing.B) {
	onEachTable(b, func(b *testing.B, abayClient *abay.Client, queue string) {
		ctx := context.Background()
		insertN(b, abayClient, queue, b.N)
		var handled atomic.Int64
		target := int64(b.N)
		done := make(chan struct{})
		b.ResetTimer()
		_, err := abayClient.Work(ctx, queue, func(context.Context, []*abay.Job) error {
			if handled.Add(1) == target {
				close(done)
			}
			return nil
		}, abay.WorkOptions{})
		if err != nil {
			b.Fatal(err)
		}
		select {
		case <-done:
		case <-time.After(5 * time.Minute):
			b.Fatalf("handled %d of %d jobs in 5 minutes", handled.Load(), b.N)
		}
		if err := abayClient.OffWork(ctx, queue); err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		reportJobsPerSec(b, b.N)
	})
}
