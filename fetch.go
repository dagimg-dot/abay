package abay

import (
	"context"
	"sync"

	"github.com/jackc/pgx/v5"

	"github.com/dagimg-dot/abay/internal/pgdb"
	"github.com/dagimg-dot/abay/internal/plans"
)

// FetchOptions configures Fetch.
type FetchOptions struct {
	// DB runs the fetch instead of abay's pool, for example a caller's pgx.Tx: the claim then
	// commits or rolls back with that transaction.
	DB DB

	// BatchSize is the most jobs one fetch claims. Default 1; at least 1.
	BatchSize int

	// IncludeMetadata reads every column of the claimed jobs (Job.HasMetadata).
	IncludeMetadata bool

	// IgnoreStartAfter also claims jobs whose start time has not come yet.
	IgnoreStartAfter bool

	// MinPriority and MaxPriority, when set, claim only jobs whose priority is within these bounds,
	// for example to reserve workers for urgent jobs. MinPriority must not exceed MaxPriority. On a
	// key_strict_fifo queue they cannot skip a key's head: a key whose next job is out of bounds
	// yields nothing.
	MinPriority *int
	MaxPriority *int
}

// fetchSpec is a validated FetchOptions.
type fetchSpec struct {
	limit            int
	includeMetadata  bool
	ignoreStartAfter bool
	minPriority      *int
	maxPriority      *int
}

// Fetch claims up to BatchSize jobs of a queue that are ready to run: created or waiting for a
// retry, not blocked, due, and allowed by the queue's policy. They become active, with RetryCount
// raised by one when the job ran before. Jobs are claimed in priority order, then oldest first;
// the jobs of one batch come back in no particular order. An empty result with a nil error means
// nothing was ready, the queue is paused, or a concurrent fetch won a policy slot this one also
// reached. A queue that does not exist is ErrQueueNotFound.
//
// Settle each job with Complete or Fail (or Cancel, DeleteJob) before its ExpireIn passes, and Touch
// it within its Heartbeat when it has one; otherwise the supervisor fails it.
func (c *Client) Fetch(ctx context.Context, name string, opts FetchOptions) ([]*Job, error) {
	if err := validQueueName(name); err != nil {
		return nil, err
	}
	spec := fetchSpec{
		limit:            opts.BatchSize,
		includeMetadata:  opts.IncludeMetadata,
		ignoreStartAfter: opts.IgnoreStartAfter,
		minPriority:      opts.MinPriority,
		maxPriority:      opts.MaxPriority,
	}
	switch {
	case spec.limit == 0:
		spec.limit = 1
	case spec.limit < 0:
		return nil, invalidArg("BatchSize must be an integer > 0, got %d", spec.limit)
	}
	if spec.minPriority != nil && spec.maxPriority != nil && *spec.minPriority > *spec.maxPriority {
		return nil, invalidArg("MinPriority must be <= MaxPriority")
	}
	rt, err := c.runtime()
	if err != nil {
		return nil, err
	}
	q, err := c.resolveQueue(ctx, rt, name)
	if err != nil {
		return nil, err
	}
	return rt.fetchers.get(name).fetch(ctx, c, rt.db(opts.DB), q, spec)
}

// fetchers holds one queueFetcher per queue name for the life of a runtime.
type fetchers struct {
	mu sync.Mutex
	m  map[string]*queueFetcher
}

func newFetchers() *fetchers { return &fetchers{m: map[string]*queueFetcher{}} }

func (f *fetchers) get(name string) *queueFetcher {
	f.mu.Lock()
	defer f.mu.Unlock()
	qf, ok := f.m[name]
	if !ok {
		qf = &queueFetcher{name: name}
		f.m[name] = qf
	}
	return qf
}

// queueFetcher claims jobs from one queue. Every fetch of a queue, by Fetch now and by workers
// later, goes through its fetch method, which is the one place a claim strategy lives. Today that
// is pg-boss 12.41.0's single statement. Strategies that need more than one statement per claim,
// or state kept between claims of a queue (group concurrency's give-back after the claim commits,
// a bounded window over a skipped group's backlog), belong here, behind the same method.
type queueFetcher struct {
	name string
}

func (f *queueFetcher) fetch(ctx context.Context, c *Client, db DB, q *Queue, spec fetchSpec) ([]*Job, error) {
	sql := plans.FetchNextJob(c.cfg.schema, plans.FetchOptions{
		Table:            q.Table,
		Policy:           string(q.Policy),
		Limit:            spec.limit,
		IncludeMetadata:  spec.includeMetadata,
		IgnoreStartAfter: spec.ignoreStartAfter,
		MinPriority:      spec.minPriority != nil,
		MaxPriority:      spec.maxPriority != nil,
	})
	args := []any{q.Name, spec.limit}
	if spec.minPriority != nil {
		args = append(args, *spec.minPriority)
	}
	if spec.maxPriority != nil {
		args = append(args, *spec.maxPriority)
	}
	scan := scanJobMin
	if spec.includeMetadata {
		scan = scanJobAll
	}
	rows, err := db.Query(ctx, sql, args...)
	var jobs []*Job
	if err == nil {
		jobs, err = pgx.CollectRows(rows, scan)
	}
	if err != nil {
		// A unique violation means a concurrent fetch claimed a policy slot this one also reached
		// (two jobs of one singleton key). That is an empty fetch, not a failure; anything else is
		// returned.
		if pgdb.IsUniqueViolation(err) {
			return nil, nil
		}
		return nil, err
	}
	return jobs, nil
}
