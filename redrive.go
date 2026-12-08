package abay

import (
	"bytes"
	"context"
	"encoding/json"
	"sort"
	"time"

	"github.com/dagimg-dot/abay/internal/plans"
)

// RedriveConflictReason is the "reason" in the Output of a dead letter job that Redrive failed in
// place because its destination queue refused the re-created job.
const RedriveConflictReason = plans.RedriveConflictReason

// RedriveKeyRequiredReason is the "reason" in the Output of a dead letter job that Redrive failed in
// place because it has no singleton key and its destination queue has the PolicyKeyStrictFIFO
// policy, which requires one. It differs from RedriveConflictReason because the remedy differs: a
// Retry alone does not help, since the job will never get a key. Retry it and redrive it with a
// Destination of another policy. abay addition: pg-boss 12.41.0 aborts the whole redrive instead.
const RedriveKeyRequiredReason = plans.RedriveKeyRequiredReason

// RedriveOptions selects the dead letter jobs Redrive moves and PreviewRedrive reports, and where
// they go. Redrive and PreviewRedrive given the same options match the same jobs (pg-boss
// RedriveFilter). Every filter that is set must match. The zero value matches every job still
// waiting in the dead letter queue and routes each to its source queue.
type RedriveOptions struct {
	// DB runs the call instead of abay's pool, for example a caller's pgx.Tx: a redrive then moves
	// the jobs only if that transaction commits.
	DB DB

	// Destination is the queue every matched job moves into. Default each job's source queue
	// (Job.SourceName). A job with no source queue moves only when Destination is set. A
	// Destination that does not exist leaves every job in place, and PreviewRedrive counts them as
	// unroutable. A PolicyKeyStrictFIFO destination takes only jobs with a singleton key; see
	// RedriveKeyRequiredReason.
	Destination string

	// SourceName matches only jobs that came from this queue, for a dead letter queue that collects
	// from several. Default any.
	SourceName string

	// Data matches only jobs whose payload contains this value, by jsonb containment (@>), as
	// FindJobsOptions.Data does. It must marshal to a JSON object. nil matches every job.
	Data any

	// CreatedBefore matches only jobs that arrived in the dead letter queue before this instant.
	// Pass the same value to every call of a draining loop, so jobs dead-lettered while it runs are
	// never swept in. The zero time matches every job.
	CreatedBefore time.Time

	// IDs matches only these jobs, by their id in the dead letter queue. nil matches every job. A
	// non-nil empty slice is ErrInvalidArgument, because it would match nothing.
	IDs []string

	// Limit caps the jobs one call handles. For Redrive it is the most jobs moved or failed in
	// place, oldest first: default 1000, at least 1, no upper bound. For PreviewRedrive it is the
	// most jobs read of each kind (those a redrive would move and those it would leave in place):
	// default 1000, 1 to 100000. A count that reaches it means at least that many.
	Limit int
}

// RedriveDestination is how many jobs went, or would go, to one queue.
type RedriveDestination struct {
	// Name is the destination queue.
	Name string
	// Count is the number of jobs.
	Count int
}

// RedriveResult reports what Redrive did.
type RedriveResult struct {
	// Moved is how many jobs were re-created in their destination queue and removed from the dead
	// letter queue.
	Moved int
	// Destinations lists the queues that received jobs, with how many each, most first (then by
	// name). Their counts add up to Moved. abay addition: pg-boss reports only the total.
	Destinations []RedriveDestination
	// Conflicted is how many jobs the destination's policy refused. Each stays in the dead letter
	// queue, failed, with an Output whose "reason" is RedriveConflictReason, or
	// RedriveKeyRequiredReason for a job with no singleton key bound for a PolicyKeyStrictFIFO
	// queue. abay addition.
	Conflicted int
}

// RedrivePreview reports what Redrive with the same options would do. Each count covers the jobs
// read, at most Limit of each kind.
type RedrivePreview struct {
	// Total is every matching job read, routable or not.
	Total int
	// Destinations lists the queues the routable jobs read would land in, with how many each, most
	// first (then by name).
	Destinations []RedriveDestination
	// Unroutable is how many matching jobs read a redrive would not move: no source queue and no
	// Destination, or a destination queue that does not exist, which it leaves in place; or no
	// singleton key and a PolicyKeyStrictFIFO destination, which it fails in place (abay addition).
	Unroutable int
}

// Redrive moves jobs waiting in the dead letter queue name back to the queue each came from, and
// returns what it moved. Each matched job, oldest first and at most opts.Limit, is re-created as a
// new job with a new id, retry count 0 and no output, and removed from the dead letter queue. The
// new job takes its destination queue's current retry, expiry, retention, deletion, heartbeat,
// policy and dead letter settings; per-job settings of the original Send are not restored. It keeps
// the data, priority, singleton key and group. Its SourceRootID still names the job Send created,
// through any number of dead letter and redrive trips. Ported from pg-boss 12.41.0 (manager.ts
// redrive, plans.ts redriveJobs).
//
// Only jobs still created or waiting for a retry in the dead letter queue are candidates. A job
// with no source queue and no opts.Destination, or whose source queue was deleted, stays where it
// is; PreviewRedrive reports it as unroutable. A job the destination's short, stately or exclusive
// policy refuses (a job with the same singleton key is already there, or earlier in the batch)
// stays in the dead letter queue as failed, with an Output whose "reason" is
// RedriveConflictReason; Retry it once the job it collided with has finished and it becomes a
// candidate again. In a key_strict_fifo dead letter queue only the oldest refused job per key is
// failed, and jobs whose key is held by an active, retrying or failed job are not candidates.
//
// A PolicyKeyStrictFIFO destination requires a singleton key. A job without one stays in the dead
// letter queue as failed, with an Output whose "reason" is RedriveKeyRequiredReason, and counts in
// Conflicted; the other jobs of the batch move. PreviewRedrive reports it as unroutable. abay
// addition: in pg-boss 12.41.0 the CHECK constraint aborts the whole redrive.
//
// Concurrent redrives of one dead letter queue take disjoint jobs (FOR UPDATE SKIP LOCKED). A
// moved flow parent's dependents follow it to the new job. A destination queue with Notify set
// that received a job gets one NOTIFY, committed with the redrive; on abay's own pool the call also
// wakes this process's workers of every destination queue (abay addition).
func (c *Client) Redrive(ctx context.Context, name string, opts RedriveOptions) (RedriveResult, error) {
	var res RedriveResult
	limit := opts.Limit
	switch {
	case limit == 0:
		limit = listLimitDefault
	case limit < 1:
		return res, invalidArg("Redrive: Limit must be at least 1, got %d", limit)
	}
	args, err := redriveArgs("Redrive", name, opts)
	if err != nil {
		return res, err
	}
	rt, err := c.runtime()
	if err != nil {
		return res, err
	}
	q, err := c.resolveQueue(ctx, rt, name)
	if err != nil {
		return res, err
	}
	var names []string
	var counts []int32
	err = rt.db(opts.DB).QueryRow(ctx, plans.RedriveJobs(c.cfg.schema, q.Table), append(args, limit)...).
		Scan(&names, &counts, &res.Conflicted)
	if err != nil {
		return res, err
	}
	for i, n := range names {
		res.Destinations = append(res.Destinations, RedriveDestination{Name: n, Count: int(counts[i])})
		res.Moved += int(counts[i])
	}
	// Committed on abay's own pool, so this process's workers can be woken now. On a caller's
	// transaction the statement's NOTIFY wakes them at commit.
	if opts.DB == nil {
		for _, d := range res.Destinations {
			c.workers.wakeQueue(d.Name)
		}
	}
	return res, nil
}

// PreviewRedrive reports what Redrive with the same options would do in the dead letter queue
// name, without moving anything. It uses the same matching, so its counts agree with what a
// redrive would take at that moment. It reads at most opts.Limit jobs of each kind rather than
// counting them all. It cannot see policy conflicts ahead of time: a job it counts for a
// destination may still be refused there. It does see a job with no singleton key bound for a
// PolicyKeyStrictFIFO queue, and counts it as unroutable. Ported from pg-boss 12.41.0 (manager.ts previewRedrive).
func (c *Client) PreviewRedrive(ctx context.Context, name string, opts RedriveOptions) (RedrivePreview, error) {
	var res RedrivePreview
	limit := opts.Limit
	switch {
	case limit == 0:
		limit = listLimitDefault
	case limit < 1 || limit > listLimitMax:
		return res, invalidArg("PreviewRedrive: Limit must be between 1 and %d, got %d", listLimitMax, limit)
	}
	args, err := redriveArgs("PreviewRedrive", name, opts)
	if err != nil {
		return res, err
	}
	rt, err := c.runtime()
	if err != nil {
		return res, err
	}
	q, err := c.resolveQueue(ctx, rt, name)
	if err != nil {
		return res, err
	}
	rows, err := rt.db(opts.DB).Query(ctx, plans.PreviewRedrive(c.cfg.schema, q.Table), append(args, limit)...)
	if err != nil {
		return res, err
	}
	defer rows.Close()
	counts := map[string]int{}
	for rows.Next() {
		var dest *string
		if err := rows.Scan(&dest); err != nil {
			return RedrivePreview{}, err
		}
		res.Total++
		if dest == nil {
			res.Unroutable++
		} else {
			counts[*dest]++
		}
	}
	if err := rows.Err(); err != nil {
		return RedrivePreview{}, err
	}
	for n, k := range counts {
		res.Destinations = append(res.Destinations, RedriveDestination{Name: n, Count: k})
	}
	sort.Slice(res.Destinations, func(i, j int) bool {
		a, b := res.Destinations[i], res.Destinations[j]
		return a.Count > b.Count || (a.Count == b.Count && a.Name < b.Name)
	})
	return res, nil
}

// redriveArgs validates the dead letter queue name and the filter half of opts, and returns the
// statement's parameters $1 to $6 in the order plans.RedriveJobs and plans.PreviewRedrive read them
// (pg-boss #redriveFilterValues). An unset filter is NULL.
func redriveArgs(op, name string, opts RedriveOptions) ([]any, error) {
	if err := validQueueName(name); err != nil {
		return nil, err
	}
	args := []any{name, nil, nil, nil, nil, nil}
	if opts.Destination != "" {
		if err := validQueueName(opts.Destination); err != nil {
			return nil, err
		}
		args[1] = opts.Destination
	}
	if opts.SourceName != "" {
		if err := validQueueName(opts.SourceName); err != nil {
			return nil, err
		}
		args[2] = opts.SourceName
	}
	if opts.Data != nil {
		b, err := json.Marshal(opts.Data)
		if err != nil {
			return nil, invalidArg("%s: Data does not marshal to JSON: %v", op, err)
		}
		if t := bytes.TrimSpace(b); len(t) == 0 || t[0] != '{' {
			return nil, invalidArg("%s: Data must marshal to a JSON object, got %s", op, b)
		}
		args[3] = string(b)
	}
	if !opts.CreatedBefore.IsZero() {
		args[4] = opts.CreatedBefore
	}
	if opts.IDs != nil {
		ids, err := canonicalIDs(op, opts.IDs)
		if err != nil {
			return nil, err
		}
		args[5] = ids
	}
	return args, nil
}
