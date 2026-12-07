package abay

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dagimg-dot/abay/internal/pgdb"
	"github.com/dagimg-dot/abay/internal/plans"
)

// GetJobOptions configures GetJob.
type GetJobOptions struct {
	// DB runs the read instead of abay's pool, for example a caller's pgx.Tx.
	DB DB
}

// GetJob reads one job of a queue with its metadata, or nil when the queue has no job with that id.
func (c *Client) GetJob(ctx context.Context, name, id string, opts GetJobOptions) (*Job, error) {
	if err := validQueueName(name); err != nil {
		return nil, err
	}
	canon, ok := plans.CanonicalUUID(id)
	if !ok {
		return nil, invalidArg("GetJob: %q is not a uuid", id)
	}
	rt, err := c.runtime()
	if err != nil {
		return nil, err
	}
	q, err := c.resolveQueue(ctx, rt, name)
	if err != nil {
		return nil, err
	}
	rows, err := rt.db(opts.DB).Query(ctx, plans.GetJobByID(c.cfg.schema, q.Table), name, canon)
	if err != nil {
		return nil, err
	}
	jobs, err := pgx.CollectRows(rows, scanJobAll)
	if err != nil || len(jobs) == 0 {
		return nil, err
	}
	return jobs[0], nil
}

// FindJobsOptions filters and pages FindJobs. Every filter set must match.
type FindJobsOptions struct {
	// DB runs the read instead of abay's pool, for example a caller's pgx.Tx.
	DB DB
	// ID matches one job id.
	ID string
	// Key matches the singleton key.
	Key string
	// Data matches jobs whose payload contains this value, by jsonb containment (@>): an object
	// matches payloads holding at least its keys with equal values. nil matches every job.
	Data any
	// Queued matches only jobs that are created or waiting for a retry.
	Queued bool
	// Limit caps the number of jobs returned. Default 1000; 1 to 100000.
	Limit int
	// After returns only jobs after this one, the last job of the previous page. The job must
	// still exist, or the call fails with ErrInvalidArgument.
	After string
}

// FindJobs reads a queue's jobs with their metadata, oldest first (by creation time, then id).
// Page through them by passing the last id of each page as the next call's After.
func (c *Client) FindJobs(ctx context.Context, name string, opts FindJobsOptions) ([]*Job, error) {
	if err := validQueueName(name); err != nil {
		return nil, err
	}
	limit := opts.Limit
	switch {
	case limit == 0:
		limit = listLimitDefault
	case limit < 1 || limit > listLimitMax:
		return nil, invalidArg("FindJobs: Limit must be between 1 and %d, got %d", listLimitMax, limit)
	}
	var id, after string
	if opts.ID != "" {
		var ok bool
		if id, ok = plans.CanonicalUUID(opts.ID); !ok {
			return nil, invalidArg("FindJobs: ID %q is not a uuid", opts.ID)
		}
	}
	if opts.After != "" {
		var ok bool
		if after, ok = plans.CanonicalUUID(opts.After); !ok {
			return nil, invalidArg("FindJobs: After %q is not a uuid", opts.After)
		}
	}
	var data string
	if opts.Data != nil {
		b, err := json.Marshal(opts.Data)
		if err != nil {
			return nil, invalidArg("FindJobs: Data does not marshal to JSON: %v", err)
		}
		data = string(b)
	}
	rt, err := c.runtime()
	if err != nil {
		return nil, err
	}
	q, err := c.resolveQueue(ctx, rt, name)
	if err != nil {
		return nil, err
	}
	db := rt.db(opts.DB)

	args := []any{name}
	if id != "" {
		args = append(args, id)
	}
	if opts.Key != "" {
		args = append(args, opts.Key)
	}
	if opts.Data != nil {
		args = append(args, data)
	}
	if after != "" {
		// A job deleted since the previous page would otherwise end the list early without saying so.
		var createdOn time.Time
		err := db.QueryRow(ctx, plans.FindJobsAnchor(c.cfg.schema, q.Table), name, after).Scan(&createdOn)
		if pgdb.IsNoRows(err) {
			return nil, invalidArg("FindJobs: After names a job that no longer exists")
		}
		if err != nil {
			return nil, err
		}
		args = append(args, createdOn, after)
	}
	args = append(args, limit)

	sql := plans.FindJobs(c.cfg.schema, q.Table, plans.FindJobsOptions{
		ByID:   id != "",
		ByKey:  opts.Key != "",
		ByData: opts.Data != nil,
		Queued: opts.Queued,
		After:  after != "",
	})
	rows, err := db.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, scanJobAll)
}
