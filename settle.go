package abay

import (
	"context"

	"github.com/dagimg-dot/abay/internal/plans"
)

// SettleResult reports what a call that settles or changes jobs did.
type SettleResult struct {
	// Requested is how many jobs or ids the call was given.
	Requested int
	// Affected is how many jobs the call changed.
	Affected int
	// Settled are the ids of the jobs the call changed, in canonical form (lower case,
	// hyphenated). Resume and Retry leave it nil, since their statements report counts only.
	Settled []string
}

// CompleteOptions configures Complete and CompleteByID.
type CompleteOptions struct {
	// DB runs the call instead of abay's pool, for example a caller's pgx.Tx.
	DB DB
	// IncludeQueued also completes jobs that are still created or waiting for a retry, not only
	// active ones. A blocked flow child completed this way is unblocked.
	IncludeQueued bool
}

// SettleOptions configures Fail, Cancel, Touch, DeleteJob, Resume, Retry and their ByID
// variants.
type SettleOptions struct {
	// DB runs the call instead of abay's pool, for example a caller's pgx.Tx.
	DB DB
}

// settleKind is the statement a settle call runs.
type settleKind int

const (
	settleComplete settleKind = iota
	settleFail
	settleFailFinal // a fail with no retry, for a payload that does not decode
	settleCancel
	settleTouch
	settleDelete
)

var settleOps = map[settleKind]string{
	settleComplete:  "complete",
	settleFail:      "fail",
	settleFailFinal: "fail",
	settleCancel:    "cancel",
	settleTouch:     "touch",
	settleDelete:    "delete job",
}

// fails reports whether the kind fails jobs.
func (k settleKind) fails() bool { return k == settleFail || k == settleFailFinal }

// settleCall is one settle: its statement, its jobs and, when fenced, the attempt of each.
type settleCall struct {
	kind          settleKind
	name          string
	db            DB
	ids           []string
	jobs          []*Job // the fetched jobs of a fenced call, nil for the ByID variants
	tries         []int  // nil: unfenced
	output        *string
	includeQueued bool
}

// Complete completes jobs a fetch returned, with output stored on each: active jobs move to
// completed. Each job is fenced to the attempt it was fetched at, so a job that expired, failed or
// was claimed again since is left alone. When fewer jobs were completed than given, the result
// comes back with an error wrapping ErrNotSettled.
//
// output is any value encoding/json can marshal. A JSON object is stored as it is, null as no
// output, and anything else as {"value": ...}; an error is stored as {"name", "message"}.
//
// Completing a job of a concurrency group, or of a singleton, stately or key_strict_fifo queue,
// frees a slot another job may be waiting for. On a queue with Notify set the call then sends a
// NOTIFY, committed with it, and on abay's own pool it also wakes this process's workers of the
// queue. Cancel and DeleteJob do the same.
//
// Completing a flow parent (see Flow) sends a NOTIFY that makes the flow resolver of every
// listening process pass it on to its children at once, and on abay's own pool it starts a pass in
// this process too.
func (c *Client) Complete(ctx context.Context, name string, jobs []*Job, output any, opts CompleteOptions) (SettleResult, error) {
	return c.settleJobs(ctx, settleComplete, name, jobs, output, opts.DB, opts.IncludeQueued)
}

// CompleteByID completes jobs by id, whatever attempt they are in: active ones, or with
// IncludeQueued created and retry ones too. Jobs in another state are left alone and lower the
// result's Affected; that is not an error. output is stored as Complete describes.
func (c *Client) CompleteByID(ctx context.Context, name string, ids []string, output any, opts CompleteOptions) (SettleResult, error) {
	return c.settleIDs(ctx, settleComplete, name, ids, output, opts.DB, opts.IncludeQueued)
}

// Fail fails jobs a fetch returned, fenced to the attempt each was fetched at, with output stored
// on each as Complete describes. A job with retries left moves to retry and can be fetched again
// after its retry delay; otherwise it moves to failed and, when it has a dead letter queue, a copy
// goes there. A retry that the queue's policy refuses (a stately key that already has a job
// waiting for a retry) fails the job for good instead. When fewer jobs were failed than given, the
// result comes back with an error wrapping ErrNotSettled.
//
// A retry due at once and a dead letter copy are announced with a NOTIFY, committed with the fail,
// on a queue that has Notify set. On abay's own pool the fail also wakes this process's workers of
// the queue and of its dead letter queue.
func (c *Client) Fail(ctx context.Context, name string, jobs []*Job, output any, opts SettleOptions) (SettleResult, error) {
	return c.settleJobs(ctx, settleFail, name, jobs, output, opts.DB, false)
}

// FailByID fails jobs by id, as Fail does, whatever attempt they are in. Created and retry jobs can
// be failed too.
func (c *Client) FailByID(ctx context.Context, name string, ids []string, output any, opts SettleOptions) (SettleResult, error) {
	return c.settleIDs(ctx, settleFail, name, ids, output, opts.DB, false)
}

// Cancel cancels jobs a fetch returned, fenced to the attempt each was fetched at. Cancelling frees
// the job's policy and throttle slots; Resume undoes it. When fewer jobs were cancelled than given,
// the result comes back with an error wrapping ErrNotSettled.
func (c *Client) Cancel(ctx context.Context, name string, jobs []*Job, opts SettleOptions) (SettleResult, error) {
	return c.settleJobs(ctx, settleCancel, name, jobs, nil, opts.DB, false)
}

// CancelByID cancels created, retry and active jobs by id.
func (c *Client) CancelByID(ctx context.Context, name string, ids []string, opts SettleOptions) (SettleResult, error) {
	return c.settleIDs(ctx, settleCancel, name, ids, nil, opts.DB, false)
}

// Touch refreshes the heartbeat of jobs a fetch returned, fenced to the attempt each was fetched
// at. A job missing from the result's Settled is one this attempt no longer holds; the error then
// wraps ErrNotSettled.
func (c *Client) Touch(ctx context.Context, name string, jobs []*Job, opts SettleOptions) (SettleResult, error) {
	return c.settleJobs(ctx, settleTouch, name, jobs, nil, opts.DB, false)
}

// TouchByID refreshes the heartbeat of active jobs by id.
func (c *Client) TouchByID(ctx context.Context, name string, ids []string, opts SettleOptions) (SettleResult, error) {
	return c.settleIDs(ctx, settleTouch, name, ids, nil, opts.DB, false)
}

// DeleteJob deletes jobs a fetch returned, fenced to the attempt each was fetched at. When fewer
// jobs were deleted than given, the result comes back with an error wrapping ErrNotSettled.
func (c *Client) DeleteJob(ctx context.Context, name string, jobs []*Job, opts SettleOptions) (SettleResult, error) {
	return c.settleJobs(ctx, settleDelete, name, jobs, nil, opts.DB, false)
}

// DeleteJobByID deletes jobs in any state by id.
func (c *Client) DeleteJobByID(ctx context.Context, name string, ids []string, opts SettleOptions) (SettleResult, error) {
	return c.settleIDs(ctx, settleDelete, name, ids, nil, opts.DB, false)
}

func (c *Client) settleJobs(ctx context.Context, kind settleKind, name string, jobs []*Job, output any, db DB, includeQueued bool) (SettleResult, error) {
	op := settleOps[kind]
	if err := validQueueName(name); err != nil {
		return SettleResult{}, err
	}
	ids, tries, err := attempts(op, jobs)
	if err != nil {
		return SettleResult{}, err
	}
	call := settleCall{kind: kind, name: name, db: db, ids: ids, jobs: jobs, tries: tries, includeQueued: includeQueued}
	if call.output, err = settleOutput(kind, output); err != nil {
		return SettleResult{}, err
	}
	res, err := c.runSettle(ctx, call)
	if err != nil {
		return res, err
	}
	noteHandlerSettle(ctx, kind, res.Settled)
	return res, notSettled(op, name, ids, res)
}

// settleIDs is the unfenced path.
func (c *Client) settleIDs(ctx context.Context, kind settleKind, name string, ids []string, output any, db DB, includeQueued bool) (SettleResult, error) {
	op := settleOps[kind]
	if err := validQueueName(name); err != nil {
		return SettleResult{}, err
	}
	ids, err := canonicalIDs(op, ids)
	if err != nil {
		return SettleResult{}, err
	}
	call := settleCall{kind: kind, name: name, db: db, ids: ids, includeQueued: includeQueued}
	if call.output, err = settleOutput(kind, output); err != nil {
		return SettleResult{}, err
	}
	res, err := c.runSettle(ctx, call)
	if err == nil {
		noteHandlerSettle(ctx, kind, res.Settled)
	}
	return res, err
}

func settleOutput(kind settleKind, output any) (*string, error) {
	if kind != settleComplete && !kind.fails() {
		return nil, nil
	}
	return outputJSON(output)
}

// notSettled returns the ErrNotSettled error for a fenced call that left some of ids alone, or
// nil.
func notSettled(op, name string, ids []string, res SettleResult) error {
	settled := make(map[string]bool, len(res.Settled))
	for _, id := range res.Settled {
		settled[id] = true
	}
	var missing []string
	for _, id := range ids {
		if !settled[id] {
			missing = append(missing, id)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	return &NotSettledError{Op: op, Queue: name, Requested: res.Requested, Affected: res.Affected, Missing: missing}
}

// runSettle runs one settle statement and, for a delete on abay's own pool, takes the deleted jobs
// off the queue's cached counts. On abay's own pool it wakes this process's workers of the queue
// after a fail, and after a complete, cancel or delete that may have freed a slot: of a job in a
// concurrency group, or of a singleton, stately or key_strict_fifo queue (abay addition). A
// complete there that completed a flow parent asks the flow resolver for a pass over the queue
// (abay addition).
func (c *Client) runSettle(ctx context.Context, call settleCall) (SettleResult, error) {
	res := SettleResult{Requested: len(call.ids)}
	rt, err := c.runtime()
	if err != nil {
		return res, err
	}
	q, err := c.resolveQueue(ctx, rt, call.name)
	if err != nil {
		return res, err
	}
	s, fenced := c.cfg.schema, call.tries != nil
	var sql string
	args := []any{call.name, call.ids}
	switch call.kind {
	case settleComplete:
		sql = plans.CompleteJobs(s, q.Table, call.includeQueued, fenced, q.Notify)
		args = append(args, call.output)
	case settleFail:
		sql = plans.FailJobsByID(s, q.Table, fenced)
		args = append(args, call.output)
	case settleFailFinal:
		sql = plans.FailJobsByIDFinal(s, q.Table, fenced)
		args = append(args, call.output)
	case settleCancel:
		sql = plans.CancelJobs(s, q.Table, fenced, q.Notify)
	case settleTouch:
		sql = plans.TouchJobs(s, q.Table, fenced)
	case settleDelete:
		sql = plans.DeleteJobsByID(s, q.Table, fenced, q.Notify)
	}
	if fenced {
		args = append(args, plans.AttemptPairs(call.ids, call.tries))
	}
	db := rt.db(call.db)
	var count int64
	var freed, blocking bool
	switch call.kind {
	case settleDelete:
		var retained int
		if err := db.QueryRow(ctx, sql, args...).Scan(&count, &res.Settled, &retained, &freed); err != nil {
			return res, err
		}
		res.Affected = int(count)
		c.reduceRetained(ctx, rt, call.db, call.name, retained, retained)
	case settleComplete:
		if err := db.QueryRow(ctx, sql, args...).Scan(&count, &res.Settled, &freed, &blocking); err != nil {
			return res, err
		}
		res.Affected = int(count)
	case settleCancel:
		if err := db.QueryRow(ctx, sql, args...).Scan(&count, &res.Settled, &freed); err != nil {
			return res, err
		}
		res.Affected = int(count)
	default:
		if err := db.QueryRow(ctx, sql, args...).Scan(&count, &res.Settled); err != nil {
			return res, err
		}
		res.Affected = int(count)
	}
	// On a caller's transaction the jobs are not visible until it commits; the NOTIFY the statement
	// sends on a notify queue wakes workers then.
	if call.db == nil {
		switch {
		case call.kind.fails() && res.Affected > 0:
			c.workers.failed(q, call.jobs)
		case freed:
			c.workers.wakeQueue(q.Name)
		}
		if blocking {
			// A completed flow parent: pass it on to its children now (abay addition).
			c.flows.hint(q.Name)
		}
	}
	return res, nil
}

// reduceRetained takes jobs a delete or resume moved out of the queue's completed and cancelled set
// off its cached retained_count (and deleted off total_count), so the counts do not wait for the
// next maintenance pass. Only on abay's own pool: on a caller's transaction the update would hold
// the queue row until the caller commits, so the next maintenance pass corrects the counts instead.
// The jobs have changed by now, so a failure goes to OnError rather than to the caller.
func (c *Client) reduceRetained(ctx context.Context, rt *runtime, callerDB DB, name string, retained, deleted int) {
	if retained <= 0 || callerDB != nil {
		return
	}
	if _, err := rt.pool.Exec(ctx, plans.ReduceRetainedCount(c.cfg.schema), name, retained, deleted); err != nil {
		c.reportError(opError("reduce cached job counts", name, err))
	}
}

// Resume moves cancelled jobs back to created, by id. A start time already past moves up to now,
// and the retention deadline moves with it. Jobs in another state are left alone and lower
// Affected. Resuming a job into a policy slot another job holds fails with a unique violation.
func (c *Client) Resume(ctx context.Context, name string, ids []string, opts SettleOptions) (SettleResult, error) {
	if err := validQueueName(name); err != nil {
		return SettleResult{}, err
	}
	ids, err := canonicalIDs("resume", ids)
	if err != nil {
		return SettleResult{}, err
	}
	res := SettleResult{Requested: len(ids)}
	rt, err := c.runtime()
	if err != nil {
		return res, err
	}
	q, err := c.resolveQueue(ctx, rt, name)
	if err != nil {
		return res, err
	}
	var count int64
	var retained int
	if err := rt.db(opts.DB).QueryRow(ctx, plans.ResumeJobs(c.cfg.schema, q.Table), name, ids).Scan(&count, &retained); err != nil {
		return res, err
	}
	res.Affected = int(count)
	c.reduceRetained(ctx, rt, opts.DB, name, retained, 0)
	c.wakeMoved(opts.DB, name, res.Affected)
	return res, nil
}

// Retry moves failed jobs back to retry, by id, and raises each one's retry limit by one, so the
// manual retry does not need a retry left. Jobs in another state are left alone and lower
// Affected. On a stately queue whose key already has a job waiting for a retry, it fails with a
// unique violation.
func (c *Client) Retry(ctx context.Context, name string, ids []string, opts SettleOptions) (SettleResult, error) {
	if err := validQueueName(name); err != nil {
		return SettleResult{}, err
	}
	ids, err := canonicalIDs("retry", ids)
	if err != nil {
		return SettleResult{}, err
	}
	res := SettleResult{Requested: len(ids)}
	rt, err := c.runtime()
	if err != nil {
		return res, err
	}
	if _, err := c.resolveQueue(ctx, rt, name); err != nil {
		return res, err
	}
	var count int64
	if err := rt.db(opts.DB).QueryRow(ctx, plans.RetryJobs(c.cfg.schema), name, ids).Scan(&count); err != nil {
		return res, err
	}
	res.Affected = int(count)
	c.wakeMoved(opts.DB, name, res.Affected)
	return res, nil
}

// wakeMoved wakes the workers of queue after Resume or Retry moved affected jobs back to queued on
// the client's own pool, where they are due at once unless they were deferred to a later start. On
// a caller's transaction the statement's NOTIFY (on a queue with notify set) wakes them at commit.
func (c *Client) wakeMoved(callerDB DB, queue string, affected int) {
	if callerDB == nil && affected > 0 {
		c.workers.wakeQueue(queue)
	}
}

// restore gives fetched jobs back to created without spending an attempt (pg-boss's internal
// restore()), at the attempt they were fetched at. It is for jobs claimed but not yet handed to a
// handler. The group concurrency give-back runs the same statement through giveBack. A policy index
// can refuse a job its way back, which fails the call with a unique violation.
func (c *Client) restore(ctx context.Context, name string, jobs []*Job, db DB) error {
	ids, tries, err := attempts("restore", jobs)
	if err != nil {
		return err
	}
	rt, err := c.runtime()
	if err != nil {
		return err
	}
	q, err := c.resolveQueue(ctx, rt, name)
	if err != nil {
		return err
	}
	_, err = rt.db(db).Exec(ctx, plans.RestoreJobs(c.cfg.schema, q.Table), name, ids, plans.AttemptPairs(ids, tries))
	return err
}
