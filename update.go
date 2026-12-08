package abay

import (
	"context"
	"encoding/json"
	"math"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dagimg-dot/abay/internal/pgdb"
	"github.com/dagimg-dot/abay/internal/plans"
)

// JobMatch picks which queued jobs an Update or Upsert by SingletonKey edits when several share the
// key, by creation time. Several queued jobs can share a key on a standard queue, under throttling
// or debouncing, and wherever a queue's policy allows more than one queued job per key.
type JobMatch string

// Match strategies (pg-boss JobMatchStrategy).
const (
	// MatchNewest edits the most recently created match. It is the default.
	MatchNewest JobMatch = plans.MatchNewest
	// MatchOldest edits the earliest created match.
	MatchOldest JobMatch = plans.MatchOldest
	// MatchAll edits every match.
	MatchAll JobMatch = plans.MatchAll
)

// UpdateOptions selects the jobs Update and Upsert edit and says what changes. Exactly one of ID and
// SingletonKey must be set. Every other field left unset (nil, zero) leaves the job's value as it
// is: an update is a partial edit, not a new Send. The job's id, state, singleton key and throttle
// slot never change.
//
// Upsert inserts a job when nothing matched: the fields set here then mean what SendOptions' fields
// of the same name mean, ID or SingletonKey included, and everything unset or cleared inherits the
// queue's setting.
type UpdateOptions struct {
	// DB runs the statements instead of abay's pool, for example a caller's pgx.Tx: the change then
	// exists only if that transaction commits. abay issues no BEGIN or COMMIT on it.
	DB DB

	// ID targets the job with this id, a uuid. Upsert inserts a job with this id when none is
	// queued.
	ID string
	// SingletonKey targets the queued jobs with this singleton key; Match says which of them.
	SingletonKey string
	// Match picks among several queued jobs with SingletonKey. Default MatchNewest. Only valid with
	// SingletonKey.
	Match JobMatch

	// Priority sets the priority.
	Priority *int
	// StartAfter moves the start time to this long after now. Ptr(time.Duration(0)), or a negative
	// value, makes the job due now. keep_until moves by the job's retention window, unless
	// Retention is set too. Cannot be combined with StartAt.
	StartAfter *time.Duration
	// StartAt moves the start time to this instant. The zero time leaves it. Cannot be combined
	// with StartAfter.
	StartAt time.Time
	// Group moves the job to this concurrency group, its tier included: a Group without Tier clears
	// the tier. nil leaves the group.
	Group *Group
	// DeadLetter sets the dead letter queue. Ptr("") clears it.
	DeadLetter *string
	// RetryLimit sets how many times the job is retried after failing. At least 0.
	RetryLimit *int
	// RetryDelay sets the delay before a retry.
	RetryDelay *time.Duration
	// RetryBackoff sets exponential backoff.
	RetryBackoff *bool
	// RetryDelayMax sets the backoff cap. Only valid with RetryBackoff set to true in the same call.
	// Ptr(time.Duration(0)) is a cap of 0, not a clear; see ClearRetryDelayMax.
	RetryDelayMax *time.Duration
	// ClearRetryDelayMax removes the backoff cap, as UpdateQueueOptions.ClearRetryDelayMax does for
	// a queue. It needs no RetryBackoff and cannot be combined with RetryDelayMax. An inserted job
	// then inherits the queue's cap. pg-boss takes retryDelayMax: null for this.
	ClearRetryDelayMax bool
	// ExpireIn sets how long the job may stay active. 0 leaves it; otherwise 1s to 14 days.
	ExpireIn time.Duration
	// Retention sets how long the job may wait to start, counted from its start time (new or kept),
	// before it is deleted. 0 leaves it; otherwise at least 1s.
	Retention time.Duration
	// DeleteAfter sets how long the job is kept once finished. Ptr(time.Duration(0)) keeps it
	// forever.
	DeleteAfter *time.Duration
	// Heartbeat sets how often the job must be touched while active, at least 10s.
	// Ptr(time.Duration(0)) turns heartbeats off.
	Heartbeat *time.Duration
}

// UpdateResult reports what Update edited (pg-boss UpdateResponse).
type UpdateResult struct {
	// Jobs are the ids of the jobs edited. Empty when nothing matched: no queued job had the ID or
	// SingletonKey, for example because it was already fetched.
	Jobs []string
	// Updated is len(Jobs).
	Updated int
}

// UpsertResult reports what Upsert did (pg-boss UpsertResponse). Either Updated or Inserted is
// non-zero, unless nothing matched and the queue refused the insert: then both are 0 and Jobs is
// empty.
type UpsertResult struct {
	// Jobs are the ids of the jobs edited, or of the one job inserted.
	Jobs []string
	// Updated is how many queued jobs were edited in place.
	Updated int
	// Inserted is 1 when no queued job matched and a job was inserted, else 0.
	Inserted int
}

// updateRequest is a validated Update or Upsert.
type updateRequest struct {
	byKey   bool
	match   string
	setData bool
	// payload holds only the fields to change, under the recordset's keys, so the same object is
	// UpdateJob's $1 and, in an array, InsertJobs's.
	payload map[string]any
	// startAfter is the payload's startAfter, for the wake-up after an insert.
	startAfter *string
}

// request validates opts with data as pg-boss's checkUpdateArgs does (attorney.ts) and builds the
// payload. data nil (untyped) leaves the payload; anything else is marshaled and replaces it, and a
// value that marshals to JSON null clears it.
func (o UpdateOptions) request(method string, data any) (updateRequest, error) {
	var r updateRequest
	p := map[string]any{}
	if (o.ID == "") == (o.SingletonKey == "") {
		return r, invalidArg("%s requires exactly one of ID or SingletonKey", method)
	}
	if o.ID != "" {
		if o.Match != "" {
			return r, invalidArg("%s: Match is only valid when targeting jobs by SingletonKey", method)
		}
		id, ok := plans.CanonicalUUID(o.ID)
		if !ok {
			return r, invalidArg("%s: ID %q is not a uuid", method, o.ID)
		}
		p["id"] = id
	} else {
		r.byKey = true
		p["singletonKey"] = o.SingletonKey
		switch o.Match {
		case "":
			r.match = plans.MatchNewest
		case MatchNewest, MatchOldest, MatchAll:
			r.match = string(o.Match)
		default:
			return r, invalidArg("%s: Match must be one of %s, %s, %s, got %q", method, MatchNewest, MatchOldest, MatchAll, o.Match)
		}
	}
	if data != nil {
		b, err := json.Marshal(data)
		if err != nil {
			return r, invalidArg("data does not marshal to JSON: %v", err)
		}
		r.setData = true
		p["data"] = json.RawMessage(b)
	}
	if o.Priority != nil {
		if *o.Priority < math.MinInt32 || *o.Priority > math.MaxInt32 {
			return r, invalidArg("Priority must fit in 32 bits, got %d", *o.Priority)
		}
		p["priority"] = *o.Priority
	}
	switch {
	case o.StartAfter != nil && !o.StartAt.IsZero():
		return r, invalidArg("StartAfter and StartAt cannot both be set")
	case o.StartAfter != nil:
		// Unlike Send, any value is kept, 0 and negative included: it pulls the job forward to now
		// (pg-boss checkUpdateArgs).
		s := strconv.FormatFloat(o.StartAfter.Seconds(), 'f', -1, 64)
		r.startAfter = &s
	case !o.StartAt.IsZero():
		s := o.StartAt.UTC().Format(time.RFC3339Nano)
		r.startAfter = &s
	}
	if r.startAfter != nil {
		p["startAfter"] = *r.startAfter
	}
	if o.Group != nil {
		if o.Group.ID == "" {
			return r, invalidArg("Group.ID must be a non-empty string")
		}
		p["groupId"] = o.Group.ID
		p["groupTier"] = nil
		if o.Group.Tier != "" {
			p["groupTier"] = o.Group.Tier
		}
	}
	if o.DeadLetter != nil {
		p["deadLetter"] = nil
		if *o.DeadLetter != "" {
			if err := validQueueName(*o.DeadLetter); err != nil {
				return r, err
			}
			p["deadLetter"] = *o.DeadLetter
		}
	}
	if o.RetryLimit != nil {
		if *o.RetryLimit < 0 || *o.RetryLimit > math.MaxInt32 {
			return r, invalidArg("RetryLimit must be an integer >= 0")
		}
		p["retryLimit"] = *o.RetryLimit
	}
	secs := func(key, name string, d time.Duration, min, max time.Duration) error {
		n, err := seconds(name, d, min, max)
		if err == nil {
			p[key] = n
		}
		return err
	}
	if o.RetryDelay != nil {
		if err := secs("retryDelay", "RetryDelay", *o.RetryDelay, 0, maxSeconds); err != nil {
			return r, err
		}
	}
	if o.RetryBackoff != nil {
		p["retryBackoff"] = *o.RetryBackoff
	}
	switch {
	case o.RetryDelayMax != nil && o.ClearRetryDelayMax:
		return r, invalidArg("RetryDelayMax and ClearRetryDelayMax cannot both be set")
	case o.ClearRetryDelayMax:
		// A JSON null clears the column; pg-boss checkUpdateArgs lets a null cap through without
		// retryBackoff.
		p["retryDelayMax"] = nil
	case o.RetryDelayMax != nil:
		if o.RetryBackoff == nil || !*o.RetryBackoff {
			return r, invalidArg("RetryDelayMax can only be set if RetryBackoff is true")
		}
		if err := secs("retryDelayMax", "RetryDelayMax", *o.RetryDelayMax, 0, maxSeconds); err != nil {
			return r, err
		}
	}
	if o.ExpireIn != 0 {
		if err := secs("expireInSeconds", "ExpireIn", o.ExpireIn, time.Second, MaxExpireIn); err != nil {
			return r, err
		}
	}
	if o.Retention != 0 {
		if err := secs("retentionSeconds", "Retention", o.Retention, time.Second, maxSeconds); err != nil {
			return r, err
		}
	}
	if o.DeleteAfter != nil {
		if err := secs("deleteAfterSeconds", "DeleteAfter", *o.DeleteAfter, 0, maxSeconds); err != nil {
			return r, err
		}
	}
	if o.Heartbeat != nil {
		p["heartbeatSeconds"] = nil
		if *o.Heartbeat != 0 {
			if err := secs("heartbeatSeconds", "Heartbeat", *o.Heartbeat, MinHeartbeat, maxSeconds); err != nil {
				return r, err
			}
		}
	}
	r.payload = p
	return r, nil
}

// updatedJob is one row of plans.UpdateJob.
type updatedJob struct {
	id    string
	dueIn float64
}

// updateJobs runs plans.UpdateJob for req on db.
func (c *Client) updateJobs(ctx context.Context, db DB, q *Queue, req updateRequest, body string) ([]updatedJob, error) {
	sql := plans.UpdateJob(c.cfg.schema, plans.UpdateJobOptions{
		Table: q.Table, ByKey: req.byKey, Match: req.match, Data: req.setData, Notify: q.Notify,
	})
	rows, err := db.Query(ctx, sql, body, q.Name)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (updatedJob, error) {
		var u updatedJob
		err := row.Scan(&u.id, &u.dueIn)
		return u, err
	})
}

// wakeUpdated wakes this process's workers of queue after jobs were edited on abay's own pool: at
// once when one of them is due now, else with a next-due hint for the earliest.
func (c *Client) wakeUpdated(queue string, jobs []updatedJob) {
	if len(jobs) == 0 {
		return
	}
	due := jobs[0].dueIn
	for _, j := range jobs[1:] {
		due = min(due, j.dueIn)
	}
	c.workers.dueIn(queue, time.Duration(due*float64(time.Second)))
}

func updatedIDs(jobs []updatedJob) []string {
	if len(jobs) == 0 {
		return nil
	}
	ids := make([]string, len(jobs))
	for i, j := range jobs {
		ids[i] = j.id
	}
	return ids
}

// Update edits queued (created or retry) jobs of a queue in place and returns the ids it edited.
// opts selects the jobs, by ID or by SingletonKey and Match, and holds the changes; see
// UpdateOptions. data nil (untyped) leaves the payload as it is. Any other value replaces it
// whole, as encoding/json marshals it: an update never merges into the stored payload, and a
// value that marshals to JSON null, such as json.RawMessage("null"), clears it.
//
// A job that is already active, or finished, is not edited; nothing matching is not an error, and
// the result is then empty. Update never inserts; see Upsert. A queue that does not exist is
// ErrQueueNotFound, and a DeadLetter queue that does not exist is ErrQueueNotFound too (with
// opts.DB, at the caller's COMMIT, as a foreign key violation).
//
// On a queue with Notify set, an edited job that can run now sends one NOTIFY, committed with the
// edit. On abay's own pool Update also wakes this process's workers of the queue when an edited job
// is due now, and otherwise sets their next-due timer for the earliest edited job.
//
// Ported from pg-boss 12.41.0 (manager.ts update, plans.ts updateJob); the changes to the statement
// are listed on plans.UpdateJob. abay change: Group replaces the tier with the group, where
// pg-boss keeps the old tier when the new group has none.
func (c *Client) Update(ctx context.Context, name string, data any, opts UpdateOptions) (UpdateResult, error) {
	var res UpdateResult
	if err := validQueueName(name); err != nil {
		return res, err
	}
	req, err := opts.request("Update", data)
	if err != nil {
		return res, err
	}
	body, err := json.Marshal(req.payload)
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
	jobs, err := c.updateJobs(ctx, rt.db(opts.DB), q, req, string(body))
	if err != nil {
		return res, c.insertError(ctx, rt, name, err)
	}
	if opts.DB == nil {
		c.wakeUpdated(q.Name, jobs)
	}
	res.Jobs, res.Updated = updatedIDs(jobs), len(jobs)
	return res, nil
}

// upsertAttempts bounds how often Upsert on abay's own pool runs again after a serialization
// failure (pg-boss UPSERT_ATTEMPTS).
const upsertAttempts = 3

// Upsert edits the queued jobs opts selects, as Update does, and inserts a job when none matched.
// data and opts mean what they mean for Update; an inserted job is built from them as Send would
// build it, with ID or SingletonKey, and inherits the queue's setting for everything unset.
//
// It runs pg-boss's three steps (manager.ts upsert, issue #942): update; if nothing matched, insert;
// if the queue refused the insert, update again. An insert by SingletonKey marks the job with
// upsert_by_key, and the unique index job_i13 allows one created job per key among those, so
// concurrent Upserts of one key agree on one job: the second insert waits for the first, conflicts,
// and the second update edits the first's job. That holds on every queue policy, between Upserts
// only: a Send or Insert with the same key still adds a job wherever the policy allows. The insert
// can also be refused for good (an active job holding the key on a PolicyExclusive queue, a job
// with ID that is no longer queued); the result is then empty, with no error.
//
// A PolicyKeyStrictFIFO queue requires SingletonKey, so an Upsert by ID there is ErrInvalidArgument.
//
// On abay's own pool the steps run in one transaction. A serialization failure (where transactions
// default to REPEATABLE READ or SERIALIZABLE) runs the transaction again, three attempts in all. With opts.DB they run on the caller's DB directly and nothing is run again: under
// REPEATABLE READ or SERIALIZABLE a concurrent Upsert of the same key can fail the caller's
// transaction with SQLSTATE 40001, for the caller to retry. Under READ COMMITTED a conflicting
// insert never aborts the caller's transaction: it is skipped by ON CONFLICT DO NOTHING, and the
// update writes no column of a unique index.
//
// Wake-ups are Send's for an insert and Update's for an edit: one NOTIFY on a Notify queue when the
// job can run now, and on abay's own pool a local wake or next-due hint.
func (c *Client) Upsert(ctx context.Context, name string, data any, opts UpdateOptions) (UpsertResult, error) {
	var res UpsertResult
	if err := validQueueName(name); err != nil {
		return res, err
	}
	req, err := opts.request("Upsert", data)
	if err != nil {
		return res, err
	}
	body, err := json.Marshal(req.payload)
	if err != nil {
		return res, err
	}
	recs, err := json.Marshal([]map[string]any{req.payload})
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
	// The insert needs a key on a key_strict_fifo queue, so an upsert there must target one
	// (pg-boss manager.ts #upsert).
	if q.Policy == PolicyKeyStrictFIFO && !req.byKey {
		return res, invalidArg("%s queues require a singletonKey", PolicyKeyStrictFIFO)
	}
	insertSQL := plans.InsertJobs(c.cfg.schema, plans.InsertJobsOptions{Table: q.Table, Notify: q.Notify, UpsertByKey: req.byKey})

	var updated []updatedJob
	steps := func(db DB) error {
		res, updated = UpsertResult{}, nil
		var err error
		if updated, err = c.updateJobs(ctx, db, q, req, string(body)); err != nil || len(updated) > 0 {
			return err
		}
		rows, err := db.Query(ctx, insertSQL, string(recs), q.Name)
		if err != nil {
			return err
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil || len(ids) > 0 {
			res.Jobs, res.Inserted = ids, len(ids)
			return err
		}
		// The insert was skipped: a concurrent upsert or send won the race and its job is visible to
		// this statement's snapshot, so edit it.
		updated, err = c.updateJobs(ctx, db, q, req, string(body))
		return err
	}

	if opts.DB != nil {
		err = steps(opts.DB)
	} else {
		for attempt := 1; ; attempt++ {
			err = pgdb.InTx(ctx, rt.pool, func(tx pgx.Tx) error { return steps(tx) })
			if err == nil || pgdb.SQLState(err) != pgdb.CodeSerialization || attempt == upsertAttempts {
				break
			}
		}
	}
	// A deferred foreign key (the queue, or a dead letter queue) reports at COMMIT, so the error is
	// read after the transaction.
	if err != nil {
		return UpsertResult{}, c.insertError(ctx, rt, name, err)
	}
	if len(updated) > 0 {
		res.Jobs, res.Updated = updatedIDs(updated), len(updated)
	}
	if opts.DB == nil {
		if res.Inserted > 0 {
			c.workers.dueIn(q.Name, recordDueIn(jobRecord{StartAfter: req.startAfter}))
		} else {
			c.wakeUpdated(q.Name, updated)
		}
	}
	return res, nil
}
