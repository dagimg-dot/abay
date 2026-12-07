package abay

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dagimg-dot/abay/internal/pgdb"
	"github.com/dagimg-dot/abay/internal/plans"
)

// SubscribeOptions configures Subscribe.
type SubscribeOptions struct {
	// DB stores the subscription through this DB instead of abay's pool, for example a caller's
	// pgx.Tx: the subscription then exists only if that transaction commits.
	DB DB
}

// UnsubscribeOptions configures Unsubscribe.
type UnsubscribeOptions struct {
	// DB runs the delete instead of abay's pool, for example a caller's pgx.Tx.
	DB DB
}

// SubscriptionRef names a subscription, for paging GetSubscriptions.
type SubscriptionRef struct {
	Event string
	Queue string
}

// GetSubscriptionsOptions filters and pages GetSubscriptions.
type GetSubscriptionsOptions struct {
	// DB reads through this DB instead of abay's pool.
	DB DB
	// Event limits the list to the subscriptions of one event. "" lists every event's.
	Event string
	// Limit caps the subscriptions returned. Default 1000; 1 to 100000.
	Limit int
	// After continues past this subscription in (event, queue) order: pass the last one of the
	// previous page.
	After *SubscriptionRef
}

// Subscription is a queue's subscription to an event, as GetSubscriptions returns it.
type Subscription struct {
	// Event is the event the queue is subscribed to.
	Event string
	// Queue is the queue that receives a job when the event is published.
	Queue string
	// CreatedOn is when the subscription was first stored.
	CreatedOn time.Time
	// UpdatedOn is when the subscription was last stored.
	UpdatedOn time.Time
}

// PublishedJob is one job Publish created.
type PublishedJob struct {
	// Queue is the subscribed queue the job went to.
	Queue string
	// ID is the job's id.
	ID string
}

// PublishResult reports what Publish created. Both lists are empty when no queue is subscribed to
// the event.
type PublishResult struct {
	// Jobs lists the job created in each subscribed queue that took it, ordered by queue name.
	Jobs []PublishedJob
	// Dropped names the subscribed queues that took no job, ordered by name: the queue's policy, a
	// throttle slot or an existing job with the same ID refused it, as when Send returns "".
	Dropped []string
}

// validEvent checks an event name as pg-boss does (manager.ts subscribe, publish): it must not be
// empty. Any other string is an event name.
func validEvent(method, event string) error {
	if event == "" {
		return invalidArg("%s: event must be a non-empty string", method)
	}
	return nil
}

// Subscribe subscribes queue to event, so that Publish of the event sends a job to the queue.
// Subscribing again is not an error: it keeps the subscription and refreshes its UpdatedOn. A queue
// that does not exist is ErrQueueNotFound. DeleteQueue removes a queue's subscriptions with it.
// Ported from pg-boss 12.41.0 (manager.ts subscribe, plans.ts subscribe).
func (c *Client) Subscribe(ctx context.Context, event, queue string, opts SubscribeOptions) error {
	if err := validEvent("Subscribe", event); err != nil {
		return err
	}
	if err := validQueueName(queue); err != nil {
		return err
	}
	rt, err := c.runtime()
	if err != nil {
		return err
	}
	_, err = rt.db(opts.DB).Exec(ctx, plans.Subscribe(c.cfg.schema), event, queue)
	if pgErr := pgdb.PgError(err); pgErr != nil && pgErr.Code == pgdb.CodeForeignKeyViolation {
		return queueNotFoundCause(err, queue)
	}
	return err
}

// Unsubscribe removes the subscription of queue to event. Removing a subscription that does not
// exist is not an error. Ported from pg-boss 12.41.0 (manager.ts unsubscribe, plans.ts
// unsubscribe).
func (c *Client) Unsubscribe(ctx context.Context, event, queue string, opts UnsubscribeOptions) error {
	if err := validEvent("Unsubscribe", event); err != nil {
		return err
	}
	if err := validQueueName(queue); err != nil {
		return err
	}
	rt, err := c.runtime()
	if err != nil {
		return err
	}
	_, err = rt.db(opts.DB).Exec(ctx, plans.Unsubscribe(c.cfg.schema), event, queue)
	return err
}

// GetSubscriptions returns stored subscriptions in (event, queue) order, or with opts.Event the
// subscriptions of that event in queue order. Page through them by passing the last subscription
// of each page as the next call's After. Ported from pg-boss 12.41.0 (index.ts getSubscriptions,
// plans.ts getSubscriptions and getSubscriptionsByEvent).
func (c *Client) GetSubscriptions(ctx context.Context, opts GetSubscriptionsOptions) ([]*Subscription, error) {
	limit := opts.Limit
	switch {
	case limit == 0:
		limit = listLimitDefault
	case limit < 1 || limit > listLimitMax:
		return nil, invalidArg("GetSubscriptions: Limit must be between 1 and %d, got %d", listLimitMax, limit)
	}
	rt, err := c.runtime()
	if err != nil {
		return nil, err
	}
	var args []any
	if opts.Event != "" {
		args = append(args, opts.Event)
	}
	if opts.After != nil {
		args = append(args, opts.After.Event, opts.After.Queue)
	}
	args = append(args, limit)
	sql := plans.GetSubscriptions(c.cfg.schema, opts.After != nil)
	if opts.Event != "" {
		sql = plans.GetSubscriptionsByEvent(c.cfg.schema, opts.After != nil)
	}
	rows, err := rt.db(opts.DB).Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (*Subscription, error) {
		var s Subscription
		err := row.Scan(&s.Event, &s.Queue, &s.CreatedOn, &s.UpdatedOn)
		return &s, err
	})
}

// publishAttempts bounds how often Publish on abay's own pool runs its statement when a subscribed
// queue was deleted while it ran.
const publishAttempts = 3

// Publish sends a job to every queue subscribed to event and returns the job created in each. data
// and opts are as for Send, and every queue treats the job as Send would: the job inherits that
// queue's settings, takes its policy and dead letter queue, and is dropped when that queue's
// policy, a throttle slot or an existing job with opts.ID refuses it. A queue that drops the job
// does not stop the others from getting it; the result lists it in Dropped. opts.ID, when set, is
// the id of the job in every queue. With opts.Debounce, each queue whose slot refused the job gets
// it in the next slot, as SendDebounced does.
//
// Publishing an event no queue subscribes to is not an error: the result is empty. A
// PolicyKeyStrictFIFO queue requires opts.SingletonKey; when such a queue is subscribed and the key
// is unset, Publish creates no job in any queue and returns an error wrapping ErrInvalidArgument.
// A dead letter queue named in opts that does not exist is ErrQueueNotFound.
//
// The jobs are created by one statement, so they all commit or none do. With opts.DB they commit or
// roll back with the caller's transaction. Each queue with Notify set that received a job due now
// gets one NOTIFY, committed with the jobs. On abay's own pool Publish also wakes this process's
// workers of every queue that received a job, or with a deferred job sets their next-due timer.
//
// A subscribed queue deleted while Publish runs is skipped on abay's own pool: the statement fails
// at its foreign key and runs again, at most three times, without that queue. With opts.DB nothing
// is retried, because a failed statement aborts the caller's transaction (pg-boss documents the
// same). There the foreign keys are checked at the caller's COMMIT, as for Send, so a queue deleted
// meanwhile, or a missing dead letter queue, surfaces only then, as a foreign key violation.
//
// abay addition: pg-boss reads the subscriptions and then sends to each queue separately, so its
// publish is neither atomic nor one round trip, and returns nothing. The semantics of each queue's
// job are pg-boss's (manager.ts publish).
func (c *Client) Publish(ctx context.Context, event string, data any, opts SendOptions) (PublishResult, error) {
	var res PublishResult
	if err := validEvent("Publish", event); err != nil {
		return res, err
	}
	if opts.Debounce && opts.Throttle == 0 {
		return res, invalidArg("Debounce requires Throttle")
	}
	body, err := payload(data)
	if err != nil {
		return res, err
	}
	rec, err := opts.fields().record(body)
	if err != nil {
		return res, err
	}
	recs, err := json.Marshal([]jobRecord{rec})
	if err != nil {
		return res, err
	}
	rt, err := c.runtime()
	if err != nil {
		return res, err
	}
	db := rt.db(opts.DB)
	sql := plans.PublishJobs(c.cfg.schema, plans.PublishJobsOptions{Debounce: opts.Debounce})

	type row struct {
		name    string
		id      *string
		dueIn   *float64
		unkeyed bool
	}
	var rows []row
	for attempt := 1; ; attempt++ {
		r, qerr := db.Query(ctx, sql, string(recs), event)
		if qerr == nil {
			rows, qerr = pgx.CollectRows(r, func(cr pgx.CollectableRow) (row, error) {
				var x row
				err := cr.Scan(&x.name, &x.id, &x.dueIn, &x.unkeyed)
				return x, err
			})
		}
		if qerr == nil {
			break
		}
		retry, perr := c.publishError(rt, qerr)
		if !retry || opts.DB != nil || attempt == publishAttempts {
			return res, perr
		}
	}

	for _, x := range rows {
		if x.unkeyed {
			return res, invalidArg("Publish %s: queue %s has the %s policy and requires a SingletonKey; no job was created",
				event, x.name, PolicyKeyStrictFIFO)
		}
	}
	for _, x := range rows {
		if x.id == nil {
			res.Dropped = append(res.Dropped, x.name)
			continue
		}
		res.Jobs = append(res.Jobs, PublishedJob{Queue: x.name, ID: *x.id})
		// Committed on abay's own pool, so this process's workers can be woken now. Never on a
		// caller's transaction, which may not commit; NOTIFY covers those.
		if opts.DB == nil && x.dueIn != nil {
			c.workers.dueIn(x.name, time.Duration(*x.dueIn*float64(time.Second)))
		}
	}
	return res, nil
}

// publishError rewrites an error of the publish statement and says whether running it again may
// succeed. A subscribed queue deleted after the statement's snapshot fails the q_fkey foreign key
// (its row went to job_common, or to its own table before that was dropped), or meets a dropped
// table (42P01): another run reads the subscriptions again, without that queue. The error that is
// returned for it wraps ErrQueueNotFound. A dead letter queue that does not exist fails dlq_fkey
// and becomes ErrQueueNotFound too, with no retry.
func (c *Client) publishError(rt *runtime, err error) (bool, error) {
	pgErr := pgdb.PgError(err)
	if pgErr == nil {
		return false, err
	}
	switch pgErr.Code {
	case pgdb.CodeForeignKeyViolation:
		value := ""
		if m := fkValue.FindStringSubmatch(pgErr.Detail); m != nil {
			value = m[1]
		}
		if pgErr.ConstraintName == "dlq_fkey" {
			return false, deadLetterNotFound(err, value)
		}
		if value != "" {
			rt.queues.evict(value)
			return true, queueNotFoundCause(err, value)
		}
		return true, fmt.Errorf("%w: a subscribed queue was deleted during Publish: %w", ErrQueueNotFound, err)
	case pgdb.CodeUndefinedTable:
		return true, fmt.Errorf("%w: a subscribed queue was deleted during Publish: %w", ErrQueueNotFound, err)
	}
	return false, err
}
