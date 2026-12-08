package abay

import (
	"context"
	"encoding/json"
	"math"
	"regexp"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dagimg-dot/abay/internal/pgdb"
	"github.com/dagimg-dot/abay/internal/plans"
)

// Group puts a job in a concurrency group, such as a tenant or an account. A fetch or worker with
// GroupConcurrency (or a worker with LocalGroupConcurrency) limits how many jobs of one group run at
// once; without one, the group has no effect.
type Group struct {
	// ID names the group. Required.
	ID string
	// Tier names the group's tier, whose limit applies instead of the default. Optional.
	Tier string
}

// SendOptions configures one job sent with Send and its variants. The zero value sends a job with
// priority 0 that can start now and inherits every other setting from its queue.
//
// The retry, expiry, retention, deletion, heartbeat and dead letter settings fall back to the
// queue's when left unset, and to pg-boss's defaults when the queue has none; the resolved values
// are copied onto the job when it is inserted. Every duration is stored in whole seconds and must be
// a whole number of seconds, except StartAfter.
type SendOptions struct {
	// DB runs the send instead of abay's pool, for example a caller's pgx.Tx: the job then exists
	// only if that transaction commits. abay issues no BEGIN or COMMIT on it.
	DB DB

	// ID is the job's id, a uuid. Default a new random one. A job whose id already exists in the
	// queue is not inserted, and Send returns "".
	ID string

	// Priority orders fetching: higher first. Default 0.
	Priority int

	// StartAfter defers the job: it cannot be fetched until this long after now. Zero or negative
	// means now. Cannot be combined with StartAt.
	StartAfter time.Duration

	// StartAt defers the job until this instant. The zero time means now. Cannot be combined with
	// StartAfter.
	StartAt time.Time

	// SingletonKey is the key queue policies and throttling apply to. Required on a
	// key_strict_fifo queue. Default none.
	SingletonKey string

	// Throttle allows one job per singleton key in each time slot of this width, slots being aligned
	// to the Unix epoch (pg-boss's singletonSeconds). A job sent into a slot that already holds a
	// job of its key, in any state but cancelled, is not inserted. Default no throttling; at least
	// 1s.
	Throttle time.Duration

	// Debounce, with Throttle, sends a job refused by its slot once more into the next slot,
	// deferred to that slot's start (pg-boss's singletonNextSlot). If the next slot is taken too,
	// the job is dropped.
	Debounce bool

	// Group puts the job in a concurrency group. Default none.
	Group *Group

	// DeadLetter names the queue that receives a copy of the job if it fails for the last time.
	// Default the queue's.
	DeadLetter string

	// RetryLimit is how many times the job is retried after failing. At least 0.
	RetryLimit *int
	// RetryDelay is the delay before a retry, or the base of the backoff with RetryBackoff.
	RetryDelay *time.Duration
	// RetryBackoff makes retry delays grow exponentially with jitter.
	RetryBackoff *bool
	// RetryDelayMax caps the backoff delay. Only valid with RetryBackoff set to true.
	RetryDelayMax *time.Duration

	// ExpireIn is how long the job may stay active. 0 inherits; otherwise 1s to 14 days.
	ExpireIn time.Duration
	// Retention is how long the job may wait to start, counted from its start time, before it is
	// deleted. 0 inherits; otherwise at least 1s.
	Retention time.Duration
	// DeleteAfter is how long the job is kept once finished. 0, set with Ptr(time.Duration(0)),
	// keeps it forever.
	DeleteAfter *time.Duration
	// Heartbeat is how often the job must be touched while active. 0 inherits; otherwise at least
	// 10s.
	Heartbeat time.Duration
}

// JobInsert is one job of a bulk Insert. Its fields mean what SendOptions' fields of the same name
// mean. Insert has no debounce.
type JobInsert struct {
	// Data is the payload, any value encoding/json can marshal. nil stores no payload.
	Data any

	ID            string
	Priority      int
	StartAfter    time.Duration
	StartAt       time.Time
	SingletonKey  string
	Throttle      time.Duration
	Group         *Group
	DeadLetter    string
	RetryLimit    *int
	RetryDelay    *time.Duration
	RetryBackoff  *bool
	RetryDelayMax *time.Duration
	ExpireIn      time.Duration
	Retention     time.Duration
	DeleteAfter   *time.Duration
	Heartbeat     time.Duration
}

// InsertOptions configures Insert.
type InsertOptions struct {
	// DB runs the insert instead of abay's pool, for example a caller's pgx.Tx.
	DB DB
}

// jobFields are the per-job settings SendOptions and JobInsert share.
type jobFields struct {
	ID            string
	Priority      int
	StartAfter    time.Duration
	StartAt       time.Time
	SingletonKey  string
	Throttle      time.Duration
	Group         *Group
	DeadLetter    string
	RetryLimit    *int
	RetryDelay    *time.Duration
	RetryBackoff  *bool
	RetryDelayMax *time.Duration
	ExpireIn      time.Duration
	Retention     time.Duration
	DeleteAfter   *time.Duration
	Heartbeat     time.Duration
}

func (o SendOptions) fields() jobFields {
	return jobFields{
		ID: o.ID, Priority: o.Priority, StartAfter: o.StartAfter, StartAt: o.StartAt,
		SingletonKey: o.SingletonKey, Throttle: o.Throttle, Group: o.Group, DeadLetter: o.DeadLetter,
		RetryLimit: o.RetryLimit, RetryDelay: o.RetryDelay, RetryBackoff: o.RetryBackoff,
		RetryDelayMax: o.RetryDelayMax, ExpireIn: o.ExpireIn, Retention: o.Retention,
		DeleteAfter: o.DeleteAfter, Heartbeat: o.Heartbeat,
	}
}

func (o JobInsert) fields() jobFields {
	return jobFields{
		ID: o.ID, Priority: o.Priority, StartAfter: o.StartAfter, StartAt: o.StartAt,
		SingletonKey: o.SingletonKey, Throttle: o.Throttle, Group: o.Group, DeadLetter: o.DeadLetter,
		RetryLimit: o.RetryLimit, RetryDelay: o.RetryDelay, RetryBackoff: o.RetryBackoff,
		RetryDelayMax: o.RetryDelayMax, ExpireIn: o.ExpireIn, Retention: o.Retention,
		DeleteAfter: o.DeleteAfter, Heartbeat: o.Heartbeat,
	}
}

// jobRecord is one row of the recordset plans.InsertJobs reads. The JSON keys are pg-boss's.
type jobRecord struct {
	ID                 *string         `json:"id,omitempty"`
	Priority           int             `json:"priority"`
	Data               json.RawMessage `json:"data"`
	StartAfter         *string         `json:"startAfter,omitempty"`
	RetryLimit         *int            `json:"retryLimit,omitempty"`
	RetryDelay         *int            `json:"retryDelay,omitempty"`
	RetryDelayMax      *int            `json:"retryDelayMax,omitempty"`
	RetryBackoff       *bool           `json:"retryBackoff,omitempty"`
	SingletonKey       *string         `json:"singletonKey,omitempty"`
	SingletonSeconds   *int            `json:"singletonSeconds,omitempty"`
	SingletonOffset    *int            `json:"singletonOffset,omitempty"`
	GroupID            *string         `json:"groupId,omitempty"`
	GroupTier          *string         `json:"groupTier,omitempty"`
	ExpireInSeconds    *int            `json:"expireInSeconds,omitempty"`
	DeleteAfterSeconds *int            `json:"deleteAfterSeconds,omitempty"`
	RetentionSeconds   *int            `json:"retentionSeconds,omitempty"`
	DeadLetter         *string         `json:"deadLetter,omitempty"`
	HeartbeatSeconds   *int            `json:"heartbeatSeconds,omitempty"`
	// Blocked, Blocking and PendingDependencies are set by Flow only.
	Blocked             bool `json:"blocked,omitempty"`
	Blocking            bool `json:"blocking,omitempty"`
	PendingDependencies int  `json:"pendingDependencies,omitempty"`
}

// payload marshals a job's data. nil is no payload.
func payload(data any) (json.RawMessage, error) {
	if data == nil {
		return nil, nil
	}
	b, err := json.Marshal(data)
	if err != nil {
		return nil, invalidArg("data does not marshal to JSON: %v", err)
	}
	return b, nil
}

// startAfterText renders a start time as the recordset's startAfter: a number of seconds, which the
// statement adds to job_now(), or an RFC 3339 instant in UTC.
func startAfterText(after time.Duration, at time.Time) (*string, error) {
	switch {
	case after > 0 && !at.IsZero():
		return nil, invalidArg("StartAfter and StartAt cannot both be set")
	case !at.IsZero():
		s := at.UTC().Format(time.RFC3339Nano)
		return &s, nil
	case after > 0:
		s := strconv.FormatFloat(after.Seconds(), 'f', -1, 64)
		return &s, nil
	}
	return nil, nil
}

func intOpt(name string, d time.Duration, min, max time.Duration) (*int, error) {
	s, err := seconds(name, d, min, max)
	if err != nil {
		return nil, err
	}
	return &s, nil
}

// record validates a job's settings and builds its recordset row.
func (f jobFields) record(data json.RawMessage) (jobRecord, error) {
	r := jobRecord{Priority: f.Priority, Data: data}
	var err error
	if f.ID != "" {
		id, ok := plans.CanonicalUUID(f.ID)
		if !ok {
			return r, invalidArg("ID %q is not a uuid", f.ID)
		}
		r.ID = &id
	}
	if f.Priority < math.MinInt32 || f.Priority > math.MaxInt32 {
		return r, invalidArg("Priority must fit in 32 bits, got %d", f.Priority)
	}
	if r.StartAfter, err = startAfterText(f.StartAfter, f.StartAt); err != nil {
		return r, err
	}
	if f.SingletonKey != "" {
		r.SingletonKey = &f.SingletonKey
	}
	if f.Throttle != 0 {
		if r.SingletonSeconds, err = intOpt("Throttle", f.Throttle, time.Second, maxSeconds); err != nil {
			return r, err
		}
	}
	if f.Group != nil {
		if f.Group.ID == "" {
			return r, invalidArg("Group.ID must be a non-empty string")
		}
		r.GroupID = &f.Group.ID
		if f.Group.Tier != "" {
			r.GroupTier = &f.Group.Tier
		}
	}
	if f.DeadLetter != "" {
		if err := validQueueName(f.DeadLetter); err != nil {
			return r, err
		}
		r.DeadLetter = &f.DeadLetter
	}
	if f.RetryLimit != nil {
		if *f.RetryLimit < 0 || *f.RetryLimit > math.MaxInt32 {
			return r, invalidArg("RetryLimit must be an integer >= 0")
		}
		r.RetryLimit = f.RetryLimit
	}
	if f.RetryDelay != nil {
		if r.RetryDelay, err = intOpt("RetryDelay", *f.RetryDelay, 0, maxSeconds); err != nil {
			return r, err
		}
	}
	r.RetryBackoff = f.RetryBackoff
	if f.RetryDelayMax != nil {
		if f.RetryBackoff == nil || !*f.RetryBackoff {
			return r, invalidArg("RetryDelayMax can only be set if RetryBackoff is true")
		}
		if r.RetryDelayMax, err = intOpt("RetryDelayMax", *f.RetryDelayMax, 0, maxSeconds); err != nil {
			return r, err
		}
	}
	if f.ExpireIn != 0 {
		if r.ExpireInSeconds, err = intOpt("ExpireIn", f.ExpireIn, time.Second, MaxExpireIn); err != nil {
			return r, err
		}
	}
	if f.Retention != 0 {
		if r.RetentionSeconds, err = intOpt("Retention", f.Retention, time.Second, maxSeconds); err != nil {
			return r, err
		}
	}
	if f.DeleteAfter != nil {
		if r.DeleteAfterSeconds, err = intOpt("DeleteAfter", *f.DeleteAfter, 0, maxSeconds); err != nil {
			return r, err
		}
	}
	if f.Heartbeat != 0 {
		if r.HeartbeatSeconds, err = intOpt("Heartbeat", f.Heartbeat, MinHeartbeat, maxSeconds); err != nil {
			return r, err
		}
	}
	return r, nil
}

// Send sends a job to a queue and returns its id. data is the payload, any value encoding/json can
// marshal; nil stores none.
//
// An empty id with a nil error means the job was not inserted: the queue's policy, a throttle slot
// or an existing job with the same ID refused it. A queue that does not exist is ErrQueueNotFound.
// With opts.DB set, the job commits or rolls back with the caller's transaction; a queue deleted
// elsewhere meanwhile can then surface only at COMMIT, as a foreign key violation.
func (c *Client) Send(ctx context.Context, name string, data any, opts SendOptions) (string, error) {
	return c.send(ctx, name, data, opts)
}

// SendAfter sends a job that cannot be fetched until delay has passed. It overrides
// opts.StartAfter and opts.StartAt.
func (c *Client) SendAfter(ctx context.Context, name string, data any, delay time.Duration, opts SendOptions) (string, error) {
	opts.StartAfter, opts.StartAt = delay, time.Time{}
	return c.send(ctx, name, data, opts)
}

// SendAt sends a job that cannot be fetched before at. It overrides opts.StartAfter and
// opts.StartAt.
func (c *Client) SendAt(ctx context.Context, name string, data any, at time.Time, opts SendOptions) (string, error) {
	opts.StartAfter, opts.StartAt = 0, at
	return c.send(ctx, name, data, opts)
}

// SendThrottled sends a job unless the time slot of width period that holds now already has a job
// with this key, in which case it returns "". key may be "". It overrides opts.Throttle,
// opts.Debounce and opts.SingletonKey.
func (c *Client) SendThrottled(ctx context.Context, name string, data any, period time.Duration, key string, opts SendOptions) (string, error) {
	opts.Throttle, opts.Debounce, opts.SingletonKey = period, false, key
	return c.send(ctx, name, data, opts)
}

// SendDebounced is SendThrottled that, when the current slot is taken, sends the job into the next
// slot instead, deferred to that slot's start. It returns "" only when both slots are taken.
func (c *Client) SendDebounced(ctx context.Context, name string, data any, period time.Duration, key string, opts SendOptions) (string, error) {
	opts.Throttle, opts.Debounce, opts.SingletonKey = period, true, key
	return c.send(ctx, name, data, opts)
}

func (c *Client) send(ctx context.Context, name string, data any, opts SendOptions) (string, error) {
	if err := validQueueName(name); err != nil {
		return "", err
	}
	if opts.Debounce && opts.Throttle == 0 {
		return "", invalidArg("Debounce requires Throttle")
	}
	body, err := payload(data)
	if err != nil {
		return "", err
	}
	rec, err := opts.fields().record(body)
	if err != nil {
		return "", err
	}
	rt, err := c.runtime()
	if err != nil {
		return "", err
	}
	q, err := c.resolveQueue(ctx, rt, name)
	if err != nil {
		return "", err
	}
	if q.Policy == PolicyKeyStrictFIFO && rec.SingletonKey == nil {
		return "", invalidArg("%s queues require a singletonKey", PolicyKeyStrictFIFO)
	}
	db := rt.db(opts.DB)

	ids, err := c.insertJobs(ctx, rt, db, q, []jobRecord{rec})
	if err != nil || len(ids) == 1 {
		return first(ids), err
	}
	if !opts.Debounce {
		return "", nil
	}

	// Debounce: try the next slot, deferred to its start. The slot is computed from the database's
	// job_now(), the clock the insert itself files the job by.
	period := *rec.SingletonSeconds
	var nowMs float64
	if err := db.QueryRow(ctx, plans.GetTime(c.cfg.schema)).Scan(&nowMs); err != nil {
		return "", err
	}
	after := strconv.Itoa(debounceStartAfter(period, int64(nowMs)))
	rec.StartAfter = &after
	rec.SingletonOffset = &period
	ids, err = c.insertJobs(ctx, rt, db, q, []jobRecord{rec})
	return first(ids), err
}

func first(ids []string) string {
	if len(ids) == 0 {
		return ""
	}
	return ids[0]
}

// debounceStartAfter is pg-boss's getDebounceStartAfter: the whole seconds from nowMs to the start
// of the next slot of width period seconds, never 0, plus one when the period is longer than a
// second.
func debounceStartAfter(period int, nowMs int64) int {
	interval := int64(period) * 1000
	slot := (nowMs / interval) * interval
	startAfter := period - int((nowMs-slot)/1000)
	if startAfter == 0 {
		startAfter = 1
	}
	if period > 1 {
		startAfter++
	}
	return startAfter
}

// Insert sends many jobs to a queue in one statement and returns the ids of those inserted. Jobs
// refused by the queue's policy, a throttle slot or an existing id are skipped, so the ids can be
// fewer than the jobs and are not aligned with them. An id given twice in one call is
// ErrInvalidArgument. A queue that does not exist is ErrQueueNotFound.
func (c *Client) Insert(ctx context.Context, name string, jobs []JobInsert, opts InsertOptions) ([]string, error) {
	if err := validQueueName(name); err != nil {
		return nil, err
	}
	recs := make([]jobRecord, len(jobs))
	seen := map[string]bool{}
	for i, j := range jobs {
		body, err := payload(j.Data)
		if err != nil {
			return nil, err
		}
		if recs[i], err = j.fields().record(body); err != nil {
			return nil, err
		}
		if id := recs[i].ID; id != nil {
			if seen[*id] {
				return nil, invalidArg("duplicate job id in insert batch: %s", *id)
			}
			seen[*id] = true
		}
	}
	rt, err := c.runtime()
	if err != nil {
		return nil, err
	}
	q, err := c.resolveQueue(ctx, rt, name)
	if err != nil {
		return nil, err
	}
	if q.Policy == PolicyKeyStrictFIFO {
		for _, r := range recs {
			if r.SingletonKey == nil {
				return nil, invalidArg("%s queues require a singletonKey", PolicyKeyStrictFIFO)
			}
		}
	}
	if len(recs) == 0 {
		return nil, nil
	}
	return c.insertJobs(ctx, rt, rt.db(opts.DB), q, recs)
}

// insertAttempts bounds how often an insert on abay's own pool runs again after a deadlock.
const insertAttempts = 3

// insertJobs runs plans.InsertJobs for recs on db and returns the inserted ids.
func (c *Client) insertJobs(ctx context.Context, rt *runtime, db DB, q *Queue, recs []jobRecord) ([]string, error) {
	body, err := json.Marshal(recs)
	if err != nil {
		return nil, err
	}
	sql := plans.InsertJobs(c.cfg.schema, plans.InsertJobsOptions{Table: q.Table, Notify: q.Notify})
	var ids []string
	for attempt := 1; ; attempt++ {
		var rows pgx.Rows
		rows, err = db.Query(ctx, sql, string(body), q.Name)
		if err == nil {
			ids, err = pgx.CollectRows(rows, pgx.RowTo[string])
		}
		// Jobs of several keys wait on the uncommitted entries other writers made in a policy's
		// unique index, so two writers taking the same keys in opposite orders deadlock. On abay's
		// own pool the aborted statement inserted nothing and runs again, as Flow does.
		if err == nil || db != DB(rt.pool) || pgdb.SQLState(err) != pgdb.CodeDeadlockDetected || attempt == insertAttempts {
			break
		}
	}
	if err != nil {
		return nil, c.insertError(ctx, rt, q.Name, err)
	}
	// Committed on abay's own pool, so this process's workers can be woken now. Never on a
	// caller's transaction, which may not commit; NOTIFY covers those.
	if len(ids) > 0 && db == DB(rt.pool) {
		c.workers.inserted(q.Name, recs)
	}
	return ids, nil
}

var fkValue = regexp.MustCompile(`\)=\('?(.*?)'?\) is not present`)

// insertError rewrites the errors by which a job insert notices that its queue is gone. The q_fkey
// foreign key fails for a queue in the shared table, a dropped table (42P01) for a queue that had
// its own, and a partition constraint (23514) for a queue created again elsewhere with another
// table. A missing queue becomes ErrQueueNotFound and leaves the cache; a queue that still exists
// takes its current row, so the next call writes to the right table. A dead letter queue that does
// not exist fails dlq_fkey and becomes ErrQueueNotFound too. Anything else is returned unchanged.
func (c *Client) insertError(ctx context.Context, rt *runtime, name string, err error) error {
	pgErr := pgdb.PgError(err)
	if pgErr == nil {
		return err
	}
	switch pgErr.Code {
	case pgdb.CodeForeignKeyViolation:
		if pgErr.ConstraintName == "dlq_fkey" {
			value := ""
			if m := fkValue.FindStringSubmatch(pgErr.Detail); m != nil {
				value = m[1]
			}
			return deadLetterNotFound(err, value)
		}
		rt.queues.evict(name)
		return queueNotFoundCause(err, name)
	case pgdb.CodeUndefinedTable, pgdb.CodeCheckViolation:
		q, rerr := c.readQueue(ctx, rt.pool, name)
		if rerr != nil {
			return err
		}
		if q == nil {
			rt.queues.evict(name)
			return queueNotFoundCause(err, name)
		}
		rt.queues.set(q)
	}
	return err
}
