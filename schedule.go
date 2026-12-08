package abay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/dagimg-dot/abay/internal/timekeeper"
)

// MissedPolicy is what a cron schedule sends for occurrences that came due while no scheduler pass
// ran, for example while every instance was down.
type MissedPolicy string

// Missed policies.
const (
	// MissedSkip sends nothing for missed occurrences; the schedule carries on from the next one.
	// The default.
	MissedSkip MissedPolicy = "skip"
	// MissedOnce sends one job for all the missed occurrences together.
	MissedOnce MissedPolicy = "once"
)

// Precision is the resolution a cron schedule is evaluated at.
type Precision string

// Precisions.
const (
	// PrecisionMinute evaluates the schedule at each scheduler pass (every
	// Config.CronMonitorInterval) and sends at most one job per minute. The default.
	PrecisionMinute Precision = "minute"
	// PrecisionSecond has the instance holding the scheduler's claim evaluate the schedule every
	// second and send a job for every occurrence, so a 6-field expression can fire several times a
	// minute. An RRULE schedule accepts it and is still sent by the minute, as pg-boss sends one.
	PrecisionSecond Precision = "second"
)

// ScheduleKind is the kind of recurrence a schedule holds.
type ScheduleKind string

// Schedule kinds.
const (
	// ScheduleKindCron is a cron expression, stored by Schedule.
	ScheduleKindCron ScheduleKind = "cron"
	// ScheduleKindEvery is an interval, stored by ScheduleEvery.
	ScheduleKindEvery ScheduleKind = "every"
	// ScheduleKindRRule is an RFC 5545 recurrence rule, stored by Schedule when its expression is
	// one (pg-boss isRrule).
	ScheduleKindRRule ScheduleKind = "rrule"
)

// MinScheduleEvery is the shortest interval ScheduleEvery accepts. Below it, use Leader.
const MinScheduleEvery = timekeeper.MinEvery

// ScheduleOptions configures Schedule and ScheduleEvery. The zero value stores the queue's default
// schedule (key "") in UTC, skipping missed occurrences, at minute precision, with jobs that
// inherit every setting from their queue.
type ScheduleOptions struct {
	// DB stores the schedule through this DB instead of abay's pool, for example a caller's pgx.Tx:
	// the schedule then exists only if that transaction commits.
	DB DB

	// Key tells several schedules of one queue apart; storing a schedule replaces the queue's
	// schedule with the same key. Default "". Same characters as a queue name.
	Key string

	// TimeZone is the IANA zone (for example "Europe/Berlin") a cron expression or an RRULE is read
	// in, with daylight saving transitions handled as cron does for a cron expression and as RFC
	// 5545 says for an RRULE. Default UTC. An RRULE whose DTSTART names a TZID is read in that zone
	// instead, though TimeZone must still be valid. Not for interval schedules.
	TimeZone string

	// Missed is what a cron or RRULE schedule sends for occurrences that came due while no
	// scheduler pass ran. Default MissedSkip. An interval schedule always skips missed ticks.
	Missed MissedPolicy

	// Precision is PrecisionMinute (the default) or PrecisionSecond. Not for interval schedules.
	// An RRULE schedule is always sent by the minute.
	Precision Precision

	// AllowBacklog lets an interval schedule target a queue with the standard policy, where jobs
	// pile up when handling a tick takes longer than the interval. Interval schedules only.
	AllowBacklog bool

	// Job are the send options of every job the schedule creates, as Send takes them. The jobs
	// inherit what is left unset from their queue, as sent jobs do. ID, StartAt and DB are refused,
	// because each occurrence is a new job sent by the scheduler, and StartAfter must be a whole
	// number of seconds. Debounce is refused with PrecisionSecond and on interval schedules.
	Job SendOptions
}

// UnscheduleOptions selects what Unschedule removes.
type UnscheduleOptions struct {
	// DB runs the delete instead of abay's pool, for example a caller's pgx.Tx.
	DB DB
	// Key is the schedule to remove. Default "", the queue's default schedule.
	Key string
	// All removes every schedule of the queue, whatever its key. Key must then be "".
	All bool
}

// ScheduleRef names a schedule, for paging GetSchedules.
type ScheduleRef struct {
	Queue string
	Key   string
}

// GetSchedulesOptions filters and pages GetSchedules.
type GetSchedulesOptions struct {
	// DB reads through this DB instead of abay's pool.
	DB DB
	// Queue limits the list to one queue. "" lists the schedules of every queue.
	Queue string
	// Key, with Queue, reads only the schedule with this key ("" is the default key). nil lists
	// every key.
	Key *string
	// Limit caps the schedules returned. Default 1000; 1 to 100000. Ignored with Key.
	Limit int
	// After continues past this schedule in (queue, key) order: pass the last one of the previous
	// page. Ignored with Key.
	After *ScheduleRef
}

// Schedule is a stored schedule, as GetSchedules returns it.
type Schedule struct {
	// Queue is the queue the schedule sends to.
	Queue string
	// Key tells the queue's schedules apart; "" is the default schedule.
	Key string
	// Kind is the recurrence: ScheduleKindCron, ScheduleKindRRule or ScheduleKindEvery.
	Kind ScheduleKind
	// Cron is the expression of a cron or RRULE schedule, as it was stored; "" for an interval
	// schedule.
	Cron string
	// Every is the interval of an interval schedule; 0 otherwise.
	Every time.Duration
	// TimeZone is the zone a cron or RRULE schedule is read in ("UTC" when none was given); "" for
	// an interval schedule.
	TimeZone string
	// Data is the payload of every job the schedule creates; nil when there is none.
	Data json.RawMessage
	// Options are the schedule's options as stored, decoded into the form Schedule took them in.
	// Options.DB is always nil.
	Options   ScheduleOptions
	CreatedOn time.Time
	UpdatedOn time.Time
	// LastJobID is the newest job the schedule created, "" before it first sent one.
	LastJobID string
}

// Schedule creates or replaces the cron or RRULE schedule (queue, opts.Key): a job with data is sent
// to queue at every occurrence of cron. cron is a 5-field (minute hour day-of-month month
// day-of-week) or 6-field (with seconds first) expression, read in opts.TimeZone, or an RFC 5545
// recurrence rule, as pg-boss's schedule() takes one.
//
// An RRULE is told apart as pg-boss's isRrule does: an iCalendar property at the head of a line, or
// a FREQ= part. It is either the rule value on its own ("FREQ=WEEKLY;BYDAY=MO;BYHOUR=9") or the
// DTSTART, RRULE, RDATE and EXDATE lines of a calendar entry. A rule without DTSTART recurs from
// midnight on 1970-01-01 in opts.TimeZone, so an INTERVAL has the same phase on every instance. A
// rule with no occurrence left after the database's clock is refused, because it would never send
// a job. A rule is sent by the minute: one job per UTC minute that holds an occurrence. GetSchedules
// reports it with ScheduleKindRRule.
//
// Every started client with Config.Schedule (the default) takes part in scheduling: one instance at
// a time wins a claim in the database and sends what is due for the whole deployment, and each
// occurrence is sent at most once, even when the claim changes hands. Storing a schedule works on
// any started client, including one with Config.Schedule off. Storing, changing or removing a
// schedule sends a NOTIFY in the same statement, so the instance holding the scheduler's lease
// reads its schedules again at once (or when the caller's transaction commits); a write on this
// client's own pool also tells this client's scheduler directly. Without LISTEN on the holder, or
// if the notification is lost, the change takes effect at its next claim, up to
// Config.CronMonitorInterval later. This holds for ScheduleEvery and Unschedule too. A
// minute-precision cron schedule is evaluated at each claim, so it fires up to
// Config.CronMonitorInterval after its minute begins.
//
// Storing the same definition again keeps the schedule's place; a changed expression, zone or
// precision starts it afresh from now, so nothing before now is owed.
//
// An invalid expression, zone or option, or a spent RRULE, returns an error wrapping
// ErrInvalidArgument, and a queue or dead letter queue that does not exist one wrapping
// ErrQueueNotFound. Schedule returns ErrNotStarted before Start.
func (c *Client) Schedule(ctx context.Context, queue, cron string, data any, opts ScheduleOptions) error {
	tkOpts, body, err := opts.resolve(queue, data)
	if err != nil {
		return err
	}
	rt, err := c.runtime()
	if err != nil {
		return err
	}
	db := rt.db(opts.DB)
	if err := c.checkDeadLetter(ctx, db, opts.Job.DeadLetter); err != nil {
		return err
	}
	return c.scheduleWritten(opts.DB, scheduleError("schedule", queue, timekeeper.Store(ctx, db, c.cfg.schema, queue, cron, body, tkOpts)))
}

// ScheduleEvery creates or replaces the interval schedule (queue, opts.Key): a job with data at
// every multiple of every since the Unix epoch, so every instance computes the same instants. It is
// for work that needs a durable job per tick below a minute. every is at least MinScheduleEvery
// (100ms) and a whole number of milliseconds.
//
// The instance holding the scheduler's claim runs one timer per distinct interval and files each
// occurrence at most once. Missed ticks are always skipped: after a pause or a handoff of the claim
// (up to Config.CronMonitorInterval) the schedule resumes from the current occurrence and never
// sends the backlog.
//
// The queue must have Notify set, because pickup below a second relies on NOTIFY waking workers,
// and must not have the standard policy unless opts.AllowBacklog is set: with PolicyShort a slow
// tick makes the scheduler drop the next job instead of queueing it. opts.TimeZone and
// opts.Precision do not apply, opts.Missed may only be MissedSkip, and opts.Job.Debounce is
// refused.
//
// For work that needs no job row per tick, or an interval below 100ms, use Leader. Errors are as
// for Schedule.
func (c *Client) ScheduleEvery(ctx context.Context, queue string, every time.Duration, data any, opts ScheduleOptions) error {
	tkOpts, body, err := opts.resolve(queue, data)
	if err != nil {
		return err
	}
	rt, err := c.runtime()
	if err != nil {
		return err
	}
	db := rt.db(opts.DB)
	if err := c.checkDeadLetter(ctx, db, opts.Job.DeadLetter); err != nil {
		return err
	}
	return c.scheduleWritten(opts.DB, scheduleError("schedule", queue, timekeeper.StoreEvery(ctx, db, c.cfg.schema, queue, every, body, tkOpts)))
}

// Unschedule removes the schedule (queue, opts.Key), or with opts.All every schedule of the queue.
// Removing a schedule that does not exist is not an error. DeleteQueue removes a queue's schedules
// with it. The removal reaches the scheduler as a stored schedule does (see Schedule). Unschedule
// returns ErrNotStarted before Start.
func (c *Client) Unschedule(ctx context.Context, queue string, opts UnscheduleOptions) error {
	if err := validQueueName(queue); err != nil {
		return err
	}
	if opts.All && opts.Key != "" {
		return invalidArg("Unschedule: set Key or All, not both")
	}
	rt, err := c.runtime()
	if err != nil {
		return err
	}
	db := rt.db(opts.DB)
	if opts.All {
		err = timekeeper.RemoveAll(ctx, db, c.cfg.schema, queue)
	} else {
		err = timekeeper.Remove(ctx, db, c.cfg.schema, queue, opts.Key)
	}
	return c.scheduleWritten(opts.DB, scheduleError("unschedule", queue, err))
}

// PreviewScheduleMaxCount is the most occurrences one PreviewSchedule or PreviewScheduleEvery call
// lists, pg-boss PREVIEW_MAX_COUNT (exported there as previewScheduleMaxCount). Page past it by
// passing the last occurrence back as PreviewScheduleOptions.From.
const PreviewScheduleMaxCount = timekeeper.PreviewMaxCount

// PreviewScheduleOptions configures PreviewSchedule and PreviewScheduleEvery (pg-boss
// PreviewScheduleOptions). The zero value lists five occurrences after the scheduler's reading of
// the database clock, in UTC.
type PreviewScheduleOptions struct {
	// TimeZone is the zone a cron expression or an RRULE is read in, as ScheduleOptions.TimeZone
	// has it. Default UTC. The TimeZone GetSchedules reports can be passed straight in. An RRULE
	// whose DTSTART names a TZID is read in that zone instead. Not for PreviewScheduleEvery.
	TimeZone string
	// From is the reference point. Every occurrence listed is strictly after it, so passing the
	// last occurrence of one page back in lists the next page. The zero value is database time as
	// this client's scheduler reads it: this process's clock plus the skew the scheduler measured,
	// the reading the scheduler's pass evaluates against. The skew is measured only by a client
	// started with Config.Schedule. On any other client, and before Start or after Stop, it is zero
	// and the default is this process's clock. Set From when the reference point must be exact.
	From time.Time
	// Count is how many occurrences to list, 1 to PreviewScheduleMaxCount. The zero value lists 5.
	// A finite RRULE lists fewer once it runs out, and none once its last occurrence has passed.
	Count int
}

// resolve applies the defaults of From and Count.
func (o PreviewScheduleOptions) resolve(c *Client) (time.Time, int) {
	from, count := o.From, o.Count
	if from.IsZero() {
		from = c.scheduler.now()
	}
	if count == 0 {
		count = timekeeper.PreviewDefaultCount
	}
	return from, count
}

// PreviewSchedule lists the next occurrences of cron, oldest first, without storing anything:
// pg-boss previewSchedule. cron is a cron expression or an RRULE, told apart as Schedule tells them
// apart, so a stored schedule can be previewed from the Cron and TimeZone GetSchedules reports,
// whatever its Kind. The expression and opts.TimeZone are validated as Schedule validates them, so
// anything PreviewSchedule lists can also be stored. Like pg-boss's, it is pure computation: it
// reads no database and works before Start (see PreviewScheduleOptions.From for its default
// reference point).
//
// The list describes the expression, not the delivery. A minute-precision schedule is evaluated
// at each scheduler pass (Config.CronMonitorInterval), so a job lands at or shortly after each
// listed time, and it sends at most one job per UTC minute: a 6-field expression or an RRULE that
// names several instants in one minute lists each of them, and the schedule sends one job for
// that minute. With PrecisionSecond a 6-field cron schedule sends every listed instant.
//
// A cron expression is listed as pg-boss's cron-parser walks it, which differs from what the
// scheduler sends on the nights the clocks change. When they go back, an expression that keeps the
// repeated hour (it names every hour, or several minutes across several hours, pg-boss
// keepsRepeatedHour) sends at both copies of a repeated local time, where the list can show only
// the first: `*/30 0-3 * * *` in New York lists 05:30Z then 07:00Z on 2026-11-01, and sends at
// 06:00Z and 06:30Z as well. When they go forward, a time of day in the skipped hour can be listed
// an hour later, where nothing is sent: `30 2 * * *` lists 03:30 EDT on 2026-03-08 in New York.
// An RRULE is listed and sent as RFC 5545 reads it.
//
// An invalid expression, zone or count returns an error wrapping ErrInvalidArgument, the
// expression judged before the count. A walk still short of the count after one second returns an
// error saying how far it got (pg-boss PREVIEW_TIME_BUDGET_MS): ask for fewer and page with From.
func (c *Client) PreviewSchedule(cron string, opts PreviewScheduleOptions) ([]time.Time, error) {
	from, count := opts.resolve(c)
	out, err := timekeeper.Preview(cron, opts.TimeZone, from, count, time.Now)
	if err != nil {
		return nil, scheduleError("preview schedule", "", err)
	}
	return out, nil
}

// PreviewScheduleEvery lists the next occurrences of an interval schedule, as ScheduleEvery would
// store it: the multiples of every since the Unix epoch, strictly after opts.From and oldest
// first. every is validated as ScheduleEvery validates it, and opts.TimeZone must be "", since the
// grid is zone-free. Count and From are as for PreviewSchedule. The scheduler sends each listed
// instant while a client holds its lease, and skips the ones that pass while none does. A stored
// interval schedule is previewed from the Every GetSchedules reports. abay addition: pg-boss has no
// interval schedules.
func (c *Client) PreviewScheduleEvery(every time.Duration, opts PreviewScheduleOptions) ([]time.Time, error) {
	if opts.TimeZone != "" {
		return nil, invalidArg("an interval schedule takes no time zone: its occurrences are multiples of the interval since the Unix epoch")
	}
	from, count := opts.resolve(c)
	out, err := timekeeper.PreviewEvery(every, from, count)
	if err != nil {
		return nil, scheduleError("preview schedule", "", err)
	}
	return out, nil
}

// scheduleWritten passes err through and, after a successful write on the client's own pool, asks
// this client's scheduler to read its schedules again, as a local send wakes local workers. A write
// in a caller's transaction relies on the NOTIFY the statement sends at commit.
func (c *Client) scheduleWritten(callerDB DB, err error) error {
	if err == nil && callerDB == nil {
		c.scheduler.reload()
	}
	return err
}

// GetSchedules returns stored schedules in (queue, key) order. Page through them by passing the
// last schedule of each page as the next call's After. GetSchedules returns ErrNotStarted before
// Start.
func (c *Client) GetSchedules(ctx context.Context, opts GetSchedulesOptions) ([]*Schedule, error) {
	if opts.Queue != "" {
		if err := validQueueName(opts.Queue); err != nil {
			return nil, err
		}
	}
	lo := timekeeper.ListOptions{Queue: opts.Queue, Key: opts.Key, Limit: opts.Limit}
	if opts.After != nil {
		lo.After = &timekeeper.Ref{Queue: opts.After.Queue, Key: opts.After.Key}
	}
	rt, err := c.runtime()
	if err != nil {
		return nil, err
	}
	rows, err := timekeeper.List(ctx, rt.db(opts.DB), c.cfg.schema, lo)
	if err != nil {
		return nil, scheduleError("get schedules", opts.Queue, err)
	}
	out := make([]*Schedule, 0, len(rows))
	for _, r := range rows {
		s, err := scheduleOf(r)
		if err != nil {
			return nil, fmt.Errorf("abay: get schedules: %w", err)
		}
		out = append(out, s)
	}
	return out, nil
}

// scheduleOf converts a stored row.
func scheduleOf(r timekeeper.Schedule) (*Schedule, error) {
	s := &Schedule{
		Queue: r.Name, Key: r.Key, Kind: ScheduleKind(r.Kind), TimeZone: r.TimeZone, Data: r.Data,
		CreatedOn: r.CreatedOn, UpdatedOn: r.UpdatedOn, LastJobID: r.LastJobID,
	}
	if r.Kind == string(ScheduleKindEvery) {
		every, err := r.Every()
		if err != nil {
			return nil, err
		}
		s.Every, s.TimeZone = every, ""
	} else {
		s.Cron = r.Expression
	}
	o, err := r.DecodeOptions()
	if err != nil {
		return nil, err
	}
	s.Options = ScheduleOptions{
		Key:          o.Key,
		TimeZone:     o.TimeZone,
		Missed:       MissedPolicy(o.Missed),
		Precision:    Precision(o.Precision),
		AllowBacklog: o.AllowBacklog,
		Job:          scheduleSendOptions(o.Job),
	}
	return s, nil
}

// resolve validates what Schedule and ScheduleEvery check before they need the database, and
// converts the options and payload to the timekeeper's.
func (o ScheduleOptions) resolve(queue string, data any) (timekeeper.Options, json.RawMessage, error) {
	if err := validQueueName(queue); err != nil {
		return timekeeper.Options{}, nil, err
	}
	body, err := payload(data)
	if err != nil {
		return timekeeper.Options{}, nil, err
	}
	job, err := scheduleJobOptions(o.Job)
	if err != nil {
		return timekeeper.Options{}, nil, err
	}
	return timekeeper.Options{
		Key:          o.Key,
		TimeZone:     o.TimeZone,
		Missed:       string(o.Missed),
		Precision:    string(o.Precision),
		AllowBacklog: o.AllowBacklog,
		Job:          job,
	}, body, nil
}

// scheduleJobOptions converts the SendOptions of a schedule's jobs into the options the schedule
// stores. It is the one place this happens: the settings go through Send's own validation and
// conversion (jobFields.record), so a scheduled job resolves them exactly as a sent one would, and
// the fields a schedule cannot honour are refused rather than dropped.
func scheduleJobOptions(o SendOptions) (timekeeper.JobOptions, error) {
	var jo timekeeper.JobOptions
	switch {
	case o.DB != nil:
		return jo, invalidArg("ScheduleOptions.Job.DB cannot be set: the scheduler sends the jobs; set ScheduleOptions.DB to store the schedule in a transaction")
	case o.ID != "":
		return jo, invalidArg("ScheduleOptions.Job.ID cannot be set: every occurrence creates a new job")
	case !o.StartAt.IsZero():
		return jo, invalidArg("ScheduleOptions.Job.StartAt cannot be set: it is a single instant; use StartAfter, which defers each job from its occurrence")
	case o.StartAfter > 0 && o.StartAfter%time.Second != 0:
		return jo, invalidArg("ScheduleOptions.Job.StartAfter must be a whole number of seconds, got %s", o.StartAfter)
	case o.Debounce && o.Throttle == 0:
		return jo, invalidArg("Debounce requires Throttle")
	}
	rec, err := o.fields().record(nil)
	if err != nil {
		return jo, err
	}
	jo = timekeeper.JobOptions{
		Priority:           rec.Priority,
		SingletonNextSlot:  o.Debounce,
		RetryLimit:         rec.RetryLimit,
		RetryDelay:         rec.RetryDelay,
		RetryBackoff:       rec.RetryBackoff,
		RetryDelayMax:      rec.RetryDelayMax,
		ExpireInSeconds:    rec.ExpireInSeconds,
		RetentionSeconds:   rec.RetentionSeconds,
		DeleteAfterSeconds: rec.DeleteAfterSeconds,
		HeartbeatSeconds:   rec.HeartbeatSeconds,
	}
	if o.StartAfter > 0 {
		if jo.StartAfterSeconds, err = seconds("StartAfter", o.StartAfter, time.Second, maxSeconds); err != nil {
			return jo, err
		}
	}
	if rec.SingletonKey != nil {
		jo.SingletonKey = *rec.SingletonKey
	}
	if rec.SingletonSeconds != nil {
		jo.SingletonSeconds = *rec.SingletonSeconds
	}
	if rec.GroupID != nil {
		jo.Group = &timekeeper.Group{ID: *rec.GroupID}
		if rec.GroupTier != nil {
			jo.Group.Tier = *rec.GroupTier
		}
	}
	if rec.DeadLetter != nil {
		jo.DeadLetter = *rec.DeadLetter
	}
	return jo, nil
}

// scheduleSendOptions is the inverse of scheduleJobOptions, for GetSchedules.
func scheduleSendOptions(jo timekeeper.JobOptions) SendOptions {
	secs := func(n int) time.Duration { return time.Duration(n) * time.Second }
	secsPtr := func(p *int) *time.Duration {
		if p == nil {
			return nil
		}
		d := secs(*p)
		return &d
	}
	val := func(p *int) time.Duration {
		if p == nil {
			return 0
		}
		return secs(*p)
	}
	o := SendOptions{
		Priority:      jo.Priority,
		StartAfter:    secs(jo.StartAfterSeconds),
		SingletonKey:  jo.SingletonKey,
		Throttle:      secs(jo.SingletonSeconds),
		Debounce:      jo.SingletonNextSlot,
		DeadLetter:    jo.DeadLetter,
		RetryLimit:    jo.RetryLimit,
		RetryDelay:    secsPtr(jo.RetryDelay),
		RetryBackoff:  jo.RetryBackoff,
		RetryDelayMax: secsPtr(jo.RetryDelayMax),
		ExpireIn:      val(jo.ExpireInSeconds),
		Retention:     val(jo.RetentionSeconds),
		DeleteAfter:   secsPtr(jo.DeleteAfterSeconds),
		Heartbeat:     val(jo.HeartbeatSeconds),
	}
	if jo.Group != nil {
		o.Group = &Group{ID: jo.Group.ID, Tier: jo.Group.Tier}
	}
	return o
}

// checkDeadLetter makes sure a schedule's dead letter queue exists, as a send would find out.
func (c *Client) checkDeadLetter(ctx context.Context, db DB, name string) error {
	if name == "" {
		return nil
	}
	q, err := c.readQueue(ctx, db, name)
	if err != nil {
		return fmt.Errorf("abay: schedule: read dead letter queue: %w", err)
	}
	if q == nil {
		return deadLetterNotFound(nil, name)
	}
	return nil
}

// scheduleError maps the timekeeper's errors onto abay's sentinels.
func scheduleError(op, queue string, err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, timekeeper.ErrInvalidSchedule):
		return fmt.Errorf("%w: %s", ErrInvalidArgument, trimCause(err, timekeeper.ErrInvalidSchedule))
	case errors.Is(err, timekeeper.ErrQueueNotFound):
		return queueNotFound(queue)
	}
	return fmt.Errorf("abay: %s: %w", op, err)
}

// trimCause drops the internal sentinel's text from the front of err's message.
func trimCause(err, sentinel error) string {
	return strings.TrimPrefix(err.Error(), sentinel.Error()+": ")
}

// scheduleComponent is the component that owns the scheduler of a started client. Each Start
// builds a new one on that runtime's pool and starts it only with Config.Schedule; storing
// schedules does not need it.
type scheduleComponent struct {
	mu sync.Mutex
	tk *timekeeper.Timekeeper
}

func (s *scheduleComponent) start(c *Client, rt *runtime) error {
	tk, err := timekeeper.New(timekeeper.Config{
		DB:                   rt.pool,
		Schema:               c.cfg.schema,
		CronInterval:         c.cfg.cronMonitorInterval,
		ClockMonitorInterval: c.cfg.clockMonitorInterval,
		OnError: func(err error) {
			c.reportError(opError("schedule", "", err))
		},
		OnWarning: func(kind, msg string, data map[string]any) {
			c.warn(Warning{Type: kind, Message: msg, Data: data})
		},
		Wake: c.workers.wakeQueue,
	})
	if err != nil {
		// Config.resolve checked every value, so this is a bug rather than a configuration error.
		return fmt.Errorf("abay: scheduler: %w", err)
	}
	if c.cfg.schedule {
		if err := tk.Start(rt.ctx); err != nil {
			return fmt.Errorf("abay: scheduler: %w", err)
		}
	}
	s.mu.Lock()
	s.tk = tk
	s.mu.Unlock()
	return nil
}

// reload asks the scheduler to read its schedules again (timekeeper.Reload). It does nothing while
// the scheduler is not running.
func (s *scheduleComponent) reload() {
	s.mu.Lock()
	tk := s.tk
	s.mu.Unlock()
	if tk != nil {
		tk.Reload()
	}
}

// now is database time as the scheduler reads it (timekeeper.Timekeeper.Now), and this process's
// clock while the client is not started.
func (s *scheduleComponent) now() time.Time {
	s.mu.Lock()
	tk := s.tk
	s.mu.Unlock()
	if tk == nil {
		return time.Now()
	}
	return tk.Now()
}

// stop stops the scheduler: it disarms the claim timer and the lease's ticks, cancels a pass or
// tick in flight and waits for it. Timekeeper.Stop takes no context, so it runs in its own
// goroutine and stop returns when ctx ends first; the pass, already cancelled, then finishes on its
// own.
func (s *scheduleComponent) stop(ctx context.Context) error {
	s.mu.Lock()
	tk := s.tk
	s.tk = nil
	s.mu.Unlock()
	if tk == nil {
		return nil
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		tk.Stop()
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("abay: stop scheduler: %w", ctx.Err())
	}
}
