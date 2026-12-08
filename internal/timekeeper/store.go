package timekeeper

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dagimg-dot/abay/internal/cron"
	"github.com/dagimg-dot/abay/internal/pgdb"
	"github.com/dagimg-dot/abay/internal/plans"
	"github.com/dagimg-dot/abay/internal/rrule"
)

// Errors the storage API wraps. The root package maps them onto its own sentinels.
var (
	// ErrInvalidSchedule wraps every validation failure of a schedule being stored, and of a
	// listing's arguments.
	ErrInvalidSchedule = errors.New("timekeeper: invalid schedule")
	// ErrQueueNotFound is returned when the schedule's queue does not exist.
	ErrQueueNotFound = errors.New("timekeeper: queue not found")
)

// List limits of GetSchedules, pg-boss LIST_LIMIT_DEFAULT and LIST_LIMIT_MAX (attorney.ts:725-726).
const (
	DefaultListLimit = 1000
	MaxListLimit     = 100_000
)

// Group is a job's concurrency group, stored as pg-boss stores it: {"id", "tier"}.
type Group struct {
	ID   string `json:"id"`
	Tier string `json:"tier,omitempty"`
}

// JobOptions are the send options a schedule's jobs are created with, in the units and under the
// JSON keys of the job recordset (pg-boss's send option names). They are stored in
// schedule.options and resolved into each job exactly as a send resolves them: job option, else
// queue column, else default. A nil pointer or zero value means "not set".
type JobOptions struct {
	Priority           int    `json:"priority,omitempty"`
	StartAfterSeconds  int    `json:"startAfter,omitempty"`
	SingletonKey       string `json:"singletonKey,omitempty"`
	SingletonSeconds   int    `json:"singletonSeconds,omitempty"`
	SingletonNextSlot  bool   `json:"singletonNextSlot,omitempty"`
	Group              *Group `json:"group,omitempty"`
	DeadLetter         string `json:"deadLetter,omitempty"`
	RetryLimit         *int   `json:"retryLimit,omitempty"`
	RetryDelay         *int   `json:"retryDelay,omitempty"`
	RetryBackoff       *bool  `json:"retryBackoff,omitempty"`
	RetryDelayMax      *int   `json:"retryDelayMax,omitempty"`
	ExpireInSeconds    *int   `json:"expireInSeconds,omitempty"`
	RetentionSeconds   *int   `json:"retentionSeconds,omitempty"`
	DeleteAfterSeconds *int   `json:"deleteAfterSeconds,omitempty"`
	HeartbeatSeconds   *int   `json:"heartbeatSeconds,omitempty"`
}

// Options are the settings of a schedule besides its queue, recurrence and data.
type Options struct {
	// Key tells several schedules of one queue apart. Default "". Same character rule as a queue
	// name (attorney.ts assertKey).
	Key string
	// TimeZone is the IANA zone (or fixed offset) a cron expression or an RRULE is read in. "" is
	// UTC. An RRULE whose DTSTART names a TZID is read in that zone instead, but TimeZone is still
	// judged. Not for interval schedules.
	TimeZone string
	// Missed is what a cron or RRULE schedule sends for occurrences that came due while no pass
	// ran: "skip" (the default, also "") or "once". Interval schedules always skip.
	Missed string
	// Precision is "minute" (the default, also "") or "second". Not for interval schedules. An
	// RRULE accepts "second" and is still sent by the minute, as pg-boss sends one.
	Precision string
	// AllowBacklog lets an interval schedule target a queue whose policy is standard, where jobs
	// pile up when a tick takes longer than the interval. abay addition (DESIGN D8).
	AllowBacklog bool
	// Job are the send options of the jobs the schedule creates.
	Job JobOptions
}

// storedOptions is what schedule.options holds: the job options inline, then the schedule's own.
type storedOptions struct {
	JobOptions
	Missed       string `json:"missed,omitempty"`
	Precision    string `json:"precision,omitempty"`
	AllowBacklog bool   `json:"allowBacklog,omitempty"`
}

// Schedule is a stored schedule, as GetSchedules reads it (pg-boss SCHEDULE_COLUMNS).
type Schedule struct {
	Name string
	Key  string
	// Kind is "cron", "every" or "rrule".
	Kind string
	// Expression is the schedule.cron column: the cron expression, the RRULE text for kind
	// "rrule", or for kind "every" the interval in Go duration syntax.
	Expression string
	// TimeZone is the stored zone, "UTC" when none was stored.
	TimeZone string
	// Data is the payload every job gets, nil when there is none.
	Data json.RawMessage
	// Options is the stored options object as JSON, nil when there is none. DecodeOptions reads it.
	Options   json.RawMessage
	CreatedOn time.Time
	UpdatedOn time.Time
	// LastJobID is the newest job the schedule created, "" before it first fired.
	LastJobID string
}

// DecodeOptions reads Options back into the shape Store took them in. Key and TimeZone come from
// the row.
func (s Schedule) DecodeOptions() (Options, error) {
	var so storedOptions
	if len(s.Options) > 0 {
		if err := json.Unmarshal(s.Options, &so); err != nil {
			return Options{}, fmt.Errorf("schedule %q (key %q) options: %w", s.Name, s.Key, err)
		}
	}
	tz := s.TimeZone
	if s.Kind == plans.ScheduleKindEvery {
		tz = ""
	}
	return Options{Key: s.Key, TimeZone: tz, Missed: so.Missed, Precision: so.Precision, AllowBacklog: so.AllowBacklog, Job: so.JobOptions}, nil
}

// Every returns the interval of a schedule of kind "every".
func (s Schedule) Every() (time.Duration, error) {
	if s.Kind != plans.ScheduleKindEvery {
		return 0, fmt.Errorf("%w: schedule %q (key %q) is of kind %q, not %q", ErrInvalidSchedule, s.Name, s.Key, s.Kind, plans.ScheduleKindEvery)
	}
	return ParseEvery(s.Expression)
}

// objectName is pg-boss assertObjectName (attorney.ts:105-107), for keys.
var objectName = regexp.MustCompile(`^[\w.\-/]+$`)

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrInvalidSchedule}, args...)...)
}

func validateName(name string) error {
	if name == "" {
		return invalid("queue name is required")
	}
	if !objectName.MatchString(name) {
		return invalid("queue name %q can only contain alphanumeric characters, underscores, hyphens, periods, or forward slashes", name)
	}
	return nil
}

func validateKey(key string) error {
	if key != "" && !objectName.MatchString(key) {
		return invalid("key %q can only contain alphanumeric characters, underscores, hyphens, periods, or forward slashes", key)
	}
	return nil
}

// validate is the part of pg-boss checkSendArgs (attorney.ts:144-190) that applies to options
// stored on a schedule.
func (o JobOptions) validate() error {
	switch {
	case o.Priority < math.MinInt32 || o.Priority > math.MaxInt32:
		return invalid("priority must fit in 32 bits, got %d", o.Priority)
	case o.StartAfterSeconds < 0:
		return invalid("startAfter must not be negative, got %d", o.StartAfterSeconds)
	case o.SingletonSeconds < 0:
		return invalid("singletonSeconds must not be negative, got %d", o.SingletonSeconds)
	case o.SingletonNextSlot && o.SingletonSeconds == 0:
		return invalid("singletonNextSlot requires singletonSeconds")
	case o.Group != nil && o.Group.ID == "":
		return invalid("group.id must be a non-empty string")
	case o.RetryLimit != nil && *o.RetryLimit < 0:
		return invalid("retryLimit must be an integer >= 0")
	case o.RetryDelay != nil && *o.RetryDelay < 0:
		return invalid("retryDelay must be an integer >= 0")
	case o.RetryDelayMax != nil && *o.RetryDelayMax < 0:
		return invalid("retryDelayMax must be an integer >= 0")
	case o.RetryDelayMax != nil && (o.RetryBackoff == nil || !*o.RetryBackoff):
		return invalid("retryDelayMax can only be set if retryBackoff is true")
	case o.ExpireInSeconds != nil && *o.ExpireInSeconds < 1:
		return invalid("expireInSeconds must be at least every second")
	case o.RetentionSeconds != nil && *o.RetentionSeconds < 1:
		return invalid("retentionSeconds must be at least every second")
	case o.DeleteAfterSeconds != nil && *o.DeleteAfterSeconds < 0:
		return invalid("deleteAfterSeconds must be an integer >= 0")
	case o.HeartbeatSeconds != nil && *o.HeartbeatSeconds < 1:
		return invalid("heartbeatSeconds must be at least every second")
	}
	if o.DeadLetter != "" && !objectName.MatchString(o.DeadLetter) {
		return invalid("deadLetter %q can only contain alphanumeric characters, underscores, hyphens, periods, or forward slashes", o.DeadLetter)
	}
	return nil
}

// queueInfo is what storing a schedule checks about its queue.
type queueInfo struct {
	policy string
	notify bool
}

func readQueue(ctx context.Context, db pgdb.DB, s, name string) (queueInfo, error) {
	var qi queueInfo
	err := db.QueryRow(ctx, plans.GetQueueForSchedule(s), name).Scan(&qi.policy, &qi.notify)
	if pgdb.IsNoRows(err) {
		return qi, fmt.Errorf("%w: %s", ErrQueueNotFound, name)
	}
	if err != nil {
		return qi, fmt.Errorf("timekeeper: read queue %s: %w", name, err)
	}
	return qi, nil
}

// Store creates or replaces the cron or RRULE schedule (queue, opts.Key), pg-boss schedule()
// (timekeeper.ts:1742-1794). expr is a 5- or 6-field cron expression in pg-boss's dialect, or an
// RRULE (rrule.IsRule decides which, as pg-boss isRrule does, and the row's kind records it); data
// is the JSON payload of every job, nil for none. s is the configured schema string. db may be the
// caller's transaction.
//
// Validation, in pg-boss's order: the expression is non-empty; a cron expression parses and its
// zone loads, or an RRULE passes rrule.Validate; an RRULE has an occurrence after job_now() (pg-boss
// assertRruleSends, judged on the database's clock as the pass is); the job options pass send's
// checks; the key's characters; missed in {skip, once}; precision in {minute, second};
// singletonNextSlot is refused with second precision (timekeeper.ts:1782). Then the queue must
// exist (ErrQueueNotFound), and a key_strict_fifo queue needs a singletonKey, which pg-boss only
// finds at pass time (timekeeper.ts:1061).
//
// Storing the same definition again keeps the schedule's cursor; a new or changed expression, zone
// or precision starts it at job_now(), so nothing before now is owed.
func Store(ctx context.Context, db pgdb.DB, s, queue, expr string, data json.RawMessage, opts Options) error {
	if err := validateName(queue); err != nil {
		return err
	}
	if strings.TrimSpace(expr) == "" {
		return fmt.Errorf("%w: %w", ErrInvalidSchedule, cron.ErrEmptyExpression)
	}
	tz := opts.TimeZone
	if tz == "" {
		tz = "UTC"
	}
	kind := plans.ScheduleKindCron
	if rrule.IsRule(expr) {
		kind = plans.ScheduleKindRRule
		if err := checkRule(ctx, db, s, expr, tz); err != nil {
			return err
		}
	} else if _, err := cron.New(expr, opts.TimeZone); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidSchedule, err)
	}
	if err := checkCommon(data, opts); err != nil {
		return err
	}
	if err := cron.ValidateMissedPolicy(opts.Missed); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidSchedule, err)
	}
	if err := cron.ValidatePrecision(opts.Precision); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidSchedule, err)
	}
	if opts.Precision == string(cron.PrecisionSecond) && opts.Job.SingletonNextSlot {
		return invalid("singletonNextSlot is not supported with precision: 'second'")
	}
	if opts.AllowBacklog {
		return invalid("allowBacklog applies to interval schedules only")
	}
	qi, err := readQueue(ctx, db, s, queue)
	if err != nil {
		return err
	}
	if err := checkStrictFIFO(qi, opts.Job); err != nil {
		return err
	}
	return upsert(ctx, db, s, queue, opts.Key, kind, expr, tz, data, storedOptions{
		JobOptions: opts.Job,
		Missed:     opts.Missed,
		Precision:  opts.Precision,
	})
}

// checkRule is pg-boss assertRrule then assertRruleSends (rrule.ts) for an RRULE being stored: the
// rule and the zone are valid, and the rule has an occurrence after job_now(). A spent rule would
// sit in the table and never send a job, which is the one failure the caller could not see.
func checkRule(ctx context.Context, db pgdb.DB, s, expr, tz string) error {
	if err := rrule.Validate(expr, tz); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidSchedule, err)
	}
	r, err := rrule.New(expr, tz)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidSchedule, err)
	}
	var nowMs float64
	if err := db.QueryRow(ctx, plans.GetTime(s)).Scan(&nowMs); err != nil {
		return fmt.Errorf("timekeeper: read database time: %w", err)
	}
	if err := r.CheckSends(time.UnixMilli(int64(nowMs))); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidSchedule, err)
	}
	return nil
}

// StoreEvery creates or replaces the interval schedule (queue, opts.Key): a job at every multiple
// of every since the Unix epoch (DESIGN D8, abay addition). It is stored with kind "every" and the
// interval in Go duration syntax in the cron column.
//
// Validation: every is at least MinEvery and a whole number of milliseconds; TimeZone, Precision
// and a Missed other than "skip" are refused, because the grid is zone-free and missed ticks are
// always skipped; singletonNextSlot is refused as for second precision. The queue must exist, must
// have notify set, and must not have the standard policy unless AllowBacklog is set.
func StoreEvery(ctx context.Context, db pgdb.DB, s, queue string, every time.Duration, data json.RawMessage, opts Options) error {
	if err := validateName(queue); err != nil {
		return err
	}
	if err := ValidateEvery(every); err != nil {
		return err
	}
	if err := checkCommon(data, opts); err != nil {
		return err
	}
	switch {
	case opts.TimeZone != "":
		return invalid("an interval schedule takes no time zone: its occurrences are multiples of the interval since the Unix epoch")
	case opts.Missed != "" && opts.Missed != string(cron.MissedSkip):
		return invalid("an interval schedule always skips missed ticks: after a pause or a lease handoff it starts from the current occurrence")
	case opts.Precision != "":
		return invalid("precision applies to cron and RRULE schedules only")
	case opts.Job.SingletonNextSlot:
		return invalid("singletonNextSlot is not supported on an interval schedule: each occurrence is inserted once")
	}
	qi, err := readQueue(ctx, db, s, queue)
	if err != nil {
		return err
	}
	if !qi.notify {
		return invalid("interval schedule on queue %q requires the queue to have notify set: below a second, pickup latency depends on NOTIFY waking workers rather than on polling", queue)
	}
	if qi.policy == plans.PolicyStandard && !opts.AllowBacklog {
		return invalid("interval schedule on queue %q with policy standard lets jobs pile up when a tick takes longer than %s: use policy short (a slow tick drops the next one), or set AllowBacklog", queue, every)
	}
	if err := checkStrictFIFO(qi, opts.Job); err != nil {
		return err
	}
	return upsert(ctx, db, s, queue, opts.Key, plans.ScheduleKindEvery, EveryText(every), "UTC", data, storedOptions{
		JobOptions:   opts.Job,
		AllowBacklog: opts.AllowBacklog,
	})
}

func checkCommon(data json.RawMessage, opts Options) error {
	if data != nil && !json.Valid(data) {
		return invalid("data is not valid JSON")
	}
	if err := opts.Job.validate(); err != nil {
		return err
	}
	return validateKey(opts.Key)
}

// checkStrictFIFO is the check send() makes and pg-boss's pass repeats (timekeeper.ts:1061).
func checkStrictFIFO(qi queueInfo, o JobOptions) error {
	if qi.policy == plans.PolicyKeyStrictFIFO && o.SingletonKey == "" {
		return invalid("%s queues require a singletonKey", plans.PolicyKeyStrictFIFO)
	}
	return nil
}

func upsert(ctx context.Context, db pgdb.DB, s, queue, key, kind, expr, tz string, data json.RawMessage, so storedOptions) error {
	options, err := json.Marshal(so)
	if err != nil {
		return fmt.Errorf("timekeeper: marshal schedule options: %w", err)
	}
	var dataArg any
	if data != nil {
		dataArg = string(data)
	}
	_, err = db.Exec(ctx, plans.UpsertSchedule(s), queue, key, kind, expr, tz, dataArg, string(options))
	if pgdb.IsForeignKeyViolation(err) {
		return fmt.Errorf("%w: %s: %w", ErrQueueNotFound, queue, err)
	}
	if err != nil {
		return fmt.Errorf("timekeeper: store schedule %s (key %q): %w", queue, key, err)
	}
	return nil
}

// Remove deletes the schedule (queue, key), pg-boss unschedule() (timekeeper.ts:1796-1799). It
// does nothing when there is none.
func Remove(ctx context.Context, db pgdb.DB, s, queue, key string) error {
	if _, err := db.Exec(ctx, plans.Unschedule(s), queue, key); err != nil {
		return fmt.Errorf("timekeeper: unschedule %s (key %q): %w", queue, key, err)
	}
	return nil
}

// RemoveAll deletes every schedule of a queue, whatever its key. abay addition: pg-boss documents
// this for unschedule(name) but deletes only the default key.
func RemoveAll(ctx context.Context, db pgdb.DB, s, queue string) error {
	if _, err := db.Exec(ctx, plans.UnscheduleAll(s), queue); err != nil {
		return fmt.Errorf("timekeeper: unschedule %s: %w", queue, err)
	}
	return nil
}

// Ref names a schedule, for keyset paging.
type Ref struct {
	Queue string
	Key   string
}

// ListOptions filter GetSchedules (pg-boss getSchedules(name, key, {limit, after}),
// index.ts:749-753).
type ListOptions struct {
	// Queue limits the list to one queue. "" lists every queue.
	Queue string
	// Key, with Queue, reads the one schedule with that key ("" is the default key). nil lists
	// every key.
	Key *string
	// Limit caps the rows. 0 is DefaultListLimit; otherwise 1 to MaxListLimit. Ignored with Key.
	Limit int
	// After continues past this schedule in (queue, key) order. Ignored with Key.
	After *Ref
}

// List reads schedules in (queue, key) order.
func List(ctx context.Context, db pgdb.DB, s string, o ListOptions) ([]Schedule, error) {
	if o.Key != nil && o.Queue == "" {
		return nil, invalid("a key filter needs a queue")
	}
	limit := o.Limit
	if limit == 0 {
		limit = DefaultListLimit
	}
	if limit < 1 || limit > MaxListLimit {
		return nil, invalid("getSchedules: limit must be an integer between 1 and %d", MaxListLimit)
	}
	var sql string
	var args []any
	switch {
	case o.Key != nil:
		sql, args = plans.GetScheduleByQueueAndKey(s), []any{o.Queue, *o.Key}
	case o.Queue != "":
		sql, args = plans.GetSchedulesByQueue(s, true, o.After != nil), []any{o.Queue}
		if o.After != nil {
			args = append(args, o.After.Queue, o.After.Key)
		}
		args = append(args, limit)
	default:
		sql = plans.GetSchedules(s, true, o.After != nil)
		if o.After != nil {
			args = append(args, o.After.Queue, o.After.Key)
		}
		args = append(args, limit)
	}
	rows, err := db.Query(ctx, sql, args...)
	if err != nil {
		return nil, fmt.Errorf("timekeeper: get schedules: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Schedule, error) {
		var sc Schedule
		var data, options, lastJob *string
		err := r.Scan(&sc.Name, &sc.Key, &sc.Kind, &sc.Expression, &sc.TimeZone, &data, &options, &sc.CreatedOn, &sc.UpdatedOn, &lastJob)
		if data != nil {
			sc.Data = json.RawMessage(*data)
		}
		if options != nil {
			sc.Options = json.RawMessage(*options)
		}
		if lastJob != nil {
			sc.LastJobID = *lastJob
		}
		return sc, err
	})
	if err != nil {
		return nil, fmt.Errorf("timekeeper: get schedules: %w", err)
	}
	return out, nil
}

// Get reads one schedule, or nil when there is none (pg-boss getSchedule, timekeeper.ts:1646-1659).
func Get(ctx context.Context, db pgdb.DB, s, queue, key string) (*Schedule, error) {
	if queue == "" {
		return nil, invalid("queue name is required")
	}
	list, err := List(ctx, db, s, ListOptions{Queue: queue, Key: &key})
	if err != nil || len(list) == 0 {
		return nil, err
	}
	return &list[0], nil
}
