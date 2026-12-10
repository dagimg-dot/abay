package abay

import (
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dagimg-dot/abay/internal/resolver"
	"github.com/dagimg-dot/abay/internal/schema"
	"github.com/dagimg-dot/abay/internal/supervisor"
	"github.com/dagimg-dot/abay/internal/timekeeper"
)

// Ptr returns a pointer to v, for the optional settings whose unset state differs from their zero
// value, for example QueueOptions{RetryLimit: abay.Ptr(0)}.
func Ptr[T any](v T) *T { return &v }

// Config configures a Client. Exactly one of ConnString and Pool must be set. Every other field is
// optional; its zero value selects the default documented on it, which is pg-boss's default unless
// the field says otherwise.
type Config struct {
	// ConnString is a PostgreSQL connection string in any form pgxpool.ParseConfig accepts. abay
	// creates its own pool from it at Start and closes that pool at Stop. Pool settings such as
	// pool_max_conns go in the string.
	ConnString string

	// Pool is a caller-owned pool used instead of ConnString. abay never closes it.
	Pool *pgxpool.Pool

	// Schema is the PostgreSQL schema holding abay's tables and SQL functions. Default "abay". A bare name may hold
	// only letters, digits and underscores, must not start with a digit, and is folded to lower
	// case. Write it in double quotes, for example `"My-Schema"`, to use it verbatim. At most 50
	// bytes.
	Schema string

	// Migrate lets Start install the schema when it is missing and upgrade an older abay schema to
	// SchemaVersion, step by step under the install lock. Default true. When false, Start only
	// checks that SchemaVersion is installed and fails otherwise (ErrSchemaNotInstalled,
	// ErrSchemaTooOld). A schema newer than SchemaVersion, including any schema created by pg-boss,
	// is refused with ErrSchemaTooNew either way.
	Migrate *bool

	// CreateSchema lets the install run CREATE SCHEMA IF NOT EXISTS. Default true. When false the
	// schema must already exist.
	CreateSchema *bool

	// AllowSchemaCaseVariant installs into Schema even when a schema whose name differs only by
	// case already holds an abay install. Default false, which refuses with ErrSchemaCaseVariant.
	AllowSchemaCaseVariant bool

	// Supervise runs the background supervisor (queue statistics, expiry, heartbeat failure,
	// retention of jobs and of the instance registry, index rebuilds) in this process. Default true. Instances coordinate through claims in the
	// database, so it is safe to leave on everywhere; turn it off on instances that should not do
	// this work.
	Supervise *bool

	// Schedule runs the scheduler (cron and interval schedules) in this process. Default true.
	// Instances coordinate through a claim in the database, so each occurrence is sent once.
	Schedule *bool

	// ResolveFlows runs the flow resolver in this process: the pass that releases the children of a
	// flow (see Client.Flow) once their parents have completed. Default true. Instances coordinate
	// through a claim in the database, and a pass is safe on several instances at once. When false,
	// this process runs no interval pass and does not react to completed parents; Client.ResolveFlow
	// still works. pg-boss runs its resolver when supervise is set; abay gives it its own switch.
	ResolveFlows *bool

	// SuperviseInterval is how often the supervisor runs a pass. Default 60s; 1s to 24h.
	SuperviseInterval time.Duration

	// MonitorInterval is how often each queue is monitored: its statistics are counted into its
	// row (see Client.GetQueueStats) and its expired and heartbeat-lost jobs are failed. Default
	// 60s; 1s to 24h. A queue is monitored at most once per SuperviseInterval, so the counts are as
	// old as the longer of the two at most, while a supervising instance runs.
	MonitorInterval time.Duration

	// MaintenanceInterval is how often each queue's retention is enforced. Default 24h; 1s to 24h.
	MaintenanceInterval time.Duration

	// SlowQueryWarning is how long one supervisor statement (a claim, or one batch of an expiry or
	// retention sweep) may take before the supervisor emits a WarningSlowQuery warning naming it.
	// It applies to background and manual (Client.Supervise) passes. Default 30s
	// (DefaultSlowQueryWarning); at least 1s. pg-boss calls it warningSlowQuerySeconds.
	SlowQueryWarning time.Duration

	// WarningQueueSize is the number of queued (created and retry) jobs above which a monitor pass
	// emits WarningQueueBacklog for a queue whose QueueOptions.WarningQueueSize is 0. Default 10000
	// (DefaultWarningQueueSize); at least 1. pg-boss calls it warningQueueSize.
	WarningQueueSize int

	// PersistWarnings also writes warnings to the schema's warning table, which
	// Client.GetWarnings reads. Default false (pg-boss's persistWarnings). Every Warning* type is
	// written except WarningStartRetry and WarningJobIndexes, which describe this client's start
	// and would repeat on every restart. The first WarningHandlerOverrun or WarningJobNotSettled
	// of a queue is written at once; the rest are counted into one row an hour while they continue
	// (see Client.GetWarnings). Each write gives up after 5s. A failed write goes to OnError and
	// never fails the code that warned.
	// With it set, each supervise pass also deletes the warnings older than WarningRetentionDays.
	PersistWarnings bool

	// WarningRetentionDays is how many days of warnings the supervise pass keeps when
	// PersistWarnings is set. Default 365 (DefaultWarningRetentionDays); 1 to 365. pg-boss calls it
	// warningRetentionDays.
	WarningRetentionDays int

	// MonitorVacuum checks, on each supervise pass, that vacuum keeps up with the job tables, and
	// backs off the statistics count when it pinned the transaction horizon too long. It emits
	// WarningXminHorizon, WarningAutovacuumDisabled and WarningMonitorBackoff. Default true. When
	// false, the counts run every MonitorInterval whatever they cost, and those warnings are off.
	MonitorVacuum *bool

	// PersistQueueStats records a history of each queue's statistics: every count also measures
	// the queue's throughput (the Queue fields CreatedDelta, CompletedDelta, FailedDelta,
	// DeltaSeconds, DeltaOn, WaitBins, RunBins and ReadyOldestSeconds) and stores one snapshot of
	// the row in the queue_stats table, which GetQueueStats then reads with its history options.
	// Default false (pg-boss's persistQueueStats). Set it on the instances that supervise, so the
	// snapshots are recorded, and on the ones that read the history, so GetQueueStats reads it.
	PersistQueueStats bool

	// QueueStatRetentionDays is how many days of statistics history the supervisor keeps. The
	// history is stored in one partition per UTC day, and a day's partition is dropped once it is
	// more than this many days before today, so a snapshot is kept for between this many days and
	// one day more. Default 7 (DefaultQueueStatRetentionDays); 1 to 365. pg-boss calls it
	// queueStatRetentionDays.
	QueueStatRetentionDays int

	// Reindex rebuilds bloated job indexes with REINDEX INDEX CONCURRENTLY at the end of a supervise
	// pass. Default true. A btree never shrinks on its own, so a job index keeps the size of the
	// largest backlog its queue ever held, and every vacuum walks all of it. The rebuild runs only
	// on indexes the density check in ReindexOptions finds bloated, on one instance per
	// ReindexInterval. When false, the check still runs on each instance once per ReindexInterval
	// and emits WarningIndexBloat, and GetReindexCommands lists the statements to run by hand.
	Reindex *bool

	// ReindexOptions are the thresholds of the density check and the rebuild (pg-boss's reindex
	// object). The zero value selects every default. Force cannot be set here; pass it to
	// SuperviseWith.
	ReindexOptions ReindexOptions

	// ReindexInterval is how often the index check and rebuild run. One instance per interval does
	// it for the deployment, through a claim in the database. Default 24h; 1s to 24h. pg-boss calls
	// it reindexIntervalSeconds.
	ReindexInterval time.Duration

	// QueueCacheInterval is how often the in-memory queue cache is reloaded from the database.
	// Default 60s; 1s to 24h.
	QueueCacheInterval time.Duration

	// CronMonitorInterval is how often each instance tries the scheduler's claim, and how long a
	// won claim's lease lasts: the instance holding it evaluates every schedule for the whole
	// deployment, ticks the second-precision and interval schedules while the lease lasts, and the
	// next holder takes over within this interval. Default 30s; a whole number of seconds from 1s
	// to 45s. pg-boss calls it cronMonitorIntervalSeconds.
	CronMonitorInterval time.Duration

	// ClockMonitorInterval is how often the scheduler measures clock skew against the database.
	// Default 10m; 1s to 10m. A skew of a minute or more emits a WarningClockSkew warning.
	ClockMonitorInterval time.Duration

	// FlowInterval is how often each instance tries the flow resolver's claim. The instance that
	// wins runs a pass over every queue for the deployment. Default 5s; 1s to 24h. pg-boss calls it
	// flowIntervalSeconds. A completed parent is normally passed on at once, through a hint in this
	// process and a NOTIFY to the others, so this pass is the backstop for a lost notification.
	FlowInterval time.Duration

	// StartAttempts is how many times Start tries before it returns the last error. Default 1.
	// Between attempts it waits 1s, doubling to at most 30s. Configuration errors,
	// ErrSchemaTooNew and ErrSchemaCaseVariant are never retried.
	StartAttempts int

	// ListenNotify keeps a dedicated LISTEN connection open while the client is started, so a
	// NOTIFY for a queue with Notify set wakes this process's workers on it at once. Default true
	// (pg-boss's useListenNotify defaults to false). Polling alone stays correct without it.
	ListenNotify *bool

	// ListenConnString is a PostgreSQL connection string for the LISTEN connection alone, in any
	// form pgx.ParseConfig accepts. Default empty: the LISTEN connection uses the pool's connection
	// settings. Set it when the pool goes through a pooler that does not keep a session on one
	// server connection, such as PgBouncer in transaction mode, and point it at the same database
	// directly or through a session-mode pool. Without it, LISTEN through such a pooler receives no
	// notifications. When the string names no application_name, the connection takes the pool's.
	// Ignored when ListenNotify is false. abay addition: pg-boss reaches the same through a db
	// adapter whose listen method opens its own connection.
	ListenConnString string

	// StopTimeout is how long Stop lets in-flight worker handlers finish before it fails their jobs
	// and cancels their contexts. Default 30s (DefaultStopTimeout); 1s to 24h.
	StopTimeout time.Duration

	// RegisterInstance records this client in the schema's instance registry, which
	// Client.GetInstances reads: a row written at Start, refreshed every InstanceHeartbeat and marked
	// stopped by Stop. Default true (pg-boss's registerInstance). When abay opens its own pool from
	// ConnString and the connection settings name no application_name, its connections are named
	// "abay:" and the first 8 characters of InstanceID, so pg_stat_activity joins to the row. Turn it
	// off for short-lived processes, whose frequent rows would read as crashes.
	RegisterInstance *bool

	// InstanceName labels this client in the registry, for example "api" or "billing-worker". It
	// need not be unique. Instances with the same name share the pruning of their dead rows and the
	// crash restart count; without a name, the host does. Default none.
	InstanceName string

	// InstanceHeartbeat is how often the registry row is refreshed. The instance reads as dead once
	// it has missed three heartbeats. Default 30s (DefaultInstanceHeartbeat); whole seconds, 1s to
	// 1h. pg-boss calls it instanceHeartbeatSeconds.
	InstanceHeartbeat time.Duration

	// OnError receives errors from background work, such as a failed queue cache refresh. Errors
	// from direct method calls are returned instead. Nil discards them. A panic in the hook is
	// recovered.
	OnError func(error)

	// OnWarning receives warnings. Nil discards them. A panic in the hook is recovered.
	OnWarning func(Warning)
}

// Defaults and limits of Config, from pg-boss's constructor options.
const (
	DefaultSuperviseInterval    = 60 * time.Second
	DefaultMonitorInterval      = 60 * time.Second
	DefaultMaintenanceInterval  = 24 * time.Hour
	DefaultQueueCacheInterval   = 60 * time.Second
	DefaultCronMonitorInterval  = timekeeper.DefaultCronInterval
	DefaultClockMonitorInterval = timekeeper.DefaultClockMonitorInterval
	DefaultSlowQueryWarning     = supervisor.DefaultSlowQuery
	DefaultFlowInterval         = resolver.DefaultInterval
	DefaultWarningQueueSize     = supervisor.DefaultWarningQueueSize
	// DefaultQueueStatRetentionDays is Config.QueueStatRetentionDays' default.
	DefaultQueueStatRetentionDays = supervisor.DefaultQueueStatRetentionDays
	// DefaultWarningRetentionDays is Config.WarningRetentionDays' default (attorney.ts:604).
	DefaultWarningRetentionDays = supervisor.DefaultWarningRetentionDays
	// DefaultReindexInterval is Config.ReindexInterval's default.
	DefaultReindexInterval = supervisor.DefaultReindexInterval
	// DefaultInstanceHeartbeat is Config.InstanceHeartbeat's default (attorney.ts:567).
	DefaultInstanceHeartbeat = 30 * time.Second

	minInstanceHeartbeat = time.Second
	maxInstanceHeartbeat = time.Hour

	minSlowQueryWarning = supervisor.MinInterval

	maxInterval             = 24 * time.Hour
	minCronMonitorInterval  = timekeeper.MinCronInterval
	maxCronMonitorInterval  = timekeeper.MaxCronInterval
	minClockMonitorInterval = timekeeper.MinClockMonitorInterval
	maxClockMonitorInterval = timekeeper.MaxClockMonitorInterval
	maxStartRetryDelay      = 30 * time.Second
	minFlowInterval         = resolver.MinInterval
	maxFlowInterval         = resolver.MaxInterval
	maxQueueStatRetention   = supervisor.MaxQueueStatRetentionDays
	maxWarningRetention     = supervisor.MaxWarningRetentionDays
)

// settings is a Config with its defaults applied.
type settings struct {
	connString             string
	poolConfig             *pgxpool.Config
	pool                   *pgxpool.Pool
	schema                 string
	migrate                bool
	createSchema           bool
	allowSchemaCaseVariant bool
	supervise              bool
	schedule               bool
	resolveFlows           bool
	superviseInterval      time.Duration
	monitorInterval        time.Duration
	maintenanceInterval    time.Duration
	slowQueryWarning       time.Duration
	warningQueueSize       int
	persistWarnings        bool
	warningRetentionDays   int
	monitorVacuum          bool
	persistQueueStats      bool
	queueStatRetentionDays int
	reindex                bool
	reindexOptions         ReindexOptions
	reindexInterval        time.Duration
	queueCacheInterval     time.Duration
	cronMonitorInterval    time.Duration
	clockMonitorInterval   time.Duration
	flowInterval           time.Duration
	startAttempts          int
	listenNotify           bool
	listenConnConfig       *pgx.ConnConfig // nil without Config.ListenConnString
	stopTimeout            time.Duration
	registerInstance       bool
	instanceName           string
	instanceHeartbeat      time.Duration
	onError                func(error)
	onWarning              func(Warning)
}

func boolOr(p *bool, def bool) bool {
	if p == nil {
		return def
	}
	return *p
}

// interval applies a default to a zero duration and checks the result is within [min, max].
func interval(name string, v, def, min, max time.Duration) (time.Duration, error) {
	if v == 0 {
		return def, nil
	}
	if v < min || v > max {
		return 0, fmt.Errorf("%w: %s must be between %s and %s, got %s", ErrInvalidConfig, name, min, max, v)
	}
	return v, nil
}

// resolve validates cfg and applies its defaults.
func (cfg Config) resolve() (settings, error) {
	s := settings{
		connString:             cfg.ConnString,
		pool:                   cfg.Pool,
		schema:                 cfg.Schema,
		migrate:                boolOr(cfg.Migrate, true),
		createSchema:           boolOr(cfg.CreateSchema, true),
		allowSchemaCaseVariant: cfg.AllowSchemaCaseVariant,
		supervise:              boolOr(cfg.Supervise, true),
		schedule:               boolOr(cfg.Schedule, true),
		resolveFlows:           boolOr(cfg.ResolveFlows, true),
		startAttempts:          cfg.StartAttempts,
		listenNotify:           boolOr(cfg.ListenNotify, true),
		monitorVacuum:          boolOr(cfg.MonitorVacuum, true),
		persistQueueStats:      cfg.PersistQueueStats,
		persistWarnings:        cfg.PersistWarnings,
		reindex:                boolOr(cfg.Reindex, true),
		reindexOptions:         cfg.ReindexOptions,
		registerInstance:       boolOr(cfg.RegisterInstance, true),
		instanceName:           cfg.InstanceName,
		onError:                cfg.OnError,
		onWarning:              cfg.OnWarning,
	}

	switch {
	case cfg.ConnString == "" && cfg.Pool == nil:
		return s, fmt.Errorf("%w: one of ConnString and Pool is required", ErrInvalidConfig)
	case cfg.ConnString != "" && cfg.Pool != nil:
		return s, fmt.Errorf("%w: set ConnString or Pool, not both", ErrInvalidConfig)
	case cfg.ConnString != "":
		pc, err := pgxpool.ParseConfig(cfg.ConnString)
		if err != nil {
			return s, fmt.Errorf("%w: ConnString: %w", ErrInvalidConfig, err)
		}
		s.poolConfig = pc
	}

	if cfg.ListenConnString != "" {
		cc, err := pgx.ParseConfig(cfg.ListenConnString)
		if err != nil {
			return s, fmt.Errorf("%w: ListenConnString: %w", ErrInvalidConfig, err)
		}
		s.listenConnConfig = cc
	}

	if s.schema == "" {
		s.schema = schema.DefaultName
	} else if err := schema.ValidateName(s.schema); err != nil {
		return s, fmt.Errorf("%w: Schema: %w", ErrInvalidConfig, err)
	}

	var errs []error
	var err error
	if s.superviseInterval, err = interval("SuperviseInterval", cfg.SuperviseInterval, DefaultSuperviseInterval, time.Second, maxInterval); err != nil {
		errs = append(errs, err)
	}
	if s.monitorInterval, err = interval("MonitorInterval", cfg.MonitorInterval, DefaultMonitorInterval, time.Second, maxInterval); err != nil {
		errs = append(errs, err)
	}
	if s.maintenanceInterval, err = interval("MaintenanceInterval", cfg.MaintenanceInterval, DefaultMaintenanceInterval, time.Second, maxInterval); err != nil {
		errs = append(errs, err)
	}
	// No upper bound: pg-boss only asserts warningSlowQuerySeconds >= 1 (attorney.ts:595-596).
	switch {
	case cfg.SlowQueryWarning == 0:
		s.slowQueryWarning = DefaultSlowQueryWarning
	case cfg.SlowQueryWarning < minSlowQueryWarning:
		errs = append(errs, fmt.Errorf("%w: SlowQueryWarning must be at least %s, got %s", ErrInvalidConfig, minSlowQueryWarning, cfg.SlowQueryWarning))
	default:
		s.slowQueryWarning = cfg.SlowQueryWarning
	}
	// pg-boss asserts warningQueueSize >= 1 (attorney.ts:592-593); 0 here selects the default.
	switch {
	case cfg.WarningQueueSize == 0:
		s.warningQueueSize = DefaultWarningQueueSize
	case cfg.WarningQueueSize < 1:
		errs = append(errs, fmt.Errorf("%w: WarningQueueSize must be at least 1, got %d", ErrInvalidConfig, cfg.WarningQueueSize))
	default:
		s.warningQueueSize = cfg.WarningQueueSize
	}
	// pg-boss asserts an integer from 1 to POLICY.MAX_RETENTION_DAYS and defaults to the maximum
	// (attorney.ts:598-604); 0 here selects the default.
	switch {
	case cfg.WarningRetentionDays == 0:
		s.warningRetentionDays = DefaultWarningRetentionDays
	case cfg.WarningRetentionDays < 1 || cfg.WarningRetentionDays > maxWarningRetention:
		errs = append(errs, fmt.Errorf("%w: WarningRetentionDays must be between 1 and %d, got %d", ErrInvalidConfig, maxWarningRetention, cfg.WarningRetentionDays))
	default:
		s.warningRetentionDays = cfg.WarningRetentionDays
	}
	// pg-boss asserts an integer from 1 to POLICY.MAX_RETENTION_DAYS (attorney.ts:872-879); 0
	// here selects the default.
	switch {
	case cfg.QueueStatRetentionDays == 0:
		s.queueStatRetentionDays = DefaultQueueStatRetentionDays
	case cfg.QueueStatRetentionDays < 1 || cfg.QueueStatRetentionDays > maxQueueStatRetention:
		errs = append(errs, fmt.Errorf("%w: QueueStatRetentionDays must be between 1 and %d, got %d", ErrInvalidConfig, maxQueueStatRetention, cfg.QueueStatRetentionDays))
	default:
		s.queueStatRetentionDays = cfg.QueueStatRetentionDays
	}
	// attorney.ts:885-912
	if s.reindexInterval, err = interval("ReindexInterval", cfg.ReindexInterval, DefaultReindexInterval, time.Second, maxInterval); err != nil {
		errs = append(errs, err)
	}
	if err := cfg.ReindexOptions.internal().Validate(); err != nil {
		errs = append(errs, fmt.Errorf("%w: ReindexOptions: %w", ErrInvalidConfig, err))
	}
	if cfg.ReindexOptions.Force {
		errs = append(errs, fmt.Errorf("%w: ReindexOptions.Force cannot be configured; pass it to SuperviseWith", ErrInvalidConfig))
	}
	if s.queueCacheInterval, err = interval("QueueCacheInterval", cfg.QueueCacheInterval, DefaultQueueCacheInterval, time.Second, maxInterval); err != nil {
		errs = append(errs, err)
	}
	if s.cronMonitorInterval, err = interval("CronMonitorInterval", cfg.CronMonitorInterval, DefaultCronMonitorInterval, minCronMonitorInterval, maxCronMonitorInterval); err != nil {
		errs = append(errs, err)
	} else if s.cronMonitorInterval%time.Second != 0 {
		// The claim compares whole seconds (pg-boss cronMonitorIntervalSeconds).
		errs = append(errs, fmt.Errorf("%w: CronMonitorInterval must be a whole number of seconds, got %s", ErrInvalidConfig, s.cronMonitorInterval))
	}
	if s.clockMonitorInterval, err = interval("ClockMonitorInterval", cfg.ClockMonitorInterval, DefaultClockMonitorInterval, minClockMonitorInterval, maxClockMonitorInterval); err != nil {
		errs = append(errs, err)
	}
	if s.flowInterval, err = interval("FlowInterval", cfg.FlowInterval, DefaultFlowInterval, minFlowInterval, maxFlowInterval); err != nil {
		errs = append(errs, err)
	}
	if s.stopTimeout, err = interval("StopTimeout", cfg.StopTimeout, DefaultStopTimeout, MinStopTimeout, maxInterval); err != nil {
		errs = append(errs, err)
	}
	// attorney.ts:557-568: an integer number of seconds from 1 to 3600. An empty InstanceName is no
	// name, where pg-boss rejects an empty string.
	if s.instanceHeartbeat, err = interval("InstanceHeartbeat", cfg.InstanceHeartbeat, DefaultInstanceHeartbeat, minInstanceHeartbeat, maxInstanceHeartbeat); err != nil {
		errs = append(errs, err)
	} else if s.instanceHeartbeat%time.Second != 0 {
		errs = append(errs, fmt.Errorf("%w: InstanceHeartbeat must be a whole number of seconds, got %s", ErrInvalidConfig, s.instanceHeartbeat))
	}
	switch {
	case s.startAttempts == 0:
		s.startAttempts = 1
	case s.startAttempts < 0:
		errs = append(errs, fmt.Errorf("%w: StartAttempts must be at least 1, got %d", ErrInvalidConfig, s.startAttempts))
	}
	return s, errors.Join(errs...)
}
