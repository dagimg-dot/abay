package abay

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"
)

// Worker defaults and limits.
const (
	// DefaultPollingInterval is how often an idle worker fetches when nothing wakes it sooner
	// (pg-boss attorney.ts:810-812, pollingIntervalSeconds default 2).
	DefaultPollingInterval = 2 * time.Second

	// MinPollingInterval is the shortest polling interval a worker accepts. pg-boss's floor is
	// 500ms (attorney.ts:9); abay allows 100ms so interval schedules (DESIGN D8) can be picked up
	// promptly.
	MinPollingInterval = 100 * time.Millisecond

	// DefaultNotifyPollingInterval is the polling interval of a worker whose queue has Notify set
	// while this client's LISTEN connection is up: NOTIFY wakes it, so polling is only a backstop.
	// The default is the larger of this and the worker's PollingInterval (pg-boss
	// attorney.ts:822-828, notifyPollingIntervalSeconds default max(30, pollingIntervalSeconds)).
	DefaultNotifyPollingInterval = 30 * time.Second

	// DefaultStopTimeout is how long Stop lets in-flight handlers finish before it fails their jobs
	// and cancels their contexts (pg-boss index.ts:356, stop({timeout}) default 30000 ms).
	DefaultStopTimeout = 30 * time.Second

	// MinStopTimeout is the shortest Config.StopTimeout (pg-boss index.ts:376 floors the timeout to
	// 1000 ms).
	MinStopTimeout = time.Second
)

// Errors a worker handler's context is cancelled with. Read them with context.Cause.
var (
	// ErrHandlerTimeout is the cause when a batch ran past the largest ExpireIn of its jobs. The
	// jobs are failed with "handler execution exceeded <n>s".
	ErrHandlerTimeout = errors.New("abay: handler timed out")

	// ErrClaimLost is the cause when a heartbeat found that a job is no longer active under this
	// worker's claim: it expired, missed its heartbeat, or was settled or claimed again elsewhere.
	// abay does not settle such a job. A batch handler's context is cancelled with it once every
	// job of the batch is lost; JobContext gives each job's own context.
	ErrClaimLost = errors.New("abay: job is no longer active under this worker's claim")

	// ErrShutdown is the cause when Stop ran out of Config.StopTimeout while the handler was still
	// running. Its jobs have been failed so they are retried.
	ErrShutdown = errors.New("abay: client stopped while the handler was running")
)

// Warning types the worker runtime emits through Config.OnWarning.
const (
	// WarningHandlerOverrun is emitted when a handler is still running after its timeout: its jobs
	// were failed and its context cancelled, and the worker fetches nothing until it returns or the
	// worker is stopped (pg-boss handler_overrun, #555). Data holds "instance" (Client.InstanceID),
	// "queue", "worker", "jobs" ([]string) and "expireInSeconds". With Config.PersistWarnings, a
	// queue's first is written at once and the rest are counted into one row an hour.
	WarningHandlerOverrun = "handler_overrun"

	// WarningJobNotSettled is emitted when a worker's Complete or Fail settled fewer jobs than it
	// held: they expired or were claimed again while the handler ran, so the newer attempt was left
	// alone. Data holds "queue", "worker", "op" and "jobs" ([]string). pg-boss has no such warning.
	// With Config.PersistWarnings it is written as WarningHandlerOverrun is, per queue and op.
	WarningJobNotSettled = "job_not_settled"

	// WarningWorkerQueueDeleted is emitted when a worker stops because its queue no longer exists.
	// Data holds "queue" and "worker". pg-boss has no such warning.
	WarningWorkerQueueDeleted = "worker_queue_deleted"

	// WarningListenNotifyUnavailable is emitted when the LISTEN connection cannot be established or
	// was lost. Workers poll at their PollingInterval until it is back. Data holds "instance"
	// (Client.InstanceID) and "error".
	WarningListenNotifyUnavailable = "listen_notify_unavailable"
)

// WorkHandler handles a batch of jobs claimed by a worker. Returning nil completes every job of the
// batch, with the output recorded by SetOutput if any; returning an error fails them all, and the
// queue's retry settings decide whether each is retried. A panic is recovered and fails the batch
// with a *PanicError.
//
// ctx is cancelled when the batch runs past the largest ExpireIn of its jobs (ErrHandlerTimeout),
// when Stop gives up waiting (ErrShutdown), and when heartbeats find every job's claim gone
// (ErrClaimLost). A job may run more than once, so handlers must be safe to repeat.
type WorkHandler func(ctx context.Context, jobs []*Job) error

// JobHandler handles one job, as WorkHandler does for a batch of one. Its ctx is the job's own
// context (JobContext).
type JobHandler func(ctx context.Context, job *Job) error

// WorkOptions configures Work and WorkJob. The zero value is a single worker fetching one job at a
// time and polling every two seconds.
type WorkOptions struct {
	// BatchSize is how many jobs one fetch claims and one handler call receives. Default 1; at
	// least 1. WorkJob accepts only 1.
	BatchSize int

	// LocalConcurrency is how many independent worker loops this call starts in this process, each
	// fetching and handling one batch at a time. Default 1; at least 1. At most LocalConcurrency
	// handlers of this call run at once.
	LocalConcurrency int

	// IncludeMetadata fetches every column of the jobs (Job.HasMetadata).
	IncludeMetadata bool

	// MinPriority and MaxPriority, when set, limit the worker to jobs within these priorities.
	// MinPriority must not exceed MaxPriority.
	MinPriority *int
	MaxPriority *int

	// PollingInterval is how often an idle worker fetches, counted from the start of its previous
	// fetch. A worker whose batch came back full fetches again at once. Default 2s; at least 100ms.
	PollingInterval time.Duration

	// NotifyPollingInterval replaces PollingInterval while the queue has Notify set and this
	// client's LISTEN connection is up. Default the larger of 30s and PollingInterval; at least
	// PollingInterval.
	NotifyPollingInterval time.Duration

	// HeartbeatRefresh is how often the worker touches the jobs of a batch that have a Heartbeat.
	// Default half the smallest Heartbeat in the batch; positive.
	HeartbeatRefresh time.Duration

	// GroupConcurrency, when set, limits how many jobs of one concurrency group are active at once
	// across every process, as FetchOptions.GroupConcurrency does for each fetch of these workers.
	// It can exceed LocalConcurrency. Not with LocalGroupConcurrency.
	GroupConcurrency *GroupLimit

	// LocalGroupConcurrency, when set, limits how many jobs of one concurrency group the handlers of
	// this Work call run at once, counted in memory. Each process enforces its own limit, so with
	// several processes a group can run more jobs than the limit. A worker skips the groups at the
	// largest limit of any tier, and gives a job claimed past its group's limit back before its
	// handler starts, without spending an attempt. Each limit must not exceed LocalConcurrency. Not
	// with GroupConcurrency.
	LocalGroupConcurrency *GroupLimit
}

// workSpec is a validated WorkOptions.
type workSpec struct {
	fetch         fetchSpec
	concurrency   int
	polling       time.Duration
	notifyPolling time.Duration
	hbRefresh     time.Duration
	localGroups   *groupSpec
}

func (o WorkOptions) resolve() (workSpec, error) {
	s := workSpec{
		fetch: fetchSpec{
			limit:           o.BatchSize,
			includeMetadata: o.IncludeMetadata,
			minPriority:     o.MinPriority,
			maxPriority:     o.MaxPriority,
		},
		concurrency:   o.LocalConcurrency,
		polling:       o.PollingInterval,
		notifyPolling: o.NotifyPollingInterval,
		hbRefresh:     o.HeartbeatRefresh,
	}
	switch {
	case s.fetch.limit == 0:
		s.fetch.limit = 1
	case s.fetch.limit < 0:
		return s, invalidArg("BatchSize must be at least 1, got %d", s.fetch.limit)
	}
	switch {
	case s.concurrency == 0:
		s.concurrency = 1
	case s.concurrency < 0:
		return s, invalidArg("LocalConcurrency must be at least 1, got %d", s.concurrency)
	}
	if o.MinPriority != nil && o.MaxPriority != nil && *o.MinPriority > *o.MaxPriority {
		return s, invalidArg("MinPriority must be <= MaxPriority")
	}
	switch {
	case s.polling == 0:
		s.polling = DefaultPollingInterval
	case s.polling < MinPollingInterval:
		return s, invalidArg("PollingInterval must be at least %s, got %s", MinPollingInterval, s.polling)
	}
	switch {
	case s.notifyPolling == 0:
		s.notifyPolling = max(DefaultNotifyPollingInterval, s.polling)
	case s.notifyPolling < s.polling:
		return s, invalidArg("NotifyPollingInterval must be at least PollingInterval (%s), got %s", s.polling, s.notifyPolling)
	}
	if s.hbRefresh < 0 {
		return s, invalidArg("HeartbeatRefresh must be positive, got %s", s.hbRefresh)
	}
	if o.GroupConcurrency != nil && o.LocalGroupConcurrency != nil {
		return s, invalidArg("GroupConcurrency and LocalGroupConcurrency cannot both be set")
	}
	var err error
	if s.fetch.group, err = resolveGroupLimit("GroupConcurrency", o.GroupConcurrency); err != nil {
		return s, err
	}
	if s.localGroups, err = resolveGroupLimit("LocalGroupConcurrency", o.LocalGroupConcurrency); err != nil {
		return s, err
	}
	if g := s.localGroups; g != nil {
		if g.def > s.concurrency {
			return s, invalidArg("LocalGroupConcurrency.Default (%d) cannot exceed LocalConcurrency (%d)", g.def, s.concurrency)
		}
		for _, tier := range slices.Sorted(maps.Keys(g.tiers)) {
			if limit := g.tiers[tier]; limit > s.concurrency {
				return s, invalidArg("LocalGroupConcurrency.Tiers[%q] (%d) cannot exceed LocalConcurrency (%d)", tier, limit, s.concurrency)
			}
		}
	}
	return s, nil
}

// Work starts workers on a queue and returns their id. Each of the LocalConcurrency workers
// fetches up to BatchSize jobs, passes them to handler, completes or fails them by what it returns,
// and fetches again: at once when the batch was full, otherwise when woken or when its polling
// interval has passed. Settles are fenced to the fetched attempt.
//
// A worker is woken early by a Send or Insert of a due job on this client's own pool (not one made
// in a caller's transaction), by a fail, Retry or Resume on this client's own pool that may have
// made a job of the queue runnable (a fail also wakes the workers of the queue's dead letter
// queue), by a complete, cancel or delete there that freed a slot (of a job in a concurrency group,
// or on a singleton, stately or key_strict_fifo queue), by a NOTIFY for the queue
// (Config.ListenNotify), by a timer set for the earliest deferred job its last fetch saw, and by
// ResumeQueue. Wake-ups only make it fetch sooner; polling alone is enough for correctness.
//
// GroupConcurrency limits the jobs of a group that run at once across every process, with the
// give-back Fetch describes. LocalGroupConcurrency limits them within this Work call only, in
// memory. Its workers skip the groups at the largest limit of any tier, and give back a job
// claimed past its group's limit before its handler starts, without spending an attempt. A
// handler that returns frees its group's slot and wakes the call's other workers.
//
// The queue must exist and the client must be started (ErrNotStarted otherwise). ctx bounds only
// this call; the workers run until OffWork or Stop. The returned id names every worker of the call
// for OffWork and NotifyWorker.
func (c *Client) Work(ctx context.Context, queue string, handler WorkHandler, opts WorkOptions) (string, error) {
	if handler == nil {
		return "", invalidArg("handler is required")
	}
	return c.work(ctx, queue, handler, opts)
}

// WorkJob is Work with a handler that takes one job. opts.BatchSize must be 0 or 1.
func (c *Client) WorkJob(ctx context.Context, queue string, handler JobHandler, opts WorkOptions) (string, error) {
	if handler == nil {
		return "", invalidArg("handler is required")
	}
	if opts.BatchSize > 1 {
		return "", invalidArg("WorkJob handles one job at a time; BatchSize must be 0 or 1, got %d", opts.BatchSize)
	}
	return c.work(ctx, queue, func(ctx context.Context, jobs []*Job) error {
		return handler(JobContext(ctx, jobs[0]), jobs[0])
	}, opts)
}

func (c *Client) work(ctx context.Context, queue string, handler WorkHandler, opts WorkOptions) (string, error) {
	if err := validQueueName(queue); err != nil {
		return "", err
	}
	spec, err := opts.resolve()
	if err != nil {
		return "", err
	}
	rt, err := c.runtime()
	if err != nil {
		return "", err
	}
	if _, err := c.resolveQueue(ctx, rt, queue); err != nil {
		return "", err
	}
	return c.workers.add(rt, queue, spec, opts, handler)
}

// OffWork stops workers and waits for their in-flight batches to be settled. queueOrID is a queue
// name, which stops every worker on that queue, or an id returned by Work, which stops the workers
// of that call. A handler that has already overrun its timeout is not waited for. If ctx ends
// first OffWork returns its error; the workers still stop once their batches end. Stopping workers
// that do not exist is not an error.
func (c *Client) OffWork(ctx context.Context, queueOrID string) error {
	if queueOrID == "" {
		return invalidArg("OffWork requires a queue name or worker id")
	}
	return c.workers.off(ctx, queueOrID)
}

// NotifyWorker wakes the workers with this id (as returned by Work), so they fetch at once instead
// of at the end of their polling interval.
func (c *Client) NotifyWorker(id string) {
	c.workers.notifyID(id)
}

// SetOutput records the output stored on the jobs of the handler call ctx belongs to when the
// handler returns nil. It is stored as Complete stores output: a JSON object as is, null as no
// output, anything else as {"value": ...}. A later call replaces an earlier one. Outside a worker
// handler, or for a value encoding/json cannot marshal, it returns ErrInvalidArgument.
func SetOutput(ctx context.Context, output any) error {
	b, _ := ctx.Value(batchKey{}).(*batch)
	if b == nil {
		return invalidArg("SetOutput called outside a worker handler")
	}
	s, err := outputJSON(output)
	if err != nil {
		return err
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if s == nil {
		b.output = nil
	} else {
		b.output = json.RawMessage(*s)
	}
	return nil
}

// JobContext returns the context of one job of a worker's batch: the handler's context, also
// cancelled with ErrClaimLost when a heartbeat finds that job's claim gone. For a job or context
// that does not come from a worker it returns ctx.
func JobContext(ctx context.Context, job *Job) context.Context {
	b, _ := ctx.Value(batchKey{}).(*batch)
	if b == nil {
		return ctx
	}
	if jc, ok := b.jobCtx[job]; ok {
		return jc
	}
	return ctx
}

// PanicError is the error a worker fails a batch with when its handler panicked. Stored as the
// jobs' output, it marshals to {"name": "panic", "message": ..., "stack": ...}.
type PanicError struct {
	// Value is what the handler panicked with.
	Value any
	// Stack is the panicking goroutine's stack.
	Stack string
}

func (e *PanicError) Error() string { return fmt.Sprintf("abay: handler panicked: %v", e.Value) }

// MarshalJSON stores the panic like a thrown error, with its stack.
func (e *PanicError) MarshalJSON() ([]byte, error) {
	return json.Marshal(map[string]string{"name": "panic", "message": e.Error(), "stack": e.Stack})
}

// newID returns a random version 4 uuid for a worker.
func newID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	h := hex.EncodeToString(b[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}
