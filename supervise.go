package abay

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/dagimg-dot/abay/internal/supervisor"
)

// Supervise runs one supervise pass now: over every queue when none are named, else over the named
// queues only. The pass counts each queue's statistics into its row (see GetQueueStats), fails
// active jobs past their ExpireIn or whose heartbeat is late (they are retried while they have
// retries left), deletes jobs past their retention or DeleteAfter, emits the queue and vacuum
// warnings, deletes old warnings with Config.PersistWarnings, and last rebuilds bloated job indexes
// (see Config.Reindex). It works whether or not
// Config.Supervise runs the background pass, and does not move that pass's timer.
//
// The per-queue claims still apply, so a queue this or another instance monitored within
// Config.MonitorInterval, or maintained within Config.MaintenanceInterval, is left alone by this
// pass. A pass already running in this client is waited for, not joined.
//
// An invalid queue name returns an error wrapping ErrInvalidArgument, and a named queue that does
// not exist one wrapping ErrQueueNotFound that names it; in both cases nothing is supervised. A
// named queue deleted after that check is skipped. Supervise returns ErrNotStarted before Start,
// after Stop, and when Stop ends the pass. A failed part of the pass does not stop the rest of it:
// each is returned as an *OpError (Op "supervise: ..."), joined when there are several, and
// errors.Is and errors.As reach both the *OpError and its cause. If ctx ends first, its error is
// returned wrapped.
func (c *Client) Supervise(ctx context.Context, queues ...string) error {
	return c.SuperviseWith(ctx, SuperviseOptions{}, queues...)
}

// SuperviseOptions change one SuperviseWith pass (pg-boss's supervise options).
type SuperviseOptions struct {
	// Reindex overrides Config.Reindex for this pass: true rebuilds bloated job indexes, false only
	// checks for them. Nil keeps Config.Reindex, or rebuilds when ReindexOptions is set.
	Reindex *bool

	// ReindexOptions replace Config.ReindexOptions for this pass, and turn rebuilds on unless
	// Reindex is false. With Force, every job index of the pass's tables is rebuilt now, bloated or
	// not, whatever the interval claim says.
	ReindexOptions *ReindexOptions
}

// ReindexOptions are the thresholds of the job index density check and rebuild. A zero or nil field
// selects its default. An index counts as bloated when it has more than MinPages pages, fewer than
// MaxEntriesPerPage live entries a page, and more than MinSizeRatio times the pages its live
// entries need.
type ReindexOptions struct {
	// MinPages is the page count (8 kB pages) an index must exceed before it is judged. Nil means
	// 128 (1 MB); at least 0.
	MinPages *int

	// MaxEntriesPerPage is the live entries a page below which an index counts as bloated. Zero
	// means 5; a freshly built job index holds 140 to 170. Otherwise a finite number above 0.
	MaxEntriesPerPage float64

	// MinSizeRatio is how many times larger than its live entries need an index must be. The need
	// is estimated from pg_stats, so an index over wide singleton keys, which packs few entries a
	// page, is not mistaken for bloat. Nil means 4; otherwise a finite number of at least 0.
	MinSizeRatio *float64

	// MaxIndexBytes is the size above which a supervise pass never rebuilds an index, leaving it to
	// an operator. Zero means 2 GiB for a pass, and no cap for GetReindexCommands.
	MaxIndexBytes int64

	// Force rebuilds, or lists, every job index whether bloated or not, and makes a pass skip the
	// interval claim. Accepted by SuperviseWith and GetReindexCommands, not by Config.
	Force bool
}

// internal converts the options for the supervisor.
func (o ReindexOptions) internal() supervisor.ReindexOptions {
	return supervisor.ReindexOptions{
		MinPages:          o.MinPages,
		MaxEntriesPerPage: o.MaxEntriesPerPage,
		MinSizeRatio:      o.MinSizeRatio,
		MaxIndexBytes:     o.MaxIndexBytes,
		Force:             o.Force,
	}
}

// SuperviseWith is Supervise with options for this pass only. SuperviseOptions.Reindex and
// ReindexOptions override the configured index rebuild, and ReindexOptions.Force rebuilds every job
// index of the pass's tables at once:
//
//	err := abayClient.SuperviseWith(ctx, abay.SuperviseOptions{
//		ReindexOptions: &abay.ReindexOptions{Force: true},
//	})
//
// The rebuild is the pass's last step. It runs at most once per Config.ReindexInterval across
// every instance, unless forced, and covers the job tables of the named queues, or every job table
// when none are named. An option out of range returns an error wrapping ErrInvalidArgument and runs
// nothing. Otherwise SuperviseWith behaves as Supervise.
func (c *Client) SuperviseWith(ctx context.Context, opts SuperviseOptions, queues ...string) error {
	pass := supervisor.PassOptions{Reindex: opts.Reindex}
	if opts.ReindexOptions != nil {
		o := opts.ReindexOptions.internal()
		pass.ReindexOptions = &o
	}
	if err := pass.Validate(); err != nil {
		return invalidArg("supervise: %v", err)
	}
	for _, name := range queues {
		if err := validQueueName(name); err != nil {
			return err
		}
	}
	rt, err := c.runtime()
	if err != nil {
		return err
	}
	sup := c.supervisor.current(rt)
	if sup == nil {
		return ErrNotStarted
	}
	// The supervisor ignores names that are not queues; abay's API reports them instead.
	if len(queues) > 0 {
		found, err := c.readQueues(ctx, rt.pool, queues, "", 0)
		if err != nil {
			return fmt.Errorf("abay: supervise: read queues: %w", err)
		}
		have := make(map[string]bool, len(found))
		for _, q := range found {
			have[q.Name] = true
		}
		var missing []string
		for _, name := range queues {
			if !have[name] {
				have[name] = true // name each missing queue once
				missing = append(missing, name)
			}
		}
		if len(missing) > 0 {
			return queueNotFound(missing...)
		}
	}

	err = sup.SuperviseWith(ctx, pass, queues...)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, supervisor.ErrStopped):
		return ErrNotStarted
	}
	parts := []error{err}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		parts = joined.Unwrap()
	}
	out := make([]error, 0, len(parts))
	for _, p := range parts {
		if se := (*supervisor.Error)(nil); errors.As(p, &se) {
			out = append(out, superviseOpError(se))
		} else {
			out = append(out, fmt.Errorf("abay: supervise: %w", p))
		}
	}
	if len(out) == 1 {
		return out[0]
	}
	return errors.Join(out...)
}

// GetReindexCommands returns the SQL statements that rebuild the currently bloated job indexes, in
// the order to run them: a DROP INDEX CONCURRENTLY for each invalid stub an interrupted rebuild
// left, then a REINDEX INDEX CONCURRENTLY for each bloated index. An empty slice means nothing is
// bloated. Each statement must run outside a transaction block.
//
// It is for deployments where the supervisor cannot rebuild: Config.Reindex is false, or the
// connected role does not own the indexes. Unlike the supervise pass it lists indexes of any owner,
// since an operator may run the list as the owner, and caps the size only when
// opts.MaxIndexBytes is set. opts.Force lists every job index instead of the bloated ones. An
// option out of range returns an error wrapping ErrInvalidArgument, and it returns ErrNotStarted
// before Start (getReindexCommands).
func (c *Client) GetReindexCommands(ctx context.Context, opts ReindexOptions) ([]string, error) {
	o := opts.internal()
	if err := o.Validate(); err != nil {
		return nil, invalidArg("get reindex commands: %v", err)
	}
	rt, err := c.runtime()
	if err != nil {
		return nil, err
	}
	commands, err := supervisor.ReindexCommands(ctx, rt.pool, c.cfg.schema, o)
	if err != nil {
		return nil, fmt.Errorf("abay: get reindex commands: %w", err)
	}
	return commands, nil
}

// superviseOpError converts a supervisor failure into the client's OpError. The queue is set when
// the failed statement covered exactly one; otherwise the queues, or else the job table, prefix
// the cause, which stays in the chain.
func superviseOpError(se *supervisor.Error) *OpError {
	op := &OpError{Op: "supervise: " + se.Op, Transient: se.Transient(), Err: se.Err}
	switch {
	case len(se.Queues) == 1:
		op.Queue = se.Queues[0]
	case len(se.Queues) > 1:
		op.Err = fmt.Errorf("queues %s: %w", strings.Join(se.Queues, ", "), se.Err)
	case se.Table != "":
		op.Err = fmt.Errorf("table %s: %w", se.Table, se.Err)
	}
	return op
}

// superviseComponent is the component that owns the supervisor of a started client. Each Start
// builds a new one on that runtime's pool; its background pass runs only with Config.Supervise, but
// it is always there for Supervise.
type superviseComponent struct {
	mu  sync.Mutex
	sup *supervisor.Supervisor
	rt  *runtime
}

func (s *superviseComponent) start(c *Client, rt *runtime) error {
	sup, err := supervisor.New(supervisor.Config{
		Pool:                   rt.pool,
		Schema:                 c.cfg.schema,
		SuperviseInterval:      c.cfg.superviseInterval,
		MonitorInterval:        c.cfg.monitorInterval,
		MaintenanceInterval:    c.cfg.maintenanceInterval,
		SlowQuery:              c.cfg.slowQueryWarning,
		WarningQueueSize:       c.cfg.warningQueueSize,
		NoMonitorVacuum:        !c.cfg.monitorVacuum,
		PersistQueueStats:      c.cfg.persistQueueStats,
		QueueStatRetentionDays: c.cfg.queueStatRetentionDays,
		PersistWarnings:        c.cfg.persistWarnings,
		WarningRetentionDays:   c.cfg.warningRetentionDays,
		NoIndexRebuild:         !c.cfg.reindex,
		Reindex:                c.cfg.reindexOptions.internal(),
		ReindexInterval:        c.cfg.reindexInterval,
		InstanceID:             c.instanceID,
		OnError: func(err error) {
			if se := (*supervisor.Error)(nil); errors.As(err, &se) {
				c.reportError(superviseOpError(se))
				return
			}
			c.reportError(opError("supervise", "", err))
		},
		OnWarning: func(kind, msg string, data map[string]any) {
			c.warn(Warning{Type: kind, Message: msg, Data: data})
		},
		// A sweep that failed jobs may have retried them at once or copied them to a dead letter
		// queue; wake this process's workers, as a Fail on the client's pool does.
		OnExpired: func(queues []string) {
			for _, name := range queues {
				if q, ok := rt.queues.get(name); ok {
					c.workers.failed(q, nil)
				} else {
					c.workers.wakeQueue(name)
				}
			}
		},
	})
	if err != nil {
		// Config.resolve checked every value, so this is a bug rather than a configuration error.
		return fmt.Errorf("abay: supervisor: %w", err)
	}
	if c.cfg.supervise {
		sup.Start(rt.ctx)
	}
	s.mu.Lock()
	s.sup, s.rt = sup, rt
	s.mu.Unlock()
	return nil
}

// stop stops the supervisor: it disarms the timer, cancels a pass in flight, background or manual,
// and waits for it, whose last statements hand back unfinished maintenance claims. Supervisor.Stop
// takes no context, so it runs in its own goroutine, and stop returns when ctx ends first or Stop's
// final budget (stopFinalTimeout) runs out; the pass, already cancelled, then finishes on its own
// and reports a failed hand-back through OnError.
func (s *superviseComponent) stop(ctx context.Context) error {
	s.mu.Lock()
	sup, rt := s.sup, s.rt
	s.sup, s.rt = nil, nil
	s.mu.Unlock()
	if sup == nil {
		return nil
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		sup.Stop()
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("abay: stop supervisor: %w", ctx.Err())
	case <-rt.final.context().Done():
		return nil
	}
}

// current returns the supervisor of rt, or nil when rt is no longer the live runtime.
func (s *superviseComponent) current(rt *runtime) *supervisor.Supervisor {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.rt != rt {
		return nil
	}
	return s.sup
}
