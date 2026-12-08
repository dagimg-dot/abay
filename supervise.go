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
// retries left), deletes jobs past their retention or DeleteAfter, and emits the queue and vacuum
// warnings. It works whether or not Config.Supervise runs the background pass, and does not move
// that pass's timer.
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

	err = sup.Supervise(ctx, queues...)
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
// and waits for it. Supervisor.Stop takes no context, so it runs in its own goroutine and stop
// returns when ctx ends first; the pass, already cancelled, then finishes on its own.
func (s *superviseComponent) stop(ctx context.Context) error {
	s.mu.Lock()
	sup := s.sup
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
