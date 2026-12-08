package abay

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/dagimg-dot/abay/internal/leader"
	"github.com/dagimg-dot/abay/internal/schema"
)

// Limits of Leader.
const (
	// DefaultLeaseTTL is how long a Leader's lease lasts when LeaderOptions.LeaseTTL is zero.
	DefaultLeaseTTL = leader.DefaultLeaseTTL
	// MinLeaseTTL is the shortest LeaderOptions.LeaseTTL.
	MinLeaseTTL = leader.MinLeaseTTL
	// MinLeaderInterval is the shortest tick interval of a Leader. There is no upper bound.
	MinLeaderInterval = leader.MinInterval
)

// LeaderOptions configures Leader.
type LeaderOptions struct {
	// LeaseTTL is how long the lease lasts without renewal. The holder renews it every third of
	// LeaseTTL and gives it up a fifth of LeaseTTL before it would run out unconfirmed; another
	// instance takes over an abandoned lease about LeaseTTL after its last renewal. Default 5s; at
	// least 1s. Keep it at three or more times the worst round trip of one statement to the
	// database, or the holder steps down whenever the database is slow.
	LeaseTTL time.Duration
}

// Leader is a function that runs, on a fixed interval, in whichever instance holds a named lease
// in the database. Create one with Client.Leader. Its methods are safe for concurrent use.
type Leader struct {
	name string
	eng  *leader.Leader
	m    *leaderManager
}

// Name returns the lease's name.
func (l *Leader) Name() string { return l.name }

// IsLeader reports whether this instance holds the lease now, by its own reckoning: between losing
// the lease and noticing, two instances can both report true for up to the safety margin (a fifth
// of LeaseTTL).
func (l *Leader) IsLeader() bool { return l.eng.IsLeader() }

// Stop stops this Leader: the running function's context is cancelled and Stop waits for it to
// return, then deletes the lease row so another instance takes over at its next attempt (within a
// third of LeaseTTL). If ctx ends first, or the delete gets no answer within LeaseTTL, Stop returns
// the error and leaves the row to run out on its own within LeaseTTL. Client.Stop stops every Leader of the client the same way. Stopping a
// stopped Leader returns nil (or the first Stop's error); a stopped Leader cannot be started again.
func (l *Leader) Stop(ctx context.Context) error {
	l.m.remove(l)
	return l.eng.Stop(ctx)
}

// Leader runs fn every interval in whichever started client, among all those on the schema, holds
// the lease called name: the lease is a row in the leader table, claimed and renewed by one
// statement every third of opts.LeaseTTL, and the tick interval is independent of it, so a 20ms
// loop still writes to the database only about every 1.7s. It returns at once; the lease is claimed
// in the background, and fn starts running when it is won. ctx bounds only this call.
//
// fn runs in this process on a fixed grid that starts when the lease is won: at once, then every
// interval. Runs never overlap: a tick that comes due while fn still runs is skipped, and skipped
// ticks are not replayed. An error returned by fn, or a panic in it (as a *PanicError), goes to
// Config.OnError as an *OpError and does not end leadership.
//
// The holder gives the lease up, cancels fn's context with cause ErrLeaseLost (see context.Cause)
// and stops ticking until it wins the lease again, when a renewal fails or is refused, or when no
// renewal has been confirmed a fifth of LeaseTTL before the lease would run out, measured on this
// process's monotonic clock. That rule needs no database, so a holder cut off from the database
// steps down on its own before any other instance can take over. It bounds, but cannot rule out,
// the window in which two instances both run fn (a process pause longer than the margin, or an fn
// that ignores its context): fn must tolerate a rare overlapping run, as with any lease.
//
// Failover after a holder dies takes up to LeaseTTL; a Leader stopped with Stop or Client.Stop
// hands over within a third of LeaseTTL.
//
// name follows the queue-name rule (letters, digits, underscores, hyphens, periods and slashes);
// interval is at least MinLeaderInterval with no upper bound. Two Leaders with the same name, in
// one client or several, compete for one lease. Leader returns ErrNotStarted before Start, and
// ErrInvalidArgument for invalid arguments.
//
// Use Leader for in-process loops that need no durable record per tick, especially below 100ms or
// where a skipped tick is harmless; use ScheduleEvery when each tick should be a job, retried and
// recorded like any other.
func (c *Client) Leader(ctx context.Context, name string, interval time.Duration, fn func(ctx context.Context) error, opts LeaderOptions) (*Leader, error) {
	switch {
	case name == "":
		return nil, invalidArg("Leader: name is required")
	case schema.ValidateQueueName(name) != nil:
		return nil, invalidArg("Leader: name %q can only contain alphanumeric characters, underscores, hyphens, periods, or forward slashes", name)
	case interval < MinLeaderInterval:
		return nil, invalidArg("Leader: interval must be at least %s, got %s", MinLeaderInterval, interval)
	case fn == nil:
		return nil, invalidArg("Leader: fn is required")
	case opts.LeaseTTL != 0 && opts.LeaseTTL < MinLeaseTTL:
		return nil, invalidArg("Leader: LeaseTTL must be at least %s, got %s", MinLeaseTTL, opts.LeaseTTL)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rt, err := c.runtime()
	if err != nil {
		return nil, err
	}
	return c.leaders.add(rt, name, interval, fn, opts)
}

// leaderManager is the component that owns the Leaders of a started client. Client.Stop stops them
// all, which releases their leases while the pool is still open.
type leaderManager struct {
	c *Client

	mu     sync.Mutex
	rt     *runtime
	active map[*Leader]struct{}

	// hooks are passed to every engine; tests set them before calling Leader.
	hooks leader.Hooks
}

func (m *leaderManager) start(_ *Client, rt *runtime) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.rt, m.active = rt, map[*Leader]struct{}{}
	return nil
}

// stop stops every Leader at once and waits for them until ctx ends.
func (m *leaderManager) stop(ctx context.Context) error {
	m.mu.Lock()
	active := m.active
	m.rt, m.active = nil, nil
	m.mu.Unlock()
	errs := make(chan error, len(active))
	for l := range active {
		go func() { errs <- l.eng.Stop(ctx) }()
	}
	var all []error
	for range active {
		if err := <-errs; err != nil {
			all = append(all, err)
		}
	}
	if err := errors.Join(all...); err != nil {
		return fmt.Errorf("abay: stop leaders: %w", err)
	}
	return nil
}

func (m *leaderManager) add(rt *runtime, name string, interval time.Duration, fn func(context.Context) error, opts LeaderOptions) (*Leader, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.rt == nil || m.rt != rt {
		return nil, ErrNotStarted
	}
	c := m.c
	op := "leader " + name
	eng, err := leader.New(leader.Config{
		DB:        rt.pool,
		Schema:    c.cfg.schema,
		Name:      name,
		Interval:  interval,
		LeaseTTL:  opts.LeaseTTL,
		Fn:        fn,
		LostCause: ErrLeaseLost,
		Hooks:     m.hooks,
		OnError: func(phase string, err error) {
			if pe := (*leader.PanicError)(nil); errors.As(err, &pe) {
				err = &PanicError{Value: pe.Value, Stack: pe.Stack}
			}
			c.reportError(opError(op+": "+phase, "", err))
		},
	})
	if err != nil {
		// The arguments were checked above, so this is a bug rather than an invalid argument.
		return nil, fmt.Errorf("abay: leader: %w", err)
	}
	if err := eng.Start(rt.ctx); err != nil {
		return nil, fmt.Errorf("abay: leader: %w", err)
	}
	l := &Leader{name: name, eng: eng, m: m}
	m.active[l] = struct{}{}
	return l, nil
}

// remove forgets a Leader stopped on its own.
func (m *leaderManager) remove(l *Leader) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.active, l)
}
