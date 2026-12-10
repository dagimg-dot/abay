// Package leader runs a function in process on whichever instance holds a named lease in the
// database: the engine behind Client.Leader (DESIGN D8, "How Leader works"). It does not import the
// root package; the root wires it to a client's pool, schema and error hook.
//
// # Lease
//
// One row per name in the leader table. Claim and renewal are one statement (plans.ClaimLeader):
// insert the row, or take it over when it is this holder's own or has run out by job_now(). A lease
// lasts LeaseTTL and its holder renews it every RenewPeriod (a third of LeaseTTL). An instance that
// does not hold the lease tries again every RenewPeriod, or just after the expiry the database
// reported if that comes sooner, so an abandoned lease is taken over about LeaseTTL after its last
// renewal.
//
// # Losing the lease
//
// The holder considers the lease lost, cancels the context of a running tick (with Config.LostCause)
// and stops ticking until it wins the lease again, when:
//   - a renewal fails or is refused, or
//   - a renewal is not confirmed by SafetyMargin before the lease runs out, measured on this
//     process's monotonic clock from the moment the last confirmed claim was sent.
//
// The database computes the expiry as job_now() + LeaseTTL, and job_now() is read after the claim
// was sent, so the local deadline (sent + LeaseTTL - SafetyMargin) always comes at least
// SafetyMargin before any other instance can take the lease over. A holder that cannot reach the
// database steps down by this rule on its own. Two instances can both run the function only when
// this process cannot act on its deadline within SafetyMargin (a pause longer than that) or the
// function ignores its cancelled context for longer than SafetyMargin.
//
// # Ticks
//
// While the lease is held the function runs on a fixed grid starting at the moment the lease was
// won: the first tick at once, then every Interval. Ticks never overlap: the function runs in one
// goroutine, a tick that comes due while the previous one still runs is skipped, and skipped ticks
// are not replayed. A new term waits for the previous term's last tick to return. Errors and
// recovered panics of the function go to OnError and do not end leadership.
//
// # Stop
//
// Stop ends the lease loop, cancels the running tick, waits for it, then deletes the row
// (plans.ReleaseLeader) so another instance takes over at its next attempt.
package leader

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dagimg-dot/abay/internal/claimtimer"
	"github.com/dagimg-dot/abay/internal/pgdb"
	"github.com/dagimg-dot/abay/internal/plans"
	"github.com/dagimg-dot/abay/internal/schema"
)

// Defaults and bounds.
const (
	// DefaultLeaseTTL is the lease's lifetime when Config.LeaseTTL is zero (DESIGN D8).
	DefaultLeaseTTL = 5 * time.Second
	// MinLeaseTTL is the shortest lease. The renewal round trip must stay well below a third of
	// it; see RenewPeriod.
	MinLeaseTTL = time.Second
	// MinInterval is the shortest tick interval. There is no upper bound.
	MinInterval = time.Millisecond
)

// takeoverBeat is how long after the expiry the database reported a non-holder tries again, so its
// claim lands after job_now() has passed that expiry.
const takeoverBeat = 10 * time.Millisecond

// RenewPeriod is how often the holder renews a lease of ttl, and how often a non-holder tries to
// claim it: a third of ttl. A renewal that fails ends the term at once (see "Losing the lease"),
// but the row stays this holder's until the lease runs out, so its next claim, one RenewPeriod
// later, wins it back before another instance can take it over.
func RenewPeriod(ttl time.Duration) time.Duration { return ttl / 3 }

// SafetyMargin is how long before a lease of ttl runs out, on this process's clock, the holder
// gives it up when no renewal has been confirmed: a fifth of ttl (1s for the default 5s). It
// covers a late timer wake-up, a short pause of this process, and the time the running function
// needs to notice its cancelled context, before another instance can take the lease over.
func SafetyMargin(ttl time.Duration) time.Duration { return ttl / 5 }

// Errors.
var (
	// ErrLeaseLost is the default Config.LostCause.
	ErrLeaseLost = errors.New("leader: lease lost")
	// ErrStopped is returned by Start after Stop.
	ErrStopped = errors.New("leader: stopped")
)

// Ops passed to Config.OnError and Hooks.BeforeStatement.
const (
	OpClaim   = "claim"
	OpRelease = "release"
	OpTick    = "tick"
	OpLease   = "lease"
)

// PanicError is what OnError receives when the function panicked.
type PanicError struct {
	Value any
	Stack string
}

func (e *PanicError) Error() string { return fmt.Sprintf("leader: function panicked: %v", e.Value) }

// Hooks let tests observe and disturb the engine. All optional.
type Hooks struct {
	// BeforeStatement runs before each claim or release statement, with the statement's context
	// and op (OpClaim or OpRelease). A non-nil error is used as the statement's result and the
	// statement is not sent. It may block until ctx ends, which stands in for an unreachable
	// database.
	BeforeStatement func(ctx context.Context, op string) error
}

// Config configures a Leader.
type Config struct {
	// DB runs the claim and release statements, normally the client's pool. Required.
	DB pgdb.DB
	// Schema is the configured schema string. Required.
	Schema string
	// Clock is the time source of every timer and of the local lease deadline. nil is the system
	// clock, whose readings carry the monotonic clock.
	Clock claimtimer.Clock
	// Name names the lease. Required; the queue-name character rule applies.
	Name string
	// Interval is the tick interval. At least MinInterval.
	Interval time.Duration
	// LeaseTTL is the lease's lifetime. 0 is DefaultLeaseTTL; otherwise at least MinLeaseTTL.
	LeaseTTL time.Duration
	// Fn is the function run at each tick. Required.
	Fn func(ctx context.Context) error
	// OnError receives the function's errors and recovered panics (op OpTick, a *PanicError for a
	// panic), failed claims and releases (OpClaim, OpRelease) and the loss of a held lease
	// (OpLease, wrapping LostCause). nil drops them. Errors caused by Stop are not reported.
	OnError func(op string, err error)
	// LostCause is the cause a tick's context is cancelled with when the lease is lost. nil is
	// ErrLeaseLost.
	LostCause error
	// Hooks are for tests.
	Hooks Hooks
}

// Leader is one named lease and the function it runs. Create it with New, then Start and Stop it.
// Its methods are safe for concurrent use.
type Leader struct {
	db        pgdb.DB
	schema    string
	clock     claimtimer.Clock
	name      string
	interval  time.Duration
	ttl       time.Duration
	renew     time.Duration
	margin    time.Duration
	fn        func(ctx context.Context) error
	onError   func(op string, err error)
	lostCause error
	hooks     Hooks

	// holder identifies this Leader in the row; it stays the same across terms, so a holder that
	// stepped down after a failed renewal renews its own row at the next attempt.
	holder string

	leading atomic.Bool

	mu       sync.Mutex
	started  bool
	stopping bool
	cancel   context.CancelFunc
	loopDone chan struct{}
	stopDone chan struct{}
	stopErr  error
	// tickDone is closed when the latest term's tick loop has returned; nil before the first term.
	tickDone chan struct{}
	// termCancel cancels the running term, nil when not leading.
	termCancel context.CancelCauseFunc
}

// New validates cfg and returns a stopped Leader.
func New(cfg Config) (*Leader, error) {
	switch {
	case cfg.DB == nil:
		return nil, errors.New("leader: DB is required")
	case cfg.Fn == nil:
		return nil, errors.New("leader: Fn is required")
	case cfg.Interval < MinInterval:
		return nil, fmt.Errorf("leader: Interval must be at least %s, got %s", MinInterval, cfg.Interval)
	}
	if err := schema.ValidateName(cfg.Schema); err != nil {
		return nil, fmt.Errorf("leader: schema: %w", err)
	}
	if err := schema.ValidateQueueName(cfg.Name); err != nil {
		return nil, fmt.Errorf("leader: name: %w", err)
	}
	ttl := cfg.LeaseTTL
	if ttl == 0 {
		ttl = DefaultLeaseTTL
	}
	if ttl < MinLeaseTTL {
		return nil, fmt.Errorf("leader: LeaseTTL must be at least %s, got %s", MinLeaseTTL, ttl)
	}
	l := &Leader{
		db:        cfg.DB,
		schema:    cfg.Schema,
		clock:     cfg.Clock,
		name:      cfg.Name,
		interval:  cfg.Interval,
		ttl:       ttl,
		renew:     RenewPeriod(ttl),
		margin:    SafetyMargin(ttl),
		fn:        cfg.Fn,
		onError:   cfg.OnError,
		lostCause: cfg.LostCause,
		hooks:     cfg.Hooks,
		holder:    newUUID(),
	}
	if l.clock == nil {
		l.clock = claimtimer.System()
	}
	if l.lostCause == nil {
		l.lostCause = ErrLeaseLost
	}
	return l, nil
}

// Name returns the lease's name.
func (l *Leader) Name() string { return l.name }

// Holder returns the uuid this Leader writes into the row.
func (l *Leader) Holder() string { return l.holder }

// LeaseTTL returns the resolved lease lifetime.
func (l *Leader) LeaseTTL() time.Duration { return l.ttl }

// IsLeader reports whether this Leader holds the lease now, by its own reckoning.
func (l *Leader) IsLeader() bool { return l.leading.Load() }

// Start starts the lease loop, whose first claim is sent at once. Work lives until Stop or until
// ctx is done. Start on a started Leader does nothing; after Stop it returns ErrStopped.
func (l *Leader) Start(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.stopping {
		return ErrStopped
	}
	if l.started {
		return nil
	}
	rctx, cancel := context.WithCancel(ctx)
	l.started, l.cancel, l.loopDone = true, cancel, make(chan struct{})
	go l.run(rctx)
	return nil
}

// Stop ends the lease loop and the current term: the running tick's context is cancelled and
// waited for, then the row is deleted if this Leader still holds it. If ctx ends first, or the
// delete gets no answer within LeaseTTL, Stop returns the error without deleting the row, which
// then runs out on its own within LeaseTTL;
// a function that ignores its context keeps running until it returns. Stop is safe to call more
// than once; later calls wait for the first one.
func (l *Leader) Stop(ctx context.Context) error {
	l.mu.Lock()
	if l.stopping {
		done := l.stopDone
		l.mu.Unlock()
		select {
		case <-done:
			return l.stopErr
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	l.stopping = true
	l.stopDone = make(chan struct{})
	started, cancel, loopDone := l.started, l.cancel, l.loopDone
	l.mu.Unlock()

	err := l.stop(ctx, started, cancel, loopDone)
	l.stopErr = err
	close(l.stopDone)
	return err
}

func (l *Leader) stop(ctx context.Context, started bool, cancel context.CancelFunc, loopDone chan struct{}) error {
	if !started {
		return nil
	}
	cancel()
	select {
	case <-loopDone:
	case <-ctx.Done():
		return fmt.Errorf("leader %s: stop: %w", l.name, ctx.Err())
	}
	l.mu.Lock()
	tick := l.tickDone
	l.mu.Unlock()
	if tick != nil {
		select {
		case <-tick:
		case <-ctx.Done():
			return fmt.Errorf("leader %s: stop: the function is still running: %w", l.name, ctx.Err())
		}
	}
	// An unreleased row runs out on its own within LeaseTTL, so the release gets no longer than that:
	// Stop returns even when ctx never ends and the database does not answer.
	rctx, rcancel := context.WithTimeout(ctx, l.ttl)
	defer rcancel()
	if err := l.statement(rctx, OpRelease); err != nil {
		return fmt.Errorf("leader %s: release: %w", l.name, err)
	}
	return nil
}

// claimResult is the outcome of one claim statement.
type claimResult struct {
	held      bool
	remaining *float64 // milliseconds until the lease runs out, by job_now()
	err       error
}

// statement runs the claim or the release, behind the test hook.
func (l *Leader) statement(ctx context.Context, op string) error {
	_, err := l.exec(ctx, op)
	return err
}

func (l *Leader) exec(ctx context.Context, op string) (claimResult, error) {
	var r claimResult
	if h := l.hooks.BeforeStatement; h != nil {
		if err := h(ctx, op); err != nil {
			return r, err
		}
	}
	if op == OpRelease {
		_, err := l.db.Exec(ctx, plans.ReleaseLeader(l.schema), l.name, l.holder)
		return r, err
	}
	var expires *time.Time
	err := l.db.QueryRow(ctx, plans.ClaimLeader(l.schema), l.name, l.holder, float64(l.ttl)/float64(time.Millisecond)).
		Scan(&r.held, &expires, &r.remaining)
	return r, err
}

func (l *Leader) claim(ctx context.Context) claimResult {
	r, err := l.exec(ctx, OpClaim)
	r.err = err
	return r
}

func (l *Leader) report(op string, err error) {
	if l.onError == nil || err == nil {
		return
	}
	defer func() { _ = recover() }()
	l.onError(op, err)
}

// chanOf returns t's channel, or nil (which blocks forever) when there is no timer.
func chanOf(t claimtimer.ClockTimer) <-chan time.Time {
	if t == nil {
		return nil
	}
	return t.C()
}

func stopTimer(t claimtimer.ClockTimer) {
	if t != nil {
		t.Stop()
	}
}

// after returns a timer that fires once d has passed on the Leader's clock, or at once when d is
// not positive.
func (l *Leader) after(d time.Duration) claimtimer.ClockTimer {
	if d <= 0 {
		ch := make(chan time.Time, 1)
		ch <- l.clock.Now()
		return firedTimer(ch)
	}
	return l.clock.NewTimer(d)
}

// firedTimer is a timer that has already fired.
type firedTimer chan time.Time

func (t firedTimer) C() <-chan time.Time { return t }
func (t firedTimer) Stop() bool          { return false }

// run is the lease loop: it sends claims, keeps the local lease deadline, and starts and ends
// terms. It is the only goroutine that changes leadership.
func (l *Leader) run(ctx context.Context) {
	defer close(l.loopDone)

	var (
		attempt  = l.after(0)
		deadline claimtimer.ClockTimer
		results  chan claimResult
		cancelSt context.CancelFunc
		sentAt   time.Time
		// expired marks an in-flight claim cancelled because the lease ran out locally; its error
		// is part of the step-down already reported.
		expired bool
	)
	// stepDown ends the term, if any, and reports reason when there was one; it says whether
	// there was.
	stepDown := func(reason error) bool {
		stopTimer(deadline)
		deadline = nil
		if !l.endTerm(l.lostCause) {
			return false
		}
		if ctx.Err() == nil {
			l.report(OpLease, reason)
		}
		return true
	}
	defer func() {
		stopTimer(attempt)
		stopTimer(deadline)
		if cancelSt != nil {
			cancelSt()
			<-results
		}
		// Stopped: the term's context is already cancelled through ctx.
		l.endTerm(context.Canceled)
	}()

	for {
		select {
		case <-ctx.Done():
			return

		case <-chanOf(attempt):
			attempt = nil
			sentAt = l.clock.Now()
			// A claim never outlives a lease, so a hung connection cannot stall the loop.
			sctx, cancel := context.WithTimeout(ctx, l.ttl)
			cancelSt, expired = cancel, false
			results = make(chan claimResult, 1)
			go func(ch chan<- claimResult) { ch <- l.claim(sctx) }(results)

		case r := <-results:
			cancelSt()
			cancelSt, results = nil, nil
			now := l.clock.Now()
			switch {
			case r.err != nil:
				if ctx.Err() != nil {
					return
				}
				// While leading, the failed renewal is reported as the loss of the lease.
				if !stepDown(fmt.Errorf("leader %s: %w: the renewal failed: %w", l.name, l.lostCause, r.err)) && !expired {
					l.report(OpClaim, fmt.Errorf("leader %s: claim: %w", l.name, r.err))
				}
				attempt = l.after(l.renew)

			case r.held:
				end := sentAt.Add(l.ttl - l.margin)
				if !now.Before(end) {
					// Confirmed too late to rely on: try again at once.
					stepDown(fmt.Errorf("leader %s: %w: the renewal was confirmed only after the lease's local deadline", l.name, l.lostCause))
					attempt = l.after(0)
					break
				}
				stopTimer(deadline)
				deadline = l.after(end.Sub(now))
				if !l.leading.Load() {
					l.beginTerm(ctx, now)
				}
				attempt = l.after(sentAt.Add(l.renew).Sub(now))

			default:
				stepDown(fmt.Errorf("leader %s: %w: another instance holds it", l.name, l.lostCause))
				wait := l.renew
				if r.remaining != nil && *r.remaining >= 0 {
					if until := time.Duration(*r.remaining*float64(time.Millisecond)) + takeoverBeat; until < wait {
						wait = until
					}
				}
				attempt = l.after(wait)
			}

		case <-chanOf(deadline):
			deadline = nil
			stepDown(fmt.Errorf("leader %s: %w: no renewal was confirmed within %s of the last claim", l.name, l.lostCause, l.ttl-l.margin))
			if cancelSt != nil {
				expired = true
				cancelSt()
			}
		}
	}
}

// beginTerm starts ticking on a grid from now. The new term's tick loop first waits for the
// previous term's to return, so the function never runs twice at once in this process.
func (l *Leader) beginTerm(ctx context.Context, now time.Time) {
	tctx, cancel := context.WithCancelCause(ctx)
	done := make(chan struct{})
	l.mu.Lock()
	prev := l.tickDone
	l.tickDone, l.termCancel = done, cancel
	l.mu.Unlock()
	l.leading.Store(true)
	go l.ticks(tctx, now, prev, done)
}

// endTerm cancels the running term, if any, with cause, and reports whether there was one.
func (l *Leader) endTerm(cause error) bool {
	l.mu.Lock()
	cancel := l.termCancel
	l.termCancel = nil
	l.mu.Unlock()
	if cancel == nil {
		return false
	}
	l.leading.Store(false)
	cancel(cause)
	return true
}

// ticks runs the function at origin and at every Interval after it until ctx ends. A tick due while
// the function runs is skipped.
func (l *Leader) ticks(ctx context.Context, origin time.Time, prev <-chan struct{}, done chan struct{}) {
	defer close(done)
	next := origin
	if prev != nil {
		select {
		case <-prev:
		case <-ctx.Done():
			return
		}
		if now := l.clock.Now(); now.After(origin) {
			next = l.nextOnGrid(origin, now)
		}
	}
	for {
		if wait := next.Sub(l.clock.Now()); wait > 0 {
			t := l.clock.NewTimer(wait)
			select {
			case <-ctx.Done():
				t.Stop()
				return
			case <-t.C():
			}
		}
		if ctx.Err() != nil {
			return
		}
		l.tick(ctx)
		next = l.nextOnGrid(origin, l.clock.Now())
	}
}

// nextOnGrid returns the first grid point strictly after now.
func (l *Leader) nextOnGrid(origin, now time.Time) time.Time {
	k := now.Sub(origin)/l.interval + 1
	return origin.Add(k * l.interval)
}

// tick runs the function once. Its error or panic goes to OnError, except an error the term's own
// cancellation caused.
func (l *Leader) tick(ctx context.Context) {
	defer func() {
		if v := recover(); v != nil {
			l.report(OpTick, &PanicError{Value: v, Stack: string(debug.Stack())})
		}
	}()
	err := l.fn(ctx)
	if err == nil {
		return
	}
	if ctx.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.Cause(ctx))) {
		return
	}
	l.report(OpTick, err)
}

// newUUID returns a random version 4 uuid.
func newUUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	h := hex.EncodeToString(b[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}
