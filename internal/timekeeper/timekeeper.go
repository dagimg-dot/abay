package timekeeper

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dagimg-dot/abay/internal/claimtimer"
	"github.com/dagimg-dot/abay/internal/pgdb"
	"github.com/dagimg-dot/abay/internal/plans"
	"github.com/dagimg-dot/abay/internal/schema"
)

// Defaults and bounds of the timekeeper's intervals, pg-boss cronMonitorIntervalSeconds and
// clockMonitorIntervalSeconds (attorney.ts:928-936).
const (
	DefaultCronInterval         = 30 * time.Second
	MinCronInterval             = time.Second
	MaxCronInterval             = 45 * time.Second
	DefaultClockMonitorInterval = 10 * time.Minute
	MinClockMonitorInterval     = time.Second
	MaxClockMonitorInterval     = 10 * time.Minute
)

// SkewThreshold is the clock skew at or above which a clock_skew warning is reported
// (timekeeper.ts:751).
const SkewThreshold = 60 * time.Second

// Warning kinds passed to Config.OnWarning, pg-boss WARNING_TYPES (timekeeper.ts:32-35).
const (
	WarningClockSkew       = "clock_skew"
	WarningInvalidSchedule = "invalid_schedule"
)

// clockSkewMessage is pg-boss's WARNINGS.CLOCK_SKEW message (timekeeper.ts:27-29).
const clockSkewMessage = "Warning: Clock skew between this instance and the database server. This will not break scheduling, but is emitted any time the skew exceeds 60 seconds."

// Config configures a Timekeeper.
type Config struct {
	// DB runs the timekeeper's statements, normally the client's pool. Required.
	DB pgdb.DB
	// Schema is the configured schema string. It must pass schema.ValidateName. Required.
	Schema string
	// Clock is the time source of every timer and of database time (Clock.Now plus measured
	// skew). nil is the system clock.
	Clock claimtimer.Clock
	// CronInterval is how often an instance tries the cron claim, and how long a won claim's lease
	// lasts. 0 is DefaultCronInterval; otherwise a whole number of seconds from 1s to 45s.
	CronInterval time.Duration
	// ClockMonitorInterval is how often clock skew is measured. 0 is DefaultClockMonitorInterval;
	// otherwise 1s to 10m.
	ClockMonitorInterval time.Duration
	// OnError receives errors from background work: a failed claim, pass, tick or skew check, or a
	// last job id that could not be recorded. nil drops them.
	OnError func(error)
	// OnWarning receives warnings: kind is WarningClockSkew or WarningInvalidSchedule, data carries
	// pg-boss's keys ({seconds, direction}, or {queue, key, cron, timezone}). nil drops them.
	OnWarning func(kind, msg string, data map[string]any)
	// Wake is called with a queue's name after a statement created jobs in it that can run now, so
	// the root package can wake local workers. nil does nothing.
	Wake func(queue string)
}

// Timekeeper runs abay's scheduler: the cron claim, the pass that sends due schedules, the
// per-second tick and the interval ticks of a lease holder, and the clock skew monitor. Create it
// with New, then Start and Stop it. Its methods are safe for concurrent use.
type Timekeeper struct {
	db            pgdb.DB
	schema        string
	clock         claimtimer.Clock
	interval      time.Duration
	clockInterval time.Duration
	onError       func(error)
	onWarning     func(kind, msg string, data map[string]any)
	wake          func(queue string)

	// lifeMu serializes Start and Stop; run is the running lifetime. live mirrors run for the
	// background work, which must not take lifeMu: Stop holds it while it waits for that work.
	lifeMu sync.Mutex
	run    *lifetime
	live   atomic.Pointer[lifetime]

	// loadMu serializes every read of schedules that replaces cache entries (a pass's read, a
	// reload, a re-read after a send matched nothing) together with its swap, so an older read
	// never replaces a newer one: a removed schedule cannot come back, and a changed one cannot
	// revert. It is never held while sending.
	loadMu sync.Mutex
	// reloadCh holds a pending request to reload the schedules (Reload).
	reloadCh chan struct{}

	mu sync.Mutex // guards everything below
	// pending are the invalid_schedule warnings cache found while loadMu was held. They are emitted
	// once it is released (emitPending), so a warning hook or a warning write that blocks never
	// holds loadMu.
	pending []pendingWarning
	// skew is database time minus this instance's clock, as last measured (pg-boss clockSkew).
	skew time.Duration
	// busy counts passes, ticks and skew checks in flight, the claim at Start from before its
	// goroutine runs.
	busy int
	// leaseUntil is when the cron claim this instance last won runs out, on this instance's clock.
	leaseUntil time.Time
	// tickOrigin is the start of the one-second grid the per-second tick runs on.
	tickOrigin time.Time
	// secondCache and everyCache are the schedules a lease evaluates between passes.
	secondCache []*entry
	everyCache  []*entry
	// secondLoop and everyLoops are the lease's running tick loops.
	secondLoop bool
	everyLoops map[time.Duration]bool
	// hints maps a schedule to the cursor value this instance's own last successful statement moved
	// it to (pg-boss cursorHint).
	hints map[ref]time.Time
	// warned holds the broken rows already reported, rebuilt every pass from the rows still broken
	// (pg-boss warnedSchedules).
	warned map[string]bool
	// sendWarned holds the schedules whose send failed and was reported, until one succeeds
	// (pg-boss sendWarned).
	sendWarned map[ref]bool
}

// lifetime is one Start-to-Stop run.
type lifetime struct {
	ctx    context.Context
	cancel context.CancelFunc
	claim  *claimtimer.Timer
	wg     sync.WaitGroup
}

// ref names a schedule.
type ref struct{ name, key string }

// New validates cfg and returns a stopped Timekeeper.
func New(cfg Config) (*Timekeeper, error) {
	if cfg.DB == nil {
		return nil, errors.New("timekeeper: DB is required")
	}
	if err := schema.ValidateName(cfg.Schema); err != nil {
		return nil, fmt.Errorf("timekeeper: schema: %w", err)
	}
	tk := &Timekeeper{
		db:            cfg.DB,
		schema:        cfg.Schema,
		clock:         cfg.Clock,
		interval:      cfg.CronInterval,
		clockInterval: cfg.ClockMonitorInterval,
		onError:       cfg.OnError,
		onWarning:     cfg.OnWarning,
		wake:          cfg.Wake,
		everyLoops:    map[time.Duration]bool{},
		reloadCh:      make(chan struct{}, 1),
		hints:         map[ref]time.Time{},
		warned:        map[string]bool{},
		sendWarned:    map[ref]bool{},
	}
	if tk.clock == nil {
		tk.clock = claimtimer.System()
	}
	if tk.interval == 0 {
		tk.interval = DefaultCronInterval
	}
	if tk.interval < MinCronInterval || tk.interval > MaxCronInterval || tk.interval%time.Second != 0 {
		return nil, fmt.Errorf("timekeeper: CronInterval must be a whole number of seconds between %s and %s, got %s", MinCronInterval, MaxCronInterval, tk.interval)
	}
	if tk.clockInterval == 0 {
		tk.clockInterval = DefaultClockMonitorInterval
	}
	if tk.clockInterval < MinClockMonitorInterval || tk.clockInterval > MaxClockMonitorInterval {
		return nil, fmt.Errorf("timekeeper: ClockMonitorInterval must be between %s and %s, got %s", MinClockMonitorInterval, MaxClockMonitorInterval, tk.clockInterval)
	}
	return tk, nil
}

// CronInterval returns the resolved cron interval.
func (tk *Timekeeper) CronInterval() time.Duration { return tk.interval }

// Start measures clock skew, then starts the cron claim timer, whose first attempt runs at once
// (timekeeper.ts:581-608), and the clock skew monitor. Background work lives until Stop or until
// ctx is done. Start on a running Timekeeper does nothing. A failed skew measurement is reported
// through OnError and does not fail Start, as in pg-boss.
func (tk *Timekeeper) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	tk.lifeMu.Lock()
	defer tk.lifeMu.Unlock()
	if tk.run != nil {
		return nil
	}

	rctx, cancel := context.WithCancel(ctx)
	r := &lifetime{ctx: rctx, cancel: cancel}

	tk.mu.Lock()
	// A restart re-surfaces a row nobody has fixed yet (timekeeper.ts:589-592).
	tk.warned = map[string]bool{}
	tk.sendWarned = map[ref]bool{}
	tk.hints = map[ref]time.Time{}
	tk.secondCache, tk.everyCache = nil, nil
	tk.leaseUntil = time.Time{}
	tk.mu.Unlock()

	tk.checkSkew(rctx)

	tk.mu.Lock()
	tk.tickOrigin = tk.clock.Now()
	tk.mu.Unlock()

	// The claim at Start counts as busy from here, not from when its goroutine reaches onCron.
	// The claim timer arms its first timed attempt before it launches that goroutine, so without
	// this an instance would read as idle before its first claim had run. The first callback is
	// always that claim: the timer calls it once at Start and never overlaps calls.
	var atStart atomic.Bool
	atStart.Store(true)
	tk.enter()
	r.claim = claimtimer.New(tk.clock, tk.interval, func(ctx context.Context, t *claimtimer.Timer) error {
		if atStart.CompareAndSwap(true, false) {
			defer tk.leave()
		}
		return tk.onCron(ctx, t, r)
	}, claimtimer.Options{OnError: tk.reportError, RunAtStart: true})
	tk.run = r
	tk.live.Store(r)
	r.claim.Start(rctx)

	r.wg.Add(2)
	go tk.skewLoop(r)
	go tk.reloadLoop(r)
	return nil
}

// Reload asks the running Timekeeper to read its schedules again now, because one was stored,
// changed or removed. It returns at once; the read runs in the background, and only when this
// instance holds the lease. Requests made while a read is pending are folded into it. Reload on a
// stopped Timekeeper does nothing. It is a hint: without it the change is read at the next claim.
func (tk *Timekeeper) Reload() {
	if tk.current() == nil {
		return
	}
	select {
	case tk.reloadCh <- struct{}{}:
	default:
	}
}

// reloadLoop serves Reload requests until the lifetime ends.
func (tk *Timekeeper) reloadLoop(r *lifetime) {
	defer r.wg.Done()
	for {
		select {
		case <-r.ctx.Done():
			return
		case <-tk.reloadCh:
		}
		tk.reload(r)
	}
}

// Stop stops the claim timer, the skew monitor and the lease's ticks, cancels the context of a
// pass or tick in flight and waits for it to return. It is safe to call more than once.
func (tk *Timekeeper) Stop() {
	tk.lifeMu.Lock()
	defer tk.lifeMu.Unlock()
	r := tk.run
	if r == nil {
		return
	}
	r.cancel()
	r.claim.Stop()
	r.wg.Wait()
	tk.run = nil
	tk.live.Store(nil)

	tk.mu.Lock()
	tk.secondLoop = false
	tk.everyLoops = map[time.Duration]bool{}
	tk.secondCache, tk.everyCache = nil, nil
	tk.leaseUntil = time.Time{}
	tk.mu.Unlock()
}

// Cached returns how many second-precision and interval schedules the lease evaluates between
// passes. Zero when this instance does not hold the lease or has none.
func (tk *Timekeeper) Cached() int {
	tk.mu.Lock()
	defer tk.mu.Unlock()
	return len(tk.secondCache) + len(tk.everyCache)
}

// current returns the running lifetime, or nil. It does not take lifeMu.
func (tk *Timekeeper) current() *lifetime {
	return tk.live.Load()
}

// enter and leave bracket a pass, tick or skew check.
func (tk *Timekeeper) enter() {
	tk.mu.Lock()
	tk.busy++
	tk.mu.Unlock()
}

func (tk *Timekeeper) leave() {
	tk.mu.Lock()
	tk.busy--
	tk.mu.Unlock()
}

// dbNow is database time as this instance reads it: its clock plus the measured skew, truncated to
// the microsecond resolution of a timestamptz (timekeeper.ts:566-568).
func (tk *Timekeeper) dbNow() time.Time {
	tk.mu.Lock()
	skew := tk.skew
	tk.mu.Unlock()
	return tk.clock.Now().Add(skew).UTC().Truncate(time.Microsecond)
}

func (tk *Timekeeper) reportError(err error) {
	if tk.onError == nil || err == nil {
		return
	}
	// Work cut short by Stop, or by the cancellation of Start's context, is not a failure.
	if r := tk.live.Load(); r != nil && r.ctx.Err() != nil {
		return
	}
	defer func() { _ = recover() }()
	tk.onError(err)
}

// pendingWarning is one warning held until loadMu is released.
type pendingWarning struct {
	kind, msg string
	data      map[string]any
}

// deferWarn queues a warning for emitPending.
func (tk *Timekeeper) deferWarn(kind, msg string, data map[string]any) {
	tk.mu.Lock()
	tk.pending = append(tk.pending, pendingWarning{kind, msg, data})
	tk.mu.Unlock()
}

// emitPending emits the queued warnings. Callers run it after releasing loadMu.
func (tk *Timekeeper) emitPending() {
	tk.mu.Lock()
	pending := tk.pending
	tk.pending = nil
	tk.mu.Unlock()
	for _, w := range pending {
		tk.warn(w.kind, w.msg, w.data)
	}
}

func (tk *Timekeeper) warn(kind, msg string, data map[string]any) {
	if tk.onWarning == nil {
		return
	}
	defer func() { _ = recover() }()
	tk.onWarning(kind, msg, data)
}

func (tk *Timekeeper) callWake(queue string) {
	if tk.wake == nil {
		return
	}
	defer func() { _ = recover() }()
	tk.wake(queue)
}

// ---------------------------------------------------------------------------------------------
// Clock skew (timekeeper.ts:712-766)

// skewLoop measures skew every ClockMonitorInterval, chained so a slow check delays the next one.
func (tk *Timekeeper) skewLoop(r *lifetime) {
	defer r.wg.Done()
	for {
		t := tk.clock.NewTimer(tk.clockInterval)
		select {
		case <-r.ctx.Done():
			t.Stop()
			return
		case <-t.C():
		}
		tk.checkSkew(r.ctx)
	}
}

// checkSkew reads job_now() and stores database time minus this instance's clock. A skew of
// SkewThreshold or more is reported as a clock_skew warning with {seconds, direction}, where
// direction describes this instance's clock. On error the previous skew is kept.
func (tk *Timekeeper) checkSkew(ctx context.Context) {
	tk.enter()
	defer tk.leave()
	var dbMs float64
	if err := tk.db.QueryRow(ctx, plans.GetTime(tk.schema)).Scan(&dbMs); err != nil {
		if ctx.Err() == nil {
			tk.reportError(fmt.Errorf("timekeeper: clock skew check: %w", err))
		}
		return
	}
	local := tk.clock.Now()
	skew := time.Duration(int64(dbMs)-local.UnixMilli()) * time.Millisecond
	if skew >= SkewThreshold || skew <= -SkewThreshold {
		direction := "faster"
		if skew > 0 {
			direction = "slower"
		}
		tk.warn(WarningClockSkew, clockSkewMessage, map[string]any{"seconds": math.Abs(skew.Seconds()), "direction": direction})
	}
	tk.mu.Lock()
	tk.skew = skew
	tk.mu.Unlock()
}

// ---------------------------------------------------------------------------------------------
// Lease ticks (timekeeper.ts:637-699, and DESIGN D8 for intervals)

// leaseActive reports, under tk.mu, whether this instance's lease still runs.
func (tk *Timekeeper) leaseActiveLocked() bool {
	return tk.clock.Now().Before(tk.leaseUntil)
}

// armLease starts the per-second tick when second-precision schedules are cached, and one tick
// loop per distinct interval of the cached interval schedules, unless they already run. A loop
// lets itself lapse once the lease has run out or nothing it evaluates is cached, so an instance
// that does not hold the claim does not wake on a sub-minute grid.
func (tk *Timekeeper) armLease(r *lifetime) {
	tk.mu.Lock()
	defer tk.mu.Unlock()
	if r.ctx.Err() != nil {
		return
	}
	if len(tk.secondCache) > 0 && !tk.secondLoop {
		tk.secondLoop = true
		r.wg.Add(1)
		go tk.secondTicks(r)
	}
	for _, e := range tk.everyCache {
		if !tk.everyLoops[e.every] {
			tk.everyLoops[e.every] = true
			r.wg.Add(1)
			go tk.everyTicks(r, e.every)
		}
	}
}

// secondTicks runs onSecond on a one-second grid measured from Start while the lease lasts and
// second-precision schedules are cached (scheduleSecondTick, timekeeper.ts:642-656).
func (tk *Timekeeper) secondTicks(r *lifetime) {
	defer r.wg.Done()
	for {
		tk.mu.Lock()
		origin := tk.tickOrigin
		tk.mu.Unlock()
		elapsed := tk.clock.Now().Sub(origin)
		wait := time.Second - elapsed%time.Second
		t := tk.clock.NewTimer(wait)
		select {
		case <-r.ctx.Done():
			t.Stop()
			tk.mu.Lock()
			tk.secondLoop = false
			tk.mu.Unlock()
			return
		case <-t.C():
		}
		tk.onSecond(r.ctx)
		tk.mu.Lock()
		if !tk.leaseActiveLocked() || len(tk.secondCache) == 0 || r.ctx.Err() != nil {
			tk.secondLoop = false
			tk.mu.Unlock()
			return
		}
		tk.mu.Unlock()
	}
}

// everyTicks runs onEvery at each occurrence of an interval, on the epoch-aligned grid in database
// time, while the lease lasts and a schedule with that interval is cached.
func (tk *Timekeeper) everyTicks(r *lifetime, every time.Duration) {
	defer r.wg.Done()
	stop := func() {
		tk.mu.Lock()
		delete(tk.everyLoops, every)
		tk.mu.Unlock()
	}
	for {
		next := EveryNext(tk.dbNow(), every)
		for {
			wait := next.Sub(tk.dbNow())
			if wait <= 0 {
				break
			}
			t := tk.clock.NewTimer(wait)
			select {
			case <-r.ctx.Done():
				t.Stop()
				stop()
				return
			case <-t.C():
			}
		}
		tk.onEvery(r.ctx, every)
		tk.mu.Lock()
		keep := tk.leaseActiveLocked() && r.ctx.Err() == nil
		if keep {
			keep = false
			for _, e := range tk.everyCache {
				if e.every == every {
					keep = true
					break
				}
			}
		}
		if !keep {
			delete(tk.everyLoops, every)
			tk.mu.Unlock()
			return
		}
		tk.mu.Unlock()
	}
}
