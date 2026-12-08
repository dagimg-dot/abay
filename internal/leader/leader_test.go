package leader

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dagimg-dot/abay/internal/claimtimer/clocktest"
	"github.com/dagimg-dot/abay/internal/schema"
	"github.com/dagimg-dot/abay/internal/testdb"
)

var bg = context.Background()

// env is an installed schema on its own pool.
type env struct {
	pool   *pgxpool.Pool
	schema string
}

func newEnv(t *testing.T) env {
	t.Helper()
	pool := testdb.Pool(t, 4)
	s := testdb.Schema(t)
	if _, err := schema.Install(bg, pool, s, true); err != nil {
		t.Fatalf("install: %v", err)
	}
	return env{pool, s}
}

// errs records what OnError receives.
type errs struct {
	mu  sync.Mutex
	ops []string
	all []error
}

func (e *errs) on(op string, err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.ops = append(e.ops, op)
	e.all = append(e.all, err)
}

func (e *errs) of(op string) []error {
	e.mu.Lock()
	defer e.mu.Unlock()
	var out []error
	for i, o := range e.ops {
		if o == op {
			out = append(out, e.all[i])
		}
	}
	return out
}

// eventually bounds a wait for an outcome that must come. A passing test returns as soon as it
// comes; the bound is long so that a slow, shared runner does not fail a test that is only slow.
const eventually = 30 * time.Second

func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// pendingAt waits until a timer due at due is pending on clock.
func pendingAt(t *testing.T, clock *clocktest.Clock, due time.Time) {
	t.Helper()
	waitFor(t, eventually, "a timer due at +"+due.String(), func() bool {
		return slices.ContainsFunc(clock.Pending(), due.Equal)
	})
}

func newLeader(t *testing.T, cfg Config) *Leader {
	t.Helper()
	l, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(bg, 10*time.Second)
		defer cancel()
		_ = l.Stop(ctx)
	})
	return l
}

func rowHolder(t *testing.T, e env, name string) string {
	t.Helper()
	var h *string
	err := e.pool.QueryRow(bg, `SELECT (SELECT holder::text FROM `+e.schema+`.leader WHERE name = $1)`, name).Scan(&h)
	if err != nil {
		t.Fatal(err)
	}
	if h == nil {
		return ""
	}
	return *h
}

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// The holder renews every TTL/3 counted from when each claim was sent, and keeps a local deadline
// at TTL - SafetyMargin after the last confirmed claim.
func TestRenewalSchedule(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	clock := clocktest.New(t0)
	var mu sync.Mutex
	var claims []time.Duration
	var ticks atomic.Int32
	const ttl = 3 * time.Second // renew 1s, margin 600ms
	l := newLeader(t, Config{
		DB: e.pool, Schema: e.schema, Clock: clock, Name: "renew", Interval: time.Hour, LeaseTTL: ttl,
		Fn: func(context.Context) error { ticks.Add(1); return nil },
		Hooks: Hooks{BeforeStatement: func(_ context.Context, op string) error {
			if op == OpClaim {
				mu.Lock()
				claims = append(claims, clock.Now().Sub(t0))
				mu.Unlock()
			}
			return nil
		}},
	})
	if err := l.Start(bg); err != nil {
		t.Fatal(err)
	}
	pendingAt(t, clock, t0.Add(time.Second))           // next renewal
	pendingAt(t, clock, t0.Add(2400*time.Millisecond)) // local deadline
	if !l.IsLeader() {
		t.Fatal("not leading after the first claim")
	}
	if got := rowHolder(t, e, "renew"); got != l.Holder() {
		t.Fatalf("row holder = %q, want %q", got, l.Holder())
	}
	waitFor(t, eventually, "the first tick", func() bool { return ticks.Load() == 1 })

	for i := 1; i <= 3; i++ {
		clock.Advance(time.Second)
		pendingAt(t, clock, t0.Add(time.Duration(i+1)*time.Second))
		pendingAt(t, clock, t0.Add(time.Duration(i)*time.Second+2400*time.Millisecond))
		if slices.ContainsFunc(clock.Pending(), t0.Add(time.Duration(i-1)*time.Second+2400*time.Millisecond).Equal) {
			t.Fatalf("renewal %d left the previous deadline armed", i)
		}
	}
	mu.Lock()
	got := slices.Clone(claims)
	mu.Unlock()
	if want := []time.Duration{0, time.Second, 2 * time.Second, 3 * time.Second}; !slices.Equal(got, want) {
		t.Fatalf("claims sent at %v, want %v", got, want)
	}
	if !l.IsLeader() || ticks.Load() != 1 {
		t.Fatalf("after renewals: leading %v, ticks %d; want true, 1", l.IsLeader(), ticks.Load())
	}
}

// A holder whose renewal hangs (the database is unreachable) steps down at TTL - SafetyMargin after
// its last confirmed claim, by its own clock: the running tick's context is cancelled with the lost
// cause, ticking stops, and the loss is reported. Once the database answers again it wins its own
// row back and ticks again.
func TestLocalExpiryStepDown(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	clock := clocktest.New(t0)
	rec := &errs{}
	var outage atomic.Bool
	var ticks atomic.Int32
	causes := make(chan error, 4)
	lost := errors.New("test: lost")
	l := newLeader(t, Config{
		DB: e.pool, Schema: e.schema, Clock: clock, Name: "outage", Interval: time.Hour, LeaseTTL: 3 * time.Second,
		LostCause: lost,
		OnError:   rec.on,
		Fn: func(ctx context.Context) error {
			ticks.Add(1)
			<-ctx.Done()
			causes <- context.Cause(ctx)
			return ctx.Err()
		},
		Hooks: Hooks{BeforeStatement: func(ctx context.Context, op string) error {
			if op == OpClaim && outage.Load() {
				<-ctx.Done()
				return ctx.Err()
			}
			return nil
		}},
	})
	if err := l.Start(bg); err != nil {
		t.Fatal(err)
	}
	pendingAt(t, clock, t0.Add(time.Second))
	waitFor(t, eventually, "the first tick", func() bool { return ticks.Load() == 1 })

	outage.Store(true)
	clock.Advance(time.Second) // the renewal is sent and hangs
	clock.Advance(1400*time.Millisecond - time.Millisecond)
	time.Sleep(20 * time.Millisecond)
	if !l.IsLeader() {
		t.Fatal("stepped down before the local deadline")
	}
	clock.Advance(time.Millisecond) // t0 + 2.4s = TTL - margin after the claim sent at t0
	waitFor(t, eventually, "the step-down", func() bool { return !l.IsLeader() })
	select {
	case cause := <-causes:
		if !errors.Is(cause, lost) {
			t.Fatalf("tick cancelled with %v, want the lost cause", cause)
		}
	case <-time.After(eventually):
		t.Fatal("the running tick was not cancelled")
	}
	waitFor(t, eventually, "the loss reported", func() bool { return len(rec.of(OpLease)) == 1 })
	if err := rec.of(OpLease)[0]; !errors.Is(err, lost) {
		t.Fatalf("reported loss %v does not wrap the lost cause", err)
	}
	if n := len(rec.of(OpClaim)); n != 0 {
		t.Fatalf("the cancelled renewal was reported too: %v", rec.of(OpClaim))
	}

	// The cancelled renewal schedules the next attempt one renewal period later.
	pendingAt(t, clock, t0.Add(2400*time.Millisecond+time.Second))
	outage.Store(false)
	clock.Advance(time.Second)
	waitFor(t, eventually, "leadership won back", l.IsLeader)
	waitFor(t, eventually, "a tick of the new term", func() bool { return ticks.Load() == 2 })
}

// Ticks run on a grid from the moment the lease was won; a tick that comes due while the function
// runs is skipped, not replayed, and the next one runs at the next grid point.
func TestTickGrid(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	clock := clocktest.New(t0)
	called := make(chan time.Duration, 8)
	release := make(chan struct{})
	var running, overlap atomic.Int32
	const step = 100 * time.Millisecond
	l := newLeader(t, Config{
		DB: e.pool, Schema: e.schema, Clock: clock, Name: "grid", Interval: step, LeaseTTL: time.Minute,
		Fn: func(ctx context.Context) error {
			if running.Add(1) > 1 {
				overlap.Add(1)
			}
			defer running.Add(-1)
			called <- clock.Now().Sub(t0)
			select {
			case <-release:
			case <-ctx.Done():
			}
			return nil
		},
	})
	if err := l.Start(bg); err != nil {
		t.Fatal(err)
	}
	next := func(want time.Duration) {
		t.Helper()
		select {
		case got := <-called:
			if got != want {
				t.Fatalf("tick at +%s, want +%s", got, want)
			}
		case <-time.After(eventually):
			t.Fatalf("no tick at +%s", want)
		}
	}
	next(0) // at once when the lease is won
	release <- struct{}{}
	pendingAt(t, clock, t0.Add(step))
	clock.Advance(step)
	next(step)
	// Three more grid points pass while the function runs.
	clock.Advance(350 * time.Millisecond)
	release <- struct{}{}
	pendingAt(t, clock, t0.Add(5*step))
	for _, p := range clock.Pending() {
		if p.Before(t0.Add(5 * step)) {
			t.Fatalf("a skipped tick is still pending at +%s", p.Sub(t0))
		}
	}
	clock.Advance(50 * time.Millisecond)
	next(5 * step)
	release <- struct{}{}
	pendingAt(t, clock, t0.Add(6*step))
	select {
	case got := <-called:
		t.Fatalf("unexpected tick at +%s", got)
	default:
	}
	if overlap.Load() != 0 {
		t.Fatal("ticks overlapped")
	}
}

// Errors and panics of the function are reported and ticking goes on.
func TestFunctionErrorsAndPanics(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	rec := &errs{}
	boom := errors.New("boom")
	var n atomic.Int32
	l := newLeader(t, Config{
		DB: e.pool, Schema: e.schema, Name: "faulty", Interval: 10 * time.Millisecond, LeaseTTL: 3 * time.Second,
		OnError: rec.on,
		Fn: func(context.Context) error {
			switch n.Add(1) % 3 {
			case 1:
				return boom
			case 2:
				panic("kaboom")
			}
			return nil
		},
	})
	if err := l.Start(bg); err != nil {
		t.Fatal(err)
	}
	waitFor(t, eventually, "nine ticks", func() bool { return n.Load() >= 9 })
	if !l.IsLeader() {
		t.Fatal("an error or panic ended leadership")
	}
	var sawErr, sawPanic bool
	for _, err := range rec.of(OpTick) {
		var pe *PanicError
		switch {
		case errors.Is(err, boom):
			sawErr = true
		case errors.As(err, &pe) && pe.Value == "kaboom" && strings.Contains(pe.Stack, "leader"):
			sawPanic = true
		}
	}
	if !sawErr || !sawPanic {
		t.Fatalf("OnError got error %v, panic %v: %v", sawErr, sawPanic, rec.of(OpTick))
	}
	if other := rec.of(OpLease); len(other) != 0 {
		t.Fatalf("leadership reported lost: %v", other)
	}
}

// leaderGoroutines lists goroutines running engine code.
func leaderGoroutines() []string {
	buf := make([]byte, 1<<20)
	buf = buf[:runtime.Stack(buf, true)]
	var out []string
	for _, g := range strings.Split(string(buf), "\n\n") {
		if strings.Contains(g, "leader.(*Leader)") && !strings.Contains(g, "leaderGoroutines") {
			out = append(out, g)
		}
	}
	return out
}

// Two Leaders on one name: one leads. A clean Stop deletes the row, so the other takes over at its
// next attempt, within one renewal period rather than when the lease runs out, and the stopped one
// leaves no goroutine. Not parallel, for the goroutine check.
func TestStopHandsOver(t *testing.T) {
	e := newEnv(t)
	const ttl = 3 * time.Second // renew 1s
	var active, maxActive atomic.Int32
	fn := func(ctx context.Context) error {
		n := active.Add(1)
		defer active.Add(-1)
		for {
			m := maxActive.Load()
			if n <= m || maxActive.CompareAndSwap(m, n) {
				break
			}
		}
		select {
		case <-time.After(5 * time.Millisecond):
		case <-ctx.Done():
		}
		return nil
	}
	a := newLeader(t, Config{DB: e.pool, Schema: e.schema, Name: "pair", Interval: 20 * time.Millisecond, LeaseTTL: ttl, Fn: fn})
	b := newLeader(t, Config{DB: e.pool, Schema: e.schema, Name: "pair", Interval: 20 * time.Millisecond, LeaseTTL: ttl, Fn: fn})
	if err := a.Start(bg); err != nil {
		t.Fatal(err)
	}
	waitFor(t, eventually, "a leading", a.IsLeader)
	if err := b.Start(bg); err != nil {
		t.Fatal(err)
	}
	time.Sleep(RenewPeriod(ttl) + 400*time.Millisecond) // past a renewal and a refused attempt of b
	if b.IsLeader() {
		t.Fatal("both lead")
	}

	stopped := time.Now()
	if err := a.Stop(bg); err != nil {
		t.Fatal(err)
	}
	if got := rowHolder(t, e, "pair"); got == a.Holder() {
		t.Fatal("Stop left the row in place")
	}
	waitFor(t, eventually, "b leading", b.IsLeader)
	took := time.Since(stopped)
	t.Logf("handover %s after Stop, renewal period %s", took, RenewPeriod(ttl))
	// a renewed at most one renewal period before it stopped, so a lease left to run out would pass
	// to b no sooner than ttl minus that period after the Stop. The release must beat that.
	if limit := ttl - RenewPeriod(ttl); took >= limit {
		t.Fatalf("handover took %s, want under %s: b must not wait for the lease to run out", took, limit)
	}
	if err := b.Stop(bg); err != nil {
		t.Fatal(err)
	}
	if got := rowHolder(t, e, "pair"); got != "" {
		t.Fatalf("row still held by %s after both stopped", got)
	}
	if m := maxActive.Load(); m != 1 {
		t.Fatalf("at most %d functions ran at once, want 1", m)
	}
	if err := a.Start(bg); !errors.Is(err, ErrStopped) {
		t.Fatalf("Start after Stop = %v, want ErrStopped", err)
	}
	deadline := time.Now().Add(eventually)
	for left := leaderGoroutines(); len(left) != 0; left = leaderGoroutines() {
		if time.Now().After(deadline) {
			t.Fatalf("%d goroutines left after Stop:\n%s", len(left), strings.Join(left, "\n\n"))
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// Stop with a context that never ends still returns when the release cannot reach the database:
// the release is given at most LeaseTTL, after which the row runs out on its own.
func TestStopReleaseBounded(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	const ttl = 3 * time.Second
	var unreachable atomic.Bool
	l := newLeader(t, Config{
		DB: e.pool, Schema: e.schema, Name: "unreachable", Interval: time.Hour, LeaseTTL: ttl,
		Fn: func(context.Context) error { return nil },
		Hooks: Hooks{BeforeStatement: func(ctx context.Context, op string) error {
			if unreachable.Load() {
				<-ctx.Done()
				return ctx.Err()
			}
			return nil
		}},
	})
	if err := l.Start(bg); err != nil {
		t.Fatal(err)
	}
	waitFor(t, eventually, "leading", l.IsLeader)
	unreachable.Store(true)
	done := make(chan error, 1)
	go func() { done <- l.Stop(bg) }()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Stop = %v, want the release's deadline", err)
		}
	case <-time.After(eventually):
		t.Fatalf("Stop(context.Background()) did not return within %s while the release hung", eventually)
	}
}

// A non-holder learns the lease's expiry from its refused claim and tries again just after it, so
// a lease whose holder vanished (here: every statement it sends fails) is taken over about one TTL
// after its last renewal, sooner than its renewal period's polling would.
func TestTakeoverAfterExpiry(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	const ttl = 3 * time.Second // renew 1s
	var dead atomic.Bool
	var lastClaim atomic.Int64
	fn := func(context.Context) error { return nil }
	a := newLeader(t, Config{
		DB: e.pool, Schema: e.schema, Name: "takeover", Interval: 50 * time.Millisecond, LeaseTTL: ttl, Fn: fn,
		Hooks: Hooks{BeforeStatement: func(context.Context, string) error {
			if dead.Load() {
				return errors.New("test: unreachable")
			}
			lastClaim.Store(time.Now().UnixNano())
			return nil
		}},
	})
	b := newLeader(t, Config{DB: e.pool, Schema: e.schema, Name: "takeover", Interval: 50 * time.Millisecond, LeaseTTL: ttl, Fn: fn})
	if err := a.Start(bg); err != nil {
		t.Fatal(err)
	}
	waitFor(t, eventually, "a leading", a.IsLeader)
	if err := b.Start(bg); err != nil {
		t.Fatal(err)
	}
	time.Sleep(400 * time.Millisecond)
	dead.Store(true)
	waitFor(t, eventually, "b leading", b.IsLeader)
	took := time.Since(time.Unix(0, lastClaim.Load()))
	t.Logf("takeover %s after the last renewal, TTL %s", took, ttl)
	// Not before the lease ran out. Polling every renewal period could take until ttl plus that
	// period; the takeover timed from the expiry comes well before.
	if took < ttl-100*time.Millisecond || took > ttl+RenewPeriod(ttl)*3/4 {
		t.Fatalf("takeover %s after the last renewal, want about %s", took, ttl)
	}
	if a.IsLeader() {
		t.Fatal("a still leads after its renewals failed")
	}
}

func TestNewValidates(t *testing.T) {
	t.Parallel()
	fn := func(context.Context) error { return nil }
	pool := testdb.Pool(t, 1)
	ok := Config{DB: pool, Schema: "abay", Name: "x", Interval: time.Millisecond, Fn: fn}
	if l, err := New(ok); err != nil || l.LeaseTTL() != DefaultLeaseTTL {
		t.Fatalf("New(valid) = %v; ttl %v", err, l)
	}
	for name, mut := range map[string]func(*Config){
		"no db":         func(c *Config) { c.DB = nil },
		"no fn":         func(c *Config) { c.Fn = nil },
		"no name":       func(c *Config) { c.Name = "" },
		"bad name":      func(c *Config) { c.Name = "a b" },
		"bad schema":    func(c *Config) { c.Schema = "a.b" },
		"interval":      func(c *Config) { c.Interval = time.Millisecond - 1 },
		"zero interval": func(c *Config) { c.Interval = 0 },
		"ttl":           func(c *Config) { c.LeaseTTL = MinLeaseTTL - 1 },
	} {
		c := ok
		mut(&c)
		if _, err := New(c); err == nil {
			t.Errorf("%s: New accepted it", name)
		}
	}
	if RenewPeriod(DefaultLeaseTTL) != 5*time.Second/3 || SafetyMargin(DefaultLeaseTTL) != time.Second {
		t.Fatalf("renew %s, margin %s", RenewPeriod(DefaultLeaseTTL), SafetyMargin(DefaultLeaseTTL))
	}
}
