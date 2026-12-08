package abay

import (
	"context"
	"errors"
	goruntime "runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dagimg-dot/abay/internal/leader"
)

// runLog records the runs of Leader functions shared by several clients.
type runLog struct {
	active, max atomic.Int32
	mu          sync.Mutex
	starts      map[string][]time.Time
}

func newRunLog() *runLog { return &runLog{starts: map[string][]time.Time{}} }

// enter records a run of who and returns the function that ends it.
func (r *runLog) enter(who string) func() {
	n := r.active.Add(1)
	for {
		m := r.max.Load()
		if n <= m || r.max.CompareAndSwap(m, n) {
			break
		}
	}
	r.mu.Lock()
	r.starts[who] = append(r.starts[who], time.Now())
	r.mu.Unlock()
	return func() { r.active.Add(-1) }
}

func (r *runLog) runs(who string) []time.Time {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]time.Time(nil), r.starts[who]...)
}

func mustLeader(t *testing.T, c *Client, name string, interval time.Duration, fn func(context.Context) error, opts LeaderOptions) *Leader {
	t.Helper()
	l, err := c.Leader(bg, name, interval, fn, opts)
	if err != nil {
		t.Fatalf("Leader %s: %v", name, err)
	}
	return l
}

func leaderRows(t *testing.T, c *Client, name string) int {
	t.Helper()
	return queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.leader WHERE name = $1`, name)
}

// With two clients on one schema exactly one runs the function, at about the interval, and never
// two at once. Stopping the leader's client releases the lease and the other takes over at its next
// attempt, within one renewal period, rather than when the lease runs out.
func TestLeaderTwoClientsCleanHandover(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	a, b := startClient(t, cfg), startClient(t, cfg)
	const ttl = 3 * time.Second // renewal every second
	const interval = 50 * time.Millisecond
	log := newRunLog()
	fnOf := func(who string) func(context.Context) error {
		return func(context.Context) error {
			defer log.enter(who)()
			time.Sleep(5 * time.Millisecond)
			return nil
		}
	}
	la := mustLeader(t, a, "loop", interval, fnOf("a"), LeaderOptions{LeaseTTL: ttl})
	waitFor(t, eventually, "a leading", la.IsLeader)
	lb := mustLeader(t, b, "loop", interval, fnOf("b"), LeaderOptions{LeaseTTL: ttl})

	time.Sleep(2*leader.RenewPeriod(ttl) + 400*time.Millisecond) // more than two renewals
	if lb.IsLeader() || len(log.runs("b")) != 0 {
		t.Fatalf("b leads (%v) or ran (%d times) while a holds the lease", lb.IsLeader(), len(log.runs("b")))
	}
	ra := log.runs("a")
	span := ra[len(ra)-1].Sub(ra[0])
	per := span / time.Duration(len(ra)-1)
	t.Logf("a: %d ticks over %s, %s apart on average", len(ra), span.Round(time.Millisecond), per.Round(time.Millisecond))
	// Ticks start on the grid, so they cannot come faster than the interval. A late tick only skips
	// grid points, and a busy runner makes them late; four intervals still rule out pacing by the
	// renewal period.
	if per < interval*9/10 || per > 4*interval {
		t.Fatalf("ticks %s apart, want about %s", per, interval)
	}

	stopped := time.Now()
	if err := a.Stop(bg); err != nil {
		t.Fatal(err)
	}
	if la.IsLeader() {
		t.Fatal("a still leads after its client stopped")
	}
	waitFor(t, eventually, "b running", func() bool { return len(log.runs("b")) > 0 })
	took := log.runs("b")[0].Sub(stopped)
	t.Logf("clean handover: %s after Client.Stop (renewal period %s)", took.Round(time.Millisecond), leader.RenewPeriod(ttl))
	// a renewed at most one renewal period before it stopped, so a lease left to run out would
	// pass to b no sooner than ttl minus that period after the Stop. The release must beat that.
	if limit := ttl - leader.RenewPeriod(ttl); took >= limit {
		t.Fatalf("handover took %s, want under %s: b must not wait for the lease to run out", took, limit)
	}
	if m := log.max.Load(); m != 1 {
		t.Fatalf("%d functions ran at once, want 1", m)
	}
	if !lb.IsLeader() || leaderRows(t, b, "loop") != 1 {
		t.Fatal("b does not hold the lease")
	}
}

// A holder cut off from the database (its statements hang) steps down by its own clock, cancelling
// its running function with ErrLeaseLost, before the lease runs out and the other client takes it
// over, which happens about one TTL after the last renewal. The TTL is the default 5s, so its 1s
// safety margin absorbs a late timer on a busy runner.
func TestLeaderUncleanHandover(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	recA := &recorder{}
	cfgA := cfg
	cfgA.OnError = recA.onError
	a, b := startClient(t, cfgA), startClient(t, cfg)
	const ttl = leader.DefaultLeaseTTL
	margin := leader.SafetyMargin(ttl)

	var dead atomic.Bool
	var lastClaim atomic.Int64
	a.leaders.hooks = leader.Hooks{BeforeStatement: func(ctx context.Context, op string) error {
		if dead.Load() {
			<-ctx.Done() // an unreachable database
			return ctx.Err()
		}
		if op == leader.OpClaim {
			lastClaim.Store(time.Now().UnixNano())
		}
		return nil
	}}
	defer dead.Store(false) // before the cleanup stops the clients

	type cancelled struct {
		at    time.Time
		cause error
	}
	gone := make(chan cancelled, 1)
	la := mustLeader(t, a, "loop", 20*time.Millisecond, func(ctx context.Context) error {
		<-ctx.Done() // the first tick runs until the lease is lost
		gone <- cancelled{time.Now(), context.Cause(ctx)}
		return nil
	}, LeaderOptions{LeaseTTL: ttl})
	waitFor(t, eventually, "a leading", la.IsLeader)
	var bFirst atomic.Int64
	lb := mustLeader(t, b, "loop", 20*time.Millisecond, func(context.Context) error {
		bFirst.CompareAndSwap(0, time.Now().UnixNano())
		return nil
	}, LeaderOptions{LeaseTTL: ttl})

	time.Sleep(700 * time.Millisecond)
	killed := time.Now()
	dead.Store(true)

	var c cancelled
	select {
	case c = <-gone:
	case <-time.After(eventually):
		t.Fatal("a's running function was not cancelled")
	}
	if !errors.Is(c.cause, ErrLeaseLost) {
		t.Fatalf("a's function cancelled with %v, want ErrLeaseLost", c.cause)
	}
	waitFor(t, eventually, "b running", func() bool { return bFirst.Load() != 0 })
	last := time.Unix(0, lastClaim.Load())
	bAt := time.Unix(0, bFirst.Load())
	t.Logf("unclean handover: a stepped down %s after its last renewal, b took over %s after it (%s after the kill)",
		c.at.Sub(last).Round(time.Millisecond), bAt.Sub(last).Round(time.Millisecond), bAt.Sub(killed).Round(time.Millisecond))
	if !c.at.Before(bAt) {
		t.Fatalf("a stepped down at %s, after b took over at %s", c.at, bAt)
	}
	// a steps down at its local deadline, ttl-margin after the claim was sent, and in any case
	// before the lease runs out at ttl.
	if d := c.at.Sub(last); d < ttl-margin-50*time.Millisecond || d >= ttl {
		t.Fatalf("a stepped down %s after its last renewal, want from %s and before the lease ran out (%s)", d, ttl-margin, ttl)
	}
	// b cannot win before the lease runs out. It learns the expiry from its refused claim and
	// tries just after it, sooner than polling every renewal period could.
	if d := bAt.Sub(last); d < ttl-50*time.Millisecond || d > ttl+margin {
		t.Fatalf("b took over %s after a's last renewal, want about %s", d, ttl)
	}
	if bAt.Sub(killed) > ttl+margin {
		t.Fatalf("handover took %s after the kill, want within about %s", bAt.Sub(killed), ttl)
	}
	if la.IsLeader() || !lb.IsLeader() {
		t.Fatalf("a leads %v, b leads %v", la.IsLeader(), lb.IsLeader())
	}
	var lost bool
	recA.mu.Lock()
	for _, err := range recA.errs {
		var op *OpError
		if errors.As(err, &op) && op.Op == "leader loop: lease" && errors.Is(err, ErrLeaseLost) {
			lost = true
		}
	}
	recA.mu.Unlock()
	if !lost {
		t.Fatalf("no lease loss reported to a's OnError: %v", recA.errs)
	}
}

// A function slower than the interval never overlaps itself, and the ticks it overran are skipped:
// runs start on the grid after the previous one ended, not back to back.
//
// The grid starts when the lease is won, after created. A run takes at least 50ms, so the first
// grid point after it is at least two 40ms steps after the one it started on. Run i therefore
// starts at least i*80ms after created, however late its timer fires. Replayed ticks would start
// about 50ms apart, i*50ms after created plus the claim, which this bound rejects.
func TestLeaderSlowFunctionSkipsTicks(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	log := newRunLog()
	const interval, runFor = 40 * time.Millisecond, 50 * time.Millisecond
	created := time.Now()
	l := mustLeader(t, c, "slow", interval, func(context.Context) error {
		defer log.enter("x")()
		time.Sleep(runFor)
		return nil
	}, LeaderOptions{})
	waitFor(t, eventually, "eight runs", func() bool { return len(log.runs("x")) >= 8 })
	if err := l.Stop(bg); err != nil {
		t.Fatal(err)
	}
	runs := log.runs("x")
	for i := 1; i < len(runs); i++ {
		if gap := runs[i].Sub(runs[i-1]); gap < runFor {
			t.Fatalf("run %d started %s after the previous one, before that run could end", i, gap)
		}
		if at, want := runs[i].Sub(created), time.Duration(i)*2*interval; at < want {
			t.Fatalf("run %d started %s after the Leader was created, want at least %s (a skipped tick per run)", i, at, want)
		}
	}
	t.Logf("%d runs over %s", len(runs), runs[len(runs)-1].Sub(runs[0]).Round(time.Millisecond))
	if m := log.max.Load(); m != 1 {
		t.Fatalf("%d runs at once", m)
	}
}

// An error and a panic of the function reach OnError and ticking goes on.
func TestLeaderErrorsAndPanics(t *testing.T) {
	t.Parallel()
	rec := &recorder{}
	cfg := testConfig(t)
	cfg.OnError = rec.onError
	c := startClient(t, cfg)
	boom := errors.New("boom")
	var n atomic.Int32
	l := mustLeader(t, c, "faulty", 10*time.Millisecond, func(context.Context) error {
		switch n.Add(1) % 3 {
		case 1:
			return boom
		case 2:
			panic("kaboom")
		}
		return nil
	}, LeaderOptions{})
	waitFor(t, eventually, "nine ticks", func() bool { return n.Load() >= 9 })
	if !l.IsLeader() {
		t.Fatal("errors ended leadership")
	}
	var sawErr, sawPanic bool
	rec.mu.Lock()
	for _, err := range rec.errs {
		var op *OpError
		if !errors.As(err, &op) || op.Op != "leader faulty: tick" {
			t.Errorf("unexpected error %v", err)
			continue
		}
		var pe *PanicError
		switch {
		case errors.Is(err, boom):
			sawErr = true
		case errors.As(err, &pe) && pe.Value == "kaboom" && pe.Stack != "":
			sawPanic = true
		}
	}
	rec.mu.Unlock()
	if !sawErr || !sawPanic {
		t.Fatalf("OnError saw the error %v, the panic %v", sawErr, sawPanic)
	}
}

// A 20ms Leader writes to the database only to claim and renew its lease: one claim and a renewal
// per renewal period, a handful of statements while it ticks a hundred times.
func TestLeaderFewWrites(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	var claims, releases atomic.Int32
	c.leaders.hooks = leader.Hooks{BeforeStatement: func(_ context.Context, op string) error {
		if op == leader.OpClaim {
			claims.Add(1)
		} else {
			releases.Add(1)
		}
		return nil
	}}
	var ticks atomic.Int32
	began := time.Now()
	l := mustLeader(t, c, "fast", 20*time.Millisecond, func(context.Context) error { ticks.Add(1); return nil }, LeaderOptions{})
	waitFor(t, eventually, "leading", l.IsLeader)
	// Past the first renewal, due 1.67s after the claim with the default 5s TTL, and a hundred
	// ticks.
	waitFor(t, eventually, "the first renewal", func() bool { return claims.Load() >= 2 })
	waitFor(t, eventually, "a hundred ticks", func() bool { return ticks.Load() >= 100 })
	if err := l.Stop(bg); err != nil {
		t.Fatal(err)
	}
	took := time.Since(began)
	t.Logf("20ms leader over %s: %d ticks, %d claim/renew statements, %d release", took.Round(time.Millisecond), ticks.Load(), claims.Load(), releases.Load())
	// The first claim plus one renewal per renewal period that passed, one more for a renewal
	// that was due as Stop began.
	most := 2 + int32(took/leader.RenewPeriod(leader.DefaultLeaseTTL))
	if n := claims.Load(); n < 2 || n > most {
		t.Fatalf("%d claim statements over %s, want 2 to %d", n, took, most)
	}
	if releases.Load() != 1 || leaderRows(t, c, "fast") != 0 {
		t.Fatalf("release statements %d, rows left %d", releases.Load(), leaderRows(t, c, "fast"))
	}
}

func TestLeaderValidation(t *testing.T) {
	t.Parallel()
	c, cfg := startNew(t)
	fn := func(context.Context) error { return nil }
	for name, call := range map[string]func() (*Leader, error){
		"empty name":    func() (*Leader, error) { return c.Leader(bg, "", time.Second, fn, LeaderOptions{}) },
		"bad name":      func() (*Leader, error) { return c.Leader(bg, "a b", time.Second, fn, LeaderOptions{}) },
		"zero interval": func() (*Leader, error) { return c.Leader(bg, "x", 0, fn, LeaderOptions{}) },
		"sub-ms":        func() (*Leader, error) { return c.Leader(bg, "x", time.Millisecond-1, fn, LeaderOptions{}) },
		"nil fn":        func() (*Leader, error) { return c.Leader(bg, "x", time.Second, nil, LeaderOptions{}) },
		"short ttl": func() (*Leader, error) {
			return c.Leader(bg, "x", time.Second, fn, LeaderOptions{LeaseTTL: 999 * time.Millisecond})
		},
	} {
		if _, err := call(); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%s: %v, want ErrInvalidArgument", name, err)
		}
	}
	for _, d := range []time.Duration{time.Millisecond, 365 * 24 * time.Hour} {
		l, err := c.Leader(bg, "ok.name/x-1", d, fn, LeaderOptions{LeaseTTL: time.Second})
		if err != nil {
			t.Fatalf("interval %s: %v", d, err)
		}
		if err := l.Stop(bg); err != nil {
			t.Fatal(err)
		}
	}
	idle := newClient(t, cfg)
	if _, err := idle.Leader(bg, "x", time.Second, fn, LeaderOptions{}); !errors.Is(err, ErrNotStarted) {
		t.Fatalf("before Start: %v", err)
	}
	done, cancel := context.WithCancel(bg)
	cancel()
	if _, err := c.Leader(done, "x", time.Second, fn, LeaderOptions{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("done context: %v", err)
	}
}

// leaderGoroutines lists the goroutines running Leader code.
func leaderGoroutines() []string {
	buf := make([]byte, 1<<20)
	buf = buf[:goruntime.Stack(buf, true)]
	var out []string
	for _, g := range strings.Split(string(buf), "\n\n") {
		for _, marker := range []string{"leader.(*Leader)", "abay.(*leaderManager)"} {
			if strings.Contains(g, marker) {
				out = append(out, g)
				break
			}
		}
	}
	return out
}

// Client.Stop stops every Leader of the client, releasing their rows, and leaves no goroutine; a
// Leader is not restarted by the next Start and ErrNotStarted follows Stop. Not parallel, so no
// other test's Leaders run.
func TestLeaderClientStop(t *testing.T) {
	c, _ := startNew(t)
	fn := func(ctx context.Context) error {
		select {
		case <-time.After(30 * time.Millisecond):
		case <-ctx.Done():
		}
		return nil
	}
	l1 := mustLeader(t, c, "one", 10*time.Millisecond, fn, LeaderOptions{})
	l2 := mustLeader(t, c, "two", time.Hour, fn, LeaderOptions{})
	waitFor(t, eventually, "both leading", func() bool { return l1.IsLeader() && l2.IsLeader() })
	if len(leaderGoroutines()) == 0 {
		t.Fatal("no Leader goroutine while leading; the leak check would prove nothing")
	}
	start := time.Now()
	if err := c.Stop(bg); err != nil {
		t.Fatal(err)
	}
	// Stop releases the leases rather than letting them run out, which would take a TTL.
	if took := time.Since(start); took >= leader.DefaultLeaseTTL {
		t.Fatalf("Stop took %s", took)
	}
	if l1.IsLeader() || l2.IsLeader() {
		t.Fatal("a Leader still leads after Client.Stop")
	}
	if err := l1.Stop(bg); err != nil {
		t.Fatalf("Leader.Stop after Client.Stop: %v", err)
	}
	if _, err := c.Leader(bg, "three", time.Second, fn, LeaderOptions{}); !errors.Is(err, ErrNotStarted) {
		t.Fatalf("after Stop: %v", err)
	}
	deadline := time.Now().Add(eventually)
	for left := leaderGoroutines(); len(left) != 0; left = leaderGoroutines() {
		if time.Now().After(deadline) {
			t.Fatalf("%d goroutines left after Stop:\n%s", len(left), strings.Join(left, "\n\n"))
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := c.Start(bg); err != nil {
		t.Fatal(err)
	}
	if n := queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.leader`); n != 0 {
		t.Fatalf("%d lease rows left after Client.Stop", n)
	}
	time.Sleep(50 * time.Millisecond)
	if l1.IsLeader() {
		t.Fatal("a Leader came back with the next Start")
	}
}
