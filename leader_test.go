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
// two at once. Stopping the leader's client releases the lease and the other takes over within one
// renewal period.
func TestLeaderTwoClientsCleanHandover(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	a, b := startClient(t, cfg), startClient(t, cfg)
	const ttl = 1500 * time.Millisecond // renewal every 500ms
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
	waitFor(t, 5*time.Second, "a leading", la.IsLeader)
	lb := mustLeader(t, b, "loop", interval, fnOf("b"), LeaderOptions{LeaseTTL: ttl})

	time.Sleep(1200 * time.Millisecond) // more than two renewals
	if lb.IsLeader() || len(log.runs("b")) != 0 {
		t.Fatalf("b leads (%v) or ran (%d times) while a holds the lease", lb.IsLeader(), len(log.runs("b")))
	}
	ra := log.runs("a")
	span := ra[len(ra)-1].Sub(ra[0])
	per := span / time.Duration(len(ra)-1)
	t.Logf("a: %d ticks over %s, %s apart on average", len(ra), span.Round(time.Millisecond), per.Round(time.Millisecond))
	if per < 45*time.Millisecond || per > 60*time.Millisecond {
		t.Fatalf("ticks %s apart, want about %s", per, interval)
	}

	stopped := time.Now()
	if err := a.Stop(bg); err != nil {
		t.Fatal(err)
	}
	if la.IsLeader() {
		t.Fatal("a still leads after its client stopped")
	}
	waitFor(t, 3*time.Second, "b running", func() bool { return len(log.runs("b")) > 0 })
	took := log.runs("b")[0].Sub(stopped)
	t.Logf("clean handover: %s after Client.Stop (renewal period %s)", took.Round(time.Millisecond), ttl/3)
	if took > ttl/3+300*time.Millisecond {
		t.Fatalf("handover took %s, want within one renewal period (%s)", took, ttl/3)
	}
	if m := log.max.Load(); m != 1 {
		t.Fatalf("%d functions ran at once, want 1", m)
	}
	if !lb.IsLeader() || leaderRows(t, b, "loop") != 1 {
		t.Fatal("b does not hold the lease")
	}
}

// A holder cut off from the database (its statements hang) steps down by its own clock, cancelling
// its running function with ErrLeaseLost, before the other client takes the lease over, which
// happens about one TTL after the last renewal.
func TestLeaderUncleanHandover(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	recA := &recorder{}
	cfgA := cfg
	cfgA.OnError = recA.onError
	a, b := startClient(t, cfgA), startClient(t, cfg)
	const ttl = 1500 * time.Millisecond // margin 300ms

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
	waitFor(t, 5*time.Second, "a leading", la.IsLeader)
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
	case <-time.After(5 * time.Second):
		t.Fatal("a's running function was not cancelled")
	}
	if !errors.Is(c.cause, ErrLeaseLost) {
		t.Fatalf("a's function cancelled with %v, want ErrLeaseLost", c.cause)
	}
	waitFor(t, 5*time.Second, "b running", func() bool { return bFirst.Load() != 0 })
	last := time.Unix(0, lastClaim.Load())
	bAt := time.Unix(0, bFirst.Load())
	t.Logf("unclean handover: a stepped down %s after its last renewal, b took over %s after it (%s after the kill)",
		c.at.Sub(last).Round(time.Millisecond), bAt.Sub(last).Round(time.Millisecond), bAt.Sub(killed).Round(time.Millisecond))
	if !c.at.Before(bAt) {
		t.Fatalf("a stepped down at %s, after b took over at %s", c.at, bAt)
	}
	if d := c.at.Sub(last); d < ttl-ttl/5-50*time.Millisecond || d > ttl-ttl/5+150*time.Millisecond {
		t.Fatalf("a stepped down %s after its last renewal, want about %s", d, ttl-ttl/5)
	}
	if d := bAt.Sub(last); d < ttl-50*time.Millisecond || d > ttl+300*time.Millisecond {
		t.Fatalf("b took over %s after a's last renewal, want about %s", d, ttl)
	}
	if bAt.Sub(killed) > ttl+300*time.Millisecond {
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
func TestLeaderSlowFunctionSkipsTicks(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	log := newRunLog()
	l := mustLeader(t, c, "slow", 40*time.Millisecond, func(context.Context) error {
		defer log.enter("x")()
		time.Sleep(50 * time.Millisecond)
		return nil
	}, LeaderOptions{})
	waitFor(t, 5*time.Second, "eight runs", func() bool { return len(log.runs("x")) >= 8 })
	if err := l.Stop(bg); err != nil {
		t.Fatal(err)
	}
	runs := log.runs("x")
	for i := 1; i < len(runs); i++ {
		// A replayed tick would start 50ms after the previous one; the next grid point is 80ms.
		if gap := runs[i].Sub(runs[i-1]); gap < 65*time.Millisecond {
			t.Fatalf("run %d started %s after the previous one, want the next grid point (80ms)", i, gap)
		}
	}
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
	waitFor(t, 5*time.Second, "nine ticks", func() bool { return n.Load() >= 9 })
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

// A 20ms Leader writes to the database only to claim and renew its lease: a handful of statements
// over two seconds while it ticks about a hundred times.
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
	l := mustLeader(t, c, "fast", 20*time.Millisecond, func(context.Context) error { ticks.Add(1); return nil }, LeaderOptions{})
	waitFor(t, 5*time.Second, "leading", l.IsLeader)
	time.Sleep(2 * time.Second)
	if err := l.Stop(bg); err != nil {
		t.Fatal(err)
	}
	t.Logf("20ms leader over 2s: %d ticks, %d claim/renew statements, %d release", ticks.Load(), claims.Load(), releases.Load())
	if ticks.Load() < 80 {
		t.Fatalf("only %d ticks in 2s at 20ms", ticks.Load())
	}
	// The first claim plus one renewal at 1.67s (default TTL 5s).
	if n := claims.Load(); n < 2 || n > 3 {
		t.Fatalf("%d claim statements in 2s, want 2 or 3", n)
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
	waitFor(t, 5*time.Second, "both leading", func() bool { return l1.IsLeader() && l2.IsLeader() })
	if len(leaderGoroutines()) == 0 {
		t.Fatal("no Leader goroutine while leading; the leak check would prove nothing")
	}
	start := time.Now()
	if err := c.Stop(bg); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took > 2*time.Second {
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
	deadline := time.Now().Add(2 * time.Second)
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
