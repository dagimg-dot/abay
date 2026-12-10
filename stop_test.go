package abay

import (
	"context"
	"errors"
	goruntime "runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

// abayGoroutines lists the goroutines running code of this module, leaving out those whose stack
// holds skip.
func abayGoroutines(skip string) []string {
	buf := make([]byte, 1<<20)
	buf = buf[:goruntime.Stack(buf, true)]
	var out []string
	for _, g := range strings.Split(string(buf), "\n\n") {
		if !strings.Contains(g, "github.com/dagimg-dot/abay") || strings.Contains(g, skip) {
			continue
		}
		// The test itself and the testing package's own goroutines.
		if strings.Contains(g, "testing.tRunner") || strings.Contains(g, "testing.(*T)") {
			continue
		}
		out = append(out, g)
	}
	return out
}

// stuckHandler ignores its context until release is closed.
func stuckHandler(started chan<- struct{}, release <-chan struct{}) JobHandler {
	return func(ctx context.Context, job *Job) error {
		started <- struct{}{}
		<-release
		return nil
	}
}

// A handler that ignores its context makes Stop(context.Background()) return about StopTimeout +
// StopHandlerWait later, with an error naming the queue. Its job is failed and retryable, Stop
// closed everything else, and the client starts again. Not parallel, so the goroutine check sees
// this test's client only.
func TestStopBoundsStuckHandler(t *testing.T) {
	cfg := testConfig(t)
	cfg.StopTimeout = time.Second
	cfg.Supervise = Ptr(true)
	cfg.Schedule = Ptr(true)
	c := startClient(t, cfg)
	mustCreate(t, c, "stuck", QueueOptions{})
	id := mustSend(t, c, "stuck", nil, SendOptions{})
	started, release := make(chan struct{}, 4), make(chan struct{})
	defer close(release)
	mustWorkJob(t, c, "stuck", stuckHandler(started, release), WorkOptions{PollingInterval: 100 * time.Millisecond})
	<-started

	begin := time.Now()
	err := c.Stop(context.Background())
	took := time.Since(begin)
	t.Logf("Stop returned after %s: %v", took, err)
	if want := cfg.StopTimeout + StopHandlerWait; took < want || took > want+time.Second {
		t.Fatalf("Stop took %s, want about %s", took, want)
	}
	if !errors.Is(err, ErrHandlersRunning) {
		t.Fatalf("Stop: %v, want ErrHandlersRunning", err)
	}
	var hre *HandlersRunningError
	if !errors.As(err, &hre) || hre.Count != 1 || !slices.Equal(hre.Queues, []string{"stuck"}) || hre.Err != nil {
		t.Fatalf("Stop error %#v", hre)
	}
	if !strings.Contains(err.Error(), "stuck") {
		t.Fatalf("error %q does not name the queue", err)
	}

	// Nothing but the stuck handler is left running.
	deadline := time.Now().Add(2 * time.Second)
	for left := abayGoroutines("stuckHandler"); len(left) != 0; left = abayGoroutines("stuckHandler") {
		if time.Now().After(deadline) {
			t.Fatalf("%d goroutines left after Stop:\n%s", len(left), strings.Join(left, "\n\n"))
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(abayGoroutines("no such frame")) == 0 {
		t.Fatal("the stuck handler is not running; the goroutine check proves nothing")
	}

	// The job was failed and can be retried at once; the client starts again.
	if err := c.Start(bg); err != nil {
		t.Fatalf("Start after a Stop that left a handler: %v", err)
	}
	if j := mustGetJob(t, c, "stuck", id); j.State != JobRetry || string(j.Output) != `{"value": "abay shut down while active"}` {
		t.Fatalf("job %s with output %s after Stop", j.State, j.Output)
	}
	h, handled := timingHandler()
	mustWorkJob(t, c, "stuck", h, WorkOptions{PollingInterval: 100 * time.Millisecond})
	select {
	case <-handled:
	case <-time.After(5 * time.Second):
		t.Fatal("the failed job was not worked after the restart")
	}
	if j := mustGetJob(t, c, "stuck", id); j.State != JobCompleted {
		waitFor(t, eventually, "job completed", func() bool { return mustGetJob(t, c, "stuck", id).State == JobCompleted })
	}
}

// Concurrent Stop calls share the stop's result: each returns the HandlersRunningError naming a
// handler that ignores its context, not only the call that ran the stop.
func TestConcurrentStopSharesError(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	cfg.StopTimeout = time.Second
	c := startClient(t, cfg)
	mustCreate(t, c, "stuck", QueueOptions{})
	mustSend(t, c, "stuck", nil, SendOptions{})
	started, release := make(chan struct{}, 4), make(chan struct{})
	defer close(release)
	mustWorkJob(t, c, "stuck", stuckHandler(started, release), WorkOptions{PollingInterval: 100 * time.Millisecond})
	<-started

	errs := make(chan error, 3)
	for range 3 {
		go func() { errs <- c.Stop(bg) }()
	}
	for range 3 {
		if err := <-errs; !errors.Is(err, ErrHandlersRunning) {
			t.Errorf("a concurrent Stop returned %v, want ErrHandlersRunning", err)
		}
	}
}

// With a context already done, Stop keeps its fast path, and a stuck handler is reported with the
// context's error wrapped.
func TestStopCancelledContextReportsStuckHandler(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, func(cfg *Config) { cfg.StopTimeout = 10 * time.Second })
	mustCreate(t, e.c, "q", QueueOptions{})
	mustSend(t, e.c, "q", nil, SendOptions{})
	started, release := make(chan struct{}, 4), make(chan struct{})
	defer close(release)
	mustWorkJob(t, e.c, "q", stuckHandler(started, release), WorkOptions{PollingInterval: 100 * time.Millisecond})
	<-started
	ctx, cancel := context.WithCancel(bg)
	cancel()
	begin := time.Now()
	err := e.c.Stop(ctx)
	if d := time.Since(begin); d > 2*time.Second {
		t.Fatalf("Stop took %s", d)
	}
	var hre *HandlersRunningError
	if !errors.Is(err, context.Canceled) || !errors.As(err, &hre) || hre.Count != 1 || !errors.Is(hre.Err, context.Canceled) {
		t.Fatalf("Stop: %v", err)
	}
}
