package crash

import (
	"context"
	"testing"
	"time"

	"github.com/dagimg-dot/abay"
)

// TestServerRestart stops the server and starts it again under the world's load: a fast shutdown
// (SIGINT, sessions ended and a checkpoint), an immediate one (SIGQUIT, crash recovery at the next
// start), and an immediate one that stays down longer than the jobs' expiry and longer than the
// first steps of the clients' retry backoff, during which a new client calls Start. The data
// directory is on a small named volume, so it survives the container stopping.
func TestServerRestart(t *testing.T) {
	requireCrash(t)
	start := time.Now()
	p := startPG(t, pgOptions{name: "restart", image: image18, port: 5521, persistent: true})
	e := newEnv(t, p)
	w := newWorld(e)
	w.recovered("start", time.Now(), 0)

	var recs []recovery
	restart := func(label, mode string, outage time.Duration, during func()) {
		t.Helper()
		// The jobs active when the server goes away: each must still end completed, taken over
		// after its expiry if its worker could not settle it.
		active := w.mustInt(`SELECT count(*)::int FROM ` + e.schema + `.job WHERE state = 'active'`)
		stopAt := time.Now()
		if err := p.stop(mode); err != nil {
			t.Fatalf("%s: stop: %v", label, err)
		}
		stopped := time.Since(stopAt)
		if during != nil {
			during()
		}
		time.Sleep(time.Until(stopAt.Add(outage)))
		if err := p.start(); err != nil {
			t.Fatalf("%s: start: %v", label, err)
		}
		if _, err := p.waitReady(time.Now().Add(eventually)); err != nil {
			t.Fatalf("%s: %v", label, err)
		}
		back := time.Now()
		t.Logf("%s: %d jobs active at the stop; shutdown took %s; server back %s after the stop",
			label, active, stopped.Round(time.Millisecond), back.Sub(stopAt).Round(time.Millisecond))
		recs = append(recs, w.recovered(label, back, back.Sub(stopAt)))
	}

	restart("fast shutdown", "fast", 2*time.Second, nil)
	restart("immediate shutdown", "immediate", 2*time.Second, nil)

	// Down for four times the expiry: every claim held at the stop has expired by the database's
	// clock when it comes back. The workers' fetch backoff doubles from the polling interval each
	// failure, so by then they sleep for seconds and only a wake-up gets them going at once. A
	// client started meanwhile retries its Start (1s, then doubling) until the server is back.
	long := 4 * expireIn
	var lateErr, quitErr error
	var lateTook, quitTook time.Duration
	lateDone, quitDone := make(chan struct{}), make(chan struct{})
	var quitter *abay.Client
	restart("immediate, longer than expiry", "immediate", long, func() {
		// A client whose retries end before the server is back: Start gives up after 3 attempts.
		go func() {
			defer close(quitDone)
			c, err := abay.New(e.config("q", func(cfg *abay.Config) { cfg.StartAttempts = 3 }))
			if err != nil {
				quitErr = err
				return
			}
			quitter = c
			began := time.Now()
			ctx, cancel := context.WithTimeout(context.Background(), long+2*eventually)
			defer cancel()
			quitErr = c.Start(ctx)
			quitTook = time.Since(began)
		}()
		go func() {
			defer close(lateDone)
			cfg := e.config("d", nil)
			c, err := abay.New(cfg)
			if err != nil {
				lateErr = err
				return
			}
			began := time.Now()
			ctx, cancel := context.WithTimeout(context.Background(), long+2*eventually)
			defer cancel()
			lateErr = c.Start(ctx)
			lateTook = time.Since(began)
			if lateErr == nil {
				e.mu.Lock()
				e.clients["d"] = c
				e.mu.Unlock()
			}
		}()
	})
	<-lateDone
	if lateErr != nil {
		t.Fatalf("a client started while the server was down: Start: %v", lateErr)
	}
	t.Logf("a client started while the server was down: Start returned nil after %s", lateTook.Round(time.Millisecond))
	<-quitDone
	if quitter == nil {
		t.Fatalf("New: %v", quitErr)
	}
	if quitErr == nil || !abay.IsTransient(quitErr) {
		t.Fatalf("a client whose 3 Start attempts end during the outage: Start = %v, want a transient error", quitErr)
	}
	if quitTook >= long {
		t.Fatalf("Start with 3 attempts took %s, longer than the outage (%s): the test does not show it giving up", quitTook, long)
	}
	t.Logf("a client with 3 Start attempts gave up after %s during the outage: %v", quitTook.Round(time.Millisecond), quitErr)
	ctx, cancel := context.WithTimeout(context.Background(), eventually)
	defer cancel()
	if err := quitter.Start(ctx); err != nil {
		t.Fatalf("Start again after the server came back: %v", err)
	}
	e.mu.Lock()
	e.clients["q"] = quitter
	e.mu.Unlock()

	t.Logf("recovery after each restart, from the server accepting connections again:")
	for _, r := range recs {
		t.Logf("  %s", r)
	}
	w.drain()
	e.reportEvents()
	e.finish()
	t.Logf("wall time %s", time.Since(start).Round(time.Millisecond))
}
