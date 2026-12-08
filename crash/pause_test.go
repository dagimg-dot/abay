package crash

import (
	"context"
	"errors"
	"math/rand/v2"
	"strings"
	"testing"
	"time"

	"github.com/dagimg-dot/abay"
)

// hbEvery is the heartbeat of the pause test's heartbeat queue, the shortest abay allows.
const hbEvery = abay.MinHeartbeat

// TestServerPause freezes the server with docker pause for longer than the jobs' expiry, their
// heartbeat and the Leaders' lease, then thaws it. Nothing fails while it is frozen: statements and
// new connections hang. Checked:
//   - a handler's context ends at its ExpireIn by the worker's own clock, so handlers running when
//     the server froze end at their deadline, before their jobs can run again;
//   - a Leader steps down by its own clock: no tick starts later than one LeaseTTL after the freeze;
//   - Stop with context.Background() on a client with workers and a Leader returns within its bound
//     while the server is still frozen;
//   - after the thaw every part works again and every job ends completed.
func TestServerPause(t *testing.T) {
	requireCrash(t)
	start := time.Now()
	p := startPG(t, pgOptions{name: "pause", image: image18, port: 5522})
	e := newEnv(t, p)
	a := e.start("a", e.config("a", nil))
	c := e.start("c", e.config("c", nil))
	d := e.start("d", e.config("d", nil))
	retries := abay.Ptr(50)
	e.createQueue(a, "slow", abay.QueueOptions{RetryLimit: retries, ExpireIn: expireIn})
	e.createQueue(a, "hb", abay.QueueOptions{RetryLimit: retries, ExpireIn: 5 * time.Minute, Heartbeat: hbEvery})

	thawed := make(chan struct{})
	// slow jobs run up to twice their expiry, so about half are cut short by their deadline.
	slow := func(client string) abay.WorkHandler {
		return func(ctx context.Context, jobs []*abay.Job) error {
			r := e.runs.begin(client, jobs[0])
			dl, _ := ctx.Deadline()
			e.runs.setDeadline(r, dl)
			select {
			case <-time.After(500*time.Millisecond + rand.N(2*expireIn)):
			case <-ctx.Done():
			}
			e.runs.end(r, ctx, ctx.Err())
			return ctx.Err()
		}
	}
	// hb jobs run until two seconds after the thaw.
	hb := func(client string) abay.WorkHandler {
		return func(ctx context.Context, jobs []*abay.Job) error {
			r := e.runs.begin(client, jobs[0])
			select {
			case <-thawed:
				select {
				case <-time.After(2 * time.Second):
				case <-ctx.Done():
				}
			case <-ctx.Done():
			}
			e.runs.end(r, ctx, ctx.Err())
			return ctx.Err()
		}
	}
	leaders := map[string]*abay.Leader{}
	for _, x := range []struct {
		name string
		cl   *abay.Client
	}{{"a", a}, {"c", c}, {"d", d}} {
		e.work(x.cl, "slow", slow(x.name), abay.WorkOptions{LocalConcurrency: 3, PollingInterval: pollEvery})
		if x.name != "d" {
			e.work(x.cl, "hb", hb(x.name), abay.WorkOptions{LocalConcurrency: 2, PollingInterval: pollEvery, HeartbeatRefresh: time.Second})
		}
		ctx, cancel := context.WithTimeout(context.Background(), eventually)
		l, err := x.cl.Leader(ctx, "lead", leaderInterval, e.ticks.fn(x.name), abay.LeaderOptions{LeaseTTL: leaseTTL})
		if err != nil {
			t.Fatalf("Leader: %v", err)
		}
		leaders[x.name] = l
		cancel()
	}
	ctx, cancel := context.WithTimeout(context.Background(), eventually)
	defer cancel()
	slowJobs := make([]abay.JobInsert, 12)
	if _, err := a.Insert(ctx, "slow", slowJobs, abay.InsertOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Insert(ctx, "hb", make([]abay.JobInsert, 4), abay.InsertOptions{}); err != nil {
		t.Fatal(err)
	}
	running := func(queue string) int {
		n := 0
		for _, runs := range e.runs.all() {
			for _, r := range runs {
				if r.queue == queue && r.end.IsZero() {
					n++
				}
			}
		}
		return n
	}
	e.waitFor("4 hb jobs and 6 slow jobs running, and a Leader ticking", eventually, func() bool {
		_, ticked := e.ticks.after(start)
		return running("hb") == 4 && running("slow") >= 6 && ticked
	})

	frozeAt := time.Now()
	if err := p.pause(); err != nil {
		t.Fatal(err)
	}
	// Stop d a second into the freeze, with no deadline of its own.
	time.Sleep(time.Second)
	stopStart := time.Now()
	stopped, stopDone := make(chan error, 1), make(chan struct{})
	go func() {
		err := d.Stop(context.Background())
		close(stopDone)
		stopped <- err
	}()
	steps := stopSteps(stopDone)
	e.mu.Lock()
	e.stopped["d"] = true
	e.mu.Unlock()

	// Stay frozen past the heartbeat timeout, and until d's Stop returns or its bound has passed.
	minFreeze := hbEvery + 4*time.Second
	var stopErr error
	stopReturned := false
	stopTook := time.Duration(0)
	stopTimer := time.NewTimer(frozenStopBound)
	defer stopTimer.Stop()
	freezeTimer := time.NewTimer(minFreeze)
	defer freezeTimer.Stop()
	for frozen := true; frozen; {
		select {
		case stopErr = <-stopped:
			stopReturned, stopTook = true, time.Since(stopStart)
			if time.Since(frozeAt) >= minFreeze {
				frozen = false
			}
		case <-freezeTimer.C:
			if stopReturned {
				frozen = false
			}
		case <-stopTimer.C:
			frozen = false
			t.Logf("goroutines of abay while Stop is overdue:\n\n%s", strings.Join(libraryGoroutines(), "\n\n"))
		}
	}
	// The freeze lasted far longer than a lease, so no Leader of a or c may think it leads.
	for _, name := range []string{"a", "c"} {
		if leaders[name].IsLeader() {
			t.Errorf("the Leader of %s still reports holding the lease %s into the freeze (LeaseTTL %s)",
				name, time.Since(frozeAt).Round(time.Millisecond), leaseTTL)
		}
	}
	thawAt := time.Now()
	if err := p.unpause(); err != nil {
		t.Fatal(err)
	}
	close(thawed)
	t.Logf("server frozen for %s", thawAt.Sub(frozeAt).Round(time.Millisecond))
	if !stopReturned {
		stopErr = <-stopped
		t.Errorf("Stop(context.Background()) of a client with workers and a Leader did not return within %s while the server was frozen; "+
			"it returned %s after the thaw", frozenStopBound, time.Since(thawAt).Round(time.Millisecond))
	} else {
		t.Logf("Stop(context.Background()) of d returned after %s while the server was frozen", stopTook.Round(time.Millisecond))
	}
	// The Leader's release and the pool's statements cannot reach the server; their deadlines are the
	// only errors Stop may return.
	t.Logf("Stop of d by step: %s", steps())
	if stopErr != nil && !errors.Is(stopErr, context.DeadlineExceeded) {
		t.Errorf("Stop of d during the freeze: %v", stopErr)
	} else if stopErr != nil {
		t.Logf("Stop of d during the freeze returned the expected deadline: %v", stopErr)
	}

	// The Leaders stepped down: no tick started later than one lease after the freeze began, until
	// the thaw.
	e.ticks.mu.Lock()
	var late []tick
	for _, tk := range e.ticks.ticks {
		if tk.start.After(frozeAt.Add(leaseTTL)) && tk.start.Before(thawAt) {
			late = append(late, tk)
		}
	}
	e.ticks.mu.Unlock()
	if len(late) > 0 {
		t.Errorf("%d Leader ticks started more than one LeaseTTL (%s) into the freeze, the first by %s at +%s",
			len(late), leaseTTL, late[0].client, late[0].start.Sub(frozeAt).Round(time.Millisecond))
	}

	// Handlers running when the server froze ended by their deadline, during the freeze, cut short
	// with ErrHandlerTimeout when they ran that long.
	cut, checked := 0, 0
	for _, runs := range e.runs.all() {
		for _, r := range runs {
			if r.queue != "slow" || !r.start.Before(frozeAt) || r.deadline.IsZero() || !r.deadline.Before(thawAt.Add(-time.Second)) {
				continue
			}
			checked++
			if r.end.IsZero() || r.end.After(thawAt) {
				t.Errorf("slow job %s: its handler, with deadline +%s into the freeze, was still running at the thaw",
					r.id, r.deadline.Sub(frozeAt).Round(time.Millisecond))
				continue
			}
			if r.cause != nil {
				cut++
				if !errors.Is(r.cause, abay.ErrHandlerTimeout) {
					t.Errorf("slow job %s: handler cancelled with %v, want ErrHandlerTimeout", r.id, r.cause)
				}
			}
		}
	}
	t.Logf("%d handlers that were running at the freeze reached their deadline during it; %d were cut short with ErrHandlerTimeout", checked, cut)

	// Everything works again after the thaw.
	thawDB := e.dbNow()
	ticked := e.waitFor("a Leader ticks after the thaw", eventually, func() bool { _, ok := e.ticks.after(thawAt); return ok })
	handled := e.waitFor("a slow job completes after the thaw", eventually, func() bool {
		for _, runs := range e.runs.all() {
			for _, r := range runs {
				if r.queue == "slow" && r.start.After(thawAt) && !r.end.IsZero() && r.err == nil {
					return true
				}
			}
		}
		return false
	})
	beat := e.waitFor("a and c beat in the registry after the thaw", eventually, func() bool {
		return e.queryInt(`SELECT count(*)::int FROM `+e.schema+`.instance WHERE name IN ('a', 'c') AND stopped_on IS NULL AND heartbeat_on > $1`, thawDB) == 2
	})
	t.Logf("after the thaw: leader ticks after %s, a slow job completes after %s, registry beats after %s",
		ticked.Round(time.Millisecond), handled.Round(time.Millisecond), beat.Round(time.Millisecond))

	drainStart := time.Now()
	for e.unfinished("slow", "hb") != 0 {
		if time.Since(drainStart) > expireIn+2*monitorEvery+eventually {
			t.Fatalf("jobs still unfinished %s after the thaw: %v; runs of those jobs:\n%s",
				time.Since(thawAt).Round(time.Millisecond), e.counts(), e.describeUnfinished(thawAt, "slow", "hb"))
		}
		time.Sleep(20 * time.Millisecond)
	}
	took := time.Since(drainStart)
	cnt := e.counts()
	for _, q := range []string{"slow", "hb"} {
		total := 0
		for _, sc := range cnt[q] {
			total += sc.n
		}
		if cnt[q][abay.JobCompleted].n != total {
			t.Errorf("%s: %d jobs, %d completed: %v", q, total, cnt[q][abay.JobCompleted].n, cnt[q])
		}
	}

	// Runs of one job at the same time, after the thaw.
	overlaps := map[string]int{}
	longest := map[string]time.Duration{}
	claimLost := 0
	for _, runs := range e.runs.all() {
		for i, r := range runs {
			if errors.Is(r.cause, abay.ErrClaimLost) {
				claimLost++
			}
			for _, s := range runs[i+1:] {
				end := r.end
				if end.IsZero() {
					end = time.Now()
				}
				if s.start.Before(end) {
					overlaps[r.queue]++
					longest[r.queue] = max(longest[r.queue], end.Sub(s.start))
					if r.queue == "slow" && r.start.Before(frozeAt) {
						t.Errorf("slow job %s ran again at +%s after the thaw while its run from before the freeze was still going",
							r.id, s.start.Sub(thawAt).Round(time.Millisecond))
					}
				}
			}
		}
	}
	t.Logf("drained %s after the thaw: slow %v, hb %v; hb handlers cancelled with ErrClaimLost %d; runs of one job overlapping: %v (longest %v)",
		took.Round(time.Millisecond), cnt["slow"], cnt["hb"], claimLost, overlaps, longest)
	t.Logf("leader ticks %v", e.ticks.count())
	e.reportEvents()
	e.finish()
	t.Logf("wall time %s", time.Since(start).Round(time.Millisecond))
}
