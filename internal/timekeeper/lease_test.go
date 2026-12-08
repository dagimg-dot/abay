package timekeeper_test

import (
	"context"
	"encoding/json"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/dagimg-dot/abay"
	"github.com/dagimg-dot/abay/internal/claimtimer"
	"github.com/dagimg-dot/abay/internal/claimtimer/clocktest"
	"github.com/dagimg-dot/abay/internal/plans"
	"github.com/dagimg-dot/abay/internal/timekeeper"
)

// scheduleSecondTest.ts:935 'sends each occurrence once while one instance holds the claim'.
func TestSecondPrecisionWhileLeaseLasts(t *testing.T) {
	e := newEnv(t, t0)
	e.createQueue("every5", abay.QueueOptions{})
	e.createQueue("minute", abay.QueueOptions{})
	e.createQueue("unprecise", abay.QueueOptions{})
	tk := e.newTK()
	e.start(tk)
	e.store("every5", "*/5 * * * * *", nil, timekeeper.Options{Precision: "second"})
	e.store("minute", "0 * * * * *", nil, timekeeper.Options{Precision: "second"})
	e.store("unprecise", "* * * * * *", nil, timekeeper.Options{})

	e.advanceTo(t0.Add(152 * second))

	fives := grid(t0, t0.Add(150*second), 5*second)
	if n := e.jobs("every5"); n != len(fives) {
		t.Errorf("every5: %d jobs, want %d", n, len(fives))
	}
	if got := e.sentOn("every5", ""); !got.Equal(fives[len(fives)-1]) {
		t.Errorf("every5 cursor %v", got)
	}
	// Ticks filed each occurrence at its own second, except the ones the pass at T0+30 caught up.
	got := e.createdOn("every5")
	if want := grid(t0.Add(30*second), t0.Add(150*second), 5*second); !equalTimes(got[6:], want) {
		t.Errorf("every5 filed at %s", fmtTimes(got))
	}
	// A seconds field that is only 0 stays with the pass; without precision second, a minute.
	if n := e.jobs("minute"); n != 2 {
		t.Errorf("minute: %d", n)
	}
	if n := e.jobs("unprecise"); n != 2 {
		t.Errorf("unprecise: %d", n)
	}
	noErrors(t, e.rec)
}

// scheduleSecondTest.ts:437 'evaluates every second while the lease lasts and nothing once it has
// run out', 585 'stops waking once the lease has run out'.
func TestSecondPrecisionStopsWhenLeaseLapses(t *testing.T) {
	e := newEnv(t, t0)
	e.createQueue("q", abay.QueueOptions{})
	e.store("q", "* * * * * *", nil, timekeeper.Options{Precision: "second"})
	tk := e.newTK()
	e.start(tk)
	e.advanceTo(t0.Add(40 * second))
	if n := e.jobs("q"); n != 40 {
		t.Fatalf("while the lease lasts: %d jobs", n)
	}
	if _, timers := tk.Quiet(); timers != 3 {
		t.Fatalf("timers %d, want claim, skew and the per-second tick", timers)
	}
	// Another holder stamps the claim far ahead, so this instance's lease runs out at T0+60 and is
	// not renewed.
	e.exec(`UPDATE `+e.schema+`.version SET cron_on = $1`, t0.Add(time.Hour))
	e.advanceTo(t0.Add(61 * second))
	lapsed := e.jobs("q")
	if lapsed < 59 || lapsed > 60 {
		t.Fatalf("at the end of the lease: %d jobs", lapsed)
	}
	e.advanceTo(t0.Add(120 * second))
	if n := e.jobs("q"); n != lapsed {
		t.Errorf("after the lease ran out: %d jobs, was %d", n, lapsed)
	}
	if _, timers := tk.Quiet(); timers != 2 {
		t.Errorf("timers %d after the lease, want the claim and skew timers only", timers)
	}
	noErrors(t, e.rec)
}

// scheduleSecondTest.ts:1119 'sends each occurrence once across two instances when the one holding
// the claim stops'.
func TestSecondPrecisionHandoffNoDuplicates(t *testing.T) {
	e := newEnv(t, t0)
	e.createQueue("every", abay.QueueOptions{})
	x := e.newTK()
	e.start(x)
	y := e.newTK()
	e.start(y)
	e.store("every", "* * * * * *", nil, timekeeper.Options{Precision: "second"})

	e.advanceTo(t0.Add(45 * second))
	x.Stop()
	e.advanceTo(t0.Add(150 * second))

	if n := e.jobs("every"); n != 150 {
		t.Errorf("%d jobs, want 150", n)
	}
	if got := e.sentOn("every", ""); !got.Equal(t0.Add(150 * second)) {
		t.Errorf("cursor %v", got)
	}
	noErrors(t, e.rec)
}

// scheduleSecondTest.ts:1031 'sends one job for an outage under once and none under skip, then
// resumes'.
func TestSecondPrecisionOutage(t *testing.T) {
	e := newEnv(t, t0)
	e.createQueue("once", abay.QueueOptions{})
	e.createQueue("skip", abay.QueueOptions{})
	x := e.newTK()
	e.start(x)
	e.store("once", "* * * * * *", nil, timekeeper.Options{Precision: "second", Missed: "once"})
	e.store("skip", "* * * * * *", nil, timekeeper.Options{Precision: "second"})
	e.advanceTo(t0.Add(40 * second))
	x.Stop()

	restart := t0.Add(10 * minute)
	e.jump(restart)
	y := e.newTK()
	e.start(y)
	if o, s := e.jobs("once"), e.jobs("skip"); o != 41 || s != 40 {
		t.Fatalf("after the outage: once %d skip %d, want 41 and 40", o, s)
	}
	if !e.sentOn("once", "").Equal(restart) || !e.sentOn("skip", "").Equal(restart) {
		t.Errorf("cursors %v %v, want %v", e.sentOn("once", ""), e.sentOn("skip", ""), restart)
	}
	e.advanceTo(restart.Add(3 * second))
	if o, s := e.jobs("once"), e.jobs("skip"); o != 44 || s != 43 {
		t.Errorf("resumed: once %d skip %d, want 44 and 43", o, s)
	}
}

// scheduleSecondTest.ts:1000 'sends nothing after an unschedule, and the new definition after an
// edit, from the next tick'.
func TestUnscheduleAndEditFromNextTick(t *testing.T) {
	e := newEnv(t, t0)
	e.createQueue("removed", abay.QueueOptions{})
	e.createQueue("edited", abay.QueueOptions{})
	e.start(e.newTK())
	e.store("removed", "* * * * * *", nil, timekeeper.Options{Precision: "second"})
	e.store("edited", "* * * * * *", map[string]int{"version": 1}, timekeeper.Options{Precision: "second"})
	e.advanceTo(t0.Add(40 * second))
	if n := e.jobs("removed"); n != 40 {
		t.Fatalf("removed: %d", n)
	}
	if err := timekeeper.Remove(e.ctx, e.pool, e.schema, "removed", ""); err != nil {
		t.Fatal(err)
	}
	e.store("edited", "* * * * * *", map[string]int{"version": 2}, timekeeper.Options{Precision: "second"})
	e.advanceTo(t0.Add(45 * second))
	if n := e.jobs("removed"); n != 40 {
		t.Errorf("removed kept sending: %d", n)
	}
	rows, err := e.pool.Query(e.ctx, `SELECT data->>'version', count(*)::int FROM `+e.schema+`.job WHERE name = 'edited' GROUP BY 1 ORDER BY 1`)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]int{}
	for rows.Next() {
		var v string
		var n int
		_ = rows.Scan(&v, &n)
		got[v] = n
	}
	rows.Close()
	if got["1"] != 40 || got["2"] != 5 {
		t.Errorf("edited: %v, want 40 of version 1 and 5 of version 2", got)
	}
	noErrors(t, e.rec)
}

// Deleting a queue removes its schedules by the foreign key's cascade, and the lease and the pass
// carry on with the others, for a queue in the shared table and one with its own table.
func TestDeleteQueueCascadesAndPassSurvives(t *testing.T) {
	e := newEnv(t, t0)
	e.createQueue("shared", abay.QueueOptions{})
	e.createQueue("own", abay.QueueOptions{Partition: true})
	e.createQueue("stay", abay.QueueOptions{})
	for _, q := range []string{"shared", "own", "stay"} {
		e.store(q, "* * * * * *", nil, timekeeper.Options{Precision: "second"})
	}
	tk := e.newTK()
	e.start(tk)
	e.advanceTo(t0.Add(35 * second))
	if tk.CachedSeconds() != 3 {
		t.Fatalf("cached %d", tk.CachedSeconds())
	}
	for _, q := range []string{"shared", "own"} {
		if err := e.client.DeleteQueue(e.ctx, q); err != nil {
			t.Fatalf("DeleteQueue %s: %v", q, err)
		}
	}
	if left, _ := timekeeper.List(e.ctx, e.pool, e.schema, timekeeper.ListOptions{}); len(left) != 1 || left[0].Name != "stay" {
		t.Fatalf("schedules after deleting their queues: %+v", left)
	}
	e.advanceTo(t0.Add(100 * second))
	if n := e.jobs("stay"); n != 100 {
		t.Errorf("stay: %d jobs, want 100", n)
	}
	if tk.CachedSeconds() != 1 {
		t.Errorf("cached %d after the deletes", tk.CachedSeconds())
	}
	noErrors(t, e.rec)
}

// scheduleSecondTest.ts:1068 'lets one of two statements racing on a schedule send its
// occurrences': one statement holds the schedule's row lock while a second waits on it. The second
// re-checks sent_on after the first commits, claims nothing and inserts nothing.
func TestSendStatementRace(t *testing.T) {
	e := newEnv(t, t0)
	e.createQueue("q", abay.QueueOptions{})
	e.store("q", "* * * * * *", nil, timekeeper.Options{Precision: "second"})
	s, _ := timekeeper.Get(e.ctx, e.pool, e.schema, "q", "")

	sql := plans.SendScheduledJobs(e.schema, plans.SendScheduledJobsOptions{Table: "job_common"})
	payload := func(through int) (string, string) {
		sched, _ := json.Marshal([]map[string]any{{
			"name": "q", "key": "", "cron": s.Expression, "timezone": s.TimeZone, "data": nil,
			"options": s.Options, "through": t0.Add(time.Duration(through) * second).Format(time.RFC3339Nano),
		}})
		var jobs []map[string]any
		for i := 1; i <= through; i++ {
			jobs = append(jobs, map[string]any{"name": "q", "scheduleKey": "", "occurrence": t0.Add(time.Duration(i) * second).Format(time.RFC3339Nano)})
		}
		jb, _ := json.Marshal(jobs)
		return string(sched), string(jb)
	}

	first, err := e.pool.Acquire(e.ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Release()
	tx, err := first.Begin(e.ctx)
	if err != nil {
		t.Fatal(err)
	}
	s1, j1 := payload(3)
	if _, err := tx.Exec(e.ctx, sql, s1, j1); err != nil {
		t.Fatal(err)
	}

	type result struct {
		claimed []bool
		err     error
	}
	done := make(chan result, 1)
	go func() {
		s2, j2 := payload(5)
		rows, err := e.pool.Query(context.Background(), sql, s2, j2)
		if err != nil {
			done <- result{err: err}
			return
		}
		var r result
		for rows.Next() {
			var name string
			var key, id *string
			var prev *time.Time
			var claimed, inserted, due *bool
			if err := rows.Scan(&name, &key, &prev, &claimed, &id, &inserted, &due); err != nil {
				r.err = err
				break
			}
			if id == nil {
				r.claimed = append(r.claimed, *claimed)
			}
		}
		rows.Close()
		done <- r
	}()

	select {
	case r := <-done:
		t.Fatalf("second statement did not wait for the first: %+v", r)
	case <-time.After(300 * time.Millisecond):
	}
	if err := tx.Commit(e.ctx); err != nil {
		t.Fatal(err)
	}
	r := <-done
	if r.err != nil {
		t.Fatal(r.err)
	}
	if !slices.Equal(r.claimed, []bool{false}) {
		t.Errorf("second statement claimed %v, want [false]", r.claimed)
	}
	if n := e.jobs("q"); n != 3 {
		t.Errorf("%d jobs, want 3", n)
	}
	if got := e.sentOn("q", ""); !got.Equal(t0.Add(3 * second)) {
		t.Errorf("cursor %v", got)
	}
}

// Two instances that both believe they hold the lease, as at a handoff where the old holder's tick
// overlaps the new holder's, evaluate and send concurrently every round. Each occurrence is
// created exactly once: the compare-and-set on sent_on serializes them.
func TestRacingTicksSendEachOccurrenceOnce(t *testing.T) {
	e := newEnv(t, t0)
	e.createQueue("sec", abay.QueueOptions{})
	e.createQueue("tick", abay.QueueOptions{Notify: true})
	e.createQueue("min", abay.QueueOptions{})
	e.store("sec", "* * * * * *", nil, timekeeper.Options{Precision: "second"})
	e.storeEvery("tick", 250*time.Millisecond, nil, timekeeper.Options{AllowBacklog: true})
	e.store("min", "* * * * *", nil, timekeeper.Options{})

	ca, cb := clocktest.New(t0), clocktest.New(t0)
	a := e.newTK(withClock(ca))
	b := e.newTK(withClock(cb))

	const rounds = 240 // a minute of 250ms steps
	now := t0
	for i := 1; i <= rounds; i++ {
		now = now.Add(250 * time.Millisecond)
		e.setDB(now)
		ca.Advance(250 * time.Millisecond)
		cb.Advance(250 * time.Millisecond)
		var wg sync.WaitGroup
		for _, tk := range []*timekeeper.Timekeeper{a, b} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if i%40 == 1 {
					// A pass now and then, both instances at once, as two claims that both went
					// through would.
					if err := tk.ForcePass(e.ctx, time.Time{}); err != nil {
						t.Errorf("ForcePass: %v", err)
					}
					return
				}
				tk.ForceSecondTick(e.ctx)
				tk.ForceEveryTick(e.ctx, 250*time.Millisecond)
			}()
		}
		wg.Wait()
	}

	// Both pass at the minute, which sends its occurrence; the ticks of that instant were already
	// sent and are not sent again.
	var wg sync.WaitGroup
	for _, tk := range []*timekeeper.Timekeeper{a, b} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := tk.ForcePass(e.ctx, time.Time{}); err != nil {
				t.Errorf("ForcePass: %v", err)
			}
		}()
	}
	wg.Wait()

	end := now
	// The every schedule is first seen by the pass at round 1 and sent at every step from then on.
	if got, want := e.createdOn("tick"), grid(t0, end, 250*time.Millisecond); !equalTimes(got, want) {
		t.Errorf("tick: %s, want %s", fmtTimes(got), fmtTimes(want))
	}
	if got, want := e.createdOn("sec"), grid(t0, end, time.Second); !equalTimes(got, want) {
		t.Errorf("sec: %s, want %s", fmtTimes(got), fmtTimes(want))
	}
	if n := e.jobs("min"); n != 1 {
		t.Errorf("min: %d jobs, want 1", n)
	}
	noErrors(t, e.rec)
}

// DESIGN D8: a 250ms interval schedule files every occurrence of the epoch-aligned grid, once,
// across a lease renewal.
func TestEvery250msOnTheGrid(t *testing.T) {
	e := newEnv(t, t0)
	e.createQueue("tick", abay.QueueOptions{Notify: true})
	e.storeEvery("tick", 250*time.Millisecond, nil, timekeeper.Options{AllowBacklog: true})
	tk := e.newTK()
	e.start(tk)
	// Stored at T0, its cursor starts there (as a cron definition's does, plans.ts:2007-2026), so
	// the pass at T0 sends nothing and the ticks send every occurrence after it.
	e.advanceTo(t0.Add(70 * second))
	got := e.createdOn("tick")
	want := grid(t0, t0.Add(70*second), 250*time.Millisecond)
	if !equalTimes(got, want) {
		t.Fatalf("filed %s\nwant %s", fmtTimes(got), fmtTimes(want))
	}
	woken := 0
	for _, q := range e.rec.wokenQueues() {
		if q == "tick" {
			woken++
		}
	}
	if woken != len(want) {
		t.Errorf("Wake called %d times for %d jobs", woken, len(want))
	}
	noErrors(t, e.rec)
}

// DESIGN D8: exactly once across two instances when the holder stops, and the backlog of the
// handoff is skipped: the new holder starts from the current occurrence.
func TestEveryHandoffSkipsBacklog(t *testing.T) {
	e := newEnv(t, t0)
	e.createQueue("tick", abay.QueueOptions{Notify: true})
	x := e.newTK()
	e.start(x)
	y := e.newTK()
	e.start(y)
	e.storeEvery("tick", 250*time.Millisecond, nil, timekeeper.Options{AllowBacklog: true})

	e.advanceTo(t0.Add(40 * second))
	x.Stop()
	e.advanceTo(t0.Add(70 * second))

	// X saw it at its pass at T0+30 and ticked to T0+40. Y lost at T0 and T0+31, won at T0+61.
	want := append(grid(t0.Add(30*second-time.Millisecond), t0.Add(40*second), 250*time.Millisecond),
		grid(t0.Add(61*second-time.Millisecond), t0.Add(70*second), 250*time.Millisecond)...)
	if got := e.createdOn("tick"); !equalTimes(got, want) {
		t.Errorf("filed %s\nwant %s", fmtTimes(got), fmtTimes(want))
	}

	// A pause with nobody holding the lease: nothing is filed for it, and the next holder resumes
	// at the current occurrence.
	y.Stop()
	e.jump(t0.Add(5 * minute))
	z := e.newTK()
	e.start(z)
	e.advanceTo(t0.Add(5*minute + 2*second))
	got := e.createdOn("tick")
	tail := got[len(want):]
	if wantTail := grid(t0.Add(5*minute-time.Millisecond), t0.Add(5*minute+2*second), 250*time.Millisecond); !equalTimes(tail, wantTail) {
		t.Errorf("after the pause: %s, want %s", fmtTimes(tail), fmtTimes(wantTail))
	}
	noErrors(t, e.rec)
}

// DESIGN D8: on a short queue a tick whose job is still queued drops the next one.
func TestEveryShortPolicyKeepsOneQueued(t *testing.T) {
	e := newEnv(t, t0)
	e.createQueue("tick", abay.QueueOptions{Notify: true, Policy: abay.PolicyShort})
	e.storeEvery("tick", 250*time.Millisecond, nil, timekeeper.Options{})
	e.start(e.newTK())
	e.advanceTo(t0.Add(5 * second))
	if n := e.jobs("tick"); n != 1 {
		t.Fatalf("%d jobs queued, want 1", n)
	}
	jobs, err := e.client.Fetch(e.ctx, "tick", abay.FetchOptions{})
	if err != nil || len(jobs) != 1 {
		t.Fatalf("fetch: %d %v", len(jobs), err)
	}
	e.advanceTo(t0.Add(5*second + 250*time.Millisecond))
	if n := e.jobs("tick"); n != 2 {
		t.Errorf("after the fetch: %d jobs, want 2", n)
	}
	if s := e.sentOn("tick", ""); !s.Equal(t0.Add(5*second + 250*time.Millisecond)) {
		t.Errorf("cursor %v: dropped ticks still move it", s)
	}
}

// The jitter of a 250ms interval schedule on the real clock: how late after its grid instant each
// job's created_on (the statement's job_now()) lands. The numbers are logged, not bounded: they
// measure the runner as much as the code. TestEvery250msOnTheGrid proves the grid on a test clock.
// Here the real clock must still send every occurrence at most once: never more jobs than grid
// instants passed while it ran, plus the start pass's job.
func TestEveryJitterRealClock(t *testing.T) {
	if testing.Short() {
		t.Skip("real-clock test")
	}
	const every = 250 * time.Millisecond
	e := newEnv(t, time.Time{})
	e.createQueue("tick", abay.QueueOptions{Notify: true})
	e.storeEvery("tick", every, nil, timekeeper.Options{AllowBacklog: true})
	tk := e.newTK(withClock(claimtimer.System()))
	began := time.Now()
	if err := tk.Start(e.ctx); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(30 * time.Second)
	for e.jobs("tick") < 16 {
		if time.Now().After(deadline) {
			t.Fatalf("%d jobs after 30s on a 250ms interval", e.jobs("tick"))
		}
		time.Sleep(50 * time.Millisecond)
	}
	tk.Stop()
	ran := time.Since(began)

	got := e.createdOn("tick")
	// One of slack for this process's clock against the server's.
	if most := 2 + int(ran/every); len(got) > most {
		t.Errorf("%d jobs in %s on a %s interval, want at most %d: an occurrence was sent twice", len(got), ran, every, most)
	}
	// The first job is the start pass's, sent whenever the pass ran; the rest are ticks. A tick is
	// timed on this process's clock plus the skew it measured (to the millisecond), while
	// created_on is the server's clock, so a job can be stamped a fraction of a millisecond before
	// its instant: each tick is matched to the nearest grid instant and its offset is signed. A
	// tick late by more than half the interval matches the next instant, and a late tick that
	// sends a backlog stamps several jobs alike; both are counted, not failed.
	var offsets []time.Duration
	seen := map[time.Time]bool{}
	early, shared := time.Duration(0), 0
	for _, c := range got[1:] {
		occ := timekeeper.EveryLatest(c.Add(every/2), every)
		if seen[occ] {
			shared++
		}
		seen[occ] = true
		o := c.Sub(occ)
		early = min(early, o)
		offsets = append(offsets, max(o, -o))
	}
	slices.Sort(offsets)
	var sum time.Duration
	for _, o := range offsets {
		sum += o
	}
	p50, p90, worst := offsets[len(offsets)/2], offsets[len(offsets)*9/10], offsets[len(offsets)-1]
	t.Logf("250ms interval, %d ticks in %s, |created_on - grid instant|: mean %s, p50 %s, p90 %s, max %s; earliest %s; %d stamped like an earlier one",
		len(offsets), ran.Round(time.Millisecond), sum/time.Duration(len(offsets)), p50, p90, worst, early, shared)
	noErrors(t, e.rec)
}
