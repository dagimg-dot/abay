package crash

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"sort"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dagimg-dot/abay"
)

// Environment of a child process, besides envChild.
const (
	envChildURL  = "ABAY_CRASH_URL"
	envChildName = "ABAY_CRASH_NAME"
)

// TestChildProcess is the client TestClientKill runs in a child process: the same test binary,
// started again with envChild naming its role. It reports what it holds on stdout, one line each,
// and runs until it is killed. It skips in a normal run.
func TestChildProcess(t *testing.T) {
	role := os.Getenv(envChild)
	if role == "" {
		t.Skip("runs only as TestClientKill's child process")
	}
	say := func(format string, args ...any) { fmt.Printf("child: "+format+"\n", args...) }
	url, name := os.Getenv(envChildURL), os.Getenv(envChildName)
	ctx := context.Background()
	c, err := abay.New(abay.Config{
		ConnString:          url,
		InstanceName:        name,
		SuperviseInterval:   monitorEvery,
		MonitorInterval:     monitorEvery,
		CronMonitorInterval: cronEvery,
		InstanceHeartbeat:   instanceBeat,
		OnError:             func(err error) { fmt.Fprintln(os.Stderr, "child OnError:", err) },
	})
	if err != nil {
		say("error %v", err)
		return
	}
	if err := c.Start(ctx); err != nil {
		say("error %v", err)
		return
	}
	say("started %s", c.InstanceID())
	if role == "holder" {
		var once sync.Once
		if _, err := c.Leader(ctx, "lead", leaderInterval, func(context.Context) error {
			once.Do(func() { say("leader") })
			return nil
		}, abay.LeaderOptions{LeaseTTL: leaseTTL}); err != nil {
			say("error %v", err)
		}
		hold := func(ctx context.Context, job *abay.Job) error {
			say("holds %s %s %d", job.Name, job.ID, job.RetryCount)
			<-ctx.Done()
			return ctx.Err()
		}
		if _, err := c.WorkJob(ctx, "held", hold, abay.WorkOptions{LocalConcurrency: 3, PollingInterval: pollEvery}); err != nil {
			say("error %v", err)
		}
		if _, err := c.WorkJob(ctx, "hbheld", hold, abay.WorkOptions{LocalConcurrency: 2, PollingInterval: pollEvery, HeartbeatRefresh: time.Second}); err != nil {
			say("error %v", err)
		}
		// A transaction left open: a job sent in it and a job fetched in it, neither committed.
		pool, err := pgxpool.New(ctx, url)
		if err != nil {
			say("error %v", err)
			return
		}
		tx, err := pool.Begin(ctx)
		if err != nil {
			say("error %v", err)
			return
		}
		sent, err := c.Send(ctx, "txheld", nil, abay.SendOptions{DB: tx})
		if err != nil {
			say("error %v", err)
			return
		}
		jobs, err := c.Fetch(ctx, "fetchheld", abay.FetchOptions{DB: tx})
		if err != nil || len(jobs) != 1 {
			say("error fetch in a transaction: %d jobs, %v", len(jobs), err)
			return
		}
		say("tx %s %s", sent, jobs[0].ID)
	}
	select {}
}

// child is a client running in a child process.
type child struct {
	cmd   *exec.Cmd
	lines chan string

	mu     sync.Mutex
	stderr bytes.Buffer
}

func (ch *child) Write(p []byte) (int, error) {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	return ch.stderr.Write(p)
}

// startChild starts the test binary again as a client in role, named name, on the test's server.
// It is killed when the test ends if it is still running.
func (e *env) startChild(role, name string) *child {
	e.t.Helper()
	ch := &child{lines: make(chan string, 100)}
	ch.cmd = exec.Command(os.Args[0], "-test.run=^TestChildProcess$", "-test.count=1", "-test.timeout=30m")
	ch.cmd.Env = append(os.Environ(),
		envChild+"="+role,
		envChildURL+"="+e.p.url("application_name="+app(name), "synchronous_commit=local", "pool_max_conns=8"),
		envChildName+"="+name)
	ch.cmd.Stderr = ch
	out, err := ch.cmd.StdoutPipe()
	if err != nil {
		e.t.Fatal(err)
	}
	if err := ch.cmd.Start(); err != nil {
		e.t.Fatal(err)
	}
	go func() {
		sc := bufio.NewScanner(out)
		for sc.Scan() {
			if line, ok := strings.CutPrefix(sc.Text(), "child: "); ok {
				ch.lines <- line
			}
		}
		close(ch.lines)
	}()
	e.t.Cleanup(func() {
		if ch.cmd.ProcessState == nil {
			_ = ch.cmd.Process.Kill()
			_ = ch.cmd.Wait()
		}
	})
	return ch
}

// expect reads lines until it has n starting with each of the prefixes, and returns the words of
// those lines by prefix, one line after another. A line starting "error" fails the test.
func (ch *child) expect(e *env, want map[string]int) map[string][]string {
	e.t.Helper()
	got := map[string][]string{}
	lines := map[string]int{}
	done := func() bool {
		for p, n := range want {
			if lines[p] < n {
				return false
			}
		}
		return true
	}
	timeout := time.After(eventually)
	for !done() {
		select {
		case line, ok := <-ch.lines:
			if !ok {
				e.t.Fatalf("child exited; stderr:\n%s", ch.stderrText())
			}
			if strings.HasPrefix(line, "error") {
				e.t.Fatalf("child: %s\nstderr:\n%s", line, ch.stderrText())
			}
			for p := range want {
				if strings.HasPrefix(line, p) {
					got[p] = append(got[p], strings.Fields(line)...)
					lines[p]++
				}
			}
		case <-timeout:
			e.t.Fatalf("child did not report %v within %s, got %v; stderr:\n%s", want, eventually, got, ch.stderrText())
		}
	}
	return got
}

func (ch *child) stderrText() string {
	ch.mu.Lock()
	defer ch.mu.Unlock()
	return ch.stderr.String()
}

// kill sends SIGKILL and waits for the process to end.
func (ch *child) kill() time.Time {
	at := time.Now()
	_ = ch.cmd.Process.Signal(syscall.SIGKILL)
	_ = ch.cmd.Wait()
	return at
}

// TestClientKill runs a client in a child process and kills it with SIGKILL while its handlers hold
// jobs (some with heartbeats), while it has a transaction open with a send and a fetch in it, and
// while it holds a Leader's lease and the scheduler's claim. A client in the test process must take
// the jobs over after their expiry or missed heartbeat, find the transaction's work rolled back,
// win the lease after its TTL and the claim after its interval, and see the dead instance's row go
// quiet. A second life of the child under the same name then counts the crash.
func TestClientKill(t *testing.T) {
	requireCrash(t)
	start := time.Now()
	p := startPG(t, pgOptions{name: "client", image: image18, port: 5523})
	e := newEnv(t, p)
	// The surviving client tries the scheduler's claim at three times the child's interval. The
	// claim goes to an instance only when the last one is older than its own interval, so while the
	// child lives and claims every cronEvery, this client never wins it.
	survivorCron := 3 * cronEvery
	// The child holds the held jobs from its start until the kill, about survivorCron + cronEvery
	// later; their expiry is twice that, so they are still the child's first attempt at the kill.
	heldExpire := 2 * (survivorCron + cronEvery)
	s := e.start("s", e.config("s", func(cfg *abay.Config) { cfg.CronMonitorInterval = survivorCron }))
	retries := abay.Ptr(5)
	e.createQueue(s, "held", abay.QueueOptions{RetryLimit: retries, ExpireIn: heldExpire})
	e.createQueue(s, "hbheld", abay.QueueOptions{RetryLimit: retries, ExpireIn: 5 * time.Minute, Heartbeat: hbEvery})
	e.createQueue(s, "fetchheld", abay.QueueOptions{RetryLimit: retries, ExpireIn: 5 * time.Minute})
	e.createQueue(s, "txheld", abay.QueueOptions{})
	e.createQueue(s, "tick", abay.QueueOptions{Notify: true, Policy: abay.PolicyShort})
	ctx, cancel := context.WithTimeout(context.Background(), eventually)
	defer cancel()
	if err := s.ScheduleEvery(ctx, "tick", 500*time.Millisecond, nil, abay.ScheduleOptions{}); err != nil {
		t.Fatal(err)
	}
	held, _ := s.Insert(ctx, "held", make([]abay.JobInsert, 3), abay.InsertOptions{})
	hbHeld, _ := s.Insert(ctx, "hbheld", make([]abay.JobInsert, 2), abay.InsertOptions{})
	fetchHeld, _ := s.Insert(ctx, "fetchheld", make([]abay.JobInsert, 1), abay.InsertOptions{})
	if len(held) != 3 || len(hbHeld) != 2 || len(fetchHeld) != 1 {
		t.Fatalf("Insert: %d, %d, %d jobs", len(held), len(hbHeld), len(fetchHeld))
	}

	kid := e.startChild("holder", "kid")
	got := kid.expect(e, map[string]int{"started": 1, "leader": 1, "holds held": 3, "holds hbheld": 2, "tx": 1})
	kidID := got["started"][1]
	sentInTx, fetchedInTx := got["tx"][1], got["tx"][2]
	// Each "holds" line is: holds <queue> <id> <retry count>. The child must hold every inserted
	// job of the queue, each once, as its first attempt.
	for _, x := range []struct {
		queue string
		ids   []string
	}{{"held", held}, {"hbheld", hbHeld}} {
		f := got["holds "+x.queue]
		holds := map[string]string{}
		for i := 0; i+3 < len(f); i += 4 {
			holds[f[i+2]] += f[i+3] + " "
		}
		for _, id := range x.ids {
			if holds[id] != "0 " {
				t.Fatalf("the child holds %s jobs %v (id: retry counts), want each of %v once at retry 0", x.queue, holds, x.ids)
			}
		}
	}
	childUp := time.Now()

	// The survivor works every queue and competes for the lease.
	handle := func(ctx context.Context, jobs []*abay.Job) error {
		for _, j := range jobs {
			e.runs.end(e.runs.begin("s", j), ctx, nil)
		}
		return nil
	}
	for _, q := range []string{"held", "hbheld", "fetchheld", "txheld", "tick"} {
		e.work(s, q, handle, abay.WorkOptions{PollingInterval: pollEvery})
	}
	if _, err := s.Leader(ctx, "lead", leaderInterval, e.ticks.fn("s"), abay.LeaderOptions{LeaseTTL: leaseTTL}); err != nil {
		t.Fatal(err)
	}
	// The survivor's own claim from its start lasts survivorCron; past that the child holds the
	// claim alone.
	time.Sleep(time.Until(childUp.Add(survivorCron + cronEvery)))
	if _, ok := e.ticks.after(start); ok {
		t.Fatalf("the survivor ticked as Leader while the child held the lease")
	}

	killDB := e.dbNow()
	killAt := kid.kill()
	t.Logf("killed the child (instance %s) holding 3 jobs, 2 jobs with heartbeats, a transaction, the lease and the claim", kidID)

	since := func() time.Duration { return time.Since(killAt).Round(time.Millisecond) }
	var mu sync.Mutex
	report := map[string]string{}
	var wg sync.WaitGroup
	check := func(what string, cond func() (bool, string)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			deadline := time.Now().Add(eventually)
			for {
				ok, msg := cond()
				if ok {
					mu.Lock()
					report[what] = fmt.Sprintf("%s%s", since(), msg)
					mu.Unlock()
					return
				}
				if time.Now().After(deadline) {
					t.Errorf("after the kill, %s: not within %s%s", what, eventually, msg)
					return
				}
				time.Sleep(20 * time.Millisecond)
			}
		}()
	}
	takenOver := func(queue string, ids []string, attempt int) func() (bool, string) {
		return func() (bool, string) {
			for _, id := range ids {
				if len(e.runs.of(id)) == 0 {
					return false, ""
				}
			}
			for _, id := range ids {
				if r := e.runs.of(id)[0]; r.retry != attempt {
					t.Errorf("%s job %s taken over at attempt %d, want %d (its run started %+.3fs from the kill)", queue, id, r.retry, attempt, r.start.Sub(killAt).Seconds())
				}
			}
			return true, ""
		}
	}
	check("the held jobs are taken over after their expiry ("+heldExpire.String()+" from their fetch)", takenOver("held", held, 1))
	check("the jobs with heartbeats are taken over after a missed heartbeat ("+hbEvery.String()+"; expiry 5m)", takenOver("hbheld", hbHeld, 1))
	check("the job fetched in the open transaction is fetched again as its first attempt", takenOver("fetchheld", fetchHeld, 0))
	check("the survivor wins the Leader lease (TTL "+leaseTTL.String()+")", func() (bool, string) {
		_, ok := e.ticks.after(killAt)
		return ok, ""
	})
	check("the survivor wins the scheduler's claim (its interval "+survivorCron.String()+")", func() (bool, string) {
		if e.queryInt(`SELECT count(*)::int FROM `+e.schema+`.job WHERE name = 'tick' AND created_on > $1::timestamptz + $2::interval`,
			killDB, fmt.Sprintf("%d milliseconds", 2*500)) > 0 {
			return true, ""
		}
		var age float64
		var ticks int
		_ = e.retry(func(ctx context.Context) error {
			return e.pool.QueryRow(ctx, `SELECT COALESCE(EXTRACT(EPOCH FROM now() - (SELECT cron_on FROM `+e.schema+`.version))::float8, -1),
          (SELECT count(*)::int FROM `+e.schema+`.job WHERE name = 'tick')`).Scan(&age, &ticks)
		})
		return false, fmt.Sprintf(" (the cron claim was stamped %.1fs ago; %d tick jobs in all)", age, ticks)
	})
	check("the child's registry row is no longer live (heartbeat "+instanceBeat.String()+", three missed)", func() (bool, string) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		ins, err := s.GetInstances(ctx, abay.GetInstancesOptions{})
		if err != nil {
			return false, ""
		}
		for _, in := range ins {
			if in.ID == kidID {
				return !in.Live && in.StoppedOn == nil, ""
			}
		}
		return false, ""
	})
	wg.Wait()
	if n := e.mustInt(`SELECT count(*)::int FROM ` + e.schema + `.job WHERE name = 'txheld'`); n != 0 {
		t.Errorf("%d jobs in txheld, want none: the child's transaction (job %s) never committed", n, sentInTx)
	}
	if !strings.HasPrefix(fetchedInTx, fetchHeld[0][:8]) && fetchedInTx != fetchHeld[0] {
		t.Errorf("the child fetched %s in its transaction, want %s", fetchedInTx, fetchHeld[0])
	}
	for _, k := range sortedKeys(report) {
		t.Logf("  +%s  %s", report[k], k)
	}

	// A second life under the same name counts the first as a crash.
	kid2 := e.startChild("idle", "kid")
	kid2ID := kid2.expect(e, map[string]int{"started": 1})["started"][1]
	took := e.waitFor("the second life counts one crash restart", eventually, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		ins, err := s.GetInstances(ctx, abay.GetInstancesOptions{})
		if err != nil {
			return false
		}
		for _, in := range ins {
			if in.ID == kid2ID {
				return in.CrashRestarts == 1
			}
		}
		return false
	})
	kid2.kill()
	t.Logf("the second life of kid reported CrashRestarts 1 after %s", took.Round(time.Millisecond))

	uctx, ucancel := context.WithTimeout(context.Background(), eventually)
	defer ucancel()
	if err := s.Unschedule(uctx, "tick", abay.UnscheduleOptions{}); err != nil {
		t.Fatal(err)
	}
	e.waitFor("every job finished", eventually, func() bool { return e.unfinished("held", "hbheld", "fetchheld", "tick") == 0 })
	cnt := e.counts()
	for _, q := range []string{"held", "hbheld", "fetchheld", "tick"} {
		total := 0
		for _, sc := range cnt[q] {
			total += sc.n
		}
		if cnt[q][abay.JobCompleted].n != total {
			t.Errorf("%s: %d jobs, %d completed: %v", q, total, cnt[q][abay.JobCompleted].n, cnt[q])
		}
	}
	t.Logf("accounting: held %v, hbheld %v, fetchheld %v, tick %v; leader ticks %v", cnt["held"], cnt["hbheld"], cnt["fetchheld"], cnt["tick"], e.ticks.count())
	e.reportEvents()
	e.finish()
	t.Logf("wall time %s", time.Since(start).Round(time.Millisecond))
}

func sortedKeys(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
