package supervisor_test

import (
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dagimg-dot/abay"
	"github.com/dagimg-dot/abay/internal/claimtimer"
	"github.com/dagimg-dot/abay/internal/supervisor"
	"github.com/dagimg-dot/abay/internal/testdb"
)

// bloatRows is how many jobs fillAndDrain inserts by default. With lowMinPages the primary key and
// the i11 and i14 indexes of the table pass the density check once the jobs are deleted; the heap is
// about 2 MB.
const bloatRows = 10000

// lowMinPages lowers the check's page floor so bloatRows bloats an index. The default floor of 128
// pages needs about 60,000 jobs, which one test in the root package uses.
var lowMinPages = supervisor.ReindexOptions{MinPages: abay.Ptr(16)}

// fillAndDrain bloats queue's job table: it inserts rows jobs with spread start_after values, so
// btree deduplication cannot compress them, deletes them, and vacuums the table until the
// statistics the check reads show the deleted entries gone. A vacuum cannot remove rows an older
// snapshot elsewhere in the database can still see, so it repeats until one could.
func (e *env) fillAndDrain(queue string, rows int) {
	e.t.Helper()
	table := e.table(queue)
	e.exec(`INSERT INTO `+e.schema+`.job (id, name, data, start_after, keep_until, policy)
		SELECT gen_random_uuid(), $1, '{}'::jsonb, now() + (random() * interval '1 day'), now() + interval '14 days', 'standard'
		FROM generate_series(1, $2::int)`, queue, rows)
	e.exec(`DELETE FROM `+e.schema+`.job WHERE name = $1`, queue)
	e.vacuumUntil(table, func() bool {
		return e.int(`SELECT COALESCE(sum(reltuples), -1)::int FROM pg_class
			WHERE oid = to_regclass($1)`, e.schema+"."+table+"_pkey") == 0
	})
}

// vacuumUntil runs VACUUM (ANALYZE) on table until done holds, for at most 30 seconds.
func (e *env) vacuumUntil(table string, done func() bool) {
	e.t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		e.exec(`VACUUM (ANALYZE) ` + e.schema + `.` + table)
		if done() {
			return
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("vacuum of %s never reached the wanted statistics", table)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// indexBytes returns an index's size, or -1 when it does not exist.
func (e *env) indexBytes(name string) int64 {
	e.t.Helper()
	var n int64
	if err := e.pool.QueryRow(bg, `SELECT COALESCE(pg_relation_size(to_regclass($1)), -1)`, e.schema+"."+name).Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	return n
}

// relfilenode returns an index's file node, which every rebuild changes.
func (e *env) relfilenode(name string) int {
	e.t.Helper()
	return e.int(`SELECT relfilenode::int FROM pg_class WHERE oid = to_regclass($1)`, e.schema+"."+name)
}

// valid reports whether an index exists and is valid.
func (e *env) valid(name string) bool {
	e.t.Helper()
	return e.int(`SELECT count(*) FROM pg_index WHERE indexrelid = to_regclass($1) AND indisvalid`, e.schema+"."+name) == 1
}

// reindexOn returns version.reindex_on, nil when unset.
func (e *env) reindexOn() *time.Time {
	e.t.Helper()
	var on *time.Time
	if err := e.pool.QueryRow(bg, `SELECT reindex_on FROM `+e.schema+`.version`).Scan(&on); err != nil {
		e.t.Fatal(err)
	}
	return on
}

// stub creates an invalid index named name on table, as an interrupted REINDEX CONCURRENTLY
// leaves one.
func (e *env) stub(table, name string) {
	e.t.Helper()
	e.exec(`CREATE INDEX ` + name + ` ON ` + e.schema + `.` + table + ` (name, start_after)`)
	e.exec(`UPDATE pg_index SET indisvalid = false WHERE indexrelid = to_regclass($1)`, e.schema+"."+name)
}

// commands runs supervisor.ReindexCommands on the env's pool.
func (e *env) commands(opts supervisor.ReindexOptions) []string {
	e.t.Helper()
	cmds, err := supervisor.ReindexCommands(bg, e.pool, e.schema, opts)
	if err != nil {
		e.t.Fatal(err)
	}
	return cmds
}

func (e *env) reindexCmd(index string) string {
	return `REINDEX INDEX CONCURRENTLY ` + e.schema + `."` + index + `"`
}

func (e *env) dropCmd(index string) string {
	return `DROP INDEX CONCURRENTLY IF EXISTS ` + e.schema + `."` + index + `"`
}

// bloatWarnings returns the WarningIndexBloat warnings the log holds.
func (l *errorLog) bloatWarnings() []warning {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []warning
	for _, w := range l.warnings {
		if w.kind == supervisor.WarningIndexBloat {
			out = append(out, w)
		}
	}
	return out
}

func warnedIndexes(ws []warning) []string {
	var names []string
	for _, w := range ws {
		names = append(names, w.data["name"].(string))
	}
	slices.Sort(names)
	return names
}

// opCounter counts the statements of the given operations a Supervisor runs, by operation.
type opCounter struct {
	mu  sync.Mutex
	ops map[string]int
}

func countOps(s *supervisor.Supervisor) *opCounter {
	c := &opCounter{ops: map[string]int{}}
	supervisor.SetBeforeStatement(s, func(_ context.Context, op, _ string, _ []string) error {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.ops[op]++
		return nil
	})
	return c
}

func (c *opCounter) get(op string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ops[op]
}

// fakeClock is a Supervisor clock that moves only when the test moves it. The tests here never start
// the background timer, so NewTimer is never called.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) NewTimer(time.Duration) claimtimer.ClockTimer { panic("fakeClock has no timers") }

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// The density check finds the indexes a drained backlog left bloated, and a pass that only checks
// warns about each of them once while it stays bloated, with the reason, and leaves both the
// indexes and the shared claim alone.
func TestReindexDetectOnlyWarnsOncePerIndex(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("churn", abay.QueueOptions{})
	clock := &fakeClock{now: time.Now()}
	s, log := e.sup(supervisor.Config{NoIndexRebuild: true, Reindex: lowMinPages, ReindexInterval: time.Minute, Clock: clock})
	ops := countOps(s)

	if got := e.commands(lowMinPages); len(got) != 0 {
		t.Fatalf("commands on a fresh install = %v, want none", got)
	}
	e.fillAndDrain("churn", bloatRows)
	before := e.indexBytes("job_common_i11")

	supervise(t, s)
	first := log.bloatWarnings()
	names := warnedIndexes(first)
	for _, want := range []string{"job_common_i11", "job_common_pkey"} {
		if !slices.Contains(names, want) {
			t.Fatalf("warned about %v, want %s among them", names, want)
		}
	}
	for _, w := range first {
		if !strings.Contains(w.msg, "automatic reindexing is disabled") || !strings.Contains(w.msg, "is bloated") {
			t.Errorf("warning message %q does not give the reason", w.msg)
		}
		for _, k := range []string{"pages", "entries", "bytes"} {
			if _, ok := w.data[k].(int64); !ok {
				t.Errorf("warning data %s = %T, want int64", k, w.data[k])
			}
		}
		if w.data["table"] != "job_common" || w.data["owned"] != true {
			t.Errorf("warning data = %v, want table job_common and owned", w.data)
		}
	}
	if got := first[0].data["bytes"].(int64); got != e.indexBytes(first[0].data["name"].(string)) {
		t.Errorf("warning bytes = %d, want the index's size", got)
	}

	// Inside the local window the check does not run at all.
	supervise(t, s)
	if got := ops.get(supervisor.OpIndexBloat); got != 1 {
		t.Fatalf("checks after two passes in one window = %d, want 1", got)
	}
	// In the next window it runs, finds the same indexes and stays quiet about them.
	clock.advance(time.Minute)
	supervise(t, s)
	if got := ops.get(supervisor.OpIndexBloat); got != 2 {
		t.Fatalf("checks after the window passed = %d, want 2", got)
	}
	if got := len(log.bloatWarnings()); got != len(first) {
		t.Fatalf("warnings after a second check = %d, want %d", got, len(first))
	}
	if got := e.indexBytes("job_common_i11"); got != before {
		t.Fatalf("job_common_i11 is %d bytes after a check-only pass, want %d", got, before)
	}
	if on := e.reindexOn(); on != nil {
		t.Fatalf("a check-only pass claimed reindex_on (%v)", on)
	}
	if got := ops.get(supervisor.OpReindexClaim); got != 0 {
		t.Fatalf("a check-only pass ran the claim %d times", got)
	}

	// A rebuild ends the episode for the indexes it rebuilt. Bloated again, they warn again.
	if err := s.SuperviseWith(bg, supervisor.PassOptions{Reindex: abay.Ptr(true)}); err != nil {
		t.Fatal(err)
	}
	if !e.valid("job_common_i11") || e.indexBytes("job_common_i11") >= before {
		t.Fatalf("the rebuild pass left job_common_i11 at %d bytes (valid %v), want under %d", e.indexBytes("job_common_i11"), e.valid("job_common_i11"), before)
	}
	e.fillAndDrain("churn", bloatRows)
	clock.advance(time.Minute)
	supervise(t, s)
	second := warnedIndexes(log.bloatWarnings()[len(first):])
	for _, name := range names {
		if !slices.Contains(second, name) {
			t.Fatalf("warnings of the second episode = %v, want %s among them again", second, name)
		}
	}
	if errs := log.errors(); len(errs) != 0 {
		t.Fatalf("errors: %v", errs)
	}
}

// A pass that may rebuild claims the interval, rebuilds every bloated index with REINDEX INDEX
// CONCURRENTLY, and leaves each one valid, small and no longer bloated.
func TestReindexRebuildsBloatedIndexes(t *testing.T) {
	t.Parallel()
	sharedOrPartitioned(t, func(t *testing.T, partition bool) {
		e := newEnv(t)
		e.queue("churn", abay.QueueOptions{Partition: partition})
		table := e.table("churn")
		s, log := e.sup(supervisor.Config{Reindex: lowMinPages})
		e.fillAndDrain("churn", bloatRows)

		bloated := e.commands(lowMinPages)
		for _, idx := range []string{table + "_i11", table + "_pkey"} {
			if !slices.Contains(bloated, e.reindexCmd(idx)) {
				t.Fatalf("commands = %v, want %s rebuilt", bloated, idx)
			}
		}
		before := map[string]int64{}
		for _, idx := range []string{table + "_i11", table + "_pkey"} {
			before[idx] = e.indexBytes(idx)
		}

		supervise(t, s)
		for idx, size := range before {
			after := e.indexBytes(idx)
			if after >= 64*1024 || after >= size {
				t.Errorf("%s is %d bytes after the rebuild, was %d, want under 64 kB", idx, after, size)
			}
			if !e.valid(idx) {
				t.Errorf("%s is not valid after the rebuild", idx)
			}
		}
		if got := e.commands(lowMinPages); len(got) != 0 {
			t.Fatalf("commands after the rebuild = %v, want none", got)
		}
		if e.reindexOn() == nil {
			t.Fatal("the rebuild pass did not claim reindex_on")
		}
		if ws := log.bloatWarnings(); len(ws) != 0 {
			t.Fatalf("warnings for rebuilt indexes: %v", ws)
		}
		if errs := log.errors(); len(errs) != 0 {
			t.Fatalf("errors: %v", errs)
		}
	})
}

// A healthy table, full of live jobs, has nothing to rebuild.
func TestReindexLeavesHealthyIndexes(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("busy", abay.QueueOptions{})
	s, _ := e.sup(supervisor.Config{Reindex: lowMinPages})
	e.exec(`INSERT INTO `+e.schema+`.job (id, name, data, start_after, keep_until, policy)
		SELECT gen_random_uuid(), 'busy', '{}'::jsonb, now() + (random() * interval '1 day'), now() + interval '14 days', 'standard'
		FROM generate_series(1, $1::int)`, bloatRows)
	e.vacuumUntil("job_common", func() bool {
		return e.int(`SELECT relpages FROM pg_class WHERE oid = to_regclass($1)`, e.schema+".job_common_i11") > 16
	})
	if got := e.commands(lowMinPages); len(got) != 0 {
		t.Fatalf("commands on a dense table = %v, want none", got)
	}
	node := e.relfilenode("job_common_i11")
	supervise(t, s)
	if got := e.relfilenode("job_common_i11"); got != node {
		t.Fatal("the pass rebuilt a healthy index")
	}
}

// The claim gives one rebuild per interval across instances. Two Supervisors that pass at the same
// time rebuild each bloated index once between them, and a pass inside the interval rebuilds
// nothing, however bloated the indexes are.
func TestReindexClaimOncePerInterval(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("churn", abay.QueueOptions{})
	cfg := supervisor.Config{Reindex: lowMinPages}
	a, logA := e.sup(cfg)
	b, logB := e.sup(cfg)
	opsA, opsB := countOps(a), countOps(b)
	e.fillAndDrain("churn", bloatRows)
	bloated := len(e.commands(lowMinPages))

	var wg sync.WaitGroup
	for _, s := range []*supervisor.Supervisor{a, b} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			supervise(t, s)
		}()
	}
	wg.Wait()
	ra, rb := opsA.get(supervisor.OpReindex), opsB.get(supervisor.OpReindex)
	if ra+rb != bloated || (ra != 0 && rb != 0) {
		t.Fatalf("rebuilds by the two instances = %d and %d, want %d by one of them", ra, rb, bloated)
	}
	if got := e.commands(lowMinPages); len(got) != 0 {
		t.Fatalf("commands after the rebuild = %v, want none", got)
	}

	// Bloated again inside the interval: neither instance rebuilds.
	e.fillAndDrain("churn", bloatRows)
	node := e.relfilenode("job_common_i11")
	supervise(t, a)
	supervise(t, b)
	if got := e.relfilenode("job_common_i11"); got != node {
		t.Fatal("a pass inside the interval rebuilt job_common_i11")
	}
	if got := opsA.get(supervisor.OpIndexBloat) + opsB.get(supervisor.OpIndexBloat); got != 1 {
		t.Fatalf("checks = %d, want only the one the claim allowed", got)
	}

	// Once the interval has passed, whichever instance passes first rebuilds.
	e.exec(`UPDATE ` + e.schema + `.version SET reindex_on = reindex_on - interval '25 hours'`)
	supervise(t, b)
	if got := e.relfilenode("job_common_i11"); got == node {
		t.Fatal("the pass after the interval did not rebuild job_common_i11")
	}
	for _, errs := range [][]error{logA.errors(), logB.errors()} {
		if len(errs) != 0 {
			t.Fatalf("errors: %v", errs)
		}
	}
}

// Invalid _ccnew stubs of interrupted rebuilds are dropped before the rebuild, including one whose
// name PostgreSQL truncated to fit 63 bytes, and the command list drops them first.
func TestReindexDropsLeftovers(t *testing.T) {
	t.Parallel()
	sharedOrPartitioned(t, func(t *testing.T, partition bool) {
		e := newEnv(t)
		e.queue("churn", abay.QueueOptions{Partition: partition})
		table := e.table("churn")
		s, log := e.sup(supervisor.Config{Reindex: lowMinPages})
		e.fillAndDrain("churn", bloatRows)

		// PostgreSQL does not append _ccnew: it truncates the base so the name fits in 63 bytes.
		// A queue's own table is 57 characters, so its stub loses the i11.
		stub := table + "_i11_ccnew"
		if partition {
			stub = table + "_ccnew"
			if len(stub) != 63 {
				t.Fatalf("stub %s is %d bytes, want 63", stub, len(stub))
			}
		}
		e.stub(table, stub)

		cmds := e.commands(lowMinPages)
		drop := slices.Index(cmds, e.dropCmd(stub))
		first := slices.IndexFunc(cmds, func(c string) bool { return strings.HasPrefix(c, "REINDEX") })
		if drop < 0 || first < 0 || drop > first {
			t.Fatalf("commands = %v, want the drop of %s before every rebuild", cmds, stub)
		}

		supervise(t, s)
		if got := e.indexBytes(stub); got != -1 {
			t.Fatalf("stub %s is still there after the pass", stub)
		}
		if !e.valid(table+"_i11") || e.indexBytes(table+"_i11") >= 64*1024 {
			t.Fatalf("%s_i11 was not rebuilt", table)
		}
		if errs := log.errors(); len(errs) != 0 {
			t.Fatalf("errors: %v", errs)
		}
	})
}

// A failed leftover read is reported and the rebuild it precedes still runs.
func TestReindexLeftoverFailureStillRebuilds(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("churn", abay.QueueOptions{})
	s, log := e.sup(supervisor.Config{Reindex: lowMinPages})
	supervisor.SetBeforeStatement(s, func(_ context.Context, op, _ string, _ []string) error {
		if op == supervisor.OpReindexLeftovers {
			return errors.New("leftovers unreadable")
		}
		return nil
	})
	e.fillAndDrain("churn", bloatRows)
	err := s.Supervise(bg)
	var se *supervisor.Error
	if !errors.As(err, &se) || se.Op != supervisor.OpReindexLeftovers {
		t.Fatalf("Supervise = %v, want the leftover failure", err)
	}
	if e.indexBytes("job_common_i11") >= 64*1024 {
		t.Fatal("job_common_i11 was not rebuilt after the leftover failure")
	}
	if errs := log.errors(); len(errs) != 0 {
		t.Fatalf("OnError got %v; a manual pass returns its errors", errs)
	}
}

// An index over MaxIndexBytes is left to an operator and warned about. The command list applies the
// cap only when asked.
func TestReindexMaxIndexBytes(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("churn", abay.QueueOptions{})
	s, log := e.sup(supervisor.Config{Reindex: lowMinPages})
	e.fillAndDrain("churn", bloatRows)
	capped := lowMinPages
	capped.MaxIndexBytes = 1024

	if got := e.commands(lowMinPages); len(got) == 0 {
		t.Fatal("no commands without a cap")
	}
	if got := e.commands(capped); len(got) != 0 {
		t.Fatalf("commands with a 1 kB cap = %v, want none", got)
	}
	node := e.relfilenode("job_common_i11")
	if err := s.SuperviseWith(bg, supervisor.PassOptions{ReindexOptions: &capped}); err != nil {
		t.Fatal(err)
	}
	if got := e.relfilenode("job_common_i11"); got != node {
		t.Fatal("the pass rebuilt an index over MaxIndexBytes")
	}
	ws := log.bloatWarnings()
	if len(ws) == 0 {
		t.Fatal("no warning for an index over MaxIndexBytes")
	}
	for _, w := range ws {
		if !strings.Contains(w.msg, "larger than MaxIndexBytes") {
			t.Errorf("warning %q does not name the cap", w.msg)
		}
	}
}

// Force rebuilds every job index of the pass's tables, bloated or not, on every call, whatever the
// claim says, and the forced command list names every job index.
func TestReindexForce(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("tiny", abay.QueueOptions{})
	s, log := e.sup(supervisor.Config{})
	indexes := func() map[string]int {
		rows, err := e.pool.Query(bg, `SELECT i.relname, i.relfilenode::int FROM pg_index x
			JOIN pg_class i ON i.oid = x.indexrelid
			WHERE x.indrelid = to_regclass($1)`, e.schema+".job_common")
		if err != nil {
			t.Fatal(err)
		}
		m := map[string]int{}
		var name string
		var node int
		if _, err := pgx.ForEachRow(rows, []any{&name, &node}, func() error { m[name] = node; return nil }); err != nil {
			t.Fatal(err)
		}
		return m
	}

	cmds := e.commands(supervisor.ReindexOptions{Force: true})
	if len(e.commands(supervisor.ReindexOptions{})) != 0 {
		t.Fatal("a fresh install has bloat")
	}
	all := indexes()
	if len(cmds) != len(all) {
		t.Fatalf("forced commands = %d, want one per job_common index (%d)", len(cmds), len(all))
	}
	for name := range all {
		if !slices.Contains(cmds, e.reindexCmd(name)) {
			t.Fatalf("forced commands %v leave out %s", cmds, name)
		}
	}

	force := supervisor.PassOptions{ReindexOptions: &supervisor.ReindexOptions{Force: true}}
	for round := range 2 {
		before := indexes()
		if err := s.SuperviseWith(bg, force); err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		after := indexes()
		for name, node := range before {
			if after[name] == node {
				t.Fatalf("round %d: %s was not rebuilt", round, name)
			}
			if !e.valid(name) {
				t.Fatalf("round %d: %s is not valid", round, name)
			}
		}
	}
	if on := e.reindexOn(); on != nil {
		t.Fatalf("forced passes claimed reindex_on (%v)", on)
	}
	if errs := log.errors(); len(errs) != 0 {
		t.Fatalf("errors: %v", errs)
	}
}

// A manual pass over one queue checks and rebuilds only that queue's table.
func TestReindexScopedToPassTables(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("shared", abay.QueueOptions{})
	e.queue("own", abay.QueueOptions{Partition: true})
	own := e.table("own")
	s, _ := e.sup(supervisor.Config{Reindex: lowMinPages})
	e.fillAndDrain("shared", bloatRows)
	e.fillAndDrain("own", bloatRows)
	shared := e.relfilenode("job_common_i11")

	supervise(t, s, "own")
	if e.indexBytes(own+"_i11") >= 64*1024 {
		t.Fatal("the pass over own did not rebuild its table")
	}
	if got := e.relfilenode("job_common_i11"); got != shared {
		t.Fatal("the pass over own rebuilt job_common")
	}
}

// With rebuilds off, the claim stays free for an instance that can rebuild, and one pass with
// rebuilds on takes it.
func TestReindexOffLeavesClaim(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("churn", abay.QueueOptions{})
	s, _ := e.sup(supervisor.Config{NoIndexRebuild: true, Reindex: lowMinPages})
	e.fillAndDrain("churn", bloatRows)
	supervise(t, s)
	if on := e.reindexOn(); on != nil {
		t.Fatalf("a check-only pass claimed reindex_on (%v)", on)
	}
	if err := s.SuperviseWith(bg, supervisor.PassOptions{Reindex: abay.Ptr(true)}); err != nil {
		t.Fatal(err)
	}
	if e.reindexOn() == nil || e.indexBytes("job_common_i11") >= 64*1024 {
		t.Fatal("the pass with rebuilds on did not claim and rebuild")
	}
}

// A REINDEX that fails is reported, warned about with its error, and the next index is still tried.
func TestReindexFailureCarriesOn(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("churn", abay.QueueOptions{})
	s, _ := e.sup(supervisor.Config{Reindex: lowMinPages})
	var mu sync.Mutex
	attempts := 0
	// Each rebuild is redirected at an index that does not exist, so the server fails it.
	supervisor.SetExecDDL(s, func(ctx context.Context, sql string) error {
		if strings.HasPrefix(sql, "REINDEX") {
			mu.Lock()
			attempts++
			mu.Unlock()
			sql = `REINDEX INDEX CONCURRENTLY ` + e.schema + `."no_such_index"`
		}
		_, err := e.pool.Exec(ctx, sql)
		return err
	})
	e.fillAndDrain("churn", bloatRows)
	bloated := len(e.commands(lowMinPages))
	node := e.relfilenode("job_common_i11")

	err := s.Supervise(bg)
	if got := e.relfilenode("job_common_i11"); got != node {
		t.Fatal("job_common_i11 was rebuilt")
	}
	parts := unjoin(err)
	if len(parts) != bloated {
		t.Fatalf("Supervise = %v, want one error per bloated index (%d)", err, bloated)
	}
	for _, p := range parts {
		var se *supervisor.Error
		if !errors.As(p, &se) || se.Op != supervisor.OpReindex || se.Table != "job_common" {
			t.Fatalf("error %v, want a reindex failure on job_common", p)
		}
	}
	if attempts != bloated {
		t.Fatalf("attempts = %d, want %d", attempts, bloated)
	}
}

func unjoin(err error) []error {
	if err == nil {
		return nil
	}
	if j, ok := err.(interface{ Unwrap() []error }); ok {
		return j.Unwrap()
	}
	return []error{err}
}

// REINDEX CONCURRENTLY inside a transaction block fails with SQLSTATE 25001. That is the
// connection's doing, so the pass stops trying, every bloated index warns with the error, and later
// passes only check, without the claim.
func TestReindexInTransactionTurnsRebuildsOff(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("churn", abay.QueueOptions{})
	s, log := e.sup(supervisor.Config{Reindex: lowMinPages, ReindexInterval: time.Second})
	var mu sync.Mutex
	attempts := 0
	// A real transaction, so the server itself raises 25001.
	supervisor.SetExecDDL(s, func(ctx context.Context, sql string) error {
		if strings.HasPrefix(sql, "REINDEX") {
			mu.Lock()
			attempts++
			mu.Unlock()
		}
		return pgx.BeginFunc(ctx, e.pool, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, sql)
			return err
		})
	})
	e.fillAndDrain("churn", bloatRows)
	bloated := len(e.commands(lowMinPages))
	before := e.indexBytes("job_common_i11")

	err := s.Supervise(bg)
	var se *supervisor.Error
	if !errors.As(err, &se) || se.Op != supervisor.OpReindex || len(unjoin(err)) != 1 {
		t.Fatalf("Supervise = %v, want one reindex failure", err)
	}
	if attempts != 1 {
		t.Fatalf("attempts = %d, want 1", attempts)
	}
	ws := log.bloatWarnings()
	if len(ws) != bloated {
		t.Fatalf("warnings = %d, want one per bloated index (%d)", len(ws), bloated)
	}
	for _, w := range ws {
		if !strings.Contains(w.msg, "cannot run inside a transaction block") {
			t.Errorf("warning %q does not carry the 25001 error", w.msg)
		}
	}

	// Later passes, with the interval passed, only check and never take the claim again.
	e.exec(`UPDATE ` + e.schema + `.version SET reindex_on = NULL`)
	time.Sleep(1100 * time.Millisecond)
	supervise(t, s)
	if attempts != 1 {
		t.Fatalf("attempts after a later pass = %d, want 1", attempts)
	}
	if on := e.reindexOn(); on != nil {
		t.Fatalf("a pass after 25001 claimed reindex_on (%v)", on)
	}
	if got := e.indexBytes("job_common_i11"); got != before {
		t.Fatalf("job_common_i11 is %d bytes, want %d", got, before)
	}
}

// A role that can read and write the queue but owns no index is told about the bloat instead of
// failing on REINDEX, and its command list names every index and stub for the owner to run.
func TestReindexNonOwnerReports(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("churn", abay.QueueOptions{})
	role := "abay_r_" + strings.TrimPrefix(e.schema, "abay_t_")
	if _, err := e.pool.Exec(bg, `CREATE ROLE `+role+` NOLOGIN`); err != nil {
		t.Skipf("the test user cannot create a role (%v)", err)
	}
	t.Cleanup(func() {
		// The schema goes first so no privilege on its objects is left to block DROP ROLE.
		testdb.Drop(t, e.schema)
		testdb.Exec(t, `DROP ROLE IF EXISTS `+role)
	})
	if _, err := e.pool.Exec(bg, `GRANT `+role+` TO CURRENT_USER`); err != nil {
		t.Skipf("the test user cannot become %s (%v)", role, err)
	}
	for _, g := range []string{
		`GRANT USAGE ON SCHEMA ` + e.schema + ` TO ` + role,
		`GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ` + e.schema + ` TO ` + role,
		`GRANT EXECUTE ON ALL FUNCTIONS IN SCHEMA ` + e.schema + ` TO ` + role,
	} {
		e.exec(g)
	}
	cfg, err := pgxpool.ParseConfig(testdb.URL())
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 4
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, `SET ROLE `+role)
		return err
	}
	guest, err := pgxpool.NewWithConfig(bg, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(guest.Close)

	s, log := e.sup(supervisor.Config{Pool: guest, Reindex: lowMinPages})
	e.fillAndDrain("churn", bloatRows)
	node := e.relfilenode("job_common_i11")
	supervise(t, s)
	if got := e.relfilenode("job_common_i11"); got != node {
		t.Fatal("a role that owns no index rebuilt one")
	}
	ws := log.bloatWarnings()
	if len(ws) == 0 {
		t.Fatal("no warning for indexes the role does not own")
	}
	for _, w := range ws {
		if !strings.Contains(w.msg, "does not own the index") || w.data["owned"] != false {
			t.Errorf("warning %q (owned %v), want the ownership reason", w.msg, w.data["owned"])
		}
	}

	e.stub("job_common", "job_common_i11_ccnew")
	cmds, err := supervisor.ReindexCommands(bg, guest, e.schema, lowMinPages)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(cmds, e.dropCmd("job_common_i11_ccnew")) || !slices.Contains(cmds, e.reindexCmd("job_common_i11")) {
		t.Fatalf("the guest's commands = %v, want the owner's stub dropped and job_common_i11 rebuilt", cmds)
	}
}

// The check ignores an index whose statistics were never collected (reltuples -1 since PostgreSQL
// 14), and the size ratio keeps a sparse index that needs its pages from counting as bloated.
func TestReindexDensityGates(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.queue("churn", abay.QueueOptions{})
	e.fillAndDrain("churn", bloatRows)
	if got := e.commands(lowMinPages); !slices.Contains(got, e.reindexCmd("job_common_i11")) {
		t.Fatalf("commands = %v, want job_common_i11", got)
	}
	huge := lowMinPages
	huge.MinSizeRatio = abay.Ptr(1e6)
	if got := e.commands(huge); len(got) != 0 {
		t.Fatalf("commands with a size ratio of a million = %v, want none", got)
	}
	e.exec(`UPDATE pg_class SET reltuples = -1 WHERE oid = to_regclass($1)`, e.schema+".job_common_i11")
	got := e.commands(lowMinPages)
	if slices.Contains(got, e.reindexCmd("job_common_i11")) || !slices.Contains(got, e.reindexCmd("job_common_pkey")) {
		t.Fatalf("commands = %v, want job_common_pkey without job_common_i11", got)
	}
}

// New rejects reindex thresholds out of range, a configured Force and an interval out of bounds. A
// manual pass rejects bad thresholds, and Force with rebuilds off, before it runs anything.
func TestReindexValidation(t *testing.T) {
	t.Parallel()
	pool := testdb.Pool(t, 1)
	base := supervisor.Config{Pool: pool, Schema: "abay"}
	for name, mod := range map[string]func(*supervisor.Config){
		"negative MinPages":   func(c *supervisor.Config) { c.Reindex.MinPages = abay.Ptr(-1) },
		"negative entries":    func(c *supervisor.Config) { c.Reindex.MaxEntriesPerPage = -1 },
		"NaN entries":         func(c *supervisor.Config) { c.Reindex.MaxEntriesPerPage = math.NaN() },
		"infinite ratio":      func(c *supervisor.Config) { c.Reindex.MinSizeRatio = abay.Ptr(math.Inf(1)) },
		"negative ratio":      func(c *supervisor.Config) { c.Reindex.MinSizeRatio = abay.Ptr(-0.5) },
		"negative bytes":      func(c *supervisor.Config) { c.Reindex.MaxIndexBytes = -1 },
		"configured Force":    func(c *supervisor.Config) { c.Reindex.Force = true },
		"interval too short":  func(c *supervisor.Config) { c.ReindexInterval = time.Millisecond },
		"interval over a day": func(c *supervisor.Config) { c.ReindexInterval = 25 * time.Hour },
	} {
		cfg := base
		mod(&cfg)
		if _, err := supervisor.New(cfg); err == nil {
			t.Errorf("%s: New accepted it", name)
		}
	}
	ok := base
	ok.Reindex = supervisor.ReindexOptions{MinPages: abay.Ptr(0), MinSizeRatio: abay.Ptr(0.0), MaxEntriesPerPage: 0.5, MaxIndexBytes: 1}
	ok.ReindexInterval = time.Second
	if _, err := supervisor.New(ok); err != nil {
		t.Fatalf("New rejected thresholds in range: %v", err)
	}

	s, err := supervisor.New(base)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	for name, opts := range map[string]supervisor.PassOptions{
		"NaN entries":           {ReindexOptions: &supervisor.ReindexOptions{MaxEntriesPerPage: math.NaN()}},
		"Force without rebuild": {Reindex: abay.Ptr(false), ReindexOptions: &supervisor.ReindexOptions{Force: true}},
	} {
		// The schema does not exist, so a pass that ran would fail on its first statement instead.
		err := s.SuperviseWith(bg, opts)
		if err == nil || errors.As(err, new(*supervisor.Error)) {
			t.Errorf("%s: SuperviseWith = %v, want a validation error", name, err)
		}
	}
}
