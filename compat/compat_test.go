// Package compat runs abay and pg-boss 12.41.0 side by side and compares them.
//
// The test is opt-in: it skips unless ABAY_PGBOSS_DIR names a directory holding
// node_modules/pg-boss (for example this directory after `npm ci --ignore-scripts`). It starts one
// `node driver.mjs` process and, for each sequence, an abay client and a PgBoss instance on two
// fresh schemas of the test database. A seeded generator picks the steps (queue changes, sends,
// fetches, settles, reads, clock advances, supervise passes). Each step runs on both sides; then
// the step's results and a snapshot of both schemas' job and queue tables are compared. The first
// difference fails the sequence, which is then shrunk to a short reproduction.
//
// Time is the same on both sides: each schema's job_now() is replaced by a function returning a
// fixed instant, moved forward one second before every step and by the step's seconds on an
// advance, and the driver's JavaScript clock is set to the same instant. random(), which only the
// retry backoff calls, returns 0.5 on both sides through the connections' search_path, so a
// backoff delay is the same too. See docs/DESIGN.md D6, "Side-by-side tests against pg-boss".
//
// Knobs: ABAY_COMPAT_RUNS (sequences, default 200), ABAY_COMPAT_STEPS (steps after the queue
// setup, default 60), ABAY_COMPAT_SEED (replay one sequence), ABAY_COMPAT_PARALLEL (sequences at
// once, default 4).
package compat

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dagimg-dot/abay"
	"github.com/dagimg-dot/abay/internal/testdb"
)

const (
	envPgBossDir  = "ABAY_PGBOSS_DIR"
	pgBossVersion = "12.41.0"
	envRuns       = "ABAY_COMPAT_RUNS"
	envSteps      = "ABAY_COMPAT_STEPS"
	envSeed       = "ABAY_COMPAT_SEED"
	envParallel   = "ABAY_COMPAT_PARALLEL"
)

// clockBase is the instant every sequence starts at. A fixed instant keeps a sequence's throttle
// slots, which are aligned to the Unix epoch, the same from one run of the test to the next.
var clockBase = time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)

func envInt(t *testing.T, name string, def int) int {
	t.Helper()
	v := os.Getenv(name)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 {
		t.Fatalf("%s must be a positive integer, got %q", name, v)
	}
	return n
}

// harness is what every sequence of one test shares.
type harness struct {
	t      *testing.T
	d      *driver
	pool   *pgxpool.Pool // the harness's own connections: snapshots, clock and tie rewrites
	url    string        // abay's connection string, with the fixed random() first on the path
	jsURL  string        // pg-boss's, the same for node-postgres
	steps  int
	nextID atomic.Int64

	statsMu  sync.Mutex
	ops      map[string]int
	moves    map[string]int // job state changes by the op kind that made them, for coverage
	skipped  map[string]int // steps skipped on both sides, by the documented difference they meet
	stepsRun int
	seqRun   int
}

func TestPgBossSideBySide(t *testing.T) {
	dir := os.Getenv(envPgBossDir)
	if dir == "" {
		t.Skipf("set %s to a directory holding node_modules/pg-boss (12.41.0) to compare abay with pg-boss", envPgBossDir)
	}
	dir, err := filepath.Abs(dir)
	if err != nil {
		t.Fatal(err)
	}
	// The comparisons and the documented differences are pg-boss 12.41.0's.
	pkg, err := os.ReadFile(filepath.Join(dir, "node_modules", "pg-boss", "package.json"))
	if err != nil {
		t.Fatalf("%s=%s holds no node_modules/pg-boss: %v", envPgBossDir, dir, err)
	}
	var meta struct{ Version string }
	if err := json.Unmarshal(pkg, &meta); err != nil || meta.Version != pgBossVersion {
		t.Fatalf("%s holds pg-boss %q, want %s (%v)", envPgBossDir, meta.Version, pgBossVersion, err)
	}
	if _, err := exec.LookPath("node"); err != nil {
		t.Fatalf("node is not on PATH: %v", err)
	}
	runs := envInt(t, envRuns, 200)
	steps := envInt(t, envSteps, 60)
	parallel := envInt(t, envParallel, 4)

	h := newHarness(t, dir, steps)

	var seeds []uint64
	if s := os.Getenv(envSeed); s != "" {
		seed, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			t.Fatalf("%s must be an unsigned integer, got %q", envSeed, s)
		}
		seeds = []uint64{seed}
	} else {
		var b [8]byte
		_, _ = rand.Read(b[:])
		first := uint64(b[0])<<24 | uint64(b[1])<<16 | uint64(b[2])<<8 | uint64(b[3])
		for i := range runs {
			seeds = append(seeds, first+uint64(i))
		}
	}

	started := time.Now()
	var (
		mu       sync.Mutex
		failures []string
		wg       sync.WaitGroup
		sem      = make(chan struct{}, parallel)
		stop     atomic.Bool
	)
	for _, seed := range seeds {
		if stop.Load() {
			break
		}
		sem <- struct{}{}
		wg.Add(1)
		go func(seed uint64) {
			defer wg.Done()
			defer func() { <-sem }()
			if stop.Load() {
				return
			}
			report, err := h.check(seed)
			if err == nil && report == "" {
				return
			}
			stop.Store(true)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				failures = append(failures, fmt.Sprintf("seed %d: harness error: %v", seed, err))
			} else {
				failures = append(failures, report)
			}
		}(seed)
	}
	wg.Wait()

	h.statsMu.Lock()
	kinds := slices.Sorted(maps.Keys(h.ops))
	var counts []string
	for _, k := range kinds {
		counts = append(counts, fmt.Sprintf("%s %d", k, h.ops[k]))
	}
	t.Logf("%d sequences, %d steps in %s; ops: %s", h.seqRun, h.stepsRun, time.Since(started).Round(time.Millisecond), strings.Join(counts, ", "))
	var moves []string
	for _, k := range slices.Sorted(maps.Keys(h.moves)) {
		moves = append(moves, fmt.Sprintf("%s %d", k, h.moves[k]))
	}
	t.Logf("job state changes on the abay side: %s", strings.Join(moves, ", "))
	if len(h.skipped) > 0 {
		var skipped []string
		for _, k := range slices.Sorted(maps.Keys(h.skipped)) {
			skipped = append(skipped, fmt.Sprintf("%s (%d)", k, h.skipped[k]))
		}
		t.Logf("steps skipped on both sides: %s", strings.Join(skipped, "; "))
	}
	h.statsMu.Unlock()
	for _, f := range failures {
		t.Error(f)
	}
}

func newHarness(t *testing.T, dir string, steps int) *harness {
	ctx := context.Background()
	pool := testdb.Pool(t, 8)
	randSchema := randomSchema()
	if _, err := pool.Exec(ctx, `CREATE SCHEMA `+randSchema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { testdb.Drop(t, randSchema) })
	// random() is called unqualified by the retry backoff of both libraries. With this schema on
	// the path before pg_catalog, it is this function, so a backoff delay is the same on both sides.
	if _, err := pool.Exec(ctx, `CREATE FUNCTION `+randSchema+`.random() RETURNS double precision AS $$ SELECT 0.5::float8 $$ LANGUAGE sql`); err != nil {
		t.Fatal(err)
	}
	path := randSchema + ",pg_catalog"
	url := withParam(testdb.URL(), "search_path", path)
	url = withParam(url, "pool_max_conns", "3")
	jsURL := withParam(testdb.URL(), "options", "-c search_path="+path)

	d, err := startDriver(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(d.close)
	return &harness{t: t, d: d, pool: pool, url: url, jsURL: jsURL, steps: steps, ops: map[string]int{}, moves: map[string]int{}, skipped: map[string]int{}}
}

func withParam(url, key, value string) string {
	sep := "?"
	if strings.Contains(url, "?") {
		sep = "&"
	}
	return url + sep + key + "=" + strings.NewReplacer(" ", "%20", "=", "%3D", ",", "%2C").Replace(value)
}

// randomSchema is a schema name of the shape internal/testdb uses, so a leftover is recognisable.
func randomSchema() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return "abay_t_" + hex.EncodeToString(b[:])
}

// check runs the sequence of seed and, when it diverges, shrinks it and returns the report.
func (h *harness) check(seed uint64) (string, error) {
	g := newGenerator(seed)
	res, err := h.run(g, nil)
	if err != nil {
		return "", fmt.Errorf("%w\nops so far:\n%s", err, formatOps(res.ops))
	}
	h.statsMu.Lock()
	for _, op := range res.ops {
		h.ops[op.Kind]++
	}
	h.stepsRun += len(res.ops)
	h.seqRun++
	h.statsMu.Unlock()
	if res.div == nil {
		return "", nil
	}
	first := res.div
	shrunk, div, tries := h.shrink(res.ops[:first.step+1], first.signature)
	return fmt.Sprintf("seed %d diverged at step %d (%s): %s\n"+
		"shrunk in %d replays to %d ops (replay the whole sequence with %s=%d):\n%s"+
		"first difference after step %d (%s):\n  %s",
		seed, first.step, res.ops[first.step], first.what,
		tries, len(shrunk), envSeed, seed, formatOps(shrunk),
		div.step, shrunk[div.step].Kind, div.what), nil
}

// divergence is the first difference of a sequence.
type divergence struct {
	step int
	what string
	// signature is what the shrinker keeps: the op kind and the differing field without values.
	signature string
}

type runResult struct {
	ops []Op
	div *divergence
}

var generatorLabel = regexp.MustCompile(`^j\d{3}$`)

var digits = regexp.MustCompile(`j\d{3}|\[\d+\]|#\d+`)

func signature(kind, what string) string {
	path, values, _ := strings.Cut(what, ":")
	sig := kind + " " + digits.ReplaceAllString(path, "*")
	// An error kind is part of what diverged; a snapshot value is not, since a shorter sequence
	// moves its times and counts.
	if strings.HasSuffix(path, ".error") {
		sig += ":" + values
	}
	return sig
}

// run runs one sequence: generated by g when replay is nil, else the ops of replay.
func (h *harness) run(g *generator, replay []Op) (runResult, error) {
	ctx := context.Background()
	var res runResult
	pair, err := h.openPair(ctx)
	if err != nil {
		return res, err
	}
	defer pair.close()

	var ops []Op
	st := &genState{queues: map[string]QueueSpec{}}
	total := len(replay)
	if replay == nil {
		ops = g.setup()
		total = len(ops) + h.steps
	} else {
		ops = replay
	}
	for i := 0; i < total; i++ {
		if replay == nil && i >= len(ops) {
			ops = append(ops, g.next(st))
		}
		op := ops[i]
		res.ops = ops[:i+1]
		div, err := pair.step(ctx, op)
		if err != nil {
			return res, fmt.Errorf("step %d (%s): %w", i, op, err)
		}
		if div != "" {
			res.div = &divergence{step: i, what: div, signature: signature(op.Kind, div)}
			return res, nil
		}
		pair.observe(st)
	}
	return res, nil
}

// pair is one sequence's two sides.
type pair struct {
	h       *harness
	aSchema string
	bSchema string
	a       *abaySide
	b       *bossSide
	clock   time.Duration
	// snapshots of the previous step, by side, for the generator.
	lastA map[string]map[string]any
}

func (h *harness) openPair(ctx context.Context) (*pair, error) {
	p := &pair{h: h, aSchema: randomSchema(), bSchema: randomSchema()}
	c, err := abay.New(abay.Config{
		ConnString:          h.url,
		Schema:              p.aSchema,
		Supervise:           abay.Ptr(false),
		Schedule:            abay.Ptr(false),
		ResolveFlows:        abay.Ptr(false),
		ListenNotify:        abay.Ptr(false),
		RegisterInstance:    abay.Ptr(false),
		MonitorVacuum:       abay.Ptr(false),
		Reindex:             abay.Ptr(false),
		MonitorInterval:     time.Second,
		MaintenanceInterval: time.Second,
	})
	if err != nil {
		return nil, err
	}
	if err := c.Start(ctx); err != nil {
		testdb.Drop(h.t, p.aSchema)
		return nil, fmt.Errorf("abay start: %w", err)
	}
	p.a = &abaySide{c: c, ids: newIDs()}
	key := fmt.Sprintf("b%d", h.nextID.Add(1))
	b, err := h.d.open(ctx, key, h.jsURL, p.bSchema, clockBase.UnixMilli())
	if err != nil {
		p.close()
		return nil, err
	}
	p.b = &bossSide{b: b, ids: newIDs()}
	if err := p.setClock(ctx, 0); err != nil {
		p.close()
		return nil, err
	}
	return p, nil
}

func (p *pair) close() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if p.a != nil {
		_ = p.a.c.Stop(ctx)
	}
	if p.b != nil {
		p.b.b.close()
	}
	testdb.Drop(p.h.t, p.aSchema)
	testdb.Drop(p.h.t, p.bSchema)
}

// setClock moves both sides to clockBase plus at: job_now() in both schemas and the driver's
// JavaScript clock.
func (p *pair) setClock(ctx context.Context, at time.Duration) error {
	p.clock = at
	now := clockBase.Add(at)
	lit := now.Format("2006-01-02 15:04:05.999999Z07:00")
	for _, s := range []string{p.aSchema, p.bSchema} {
		sql := `CREATE OR REPLACE FUNCTION ` + s + `.job_now() RETURNS timestamp with time zone AS $$ SELECT '` + lit + `'::timestamptz $$ LANGUAGE sql STABLE`
		if _, err := p.h.pool.Exec(ctx, sql); err != nil {
			return fmt.Errorf("set clock of %s: %w", s, err)
		}
	}
	return p.b.b.setClock(now.UnixMilli())
}

// step runs one op on both sides and compares. It returns the first difference, or "".
func (p *pair) step(ctx context.Context, op Op) (string, error) {
	tick := time.Second
	if op.Kind == opAdvance {
		tick = secs(op.Seconds)
	}
	if err := p.setClock(ctx, p.clock+tick); err != nil {
		return "", err
	}
	// The ids the op gives its jobs are the generator's, the same on both sides.
	var given []string
	for _, j := range op.Jobs {
		given = append(given, j.Label)
	}
	for _, f := range op.Flow {
		given = append(given, f.Label)
	}
	if op.Kind == opUpsert {
		given = append(given, op.Targets...)
	}
	for _, l := range given {
		if !generatorLabel.MatchString(l) {
			continue
		}
		for _, m := range []*ids{p.a.ids, p.b.ids} {
			if _, ok := m.byLabel[l]; !ok {
				m.set(l, labelUUID(l))
			}
		}
	}
	if why, err := p.skipReason(ctx, op); err != nil || why != "" {
		if why != "" {
			p.h.skip(op.Kind + ": " + why)
		}
		return "", err
	}
	var aRes, bRes any
	if op.Kind != opAdvance {
		var err error
		if aRes, err = p.a.run(ctx, op); err != nil {
			return "", err
		}
		if bRes, err = p.b.run(op); err != nil {
			return "", err
		}
	}
	aSnap, err := p.snapshot(ctx, p.aSchema, p.a.ids)
	if err != nil {
		return "", err
	}
	bSnap, err := p.snapshot(ctx, p.bSchema, p.b.ids)
	if err != nil {
		return "", err
	}
	p.tally(op, aSnap)
	p.lastA = aSnap
	aNorm := normalize(aRes, p.a.ids, clockBase)
	bNorm := normalize(bRes, p.b.ids, clockBase)
	aNorm, bNorm = equateRefusals(op, aNorm, bNorm)
	aNorm, bNorm = equateSuperviseUnknown(op, aNorm, bNorm)
	if d := firstDiff("result", aNorm, bNorm); d != "" {
		return d, nil
	}
	if d := firstDiff("snapshot", toAny(aSnap), toAny(bSnap)); d != "" {
		return d, nil
	}
	return "", nil
}

func toAny(m map[string]map[string]any) any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// skipReason names the documented difference that the op would run into, if any; the step is then
// skipped on both sides, so both stay in the same state. The checks read the pg-boss schema, which
// matches the abay schema before every step.
func (p *pair) skipReason(ctx context.Context, op Op) (string, error) {
	var query string
	var args []any
	var why string
	switch op.Kind {
	case opUpdate, opUpsert:
		if e := op.Edit; e != nil && e.GroupID != "" && e.GroupTier == "" {
			// A group without a tier clears the tier in abay and keeps the old one in pg-boss
			// (docs/DESIGN.md, "Update and upsert").
			why = "a group without a tier would meet a job with a tier"
			query = `SELECT EXISTS (SELECT 1 FROM ` + p.bSchema + `.job
			  WHERE name = $1 AND state < 'active' AND group_tier IS NOT NULL)`
			args = []any{op.Queue}
			if skip, err := p.exists(ctx, query, args...); err != nil || skip {
				return why, err
			}
		}
		// pg-boss's updateJob picks its targets in the named queue and then updates every
		// queued row of the table with a target's id (WHERE job.id IN (SELECT id FROM target)),
		// so a queued job of another queue on the same table with the same id is edited too.
		// abay's statement also matches the name (docs/DESIGN.md, "Update and upsert").
		why = "pg-boss would also edit a job of another queue with the same id"
		query = `SELECT EXISTS (
		  SELECT 1 FROM ` + p.bSchema + `.job a
		  JOIN ` + p.bSchema + `.job o ON o.id = a.id AND o.name <> a.name AND o.tableoid = a.tableoid AND o.state < 'active'
		  WHERE a.name = $1 AND a.state < 'active')`
		args = []any{op.Queue}
	case opRedrive, opPreviewRedrive:
		// A dead letter job with no singleton key bound for a key_strict_fifo queue aborts
		// pg-boss's whole redrive, and its preview counts the job as routable. abay fails it
		// in place and its preview counts it as unroutable (docs/DESIGN.md, "Dead letter
		// redrive").
		why = "a keyless job would go to a key_strict_fifo queue"
		query = `SELECT EXISTS (
		  SELECT 1 FROM ` + p.bSchema + `.job j
		  JOIN ` + p.bSchema + `.queue q ON q.name = coalesce(nullif($2, ''), j.source_name)
		  WHERE j.name = $1 AND j.state < 'active' AND j.singleton_key IS NULL
		    AND q.policy = 'key_strict_fifo' AND ($3 = '' OR j.source_name = $3))`
		args = []any{op.Queue, op.Destination, op.SourceName}
	case opPublish:
		// A keyless job published to an event with a key_strict_fifo subscriber goes to no
		// queue in abay, while pg-boss sends it to the other subscribers (docs/DESIGN.md,
		// "Pub/sub"). With only key_strict_fifo subscribers both refuse it.
		if op.Jobs[0].Key != "" {
			return "", nil
		}
		why = "a keyless job would go to a key_strict_fifo queue and another queue"
		query = `SELECT count(DISTINCT q.policy = 'key_strict_fifo') = 2
		  FROM ` + p.bSchema + `.subscription s JOIN ` + p.bSchema + `.queue q ON q.name = s.name
		  WHERE s.event = $1`
		args = []any{op.Event}
	default:
		return "", nil
	}
	if skip, err := p.exists(ctx, query, args...); err != nil || !skip {
		return "", err
	}
	return why, nil
}

func (p *pair) exists(ctx context.Context, query string, args ...any) (bool, error) {
	var b bool
	err := p.h.pool.QueryRow(ctx, query, args...).Scan(&b)
	return b, err
}

func (h *harness) skip(what string) {
	h.statsMu.Lock()
	h.skipped[what]++
	h.statsMu.Unlock()
}

// tally counts the job state changes of a step on the abay side, by op kind, so the log shows
// what the sequences exercised: "fail active->retry", "supervise active->failed" (expiry),
// "supervise completed->gone" (deletion) and so on.
func (p *pair) tally(op Op, snap map[string]map[string]any) {
	state := func(m map[string]map[string]any, k string) string {
		if r, ok := m[k]; ok {
			return fmt.Sprint(r["state"])
		}
		return "none"
	}
	counts := map[string]int{}
	for k := range snap {
		if strings.HasPrefix(k, "job/") {
			if from, to := state(p.lastA, k), state(snap, k); from != to {
				counts[op.Kind+" "+from+"->"+to]++
			}
		}
	}
	for k := range p.lastA {
		if _, ok := snap[k]; !ok && strings.HasPrefix(k, "job/") {
			counts[op.Kind+" "+state(p.lastA, k)+"->none"]++
		}
	}
	p.h.statsMu.Lock()
	for k, n := range counts {
		p.h.moves[k] += n
	}
	p.h.statsMu.Unlock()
}

// observe updates the generator's view from abay's snapshot of the step just run.
func (p *pair) observe(st *genState) {
	st.jobs = st.jobs[:0]
	queues := map[string]QueueSpec{}
	keys := slices.Sorted(maps.Keys(p.lastA))
	for _, k := range keys {
		row := p.lastA[k]
		switch {
		case strings.HasPrefix(k, "queue/"):
			policy, _ := row["policy"].(string)
			queues[strings.TrimPrefix(k, "queue/")] = QueueSpec{Policy: policy}
		case strings.HasPrefix(k, "job/"):
			name, _ := row["name"].(string)
			state, _ := row["state"].(string)
			label, _ := row["id"].(string)
			st.jobs = append(st.jobs, jobInfo{label: label, queue: name, state: state})
		}
	}
	st.queues = queues
}

// shrink reduces ops to a shorter sequence that still diverges with the same signature, by delta
// debugging over the ops (ddmin), each candidate replayed on fresh schemas. A removed chunk is
// replaced by one advance of the clock by as much as the chunk moved it, so the ops that are left
// still run at the times they ran at: most divergences depend on a job becoming due or expiring.
// A last pass merges adjacent advances and tries each one without its time. It returns the
// shortest sequence found, its divergence and the number of replays.
func (h *harness) shrink(ops []Op, sig string) ([]Op, *divergence, int) {
	const maxReplays = 500
	replays := 0
	try := func(cand []Op) *divergence {
		if replays >= maxReplays {
			return nil
		}
		replays++
		res, err := h.run(nil, cand)
		if err != nil || res.div == nil || res.div.signature != sig {
			return nil
		}
		return res.div
	}
	best := ops
	bestDiv := try(ops)
	if bestDiv == nil {
		// Every input of a sequence is deterministic, so this means the harness itself is not.
		return ops, &divergence{step: len(ops) - 1, what: "did not reproduce on replay"}, replays
	}
	best = best[:bestDiv.step+1]
	accept := func(cand []Op) bool {
		if len(cand) >= len(best) {
			return false
		}
		d := try(cand)
		if d == nil {
			return false
		}
		best, bestDiv = cand[:d.step+1], d
		return true
	}
	n := 2
	for len(best) >= 2 && replays < maxReplays {
		chunk := (len(best) + n - 1) / n
		reduced := false
		for start := 0; start < len(best); start += chunk {
			end := min(start+chunk, len(best))
			if accept(withoutChunk(best, start, end)) {
				n = max(n-1, 2)
				reduced = true
				break
			}
		}
		if !reduced {
			if n >= len(best) {
				break
			}
			n = min(n*2, len(best))
		}
	}
	if merged := mergeAdvances(best); len(merged) < len(best) {
		accept(merged)
	}
	for i := len(best) - 1; i >= 0 && replays < maxReplays; i-- {
		if i < len(best) && best[i].Kind == opAdvance {
			accept(slices.Delete(slices.Clone(best), i, i+1))
		}
	}
	return best, bestDiv, replays
}

// ticks is how far an op moves the clock.
func ticks(op Op) int {
	if op.Kind == opAdvance {
		return op.Seconds
	}
	return 1
}

// withoutChunk is ops without ops[start:end], which become one advance by the same time, less the
// tick that advance takes itself.
func withoutChunk(ops []Op, start, end int) []Op {
	t := 0
	for _, op := range ops[start:end] {
		t += ticks(op)
	}
	out := append([]Op{}, ops[:start]...)
	if t > 1 {
		out = append(out, Op{Kind: opAdvance, Seconds: t})
	}
	return append(out, ops[end:]...)
}

func mergeAdvances(ops []Op) []Op {
	var out []Op
	for _, op := range ops {
		if op.Kind == opAdvance && len(out) > 0 && out[len(out)-1].Kind == opAdvance {
			out[len(out)-1].Seconds += op.Seconds
			continue
		}
		out = append(out, op)
	}
	return out
}

// ---- snapshots ----

// Columns of the job and queue tables that are not compared, each with its reason. Both libraries
// have the same columns (internal/schema/testdata/schema.json began as pg-boss's manifest).
var excludedColumns = map[string]string{}

// snapshot reads one side's job and queue tables, gives every new job id a label, breaks ties in
// created_on (see breakTies), and returns the rows keyed "job/<queue>/<label>" and "queue/<name>",
// with times as offsets from clockBase.
func (p *pair) snapshot(ctx context.Context, schema string, m *ids) (map[string]map[string]any, error) {
	// The json columns are read as text, so a JSON null and an SQL NULL stay apart.
	jobs, err := p.rows(ctx, `SELECT j.*, j.tableoid::regclass::text AS "table", j.data::text AS data,
	    j.output::text AS output, j.source_output::text AS source_output, j.trace_context::text AS trace_context
	  FROM `+schema+`.job j`)
	if err != nil {
		return nil, err
	}
	label(jobs, m)
	if err := p.breakTies(ctx, schema, jobs, m); err != nil {
		return nil, err
	}
	queues, err := p.rows(ctx, `SELECT * FROM `+schema+`.queue`)
	if err != nil {
		return nil, err
	}
	deps, err := p.rows(ctx, `SELECT * FROM `+schema+`.job_dependency`)
	if err != nil {
		return nil, err
	}
	subs, err := p.rows(ctx, `SELECT * FROM `+schema+`.subscription`)
	if err != nil {
		return nil, err
	}
	out := map[string]map[string]any{}
	for _, r := range jobs {
		row := normalizeRow("job", r, m, schema)
		out["job/"+row["name"].(string)+"/"+row["id"].(string)] = row
	}
	for _, r := range queues {
		row := normalizeRow("queue", r, m, schema)
		out["queue/"+row["name"].(string)] = row
	}
	for _, r := range deps {
		row := normalizeRow("job_dependency", r, m, schema)
		out[fmt.Sprintf("dependency/%v/%v->%v/%v", row["parent_name"], row["parent_id"], row["child_name"], row["child_id"])] = row
	}
	for _, r := range subs {
		row := normalizeRow("subscription", r, m, schema)
		out[fmt.Sprintf("subscription/%v/%v", row["event"], row["name"])] = row
	}
	return out, nil
}

func (p *pair) rows(ctx context.Context, sql string) ([]map[string]any, error) {
	rows, err := p.h.pool.Query(ctx, sql)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []map[string]any
	fields := rows.FieldDescriptions()
	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			return nil, err
		}
		r := make(map[string]any, len(vals))
		for i, f := range fields {
			r[f.Name] = vals[i]
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func uuidText(v any) (string, bool) {
	switch x := v.(type) {
	case [16]byte:
		h := hex.EncodeToString(x[:])
		return h[:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:], true
	case string:
		return x, true
	}
	return "", false
}

// label gives each job id the side has not seen a label: a dead letter copy is named after the job
// it copies, dlq(<label>), a redriven job after the first job of its chain, redrive(<label>), and
// any other job the harness did not create (an upsert by key inserts one) after its queue,
// new(<queue>). A second job of the same name gets #2, and so on. Both sides name their jobs by
// the same rule in the same order, so equal tables get equal labels.
func label(jobs []map[string]any, m *ids) {
	type cand struct {
		id, base string
		created  time.Time
	}
	var cands []cand
	for _, r := range jobs {
		id, _ := uuidText(r["id"])
		if _, ok := m.byID[id]; ok {
			continue
		}
		base := "new(" + fmt.Sprint(r["name"]) + ")"
		if src, ok := uuidText(r["source_id"]); ok && r["source_id"] != nil {
			srcLabel, ok := m.byID[src]
			if !ok {
				srcLabel = "?"
			}
			base = "dlq(" + srcLabel + ")"
		} else if root, ok := uuidText(r["source_root_id"]); ok && r["source_root_id"] != nil {
			rootLabel, ok := m.byID[root]
			if !ok {
				rootLabel = "?"
			}
			base = "redrive(" + rootLabel + ")"
		}
		created, _ := r["created_on"].(time.Time)
		cands = append(cands, cand{id: id, base: base, created: created})
	}
	sort.SliceStable(cands, func(i, j int) bool {
		if cands[i].base != cands[j].base {
			return cands[i].base < cands[j].base
		}
		return cands[i].created.Before(cands[j].created)
	})
	for _, c := range cands {
		name := c.base
		for n := 2; ; n++ {
			if _, taken := m.byLabel[name]; !taken {
				break
			}
			name = fmt.Sprintf("%s#%d", c.base, n)
		}
		m.set(name, c.id)
	}
}

// breakTies gives jobs of one queue that were created at the same instant (a batch insert, the dead
// letter copies of one fail) distinct created_on values, a microsecond apart in label order, on
// both sides alike. Fetch orders by priority and created_on only, so without this the order of
// tied jobs is the physical order of the rows, which nothing makes equal across two schemas.
func (p *pair) breakTies(ctx context.Context, schema string, jobs []map[string]any, m *ids) error {
	type key struct {
		name    string
		created time.Time
	}
	groups := map[key][]map[string]any{}
	for _, r := range jobs {
		created, _ := r["created_on"].(time.Time)
		k := key{fmt.Sprint(r["name"]), created}
		groups[k] = append(groups[k], r)
	}
	for k, rs := range groups {
		if len(rs) < 2 {
			continue
		}
		sort.Slice(rs, func(i, j int) bool {
			a, _ := uuidText(rs[i]["id"])
			b, _ := uuidText(rs[j]["id"])
			return m.byID[a] < m.byID[b]
		})
		for i, r := range rs[1:] {
			id, _ := uuidText(r["id"])
			shifted := k.created.Add(time.Duration(i+1) * time.Microsecond)
			if _, err := p.h.pool.Exec(ctx, `UPDATE `+schema+`.job SET created_on = $3 WHERE name = $1 AND id = $2`, k.name, id, shifted); err != nil {
				return fmt.Errorf("break created_on tie: %w", err)
			}
			r["created_on"] = shifted
		}
	}
	return nil
}

func normalizeRow(table string, r map[string]any, m *ids, schema string) map[string]any {
	out := make(map[string]any, len(r))
	for col, v := range r {
		if _, skip := excludedColumns[table+"."+col]; skip {
			continue
		}
		out[col] = normalizeColumn(col, v, m, schema)
	}
	// An update that clears the payload stores SQL NULL in abay and a JSON null in pg-boss
	// (docs/DESIGN.md, "Update and upsert": data is named only when the call passes data, as
	// NULLIF(new, 'null'::jsonb)). Nothing else writes a JSON null payload.
	if table == "job" && out["data"] == "null" {
		out["data"] = nil
	}
	return out
}

func normalizeColumn(col string, v any, m *ids, schema string) any {
	if v == nil {
		return nil
	}
	switch col {
	case "id", "source_id", "source_root_id", "parent_id", "child_id":
		if id, ok := uuidText(v); ok {
			if l, ok := m.byID[id]; ok {
				return l
			}
			return "unlabelled:" + id
		}
	case "table":
		s := fmt.Sprint(v)
		return strings.TrimPrefix(s, schema+".")
	case "singletons_active":
		// Written by the stats pass with an array_agg in no defined order.
		if xs, ok := v.([]any); ok {
			xs = slices.Clone(xs)
			sortAny(xs)
			return xs
		}
	}
	switch x := v.(type) {
	case time.Time:
		return fmt.Sprintf("t%+.6f", x.Sub(clockBase).Seconds())
	case []byte:
		return string(x)
	}
	return v
}
