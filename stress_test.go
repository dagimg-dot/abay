package abay

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	mrand "math/rand/v2"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dagimg-dot/abay/internal/testdb"
)

// The stress tests run many workers of several clients on one schema, with producers, settles by
// hand, maintenance passes and queue changes running beside them, and then check invariants that
// must hold however the goroutines and transactions interleave. Every job row change is recorded
// by a trigger into an audit table of the test schema; the checks read it with the test's own
// record of what it sent, settled and saw in its handlers. stress_load_test.go drives the load and
// stress_check_test.go holds the checks.
//
// By default one short round runs as part of the suite. Environment variables run it longer:
//
//	ABAY_STRESS_DURATION  total time to keep running rounds, such as 10m; set, it selects the long mode
//	ABAY_STRESS_ROUND     load time of one round in the long mode, default 30s
//	ABAY_STRESS_SEED      seed of the first round; later rounds add one. Default random
//	ABAY_STRESS_CLIENTS   clients per round, default 3 (short) or 4 (long)
//	ABAY_STRESS_AUDIT     "off" drops the audit trigger and the checks that need it
//
// A round's seed fixes its configuration (queues, workers, option mixes), not its interleaving.
const (
	envStressDuration = "ABAY_STRESS_DURATION"
	envStressRound    = "ABAY_STRESS_ROUND"
	envStressSeed     = "ABAY_STRESS_SEED"
	envStressClients  = "ABAY_STRESS_CLIENTS"
	envStressAudit    = "ABAY_STRESS_AUDIT"
)

// stressSettings are the knobs read from the environment.
type stressSettings struct {
	long     bool
	duration time.Duration // long mode: keep starting rounds until this much time has passed
	load     time.Duration // load time of one round
	seed     uint64
	clients  int
	audit    bool
}

func readStressSettings(t *testing.T) stressSettings {
	t.Helper()
	s := stressSettings{load: 2 * time.Second, clients: 3, audit: true}
	dur := func(name string) time.Duration {
		v := os.Getenv(name)
		if v == "" {
			return 0
		}
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			t.Fatalf("%s=%q: want a positive duration such as 10m", name, v)
		}
		return d
	}
	if d := dur(envStressDuration); d > 0 {
		s.long, s.duration, s.load, s.clients = true, d, 30*time.Second, 4
	}
	if d := dur(envStressRound); d > 0 {
		s.load = d
	}
	if v := os.Getenv(envStressClients); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 8 {
			t.Fatalf("%s=%q: want 1 to 8", envStressClients, v)
		}
		s.clients = n
	}
	if v := os.Getenv(envStressSeed); v != "" {
		n, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			t.Fatalf("%s=%q: want an unsigned integer", envStressSeed, v)
		}
		s.seed = n
	} else {
		var b [8]byte
		_, _ = rand.Read(b[:])
		s.seed = binary.LittleEndian.Uint64(b[:]) % 1_000_000_000
	}
	switch v := os.Getenv(envStressAudit); v {
	case "", "on":
	case "off":
		s.audit = false
	default:
		t.Fatalf("%s=%q: want on or off", envStressAudit, v)
	}
	return s
}

// TestStress runs the stress rounds: one short round by default, or rounds back to back for
// ABAY_STRESS_DURATION. The long mode needs a go test -timeout longer than the duration.
func TestStress(t *testing.T) {
	t.Parallel()
	st := readStressSettings(t)
	if !st.long {
		runStressRound(t, st, st.seed)
		return
	}
	start := time.Now()
	var total stressTotals
	for i := uint64(0); time.Since(start) < st.duration; i++ {
		seed := st.seed + i
		ok := t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			total.add(runStressRound(t, st, seed))
		})
		if !ok {
			break
		}
	}
	t.Logf("stress: %d rounds in %s: %s", total.rounds, time.Since(start).Round(time.Second), total.counts.String())
}

// stressTotals adds up the counters of several rounds.
type stressTotals struct {
	mu     sync.Mutex
	rounds int
	counts stressCounts
}

func (s *stressTotals) add(c stressCounts) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rounds++
	s.counts.merge(c)
}

// stressCounts are named counters a round reports.
type stressCounts map[string]int

func (c *stressCounts) merge(o stressCounts) {
	if *c == nil {
		*c = stressCounts{}
	}
	for k, v := range o {
		(*c)[k] += v
	}
}

func (c stressCounts) String() string {
	keys := make([]string, 0, len(c))
	for k := range c {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var b strings.Builder
	for i, k := range keys {
		if i > 0 {
			b.WriteString(" ")
		}
		fmt.Fprintf(&b, "%s=%d", k, c[k])
	}
	return b.String()
}

// Group modes of a stress queue.
const (
	stressGroupsNone = iota
	stressGroupsGlobal
	stressGroupsLocal
)

// Handler behaviours, chosen per job by the producer and carried in its payload ("m"). Each says
// what the handler does on the job's first attempt; later attempts succeed, except stressFailAll.
const (
	stressOK      = "ok"      // succeed
	stressFail1   = "fail1"   // return an error
	stressFailAll = "failall" // return an error on every attempt, so the job ends failed
	stressPanic1  = "panic1"  // panic
	stressSlow1   = "slow1"   // ignore ctx and sleep past the job's expiry, so its claim is taken over
	stressWait1   = "wait1"   // block until ctx ends at the handler timeout, then return ctx.Err()
	stressLate1   = "late1"   // sleep past the expiry, then complete the job by hand: a late settle
)

// stressQueue is one queue of a round and how the round uses it.
type stressQueue struct {
	name        string
	policy      Policy
	partition   bool
	keys        int // singleton keys in use; 0 sends no key
	groups      int // concurrency groups in use; 0 sends no group
	groupMode   int
	limit       *GroupLimit // with groupMode global or local
	heartbeat   bool
	deadLetter  string
	expire      time.Duration
	retryLimit  int
	retryDelay  time.Duration
	backoff     bool
	delayMax    time.Duration // 0: no cap
	deleteAfter time.Duration // 0: keep finished jobs
	notify      bool
	priorities  bool
	// fed says the general producers send to it. The key_strict_fifo queue has producers of its own
	// that send each key's jobs one after another, and the dead letter queue gets only copies.
	fed bool
	// flows says Flow puts jobs here.
	flows bool
	// modes are the behaviours its jobs get, by weight.
	modes []stressWeighted
}

type stressWeighted struct {
	mode   string
	weight int
}

func (q *stressQueue) keyed() bool { return q.keys > 0 }

// pickMode draws a behaviour by weight.
func (q *stressQueue) pickMode(rng *mrand.Rand) string {
	total := 0
	for _, m := range q.modes {
		total += m.weight
	}
	n := rng.IntN(total)
	for _, m := range q.modes {
		if n < m.weight {
			return m.mode
		}
		n -= m.weight
	}
	return stressOK
}

// stressRoundConfig is what a seed decides about a round.
type stressRoundConfig struct {
	seed    uint64
	long    bool
	load    time.Duration
	clients int
	audit   bool
	queues  []*stressQueue
	event   string
	// subscribers of event.
	subscribers []string
}

func (r *stressRoundConfig) queue(name string) *stressQueue {
	for _, q := range r.queues {
		if q.name == name {
			return q
		}
	}
	return nil
}

func (r *stressRoundConfig) describe() string {
	var b strings.Builder
	fmt.Fprintf(&b, "seed=%d clients=%d load=%s audit=%v queues:", r.seed, r.clients, r.load, r.audit)
	for _, q := range r.queues {
		fmt.Fprintf(&b, " %s(%s", q.name, q.policy)
		if q.partition {
			b.WriteString(",partition")
		}
		if q.keys > 0 {
			fmt.Fprintf(&b, ",keys=%d", q.keys)
		}
		if q.groups > 0 {
			mode := map[int]string{stressGroupsNone: "none", stressGroupsGlobal: "global", stressGroupsLocal: "local"}[q.groupMode]
			fmt.Fprintf(&b, ",groups=%d/%s", q.groups, mode)
			if q.limit != nil {
				fmt.Fprintf(&b, ":%d%v", q.limit.Default, q.limit.Tiers)
			}
		}
		fmt.Fprintf(&b, ",expire=%s,retry=%d/%s", q.expire, q.retryLimit, q.retryDelay)
		if q.backoff {
			fmt.Fprintf(&b, ",backoff<=%s", q.delayMax)
		}
		if q.deadLetter != "" {
			fmt.Fprintf(&b, ",dlq=%s", q.deadLetter)
		}
		if q.deleteAfter > 0 {
			fmt.Fprintf(&b, ",deleteAfter=%s", q.deleteAfter)
		}
		if q.heartbeat {
			b.WriteString(",heartbeat")
		}
		if q.notify {
			b.WriteString(",notify")
		}
		b.WriteString(")")
	}
	return b.String()
}

// newStressRoundConfig derives a round's queues from its seed.
func newStressRoundConfig(st stressSettings, seed uint64) *stressRoundConfig {
	rng := mrand.New(mrand.NewPCG(seed, 0x5354524553))
	r := &stressRoundConfig{seed: seed, long: st.long, load: st.load, clients: st.clients, audit: st.audit, event: "s.event"}
	expire := func() time.Duration { return time.Duration(1+rng.IntN(2)) * time.Second }
	retries := func() int { return rng.IntN(3) }
	delay := func() time.Duration { return time.Duration(rng.IntN(2)) * time.Second }
	mixed := []stressWeighted{
		{stressOK, 60}, {stressFail1, 10}, {stressFailAll, 4}, {stressPanic1, 4},
		{stressSlow1, 2}, {stressWait1, 1}, {stressLate1, 2},
	}
	// Queues holding a key or group back while a job runs keep long-running modes rarer, so the
	// round is not spent waiting on one key.
	calm := []stressWeighted{
		{stressOK, 70}, {stressFail1, 10}, {stressFailAll, 3}, {stressPanic1, 3},
		{stressSlow1, 2}, {stressWait1, 1}, {stressLate1, 2},
	}
	maybe := func(p int) bool { return rng.IntN(100) < p }
	dlq := &stressQueue{name: "s.dlq", policy: PolicyStandard, expire: 2 * time.Second, retryLimit: 0,
		modes: []stressWeighted{{stressOK, 1}}, notify: maybe(50)}
	std := &stressQueue{name: "s.std", policy: PolicyStandard, deadLetter: dlq.name, expire: expire(),
		retryLimit: retries(), retryDelay: delay(), backoff: maybe(40), notify: maybe(60), priorities: true,
		fed: true, modes: mixed}
	if std.backoff {
		std.delayMax = time.Duration(1+rng.IntN(2)) * time.Second
	}
	short := &stressQueue{name: "s.short", policy: PolicyShort, keys: 3, expire: expire(), retryLimit: retries(),
		notify: maybe(50), fed: true, modes: mixed, deleteAfter: time.Duration(rng.IntN(2)) * 2 * time.Second}
	single := &stressQueue{name: "s.single", policy: PolicySingleton, keys: 6, expire: expire(), retryLimit: retries(),
		retryDelay: delay(), deadLetter: dlq.name, notify: maybe(50), fed: true, modes: calm, priorities: true}
	if maybe(50) {
		single.groups, single.groupMode = 3, stressGroupsLocal
		single.limit = &GroupLimit{Default: 1}
	}
	stately := &stressQueue{name: "s.stately", policy: PolicyStately, keys: 3, expire: expire(), retryLimit: 1 + rng.IntN(2),
		deadLetter: dlq.name, notify: maybe(50), fed: true, modes: calm, partition: maybe(50)}
	excl := &stressQueue{name: "s.excl", policy: PolicyExclusive, keys: 5, expire: expire(), retryLimit: retries(),
		notify: maybe(50), fed: true, modes: calm}
	if maybe(50) {
		excl.groups, excl.groupMode = 2, stressGroupsGlobal
		excl.limit = &GroupLimit{Default: 1}
	}
	fifo := &stressQueue{name: "s.fifo", policy: PolicyKeyStrictFIFO, keys: 4, expire: expire(), retryLimit: retries(),
		retryDelay: delay(), deadLetter: dlq.name, notify: maybe(50), modes: calm, priorities: true,
		partition: maybe(50), deleteAfter: time.Duration(rng.IntN(2)) * 2 * time.Second}
	grp := &stressQueue{name: "s.grp", policy: PolicyStandard, groups: 4, groupMode: stressGroupsGlobal,
		limit: &GroupLimit{Default: 1 + rng.IntN(2), Tiers: map[string]int{"gold": 3}}, expire: expire(),
		retryLimit: retries(), notify: maybe(50), fed: true, modes: mixed, partition: maybe(50), priorities: true}
	lgrp := &stressQueue{name: "s.lgrp", policy: PolicyStandard, groups: 3, groupMode: stressGroupsLocal,
		limit: &GroupLimit{Default: 1, Tiers: map[string]int{"gold": 2}}, expire: expire(), retryLimit: retries(),
		notify: maybe(50), fed: true, modes: mixed}
	hb := &stressQueue{name: "s.hb", policy: PolicyStandard, heartbeat: true, expire: expire(), retryLimit: retries(),
		notify: maybe(50), fed: true, modes: mixed, deleteAfter: time.Duration(rng.IntN(2)) * 2 * time.Second}
	flow := &stressQueue{name: "s.flow", policy: PolicyStandard, expire: expire(), retryLimit: rng.IntN(2),
		notify: maybe(70), flows: true, modes: []stressWeighted{{stressOK, 80}, {stressFail1, 8}, {stressFailAll, 6}, {stressSlow1, 2}, {stressPanic1, 4}}}
	r.queues = []*stressQueue{dlq, std, short, single, stately, excl, fifo, grp, lgrp, hb, flow}
	r.subscribers = []string{std.name, short.name, excl.name}
	return r
}

// runStressRound runs one round on a fresh schema and returns its counters.
func runStressRound(t *testing.T, st stressSettings, seed uint64) stressCounts {
	t.Helper()
	cfg := newStressRoundConfig(st, seed)
	t.Logf("stress round: %s", cfg.describe())
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("stress round FAILED: %s; rerun its configuration with %s=%d", cfg.describe(), envStressSeed, seed)
		}
	})
	w := newStressWorld(t, cfg)
	began := time.Now()
	w.startWorkers()
	w.runLoad()
	loaded := time.Since(began)
	w.drain()
	drained := time.Since(began) - loaded
	w.stopClients()
	w.check()
	w.counts["load_ms"] = int(loaded.Milliseconds())
	w.counts["drain_ms"] = int(drained.Milliseconds())
	t.Logf("stress round seed=%d: %s", seed, w.counts.String())
	return w.counts
}

// stressWorld is one round: its schema, clients, workers and records.
type stressWorld struct {
	t      *testing.T
	cfg    *stressRoundConfig
	schema string
	pool   *pgxpool.Pool // the test's own pool: caller transactions, the sampler, the checks

	clients []*Client
	recs    []*recorder
	works   []*stressWork

	tr     *stressTracker
	ledger *stressLedger
	counts stressCounts

	// backlog is the count of queued, unblocked jobs per queue and per queue and key, read every
	// 200 ms during the load, so producers can hold off a queue its workers are behind on.
	backlogMu sync.Mutex
	backlog   map[string]int

	// samplerViolations are what the sampler saw.
	samplerMu         sync.Mutex
	samplerViolations []string
	samples           int
	stopSampler       func()
}

// stressWork is one Work call.
type stressWork struct {
	index  int
	client int
	queue  *stressQueue
	opts   WorkOptions
	id     string
}

func newStressWorld(t *testing.T, cfg *stressRoundConfig) *stressWorld {
	t.Helper()
	w := &stressWorld{
		t:      t,
		cfg:    cfg,
		schema: testdb.Schema(t),
		pool:   testdb.Pool(t, 8),
		tr:     newStressTracker(),
		ledger: newStressLedger(),
		counts: stressCounts{},
	}
	rng := mrand.New(mrand.NewPCG(cfg.seed, 0x434c49454e54))
	sep := "?"
	if strings.Contains(testdb.URL(), "?") {
		sep = "&"
	}
	for i := range cfg.clients {
		rec := &recorder{}
		c, err := New(Config{
			ConnString:          testdb.URL() + sep + "pool_max_conns=8",
			ListenConnString:    testdb.ListenURL(),
			Schema:              w.schema,
			Supervise:           Ptr(i%2 == 0 || rng.IntN(2) == 0),
			SuperviseInterval:   time.Second,
			MonitorInterval:     time.Second,
			MaintenanceInterval: time.Second,
			Schedule:            Ptr(false),
			ResolveFlows:        Ptr(i != 1),
			FlowInterval:        time.Second,
			ListenNotify:        Ptr(i != 2),
			QueueCacheInterval:  time.Duration(1+rng.IntN(3)) * time.Second,
			StopTimeout:         5 * time.Second,
			OnError:             rec.onError,
			OnWarning:           rec.onWarning,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		w.clients = append(w.clients, c)
		w.recs = append(w.recs, rec)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(bg, 30*time.Second)
		defer cancel()
		for _, c := range w.clients {
			_ = c.Stop(ctx)
		}
	})
	if err := w.clients[0].Start(bg); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if cfg.audit {
		w.installAudit()
	}
	// The other clients start together, so their schema checks race.
	var wg sync.WaitGroup
	errs := make([]error, len(w.clients))
	for i, c := range w.clients[1:] {
		wg.Go(func() { errs[i] = c.Start(bg) })
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			t.Fatalf("Start: %v", err)
		}
	}
	c := w.clients[0]
	for _, q := range cfg.queues {
		opts := QueueOptions{
			Policy:     q.policy,
			Partition:  q.partition,
			DeadLetter: q.deadLetter,
			RetryLimit: Ptr(q.retryLimit),
			RetryDelay: q.retryDelay,
			ExpireIn:   q.expire,
			Retention:  time.Hour,
			Notify:     q.notify,
		}
		if q.backoff {
			opts.RetryBackoff = true
			if q.delayMax > 0 {
				opts.RetryDelayMax = Ptr(q.delayMax)
			}
		}
		if q.deleteAfter > 0 {
			opts.DeleteAfter = Ptr(q.deleteAfter)
		} else {
			opts.DeleteAfter = Ptr(time.Duration(0))
		}
		if q.heartbeat {
			opts.Heartbeat = 10 * time.Second
		}
		if err := c.CreateQueue(bg, q.name, opts); err != nil {
			t.Fatalf("CreateQueue %s: %v", q.name, err)
		}
	}
	for _, name := range cfg.subscribers {
		if err := c.Subscribe(bg, cfg.event, name, SubscribeOptions{}); err != nil {
			t.Fatalf("Subscribe %s: %v", name, err)
		}
	}
	return w
}

// stopClients stops every client, after the drain left nothing in flight.
func (w *stressWorld) stopClients() {
	ctx, cancel := context.WithTimeout(bg, eventually)
	defer cancel()
	var wg sync.WaitGroup
	for i, c := range w.clients {
		wg.Go(func() {
			if err := c.Stop(ctx); err != nil {
				w.t.Errorf("client %d Stop: %v", i, err)
			}
		})
	}
	wg.Wait()
}
