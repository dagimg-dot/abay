package abay

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dagimg-dot/abay/internal/plans"
)

// historyDay is the UTC day the history tests record their snapshots on.
var historyDay = time.Date(2030, 6, 15, 0, 0, 0, 0, time.UTC)

// at is a time on historyDay.
func at(h, m, s int) time.Time {
	return historyDay.Add(time.Duration(h)*time.Hour + time.Duration(m)*time.Minute + time.Duration(s)*time.Second)
}

// binsLiteral is a histogram of LatencySlots slots as an int[] literal, NULL where slots has none.
func binsLiteral(slots map[int]int) string {
	parts := make([]string, LatencySlots)
	for i := range parts {
		parts[i] = "NULL"
		if n, ok := slots[i]; ok {
			parts[i] = strconv.Itoa(n)
		}
	}
	return `'{` + strings.Join(parts, ",") + `}'::int[]`
}

// recorded is one queue_stats row a history test writes.
type recorded struct {
	captured                                       time.Time
	deferred, queued, ready, active, failed, total int
	created, completed, failedDelta, seconds       int
	deltaOn                                        time.Time
	wait, run                                      map[int]int
	oldest                                         int
}

// The snapshots TestGetQueueStatsHistory and TestGetQueueStatsBucketed read. With 60 s buckets:
// 10:00 holds r1 and r2's counts and the counters of r2, r3 and r1 (whose window ended at 09:59:55,
// a bucket with no snapshot, so it folds into the first bucket); 10:01 holds r3's counts and no
// counters; 10:02 holds r4's.
var historyRows = []recorded{
	{at(10, 0, 5), 1, 10, 9, 1, 0, 11, 2, 1, 0, 60, at(9, 59, 55), map[int]int{3: 1}, map[int]int{5: 1}, 5},
	{at(10, 0, 35), 0, 20, 20, 3, 1, 24, 4, 2, 1, 30, at(10, 0, 25), map[int]int{3: 2}, map[int]int{5: 2}, 7},
	{at(10, 1, 5), 2, 6, 4, 2, 1, 9, 1, 5, 0, 30, at(10, 0, 55), map[int]int{10: 3}, map[int]int{6: 3}, 3},
	{at(10, 2, 10), 0, 9, 9, 0, 2, 11, 3, 0, 1, 65, at(10, 2, 0), map[int]int{}, map[int]int{}, 9},
}

// historyClient starts a client with PersistQueueStats on queue "q", with historyRows recorded.
func historyClient(t *testing.T) *Client {
	t.Helper()
	cfg := testConfig(t)
	cfg.PersistQueueStats = true
	c := startClient(t, cfg)
	mustCreate(t, c, "q", QueueOptions{})
	mustCreate(t, c, "empty", QueueOptions{})
	s := c.Schema()
	execSQL(t, c, `CREATE OR REPLACE FUNCTION `+s+`.job_now() RETURNS timestamp with time zone AS $$ SELECT '`+at(12, 0, 0).Format(time.RFC3339)+`'::timestamptz $$ LANGUAGE sql STABLE`)
	execSQL(t, c, plans.EnsureQueueStatsPartitions(s))
	for _, r := range historyRows {
		execSQL(t, c, fmt.Sprintf(`INSERT INTO %s.queue_stats (name, deferred_count, queued_count, ready_count, active_count,
        failed_count, total_count, created_delta, completed_delta, failed_delta, delta_seconds, delta_on,
        wait_bins, run_bins, ready_oldest_seconds, captured_on)
      VALUES ('q', $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, %s, %s, $12, $13)`, s, binsLiteral(r.wait), binsLiteral(r.run)),
			r.deferred, r.queued, r.ready, r.active, r.failed, r.total, r.created, r.completed, r.failedDelta, r.seconds,
			r.deltaOn, r.oldest, r.captured)
	}
	return c
}

func history(t *testing.T, c *Client, opts QueueStatsOptions) []QueueStats {
	t.Helper()
	st, err := c.GetQueueStats(bg, "q", opts)
	if err != nil {
		t.Fatalf("GetQueueStats %+v: %v", opts, err)
	}
	return st
}

func ptrInt(p *int) string {
	if p == nil {
		return "nil"
	}
	return strconv.Itoa(*p)
}

// wantInt checks an optional count.
func wantInt(t *testing.T, what string, got *int, want int) {
	t.Helper()
	if got == nil || *got != want {
		t.Fatalf("%s = %s, want %d", what, ptrInt(got), want)
	}
}

// pct is p percent of a histogram whose target job is in slot k (k >= 1), with seen jobs in the
// slots before it and n in it: the slot's lower edge 10 ms times the square root of 2 to the k-1,
// times the square root of 2 to the fraction of the slot the target lies in (latency.ts
// percentile).
func pct(k int, seen, n, target float64) float64 {
	return 0.01 * math.Pow(math.Sqrt2, float64(k-1)) * math.Pow(math.Sqrt2, (target-seen)/n)
}

func near(a, b float64) bool { return math.Abs(a-b) < 1e-12*math.Max(1, math.Abs(b)) }

// With PersistQueueStats, GetQueueStats returns the recorded snapshots newest first, with every
// counter, bounded by From and To inclusively and capped by Limit (manager.ts getQueueStats,
// getQueueStatsHistory, plans.ts:2350-2377).
func TestGetQueueStatsHistory(t *testing.T) {
	t.Parallel()
	c := historyClient(t)

	all := history(t, c, QueueStatsOptions{})
	if len(all) != 4 {
		t.Fatalf("%d snapshots, want 4", len(all))
	}
	for i, st := range all {
		r := historyRows[3-i]
		if st.Name != "q" || !st.CapturedOn.Equal(r.captured) || st.DeferredCount != r.deferred || st.QueuedCount != r.queued ||
			st.ReadyCount != r.ready || st.ActiveCount != r.active || st.FailedCount != r.failed || st.TotalCount != r.total {
			t.Fatalf("snapshot %d %+v, want row %+v", i, st, r)
		}
		wantInt(t, "CreatedDelta", st.CreatedDelta, r.created)
		wantInt(t, "CompletedDelta", st.CompletedDelta, r.completed)
		wantInt(t, "FailedDelta", st.FailedDelta, r.failedDelta)
		wantInt(t, "DeltaSeconds", st.DeltaSeconds, r.seconds)
		wantInt(t, "ReadyOldestSeconds", st.ReadyOldestSeconds, r.oldest)
		if st.DeltaOn == nil || !st.DeltaOn.Equal(r.deltaOn) {
			t.Fatalf("DeltaOn %v, want %s", st.DeltaOn, r.deltaOn)
		}
		if len(st.WaitBins) != LatencySlots || len(st.RunBins) != LatencySlots {
			t.Fatalf("bins of %d and %d slots, want %d", len(st.WaitBins), len(st.RunBins), LatencySlots)
		}
		for slot, n := range r.wait {
			if st.WaitBins[slot] != n {
				t.Fatalf("WaitBins %v, want %v", st.WaitBins, r.wait)
			}
		}
		if st.Percentiles != nil {
			t.Fatal("Percentiles without the option")
		}
	}

	if got := history(t, c, QueueStatsOptions{Limit: 2}); len(got) != 2 || got[0].QueuedCount != 9 || got[1].QueuedCount != 6 {
		t.Fatalf("Limit 2: %+v, want the two newest", got)
	}
	got := history(t, c, QueueStatsOptions{From: at(10, 0, 35), To: at(10, 1, 5)})
	if len(got) != 2 || got[0].QueuedCount != 6 || got[1].QueuedCount != 20 {
		t.Fatalf("From 10:00:35 To 10:01:05: %+v, want r3 and r2", got)
	}
	if got := history(t, c, QueueStatsOptions{To: at(10, 0, 4)}); len(got) != 0 {
		t.Fatalf("To before the first snapshot: %+v, want none", got)
	}

	// Percentiles of one snapshot, read from its own histograms: r3 waited in slot 10 (3 jobs) and
	// ran in slot 6 (3 jobs).
	got = history(t, c, QueueStatsOptions{From: at(10, 1, 0), To: at(10, 1, 30), Percentiles: []float64{50, 95, 50}})
	if len(got) != 1 || len(got[0].Percentiles) != 2 {
		t.Fatalf("percentiles: %+v, want one snapshot with p50 and p95", got)
	}
	p50, p95 := got[0].Percentiles[0], got[0].Percentiles[1]
	if p50.P != 50 || p50.WaitSeconds == nil || !near(*p50.WaitSeconds, pct(10, 0, 3, 1.5)) || p50.RunSeconds == nil || !near(*p50.RunSeconds, pct(6, 0, 3, 1.5)) {
		t.Fatalf("p50 %+v, want wait %v and run %v", p50, pct(10, 0, 3, 1.5), pct(6, 0, 3, 1.5))
	}
	if p95.P != 95 || !near(*p95.WaitSeconds, pct(10, 0, 3, 2.85)) {
		t.Fatalf("p95 %+v, want wait %v", p95, pct(10, 0, 3, 2.85))
	}
	// r4's histograms hold no job: its percentiles are nil.
	got = history(t, c, QueueStatsOptions{Limit: 1, Percentiles: []float64{50}})
	if len(got[0].Percentiles) != 1 || got[0].Percentiles[0].WaitSeconds != nil || got[0].Percentiles[0].RunSeconds != nil {
		t.Fatalf("percentiles of an empty histogram: %+v, want nil", got[0].Percentiles)
	}

	// A queue with no snapshot has an empty history.
	if st, err := c.GetQueueStats(bg, "empty", QueueStatsOptions{}); err != nil || len(st) != 0 {
		t.Fatalf("empty queue: %+v, %v; want no snapshots", st, err)
	}
}

// bucketWant is one expected bucket: its start, counts, and counters (nil when none).
type bucketWant struct {
	start                                          time.Time
	deferred, queued, ready, active, failed, total int
	counters                                       *[4]int // created, completed, failed, seconds
	oldest                                         int
	deltaOn                                        time.Time
}

func checkBuckets(t *testing.T, got []QueueStats, want []bucketWant) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%d buckets, want %d: %+v", len(got), len(want), got)
	}
	for i, w := range want {
		g := got[i]
		if !g.CapturedOn.Equal(w.start) || g.DeferredCount != w.deferred || g.QueuedCount != w.queued || g.ReadyCount != w.ready ||
			g.ActiveCount != w.active || g.FailedCount != w.failed || g.TotalCount != w.total {
			t.Fatalf("bucket %d: %+v, want %+v", i, g, w)
		}
		if w.counters == nil {
			if g.CreatedDelta != nil || g.CompletedDelta != nil || g.FailedDelta != nil || g.DeltaSeconds != nil || g.DeltaOn != nil ||
				g.ReadyOldestSeconds != nil || g.WaitBins != nil || g.RunBins != nil {
				t.Fatalf("bucket %d has counters %+v, want none", i, g)
			}
			continue
		}
		wantInt(t, "CreatedDelta", g.CreatedDelta, w.counters[0])
		wantInt(t, "CompletedDelta", g.CompletedDelta, w.counters[1])
		wantInt(t, "FailedDelta", g.FailedDelta, w.counters[2])
		wantInt(t, "DeltaSeconds", g.DeltaSeconds, w.counters[3])
		wantInt(t, "ReadyOldestSeconds", g.ReadyOldestSeconds, w.oldest)
		if g.DeltaOn == nil || !g.DeltaOn.Equal(w.deltaOn) {
			t.Fatalf("bucket %d DeltaOn %v, want %s", i, g.DeltaOn, w.deltaOn)
		}
	}
}

// Bucketed history against hand-computed buckets (getQueueStatsHistoryBucketed,
// plans.ts:2428-2564): counts collapsed by max, min or rounded avg per captured_on bucket; deltas
// and seconds summed per delta_on bucket, readyOldestSeconds the largest and deltaOn the latest; a
// counter bucket with no snapshot folded into the first bucket; histograms added slot by slot.
func TestGetQueueStatsBucketed(t *testing.T) {
	t.Parallel()
	c := historyClient(t)
	minute := time.Minute
	b0, b1, b2 := at(10, 0, 0), at(10, 1, 0), at(10, 2, 0)
	r4 := bucketWant{b2, 0, 9, 9, 0, 2, 11, &[4]int{3, 0, 1, 65}, 9, at(10, 2, 0)}
	r3 := bucketWant{b1, 2, 6, 4, 2, 1, 9, nil, 0, time.Time{}}
	// r1 + r2 + r3's counters: created 2+4+1, completed 1+2+5, failed 0+1+0, seconds 60+30+30.
	folded := &[4]int{7, 8, 1, 120}

	maxB := history(t, c, QueueStatsOptions{Bucket: minute})
	checkBuckets(t, maxB, []bucketWant{r4, r3, {b0, 1, 20, 20, 3, 1, 24, folded, 7, at(10, 0, 55)}})
	if def := history(t, c, QueueStatsOptions{Bucket: minute, Aggregate: AggregateMax}); len(def) != 3 || def[2].QueuedCount != 20 {
		t.Fatalf("AggregateMax differs from the default: %+v", def)
	}
	checkBuckets(t, history(t, c, QueueStatsOptions{Bucket: minute, Aggregate: AggregateMin}),
		[]bucketWant{r4, r3, {b0, 0, 10, 9, 1, 0, 11, folded, 7, at(10, 0, 55)}})
	// avg rounds half away from zero: deferred (1+0)/2, ready (9+20)/2, failed (0+1)/2, total (11+24)/2.
	checkBuckets(t, history(t, c, QueueStatsOptions{Bucket: minute, Aggregate: AggregateAvg}),
		[]bucketWant{r4, r3, {b0, 1, 15, 15, 2, 1, 18, folded, 7, at(10, 0, 55)}})

	// The 10:00 bucket's histograms: wait slot 3 holds 1+2, slot 10 holds 3; run slot 5 holds 1+2,
	// slot 6 holds 3. The newest bucket's pass finished nothing: all zeros, not nil.
	wait, run := maxB[2].WaitBins, maxB[2].RunBins
	if len(wait) != LatencySlots || wait[3] != 3 || wait[10] != 3 || run[5] != 3 || run[6] != 3 {
		t.Fatalf("10:00 histograms wait %v run %v", wait, run)
	}
	if n := slices.Max(maxB[0].WaitBins); len(maxB[0].WaitBins) != LatencySlots || n != 0 {
		t.Fatalf("10:02 wait bins %v, want %d zeros", maxB[0].WaitBins, LatencySlots)
	}

	// Percentiles of a bucket come from its added histograms: wait p50 is the third of six jobs, at
	// the top of slot 3; p95 is 5.7 of six, in slot 10 after 3 seen.
	got := history(t, c, QueueStatsOptions{Bucket: minute, Percentiles: []float64{50, 95}})
	p := got[2].Percentiles
	if !near(*p[0].WaitSeconds, pct(3, 0, 3, 3)) || !near(*p[1].WaitSeconds, pct(10, 3, 3, 5.7)) ||
		!near(*p[0].RunSeconds, pct(5, 0, 3, 3)) || !near(*p[1].RunSeconds, pct(6, 3, 3, 5.7)) {
		t.Fatalf("10:00 percentiles %+v", p)
	}
	if got[1].Percentiles[0].WaitSeconds != nil || got[0].Percentiles[0].WaitSeconds != nil {
		t.Fatal("percentiles of a bucket without a histogram, or with an empty one, are not nil")
	}

	// Limit caps the buckets, keeping the newest. From and To bound the counts by captured_on and the
	// counters by delta_on.
	checkBuckets(t, history(t, c, QueueStatsOptions{Bucket: minute, Limit: 2}), []bucketWant{r4, r3})
	checkBuckets(t, history(t, c, QueueStatsOptions{Bucket: minute, From: b1}), []bucketWant{r4, r3})
	checkBuckets(t, history(t, c, QueueStatsOptions{Bucket: minute, To: b1}),
		[]bucketWant{{b0, 1, 20, 20, 3, 1, 24, folded, 7, at(10, 0, 55)}})

	// Two-minute buckets: r1 to r3 and their counters in the first, r4 in the second.
	checkBuckets(t, history(t, c, QueueStatsOptions{Bucket: 2 * minute}), []bucketWant{
		{b2, 0, 9, 9, 0, 2, 11, &[4]int{3, 0, 1, 65}, 9, at(10, 2, 0)},
		{b0, 2, 20, 20, 3, 1, 24, folded, 7, at(10, 0, 55)},
	})

	// MaxDataPoints 2 over the recorded span, 10:00:05 to 10:02:10, is 63 s buckets aligned to the
	// epoch, capped at two. From and To wider than the recorded span give the same buckets.
	width := int64(63)
	auto := history(t, c, QueueStatsOptions{MaxDataPoints: 2})
	if len(auto) == 0 || len(auto) > 2 {
		t.Fatalf("MaxDataPoints 2: %d buckets", len(auto))
	}
	for _, b := range auto {
		if b.CapturedOn.Unix()%width != 0 {
			t.Fatalf("bucket %s is not on a %d s boundary", b.CapturedOn, width)
		}
	}
	if want := at(10, 2, 10).Unix() / width * width; auto[0].CapturedOn.Unix() != want || auto[0].QueuedCount != 9 {
		t.Fatalf("newest auto bucket %+v, want start %d holding r4", auto[0], want)
	}
	wide := history(t, c, QueueStatsOptions{MaxDataPoints: 2, From: at(8, 0, 0), To: at(11, 0, 0)})
	if len(wide) != len(auto) || !wide[0].CapturedOn.Equal(auto[0].CapturedOn) {
		t.Fatalf("From and To wider than the data: %+v, want %+v", wide, auto)
	}
	// Bucket wins over MaxDataPoints.
	checkBuckets(t, history(t, c, QueueStatsOptions{Bucket: minute, MaxDataPoints: 1}), []bucketWant{r4, r3, {b0, 1, 20, 20, 3, 1, 24, folded, 7, at(10, 0, 55)}})
}

// The history options' validation (manager.ts getQueueStats): Limit 1 to 100000, Bucket a positive
// whole number of seconds, MaxDataPoints positive, Aggregate one of three when downsampling,
// Percentiles a non-empty list from 1 to 100. Options that apply only to downsampling are not
// checked without it, and MaxDataPoints is not checked when Bucket is set.
func TestGetQueueStatsHistoryValidation(t *testing.T) {
	t.Parallel()
	c := historyClient(t)
	for name, opts := range map[string]QueueStatsOptions{
		"negative limit":           {Limit: -1},
		"limit too large":          {Limit: QueueStatsMaxLimit + 1},
		"negative bucket":          {Bucket: -time.Second},
		"fractional bucket":        {Bucket: 1500 * time.Millisecond},
		"sub-second bucket":        {Bucket: time.Millisecond},
		"negative max data points": {MaxDataPoints: -1},
		"unknown aggregate":        {Bucket: time.Minute, Aggregate: "median"},
		"empty percentiles":        {Percentiles: []float64{}},
		"percentile below 1":       {Percentiles: []float64{0.5}},
		"percentile above 100":     {Percentiles: []float64{50, 101}},
		"percentile NaN":           {Percentiles: []float64{math.NaN()}},
	} {
		if _, err := c.GetQueueStats(bg, "q", opts); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%s: %v, want ErrInvalidArgument", name, err)
		}
	}
	for name, opts := range map[string]QueueStatsOptions{
		"aggregate without buckets":       {Aggregate: "median"},
		"max data points beside a bucket": {Bucket: time.Minute, MaxDataPoints: -1},
		"limit at the maximum":            {Limit: QueueStatsMaxLimit},
		"percentiles at the bounds":       {Percentiles: []float64{1, 100}},
	} {
		if _, err := c.GetQueueStats(bg, "q", opts); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := c.GetQueueStats(bg, "nope", QueueStatsOptions{}); !errors.Is(err, ErrQueueNotFound) {
		t.Fatalf("missing queue: %v, want ErrQueueNotFound", err)
	}
}

// With PersistQueueStats off, GetQueueStats serves the cached counts as one snapshot whatever the
// history options say, with every throughput field nil, since no counted pass is behind them; the
// percentiles option still applies and reads nil (manager.ts getQueueStats, toSnapshot with
// counted false).
func TestGetQueueStatsWithoutHistory(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})
	mustSend(t, c, "q", nil, SendOptions{})
	// A row with counters, as an instance with persistence on would leave it.
	execSQL(t, c, `UPDATE `+c.Schema()+`.queue SET created_delta = 4, delta_seconds = 60, delta_on = now(), wait_bins = `+binsLiteral(map[int]int{3: 1})+` WHERE name = 'q'`)
	st := statsOf(t, c, "q", QueueStatsOptions{Limit: -1, Bucket: time.Millisecond, Aggregate: "median", From: time.Now().Add(time.Hour), Percentiles: []float64{50}})
	if st.QueuedCount != 1 || st.CreatedDelta != nil || st.CompletedDelta != nil || st.FailedDelta != nil || st.DeltaSeconds != nil ||
		st.DeltaOn != nil || st.WaitBins != nil || st.RunBins != nil || st.ReadyOldestSeconds != nil {
		t.Fatalf("snapshot %+v, want the cached counts with no counters", st)
	}
	if len(st.Percentiles) != 1 || st.Percentiles[0].P != 50 || st.Percentiles[0].WaitSeconds != nil || st.Percentiles[0].RunSeconds != nil {
		t.Fatalf("percentiles %+v, want p50 with nil times", st.Percentiles)
	}
	if _, err := c.GetQueueStats(bg, "q", QueueStatsOptions{Percentiles: []float64{0}}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("invalid percentile without history: %v, want ErrInvalidArgument", err)
	}
	if n := queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.queue_stats`); n != 0 {
		t.Fatalf("%d snapshots, want none", n)
	}
}

// Percentile and AddBins (latency.ts percentile and addBins).
func TestPercentileAndAddBins(t *testing.T) {
	t.Parallel()
	bins := make([]int, LatencySlots)
	if _, ok := Percentile(bins, 50); ok {
		t.Fatal("empty histogram reported a percentile")
	}
	if _, ok := Percentile(nil, 50); ok {
		t.Fatal("nil histogram reported a percentile")
	}
	bins[0] = 1
	if v, ok := Percentile(bins, 100); !ok || v != LatencyMinSeconds {
		t.Fatalf("slot 0: %v, %v; want %v", v, ok, LatencyMinSeconds)
	}
	for _, p := range []float64{0, 0.99, 100.01, math.NaN()} {
		if _, ok := Percentile(bins, p); ok {
			t.Fatalf("p %v reported a percentile", p)
		}
	}
	last := make([]int, LatencySlots)
	last[LatencySlots-1] = 2
	if v, ok := Percentile(last, 50); !ok || !near(v, 0.01*math.Pow(math.Sqrt2, LatencySlots-2)) {
		t.Fatalf("last slot: %v, want its lower edge", v)
	}
	// Four jobs: one in slot 2, three in slot 4. p25 is the top of slot 2, p50 the third of slot 4.
	four := make([]int, LatencySlots)
	four[2], four[4] = 1, 3
	if v, _ := Percentile(four, 25); !near(v, pct(2, 0, 1, 1)) {
		t.Fatalf("p25 %v, want %v", v, pct(2, 0, 1, 1))
	}
	if v, _ := Percentile(four, 50); !near(v, pct(4, 1, 3, 2)) {
		t.Fatalf("p50 %v, want %v", v, pct(4, 1, 3, 2))
	}

	if AddBins(nil, nil) != nil {
		t.Fatal("AddBins(nil, nil) is not nil")
	}
	sum := AddBins(four, bins)
	if sum[0] != 1 || sum[2] != 1 || sum[4] != 3 || four[0] != 0 || bins[4] != 0 {
		t.Fatalf("AddBins = %v, or it changed its arguments", sum)
	}
	if got := AddBins(nil, four); !slices.Equal(got, four) || &got[0] == &four[0] {
		t.Fatal("AddBins(nil, b) is not a copy of b")
	}
}
