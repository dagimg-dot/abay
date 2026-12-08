package abay

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"sync"
	"testing"
	"time"
)

// deadLettered sends a job to source and fails it for good, so its dead letter queue receives a
// copy. source must have RetryLimit 0 and a dead letter queue. It returns the id Send returned and
// the id of the copy.
func deadLettered(t *testing.T, c *Client, source string, data any, opts SendOptions) (orig, copyID string) {
	t.Helper()
	orig = mustSend(t, c, source, data, opts)
	copyID = deadLetterAgain(t, c, source, orig)
	return orig, copyID
}

// deadLetterAgain fails job id of queue for good and returns the id of its dead letter copy.
func deadLetterAgain(t *testing.T, c *Client, queue, id string) string {
	t.Helper()
	if res, err := c.FailByID(bg, queue, []string{id}, map[string]string{"message": "boom"}, SettleOptions{}); err != nil || res.Affected != 1 {
		t.Fatalf("FailByID %s: %+v, %v", id, res, err)
	}
	return queryText(t, c, `SELECT id::text FROM `+c.Schema()+`.job WHERE source_id = $1::uuid`, id)
}

// queryText runs a query returning one text value on the client's pool.
func queryText(t *testing.T, c *Client, sql string, args ...any) string {
	t.Helper()
	rt, err := c.runtime()
	if err != nil {
		t.Fatal(err)
	}
	var s string
	if err := rt.pool.QueryRow(bg, sql, args...).Scan(&s); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return s
}

// redrivenFrom returns the id of the job a redrive created from the job that Send returned as root,
// in queue, still waiting to run.
func redrivenFrom(t *testing.T, c *Client, queue, root string) string {
	t.Helper()
	return queryText(t, c, `SELECT id::text FROM `+c.Schema()+`.job WHERE name = $1 AND source_root_id = $2::uuid AND state = 'created'`, queue, root)
}

func mustRedrive(t *testing.T, c *Client, dlq string, opts RedriveOptions) RedriveResult {
	t.Helper()
	res, err := c.Redrive(bg, dlq, opts)
	if err != nil {
		t.Fatalf("Redrive %s: %v", dlq, err)
	}
	return res
}

func mustPreview(t *testing.T, c *Client, dlq string, opts RedriveOptions) RedrivePreview {
	t.Helper()
	p, err := c.PreviewRedrive(bg, dlq, opts)
	if err != nil {
		t.Fatalf("PreviewRedrive %s: %v", dlq, err)
	}
	return p
}

// previewThenRedrive previews a redrive, runs it with the same options, and fails unless the
// redrive took as many jobs as the preview read routable ones, sent to the same queues. It suits
// redrives without policy conflicts. With a Limit the preview reads any matching jobs, not the
// oldest, so only the counts are compared.
func previewThenRedrive(t *testing.T, c *Client, dlq string, opts RedriveOptions) (RedrivePreview, RedriveResult) {
	t.Helper()
	p := mustPreview(t, c, dlq, opts)
	res := mustRedrive(t, c, dlq, opts)
	if res.Conflicted != 0 {
		t.Fatalf("redrive had %d conflicts, want none", res.Conflicted)
	}
	if res.Moved != p.Total-p.Unroutable {
		t.Fatalf("redrive moved %d, preview read %d routable (%+v)", res.Moved, p.Total-p.Unroutable, p)
	}
	if opts.Limit == 0 && !slices.Equal(res.Destinations, p.Destinations) {
		t.Fatalf("redrive destinations %+v, preview %+v", res.Destinations, p.Destinations)
	}
	return p, res
}

// A job that failed after its retries is redriven into its source queue as a new job: fresh
// attempts, no output, the source queue's settings as they are now (not the job's own send
// options), its data, priority, singleton key and group kept, and the dead letter row gone. Both
// queues in the shared table, and both in partitions of their own.
func TestRedriveMovesDeadLetteredJob(t *testing.T) {
	t.Parallel()
	for _, partition := range []bool{false, true} {
		t.Run(fmt.Sprintf("partition=%v", partition), func(t *testing.T) {
			t.Parallel()
			c, _ := startNew(t)
			mustCreate(t, c, "q.dead", QueueOptions{Partition: partition})
			mustCreate(t, c, "q", QueueOptions{Partition: partition, RetryLimit: Ptr(1), DeadLetter: "q.dead"})
			orig := mustSend(t, c, "q", map[string]int{"order": 7}, SendOptions{
				Priority: 3, SingletonKey: "k7", Group: &Group{ID: "tenant", Tier: "gold"},
				ExpireIn: 30 * time.Second, RetryLimit: Ptr(1),
			})
			for range 2 {
				if _, err := c.Fail(bg, "q", []*Job{fetchOne(t, c, "q", orig)}, "boom", SettleOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			wantState(t, c, "q", orig, JobFailed)
			copyID := queryText(t, c, `SELECT id::text FROM `+c.Schema()+`.job WHERE source_id = $1::uuid`, orig)
			if j := wantState(t, c, "q.dead", copyID, JobCreated); j.SourceRetryCount == nil || *j.SourceRetryCount != 1 {
				t.Fatalf("dead letter copy: SourceRetryCount %v, want 1", j.SourceRetryCount)
			}

			// The source queue's settings change after the job was dead-lettered.
			if err := c.UpdateQueue(bg, "q", UpdateQueueOptions{
				RetryLimit: Ptr(4), RetryDelay: Ptr(5 * time.Second), ExpireIn: Ptr(2 * time.Minute),
				DeleteAfter: Ptr(time.Hour), Heartbeat: Ptr(20 * time.Second),
			}); err != nil {
				t.Fatal(err)
			}

			res := mustRedrive(t, c, "q.dead", RedriveOptions{})
			if res.Moved != 1 || res.Conflicted != 0 || !slices.Equal(res.Destinations, []RedriveDestination{{"q", 1}}) {
				t.Fatalf("Redrive: %+v", res)
			}
			if n := countJobs(t, c, "q.dead"); n != 0 {
				t.Fatalf("dead letter queue still holds %d jobs", n)
			}
			id := redrivenFrom(t, c, "q", orig)
			j := wantState(t, c, "q", id, JobCreated)
			if id == orig || id == copyID {
				t.Fatalf("redriven job reuses id %s", id)
			}
			if j.RetryCount != 0 || j.RetryLimit != 4 || j.RetryDelay != 5*time.Second || j.ExpireIn != 2*time.Minute ||
				j.DeleteAfter != time.Hour || j.Heartbeat == nil || *j.Heartbeat != 20*time.Second {
				t.Fatalf("redriven job settings: retry %d/%d delay %s expire %s delete %s heartbeat %v",
					j.RetryCount, j.RetryLimit, j.RetryDelay, j.ExpireIn, j.DeleteAfter, j.Heartbeat)
			}
			if j.Priority != 3 || j.SingletonKey != "k7" || j.GroupID != "tenant" || j.GroupTier != "gold" ||
				string(j.Data) != `{"order": 7}` || j.Policy != PolicyStandard || j.DeadLetter != "q.dead" {
				t.Fatalf("redriven job identity: %+v", j)
			}
			if j.Output != nil || j.SourceName != "" || j.SourceID != "" || j.SourceOutput != nil ||
				j.SourceRetryCount != nil || j.SourceCreatedOn != nil || j.SourceRootID != orig || j.Blocking {
				t.Fatalf("redriven job provenance: output %s source %q %q %s %v %v root %q blocking %v",
					j.Output, j.SourceName, j.SourceID, j.SourceOutput, j.SourceRetryCount, j.SourceCreatedOn, j.SourceRootID, j.Blocking)
			}
			fetchOne(t, c, "q", id)
		})
	}
}

// source_root_id names the job Send created through two dead letter and redrive trips, while
// source_id names the job that failed last.
func TestRedriveProvenanceChain(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "q.dead", QueueOptions{})
	mustCreate(t, c, "q", QueueOptions{RetryLimit: Ptr(0), DeadLetter: "q.dead"})
	orig, copy1 := deadLettered(t, c, "q", nil, SendOptions{})
	if j := mustGetJob(t, c, "q.dead", copy1); j.SourceID != orig || j.SourceRootID != orig || j.SourceName != "q" {
		t.Fatalf("first copy: source %q root %q name %q", j.SourceID, j.SourceRootID, j.SourceName)
	}
	mustRedrive(t, c, "q.dead", RedriveOptions{})
	second := redrivenFrom(t, c, "q", orig)

	copy2 := deadLetterAgain(t, c, "q", second)
	if j := mustGetJob(t, c, "q.dead", copy2); j.SourceID != second || j.SourceRootID != orig {
		t.Fatalf("second copy: source %q root %q, want %q and %q", j.SourceID, j.SourceRootID, second, orig)
	}
	mustRedrive(t, c, "q.dead", RedriveOptions{})
	third := redrivenFrom(t, c, "q", orig)
	if third == second {
		t.Fatal("second redrive reused the first redriven job's id")
	}
	if n := queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.job WHERE source_root_id = $1::uuid OR id = $1::uuid`, orig); n != 3 {
		t.Fatalf("chain of %s has %d jobs, want 3 (the original, the failed redrive and the live one)", orig, n)
	}
}

// Each filter narrows a redrive, and the preview with the same options reads exactly what the
// redrive then moves.
func TestRedriveFilters(t *testing.T) {
	t.Parallel()

	// setup creates sources a and b dead-lettering to dlq, and in dlq: two jobs from a (data
	// tenant x, then y), one from b (tenant x), one sent straight to dlq (no source), each in its
	// own statement so their created_on order is the order here. It returns their dlq ids in that
	// order and the instant between the second and the third.
	setup := func(t *testing.T) (*Client, []string, time.Time) {
		t.Helper()
		c, _ := startNew(t)
		mustCreate(t, c, "dlq", QueueOptions{})
		mustCreate(t, c, "a", QueueOptions{RetryLimit: Ptr(0), DeadLetter: "dlq"})
		mustCreate(t, c, "b", QueueOptions{RetryLimit: Ptr(0), DeadLetter: "dlq"})
		mustCreate(t, c, "other", QueueOptions{})
		_, a1 := deadLettered(t, c, "a", map[string]string{"tenant": "x"}, SendOptions{})
		_, a2 := deadLettered(t, c, "a", map[string]string{"tenant": "y"}, SendOptions{})
		time.Sleep(10 * time.Millisecond)
		mid := dbNow(t, c)
		time.Sleep(10 * time.Millisecond)
		_, b1 := deadLettered(t, c, "b", map[string]string{"tenant": "x"}, SendOptions{})
		direct := mustSend(t, c, "dlq", map[string]string{"tenant": "x"}, SendOptions{})
		return c, []string{a1, a2, b1, direct}, mid
	}

	type want struct {
		dests      []RedriveDestination
		unroutable int
		left       []int // indexes of the setup jobs still in dlq after the redrive
	}
	cases := []struct {
		name string
		opts func(ids []string, mid time.Time) RedriveOptions
		want want
	}{
		{"none", func([]string, time.Time) RedriveOptions { return RedriveOptions{} },
			want{[]RedriveDestination{{"a", 2}, {"b", 1}}, 1, []int{3}}},
		{"limit takes the oldest", func([]string, time.Time) RedriveOptions { return RedriveOptions{Limit: 1} },
			// The preview reads at most one job of each kind. The redrive moves the oldest.
			want{[]RedriveDestination{{"a", 1}}, 1, []int{1, 2, 3}}},
		{"createdBefore", func(_ []string, mid time.Time) RedriveOptions { return RedriveOptions{CreatedBefore: mid} },
			want{[]RedriveDestination{{"a", 2}}, 0, []int{2, 3}}},
		{"sourceName", func([]string, time.Time) RedriveOptions { return RedriveOptions{SourceName: "b"} },
			want{[]RedriveDestination{{"b", 1}}, 0, []int{0, 1, 3}}},
		{"data", func([]string, time.Time) RedriveOptions {
			return RedriveOptions{Data: map[string]string{"tenant": "x"}}
		}, want{[]RedriveDestination{{"a", 1}, {"b", 1}}, 1, []int{1, 3}}},
		{"ids", func(ids []string, _ time.Time) RedriveOptions { return RedriveOptions{IDs: []string{ids[1], ids[3]}} },
			want{[]RedriveDestination{{"a", 1}}, 1, []int{0, 2, 3}}},
		{"destination routes every job, with or without a source", func([]string, time.Time) RedriveOptions {
			return RedriveOptions{Destination: "other"}
		}, want{[]RedriveDestination{{"other", 4}}, 0, nil}},
		{"destination that does not exist", func([]string, time.Time) RedriveOptions {
			return RedriveOptions{Destination: "missing"}
		}, want{nil, 4, []int{0, 1, 2, 3}}},
		{"filters combine", func(_ []string, mid time.Time) RedriveOptions {
			return RedriveOptions{SourceName: "a", Data: map[string]string{"tenant": "y"}, CreatedBefore: mid, Destination: "b"}
		}, want{[]RedriveDestination{{"b", 1}}, 0, []int{0, 2, 3}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c, ids, mid := setup(t)
			opts := tc.opts(ids, mid)
			p, res := previewThenRedrive(t, c, "dlq", opts)
			if opts.Limit != 0 {
				p.Destinations = res.Destinations // the preview's pick is unordered; the redrive's is the oldest
			}
			if !slices.Equal(p.Destinations, tc.want.dests) || p.Unroutable != tc.want.unroutable {
				t.Fatalf("preview %+v, want destinations %+v and %d unroutable", p, tc.want.dests, tc.want.unroutable)
			}
			var left []int
			for i, id := range ids {
				if queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.job WHERE name = 'dlq' AND id = $1::uuid`, id) == 1 {
					left = append(left, i)
				}
			}
			if !slices.Equal(left, tc.want.left) {
				t.Fatalf("jobs left in dlq %v, want %v", left, tc.want.left)
			}
			// Without a limit the redrive took every match, so a second preview reads none it could move.
			if opts.Limit == 0 {
				if p2 := mustPreview(t, c, "dlq", opts); p2.Total != p2.Unroutable {
					t.Fatalf("after the redrive the preview still reads routable jobs: %+v", p2)
				}
			}
		})
	}
}

// Jobs with no source queue, or whose source queue was deleted, stay in the dead letter queue and
// are reported as unroutable; a Destination moves them.
func TestRedriveUnroutable(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "dlq", QueueOptions{})
	mustCreate(t, c, "gone", QueueOptions{RetryLimit: Ptr(0), DeadLetter: "dlq"})
	mustCreate(t, c, "kept", QueueOptions{RetryLimit: Ptr(0), DeadLetter: "dlq"})
	_, fromGone := deadLettered(t, c, "gone", nil, SendOptions{})
	_, fromKept := deadLettered(t, c, "kept", nil, SendOptions{})
	direct := mustSend(t, c, "dlq", nil, SendOptions{})
	if err := c.DeleteQueue(bg, "gone"); err != nil {
		t.Fatal(err)
	}

	p, res := previewThenRedrive(t, c, "dlq", RedriveOptions{})
	if p.Total != 3 || p.Unroutable != 2 || res.Moved != 1 {
		t.Fatalf("preview %+v, redrive %+v", p, res)
	}
	wantState(t, c, "dlq", fromGone, JobCreated)
	wantState(t, c, "dlq", direct, JobCreated)
	if n := queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.job WHERE name = 'dlq' AND id = $1::uuid`, fromKept); n != 0 {
		t.Fatal("the routable job is still in the dead letter queue")
	}
	if p := mustPreview(t, c, "dlq", RedriveOptions{}); p.Total != 2 || p.Unroutable != 2 || p.Destinations != nil {
		t.Fatalf("second preview %+v", p)
	}
	if res := mustRedrive(t, c, "dlq", RedriveOptions{}); res.Moved != 0 || res.Conflicted != 0 || res.Destinations != nil {
		t.Fatalf("second redrive %+v", res)
	}

	mustCreate(t, c, "rescue", QueueOptions{})
	if _, res := previewThenRedrive(t, c, "dlq", RedriveOptions{Destination: "rescue"}); res.Moved != 2 {
		t.Fatalf("redrive with a destination: %+v", res)
	}
}

// A job the destination's policy refuses is failed in place with the redrive_conflict output, later
// redrives skip it, and a Retry once the colliding job is gone makes it a candidate again. Within
// one batch the older of two colliding jobs moves.
func TestRedriveConflict(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "dlq", QueueOptions{})
	mustCreate(t, c, "short", QueueOptions{Policy: PolicyShort, RetryLimit: Ptr(0), DeadLetter: "dlq"})
	_, refused := deadLettered(t, c, "short", nil, SendOptions{SingletonKey: "k"})
	holder := mustSend(t, c, "short", nil, SendOptions{SingletonKey: "k"})

	if p := mustPreview(t, c, "dlq", RedriveOptions{}); p.Total != 1 || p.Unroutable != 0 {
		t.Fatalf("preview before the conflict: %+v", p) // the preview cannot see the conflict
	}
	res := mustRedrive(t, c, "dlq", RedriveOptions{})
	if res.Moved != 0 || res.Conflicted != 1 || res.Destinations != nil {
		t.Fatalf("Redrive: %+v", res)
	}
	j := wantState(t, c, "dlq", refused, JobFailed)
	out := outputMap(t, j)
	if out["reason"] != RedriveConflictReason || out["destination"] != "short" || out["policy"] != "short" ||
		out["singletonKey"] != "k" || out["message"] != "Not redriven: queue short already has a job with singletonKey k under its short policy" {
		t.Fatalf("conflict output %v", out)
	}
	if j.CompletedOn == nil || string(j.SourceOutput) != `{"message": "boom"}` {
		t.Fatalf("conflicted job: completed %v source output %s", j.CompletedOn, j.SourceOutput)
	}

	// Failed jobs are not candidates, so the next redrive and preview leave it alone.
	if res := mustRedrive(t, c, "dlq", RedriveOptions{}); res.Moved != 0 || res.Conflicted != 0 {
		t.Fatalf("second Redrive: %+v", res)
	}
	if p := mustPreview(t, c, "dlq", RedriveOptions{}); p.Total != 0 {
		t.Fatalf("preview after the conflict: %+v", p)
	}

	// Once the job it collided with is gone, a retry makes it a candidate and it moves.
	if _, err := c.DeleteJobByID(bg, "short", []string{holder}, SettleOptions{}); err != nil {
		t.Fatal(err)
	}
	if res, err := c.Retry(bg, "dlq", []string{refused}, SettleOptions{}); err != nil || res.Affected != 1 {
		t.Fatalf("Retry: %+v, %v", res, err)
	}
	if _, res := previewThenRedrive(t, c, "dlq", RedriveOptions{}); res.Moved != 1 {
		t.Fatalf("redrive after the retry: %+v", res)
	}

	// Two dead letter jobs with one key: the older moves, the newer is refused by it.
	if _, err := c.DeleteJobByID(bg, "short", []string{queryText(t, c, `SELECT id::text FROM `+c.Schema()+`.job WHERE name = 'short' AND state = 'created'`)}, SettleOptions{}); err != nil {
		t.Fatal(err)
	}
	_, older := deadLettered(t, c, "short", nil, SendOptions{SingletonKey: "pair"})
	_, newer := deadLettered(t, c, "short", nil, SendOptions{SingletonKey: "pair"})
	if res := mustRedrive(t, c, "dlq", RedriveOptions{}); res.Moved != 1 || res.Conflicted != 1 {
		t.Fatalf("batch with a collision: %+v", res)
	}
	if n := queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.job WHERE name = 'dlq' AND id = $1::uuid`, older); n != 0 {
		t.Fatal("the older job of the pair did not move")
	}
	wantState(t, c, "dlq", newer, JobFailed)
}

// In a key_strict_fifo dead letter queue only the oldest refused job per key is failed. The others
// stay queued behind it, and neither redrive nor preview takes them while it holds the key.
func TestRedriveConflictKeyStrictFIFO(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "kdlq", QueueOptions{Policy: PolicyKeyStrictFIFO})
	mustCreate(t, c, "short", QueueOptions{Policy: PolicyShort})
	mustSend(t, c, "short", nil, SendOptions{SingletonKey: "a"})
	var ids []string
	for range 3 {
		ids = append(ids, mustSend(t, c, "kdlq", nil, SendOptions{SingletonKey: "a"}))
	}
	free := mustSend(t, c, "kdlq", nil, SendOptions{SingletonKey: "b"})
	opts := RedriveOptions{Destination: "short"}

	if p := mustPreview(t, c, "kdlq", opts); p.Total != 4 {
		t.Fatalf("preview: %+v", p)
	}
	res := mustRedrive(t, c, "kdlq", opts)
	if res.Moved != 1 || res.Conflicted != 1 {
		t.Fatalf("Redrive: %+v", res)
	}
	wantState(t, c, "kdlq", ids[0], JobFailed)
	wantState(t, c, "kdlq", ids[1], JobCreated)
	wantState(t, c, "kdlq", ids[2], JobCreated)
	if n := queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.job WHERE name = 'kdlq' AND id = $1::uuid`, free); n != 0 {
		t.Fatal("the job with a free key did not move")
	}
	if p := mustPreview(t, c, "kdlq", opts); p.Total != 0 {
		t.Fatalf("preview with the key held: %+v", p)
	}
	if res := mustRedrive(t, c, "kdlq", opts); res.Moved != 0 || res.Conflicted != 0 {
		t.Fatalf("redrive with the key held: %+v", res)
	}
}

// A key_strict_fifo destination requires a singleton key. In a mixed batch the keyed jobs move and
// each job without a key is failed in place with the RedriveKeyRequiredReason output, counted in
// Conflicted, instead of aborting the batch. PreviewRedrive counts those jobs as unroutable. It
// holds for a Destination override and for a source queue recreated as key_strict_fifo, on the
// shared table and on a partition of its own. A Retry and a redrive to a queue without the policy
// moves them.
func TestRedriveKeyStrictFIFODestinationNeedsKey(t *testing.T) {
	t.Parallel()
	for _, partition := range []bool{false, true} {
		t.Run(fmt.Sprintf("partition=%v", partition), func(t *testing.T) {
			t.Parallel()
			c, _ := startNew(t)
			mustCreate(t, c, "dlq", QueueOptions{})
			mustCreate(t, c, "fifo", QueueOptions{Policy: PolicyKeyStrictFIFO, Partition: partition})
			var keyed, unkeyed []string
			for i := range 6 {
				if i%2 == 0 {
					keyed = append(keyed, mustSend(t, c, "dlq", map[string]int{"n": i}, SendOptions{SingletonKey: fmt.Sprint("k", i)}))
				} else {
					unkeyed = append(unkeyed, mustSend(t, c, "dlq", map[string]int{"n": i}, SendOptions{}))
				}
			}
			opts := RedriveOptions{Destination: "fifo"}

			p := mustPreview(t, c, "dlq", opts)
			want := []RedriveDestination{{Name: "fifo", Count: 3}}
			if p.Total != 6 || p.Unroutable != 3 || !slices.Equal(p.Destinations, want) {
				t.Fatalf("preview: %+v", p)
			}
			res := mustRedrive(t, c, "dlq", opts)
			if res.Moved != 3 || res.Conflicted != 3 || !slices.Equal(res.Destinations, want) {
				t.Fatalf("Redrive: %+v", res)
			}
			for _, id := range keyed {
				if n := queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.job WHERE name = 'dlq' AND id = $1::uuid`, id); n != 0 {
					t.Fatalf("keyed job %s is still in the dead letter queue", id)
				}
			}
			if n := queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.job WHERE name = 'fifo' AND state = 'created' AND singleton_key IN ('k0', 'k2', 'k4')`); n != 3 {
				t.Fatalf("%d keyed jobs in the destination, want 3", n)
			}
			for _, id := range unkeyed {
				j := wantState(t, c, "dlq", id, JobFailed)
				out := outputMap(t, j)
				if out["reason"] != RedriveKeyRequiredReason || out["destination"] != "fifo" || out["policy"] != "key_strict_fifo" ||
					out["singletonKey"] != nil || out["message"] != "Not redriven: queue fifo requires a singletonKey under its key_strict_fifo policy" {
					t.Fatalf("job %s output %v", id, out)
				}
				if j.CompletedOn == nil {
					t.Fatalf("job %s has no completed time", id)
				}
			}

			// Failed jobs are not candidates, so the drain ends.
			if p := mustPreview(t, c, "dlq", opts); p.Total != 0 {
				t.Fatalf("preview after the redrive: %+v", p)
			}
			if res := mustRedrive(t, c, "dlq", opts); res.Moved != 0 || res.Conflicted != 0 {
				t.Fatalf("second Redrive: %+v", res)
			}

			// Retried, they move to a queue without the policy.
			mustCreate(t, c, "plain", QueueOptions{})
			if res, err := c.Retry(bg, "dlq", unkeyed, SettleOptions{}); err != nil || res.Affected != 3 {
				t.Fatalf("Retry: %+v, %v", res, err)
			}
			if _, res := previewThenRedrive(t, c, "dlq", RedriveOptions{Destination: "plain"}); res.Moved != 3 {
				t.Fatalf("redrive to plain: %+v", res)
			}

			// Routed by source: the source queue was recreated as key_strict_fifo after its jobs
			// were dead-lettered.
			mustCreate(t, c, "src", QueueOptions{RetryLimit: Ptr(0), DeadLetter: "dlq"})
			_, withKey := deadLettered(t, c, "src", nil, SendOptions{SingletonKey: "s"})
			_, noKey := deadLettered(t, c, "src", nil, SendOptions{})
			if err := c.DeleteQueue(bg, "src"); err != nil {
				t.Fatal(err)
			}
			mustCreate(t, c, "src", QueueOptions{Policy: PolicyKeyStrictFIFO, Partition: partition})
			if p := mustPreview(t, c, "dlq", RedriveOptions{}); p.Total != 2 || p.Unroutable != 1 {
				t.Fatalf("preview by source: %+v", p)
			}
			if res := mustRedrive(t, c, "dlq", RedriveOptions{}); res.Moved != 1 || res.Conflicted != 1 {
				t.Fatalf("Redrive by source: %+v", res)
			}
			if n := queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.job WHERE name = 'dlq' AND id = $1::uuid`, withKey); n != 0 {
				t.Fatal("the keyed job did not move back to its source")
			}
			if out := outputMap(t, wantState(t, c, "dlq", noKey, JobFailed)); out["reason"] != RedriveKeyRequiredReason || out["destination"] != "src" {
				t.Fatalf("job without a key routed by source: %v", out)
			}
		})
	}
}

// A moved flow parent takes its dependency rows along: the redriven job is blocking and its
// dependents now wait for it. A job without dependents is not blocking.
func TestRedriveRepointsDependencies(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "dlq", QueueOptions{})
	mustCreate(t, c, "parent", QueueOptions{RetryLimit: Ptr(0), DeadLetter: "dlq"})
	mustCreate(t, c, "child", QueueOptions{})
	s := c.Schema()
	parent := mustSend(t, c, "parent", nil, SendOptions{})
	loner := mustSend(t, c, "parent", nil, SendOptions{})
	child := mustSend(t, c, "child", nil, SendOptions{})
	execSQL(t, c, `UPDATE `+s+`.job SET blocking = true WHERE id = $1::uuid`, parent)
	execSQL(t, c, `UPDATE `+s+`.job SET blocked = true, pending_dependencies = 1 WHERE id = $1::uuid`, child)
	execSQL(t, c, `INSERT INTO `+s+`.job_dependency (child_name, child_id, parent_name, parent_id) VALUES ('child', $1::uuid, 'parent', $2::uuid)`, child, parent)
	deadLetterAgain(t, c, "parent", parent)
	deadLetterAgain(t, c, "parent", loner)

	if res := mustRedrive(t, c, "dlq", RedriveOptions{}); res.Moved != 2 {
		t.Fatalf("Redrive: %+v", res)
	}
	newParent := redrivenFrom(t, c, "parent", parent)
	if j := mustGetJob(t, c, "parent", newParent); !j.Blocking {
		t.Fatal("the redriven parent is not blocking")
	}
	if j := mustGetJob(t, c, "parent", redrivenFrom(t, c, "parent", loner)); j.Blocking {
		t.Fatal("the redriven job without dependents is blocking")
	}
	got := queryText(t, c, `SELECT parent_name || '/' || parent_id::text FROM `+s+`.job_dependency WHERE child_id = $1::uuid`, child)
	if got != "parent/"+newParent {
		t.Fatalf("dependency points at %s, want parent/%s", got, newParent)
	}
	if j := mustGetJob(t, c, "child", child); !j.Blocked || j.PendingDependencies != 1 {
		t.Fatalf("child: blocked %v pending %d", j.Blocked, j.PendingDependencies)
	}
}

// Redrives running at once on one dead letter queue, from two clients, never move a job twice:
// every job arrives in the source queue exactly once and their moved counts add up.
func TestRedriveConcurrent(t *testing.T) {
	t.Parallel()
	const jobs = 300
	c, cfg := startNew(t)
	other := startClient(t, cfg)
	mustCreate(t, c, "dlq", QueueOptions{})
	mustCreate(t, c, "q", QueueOptions{RetryLimit: Ptr(0), DeadLetter: "dlq"})
	recs := make([]JobInsert, jobs)
	for i := range recs {
		recs[i] = JobInsert{Data: map[string]int{"n": i}}
	}
	ids, err := c.Insert(bg, "q", recs, InsertOptions{})
	if err != nil || len(ids) != jobs {
		t.Fatalf("Insert: %d, %v", len(ids), err)
	}
	if res, err := c.FailByID(bg, "q", ids, nil, SettleOptions{}); err != nil || res.Affected != jobs {
		t.Fatalf("FailByID: %+v, %v", res, err)
	}

	rt, err := c.runtime()
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	moved := 0
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := range 6 {
		client := c
		if i%2 == 1 {
			client = other
		}
		wg.Go(func() {
			for {
				res, err := client.Redrive(bg, "dlq", RedriveOptions{Limit: 17})
				if err != nil {
					errs <- err
					return
				}
				if res.Conflicted != 0 {
					errs <- fmt.Errorf("conflicts: %+v", res)
					return
				}
				mu.Lock()
				moved += res.Moved
				mu.Unlock()
				if res.Moved > 0 {
					continue
				}
				// Nothing moved: the rest may be locked by another redrive, or gone.
				var left int
				if err := rt.pool.QueryRow(bg, `SELECT count(*) FROM `+c.Schema()+`.job WHERE name = 'dlq'`).Scan(&left); err != nil {
					errs <- err
					return
				}
				if left == 0 {
					return
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	s := c.Schema()
	if moved != jobs {
		t.Fatalf("redrives moved %d in all, want %d", moved, jobs)
	}
	if n := queryInt(t, c, `SELECT count(*) FROM `+s+`.job WHERE name = 'q' AND state = 'created'`); n != jobs {
		t.Fatalf("source queue holds %d redriven jobs, want %d", n, jobs)
	}
	if n := queryInt(t, c, `SELECT count(DISTINCT data) FROM `+s+`.job WHERE name = 'q' AND state = 'created'`); n != jobs {
		t.Fatalf("source queue holds %d distinct payloads, want %d", n, jobs)
	}
	if n := queryInt(t, c, `SELECT count(DISTINCT source_root_id) FROM `+s+`.job WHERE name = 'q' AND state = 'created'`); n != jobs {
		t.Fatalf("source queue holds %d distinct roots, want %d", n, jobs)
	}
}

// A redrive in a caller's transaction that rolls back moves nothing and notifies nothing; one that
// commits moves the jobs and notifies at commit.
func TestRedriveCallerTransaction(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "dlq", QueueOptions{})
	mustCreate(t, c, "q", QueueOptions{Notify: true, RetryLimit: Ptr(0), DeadLetter: "dlq"})
	orig, copyID := deadLettered(t, c, "q", nil, SendOptions{})
	wait := listenSchema(t, c)
	for {
		if _, ok := wait(100 * time.Millisecond); !ok {
			break // drop the send's own notification
		}
	}
	rt, err := c.runtime()
	if err != nil {
		t.Fatal(err)
	}

	tx, err := rt.pool.Begin(bg)
	if err != nil {
		t.Fatal(err)
	}
	res, err := c.Redrive(bg, "dlq", RedriveOptions{DB: tx})
	if err != nil || res.Moved != 1 {
		t.Fatalf("Redrive in a transaction: %+v, %v", res, err)
	}
	if p, err := c.PreviewRedrive(bg, "dlq", RedriveOptions{DB: tx}); err != nil || p.Total != 0 {
		t.Fatalf("preview in the transaction: %+v, %v", p, err)
	}
	if err := tx.Rollback(bg); err != nil {
		t.Fatal(err)
	}
	if p, ok := wait(500 * time.Millisecond); ok {
		t.Fatalf("a rolled-back redrive notified %q", p)
	}
	wantState(t, c, "dlq", copyID, JobCreated)
	if n := countJobs(t, c, "q"); n != 1 {
		t.Fatalf("source queue holds %d jobs after the rollback, want the failed original only", n)
	}

	tx, err = rt.pool.Begin(bg)
	if err != nil {
		t.Fatal(err)
	}
	if res, err := c.Redrive(bg, "dlq", RedriveOptions{DB: tx}); err != nil || res.Moved != 1 {
		t.Fatalf("Redrive in a transaction: %+v, %v", res, err)
	}
	if p, ok := wait(200 * time.Millisecond); ok {
		t.Fatalf("an uncommitted redrive notified %q", p)
	}
	if err := tx.Commit(bg); err != nil {
		t.Fatal(err)
	}
	if p, ok := wait(time.Second); !ok || p != "q" {
		t.Fatalf("committed redrive: notification %q (%v), want q", p, ok)
	}
	wantState(t, c, "q", redrivenFrom(t, c, "q", orig), JobCreated)
}

// A redrive notifies each destination queue with notify set that received a job, once, and no
// other queue: not one without notify, and not one whose jobs the filter left out.
func TestRedriveNotify(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "dlq", QueueOptions{})
	for _, q := range []string{"loud1", "loud2", "loud3", "quiet"} {
		mustCreate(t, c, q, QueueOptions{Notify: q != "quiet", RetryLimit: Ptr(0), DeadLetter: "dlq"})
		for range 2 {
			deadLettered(t, c, q, nil, SendOptions{})
		}
	}
	wait := listenSchema(t, c)
	drain := func() []string {
		var got []string
		for {
			p, ok := wait(300 * time.Millisecond)
			if !ok {
				break
			}
			got = append(got, p)
		}
		sort.Strings(got)
		return got
	}
	drain()

	ids := []string{}
	for _, q := range []string{"loud1", "loud2", "quiet"} {
		for range 2 {
			ids = append(ids, queryText(t, c, `SELECT id::text FROM `+c.Schema()+`.job WHERE name = 'dlq' AND source_name = $1 AND NOT (id::text = ANY($2::text[])) LIMIT 1`, q, ids))
		}
	}
	if res := mustRedrive(t, c, "dlq", RedriveOptions{IDs: ids}); res.Moved != 6 {
		t.Fatalf("Redrive: %+v", res)
	}
	if got, want := drain(), []string{"loud1", "loud2"}; !slices.Equal(got, want) {
		t.Fatalf("notifications %v, want %v", got, want)
	}
	if res := mustRedrive(t, c, "dlq", RedriveOptions{}); res.Moved != 2 {
		t.Fatalf("second Redrive: %+v", res)
	}
	if got, want := drain(), []string{"loud3"}; !slices.Equal(got, want) {
		t.Fatalf("second redrive notifications %v, want %v", got, want)
	}
}

// A redriven job reaches a sleeping worker of its source queue well within the worker's 30s polling
// interval: on the same client through the local wake (LISTEN off), and from another client through
// NOTIFY.
func TestRedriveWakesWorkers(t *testing.T) {
	t.Parallel()
	for _, remote := range []bool{false, true} {
		t.Run(map[bool]string{false: "local", true: "notify"}[remote], func(t *testing.T) {
			t.Parallel()
			e := newWorkEnv(t, func(cfg *Config) { cfg.ListenNotify = Ptr(remote) })
			mustCreate(t, e.c, "q.dead", QueueOptions{})
			mustCreate(t, e.c, "q", QueueOptions{Notify: remote, RetryLimit: Ptr(0), DeadLetter: "q.dead"})
			actor := e.c
			if remote {
				cfg := e.cfg
				cfg.ListenNotify = Ptr(false)
				actor = startClient(t, cfg)
				waitFor(t, 5*time.Second, "LISTEN", e.c.workers.listening.Load)
			}
			deadLettered(t, actor, "q", nil, SendOptions{})
			ch := handledAt(t, e.c, "q", WorkOptions{})
			begin := time.Now()
			if res := mustRedrive(t, actor, "q.dead", RedriveOptions{}); res.Moved != 1 {
				t.Fatalf("Redrive: %+v", res)
			}
			pickedWithin(t, ch, begin, wakeLimit, "the redriven job ("+t.Name()+")")
		})
	}
}

// Invalid arguments are ErrInvalidArgument and an unknown dead letter queue is ErrQueueNotFound,
// before anything runs.
func TestRedriveValidation(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "dlq", QueueOptions{})
	ch := make(chan int)
	invalid := []struct {
		name    string
		opts    RedriveOptions
		preview bool // only PreviewRedrive refuses it
		redrive bool // only Redrive refuses it
	}{
		{"negative limit", RedriveOptions{Limit: -1}, false, false},
		{"preview limit above the maximum", RedriveOptions{Limit: listLimitMax + 1}, true, false},
		{"destination name", RedriveOptions{Destination: "bad name"}, false, false},
		{"source name", RedriveOptions{SourceName: "bad name"}, false, false},
		{"data array", RedriveOptions{Data: []int{1}}, false, false},
		{"data string", RedriveOptions{Data: "x"}, false, false},
		{"data that does not marshal", RedriveOptions{Data: ch}, false, false},
		{"empty ids", RedriveOptions{IDs: []string{}}, false, false},
		{"id not a uuid", RedriveOptions{IDs: []string{"nope"}}, false, false},
	}
	for _, tc := range invalid {
		_, rerr := c.Redrive(bg, "dlq", tc.opts)
		_, perr := c.PreviewRedrive(bg, "dlq", tc.opts)
		if !tc.preview && !errors.Is(rerr, ErrInvalidArgument) {
			t.Errorf("Redrive with %s: %v, want ErrInvalidArgument", tc.name, rerr)
		}
		if tc.preview && rerr != nil {
			t.Errorf("Redrive with %s: %v, want no error", tc.name, rerr)
		}
		if !tc.redrive && !errors.Is(perr, ErrInvalidArgument) {
			t.Errorf("PreviewRedrive with %s: %v, want ErrInvalidArgument", tc.name, perr)
		}
	}
	if _, err := c.Redrive(bg, "bad name", RedriveOptions{}); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("Redrive of an invalid queue name: %v", err)
	}
	if _, err := c.Redrive(bg, "missing", RedriveOptions{}); !errors.Is(err, ErrQueueNotFound) {
		t.Errorf("Redrive of a missing queue: %v", err)
	}
	if _, err := c.PreviewRedrive(bg, "missing", RedriveOptions{}); !errors.Is(err, ErrQueueNotFound) {
		t.Errorf("PreviewRedrive of a missing queue: %v", err)
	}
	// A JSON object built from a struct is accepted, and an id in any uuid spelling.
	type tenant struct {
		Tenant string `json:"tenant"`
	}
	opts := RedriveOptions{Data: tenant{"x"}, IDs: []string{"{A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11}"}, Limit: listLimitMax}
	if _, err := c.PreviewRedrive(bg, "dlq", opts); err != nil {
		t.Errorf("PreviewRedrive with valid options: %v", err)
	}
	if _, err := c.Redrive(bg, "dlq", opts); err != nil {
		t.Errorf("Redrive with valid options: %v", err)
	}

	stopped := newClient(t, testConfig(t))
	if _, err := stopped.Redrive(context.Background(), "dlq", RedriveOptions{}); !errors.Is(err, ErrNotStarted) {
		t.Errorf("Redrive before Start: %v", err)
	}
}
