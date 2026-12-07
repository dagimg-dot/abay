package abay

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/dagimg-dot/abay/internal/pgdb"
)

// eachPartition runs a policy test once on the shared job table and once on a partitioned queue,
// since every policy is a partial unique index that must exist on both.
func eachPartition(t *testing.T, opts QueueOptions, fn func(t *testing.T, c *Client)) {
	t.Helper()
	for _, partition := range []bool{false, true} {
		name := "shared"
		if partition {
			name = "partitioned"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			o := opts
			o.Partition = partition
			fn(t, jobsClient(t, o))
		})
	}
}

func complete(t *testing.T, c *Client, jobs ...*Job) {
	t.Helper()
	res, err := c.Complete(bg, "q", jobs, nil, CompleteOptions{})
	if err != nil || res.Affected != len(jobs) {
		t.Fatalf("Complete = %+v, %v", res, err)
	}
}

func sortedIDs(jobs []*Job) []string {
	out := jobIDs(jobs)
	slices.Sort(out)
	return out
}

func sorted(ids ...string) []string {
	out := slices.Clone(ids)
	slices.Sort(out)
	return out
}

// queuePolicyTest: standard accepts and hands out everything, keyed or not.
func TestPolicyStandard(t *testing.T) {
	t.Parallel()
	eachPartition(t, QueueOptions{Policy: PolicyStandard}, func(t *testing.T, c *Client) {
		a := mustSend(t, c, "q", nil, SendOptions{SingletonKey: "k"})
		b := mustSend(t, c, "q", nil, SendOptions{SingletonKey: "k"})
		d := mustSend(t, c, "q", nil, SendOptions{})
		if got := sortedIDs(mustFetch(t, c, "q", FetchOptions{BatchSize: 10})); !slices.Equal(got, sorted(a, b, d)) {
			t.Fatalf("fetched %v, want all three", got)
		}
	})
}

// short: one created job per key; once it is claimed the key takes a new one.
func TestPolicyShort(t *testing.T) {
	t.Parallel()
	eachPartition(t, QueueOptions{Policy: PolicyShort}, func(t *testing.T, c *Client) {
		k := mustSend(t, c, "q", nil, SendOptions{SingletonKey: "k"})
		mustNotSend(t, c, "q", nil, SendOptions{SingletonKey: "k"})
		other := mustSend(t, c, "q", nil, SendOptions{SingletonKey: "other"})
		// No key is a key of its own.
		none := mustSend(t, c, "q", nil, SendOptions{})
		mustNotSend(t, c, "q", nil, SendOptions{})

		// A batch insert drops what the index refuses and keeps the rest.
		ids, err := c.Insert(bg, "q", []JobInsert{{SingletonKey: "k"}, {SingletonKey: "x"}, {SingletonKey: "x"}}, InsertOptions{})
		if err != nil || len(ids) != 1 {
			t.Fatalf("Insert = %v, %v; want only the first x", ids, err)
		}
		x := ids[0]

		if got := sortedIDs(mustFetch(t, c, "q", FetchOptions{BatchSize: 10})); !slices.Equal(got, sorted(k, other, none, x)) {
			t.Fatalf("fetched %v", got)
		}
		// The claimed job no longer holds the created slot.
		k2 := mustSend(t, c, "q", nil, SendOptions{SingletonKey: "k"})
		fetchOne(t, c, "q", k2)
	})
}

// singleton: any number queued per key, but only one active; a batch takes one per key, the
// highest priority first.
func TestPolicySingleton(t *testing.T) {
	t.Parallel()
	eachPartition(t, QueueOptions{Policy: PolicySingleton, RetryLimit: Ptr(1)}, func(t *testing.T, c *Client) {
		k1 := mustSend(t, c, "q", nil, SendOptions{SingletonKey: "k", Priority: 1})
		k2 := mustSend(t, c, "q", nil, SendOptions{SingletonKey: "k", Priority: 5})
		o1 := mustSend(t, c, "q", nil, SendOptions{SingletonKey: "o"})
		n1 := mustSend(t, c, "q", nil, SendOptions{})
		n2 := mustSend(t, c, "q", nil, SendOptions{})

		batch := mustFetch(t, c, "q", FetchOptions{BatchSize: 10})
		if got := sortedIDs(batch); !slices.Equal(got, sorted(k2, o1, n1)) {
			t.Fatalf("batch = %v, want one per key (%s for k, %s unkeyed)", got, k2, n1)
		}
		fetchNone(t, c, "q", FetchOptions{BatchSize: 10})
		fetchNone(t, c, "q", FetchOptions{})

		// Settling the active job frees its key.
		var active *Job
		for _, j := range batch {
			if j.ID == k2 {
				active = j
			}
		}
		complete(t, c, active)
		fetchOne(t, c, "q", k1)

		// A failed active job is retried; the retry waits while another job of the key is active.
		var unkeyed *Job
		for _, j := range batch {
			if j.ID == n1 {
				unkeyed = j
			}
		}
		if _, err := c.Fail(bg, "q", []*Job{unkeyed}, nil, SettleOptions{}); err != nil {
			t.Fatal(err)
		}
		wantState(t, c, "q", n1, JobRetry)
		j := fetchOne(t, c, "q", "")
		if j.ID != n1 && j.ID != n2 {
			t.Fatalf("fetched %s, want an unkeyed job", j.ID)
		}
		fetchNone(t, c, "q", FetchOptions{BatchSize: 10})
	})
}

// stately: at most one job per key in each of created, retry and active.
func TestPolicyStately(t *testing.T) {
	t.Parallel()
	eachPartition(t, QueueOptions{Policy: PolicyStately, RetryLimit: Ptr(1)}, func(t *testing.T, c *Client) {
		a := mustSend(t, c, "q", nil, SendOptions{SingletonKey: "k"})
		mustNotSend(t, c, "q", nil, SendOptions{SingletonKey: "k"})
		fetchOne(t, c, "q", a)

		// The created slot is free again; the active slot is not, so b waits.
		b := mustSend(t, c, "q", nil, SendOptions{SingletonKey: "k"})
		mustNotSend(t, c, "q", nil, SendOptions{SingletonKey: "k"})
		fetchNone(t, c, "q", FetchOptions{})
		fetchNone(t, c, "q", FetchOptions{BatchSize: 10})

		// Another key is independent, and a batch takes one job per key.
		o := mustSend(t, c, "q", nil, SendOptions{SingletonKey: "o"})
		if got := jobIDs(mustFetch(t, c, "q", FetchOptions{BatchSize: 10})); !slices.Equal(got, []string{o}) {
			t.Fatalf("batch = %v, want only %s", got, o)
		}

		// Failing a moves it to the retry slot. It is due at once and older than b, so it runs
		// again first, and b keeps waiting.
		if _, err := c.FailByID(bg, "q", []string{a}, nil, SettleOptions{}); err != nil {
			t.Fatal(err)
		}
		wantState(t, c, "q", a, JobRetry)
		ja := fetchOne(t, c, "q", a)
		fetchNone(t, c, "q", FetchOptions{BatchSize: 10})
		complete(t, c, ja)
		fetchOne(t, c, "q", b)
	})
}

// stately fail collision: a job whose retry slot is taken goes straight to failed, and its dead
// letter copy is still made.
func TestPolicyStatelyFailCollision(t *testing.T) {
	t.Parallel()
	for _, partition := range []bool{false, true} {
		t.Run(map[bool]string{false: "shared", true: "partitioned"}[partition], func(t *testing.T) {
			t.Parallel()
			c, _ := startNew(t)
			mustCreate(t, c, "dlq", QueueOptions{})
			mustCreate(t, c, "q", QueueOptions{Policy: PolicyStately, Partition: partition, RetryLimit: Ptr(1),
				RetryDelay: time.Hour, DeadLetter: "dlq"})

			a := mustSend(t, c, "q", map[string]string{"n": "a"}, SendOptions{SingletonKey: "k"})
			fetchOne(t, c, "q", a)
			if _, err := c.FailByID(bg, "q", []string{a}, nil, SettleOptions{}); err != nil {
				t.Fatal(err)
			}
			wantState(t, c, "q", a, JobRetry) // not due for an hour

			b := mustSend(t, c, "q", map[string]string{"n": "b"}, SendOptions{SingletonKey: "k"})
			jb := fetchOne(t, c, "q", b)
			res, err := c.Fail(bg, "q", []*Job{jb}, map[string]string{"why": "boom"}, SettleOptions{})
			if err != nil || res.Affected != 1 {
				t.Fatalf("Fail = %+v, %v", res, err)
			}
			got := wantState(t, c, "q", b, JobFailed)
			if string(got.Output) != `{"why": "boom"}` || got.CompletedOn == nil {
				t.Fatalf("failed job output %s completed_on %v", got.Output, got.CompletedOn)
			}
			wantState(t, c, "q", a, JobRetry)

			dl := mustFetch(t, c, "dlq", FetchOptions{IncludeMetadata: true})
			if len(dl) != 1 || string(dl[0].Data) != `{"n": "b"}` || dl[0].SourceID != b || dl[0].SourceName != "q" {
				t.Fatalf("dead letter = %+v", dl)
			}
		})
	}
}

// exclusive: one job per key across created, retry and active.
func TestPolicyExclusive(t *testing.T) {
	t.Parallel()
	eachPartition(t, QueueOptions{Policy: PolicyExclusive, RetryLimit: Ptr(1)}, func(t *testing.T, c *Client) {
		a := mustSend(t, c, "q", nil, SendOptions{SingletonKey: "k"})
		mustNotSend(t, c, "q", nil, SendOptions{SingletonKey: "k"})
		ja := fetchOne(t, c, "q", a)
		mustNotSend(t, c, "q", nil, SendOptions{SingletonKey: "k"})

		// Failing with a retry left keeps the job's slot: it is re-inserted as its own retry.
		if _, err := c.Fail(bg, "q", []*Job{ja}, nil, SettleOptions{}); err != nil {
			t.Fatal(err)
		}
		wantState(t, c, "q", a, JobRetry)
		mustNotSend(t, c, "q", nil, SendOptions{SingletonKey: "k"})
		ja = fetchOne(t, c, "q", a)
		if _, err := c.Fail(bg, "q", []*Job{ja}, nil, SettleOptions{}); err != nil {
			t.Fatal(err)
		}
		wantState(t, c, "q", a, JobFailed)

		// A failed job holds no slot, so a new job goes in; a manual retry of the failed job then
		// collides with it.
		b := mustSend(t, c, "q", nil, SendOptions{SingletonKey: "k"})
		if _, err := c.Retry(bg, "q", []string{a}, SettleOptions{}); !pgdb.IsUniqueViolation(err) {
			t.Fatalf("Retry into a taken slot: %v, want a unique violation", err)
		}
		wantState(t, c, "q", a, JobFailed)
		jb := fetchOne(t, c, "q", b)
		complete(t, c, jb)
		if res, err := c.Retry(bg, "q", []string{a}, SettleOptions{}); err != nil || res.Affected != 1 {
			t.Fatalf("Retry into a free slot = %+v, %v", res, err)
		}
		wantState(t, c, "q", a, JobRetry)
	})
}

// key_strict_fifo: jobs of a key run one at a time in creation order, and a job that is retrying
// or failed holds its key until it is settled or removed.
func TestPolicyKeyStrictFIFO(t *testing.T) {
	t.Parallel()
	eachPartition(t, QueueOptions{Policy: PolicyKeyStrictFIFO, RetryLimit: Ptr(1), RetryDelay: time.Hour},
		func(t *testing.T, c *Client) {
			// A key is required.
			if _, err := c.Send(bg, "q", nil, SendOptions{}); !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("Send without a key: %v", err)
			}
			if _, err := c.Insert(bg, "q", []JobInsert{{SingletonKey: "a"}, {}}, InsertOptions{}); !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("Insert without a key: %v", err)
			}

			a1 := mustSend(t, c, "q", nil, SendOptions{SingletonKey: "a"})
			a2 := mustSend(t, c, "q", nil, SendOptions{SingletonKey: "a", Priority: 10})
			a3 := mustSend(t, c, "q", nil, SendOptions{SingletonKey: "a"})
			b1 := mustSend(t, c, "q", nil, SendOptions{SingletonKey: "b"})

			// Only the heads, despite a2's priority.
			batch := mustFetch(t, c, "q", FetchOptions{BatchSize: 10})
			if got := sortedIDs(batch); !slices.Equal(got, sorted(a1, b1)) {
				t.Fatalf("batch = %v, want the heads %s and %s", got, a1, b1)
			}
			fetchNone(t, c, "q", FetchOptions{BatchSize: 10})
			complete(t, c, batch...)

			// a2 is the head now. A failure with a retry left puts it in retry, an hour out: it
			// stays the head and blocks a3.
			fetchOne(t, c, "q", a2)
			if _, err := c.FailByID(bg, "q", []string{a2}, nil, SettleOptions{}); err != nil {
				t.Fatal(err)
			}
			wantState(t, c, "q", a2, JobRetry)
			fetchNone(t, c, "q", FetchOptions{BatchSize: 10})
			if j := mustFetch(t, c, "q", FetchOptions{BatchSize: 10, IgnoreStartAfter: true}); !slices.Equal(jobIDs(j), []string{a2}) {
				t.Fatalf("IgnoreStartAfter fetched %v, want the retrying head %s", jobIDs(j), a2)
			}

			// Out of retries it fails, and the failed job blocks the key.
			if _, err := c.FailByID(bg, "q", []string{a2}, nil, SettleOptions{}); err != nil {
				t.Fatal(err)
			}
			wantState(t, c, "q", a2, JobFailed)
			fetchNone(t, c, "q", FetchOptions{BatchSize: 10, IgnoreStartAfter: true})

			// A manual retry makes it the head again (its start time is still an hour out); deleting
			// it unblocks the key.
			if res, err := c.Retry(bg, "q", []string{a2}, SettleOptions{}); err != nil || res.Affected != 1 {
				t.Fatalf("Retry = %+v, %v", res, err)
			}
			fetchNone(t, c, "q", FetchOptions{BatchSize: 10})
			if j := mustFetch(t, c, "q", FetchOptions{BatchSize: 10, IgnoreStartAfter: true}); !slices.Equal(jobIDs(j), []string{a2}) {
				t.Fatalf("after Retry fetched %v, want %s", jobIDs(j), a2)
			}
			if _, err := c.FailByID(bg, "q", []string{a2}, nil, SettleOptions{}); err != nil {
				t.Fatal(err)
			}
			wantState(t, c, "q", a2, JobFailed)
			if res, err := c.DeleteJobByID(bg, "q", []string{a2}, SettleOptions{}); err != nil || res.Affected != 1 {
				t.Fatalf("DeleteJobByID = %+v, %v", res, err)
			}
			fetchOne(t, c, "q", a3)
		})
}

// key_strict_fifo heads are chosen among due jobs, so a deferred job is overtaken; priority
// bounds cannot skip a head.
func TestPolicyKeyStrictFIFOHeads(t *testing.T) {
	t.Parallel()
	eachPartition(t, QueueOptions{Policy: PolicyKeyStrictFIFO}, func(t *testing.T, c *Client) {
		later := mustSend(t, c, "q", nil, SendOptions{SingletonKey: "c", StartAfter: time.Hour})
		due := mustSend(t, c, "q", nil, SendOptions{SingletonKey: "c"})
		j := fetchOne(t, c, "q", due)
		// The active job blocks its key, even for a fetch that ignores start times.
		fetchNone(t, c, "q", FetchOptions{IgnoreStartAfter: true})
		complete(t, c, j)
		fetchNone(t, c, "q", FetchOptions{})
		if got := mustFetch(t, c, "q", FetchOptions{IgnoreStartAfter: true}); !slices.Equal(jobIDs(got), []string{later}) {
			t.Fatalf("IgnoreStartAfter fetched %v, want %s", jobIDs(got), later)
		}

		d1 := mustSend(t, c, "q", nil, SendOptions{SingletonKey: "d", Priority: 0})
		mustSend(t, c, "q", nil, SendOptions{SingletonKey: "d", Priority: 10})
		fetchNone(t, c, "q", FetchOptions{MinPriority: Ptr(5), BatchSize: 10})
		fetchOne(t, c, "q", d1)
	})
}
