package abay

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dagimg-dot/abay/internal/schema"
	"github.com/dagimg-dot/abay/internal/testdb"
)

func TestSendAndFetchRoundTrip(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})

	type payload struct {
		Msg string `json:"msg"`
		N   int    `json:"n"`
	}
	id := mustSend(t, c, "q", payload{Msg: "hi", N: 3}, SendOptions{})

	j := fetchOne(t, c, "q", id)
	if j.Name != "q" || j.RetryCount != 0 || j.ExpireIn != DefaultExpireIn || j.Heartbeat != nil || j.HasMetadata {
		t.Fatalf("fetched job = %+v", j)
	}
	var got payload
	if err := j.Unmarshal(&got); err != nil || got != (payload{"hi", 3}) {
		t.Fatalf("Unmarshal = %+v, %v", got, err)
	}
	fetchNone(t, c, "q", FetchOptions{})
	wantState(t, c, "q", id, JobActive)
}

func TestSendNilAndScalarPayloads(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})

	none := mustSend(t, c, "q", nil, SendOptions{})
	if j := mustGetJob(t, c, "q", none); j.Data != nil {
		t.Fatalf("nil payload stored as %s", j.Data)
	}
	str := mustSend(t, c, "q", "text", SendOptions{})
	if j := mustGetJob(t, c, "q", str); string(j.Data) != `"text"` {
		t.Fatalf("string payload stored as %s", j.Data)
	}
	raw := mustSend(t, c, "q", json.RawMessage(`{"a": [1, 2]}`), SendOptions{})
	var v map[string][]int
	if err := mustGetJob(t, c, "q", raw).Unmarshal(&v); err != nil || len(v["a"]) != 2 {
		t.Fatalf("raw payload = %v, %v", v, err)
	}
	var empty struct{}
	if err := mustGetJob(t, c, "q", none).Unmarshal(&empty); err != nil {
		t.Fatalf("Unmarshal of no payload: %v", err)
	}
}

func TestSendValidation(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})

	cases := map[string]struct {
		name string
		data any
		opts SendOptions
	}{
		"bad queue name":          {"no spaces", nil, SendOptions{}},
		"function payload":        {"q", func() {}, SendOptions{}},
		"bad id":                  {"q", nil, SendOptions{ID: "nope"}},
		"both start options":      {"q", nil, SendOptions{StartAfter: time.Second, StartAt: time.Now()}},
		"negative retry limit":    {"q", nil, SendOptions{RetryLimit: Ptr(-1)}},
		"fractional retry delay":  {"q", nil, SendOptions{RetryDelay: Ptr(1500 * time.Millisecond)}},
		"delay max w/o backoff":   {"q", nil, SendOptions{RetryDelayMax: Ptr(time.Second)}},
		"delay max backoff false": {"q", nil, SendOptions{RetryBackoff: Ptr(false), RetryDelayMax: Ptr(time.Second)}},
		"expire too long":         {"q", nil, SendOptions{ExpireIn: MaxExpireIn + time.Second}},
		"expire fractional":       {"q", nil, SendOptions{ExpireIn: 1500 * time.Millisecond}},
		"heartbeat too short":     {"q", nil, SendOptions{Heartbeat: 5 * time.Second}},
		"negative delete after":   {"q", nil, SendOptions{DeleteAfter: Ptr(-time.Second)}},
		"empty group id":          {"q", nil, SendOptions{Group: &Group{}}},
		"bad dead letter":         {"q", nil, SendOptions{DeadLetter: "a b"}},
		"debounce w/o throttle":   {"q", nil, SendOptions{Debounce: true}},
		"throttle under a second": {"q", nil, SendOptions{Throttle: 500 * time.Millisecond}},
		"priority overflow":       {"q", nil, SendOptions{Priority: 1 << 40}},
	}
	for name, tc := range cases {
		if _, err := c.Send(bg, tc.name, tc.data, tc.opts); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%s: err = %v, want ErrInvalidArgument", name, err)
		}
	}
}

func TestSendMissingQueue(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})
	if id, err := c.Send(bg, "missing", nil, SendOptions{}); !errors.Is(err, ErrQueueNotFound) || id != "" {
		t.Fatalf("Send to a missing queue = %q, %v; want ErrQueueNotFound", id, err)
	}
	if _, err := c.Insert(bg, "missing", []JobInsert{{}}, InsertOptions{}); !errors.Is(err, ErrQueueNotFound) {
		t.Fatalf("Insert to a missing queue: %v; want ErrQueueNotFound", err)
	}
	if _, err := c.Fetch(bg, "missing", FetchOptions{}); !errors.Is(err, ErrQueueNotFound) {
		t.Fatalf("Fetch from a missing queue: %v; want ErrQueueNotFound", err)
	}
}

// A queue deleted by another instance after this one cached it is noticed by the insert, through
// the q_fkey foreign key, and reported as ErrQueueNotFound, never as an empty id.
func TestSendToQueueDeletedElsewhere(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})
	mustCreate(t, c, "gone", QueueOptions{})
	// Delete the queue row behind the cache's back, as another instance would.
	execSQL(t, c, `DELETE FROM `+c.Schema()+`.queue WHERE name = 'gone'`)

	id, err := c.Send(bg, "gone", nil, SendOptions{})
	if !errors.Is(err, ErrQueueNotFound) || id != "" {
		t.Fatalf("Send = %q, %v; want ErrQueueNotFound", id, err)
	}
	// The cache entry is gone, so the next call fails before reaching the job table.
	rt, _ := c.runtime()
	if _, ok := rt.queues.get("gone"); ok {
		t.Fatal("queue still cached after the insert found it missing")
	}
}

func TestSendDeadLetterMissing(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})
	_, err := c.Send(bg, "q", nil, SendOptions{DeadLetter: "nowhere"})
	if !errors.Is(err, ErrQueueNotFound) || !strings.Contains(err.Error(), "dead letter queue nowhere") {
		t.Fatalf("Send with a missing dead letter queue: %v", err)
	}
}

// sendTest "should create job with all properties", plus the options a job inherits.
func TestSendAllProperties(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})
	mustCreate(t, c, "dlq", QueueOptions{})
	mustCreate(t, c, "dlq2", QueueOptions{})
	if err := c.UpdateQueue(bg, "q", UpdateQueueOptions{DeadLetter: Ptr("dlq")}); err != nil {
		t.Fatal(err)
	}

	start := time.Now().UTC().Truncate(time.Microsecond).Add(time.Hour)
	id := mustSend(t, c, "q", map[string]any{}, SendOptions{
		ID:            "ABCDEF00-0000-4000-8000-000000000001",
		Priority:      1,
		RetryLimit:    Ptr(1),
		RetryDelay:    Ptr(2 * time.Second),
		RetryBackoff:  Ptr(true),
		RetryDelayMax: Ptr(3 * time.Second),
		StartAt:       start,
		ExpireIn:      5 * time.Second,
		DeleteAfter:   Ptr(60 * time.Second),
		SingletonKey:  "123",
		Retention:     10 * time.Second,
		Heartbeat:     30 * time.Second,
		Group:         &Group{ID: "g", Tier: "gold"},
		DeadLetter:    "dlq2",
	})
	if id != "abcdef00-0000-4000-8000-000000000001" {
		t.Fatalf("id = %s, want the given id in canonical form", id)
	}
	j := mustGetJob(t, c, "q", id)
	switch {
	case j.Priority != 1, j.RetryLimit != 1, j.RetryDelay != 2*time.Second, !j.RetryBackoff:
		t.Fatalf("retry settings = %+v", j)
	case j.RetryDelayMax == nil || *j.RetryDelayMax != 3*time.Second:
		t.Fatalf("RetryDelayMax = %v", j.RetryDelayMax)
	case !j.StartAfter.Equal(start):
		t.Fatalf("StartAfter = %v, want %v", j.StartAfter, start)
	case j.ExpireIn != 5*time.Second, j.DeleteAfter != time.Minute, j.SingletonKey != "123":
		t.Fatalf("job = %+v", j)
	case !j.KeepUntil.Equal(start.Add(10 * time.Second)):
		t.Fatalf("KeepUntil = %v, want StartAfter + 10s", j.KeepUntil)
	case j.Heartbeat == nil || *j.Heartbeat != 30*time.Second:
		t.Fatalf("Heartbeat = %v", j.Heartbeat)
	case j.GroupID != "g" || j.GroupTier != "gold":
		t.Fatalf("group = %q %q", j.GroupID, j.GroupTier)
	case j.DeadLetter != "dlq2":
		t.Fatalf("DeadLetter = %q, want the job's own over the queue's", j.DeadLetter)
	case j.Policy != PolicyStandard, j.State != JobCreated:
		t.Fatalf("policy %q state %q", j.Policy, j.State)
	}
}

// Settings a job leaves unset come from its queue at insert time, else from pg-boss's defaults;
// changing the queue later does not touch jobs already sent.
func TestSendInheritsQueueOptions(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "dlq", QueueOptions{})
	mustCreate(t, c, "q", QueueOptions{
		RetryLimit:    Ptr(7),
		RetryDelay:    9 * time.Second,
		RetryBackoff:  true,
		RetryDelayMax: Ptr(99 * time.Second),
		ExpireIn:      77 * time.Second,
		Retention:     time.Hour,
		DeleteAfter:   Ptr(time.Duration(0)),
		Heartbeat:     20 * time.Second,
		DeadLetter:    "dlq",
	})
	mustCreate(t, c, "plain", QueueOptions{})

	before := dbNow(t, c)
	id := mustSend(t, c, "q", nil, SendOptions{})
	j := mustGetJob(t, c, "q", id)
	switch {
	case j.RetryLimit != 7, j.RetryDelay != 9*time.Second, !j.RetryBackoff,
		j.RetryDelayMax == nil || *j.RetryDelayMax != 99*time.Second,
		j.ExpireIn != 77*time.Second, j.DeleteAfter != 0, j.DeadLetter != "dlq",
		j.Heartbeat == nil || *j.Heartbeat != 20*time.Second:
		t.Fatalf("inherited job = %+v", j)
	}
	if got := j.KeepUntil.Sub(j.StartAfter); got != time.Hour {
		t.Fatalf("retention window = %v, want the queue's 1h", got)
	}
	if j.StartAfter.Before(before) {
		t.Fatalf("StartAfter %v before the send at %v", j.StartAfter, before)
	}

	// A job's own value wins, including a zero that differs from the queue's.
	own := mustSend(t, c, "q", nil, SendOptions{RetryLimit: Ptr(0), RetryDelay: Ptr(time.Duration(0)), RetryBackoff: Ptr(false), DeleteAfter: Ptr(time.Minute)})
	if j := mustGetJob(t, c, "q", own); j.RetryLimit != 0 || j.RetryDelay != 0 || j.RetryBackoff || j.DeleteAfter != time.Minute {
		t.Fatalf("job's own settings lost: %+v", j)
	}

	// Defaults of a queue created without options.
	def := mustGetJob(t, c, "plain", mustSend(t, c, "plain", nil, SendOptions{}))
	switch {
	case def.RetryLimit != DefaultRetryLimit, def.RetryDelay != 0, def.RetryBackoff, def.RetryDelayMax != nil,
		def.ExpireIn != DefaultExpireIn, def.DeleteAfter != DefaultDeleteAfter, def.Heartbeat != nil,
		def.DeadLetter != "", def.KeepUntil.Sub(def.StartAfter) != DefaultRetention, def.Priority != 0:
		t.Fatalf("default job = %+v", def)
	}

	// Updating the queue changes later jobs only.
	if err := c.UpdateQueue(bg, "q", UpdateQueueOptions{RetryLimit: Ptr(1)}); err != nil {
		t.Fatal(err)
	}
	if j := mustGetJob(t, c, "q", id); j.RetryLimit != 7 {
		t.Fatalf("existing job's RetryLimit = %d after the queue changed", j.RetryLimit)
	}
	if j := mustGetJob(t, c, "q", mustSend(t, c, "q", nil, SendOptions{})); j.RetryLimit != 1 {
		t.Fatalf("new job's RetryLimit = %d, want the updated 1", j.RetryLimit)
	}
}

// delayTest.
func TestSendDelays(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})

	after, err := c.SendAfter(bg, "q", nil, 2*time.Second, SendOptions{})
	if err != nil {
		t.Fatal(err)
	}
	fetchNone(t, c, "q", FetchOptions{})
	j := mustGetJob(t, c, "q", after)
	if d := j.StartAfter.Sub(j.CreatedOn); d < 2*time.Second || d > 3*time.Second {
		t.Fatalf("SendAfter 2s: start - created = %v", d)
	}

	at := time.Now().Add(time.Hour).Truncate(time.Microsecond)
	atID, err := c.SendAt(bg, "q", nil, at.In(time.FixedZone("x", 5*3600+1800)), SendOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if j := mustGetJob(t, c, "q", atID); !j.StartAfter.Equal(at) {
		t.Fatalf("SendAt: StartAfter = %v, want %v", j.StartAfter, at)
	}

	// Sub-second delays keep their precision.
	sub := mustSend(t, c, "q", nil, SendOptions{StartAfter: 1500 * time.Millisecond})
	if j := mustGetJob(t, c, "q", sub); j.StartAfter.Sub(j.CreatedOn) != 1500*time.Millisecond {
		t.Fatalf("StartAfter 1.5s: start - created = %v", j.StartAfter.Sub(j.CreatedOn))
	}

	// A zero or negative delay means now, as in pg-boss.
	now := mustSend(t, c, "q", nil, SendOptions{StartAfter: -time.Hour})
	if j := mustGetJob(t, c, "q", now); !j.StartAfter.Equal(j.CreatedOn) {
		t.Fatalf("negative StartAfter: start %v, created %v", j.StartAfter, j.CreatedOn)
	}
	fetchOne(t, c, "q", now)

	// IgnoreStartAfter claims deferred jobs too.
	got := mustFetch(t, c, "q", FetchOptions{IgnoreStartAfter: true, BatchSize: 10})
	if len(got) != 3 {
		t.Fatalf("IgnoreStartAfter fetched %d jobs, want the 3 deferred ones", len(got))
	}

}

// insertTest.
func TestInsert(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})

	start := time.Now().UTC().Add(time.Minute).Truncate(time.Microsecond)
	ids, err := c.Insert(bg, "q", []JobInsert{
		{Data: map[string]int{"n": 1}},
		{Data: map[string]int{"n": 2}, Priority: 2, StartAt: start, Retention: time.Minute, SingletonKey: "k",
			RetryLimit: Ptr(1), RetryDelay: Ptr(2 * time.Second), RetryBackoff: Ptr(true), RetryDelayMax: Ptr(3 * time.Second),
			ExpireIn: 5 * time.Second, DeleteAfter: Ptr(time.Minute), Group: &Group{ID: "g"}},
	}, InsertOptions{})
	if err != nil || len(ids) != 2 {
		t.Fatalf("Insert = %v, %v", ids, err)
	}
	var j *Job
	for _, id := range ids {
		if x := mustGetJob(t, c, "q", id); x.Priority == 2 {
			j = x
		}
	}
	if j == nil || !j.StartAfter.Equal(start) || !j.KeepUntil.Equal(start.Add(time.Minute)) || j.SingletonKey != "k" ||
		j.RetryLimit != 1 || j.ExpireIn != 5*time.Second || j.GroupID != "g" || j.GroupTier != "" {
		t.Fatalf("inserted job = %+v", j)
	}

	// A duplicate id in one batch is refused before the database.
	id := "11111111-2222-4333-8444-555555555555"
	if _, err := c.Insert(bg, "q", []JobInsert{{ID: id}, {ID: strings.ToUpper(id)}}, InsertOptions{}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("duplicate ids: %v", err)
	}
	// An id that already exists is skipped, the rest go in.
	ids, err = c.Insert(bg, "q", []JobInsert{{ID: id}}, InsertOptions{})
	if err != nil || len(ids) != 1 {
		t.Fatalf("Insert with id = %v, %v", ids, err)
	}
	ids, err = c.Insert(bg, "q", []JobInsert{{ID: id}, {}}, InsertOptions{})
	if err != nil || len(ids) != 1 || ids[0] == id {
		t.Fatalf("Insert with an existing id = %v, %v; want only the new job", ids, err)
	}
	if ids, err := c.Insert(bg, "q", nil, InsertOptions{}); err != nil || ids != nil {
		t.Fatalf("empty Insert = %v, %v", ids, err)
	}
	if _, err := c.Insert(bg, "q", []JobInsert{{Group: &Group{ID: "g", Tier: ""}}, {Group: &Group{}}}, InsertOptions{}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("invalid group: %v", err)
	}
}

// An Insert on abay's own pool that deadlocks with another transaction over a policy's unique index
// runs again: two writers that take the same keys in opposite orders wait on each other's
// uncommitted entries, PostgreSQL aborts one, and the aborted Insert had inserted nothing.
func TestInsertDeadlockRunsAgain(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{Policy: PolicyShort})
	pool := testdb.Pool(t, 1)
	// PostgreSQL aborts the session whose deadlock check finds the cycle, and a session checks once,
	// deadlock_timeout (1s) after it starts to wait. The Insert waits first, so it is the one
	// aborted, unless this test takes longer than that to close the cycle. Then the transaction is,
	// which says nothing about the Insert, so try again on another queue.
	const attempts = 5
	for i := range attempts {
		queue := fmt.Sprintf("deadlock%d", i)
		mustCreate(t, c, queue, QueueOptions{Policy: PolicyShort})
		if insertDeadlock(t, c, pool, queue) {
			return
		}
	}
	t.Fatalf("PostgreSQL aborted the transaction instead of the Insert %d times", attempts)
}

// insertDeadlock makes an Insert deadlock with a transaction and checks that it ran again. It
// reports false when PostgreSQL aborted the transaction instead.
func insertDeadlock(t *testing.T, c *Client, pool *pgxpool.Pool, queue string) bool {
	t.Helper()
	tx, err := pool.Begin(bg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(bg) }()
	if _, err := c.Send(bg, queue, nil, SendOptions{SingletonKey: "k2", DB: tx}); err != nil {
		t.Fatal(err)
	}
	type result struct {
		ids []string
		err error
	}
	done := make(chan result, 1)
	go func() {
		ids, err := c.Insert(bg, queue, []JobInsert{{SingletonKey: "k1"}, {SingletonKey: "k2"}}, InsertOptions{})
		done <- result{ids, err}
	}()
	// The Insert holds k1 and waits for k2. Taking k1 here closes the cycle.
	waitFor(t, eventually, "the Insert waiting on k2", func() bool {
		return queryInt(t, c, `SELECT count(*)::int FROM pg_stat_activity WHERE wait_event_type = 'Lock'
			AND query LIKE '%' || $1 || '%'`, c.Schema()+".") > 0
	})
	if _, err := c.Send(bg, queue, nil, SendOptions{SingletonKey: "k1", DB: tx}); err != nil {
		var pg *pgconn.PgError
		if !errors.As(err, &pg) || pg.Code != "40P01" {
			t.Fatalf("Send in the transaction: %v", err)
		}
		_ = tx.Rollback(bg)
		if r := <-done; r.err != nil {
			t.Fatalf("Insert after the transaction was aborted: %v", r.err)
		}
		return false
	}
	if err := tx.Commit(bg); err != nil {
		t.Fatal(err)
	}
	r := <-done
	if r.err != nil {
		t.Fatalf("Insert: %v", r.err)
	}
	// Run again after the transaction committed, the Insert finds both keys queued already.
	if len(r.ids) != 0 {
		t.Fatalf("Insert inserted %v, want nothing", r.ids)
	}
	if n := queryInt(t, c, `SELECT count(*)::int FROM `+c.Schema()+`.job WHERE name = $1`, queue); n != 2 {
		t.Fatalf("%d jobs, want the transaction's 2", n)
	}
	return true
}

// A job sent in a caller's transaction exists only if that transaction commits, and abay issues no
// BEGIN or COMMIT of its own on it.
func TestSendInCallerTransaction(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{Notify: true})
	rt, _ := c.runtime()

	tx, err := rt.pool.Begin(bg)
	if err != nil {
		t.Fatal(err)
	}
	rolledBack, err := c.Send(bg, "q", nil, SendOptions{DB: tx})
	if err != nil || rolledBack == "" {
		t.Fatalf("Send in tx = %q, %v", rolledBack, err)
	}
	inserted, err := c.Insert(bg, "q", []JobInsert{{}, {}}, InsertOptions{DB: tx})
	if err != nil || len(inserted) != 2 {
		t.Fatalf("Insert in tx = %v, %v", inserted, err)
	}
	// Visible inside the transaction, not outside it.
	if j, err := c.GetJob(bg, "q", rolledBack, GetJobOptions{DB: tx}); err != nil || j == nil {
		t.Fatalf("GetJob in tx = %v, %v", j, err)
	}
	if j, err := c.GetJob(bg, "q", rolledBack, GetJobOptions{}); err != nil || j != nil {
		t.Fatalf("GetJob outside tx = %v, %v; want nothing before commit", j, err)
	}
	if err := tx.Rollback(bg); err != nil {
		t.Fatal(err)
	}
	if n := countJobs(t, c, "q"); n != 0 {
		t.Fatalf("%d jobs after rollback, want 0", n)
	}

	tx, err = rt.pool.Begin(bg)
	if err != nil {
		t.Fatal(err)
	}
	committed, err := c.Send(bg, "q", nil, SendOptions{DB: tx})
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(bg); err != nil {
		t.Fatalf("commit: %v (abay must not have ended the transaction itself)", err)
	}
	wantState(t, c, "q", committed, JobCreated)
}

// On a notify queue a runnable insert sends one NOTIFY with the queue name; a deferred one sends
// none.
func TestSendNotify(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "loud", QueueOptions{Notify: true})
	mustCreate(t, c, "quiet", QueueOptions{})

	conn, err := pgx.Connect(bg, testdb.ListenOrURL())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(bg)
	var channel string
	if err := conn.QueryRow(bg, `SELECT `+schema.NotifyChannelSQL(c.Schema())).Scan(&channel); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(bg, `LISTEN `+pgx.Identifier{channel}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	wait := func() (string, bool) {
		ctx, cancel := contextWithTimeout(500 * time.Millisecond)
		defer cancel()
		n, err := conn.WaitForNotification(ctx)
		if err != nil {
			return "", false
		}
		return n.Payload, true
	}

	mustSend(t, c, "quiet", nil, SendOptions{})
	mustSend(t, c, "loud", nil, SendOptions{StartAfter: time.Hour})
	if p, ok := wait(); ok {
		t.Fatalf("got NOTIFY %q for a quiet queue or a deferred job", p)
	}
	mustSend(t, c, "loud", nil, SendOptions{})
	if p, ok := wait(); !ok || p != "loud" {
		t.Fatalf("NOTIFY = %q, %v; want \"loud\"", p, ok)
	}
	if _, err := c.Insert(bg, "loud", []JobInsert{{}, {}, {}}, InsertOptions{}); err != nil {
		t.Fatal(err)
	}
	if p, ok := wait(); !ok || p != "loud" {
		t.Fatalf("NOTIFY after Insert = %q, %v", p, ok)
	}
	if p, ok := wait(); ok {
		t.Fatalf("a second NOTIFY %q for one insert", p)
	}
}
