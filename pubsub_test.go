package abay

import (
	"errors"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dagimg-dot/abay/internal/plans"
	"github.com/dagimg-dot/abay/internal/testdb"
)

func mustSubscribe(t *testing.T, c *Client, event string, queues ...string) {
	t.Helper()
	for _, q := range queues {
		if err := c.Subscribe(bg, event, q, SubscribeOptions{}); err != nil {
			t.Fatalf("Subscribe %s %s: %v", event, q, err)
		}
	}
}

func mustPublish(t *testing.T, c *Client, event string, data any, opts SendOptions) PublishResult {
	t.Helper()
	res, err := c.Publish(bg, event, data, opts)
	if err != nil {
		t.Fatalf("Publish %s: %v", event, err)
	}
	return res
}

func mustGetSubscriptions(t *testing.T, c *Client, opts GetSubscriptionsOptions) []*Subscription {
	t.Helper()
	subs, err := c.GetSubscriptions(bg, opts)
	if err != nil {
		t.Fatalf("GetSubscriptions %+v: %v", opts, err)
	}
	return subs
}

// subPairs renders subscriptions as "event>queue".
func subPairs(subs []*Subscription) []string {
	out := make([]string, len(subs))
	for i, s := range subs {
		out[i] = s.Event + ">" + s.Queue
	}
	return out
}

// publishedQueues returns the queues of a result's jobs, in result order.
func publishedQueues(res PublishResult) []string {
	var out []string
	for _, j := range res.Jobs {
		out = append(out, j.Queue)
	}
	return out
}

// Subscribing twice keeps one subscription, with its CreatedOn, and moves UpdatedOn.
// Unsubscribing removes it, and removing a subscription that does not exist is not an error.
func TestSubscribeIdempotent(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "email", QueueOptions{})
	mustCreate(t, c, "crm", QueueOptions{})

	mustSubscribe(t, c, "user.signed-up", "email")
	first := mustGetSubscriptions(t, c, GetSubscriptionsOptions{})
	if got := subPairs(first); !slices.Equal(got, []string{"user.signed-up>email"}) {
		t.Fatalf("subscriptions %v", got)
	}
	if !first[0].CreatedOn.Equal(first[0].UpdatedOn) || first[0].CreatedOn.IsZero() {
		t.Fatalf("new subscription: created %v, updated %v", first[0].CreatedOn, first[0].UpdatedOn)
	}
	time.Sleep(5 * time.Millisecond)
	mustSubscribe(t, c, "user.signed-up", "email", "crm")
	again := mustGetSubscriptions(t, c, GetSubscriptionsOptions{})
	if got := subPairs(again); !slices.Equal(got, []string{"user.signed-up>crm", "user.signed-up>email"}) {
		t.Fatalf("after subscribing again: %v", got)
	}
	email := again[1]
	if !email.CreatedOn.Equal(first[0].CreatedOn) || !email.UpdatedOn.After(first[0].UpdatedOn) {
		t.Errorf("subscribing again: created %v -> %v, updated %v -> %v",
			first[0].CreatedOn, email.CreatedOn, first[0].UpdatedOn, email.UpdatedOn)
	}

	if err := c.Unsubscribe(bg, "user.signed-up", "crm", UnsubscribeOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := c.Unsubscribe(bg, "user.signed-up", "crm", UnsubscribeOptions{}); err != nil {
		t.Fatalf("unsubscribing twice: %v", err)
	}
	if err := c.Unsubscribe(bg, "never", "email", UnsubscribeOptions{}); err != nil {
		t.Fatalf("unsubscribing from an unknown event: %v", err)
	}
	if got := subPairs(mustGetSubscriptions(t, c, GetSubscriptionsOptions{})); !slices.Equal(got, []string{"user.signed-up>email"}) {
		t.Fatalf("after unsubscribing: %v", got)
	}
	if got := publishedQueues(mustPublish(t, c, "user.signed-up", nil, SendOptions{})); !slices.Equal(got, []string{"email"}) {
		t.Fatalf("publish after unsubscribing reached %v", got)
	}
	if n := countJobs(t, c, "crm"); n != 0 {
		t.Fatalf("the unsubscribed queue holds %d jobs", n)
	}
}

// GetSubscriptions lists in (event, queue) order, or one event's in queue order, and pages with
// Limit and After.
func TestGetSubscriptionsPaging(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	queues := []string{"a", "b", "c", "d"}
	for _, q := range queues {
		mustCreate(t, c, q, QueueOptions{})
	}
	mustSubscribe(t, c, "ev.2", "d", "b")
	mustSubscribe(t, c, "ev.1", "c", "a", "b")
	mustSubscribe(t, c, "ev.3", "a")

	all := []string{"ev.1>a", "ev.1>b", "ev.1>c", "ev.2>b", "ev.2>d", "ev.3>a"}
	if got := subPairs(mustGetSubscriptions(t, c, GetSubscriptionsOptions{})); !slices.Equal(got, all) {
		t.Fatalf("all: %v", got)
	}
	if got := subPairs(mustGetSubscriptions(t, c, GetSubscriptionsOptions{Event: "ev.1"})); !slices.Equal(got, all[:3]) {
		t.Fatalf("ev.1: %v", got)
	}
	if got := mustGetSubscriptions(t, c, GetSubscriptionsOptions{Event: "nobody"}); len(got) != 0 {
		t.Fatalf("an unknown event: %v", subPairs(got))
	}

	page := func(opts GetSubscriptionsOptions) []string {
		var out []string
		for {
			subs := mustGetSubscriptions(t, c, opts)
			out = append(out, subPairs(subs)...)
			if len(subs) < opts.Limit {
				return out
			}
			last := subs[len(subs)-1]
			opts.After = &SubscriptionRef{Event: last.Event, Queue: last.Queue}
		}
	}
	for _, limit := range []int{1, 2, 4} {
		if got := page(GetSubscriptionsOptions{Limit: limit}); !slices.Equal(got, all) {
			t.Errorf("paged by %d: %v", limit, got)
		}
		if got := page(GetSubscriptionsOptions{Event: "ev.1", Limit: limit}); !slices.Equal(got, all[:3]) {
			t.Errorf("ev.1 paged by %d: %v", limit, got)
		}
	}
	// An anchor that is not a row still continues in order.
	got := subPairs(mustGetSubscriptions(t, c, GetSubscriptionsOptions{After: &SubscriptionRef{Event: "ev.1", Queue: "bb"}}))
	if !slices.Equal(got, all[2:]) {
		t.Errorf("after a missing row: %v", got)
	}

	// Through a caller's transaction, a subscription stored in it is visible to it only.
	rt, err := c.runtime()
	if err != nil {
		t.Fatal(err)
	}
	tx, err := rt.pool.Begin(bg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(bg) }()
	if err := c.Subscribe(bg, "ev.tx", "a", SubscribeOptions{DB: tx}); err != nil {
		t.Fatal(err)
	}
	if got := mustGetSubscriptions(t, c, GetSubscriptionsOptions{DB: tx, Event: "ev.tx"}); len(got) != 1 {
		t.Errorf("in the transaction: %v", subPairs(got))
	}
	if got := mustGetSubscriptions(t, c, GetSubscriptionsOptions{Event: "ev.tx"}); len(got) != 0 {
		t.Errorf("outside the uncommitted transaction: %v", subPairs(got))
	}
}

// Invalid arguments are ErrInvalidArgument, a missing queue ErrQueueNotFound, and every call
// before Start ErrNotStarted.
func TestPubSubValidation(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "q", QueueOptions{})
	mustCreate(t, c, "fifo", QueueOptions{Policy: PolicyKeyStrictFIFO})

	for _, tc := range []struct {
		name string
		err  error
	}{
		{"subscribe empty event", c.Subscribe(bg, "", "q", SubscribeOptions{})},
		{"subscribe bad queue name", c.Subscribe(bg, "e", "bad name", SubscribeOptions{})},
		{"unsubscribe empty event", c.Unsubscribe(bg, "", "q", UnsubscribeOptions{})},
		{"unsubscribe bad queue name", c.Unsubscribe(bg, "e", "", UnsubscribeOptions{})},
	} {
		if !errors.Is(tc.err, ErrInvalidArgument) {
			t.Errorf("%s: %v, want ErrInvalidArgument", tc.name, tc.err)
		}
	}
	if err := c.Subscribe(bg, "e", "missing", SubscribeOptions{}); !errors.Is(err, ErrQueueNotFound) || !strings.Contains(err.Error(), "missing") {
		t.Errorf("subscribe a missing queue: %v", err)
	}
	for _, limit := range []int{-1, listLimitMax + 1} {
		if _, err := c.GetSubscriptions(bg, GetSubscriptionsOptions{Limit: limit}); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("GetSubscriptions limit %d: %v", limit, err)
		}
	}
	if _, err := c.GetSubscriptions(bg, GetSubscriptionsOptions{Limit: listLimitMax}); err != nil {
		t.Errorf("GetSubscriptions at the maximum limit: %v", err)
	}

	mustSubscribe(t, c, "e", "q")
	for _, tc := range []struct {
		name  string
		event string
		data  any
		opts  SendOptions
	}{
		{"empty event", "", nil, SendOptions{}},
		{"debounce without throttle", "e", nil, SendOptions{Debounce: true}},
		{"data that does not marshal", "e", make(chan int), SendOptions{}},
		{"bad id", "e", nil, SendOptions{ID: "nope"}},
		{"bad dead letter name", "e", nil, SendOptions{DeadLetter: "bad name"}},
		{"heartbeat too short", "e", nil, SendOptions{Heartbeat: time.Second}},
		{"start after and at", "e", nil, SendOptions{StartAfter: time.Second, StartAt: time.Now()}},
	} {
		if _, err := c.Publish(bg, tc.event, tc.data, tc.opts); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("Publish with %s: %v, want ErrInvalidArgument", tc.name, err)
		}
	}
	if _, err := c.Publish(bg, "e", nil, SendOptions{DeadLetter: "missing"}); !errors.Is(err, ErrQueueNotFound) || !strings.Contains(err.Error(), "dead letter queue missing") {
		t.Errorf("Publish with a missing dead letter queue: %v", err)
	}

	// A subscribed key_strict_fifo queue needs a key; without one no queue gets a job.
	mustSubscribe(t, c, "e", "fifo")
	if _, err := c.Publish(bg, "e", nil, SendOptions{}); !errors.Is(err, ErrInvalidArgument) || !strings.Contains(err.Error(), "fifo") {
		t.Errorf("Publish without a key to a key_strict_fifo subscriber: %v", err)
	}
	if n := countJobs(t, c, "q") + countJobs(t, c, "fifo"); n != 0 {
		t.Errorf("%d jobs left by refused publishes", n)
	}
	if res := mustPublish(t, c, "e", nil, SendOptions{SingletonKey: "k"}); len(res.Jobs) != 2 {
		t.Errorf("Publish with a key: %+v", res)
	}

	stopped := newClient(t, testConfig(t))
	if err := stopped.Subscribe(bg, "e", "q", SubscribeOptions{}); !errors.Is(err, ErrNotStarted) {
		t.Errorf("Subscribe before Start: %v", err)
	}
	if err := stopped.Unsubscribe(bg, "e", "q", UnsubscribeOptions{}); !errors.Is(err, ErrNotStarted) {
		t.Errorf("Unsubscribe before Start: %v", err)
	}
	if _, err := stopped.GetSubscriptions(bg, GetSubscriptionsOptions{}); !errors.Is(err, ErrNotStarted) {
		t.Errorf("GetSubscriptions before Start: %v", err)
	}
	if _, err := stopped.Publish(bg, "e", nil, SendOptions{}); !errors.Is(err, ErrNotStarted) {
		t.Errorf("Publish before Start: %v", err)
	}
}

// Publishing an event nobody subscribes to creates nothing and is not an error.
func TestPublishNoSubscribers(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "q", QueueOptions{Notify: true})
	wait := listenSchema(t, c)
	res := mustPublish(t, c, "nobody.listens", map[string]int{"n": 1}, SendOptions{})
	if res.Jobs != nil || res.Dropped != nil {
		t.Fatalf("result %+v, want empty", res)
	}
	if n := queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.job`); n != 0 {
		t.Fatalf("%d jobs", n)
	}
	if p, ok := wait(300 * time.Millisecond); ok {
		t.Fatalf("notification %q", p)
	}
}

// fifoKeyed gives a send case a singleton key when it has none, since a publish reaches the
// key_strict_fifo queues among the equality queues too.
func fifoKeyed(tc sendCase) sendCase {
	return withFIFOKey(tc, PolicyKeyStrictFIFO)
}

// TestPublishEqualsGoSend: one Publish reaches every policy's queues on the shared table and on
// their own partitions, and the job each queue gets equals, column by column apart from the id,
// the job Send creates in that queue with the same options. The queues differ in their settings, so
// each job resolves its own queue's defaults, policy and dead letter queue. The clock is frozen.
func TestPublishEqualsGoSend(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	queues := equalityQueues(t, c)
	mustSubscribe(t, c, "ev", queues...)
	freezeClock(t, c)
	sorted := slices.Clone(queues)
	sort.Strings(sorted)

	for _, tc := range sendCases() {
		tc = fifoKeyed(tc)
		res := mustPublish(t, c, "ev", tc.data, tc.opts)
		if got := publishedQueues(res); !slices.Equal(got, sorted) || res.Dropped != nil {
			t.Fatalf("%s: published to %v, dropped %v; want %v", tc.name, got, res.Dropped, sorted)
		}
		pubRows := map[string]map[string]any{}
		for _, j := range res.Jobs {
			pubRows[j.Queue] = jobRow(t, c, j.Queue, j.ID)
			if tc.opts.ID != "" && j.ID != caseID {
				t.Errorf("%s/%s: id %s, want %s", j.Queue, tc.name, j.ID, caseID)
			}
		}
		for _, q := range queues {
			deleteJobs(t, c, q)
		}
		for _, q := range queues {
			goID := mustSend(t, c, q, tc.data, tc.opts)
			compareRows(t, q+"/"+tc.name, jobRow(t, c, q, goID), pubRows[q], "id")
			deleteJobs(t, c, q)
		}
	}
}

// Each queue applies its own policy: a queue that refuses the job is reported in Dropped and the
// others still get it, on the shared table and on a partition. A throttle slot and an existing id
// are per queue too.
func TestPublishPolicyPerQueue(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "short", QueueOptions{Policy: PolicyShort})
	mustCreate(t, c, "stately.own", QueueOptions{Policy: PolicyStately, Partition: true})
	mustCreate(t, c, "standard", QueueOptions{})
	mustCreate(t, c, "standard.own", QueueOptions{Partition: true})
	mustSubscribe(t, c, "ev", "short", "stately.own", "standard", "standard.own")

	mustSend(t, c, "short", nil, SendOptions{SingletonKey: "k"})
	mustSend(t, c, "stately.own", nil, SendOptions{SingletonKey: "k"})
	res := mustPublish(t, c, "ev", nil, SendOptions{SingletonKey: "k"})
	if got := publishedQueues(res); !slices.Equal(got, []string{"standard", "standard.own"}) {
		t.Errorf("published to %v", got)
	}
	if !slices.Equal(res.Dropped, []string{"short", "stately.own"}) {
		t.Errorf("dropped %v", res.Dropped)
	}
	for q, want := range map[string]int{"short": 1, "stately.own": 1, "standard": 1, "standard.own": 1} {
		if n := countJobs(t, c, q); n != want {
			t.Errorf("%s holds %d jobs, want %d", q, n, want)
		}
	}
	// Another key goes everywhere.
	if res := mustPublish(t, c, "ev", nil, SendOptions{SingletonKey: "other"}); len(res.Jobs) != 4 || res.Dropped != nil {
		t.Errorf("another key: %+v", res)
	}

	// A throttle slot already holding a job of the key in one queue drops the job there only.
	mustSend(t, c, "standard.own", nil, SendOptions{SingletonKey: "t", Throttle: time.Hour})
	res = mustPublish(t, c, "ev", nil, SendOptions{SingletonKey: "t", Throttle: time.Hour})
	if !slices.Equal(res.Dropped, []string{"standard.own"}) || len(res.Jobs) != 3 {
		t.Errorf("throttled: %+v", res)
	}
	res = mustPublish(t, c, "ev", nil, SendOptions{SingletonKey: "t", Throttle: time.Hour})
	if len(res.Jobs) != 0 || len(res.Dropped) != 4 {
		t.Errorf("throttled again: %+v", res)
	}

	// An explicit id is the job's id in every queue; a queue that already holds it drops the job.
	mustSend(t, c, "standard", nil, SendOptions{ID: caseID})
	res = mustPublish(t, c, "ev", nil, SendOptions{ID: caseID, SingletonKey: "id"})
	if !slices.Equal(res.Dropped, []string{"standard"}) || len(res.Jobs) != 3 {
		t.Errorf("explicit id: %+v", res)
	}
	for _, j := range res.Jobs {
		if j.ID != caseID {
			t.Errorf("%s got id %s, want %s", j.Queue, j.ID, caseID)
		}
	}
}

// With Debounce, a queue whose throttle slot is taken gets the job in the next slot, deferred to its
// start, as SendDebounced creates it; a queue whose slot is free gets it now; a third publish is
// dropped by the queue whose two slots are taken.
func TestPublishDebounce(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "busy", QueueOptions{})
	mustCreate(t, c, "free.own", QueueOptions{Partition: true})
	mustSubscribe(t, c, "ev", "busy", "free.own")
	freezeClock(t, c)
	opts := SendOptions{SingletonKey: "d", Throttle: time.Minute, Debounce: true}

	// The rows SendDebounced creates: the current slot, then the next.
	var goRows []map[string]any
	for range 2 {
		id, err := c.SendDebounced(bg, "busy", map[string]int{"n": 1}, time.Minute, "d", SendOptions{})
		if err != nil || id == "" {
			t.Fatalf("SendDebounced: %q %v", id, err)
		}
		goRows = append(goRows, jobRow(t, c, "busy", id))
	}
	deleteJobs(t, c, "busy")

	mustSend(t, c, "busy", map[string]int{"n": 1}, SendOptions{SingletonKey: "d", Throttle: time.Minute})
	res := mustPublish(t, c, "ev", map[string]int{"n": 1}, opts)
	if got := publishedQueues(res); !slices.Equal(got, []string{"busy", "free.own"}) || res.Dropped != nil {
		t.Fatalf("first debounced publish: %+v", res)
	}
	compareRows(t, "busy, next slot", goRows[1], jobRow(t, c, "busy", res.Jobs[0].ID), "id")
	free := jobRow(t, c, "free.own", res.Jobs[1].ID)
	compareRows(t, "free.own, current slot", goRows[0], free, "id", "name")

	res = mustPublish(t, c, "ev", map[string]int{"n": 1}, opts)
	if got := publishedQueues(res); !slices.Equal(got, []string{"free.own"}) || !slices.Equal(res.Dropped, []string{"busy"}) {
		t.Fatalf("second debounced publish: %+v", res)
	}
	compareRows(t, "free.own, next slot", goRows[1], jobRow(t, c, "free.own", res.Jobs[0].ID), "id", "name")
}

// Each queue's dead letter queue is carried onto its job: its own, none, or the one Publish names
// for all. A job that fails for the last time lands in its queue's dead letter queue.
func TestPublishDeadLetterPerQueue(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "dx", QueueOptions{})
	mustCreate(t, c, "dy", QueueOptions{})
	mustCreate(t, c, "dall", QueueOptions{})
	mustCreate(t, c, "x", QueueOptions{DeadLetter: "dx", RetryLimit: Ptr(0)})
	mustCreate(t, c, "y.own", QueueOptions{DeadLetter: "dy", RetryLimit: Ptr(0), Partition: true})
	mustCreate(t, c, "z", QueueOptions{RetryLimit: Ptr(0)})
	mustSubscribe(t, c, "ev", "x", "y.own", "z")

	deadLetters := func(res PublishResult) map[string]string {
		out := map[string]string{}
		for _, j := range res.Jobs {
			out[j.Queue] = mustGetJob(t, c, j.Queue, j.ID).DeadLetter
		}
		return out
	}
	res := mustPublish(t, c, "ev", map[string]string{"k": "v"}, SendOptions{})
	if got := deadLetters(res); got["x"] != "dx" || got["y.own"] != "dy" || got["z"] != "" || len(got) != 3 {
		t.Fatalf("dead letters %v", got)
	}
	for _, j := range res.Jobs {
		if _, err := c.FailByID(bg, j.Queue, []string{j.ID}, "boom", SettleOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	if nx, ny := countJobs(t, c, "dx"), countJobs(t, c, "dy"); nx != 1 || ny != 1 {
		t.Fatalf("dead letter copies: dx %d, dy %d", nx, ny)
	}
	if got := deadLetters(mustPublish(t, c, "ev", nil, SendOptions{DeadLetter: "dall"})); got["x"] != "dall" || got["y.own"] != "dall" || got["z"] != "dall" {
		t.Fatalf("dead letters with an override %v", got)
	}
}

// listenAll returns, sorted, every notification committed before it was called and not yet read.
// It sends a fence and reads up to it, rather than waiting for a quiet spell that a slow runner can
// outlast.
func listenAll(wait func(time.Duration) (string, bool)) []string {
	var got []string
	if _, ok := wait(sendFence); !ok {
		return nil
	}
	for {
		p, ok := wait(eventually)
		if !ok {
			got = append(got, "(no fence within "+eventually.String()+")")
			break
		}
		if p == fencePayload {
			break
		}
		got = append(got, p)
	}
	sort.Strings(got)
	return got
}

// A publish sends one NOTIFY per subscribed queue with notify set that received a job due now: not
// for a queue without notify, a queue that dropped the job, or a deferred job.
func TestPublishNotify(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "loud", QueueOptions{Notify: true})
	mustCreate(t, c, "loud.own", QueueOptions{Notify: true, Partition: true})
	mustCreate(t, c, "loud.short", QueueOptions{Notify: true, Policy: PolicyShort})
	mustCreate(t, c, "quiet", QueueOptions{})
	mustSubscribe(t, c, "ev", "loud", "loud.own", "loud.short", "quiet")
	mustSend(t, c, "loud.short", nil, SendOptions{SingletonKey: "k"})
	wait := listenSchema(t, c)

	mustPublish(t, c, "ev", nil, SendOptions{SingletonKey: "k"})
	if got, want := listenAll(wait), []string{"loud", "loud.own"}; !slices.Equal(got, want) {
		t.Fatalf("notifications %v, want %v", got, want)
	}
	mustPublish(t, c, "ev", nil, SendOptions{StartAfter: time.Hour})
	if got := listenAll(wait); len(got) != 0 {
		t.Fatalf("a deferred publish notified %v", got)
	}
}

// Inside a caller's transaction the jobs exist only if it commits: a rollback leaves no job and
// sends no NOTIFY, and a commit sends each notify queue's NOTIFY then.
func TestPublishCallerTransaction(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "a", QueueOptions{Notify: true})
	mustCreate(t, c, "b.own", QueueOptions{Notify: true, Partition: true})
	mustSubscribe(t, c, "ev", "a", "b.own")
	wait := listenSchema(t, c)
	rt, err := c.runtime()
	if err != nil {
		t.Fatal(err)
	}

	tx, err := rt.pool.Begin(bg)
	if err != nil {
		t.Fatal(err)
	}
	res, err := c.Publish(bg, "ev", map[string]int{"n": 1}, SendOptions{DB: tx})
	if err != nil || len(res.Jobs) != 2 {
		t.Fatalf("Publish in a transaction: %+v %v", res, err)
	}
	if n := queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.job`); n != 0 {
		t.Fatalf("%d jobs visible outside the uncommitted transaction", n)
	}
	if err := tx.Rollback(bg); err != nil {
		t.Fatal(err)
	}
	if got := listenAll(wait); len(got) != 0 {
		t.Fatalf("a rolled-back publish notified %v", got)
	}
	if n := queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.job`); n != 0 {
		t.Fatalf("%d jobs after the rollback", n)
	}

	tx, err = rt.pool.Begin(bg)
	if err != nil {
		t.Fatal(err)
	}
	if res, err := c.Publish(bg, "ev", nil, SendOptions{DB: tx}); err != nil || len(res.Jobs) != 2 {
		t.Fatalf("Publish in a transaction: %+v %v", res, err)
	}
	if got := listenAll(wait); len(got) != 0 {
		t.Fatalf("an uncommitted publish notified %v", got)
	}
	if err := tx.Commit(bg); err != nil {
		t.Fatal(err)
	}
	if got, want := listenAll(wait), []string{"a", "b.own"}; !slices.Equal(got, want) {
		t.Fatalf("committed publish notified %v, want %v", got, want)
	}
	for _, q := range []string{"a", "b.own"} {
		if n := countJobs(t, c, q); n != 1 {
			t.Errorf("%s holds %d jobs after the commit", q, n)
		}
	}
}

// A published job reaches sleeping workers of every subscribed queue well within their 30s polling
// interval: on the same client through the local wake (LISTEN off), and from another client through
// NOTIFY. A job published with a 1s delay on the same client is picked up when it is due, through
// the next-due hint.
func TestPublishWakesWorkers(t *testing.T) {
	t.Parallel()
	for _, remote := range []bool{false, true} {
		t.Run(map[bool]string{false: "local", true: "notify"}[remote], func(t *testing.T) {
			t.Parallel()
			e := newWorkEnv(t, func(cfg *Config) { cfg.ListenNotify = Ptr(remote) })
			mustCreate(t, e.c, "a", QueueOptions{Notify: remote})
			mustCreate(t, e.c, "b.own", QueueOptions{Notify: remote, Partition: true})
			mustSubscribe(t, e.c, "ev", "a", "b.own")
			actor := e.c
			if remote {
				cfg := e.cfg
				cfg.ListenNotify = Ptr(false)
				actor = startClient(t, cfg)
				waitFor(t, eventually, "LISTEN", e.c.workers.listening.Load)
			}
			chA := handledAt(t, e.c, "a", WorkOptions{})
			chB := handledAt(t, e.c, "b.own", WorkOptions{})
			begin := time.Now()
			if res := mustPublish(t, actor, "ev", nil, SendOptions{}); len(res.Jobs) != 2 {
				t.Fatalf("Publish: %+v", res)
			}
			pickedWithin(t, chA, begin, wakeLimit, "the published job in a ("+t.Name()+")")
			pickedWithin(t, chB, begin, wakeLimit, "the published job in b.own ("+t.Name()+")")
		})
	}
	t.Run("deferred", func(t *testing.T) {
		t.Parallel()
		e := newWorkEnv(t, nil)
		mustCreate(t, e.c, "a", QueueOptions{})
		mustSubscribe(t, e.c, "ev", "a")
		ch := handledAt(t, e.c, "a", WorkOptions{})
		begin := time.Now()
		mustPublish(t, e.c, "ev", nil, SendOptions{StartAfter: time.Second})
		if d := pickedWithin(t, ch, begin, time.Second+wakeLimit, "the job published with a 1s delay"); d < time.Second {
			t.Fatalf("picked up after %s, before it was due", d)
		}
	})
}

// DeleteQueue removes the queue's subscriptions, on the shared table and for a queue with its own
// table, and a publish then reaches only the queues left.
func TestDeleteQueueRemovesSubscriptions(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "keep", QueueOptions{})
	mustCreate(t, c, "gone", QueueOptions{})
	mustCreate(t, c, "gone.own", QueueOptions{Partition: true})
	mustSubscribe(t, c, "ev", "keep", "gone", "gone.own")
	mustSubscribe(t, c, "other", "gone")

	for _, q := range []string{"gone", "gone.own"} {
		if err := c.DeleteQueue(bg, q); err != nil {
			t.Fatal(err)
		}
	}
	if got := subPairs(mustGetSubscriptions(t, c, GetSubscriptionsOptions{})); !slices.Equal(got, []string{"ev>keep"}) {
		t.Fatalf("subscriptions after DeleteQueue: %v", got)
	}
	if got := publishedQueues(mustPublish(t, c, "ev", nil, SendOptions{})); !slices.Equal(got, []string{"keep"}) {
		t.Fatalf("published to %v", got)
	}
	if res := mustPublish(t, c, "other", nil, SendOptions{}); res.Jobs != nil || res.Dropped != nil {
		t.Fatalf("publish of an event whose only queue was deleted: %+v", res)
	}
}

// A subscribed queue deleted while Publish runs is skipped: the publish blocks on the deleting
// transaction, fails its foreign key when that commits, and runs again without the queue.
func TestPublishSkipsQueueDeletedMeanwhile(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "keep", QueueOptions{})
	mustCreate(t, c, "gone", QueueOptions{})
	mustSubscribe(t, c, "ev", "keep", "gone")
	pool := poolOf(t, c)

	tx, err := pool.Begin(bg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(bg) }()
	if _, err := tx.Exec(bg, `SELECT `+c.Schema()+`.delete_queue('gone')`); err != nil {
		t.Fatal(err)
	}

	type outcome struct {
		res PublishResult
		err error
	}
	done := make(chan outcome, 1)
	go func() {
		res, err := c.Publish(bg, "ev", nil, SendOptions{})
		done <- outcome{res, err}
	}()
	waitFor(t, eventually, "the publish to wait for the deleting transaction", func() bool {
		var n int
		err := pool.QueryRow(bg, `SELECT count(*) FROM pg_stat_activity
		  WHERE wait_event_type = 'Lock' AND query LIKE '%subscribers AS%' AND query LIKE '%`+c.Schema()+`%'`).Scan(&n)
		return err == nil && n > 0
	})
	if err := tx.Commit(bg); err != nil {
		t.Fatal(err)
	}
	select {
	case o := <-done:
		if o.err != nil || !slices.Equal(publishedQueues(o.res), []string{"keep"}) || o.res.Dropped != nil {
			t.Fatalf("Publish: %+v %v", o.res, o.err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Publish did not return")
	}
	if n := countJobs(t, c, "keep"); n != 1 {
		t.Fatalf("keep holds %d jobs", n)
	}
}

// sqlPublish calls <schema>.publish on db and returns its rows as queue -> id ("" for NULL).
func sqlPublish(t *testing.T, db DB, c *Client, event string, data any, opts any) (map[string]string, []string, error) {
	t.Helper()
	rows, err := db.Query(bg, `SELECT queue, id::text FROM `+c.Schema()+`.publish($1, $2::text::jsonb, $3::text::jsonb)`,
		event, jsonArg(t, data), jsonArg(t, opts))
	if err != nil {
		return nil, nil, err
	}
	type row struct {
		queue string
		id    *string
	}
	got, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (row, error) {
		var x row
		return x, r.Scan(&x.queue, &x.id)
	})
	if err != nil {
		return nil, nil, err
	}
	ids := map[string]string{}
	var order []string
	for _, x := range got {
		order = append(order, x.queue)
		ids[x.queue] = ""
		if x.id != nil {
			ids[x.queue] = *x.id
		}
	}
	return ids, order, nil
}

// <schema>.publish creates in every subscribed queue the job Go's Publish creates, column by column
// apart from the id, and returns one row per subscribed queue in name order. The clock is frozen.
func TestSQLPublishEqualsGoPublish(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	queues := equalityQueues(t, c)
	mustSubscribe(t, c, "ev", queues...)
	freezeClock(t, c)
	sorted := slices.Clone(queues)
	sort.Strings(sorted)

	for _, tc := range sendCases() {
		tc = fifoKeyed(tc)
		res := mustPublish(t, c, "ev", tc.data, tc.opts)
		goRows := map[string]map[string]any{}
		for _, j := range res.Jobs {
			goRows[j.Queue] = jobRow(t, c, j.Queue, j.ID)
		}
		for _, q := range queues {
			deleteJobs(t, c, q)
		}
		ids, order, err := sqlPublish(t, poolOf(t, c), c, "ev", tc.data, tc.sqlOpts)
		if err != nil {
			t.Fatalf("%s: SQL publish: %v", tc.name, err)
		}
		if !slices.Equal(order, sorted) {
			t.Fatalf("%s: SQL publish rows %v, want %v", tc.name, order, sorted)
		}
		for _, q := range queues {
			if ids[q] == "" {
				t.Fatalf("%s/%s: SQL publish created nothing", q, tc.name)
			}
			compareRows(t, q+"/"+tc.name, goRows[q], jobRow(t, c, q, ids[q]), "id")
			deleteJobs(t, c, q)
		}
	}
}

// The SQL function reports a queue that refused the job with a NULL id, debounces as Go does,
// returns no rows for an event nobody subscribes to, and sends NOTIFY as Go does.
func TestSQLPublishBehaviour(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "short", QueueOptions{Policy: PolicyShort, Notify: true})
	mustCreate(t, c, "open.own", QueueOptions{Partition: true, Notify: true})
	mustCreate(t, c, "plain", QueueOptions{})
	mustSubscribe(t, c, "ev", "short", "open.own")
	mustSubscribe(t, c, "deb", "plain", "open.own")
	pool := poolOf(t, c)
	wait := listenSchema(t, c)

	mustSend(t, c, "short", nil, SendOptions{SingletonKey: "k"})
	listenAll(wait)
	ids, order, err := sqlPublish(t, pool, c, "ev", map[string]int{"n": 1}, map[string]any{"singletonKey": "k"})
	if err != nil || !slices.Equal(order, []string{"open.own", "short"}) || ids["short"] != "" || ids["open.own"] == "" {
		t.Fatalf("SQL publish: %v %v %v", ids, order, err)
	}
	if got := listenAll(wait); !slices.Equal(got, []string{"open.own"}) {
		t.Fatalf("notifications %v", got)
	}

	if ids, order, err := sqlPublish(t, pool, c, "nobody", nil, nil); err != nil || len(order) != 0 || len(ids) != 0 {
		t.Fatalf("SQL publish of an event nobody subscribes to: %v %v %v", ids, order, err)
	}

	// Debounce: the first goes into the current slot everywhere, the second into the next slot,
	// the third is dropped everywhere.
	deb := map[string]any{"singletonKey": "d", "singletonSeconds": 3600, "singletonNextSlot": true}
	for i, wantNull := range []bool{false, false, true} {
		ids, _, err := sqlPublish(t, pool, c, "deb", nil, deb)
		if err != nil {
			t.Fatal(err)
		}
		for _, q := range []string{"plain", "open.own"} {
			if (ids[q] == "") != wantNull {
				t.Errorf("debounced SQL publish %d to %s: id %q", i, q, ids[q])
			}
		}
	}
	if n := queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.job WHERE singleton_key = 'd' AND start_after > `+c.Schema()+`.job_now()`); n != 2 {
		t.Errorf("%d jobs deferred to the next slot, want 2", n)
	}
}

// Errors of the SQL function: a bad event or option raises 22023 naming it, a missing dead letter
// queue QB001, and a key_strict_fifo subscriber without singletonKey 22023 naming the queue. Nothing
// is created by a call that raises.
func TestSQLPublishErrors(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "q", QueueOptions{})
	mustCreate(t, c, "fifo", QueueOptions{Policy: PolicyKeyStrictFIFO})
	mustSubscribe(t, c, "ev", "q")
	mustSubscribe(t, c, "ev.fifo", "q", "fifo")
	pool := poolOf(t, c)

	for _, tc := range []struct {
		event string
		opts  any
		code  string
		says  string
	}{
		{"", nil, plans.SQLStateInvalidOption, "event must be a non-empty string"},
		{"ev", map[string]any{"retryLimt": 1}, plans.SQLStateInvalidOption, "unknown option retryLimt"},
		{"ev", map[string]any{"data": 1}, plans.SQLStateInvalidOption, "unknown option data"},
		{"ev", []any{1}, plans.SQLStateInvalidOption, "options must be a JSON object"},
		{"ev", map[string]any{"priority": "high"}, plans.SQLStateInvalidOption, "priority"},
		{"ev", map[string]any{"retryDelayMax": 5}, plans.SQLStateInvalidOption, "retryDelayMax"},
		{"ev", map[string]any{"singletonNextSlot": true}, plans.SQLStateInvalidOption, "singletonSeconds"},
		{"ev", map[string]any{"deadLetter": "nope"}, plans.SQLStateQueueNotFound, "dead letter queue nope does not exist"},
		{"ev.fifo", nil, plans.SQLStateInvalidOption, "queue fifo has the key_strict_fifo policy"},
		{"nobody", map[string]any{"heartbeatSeconds": 1}, plans.SQLStateInvalidOption, "heartbeatSeconds"},
	} {
		_, _, err := sqlPublish(t, pool, c, tc.event, nil, tc.opts)
		if sqlState(err) != tc.code || !strings.Contains(err.Error(), tc.says) {
			t.Errorf("%q %v: got %v, want %s containing %q", tc.event, tc.opts, err, tc.code, tc.says)
		}
	}
	if _, err := pool.Exec(bg, `SELECT * FROM `+c.Schema()+`.publish(NULL)`); sqlState(err) != plans.SQLStateInvalidOption {
		t.Errorf("NULL event: %v", err)
	}
	if n := queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.job`); n != 0 {
		t.Errorf("%d jobs left by failed calls", n)
	}
	if ids, _, err := sqlPublish(t, pool, c, "ev.fifo", nil, map[string]any{"singletonKey": "k"}); err != nil || ids["q"] == "" || ids["fifo"] == "" {
		t.Errorf("SQL publish with a key: %v %v", ids, err)
	}
}

// The SQL function runs in the caller's transaction, so a publish from a trigger commits or rolls
// back with the row that fired it.
func TestSQLPublishFromTrigger(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	s := c.Schema()
	mustCreate(t, c, "email", QueueOptions{})
	mustCreate(t, c, "crm.own", QueueOptions{Partition: true})
	mustSubscribe(t, c, "user.signed-up", "email", "crm.own")
	testdb.Exec(t, `CREATE TABLE `+s+`.app_users (id int PRIMARY KEY)`)
	testdb.Exec(t, `
    CREATE FUNCTION `+s+`.user_signed_up() RETURNS trigger AS $$
    BEGIN
      PERFORM `+s+`.publish('user.signed-up', jsonb_build_object('userId', NEW.id));
      RETURN NEW;
    END;
    $$ LANGUAGE plpgsql`)
	testdb.Exec(t, `CREATE TRIGGER user_signed_up AFTER INSERT ON `+s+`.app_users FOR EACH ROW EXECUTE FUNCTION `+s+`.user_signed_up()`)
	pool := poolOf(t, c)

	for id, commit := range map[int]bool{1: true, 2: false} {
		err := func() error {
			tx, err := pool.Begin(bg)
			if err != nil {
				return err
			}
			defer func() { _ = tx.Rollback(bg) }()
			if _, err := tx.Exec(bg, `INSERT INTO `+s+`.app_users (id) VALUES ($1)`, id); err != nil {
				return err
			}
			if commit {
				return tx.Commit(bg)
			}
			return nil
		}()
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, q := range []string{"email", "crm.own"} {
		jobs, err := c.FindJobs(bg, q, FindJobsOptions{})
		if err != nil {
			t.Fatal(err)
		}
		var data struct{ UserID int }
		if len(jobs) != 1 || jobs[0].Unmarshal(&data) != nil || data.UserID != 1 {
			t.Errorf("%s: jobs %+v", q, jobs)
		}
	}
}
