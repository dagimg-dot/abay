package abay

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dagimg-dot/abay/internal/plans"
)

// Output is wrapped by its marshaled JSON, not its Go type (DESIGN D5).
func TestOutputJSON(t *testing.T) {
	t.Parallel()
	type obj struct {
		A int `json:"a"`
	}
	when := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	var nilMap map[string]int
	cases := []struct {
		in   any
		want string // "" for SQL NULL
	}{
		{nil, ""},
		{json.RawMessage(`null`), ""},
		{nilMap, ""},
		{obj{1}, `{"a":1}`},
		{map[string]any{"x": "y"}, `{"x":"y"}`},
		{json.RawMessage(` {"raw": true}`), `{"raw":true}`},
		{42, `{"value":42}`},
		{"s", `{"value":"s"}`},
		{true, `{"value":true}`},
		{[]int{1, 2}, `{"value":[1,2]}`},
		{when, `{"value":"2026-01-02T03:04:05Z"}`},
		{errors.New("boom"), `{"message":"boom","name":"Error"}`},
		{fmt.Errorf("outer: %w", errors.New("inner")), `{"cause":{"message":"inner","name":"Error"},"message":"outer: inner","name":"Error"}`},
	}
	for _, tc := range cases {
		got, err := outputJSON(tc.in)
		if err != nil {
			t.Errorf("outputJSON(%#v): %v", tc.in, err)
			continue
		}
		switch {
		case tc.want == "" && got != nil:
			t.Errorf("outputJSON(%#v) = %s, want NULL", tc.in, *got)
		case tc.want != "" && (got == nil || *got != tc.want):
			t.Errorf("outputJSON(%#v) = %v, want %s", tc.in, got, tc.want)
		}
	}
	if _, err := outputJSON(math.Inf(1)); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("unmarshalable output: %v", err)
	}
}

func TestDebounceStartAfter(t *testing.T) {
	t.Parallel()
	cases := []struct {
		period int
		nowMs  int64
		want   int
	}{
		{60, 60_000 * 100, 61},       // at a slot start: the whole slot, plus one
		{60, 60_000*100 + 59_500, 2}, // half a second before the next slot: 1, plus one
		{60, 60_000*100 + 30_000, 31},
		{1, 5_000, 1}, // one-second slots: never 0, no extra second
		{1, 5_999, 1},
	}
	for _, tc := range cases {
		if got := plans.DebounceStartAfter(tc.period, tc.nowMs); got != tc.want {
			t.Errorf("plans.DebounceStartAfter(%d, %d) = %d, want %d", tc.period, tc.nowMs, got, tc.want)
		}
	}
}

// completeTest.
func TestCompleteOutputs(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})

	for _, tc := range []struct {
		output any
		want   string
	}{
		{map[string]string{"result": "ok"}, `{"result": "ok"}`},
		{42, `{"value": 42}`},
		{nil, ""},
	} {
		id := mustSend(t, c, "q", nil, SendOptions{})
		j := fetchOne(t, c, "q", id)
		res, err := c.Complete(bg, "q", []*Job{j}, tc.output, CompleteOptions{})
		if err != nil || res.Requested != 1 || res.Affected != 1 || len(res.Settled) != 1 || res.Settled[0] != id {
			t.Fatalf("Complete = %+v, %v", res, err)
		}
		got := wantState(t, c, "q", id, JobCompleted)
		if string(got.Output) != tc.want || got.CompletedOn == nil {
			t.Fatalf("output %q completed %v, want %q", got.Output, got.CompletedOn, tc.want)
		}
	}

	// A batch, by id.
	ids, err := c.Insert(bg, "q", []JobInsert{{}, {}, {}}, InsertOptions{})
	if err != nil {
		t.Fatal(err)
	}
	mustFetch(t, c, "q", FetchOptions{BatchSize: 3})
	res, err := c.CompleteByID(bg, "q", ids, nil, CompleteOptions{})
	if err != nil || res.Requested != 3 || res.Affected != 3 {
		t.Fatalf("CompleteByID batch = %+v, %v", res, err)
	}
}

func TestCompleteIncludeQueued(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{RetryLimit: Ptr(1)})

	// A job waiting for a retry, a created job and an active job.
	retrying := mustSend(t, c, "q", nil, SendOptions{RetryDelay: Ptr(time.Hour)})
	fetchOne(t, c, "q", retrying)
	if _, err := c.FailByID(bg, "q", []string{retrying}, nil, SettleOptions{}); err != nil {
		t.Fatal(err)
	}
	wantState(t, c, "q", retrying, JobRetry)
	active := mustSend(t, c, "q", nil, SendOptions{})
	fetchOne(t, c, "q", active)
	created := mustSend(t, c, "q", nil, SendOptions{})

	// Without IncludeQueued only the active job is completed; the rest is a short count, not an
	// error.
	res, err := c.CompleteByID(bg, "q", []string{created, retrying}, nil, CompleteOptions{})
	if err != nil || res.Affected != 0 || len(res.Settled) != 0 {
		t.Fatalf("CompleteByID of queued jobs = %+v, %v", res, err)
	}
	wantState(t, c, "q", created, JobCreated)

	res, err = c.CompleteByID(bg, "q", []string{created, retrying, active}, nil, CompleteOptions{IncludeQueued: true})
	if err != nil || res.Affected != 3 {
		t.Fatalf("IncludeQueued = %+v, %v; want all 3", res, err)
	}
	for _, id := range []string{created, retrying, active} {
		wantState(t, c, "q", id, JobCompleted)
	}
}

// failureTest.
func TestFailOutputsAndStates(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{RetryLimit: Ptr(0)})

	id := mustSend(t, c, "q", nil, SendOptions{})
	j := fetchOne(t, c, "q", id)
	res, err := c.Fail(bg, "q", []*Job{j}, fmt.Errorf("handler: %w", errors.New("disk full")), SettleOptions{})
	if err != nil || res.Affected != 1 {
		t.Fatalf("Fail = %+v, %v", res, err)
	}
	got := wantState(t, c, "q", id, JobFailed)
	var out struct {
		Name    string `json:"name"`
		Message string `json:"message"`
		Cause   struct {
			Message string `json:"message"`
		} `json:"cause"`
	}
	if err := json.Unmarshal(got.Output, &out); err != nil || out.Name != "Error" || out.Message != "handler: disk full" || out.Cause.Message != "disk full" {
		t.Fatalf("error output %s (%v)", got.Output, err)
	}
	if got.CompletedOn == nil {
		t.Fatal("failed job has no completed_on")
	}

	// A string is wrapped in value, a created job can be failed by id.
	queued := mustSend(t, c, "q", nil, SendOptions{})
	if _, err := c.FailByID(bg, "q", []string{queued}, "nope", SettleOptions{}); err != nil {
		t.Fatal(err)
	}
	if got := wantState(t, c, "q", queued, JobFailed); string(got.Output) != `{"value": "nope"}` {
		t.Fatalf("string output %s", got.Output)
	}

	// A completed job in a failed batch is left alone.
	done := mustSend(t, c, "q", nil, SendOptions{})
	fetchOne(t, c, "q", done)
	if _, err := c.CompleteByID(bg, "q", []string{done}, nil, CompleteOptions{}); err != nil {
		t.Fatal(err)
	}
	other := mustSend(t, c, "q", nil, SendOptions{})
	res, err = c.FailByID(bg, "q", []string{done, other}, nil, SettleOptions{})
	if err != nil || res.Affected != 1 || res.Settled[0] != other {
		t.Fatalf("FailByID with a completed job = %+v, %v", res, err)
	}
	wantState(t, c, "q", done, JobCompleted)
}

// retryTest: a failure with retries left goes to retry, the last one to failed.
func TestFailRetriesThenFails(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})
	id := mustSend(t, c, "q", nil, SendOptions{RetryLimit: Ptr(2)})
	for attempt := 0; attempt <= 2; attempt++ {
		j := fetchOne(t, c, "q", id)
		if j.RetryCount != attempt {
			t.Fatalf("attempt %d fetched with RetryCount %d", attempt, j.RetryCount)
		}
		if _, err := c.Fail(bg, "q", []*Job{j}, nil, SettleOptions{}); err != nil {
			t.Fatal(err)
		}
		want := JobRetry
		if attempt == 2 {
			want = JobFailed
		}
		got := wantState(t, c, "q", id, want)
		if want == JobRetry && (got.CompletedOn != nil || got.HeartbeatOn != nil || got.StartedOn == nil) {
			t.Fatalf("retry job completed %v heartbeat %v started %v", got.CompletedOn, got.HeartbeatOn, got.StartedOn)
		}
	}
	fetchNone(t, c, "q", FetchOptions{})
}

// failDelay fails an active job inside a transaction and returns how far start_after moved past
// job_now(), read in the same transaction, so the delay is exact. The job is put back to active at
// retryCount first.
func failDelay(t *testing.T, c *Client, id string, retryCount int) time.Duration {
	t.Helper()
	execSQL(t, c, `UPDATE `+c.Schema()+`.job SET state = 'active', retry_count = $2, started_on = now() WHERE id = $1`, id, retryCount)
	rt, _ := c.runtime()
	var delay time.Duration
	err := pgx.BeginFunc(bg, rt.pool, func(tx pgx.Tx) error {
		res, err := c.FailByID(bg, "q", []string{id}, nil, SettleOptions{DB: tx})
		if err != nil {
			return err
		}
		if res.Affected != 1 {
			return fmt.Errorf("fail affected %d", res.Affected)
		}
		var us int64
		if err := tx.QueryRow(bg, `SELECT (extract(epoch from start_after - `+c.Schema()+`.job_now()) * 1000000)::bigint FROM `+c.Schema()+`.job WHERE id = $1 AND state = 'retry'`, id).Scan(&us); err != nil {
			return err
		}
		delay = time.Duration(us) * time.Microsecond
		return nil
	})
	if err != nil {
		t.Fatalf("fail at retryCount %d: %v", retryCount, err)
	}
	return delay
}

// retryTest backoff cases: a fixed delay, exponential backoff within [base*2^c, base*2^(c+1)), a
// cap, a NULL cap that is no cap, and a cap of 0 that is a real cap.
func TestFailRetryDelays(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})

	fixed := mustSend(t, c, "q", nil, SendOptions{RetryLimit: Ptr(100), RetryDelay: Ptr(7 * time.Second), RetryDelayMax: nil})
	for _, rc := range []int{0, 3} {
		if d := failDelay(t, c, fixed, rc); d != 7*time.Second {
			t.Fatalf("fixed delay at retryCount %d = %v, want 7s", rc, d)
		}
	}

	backoff := mustSend(t, c, "q", nil, SendOptions{RetryLimit: Ptr(100), RetryDelay: Ptr(2 * time.Second), RetryBackoff: Ptr(true)})
	for _, rc := range []int{0, 1, 2, 5, 10} {
		floor := 2 * time.Second * time.Duration(1<<rc)
		for range 3 {
			if d := failDelay(t, c, backoff, rc); d < floor || d >= 2*floor {
				t.Fatalf("backoff at retryCount %d = %v, want in [%v, %v)", rc, d, floor, 2*floor)
			}
		}
	}
	// The exponent stops at 16.
	if d := failDelay(t, c, backoff, 40); d < 2*time.Second*(1<<15) || d >= 2*time.Second*(1<<16) {
		t.Fatalf("backoff at retryCount 40 = %v, want the exponent capped at 16", d)
	}

	// Backoff with no delay still waits: the base is at least 1s (#839).
	noDelay := mustSend(t, c, "q", nil, SendOptions{RetryLimit: Ptr(100), RetryBackoff: Ptr(true)})
	if d := failDelay(t, c, noDelay, 0); d < time.Second || d >= 2*time.Second {
		t.Fatalf("backoff without a delay = %v, want in [1s, 2s)", d)
	}

	capped := mustSend(t, c, "q", nil, SendOptions{RetryLimit: Ptr(100), RetryDelay: Ptr(time.Second), RetryBackoff: Ptr(true), RetryDelayMax: Ptr(3 * time.Second)})
	for _, rc := range []int{0, 1, 2, 3, 8} {
		if d := failDelay(t, c, capped, rc); d <= 0 || d > 3*time.Second {
			t.Fatalf("capped backoff at retryCount %d = %v, want in (0, 3s]", rc, d)
		}
	}
	if d := failDelay(t, c, capped, 8); d != 3*time.Second {
		t.Fatalf("capped backoff at retryCount 8 = %v, want exactly the 3s cap", d)
	}

	// NULL cap: no cap at all.
	uncapped := mustSend(t, c, "q", nil, SendOptions{RetryLimit: Ptr(100), RetryDelay: Ptr(time.Second), RetryBackoff: Ptr(true)})
	if j := mustGetJob(t, c, "q", uncapped); j.RetryDelayMax != nil {
		t.Fatalf("RetryDelayMax = %v, want nil", *j.RetryDelayMax)
	}
	if d := failDelay(t, c, uncapped, 10); d < 1024*time.Second {
		t.Fatalf("uncapped backoff at retryCount 10 = %v, want at least 1024s", d)
	}

	// A cap of 0 is a real cap: the retry is due at once.
	zero := mustSend(t, c, "q", nil, SendOptions{RetryLimit: Ptr(100), RetryDelay: Ptr(5 * time.Second), RetryBackoff: Ptr(true), RetryDelayMax: Ptr(time.Duration(0))})
	if d := failDelay(t, c, zero, 4); d != 0 {
		t.Fatalf("backoff capped at 0 = %v, want 0", d)
	}

	// A queue-level cap is inherited the same way.
	mustCreate(t, c, "qc", QueueOptions{RetryLimit: Ptr(100), RetryDelay: time.Second, RetryBackoff: true, RetryDelayMax: Ptr(2 * time.Second)})
	if j := mustGetJob(t, c, "qc", mustSend(t, c, "qc", nil, SendOptions{})); j.RetryDelayMax == nil || *j.RetryDelayMax != 2*time.Second || !j.RetryBackoff {
		t.Fatalf("queue backoff not inherited: %+v", j)
	}
}

// A retry moves keep_until by as much as start_after, so retention never deletes a job waiting for
// its retry (pg-boss #994).
func TestFailKeepsRetentionWindow(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})
	id := mustSend(t, c, "q", nil, SendOptions{RetryLimit: Ptr(1), RetryDelay: Ptr(time.Hour), Retention: time.Minute})
	fetchOne(t, c, "q", id)
	if _, err := c.FailByID(bg, "q", []string{id}, nil, SettleOptions{}); err != nil {
		t.Fatal(err)
	}
	j := wantState(t, c, "q", id, JobRetry)
	if w := j.KeepUntil.Sub(j.StartAfter); w != time.Minute {
		t.Fatalf("retention window after a retry = %v, want 1m", w)
	}
	if j.StartAfter.Sub(dbNow(t, c)) < 59*time.Minute {
		t.Fatalf("retry start %v not an hour out", j.StartAfter)
	}
}

// A fail that ends a job failed keeps its start_after and keep_until, as only a retry waits: a fail
// for good (an undecodable payload) with retries left, and a fail whose retry_count is past its
// retry_limit, as after Update lowered the limit of a job in retry.
func TestFailTerminalKeepsStartAfter(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})
	opts := SendOptions{RetryLimit: Ptr(5), RetryDelay: Ptr(time.Hour), Retention: time.Minute}
	same := func(id string, before *Job) {
		t.Helper()
		j := wantState(t, c, "q", id, JobFailed)
		if !j.StartAfter.Equal(before.StartAfter) || !j.KeepUntil.Equal(before.KeepUntil) {
			t.Fatalf("failed job moved: start_after %v -> %v, keep_until %v -> %v",
				before.StartAfter, j.StartAfter, before.KeepUntil, j.KeepUntil)
		}
	}

	final := mustSend(t, c, "q", badOrder, opts)
	before := mustGetJob(t, c, "q", final)
	if jobs, err := NewTypedQueue[order](c, "q").Fetch(bg, FetchOptions{}); err != nil || len(jobs) != 0 {
		t.Fatalf("typed Fetch of an undecodable job = %d jobs, %v", len(jobs), err)
	}
	same(final, before)

	over := mustSend(t, c, "q", nil, opts)
	before = mustGetJob(t, c, "q", over)
	fetchOne(t, c, "q", over)
	execSQL(t, c, `UPDATE `+c.Schema()+`.job SET retry_count = 2, retry_limit = 0 WHERE id = $1`, over)
	if _, err := c.FailByID(bg, "q", []string{over}, nil, SettleOptions{}); err != nil {
		t.Fatal(err)
	}
	same(over, before)
}

// failureTest dead letter cases: the copy, its provenance, and its settings from the dead letter
// queue.
func TestFailDeadLetter(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "dlq", QueueOptions{RetryLimit: Ptr(4), ExpireIn: 33 * time.Second, Heartbeat: 40 * time.Second, Retention: 2 * time.Hour, DeleteAfter: Ptr(time.Hour), Policy: PolicyStandard})
	mustCreate(t, c, "q", QueueOptions{DeadLetter: "dlq", RetryLimit: Ptr(0), Heartbeat: 20 * time.Second, Policy: PolicyShort})

	id := mustSend(t, c, "q", map[string]string{"k": "v"}, SendOptions{SingletonKey: "key", Priority: 3, Group: &Group{ID: "g", Tier: "t"}})
	j := fetchOne(t, c, "q", id)
	if _, err := c.Fail(bg, "q", []*Job{j}, map[string]string{"why": "bad"}, SettleOptions{}); err != nil {
		t.Fatal(err)
	}
	failed := wantState(t, c, "q", id, JobFailed)

	copies := mustFetch(t, c, "dlq", FetchOptions{IncludeMetadata: true})
	if len(copies) != 1 {
		t.Fatalf("%d dead letter copies, want 1", len(copies))
	}
	d := copies[0]
	switch {
	case d.ID == id:
		t.Fatal("the copy reuses the failed job's id")
	case string(d.Data) != `{"k": "v"}`, d.Priority != 3, d.SingletonKey != "key", d.GroupID != "g", d.GroupTier != "t":
		t.Fatalf("copy lost the job's data or identity: %+v", d)
	case d.SourceName != "q", d.SourceID != id, d.SourceRetryCount == nil || *d.SourceRetryCount != 0,
		d.SourceCreatedOn == nil || !d.SourceCreatedOn.Equal(failed.CreatedOn), d.SourceRootID != id:
		t.Fatalf("provenance = name %q id %q retry %v created %v root %q", d.SourceName, d.SourceID, d.SourceRetryCount, d.SourceCreatedOn, d.SourceRootID)
	case string(d.SourceOutput) != `{"why": "bad"}`, d.Output != nil:
		t.Fatalf("copy output %s source output %s; want the failure in source output only", d.Output, d.SourceOutput)
	case d.RetryLimit != 4, d.ExpireIn != 33*time.Second, d.Heartbeat == nil || *d.Heartbeat != 40*time.Second,
		d.DeleteAfter != time.Hour, d.KeepUntil.Sub(d.StartAfter) != 2*time.Hour:
		t.Fatalf("copy does not take the dead letter queue's settings: %+v", d)
	case d.Policy != "", d.DeadLetter != "", d.RetryDelayMax != nil, d.SingletonOn != nil:
		t.Fatalf("copy has policy %q dead letter %q cap %v slot %v; want none", d.Policy, d.DeadLetter, d.RetryDelayMax, d.SingletonOn)
	}

	// The copy failed in its own queue keeps its provenance; a copy of a copy names the first job
	// as its root.
	mustCreate(t, c, "dlq2", QueueOptions{})
	mustCreate(t, c, "q2", QueueOptions{DeadLetter: "dlq2", RetryLimit: Ptr(0)})
	id2 := mustSend(t, c, "q2", nil, SendOptions{})
	fetchOne(t, c, "q2", id2)
	if _, err := c.FailByID(bg, "q2", []string{id2}, nil, SettleOptions{}); err != nil {
		t.Fatal(err)
	}
	first := fetchOne(t, c, "dlq2", "")
	execSQL(t, c, `UPDATE `+c.Schema()+`.job SET dead_letter = 'dlq', retry_limit = 0 WHERE id = $1`, first.ID)
	if _, err := c.Fail(bg, "dlq2", []*Job{first}, nil, SettleOptions{}); err != nil {
		t.Fatal(err)
	}
	if again := wantState(t, c, "dlq2", first.ID, JobFailed); again.SourceName != "q2" || again.SourceID != id2 {
		t.Fatalf("a failed copy lost its provenance: %q %q", again.SourceName, again.SourceID)
	}
	second := fetchOne(t, c, "dlq", "")
	if s := mustGetJob(t, c, "dlq", second.ID); s.SourceRootID != id2 || s.SourceID != first.ID {
		t.Fatalf("copy of a copy: root %q source %q, want root %s source %s", s.SourceRootID, s.SourceID, id2, first.ID)
	}

	// A job's own dead letter queue wins over its queue's.
	mustCreate(t, c, "q3", QueueOptions{RetryLimit: Ptr(0)})
	id3 := mustSend(t, c, "q3", nil, SendOptions{DeadLetter: "dlq2"})
	fetchOne(t, c, "q3", id3)
	if _, err := c.FailByID(bg, "q3", []string{id3}, nil, SettleOptions{}); err != nil {
		t.Fatal(err)
	}
	if cp := fetchOne(t, c, "dlq2", ""); cp.ID == id3 {
		t.Fatal("no copy")
	} else if j := mustGetJob(t, c, "dlq2", cp.ID); j.SourceID != id3 {
		t.Fatalf("copy source %q, want %s", j.SourceID, id3)
	}
}

// cancelTest and resumeTest.
func TestCancelAndResume(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})

	id := mustSend(t, c, "q", nil, SendOptions{Retention: time.Minute})
	res, err := c.CancelByID(bg, "q", []string{id}, SettleOptions{})
	if err != nil || res.Affected != 1 {
		t.Fatalf("CancelByID = %+v, %v", res, err)
	}
	cancelled := wantState(t, c, "q", id, JobCancelled)
	if cancelled.CompletedOn == nil {
		t.Fatal("cancelled job has no completed_on")
	}
	fetchNone(t, c, "q", FetchOptions{})

	// A completed job is not cancelled.
	done := mustSend(t, c, "q", nil, SendOptions{})
	fetchOne(t, c, "q", done)
	if _, err := c.CompleteByID(bg, "q", []string{done}, nil, CompleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if res, err := c.CancelByID(bg, "q", []string{done}, SettleOptions{}); err != nil || res.Affected != 0 {
		t.Fatalf("CancelByID of a completed job = %+v, %v", res, err)
	}

	// Resume moves start_after up to now, keeps the retention window, and only takes cancelled jobs.
	execSQL(t, c, `UPDATE `+c.Schema()+`.job SET start_after = start_after - interval '1 day', keep_until = keep_until - interval '1 day' WHERE id = $1`, id)
	res, err = c.Resume(bg, "q", []string{id, done}, SettleOptions{})
	if err != nil || res.Requested != 2 || res.Affected != 1 {
		t.Fatalf("Resume = %+v, %v", res, err)
	}
	resumed := wantState(t, c, "q", id, JobCreated)
	if resumed.CompletedOn != nil || resumed.StartAfter.Before(cancelled.CreatedOn) || resumed.KeepUntil.Sub(resumed.StartAfter) != time.Minute {
		t.Fatalf("resumed job = completed %v start %v keep %v", resumed.CompletedOn, resumed.StartAfter, resumed.KeepUntil)
	}
	fetchOne(t, c, "q", id)

	// A start time still ahead is kept.
	later := mustSend(t, c, "q", nil, SendOptions{StartAfter: time.Hour})
	before := mustGetJob(t, c, "q", later).StartAfter
	if _, err := c.CancelByID(bg, "q", []string{later}, SettleOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Resume(bg, "q", []string{later}, SettleOptions{}); err != nil {
		t.Fatal(err)
	}
	if after := mustGetJob(t, c, "q", later).StartAfter; !after.Equal(before) {
		t.Fatalf("resume moved a future start from %v to %v", before, after)
	}
}

// Cancelling frees a policy slot; resuming into a taken policy slot fails with a unique violation,
// as in pg-boss.
func TestCancelFreesSlotsResumeConflicts(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{Policy: PolicyShort})
	a := mustSend(t, c, "q", nil, SendOptions{})
	mustNotSend(t, c, "q", nil, SendOptions{})
	if _, err := c.CancelByID(bg, "q", []string{a}, SettleOptions{}); err != nil {
		t.Fatal(err)
	}
	mustSend(t, c, "q", nil, SendOptions{})
	_, err := c.Resume(bg, "q", []string{a}, SettleOptions{})
	var pgErr interface{ SQLState() string }
	if !errors.As(err, &pgErr) || pgErr.SQLState() != "23505" {
		t.Fatalf("Resume into a taken short slot: %v, want a unique violation", err)
	}
}

// retryTest "should mark a failed job to be retried" and its retention and start cases.
func TestRetryFailedJob(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{RetryLimit: Ptr(0)})
	id := mustSend(t, c, "q", nil, SendOptions{Retention: time.Minute})
	fetchOne(t, c, "q", id)
	if _, err := c.FailByID(bg, "q", []string{id}, nil, SettleOptions{}); err != nil {
		t.Fatal(err)
	}
	wantState(t, c, "q", id, JobFailed)
	execSQL(t, c, `UPDATE `+c.Schema()+`.job SET start_after = start_after - interval '1 day', keep_until = keep_until - interval '1 day' WHERE id = $1`, id)

	other := mustSend(t, c, "q", nil, SendOptions{})
	res, err := c.Retry(bg, "q", []string{id, other}, SettleOptions{})
	if err != nil || res.Requested != 2 || res.Affected != 1 {
		t.Fatalf("Retry = %+v, %v", res, err)
	}
	j := wantState(t, c, "q", id, JobRetry)
	if j.RetryLimit != 1 || j.CompletedOn != nil || j.KeepUntil.Sub(j.StartAfter) != time.Minute || j.StartAfter.Before(j.CreatedOn) {
		t.Fatalf("retried job = limit %d completed %v start %v keep %v", j.RetryLimit, j.CompletedOn, j.StartAfter, j.KeepUntil)
	}
	if j := fetchOne(t, c, "q", id); j.RetryCount != 1 {
		t.Fatalf("manual retry fetched with RetryCount %d", j.RetryCount)
	}
}

// deleteTest "should delete a job via deleteJob()", touch, and the cached counts.
func TestDeleteAndTouch(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{Heartbeat: 10 * time.Second})
	id := mustSend(t, c, "q", nil, SendOptions{})
	j := fetchOne(t, c, "q", id)
	if j.Heartbeat == nil || *j.Heartbeat != 10*time.Second {
		t.Fatalf("Heartbeat = %v", j.Heartbeat)
	}
	execSQL(t, c, `UPDATE `+c.Schema()+`.job SET heartbeat_on = heartbeat_on - interval '1 minute' WHERE id = $1`, id)
	stale := mustGetJob(t, c, "q", id).HeartbeatOn
	res, err := c.Touch(bg, "q", []*Job{j}, SettleOptions{})
	if err != nil || res.Affected != 1 {
		t.Fatalf("Touch = %+v, %v", res, err)
	}
	if fresh := mustGetJob(t, c, "q", id).HeartbeatOn; !fresh.After(*stale) {
		t.Fatalf("heartbeat %v not refreshed past %v", fresh, stale)
	}
	// Touch only refreshes active jobs.
	queued := mustSend(t, c, "q", nil, SendOptions{})
	if res, err := c.TouchByID(bg, "q", []string{queued}, SettleOptions{}); err != nil || res.Affected != 0 {
		t.Fatalf("TouchByID of a created job = %+v, %v", res, err)
	}

	// Delete in any state, and the deleted completed job comes off the cached retained count.
	if _, err := c.CompleteByID(bg, "q", []string{id}, nil, CompleteOptions{}); err != nil {
		t.Fatal(err)
	}
	execSQL(t, c, `UPDATE `+c.Schema()+`.queue SET retained_count = 5, total_count = 9, retained_on = now() + interval '1 minute' WHERE name = 'q'`)
	res, err = c.DeleteJobByID(bg, "q", []string{id, queued}, SettleOptions{})
	if err != nil || res.Affected != 2 || len(res.Settled) != 2 {
		t.Fatalf("DeleteJobByID = %+v, %v", res, err)
	}
	if j, err := c.GetJob(bg, "q", id, GetJobOptions{}); err != nil || j != nil {
		t.Fatalf("deleted job still there: %v, %v", j, err)
	}
	if n := queryInt(t, c, `SELECT retained_count FROM `+c.Schema()+`.queue WHERE name = 'q'`); n != 4 {
		t.Fatalf("retained_count = %d, want 5 - 1", n)
	}
	if n := queryInt(t, c, `SELECT total_count FROM `+c.Schema()+`.queue WHERE name = 'q'`); n != 8 {
		t.Fatalf("total_count = %d, want 9 - 1", n)
	}
}

func TestSettleValidation(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})
	if _, err := c.Complete(bg, "q", nil, nil, CompleteOptions{}); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("Complete with no jobs: %v", err)
	}
	if _, err := c.CompleteByID(bg, "q", []string{}, nil, CompleteOptions{}); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("CompleteByID with no ids: %v", err)
	}
	if _, err := c.FailByID(bg, "q", []string{"not-a-uuid"}, nil, SettleOptions{}); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("FailByID with a bad id: %v", err)
	}
	if _, err := c.Touch(bg, "q", []*Job{{ID: "00000000-0000-0000-0000-000000000000", RetryCount: -1}}, SettleOptions{}); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("Touch with a negative RetryCount: %v", err)
	}
	if _, err := c.Cancel(bg, "q", []*Job{nil}, SettleOptions{}); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("Cancel with a nil job: %v", err)
	}
	if _, err := c.CancelByID(bg, "missing", []string{"00000000-0000-0000-0000-000000000000"}, SettleOptions{}); !errors.Is(err, ErrQueueNotFound) {
		t.Errorf("CancelByID on a missing queue: %v", err)
	}
	// Unknown ids are a short count, not an error, on the unfenced path.
	res, err := c.DeleteJobByID(bg, "q", []string{"00000000-0000-0000-0000-000000000000"}, SettleOptions{})
	if err != nil || res.Requested != 1 || res.Affected != 0 {
		t.Errorf("DeleteJobByID of an unknown id = %+v, %v", res, err)
	}
}
