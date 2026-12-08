package abay

import (
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"
)

// Tests of Update, after pg-boss 12.41.0 test/updateTest.ts.

func mustUpdate(t *testing.T, c *Client, queue string, data any, opts UpdateOptions) UpdateResult {
	t.Helper()
	res, err := c.Update(bg, queue, data, opts)
	if err != nil {
		t.Fatalf("Update %s %+v: %v", queue, opts, err)
	}
	if res.Updated != len(res.Jobs) {
		t.Fatalf("Update %s: Updated %d, %d jobs", queue, res.Updated, len(res.Jobs))
	}
	return res
}

func dataOf(t *testing.T, j *Job) string {
	t.Helper()
	if j.Data == nil {
		return "<nil>"
	}
	var v any
	if err := json.Unmarshal(j.Data, &v); err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(v)
	return string(b)
}

// sameFields fails when two reads of a job differ in anything but the fields named.
func sameFields(t *testing.T, what string, before, after *Job, changed ...string) {
	t.Helper()
	b, a := reflect.ValueOf(*before), reflect.ValueOf(*after)
	for i := 0; i < b.NumField(); i++ {
		name := b.Type().Field(i).Name
		if slices.Contains(changed, name) {
			continue
		}
		if !reflect.DeepEqual(b.Field(i).Interface(), a.Field(i).Interface()) {
			t.Errorf("%s: %s changed from %v to %v", what, name, b.Field(i).Interface(), a.Field(i).Interface())
		}
	}
}

// Each editable field changes alone, by id and by key, and nothing else does: not the data, not
// another option, not the id, state, singleton key or throttle slot.
func TestUpdateEachField(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})
	mustCreate(t, c, "dlq", QueueOptions{})
	mustCreate(t, c, "dlq2", QueueOptions{})
	id := mustSend(t, c, "q", map[string]int{"v": 1}, SendOptions{
		SingletonKey: "k", Throttle: time.Hour, Priority: 1, StartAfter: time.Hour, Retention: 2 * time.Hour,
		Group: &Group{ID: "g", Tier: "gold"}, DeadLetter: "dlq", RetryLimit: Ptr(1), RetryDelay: Ptr(time.Second),
		ExpireIn: time.Minute, DeleteAfter: Ptr(time.Hour), Heartbeat: 30 * time.Second,
	})
	at := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)

	for _, tc := range []struct {
		name    string
		data    any
		opts    UpdateOptions
		changed []string
		check   func(j *Job) bool
	}{
		{"data", map[string]int{"v": 2}, UpdateOptions{}, []string{"Data"}, func(j *Job) bool { return dataOf(t, j) == `{"v":2}` }},
		{"priority", nil, UpdateOptions{Priority: Ptr(7)}, []string{"Priority"}, func(j *Job) bool { return j.Priority == 7 }},
		{"startAt", nil, UpdateOptions{StartAt: at}, []string{"StartAfter", "KeepUntil"}, func(j *Job) bool {
			return j.StartAfter.Equal(at) && j.KeepUntil.Equal(at.Add(2*time.Hour))
		}},
		{"retention", nil, UpdateOptions{Retention: 5 * time.Hour}, []string{"KeepUntil"}, func(j *Job) bool {
			return j.KeepUntil.Sub(j.StartAfter) == 5*time.Hour
		}},
		{"group", nil, UpdateOptions{Group: &Group{ID: "h", Tier: "silver"}}, []string{"GroupID", "GroupTier"}, func(j *Job) bool {
			return j.GroupID == "h" && j.GroupTier == "silver"
		}},
		{"deadLetter", nil, UpdateOptions{DeadLetter: Ptr("dlq2")}, []string{"DeadLetter"}, func(j *Job) bool { return j.DeadLetter == "dlq2" }},
		{"retryLimit", nil, UpdateOptions{RetryLimit: Ptr(9)}, []string{"RetryLimit"}, func(j *Job) bool { return j.RetryLimit == 9 }},
		{"retryDelay", nil, UpdateOptions{RetryDelay: Ptr(8 * time.Second)}, []string{"RetryDelay"}, func(j *Job) bool { return j.RetryDelay == 8*time.Second }},
		{"retryBackoff", nil, UpdateOptions{RetryBackoff: Ptr(true)}, []string{"RetryBackoff"}, func(j *Job) bool { return j.RetryBackoff }},
		{"retryDelayMax", nil, UpdateOptions{RetryBackoff: Ptr(true), RetryDelayMax: Ptr(time.Minute)}, []string{"RetryBackoff", "RetryDelayMax"}, func(j *Job) bool {
			return j.RetryDelayMax != nil && *j.RetryDelayMax == time.Minute
		}},
		{"expireIn", nil, UpdateOptions{ExpireIn: 3 * time.Minute}, []string{"ExpireIn"}, func(j *Job) bool { return j.ExpireIn == 3*time.Minute }},
		{"deleteAfter", nil, UpdateOptions{DeleteAfter: Ptr(time.Duration(0))}, []string{"DeleteAfter"}, func(j *Job) bool { return j.DeleteAfter == 0 }},
		{"heartbeat", nil, UpdateOptions{Heartbeat: Ptr(time.Minute)}, []string{"Heartbeat"}, func(j *Job) bool {
			return j.Heartbeat != nil && *j.Heartbeat == time.Minute
		}},
	} {
		for _, byKey := range []bool{false, true} {
			opts := tc.opts
			if byKey {
				opts.SingletonKey = "k"
			} else {
				opts.ID = id
			}
			before := mustGetJob(t, c, "q", id)
			res := mustUpdate(t, c, "q", tc.data, opts)
			if !slices.Equal(res.Jobs, []string{id}) {
				t.Fatalf("%s (byKey %v): updated %v, want [%s]", tc.name, byKey, res.Jobs, id)
			}
			after := mustGetJob(t, c, "q", id)
			if !tc.check(after) {
				t.Errorf("%s (byKey %v): not applied: %+v", tc.name, byKey, after)
			}
			sameFields(t, tc.name, before, after, tc.changed...)
		}
	}
	j := mustGetJob(t, c, "q", id)
	if j.State != JobCreated || j.SingletonKey != "k" || j.SingletonOn == nil || j.Policy != PolicyStandard {
		t.Errorf("identity changed: %+v", j)
	}
}

// Data is replaced whole, never merged into the stored payload. nil leaves it, and a value that
// marshals to JSON null clears it to no payload, as Send stores none.
func TestUpdateDataReplacesWhole(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})
	id := mustSend(t, c, "q", map[string]any{"a": 1, "b": map[string]int{"c": 2}}, SendOptions{})

	mustUpdate(t, c, "q", map[string]any{"b": map[string]int{"d": 3}}, UpdateOptions{ID: id})
	if got := dataOf(t, mustGetJob(t, c, "q", id)); got != `{"b":{"d":3}}` {
		t.Errorf("after replace: %s", got)
	}
	mustUpdate(t, c, "q", nil, UpdateOptions{ID: id, Priority: Ptr(2)})
	if got := dataOf(t, mustGetJob(t, c, "q", id)); got != `{"b":{"d":3}}` {
		t.Errorf("nil data changed the payload: %s", got)
	}
	mustUpdate(t, c, "q", []int{1, 2}, UpdateOptions{ID: id})
	if got := dataOf(t, mustGetJob(t, c, "q", id)); got != `[1,2]` {
		t.Errorf("after an array: %s", got)
	}
	mustUpdate(t, c, "q", json.RawMessage("null"), UpdateOptions{ID: id})
	if j := mustGetJob(t, c, "q", id); j.Data != nil {
		t.Errorf("JSON null did not clear the payload: %s", j.Data)
	}
	var none *struct{}
	mustUpdate(t, c, "q", map[string]int{"x": 1}, UpdateOptions{ID: id})
	mustUpdate(t, c, "q", none, UpdateOptions{ID: id})
	if j := mustGetJob(t, c, "q", id); j.Data != nil {
		t.Errorf("a typed nil did not clear the payload: %s", j.Data)
	}
	if n := queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.job WHERE data IS NULL`); n != 1 {
		t.Errorf("a cleared payload is not SQL NULL (%d rows)", n)
	}
}

// Moving the start time keeps the retention window: keep_until moves with start_after, unless
// Retention is set too. StartAfter 0 or negative pulls a deferred job forward to now, and StartAt
// takes an instant.
func TestUpdateStartAfter(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})
	id := mustSend(t, c, "q", nil, SendOptions{StartAfter: time.Hour, Retention: 3 * time.Hour})
	window := func() time.Duration {
		j := mustGetJob(t, c, "q", id)
		return j.KeepUntil.Sub(j.StartAfter)
	}

	mustUpdate(t, c, "q", nil, UpdateOptions{ID: id, StartAfter: Ptr(10 * time.Minute)})
	j := mustGetJob(t, c, "q", id)
	if d := time.Until(j.StartAfter); d < 9*time.Minute || d > 11*time.Minute {
		t.Errorf("start after %s, want about 10m", d)
	}
	if w := window(); w != 3*time.Hour {
		t.Errorf("retention window %s after moving, want 3h", w)
	}
	fetchNone(t, c, "q", FetchOptions{})

	mustUpdate(t, c, "q", nil, UpdateOptions{ID: id, StartAfter: Ptr(time.Duration(0))})
	if j := mustGetJob(t, c, "q", id); j.StartAfter.After(dbNow(t, c)) {
		t.Errorf("StartAfter 0 left the job deferred to %s", j.StartAfter)
	}
	if w := window(); w != 3*time.Hour {
		t.Errorf("retention window %s after pulling forward, want 3h", w)
	}

	mustUpdate(t, c, "q", nil, UpdateOptions{ID: id, StartAfter: Ptr(-time.Minute), Retention: time.Hour})
	if w := window(); w != time.Hour {
		t.Errorf("retention window %s with Retention, want 1h", w)
	}
	if j := mustGetJob(t, c, "q", id); time.Until(j.StartAfter) > -50*time.Second {
		t.Errorf("negative StartAfter gave %s", j.StartAfter)
	}
	fetchOne(t, c, "q", id)
}

// Heartbeat 0 turns heartbeats off, DeadLetter "" clears the dead letter queue, and a Group without
// a Tier clears the tier.
func TestUpdateClears(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})
	mustCreate(t, c, "dlq", QueueOptions{})
	id := mustSend(t, c, "q", nil, SendOptions{Heartbeat: time.Minute, DeadLetter: "dlq", Group: &Group{ID: "g", Tier: "t"}})
	mustUpdate(t, c, "q", nil, UpdateOptions{ID: id, Heartbeat: Ptr(time.Duration(0)), DeadLetter: Ptr(""), Group: &Group{ID: "h"}})
	j := mustGetJob(t, c, "q", id)
	if j.Heartbeat != nil || j.DeadLetter != "" || j.GroupID != "h" || j.GroupTier != "" {
		t.Errorf("not cleared: heartbeat %v, dead letter %q, group %q/%q", j.Heartbeat, j.DeadLetter, j.GroupID, j.GroupTier)
	}
}

// ClearRetryDelayMax removes the backoff cap without RetryBackoff, leaving the rest as it is. An
// update without it leaves the cap, and RetryDelayMax Ptr(0) is a cap of 0, not a clear. An Upsert
// that inserts with it inherits the queue's cap.
func TestUpdateClearsRetryDelayMax(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{RetryBackoff: true, RetryDelayMax: Ptr(time.Minute)})
	id := mustSend(t, c, "q", nil, SendOptions{RetryBackoff: Ptr(true), RetryDelayMax: Ptr(10 * time.Second)})
	capOf := func() *time.Duration { return mustGetJob(t, c, "q", id).RetryDelayMax }

	mustUpdate(t, c, "q", nil, UpdateOptions{ID: id, RetryLimit: Ptr(5)})
	if d := capOf(); d == nil || *d != 10*time.Second {
		t.Fatalf("an update without the cap changed it: %v", d)
	}
	mustUpdate(t, c, "q", nil, UpdateOptions{ID: id, ClearRetryDelayMax: true})
	j := mustGetJob(t, c, "q", id)
	if j.RetryDelayMax != nil || !j.RetryBackoff || j.RetryLimit != 5 {
		t.Fatalf("after the clear: cap %v, backoff %v, retry limit %d", j.RetryDelayMax, j.RetryBackoff, j.RetryLimit)
	}
	mustUpdate(t, c, "q", nil, UpdateOptions{ID: id, RetryBackoff: Ptr(true), RetryDelayMax: Ptr(time.Duration(0))})
	if d := capOf(); d == nil || *d != 0 {
		t.Fatalf("RetryDelayMax 0: cap %v, want 0", d)
	}

	res := mustUpsert(t, c, "q", nil, UpdateOptions{SingletonKey: "new", ClearRetryDelayMax: true})
	if res.Inserted != 1 {
		t.Fatalf("Upsert: %+v", res)
	}
	if d := mustGetJob(t, c, "q", res.Jobs[0]).RetryDelayMax; d == nil || *d != time.Minute {
		t.Fatalf("inserted job cap %v, want the queue's 1m", d)
	}
}

// By key, Match picks the newest (the default), the oldest or every queued job with the key, by
// creation time; other keys and jobs already fetched are left alone.
func TestUpdateMatch(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})
	var ids []string
	for i := range 3 {
		ids = append(ids, mustSend(t, c, "q", map[string]int{"n": i}, SendOptions{SingletonKey: "k"}))
		time.Sleep(5 * time.Millisecond) // distinct created_on
	}
	other := mustSend(t, c, "q", nil, SendOptions{SingletonKey: "other"})
	data := func(id string) string { return dataOf(t, mustGetJob(t, c, "q", id)) }

	if res := mustUpdate(t, c, "q", map[string]string{"m": "default"}, UpdateOptions{SingletonKey: "k"}); !slices.Equal(res.Jobs, ids[2:]) {
		t.Errorf("default match updated %v, want the newest", res.Jobs)
	}
	if res := mustUpdate(t, c, "q", map[string]string{"m": "newest"}, UpdateOptions{SingletonKey: "k", Match: MatchNewest}); !slices.Equal(res.Jobs, ids[2:]) {
		t.Errorf("newest updated %v", res.Jobs)
	}
	if res := mustUpdate(t, c, "q", map[string]string{"m": "oldest"}, UpdateOptions{SingletonKey: "k", Match: MatchOldest}); !slices.Equal(res.Jobs, ids[:1]) {
		t.Errorf("oldest updated %v", res.Jobs)
	}
	if got := data(ids[1]); got != `{"n":1}` {
		t.Errorf("the middle job changed: %s", got)
	}
	res := mustUpdate(t, c, "q", map[string]string{"m": "all"}, UpdateOptions{SingletonKey: "k", Match: MatchAll})
	got := slices.Clone(res.Jobs)
	slices.Sort(got)
	want := slices.Clone(ids)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("all updated %v, want %v", res.Jobs, ids)
	}
	for _, id := range ids {
		if d := data(id); d != `{"m":"all"}` {
			t.Errorf("job %s: %s", id, d)
		}
	}
	if d := data(other); d != "<nil>" {
		t.Errorf("another key's job changed: %s", d)
	}
	if res := mustUpdate(t, c, "q", nil, UpdateOptions{SingletonKey: "none", Priority: Ptr(1)}); len(res.Jobs) != 0 || res.Updated != 0 {
		t.Errorf("an unknown key updated %+v", res)
	}
}

// Only created and retry jobs are edited. Active, completed, cancelled and failed jobs are not, and
// nothing is inserted; a missing id is not an error.
func TestUpdateStates(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{RetryLimit: Ptr(1)})
	mk := func(state JobState) string {
		id := mustSend(t, c, "q", nil, SendOptions{})
		execSQL(t, c, `UPDATE `+c.Schema()+`.job SET state = $2::text::`+c.Schema()+`.job_state WHERE id = $1`, id, string(state))
		return id
	}
	for _, tc := range []struct {
		state JobState
		edits bool
	}{
		{JobCreated, true}, {JobRetry, true}, {JobActive, false}, {JobCompleted, false}, {JobCancelled, false}, {JobFailed, false},
	} {
		id := mk(tc.state)
		res := mustUpdate(t, c, "q", map[string]int{"v": 1}, UpdateOptions{ID: id})
		if (res.Updated == 1) != tc.edits {
			t.Errorf("%s job: updated %d", tc.state, res.Updated)
		}
		j := wantState(t, c, "q", id, tc.state)
		if (j.Data != nil) != tc.edits {
			t.Errorf("%s job: data %s", tc.state, j.Data)
		}
	}

	// A job fetched for real is active and stays as it was.
	id := mustSend(t, c, "q", map[string]int{"v": 0}, SendOptions{SingletonKey: "f"})
	execSQL(t, c, `DELETE FROM `+c.Schema()+`.job WHERE id <> $1`, id)
	fetchOne(t, c, "q", id)
	if res := mustUpdate(t, c, "q", map[string]int{"v": 1}, UpdateOptions{SingletonKey: "f"}); res.Updated != 0 {
		t.Errorf("an active job was updated: %+v", res)
	}
	if res := mustUpdate(t, c, "q", nil, UpdateOptions{ID: "00000000-0000-4000-8000-000000000000", Priority: Ptr(1)}); res.Updated != 0 || res.Jobs != nil {
		t.Errorf("a missing id: %+v", res)
	}
	if n := countJobs(t, c, "q"); n != 1 {
		t.Errorf("%d jobs, Update must never insert", n)
	}
}

// A queue with its own table is updated in that table.
func TestUpdatePartitioned(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{Partition: true})
	id := mustSend(t, c, "q", nil, SendOptions{SingletonKey: "k"})
	if res := mustUpdate(t, c, "q", map[string]int{"p": 1}, UpdateOptions{SingletonKey: "k", Priority: Ptr(3)}); res.Updated != 1 {
		t.Fatalf("Update on a partitioned queue: %+v", res)
	}
	if j := mustGetJob(t, c, "q", id); j.Priority != 3 || dataOf(t, j) != `{"p":1}` {
		t.Errorf("not applied: %+v", j)
	}
}

// Invalid arguments are ErrInvalidArgument before any statement runs; a missing queue or dead
// letter queue is ErrQueueNotFound. Update and Upsert validate alike.
func TestUpdateValidation(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})
	id := mustSend(t, c, "q", nil, SendOptions{})
	for _, tc := range []struct {
		name string
		data any
		opts UpdateOptions
	}{
		{"q", nil, UpdateOptions{}},
		{"q", nil, UpdateOptions{ID: id, SingletonKey: "k"}},
		{"q", nil, UpdateOptions{ID: id, Match: MatchAll}},
		{"q", nil, UpdateOptions{SingletonKey: "k", Match: "latest"}},
		{"q", nil, UpdateOptions{ID: "nope"}},
		{"bad name!", nil, UpdateOptions{ID: id}},
		{"q", func() {}, UpdateOptions{ID: id}},
		{"q", nil, UpdateOptions{ID: id, Priority: Ptr(1 << 40)}},
		{"q", nil, UpdateOptions{ID: id, StartAfter: Ptr(time.Second), StartAt: time.Now()}},
		{"q", nil, UpdateOptions{ID: id, Group: &Group{}}},
		{"q", nil, UpdateOptions{ID: id, DeadLetter: Ptr("bad name!")}},
		{"q", nil, UpdateOptions{ID: id, RetryLimit: Ptr(-1)}},
		{"q", nil, UpdateOptions{ID: id, RetryDelay: Ptr(-time.Second)}},
		{"q", nil, UpdateOptions{ID: id, RetryDelay: Ptr(1500 * time.Millisecond)}},
		{"q", nil, UpdateOptions{ID: id, RetryDelayMax: Ptr(time.Second)}},
		{"q", nil, UpdateOptions{ID: id, RetryBackoff: Ptr(false), RetryDelayMax: Ptr(time.Second)}},
		{"q", nil, UpdateOptions{ID: id, RetryBackoff: Ptr(true), RetryDelayMax: Ptr(time.Second), ClearRetryDelayMax: true}},
		{"q", nil, UpdateOptions{ID: id, ExpireIn: -time.Second}},
		{"q", nil, UpdateOptions{ID: id, ExpireIn: MaxExpireIn + time.Second}},
		{"q", nil, UpdateOptions{ID: id, Retention: -time.Second}},
		{"q", nil, UpdateOptions{ID: id, DeleteAfter: Ptr(-time.Second)}},
		{"q", nil, UpdateOptions{ID: id, Heartbeat: Ptr(5 * time.Second)}},
	} {
		if _, err := c.Update(bg, tc.name, tc.data, tc.opts); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("Update %s %+v: %v, want ErrInvalidArgument", tc.name, tc.opts, err)
		}
		if _, err := c.Upsert(bg, tc.name, tc.data, tc.opts); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("Upsert %s %+v: %v, want ErrInvalidArgument", tc.name, tc.opts, err)
		}
	}
	if _, err := c.Update(bg, "nope", nil, UpdateOptions{ID: id}); !errors.Is(err, ErrQueueNotFound) {
		t.Errorf("Update of a missing queue: %v", err)
	}
	if _, err := c.Update(bg, "q", nil, UpdateOptions{ID: id, DeadLetter: Ptr("nope")}); !errors.Is(err, ErrQueueNotFound) {
		t.Errorf("Update to a missing dead letter queue: %v", err)
	}
	if _, err := c.Upsert(bg, "q", nil, UpdateOptions{SingletonKey: "n", DeadLetter: Ptr("nope")}); !errors.Is(err, ErrQueueNotFound) {
		t.Errorf("Upsert to a missing dead letter queue: %v", err)
	}
	if j := mustGetJob(t, c, "q", id); j.DeadLetter != "" || countJobs(t, c, "q") != 1 {
		t.Errorf("a refused update left a change: %+v", j)
	}
}

// On a notify queue an update that leaves a job due now sends one NOTIFY, committed with the edit:
// pulling a deferred job forward, and (as in pg-boss) editing a job that was already due. Deferring
// a job sends none, and a queue without notify never does.
func TestUpdateNotify(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "loud", QueueOptions{Notify: true})
	mustCreate(t, c, "loud.own", QueueOptions{Notify: true, Partition: true})
	mustCreate(t, c, "quiet", QueueOptions{})
	wait := listenSchema(t, c)
	for _, q := range []string{"loud", "loud.own", "quiet"} {
		id := mustSend(t, c, q, nil, SendOptions{StartAfter: time.Hour})
		listenAll(wait, 200*time.Millisecond)

		mustUpdate(t, c, q, nil, UpdateOptions{ID: id, StartAfter: Ptr(2 * time.Hour)})
		if got := listenAll(wait, 200*time.Millisecond); len(got) != 0 {
			t.Errorf("%s: deferring notified %v", q, got)
		}
		mustUpdate(t, c, q, nil, UpdateOptions{ID: id, StartAfter: Ptr(time.Duration(0))})
		want := []string{q}
		if q == "quiet" {
			want = nil
		}
		if got := listenAll(wait, 300*time.Millisecond); !slices.Equal(got, want) {
			t.Errorf("%s: pulling forward notified %v, want %v", q, got, want)
		}
		mustUpdate(t, c, q, map[string]int{"v": 1}, UpdateOptions{ID: id})
		if got := listenAll(wait, 300*time.Millisecond); !slices.Equal(got, want) {
			t.Errorf("%s: editing a due job notified %v, want %v", q, got, want)
		}
	}

	// In a caller's transaction the NOTIFY goes out at commit, and never after a rollback.
	id := mustSend(t, c, "loud", nil, SendOptions{StartAfter: time.Hour})
	listenAll(wait, 200*time.Millisecond)
	rt, _ := c.runtime()
	for _, commit := range []bool{false, true} {
		tx, err := rt.pool.Begin(bg)
		if err != nil {
			t.Fatal(err)
		}
		if res, err := c.Update(bg, "loud", nil, UpdateOptions{DB: tx, ID: id, StartAfter: Ptr(time.Duration(0))}); err != nil || res.Updated != 1 {
			t.Fatalf("Update in a transaction: %+v %v", res, err)
		}
		if got := listenAll(wait, 200*time.Millisecond); len(got) != 0 {
			t.Errorf("an uncommitted update notified %v", got)
		}
		end := tx.Rollback
		if commit {
			end = tx.Commit
		}
		if err := end(bg); err != nil {
			t.Fatal(err)
		}
		var want []string
		if commit {
			want = []string{"loud"}
		}
		if got := listenAll(wait, 300*time.Millisecond); !slices.Equal(got, want) {
			t.Errorf("commit %v: notified %v, want %v", commit, got, want)
		}
	}
}

// An update that makes a deferred job due reaches a sleeping worker well within its 30s polling
// interval: on the same client through the local wake (LISTEN off), and from another client through
// NOTIFY. An update that defers a due job to 1s from now, on the same client, has it picked up when
// it is due, through the next-due hint, and not before.
func TestUpdateWakesWorkers(t *testing.T) {
	t.Parallel()
	for _, remote := range []bool{false, true} {
		t.Run(map[bool]string{false: "local", true: "notify"}[remote], func(t *testing.T) {
			t.Parallel()
			e := newWorkEnv(t, func(cfg *Config) { cfg.ListenNotify = Ptr(remote) })
			mustCreate(t, e.c, "q", QueueOptions{Notify: remote})
			mustCreate(t, e.c, "own", QueueOptions{Notify: remote, Partition: true})
			actor := e.c
			if remote {
				cfg := e.cfg
				cfg.ListenNotify = Ptr(false)
				actor = startClient(t, cfg)
				waitFor(t, 5*time.Second, "LISTEN", e.c.workers.listening.Load)
			}
			for _, q := range []string{"q", "own"} {
				id := mustSend(t, e.c, q, nil, SendOptions{StartAfter: time.Hour, SingletonKey: "k"})
				ch := handledAt(t, e.c, q, WorkOptions{})
				begin := time.Now()
				if res := mustUpdate(t, actor, q, nil, UpdateOptions{SingletonKey: "k", StartAfter: Ptr(time.Duration(0))}); res.Updated != 1 {
					t.Fatalf("Update: %+v", res)
				}
				pickedWithin(t, ch, begin, wakeLimit, "the job "+id+" pulled forward in "+q+" ("+t.Name()+")")
			}
		})
	}
	t.Run("deferred", func(t *testing.T) {
		t.Parallel()
		e := newWorkEnv(t, nil)
		mustCreate(t, e.c, "q", QueueOptions{})
		id := mustSend(t, e.c, "q", nil, SendOptions{StartAfter: time.Hour})
		ch := handledAt(t, e.c, "q", WorkOptions{})
		begin := time.Now()
		mustUpdate(t, e.c, "q", nil, UpdateOptions{ID: id, StartAfter: Ptr(time.Second)})
		if d := pickedWithin(t, ch, begin, time.Second+wakeLimit, "the job moved to 1s from now"); d < time.Second {
			t.Fatalf("picked up after %s, before it was due", d)
		}
	})
}
