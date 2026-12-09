package abay

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
)

type order struct {
	ID   int    `json:"id"`
	Item string `json:"item"`
}

// badOrder is a payload that does not decode into order: id is a string.
var badOrder = map[string]any{"id": "not a number"}

// wantDecodeOutput fails the test unless the job's output is a DecodeError.
func wantDecodeOutput(t *testing.T, j *Job) {
	t.Helper()
	var out struct{ Name, Message string }
	if err := json.Unmarshal(j.Output, &out); err != nil {
		t.Fatalf("job %s output %s: %v", j.ID, j.Output, err)
	}
	if out.Name != "DecodeError" || !strings.Contains(out.Message, "abay.order") {
		t.Fatalf("job %s output = %s, want a DecodeError naming abay.order", j.ID, j.Output)
	}
}

// Send stores T as JSON, and WorkJob hands it back decoded, with the job's context.
func TestTypedQueueSendWorkJob(t *testing.T) {
	c := jobsClient(t, QueueOptions{})
	q := NewTypedQueue[order](c, "q")
	if q.Name() != "q" || q.Client() != c {
		t.Fatalf("Name, Client = %q, %p", q.Name(), q.Client())
	}

	id, err := q.Send(bg, order{ID: 7, Item: "tea"}, SendOptions{})
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan *TypedJob[order], 1)
	_, err = q.WorkJob(bg, func(ctx context.Context, job *TypedJob[order]) error {
		if JobContext(ctx, job.Job) != ctx {
			t.Error("WorkJob's ctx is not the job's own context")
		}
		got <- job
		return SetOutput(ctx, map[string]int{"charged": job.Data.ID})
	}, WorkOptions{})
	if err != nil {
		t.Fatal(err)
	}
	job := <-got
	if job.ID != id || job.Data != (order{ID: 7, Item: "tea"}) {
		t.Fatalf("got job %s with %+v", job.ID, job.Data)
	}
	if string(job.Job.Data) != `{"id": 7, "item": "tea"}` {
		t.Fatalf("raw payload = %s", job.Job.Data)
	}
	waitFor(t, eventually, "the job to complete", func() bool {
		return mustGetJob(t, c, "q", id).State == JobCompleted
	})
	if out := string(mustGetJob(t, c, "q", id).Output); out != `{"charged": 7}` {
		t.Fatalf("output = %s", out)
	}

	if _, err := q.WorkJob(bg, nil, WorkOptions{}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("nil handler: %v", err)
	}
	if _, err := q.WorkJob(bg, func(context.Context, *TypedJob[order]) error { return nil }, WorkOptions{BatchSize: 2}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("BatchSize 2: %v", err)
	}
}

// A job whose payload does not decode is failed on its own; the rest of the batch reaches the
// handler and is completed, with no job_not_settled warning.
func TestTypedQueueWorkFailsUndecodableApart(t *testing.T) {
	env := newWorkEnv(t, nil)
	c := env.c
	mustCreate(t, c, "q", QueueOptions{RetryLimit: Ptr(0)})
	q := NewTypedQueue[order](c, "q")

	var good []string
	for i := 1; i <= 4; i++ {
		id, err := q.Send(bg, order{ID: i}, SendOptions{})
		if err != nil {
			t.Fatal(err)
		}
		good = append(good, id)
	}
	bad := mustSend(t, c, "q", badOrder, SendOptions{})

	var mu sync.Mutex
	var seen []int
	calls := 0
	_, err := q.Work(bg, func(ctx context.Context, jobs []*TypedJob[order]) error {
		mu.Lock()
		defer mu.Unlock()
		calls++
		for _, j := range jobs {
			seen = append(seen, j.Data.ID)
		}
		return nil
	}, WorkOptions{BatchSize: 10})
	if err != nil {
		t.Fatal(err)
	}

	waitFor(t, eventually, "every job to settle", func() bool {
		for _, id := range good {
			if mustGetJob(t, c, "q", id).State != JobCompleted {
				return false
			}
		}
		return mustGetJob(t, c, "q", bad).State == JobFailed
	})
	wantDecodeOutput(t, mustGetJob(t, c, "q", bad))
	mu.Lock()
	if calls != 1 || len(seen) != 4 {
		t.Fatalf("handler calls = %d, payloads seen = %v; want one call with the 4 good jobs", calls, seen)
	}
	mu.Unlock()
	if w := env.rec.warningsOf(WarningJobNotSettled); len(w) != 0 {
		t.Fatalf("job_not_settled warnings: %+v", w)
	}
}

// A batch with nothing that decodes never reaches the handler.
func TestTypedQueueWorkNothingDecodes(t *testing.T) {
	c := jobsClient(t, QueueOptions{RetryLimit: Ptr(0)})
	q := NewTypedQueue[order](c, "q")
	bad := mustSend(t, c, "q", badOrder, SendOptions{})

	called := make(chan struct{}, 1)
	if _, err := q.Work(bg, func(context.Context, []*TypedJob[order]) error {
		called <- struct{}{}
		return nil
	}, WorkOptions{}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, eventually, "the job to fail", func() bool {
		return mustGetJob(t, c, "q", bad).State == JobFailed
	})
	select {
	case <-called:
		t.Fatal("the handler ran with no decodable job")
	default:
	}
}

// Fetch fails an undecodable job at once, for good despite its retries, and returns the others
// still claimed.
func TestTypedQueueFetch(t *testing.T) {
	c := jobsClient(t, QueueOptions{RetryLimit: Ptr(3)})
	q := NewTypedQueue[order](c, "q")
	good, err := q.Send(bg, order{ID: 1, Item: "cup"}, SendOptions{})
	if err != nil {
		t.Fatal(err)
	}
	bad := mustSend(t, c, "q", badOrder, SendOptions{})

	jobs, err := q.Fetch(bg, FetchOptions{BatchSize: 5})
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != 1 || jobs[0].ID != good || jobs[0].Data.Item != "cup" {
		t.Fatalf("Fetch = %+v", jobs)
	}
	badJob := wantState(t, c, "q", bad, JobFailed)
	wantDecodeOutput(t, badJob)
	if badJob.RetryCount != 0 {
		t.Fatalf("bad job retry count = %d, want 0 (no retries)", badJob.RetryCount)
	}
	wantState(t, c, "q", good, JobActive)

	if _, err := c.Complete(bg, "q", []*Job{jobs[0].Job}, nil, CompleteOptions{}); err != nil {
		t.Fatal(err)
	}
	wantState(t, c, "q", good, JobCompleted)
}

// GetJob and FindJobs decode, and return a payload that does not decode on its job, with
// DecodeErr holding the job as read, rather than failing the read.
func TestTypedQueueRead(t *testing.T) {
	c := jobsClient(t, QueueOptions{})
	q := NewTypedQueue[order](c, "q")
	id, err := q.Send(bg, order{ID: 3, Item: "pot"}, SendOptions{})
	if err != nil {
		t.Fatal(err)
	}

	j, err := q.GetJob(bg, id, GetJobOptions{})
	if err != nil || j.Data.Item != "pot" || !j.HasMetadata || j.DecodeErr != nil {
		t.Fatalf("GetJob = %+v, %v", j, err)
	}
	if j, err := q.GetJob(bg, "00000000-0000-4000-8000-000000000000", GetJobOptions{}); j != nil || err != nil {
		t.Fatalf("GetJob of a missing job = %+v, %v", j, err)
	}
	found, err := q.FindJobs(bg, FindJobsOptions{Data: map[string]string{"item": "pot"}})
	if err != nil || len(found) != 1 || found[0].Data.ID != 3 {
		t.Fatalf("FindJobs = %+v, %v", found, err)
	}

	bad := mustSend(t, c, "q", badOrder, SendOptions{})
	j, err = q.GetJob(bg, bad, GetJobOptions{})
	if err != nil || j == nil || j.DecodeErr == nil {
		t.Fatalf("GetJob of a bad payload = %+v, %v", j, err)
	}
	de := j.DecodeErr
	if de.Job.ID != bad || de.Queue != "q" || de.Type != "abay.order" || j.Data != (order{}) {
		t.Fatalf("DecodeErr = %+v, Data = %+v", de, j.Data)
	}
	var typeErr *json.UnmarshalTypeError
	if !errors.As(de, &typeErr) {
		t.Fatalf("DecodeError does not unwrap to the json error: %v", de)
	}

	// Every job comes back, in order, the bad one marked.
	all, err := q.FindJobs(bg, FindJobsOptions{})
	if err != nil || len(all) != 2 || all[0].ID != id || all[0].DecodeErr != nil || all[1].ID != bad || all[1].DecodeErr == nil {
		t.Fatalf("FindJobs over a bad payload = %+v, %v", all, err)
	}
}

// A DecodeError stores its json cause, and reads as text without a job.
func TestDecodeErrorShape(t *testing.T) {
	de := &DecodeError{Queue: "q", Type: "abay.order", Err: errors.New("boom")}
	if !strings.Contains(de.Error(), "payload does not decode into abay.order: boom") {
		t.Fatalf("Error() = %q", de.Error())
	}
	b, err := json.Marshal(de)
	if err != nil {
		t.Fatal(err)
	}
	var out struct {
		Name  string
		Cause struct{ Message string }
	}
	if err := json.Unmarshal(b, &out); err != nil || out.Name != "DecodeError" || out.Cause.Message != "boom" {
		t.Fatalf("MarshalJSON = %s, %v", b, err)
	}
}

// Insert takes the payload from TypedInsert.Data and refuses one set on JobInsert.
func TestTypedQueueInsert(t *testing.T) {
	c := jobsClient(t, QueueOptions{})
	q := NewTypedQueue[order](c, "q")
	ids, err := q.Insert(bg, []TypedInsert[order]{
		{Data: order{ID: 1}},
		{Data: order{ID: 2}, JobInsert: JobInsert{Priority: 5}},
	}, InsertOptions{})
	if err != nil || len(ids) != 2 {
		t.Fatalf("Insert = %v, %v", ids, err)
	}
	jobs, err := q.Fetch(bg, FetchOptions{})
	if err != nil || len(jobs) != 1 || jobs[0].Data.ID != 2 {
		t.Fatalf("the priority job did not come first: %+v, %v", jobs, err)
	}

	_, err = q.Insert(bg, []TypedInsert[order]{{JobInsert: JobInsert{Data: badOrder}}}, InsertOptions{})
	if !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("Insert with JobInsert.Data: %v", err)
	}
}

// A nil pointer payload is no payload, as nil is for Client.Send, and decodes as nil.
func TestTypedQueueNilPayload(t *testing.T) {
	c := jobsClient(t, QueueOptions{})
	q := NewTypedQueue[*order](c, "q")
	id, err := q.Send(bg, nil, SendOptions{})
	if err != nil {
		t.Fatal(err)
	}
	j, err := q.GetJob(bg, id, GetJobOptions{})
	if err != nil || j.Job.Data != nil || j.Data != nil {
		t.Fatalf("GetJob = %+v (raw %q), %v", j, j.Job.Data, err)
	}
}

// Update with nil keeps the payload, and with a value replaces it whole.
func TestTypedQueueUpdate(t *testing.T) {
	c := jobsClient(t, QueueOptions{})
	q := NewTypedQueue[order](c, "q")
	id, err := q.Send(bg, order{ID: 1, Item: "cup"}, SendOptions{})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := q.Update(bg, nil, UpdateOptions{ID: id, Priority: Ptr(3)}); err != nil {
		t.Fatal(err)
	}
	j, err := q.GetJob(bg, id, GetJobOptions{})
	if err != nil || j.Data.Item != "cup" || j.Priority != 3 {
		t.Fatalf("after Update(nil) = %+v, %v", j, err)
	}

	// A key T does not have, written by another client, must be gone after a replace.
	if _, err := c.Update(bg, "q", map[string]any{"id": 1, "item": "cup", "extra": true}, UpdateOptions{ID: id}); err != nil {
		t.Fatal(err)
	}
	if _, err := q.Update(bg, &order{ID: 1, Item: "mug"}, UpdateOptions{ID: id}); err != nil {
		t.Fatal(err)
	}
	if j, err = q.GetJob(bg, id, GetJobOptions{}); err != nil || string(j.Job.Data) != `{"id": 1, "item": "mug"}` {
		t.Fatalf("after Update(&order): raw %s, %v; want the payload replaced whole", j.Job.Data, err)
	}
}

// A payload that does not decode fails for good in a worker, whatever retries are left: it goes to
// the dead letter queue at once, and FindJobs on the queue still works afterwards.
func TestTypedQueueDecodeFailsForGood(t *testing.T) {
	c, _ := startNew(t)
	mustCreate(t, c, "q.dead", QueueOptions{})
	mustCreate(t, c, "q", QueueOptions{RetryLimit: Ptr(5), DeadLetter: "q.dead"})
	q := NewTypedQueue[order](c, "q")
	bad := mustSend(t, c, "q", badOrder, SendOptions{})
	good, err := q.Send(bg, order{ID: 1}, SendOptions{})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := q.WorkJob(bg, func(context.Context, *TypedJob[order]) error { return nil }, WorkOptions{}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, eventually, "both jobs to settle", func() bool {
		return mustGetJob(t, c, "q", bad).State == JobFailed && mustGetJob(t, c, "q", good).State == JobCompleted
	})
	j := mustGetJob(t, c, "q", bad)
	wantDecodeOutput(t, j)
	if j.RetryCount != 0 {
		t.Fatalf("bad job retry count = %d, want 0 (no retries)", j.RetryCount)
	}
	dead := mustFetch(t, c, "q.dead", FetchOptions{IncludeMetadata: true})
	if len(dead) != 1 || dead[0].SourceID != bad || string(dead[0].Data) != `{"id": "not a number"}` {
		t.Fatalf("dead letter queue = %+v", dead)
	}

	all, err := q.FindJobs(bg, FindJobsOptions{})
	if err != nil || len(all) != 2 {
		t.Fatalf("FindJobs after a failed bad job = %d jobs, %v", len(all), err)
	}
}

// Fetch with a caller's transaction fails the bad job inside it: it commits, or rolls back, with
// the claim.
func TestTypedQueueFetchInTx(t *testing.T) {
	c := jobsClient(t, QueueOptions{RetryLimit: Ptr(2)})
	q := NewTypedQueue[order](c, "q")
	bad := mustSend(t, c, "q", badOrder, SendOptions{})
	rt, err := c.runtime()
	if err != nil {
		t.Fatal(err)
	}

	tx, err := rt.pool.Begin(bg)
	if err != nil {
		t.Fatal(err)
	}
	jobs, err := q.Fetch(bg, FetchOptions{DB: tx})
	if err != nil || len(jobs) != 0 {
		t.Fatalf("Fetch in tx = %+v, %v", jobs, err)
	}
	if err := tx.Rollback(bg); err != nil {
		t.Fatal(err)
	}
	wantState(t, c, "q", bad, JobCreated)

	tx, err = rt.pool.Begin(bg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := q.Fetch(bg, FetchOptions{DB: tx}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(bg); err != nil {
		t.Fatal(err)
	}
	wantDecodeOutput(t, wantState(t, c, "q", bad, JobFailed))
}
