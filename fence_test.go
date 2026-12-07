package abay

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
)

// staleAndNewer sends a job and claims it twice: stale is the first attempt's Job, failed by id
// behind its worker's back, and newer the second attempt's (RetryCount 1), now active.
func staleAndNewer(t *testing.T, c *Client) (stale, newer *Job) {
	t.Helper()
	id := mustSend(t, c, "q", nil, SendOptions{})
	stale = fetchOne(t, c, "q", id)
	if _, err := c.FailByID(bg, "q", []string{id}, nil, SettleOptions{}); err != nil {
		t.Fatal(err)
	}
	newer = fetchOne(t, c, "q", id)
	if newer.RetryCount != 1 || stale.RetryCount != 0 {
		t.Fatalf("attempts %d and %d, want 0 and 1", stale.RetryCount, newer.RetryCount)
	}
	return stale, newer
}

func wantNotSettled(t *testing.T, op string, res SettleResult, err error, missing ...string) {
	t.Helper()
	var ns *NotSettledError
	if !errors.Is(err, ErrNotSettled) || !errors.As(err, &ns) {
		t.Fatalf("%s: err %v, want ErrNotSettled", op, err)
	}
	if !slices.Equal(ns.Missing, missing) || ns.Affected != res.Affected || ns.Requested != res.Requested || ns.Queue != "q" {
		t.Fatalf("%s: NotSettledError %+v with result %+v, want missing %v", op, ns, res, missing)
	}
}

// A worker whose attempt was failed and claimed again elsewhere cannot settle the newer attempt:
// every fenced call affects nothing and reports ErrNotSettled.
func TestAttemptFenceStaleWorker(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{RetryLimit: Ptr(5), Heartbeat: 30 * time.Second})
	stale, newer := staleAndNewer(t, c)
	id := stale.ID
	execSQL(t, c, `UPDATE `+c.Schema()+`.job SET heartbeat_on = heartbeat_on - interval '10 seconds' WHERE id = $1`, id)
	before := mustGetJob(t, c, "q", id)

	calls := map[string]func() (SettleResult, error){
		"Complete": func() (SettleResult, error) {
			return c.Complete(bg, "q", []*Job{stale}, map[string]int{"x": 1}, CompleteOptions{})
		},
		"Fail":      func() (SettleResult, error) { return c.Fail(bg, "q", []*Job{stale}, nil, SettleOptions{}) },
		"Cancel":    func() (SettleResult, error) { return c.Cancel(bg, "q", []*Job{stale}, SettleOptions{}) },
		"Touch":     func() (SettleResult, error) { return c.Touch(bg, "q", []*Job{stale}, SettleOptions{}) },
		"DeleteJob": func() (SettleResult, error) { return c.DeleteJob(bg, "q", []*Job{stale}, SettleOptions{}) },
	}
	for op, call := range calls {
		res, err := call()
		if res.Requested != 1 || res.Affected != 0 || len(res.Settled) != 0 {
			t.Fatalf("stale %s = %+v", op, res)
		}
		wantNotSettled(t, op, res, err, id)
	}
	after := wantState(t, c, "q", id, JobActive)
	if after.RetryCount != 1 || !after.HeartbeatOn.Equal(*before.HeartbeatOn) || after.Output != nil {
		t.Fatalf("newer attempt changed: retry %d heartbeat %v -> %v output %s",
			after.RetryCount, before.HeartbeatOn, after.HeartbeatOn, after.Output)
	}

	// Other spellings of the id are canonicalised, so they are fenced the same way.
	for _, spelling := range []string{strings.ToUpper(id), "{" + id + "}", strings.ReplaceAll(id, "-", "")} {
		res, err := c.Touch(bg, "q", []*Job{{ID: spelling, RetryCount: 0}}, SettleOptions{})
		wantNotSettled(t, "Touch "+spelling, res, err, id)
		if res, err := c.Touch(bg, "q", []*Job{{ID: spelling, RetryCount: 1}}, SettleOptions{}); err != nil || res.Affected != 1 {
			t.Fatalf("Touch of the current attempt spelled %s = %+v, %v", spelling, res, err)
		}
	}

	// A batch with the current attempt and a stale one settles the current one and names the other.
	other, otherNewer := staleAndNewer(t, c)
	res, err := c.Complete(bg, "q", []*Job{newer, other}, nil, CompleteOptions{})
	if res.Requested != 2 || res.Affected != 1 || !slices.Equal(res.Settled, []string{id}) {
		t.Fatalf("mixed Complete = %+v", res)
	}
	wantNotSettled(t, "mixed Complete", res, err, other.ID)
	wantState(t, c, "q", id, JobCompleted)

	// The unfenced call settles whichever attempt is current.
	if res, err := c.CompleteByID(bg, "q", []string{otherNewer.ID}, nil, CompleteOptions{}); err != nil || res.Affected != 1 {
		t.Fatalf("CompleteByID = %+v, %v", res, err)
	}
	wantState(t, c, "q", other.ID, JobCompleted)
}

// ErrNotSettled in a caller's transaction is only an error value: the transaction stays usable,
// and rolling it back undoes the rest of its work.
func TestNotSettledInCallerTx(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{RetryLimit: Ptr(5)})
	stale, newer := staleAndNewer(t, c)
	rt, err := c.runtime()
	if err != nil {
		t.Fatal(err)
	}

	tx, err := rt.pool.Begin(bg)
	if err != nil {
		t.Fatal(err)
	}
	sent, err := c.Send(bg, "q", nil, SendOptions{DB: tx})
	if err != nil || sent == "" {
		t.Fatalf("Send in tx = %q, %v", sent, err)
	}
	res, err := c.Complete(bg, "q", []*Job{stale}, nil, CompleteOptions{DB: tx})
	wantNotSettled(t, "Complete in tx", res, err, stale.ID)
	if res, err := c.Fail(bg, "q", []*Job{newer}, nil, SettleOptions{DB: tx}); err != nil || res.Affected != 1 {
		t.Fatalf("Fail in tx after ErrNotSettled = %+v, %v", res, err)
	}
	if err := tx.Rollback(bg); err != nil {
		t.Fatal(err)
	}
	if j, err := c.GetJob(bg, "q", sent, GetJobOptions{}); err != nil || j != nil {
		t.Fatalf("rolled-back send still there: %v, %v", j, err)
	}
	if j := wantState(t, c, "q", newer.ID, JobActive); j.RetryCount != 1 {
		t.Fatalf("rolled-back fail left RetryCount %d", j.RetryCount)
	}
}

// Fetch and settle in a caller's transaction take effect with it: rolled back, the claim is
// undone; committed, the job is completed.
func TestSettleInCallerTx(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})
	id := mustSend(t, c, "q", nil, SendOptions{})
	rt, err := c.runtime()
	if err != nil {
		t.Fatal(err)
	}

	tx, err := rt.pool.Begin(bg)
	if err != nil {
		t.Fatal(err)
	}
	jobs, err := c.Fetch(bg, "q", FetchOptions{DB: tx})
	if err != nil || len(jobs) != 1 {
		t.Fatalf("Fetch in tx = %v, %v", jobs, err)
	}
	if _, err := c.Complete(bg, "q", jobs, nil, CompleteOptions{DB: tx}); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(bg); err != nil {
		t.Fatal(err)
	}
	wantState(t, c, "q", id, JobCreated)

	tx, err = rt.pool.Begin(bg)
	if err != nil {
		t.Fatal(err)
	}
	jobs, err = c.Fetch(bg, "q", FetchOptions{DB: tx})
	if err != nil || len(jobs) != 1 {
		t.Fatalf("Fetch in tx = %v, %v", jobs, err)
	}
	if _, err := c.Complete(bg, "q", jobs, map[string]bool{"done": true}, CompleteOptions{DB: tx}); err != nil {
		t.Fatal(err)
	}
	// Not visible outside the transaction until it commits.
	wantState(t, c, "q", id, JobCreated)
	if err := tx.Commit(bg); err != nil {
		t.Fatal(err)
	}
	if j := wantState(t, c, "q", id, JobCompleted); string(j.Output) != `{"done": true}` {
		t.Fatalf("output %s", j.Output)
	}
}
