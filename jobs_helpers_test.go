package abay

import (
	"context"
	"testing"
	"time"
)

var bg = context.Background()

// jobsClient starts a client on a fresh schema and creates queue "q" with opts.
func jobsClient(t *testing.T, opts QueueOptions) *Client {
	t.Helper()
	c, _ := startNew(t)
	mustCreate(t, c, "q", opts)
	return c
}

func mustSend(t *testing.T, c *Client, name string, data any, opts SendOptions) string {
	t.Helper()
	id, err := c.Send(bg, name, data, opts)
	if err != nil {
		t.Fatalf("Send %s: %v", name, err)
	}
	if id == "" {
		t.Fatalf("Send %s: job was not inserted", name)
	}
	return id
}

// mustNotSend sends a job the queue must refuse.
func mustNotSend(t *testing.T, c *Client, name string, data any, opts SendOptions) {
	t.Helper()
	id, err := c.Send(bg, name, data, opts)
	if err != nil {
		t.Fatalf("Send %s: %v", name, err)
	}
	if id != "" {
		t.Fatalf("Send %s: got id %s, want the job refused", name, id)
	}
}

func mustFetch(t *testing.T, c *Client, name string, opts FetchOptions) []*Job {
	t.Helper()
	jobs, err := c.Fetch(bg, name, opts)
	if err != nil {
		t.Fatalf("Fetch %s: %v", name, err)
	}
	return jobs
}

// fetchOne fetches one job and fails the test unless it is want ("" accepts any job).
func fetchOne(t *testing.T, c *Client, name, want string) *Job {
	t.Helper()
	jobs := mustFetch(t, c, name, FetchOptions{})
	if len(jobs) != 1 {
		t.Fatalf("Fetch %s: got %d jobs, want 1", name, len(jobs))
	}
	if want != "" && jobs[0].ID != want {
		t.Fatalf("Fetch %s: got job %s, want %s", name, jobs[0].ID, want)
	}
	return jobs[0]
}

func fetchNone(t *testing.T, c *Client, name string, opts FetchOptions) {
	t.Helper()
	if jobs := mustFetch(t, c, name, opts); len(jobs) != 0 {
		t.Fatalf("Fetch %s: got %d jobs (%s first), want none", name, len(jobs), jobs[0].ID)
	}
}

func mustGetJob(t *testing.T, c *Client, name, id string) *Job {
	t.Helper()
	j, err := c.GetJob(bg, name, id, GetJobOptions{})
	if err != nil {
		t.Fatalf("GetJob %s: %v", id, err)
	}
	if j == nil {
		t.Fatalf("GetJob %s: not found", id)
	}
	return j
}

func wantState(t *testing.T, c *Client, name, id string, state JobState) *Job {
	t.Helper()
	j := mustGetJob(t, c, name, id)
	if j.State != state {
		t.Fatalf("job %s: state %s, want %s", id, j.State, state)
	}
	return j
}

// execSQL runs a statement on the client's pool.
func execSQL(t *testing.T, c *Client, sql string, args ...any) {
	t.Helper()
	rt, err := c.runtime()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rt.pool.Exec(bg, sql, args...); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

// dbNow reads job_now() on the client's pool.
func dbNow(t *testing.T, c *Client) time.Time {
	t.Helper()
	rt, err := c.runtime()
	if err != nil {
		t.Fatal(err)
	}
	var now time.Time
	if err := rt.pool.QueryRow(bg, `SELECT `+c.Schema()+`.job_now()`).Scan(&now); err != nil {
		t.Fatal(err)
	}
	return now
}

func jobIDs(jobs []*Job) []string {
	out := make([]string, len(jobs))
	for i, j := range jobs {
		out[i] = j.ID
	}
	return out
}

func contextWithTimeout(d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(bg, d)
}
