package abay

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dagimg-dot/abay/internal/testdb"
)

// flowClient starts a client whose resolver runs only when a test calls ResolveFlow, with shared
// queues s1 and s2 and a partitioned queue p1.
func flowClient(t *testing.T) *Client {
	t.Helper()
	c, _ := startNew(t)
	mustCreate(t, c, "s1", QueueOptions{})
	mustCreate(t, c, "s2", QueueOptions{})
	mustCreate(t, c, "p1", QueueOptions{Partition: true})
	return c
}

func mustFlow(t *testing.T, c *Client, jobs []FlowJob) map[string]string {
	t.Helper()
	ids, err := c.Flow(bg, jobs, FlowOptions{})
	if err != nil {
		t.Fatalf("Flow: %v", err)
	}
	if len(ids) != len(jobs) {
		t.Fatalf("Flow returned %d ids for %d jobs", len(ids), len(jobs))
	}
	return ids
}

func mustResolve(t *testing.T, c *Client, want int) {
	t.Helper()
	n, err := c.ResolveFlow(bg)
	if err != nil {
		t.Fatalf("ResolveFlow: %v", err)
	}
	if n != want {
		t.Fatalf("ResolveFlow passed on %d parents, want %d", n, want)
	}
}

// fetchIDs fetches up to 10 jobs of a queue and returns their ids, sorted.
func fetchIDs(t *testing.T, c *Client, queue string) []string {
	t.Helper()
	ids := jobIDs(mustFetch(t, c, queue, FetchOptions{BatchSize: 10}))
	slices.Sort(ids)
	return ids
}

func mustComplete(t *testing.T, c *Client, queue string, ids ...string) {
	t.Helper()
	res, err := c.CompleteByID(bg, queue, ids, nil, CompleteOptions{})
	if err != nil || res.Affected != len(ids) {
		t.Fatalf("CompleteByID %s %v = %+v, %v", queue, ids, res, err)
	}
}

// flowCounts are the flow columns of a job.
type flowCounts struct {
	blocked, blocking bool
	pending           int
}

func flowState(t *testing.T, c *Client, queue, id string) flowCounts {
	t.Helper()
	j := mustGetJob(t, c, queue, id)
	return flowCounts{j.Blocked, j.Blocking, j.PendingDependencies}
}

func countDeps(t *testing.T, c *Client) int {
	t.Helper()
	return queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.job_dependency`)
}

// pg-boss flowTest: a diamond and a chain over shared and partitioned queues. Children are created
// blocked with one pending count per parent, parents blocking. No fetch returns a child before all
// its parents have completed and a resolver pass has passed them on; a child with one parent left
// stays blocked.
func TestFlowDiamondAndChain(t *testing.T) {
	t.Parallel()
	c := flowClient(t)
	ids := mustFlow(t, c, []FlowJob{
		{Key: "d", Queue: "s1", DependsOn: []string{"b", "c", "b"}},
		{Key: "a", Queue: "s1", Data: map[string]int{"n": 1}},
		{Key: "b", Queue: "p1", DependsOn: []string{"a"}},
		{Key: "c", Queue: "s2", DependsOn: []string{"a"}},
		{Key: "e", Queue: "p1"},
		{Key: "f", Queue: "s2", DependsOn: []string{"e"}},
		{Key: "g", Queue: "p1", DependsOn: []string{"f"}},
	})
	for key, want := range map[string]flowCounts{
		"a": {blocking: true}, "b": {blocked: true, blocking: true, pending: 1}, "c": {blocked: true, blocking: true, pending: 1},
		"d": {blocked: true, pending: 2}, "e": {blocking: true}, "f": {blocked: true, blocking: true, pending: 1},
		"g": {blocked: true, pending: 1},
	} {
		queue := map[string]string{"a": "s1", "b": "p1", "c": "s2", "d": "s1", "e": "p1", "f": "s2", "g": "p1"}[key]
		if got := flowState(t, c, queue, ids[key]); got != want {
			t.Errorf("job %s: %+v, want %+v", key, got, want)
		}
	}
	if n := countDeps(t, c); n != 6 {
		t.Fatalf("%d dependency rows, want 6", n)
	}

	if got := fetchIDs(t, c, "s1"); !slices.Equal(got, sorted(ids["a"])) {
		t.Fatalf("s1 fetched %v, want a", got)
	}
	if got := fetchIDs(t, c, "p1"); !slices.Equal(got, sorted(ids["e"])) {
		t.Fatalf("p1 fetched %v, want e", got)
	}
	fetchNone(t, c, "s2", FetchOptions{BatchSize: 10})
	mustResolve(t, c, 0)

	mustComplete(t, c, "s1", ids["a"])
	mustComplete(t, c, "p1", ids["e"])
	// Completing does not release; the resolver does.
	fetchNone(t, c, "s2", FetchOptions{BatchSize: 10})
	fetchNone(t, c, "p1", FetchOptions{BatchSize: 10})
	mustResolve(t, c, 2)
	if got := fetchIDs(t, c, "p1"); !slices.Equal(got, sorted(ids["b"])) {
		t.Fatalf("p1 fetched %v, want b", got)
	}
	if got := fetchIDs(t, c, "s2"); !slices.Equal(got, sorted(ids["c"], ids["f"])) {
		t.Fatalf("s2 fetched %v, want c and f", got)
	}

	mustComplete(t, c, "p1", ids["b"])
	mustResolve(t, c, 1)
	if got := flowState(t, c, "s1", ids["d"]); got != (flowCounts{blocked: true, pending: 1}) {
		t.Fatalf("d after one parent: %+v", got)
	}
	fetchNone(t, c, "s1", FetchOptions{BatchSize: 10})
	mustComplete(t, c, "s2", ids["c"], ids["f"])
	mustResolve(t, c, 2)
	if got := fetchIDs(t, c, "s1"); !slices.Equal(got, sorted(ids["d"])) {
		t.Fatalf("s1 fetched %v, want d", got)
	}
	if got := fetchIDs(t, c, "p1"); !slices.Equal(got, sorted(ids["g"])) {
		t.Fatalf("p1 fetched %v, want g", got)
	}
	// A released child's start time moved up to its release.
	if j := mustGetJob(t, c, "s1", ids["d"]); j.StartAfter.Before(mustGetJob(t, c, "s2", ids["c"]).CompletedOn.Add(-time.Second)) {
		t.Fatalf("d's start %v is before its last parent completed", j.StartAfter)
	}
	mustComplete(t, c, "s1", ids["d"])
	mustComplete(t, c, "p1", ids["g"])
	mustResolve(t, c, 0)
}

// A child deferred past its release keeps its own start time.
func TestFlowChildStartAfter(t *testing.T) {
	t.Parallel()
	c := flowClient(t)
	ids := mustFlow(t, c, []FlowJob{
		{Key: "a", Queue: "s1"},
		{Key: "b", Queue: "s2", DependsOn: []string{"a"}, StartAfter: time.Hour},
	})
	before := mustGetJob(t, c, "s2", ids["b"]).StartAfter
	fetchOne(t, c, "s1", ids["a"])
	mustComplete(t, c, "s1", ids["a"])
	mustResolve(t, c, 1)
	j := mustGetJob(t, c, "s2", ids["b"])
	if j.Blocked || !j.StartAfter.Equal(before) {
		t.Fatalf("b: blocked %v, start %v, want unblocked at %v", j.Blocked, j.StartAfter, before)
	}
	fetchNone(t, c, "s2", FetchOptions{})
}

// pg-boss attorney.ts validateFlowJobs, with abay's existing parents: every invalid flow is
// ErrInvalidArgument and creates nothing.
func TestFlowValidation(t *testing.T) {
	t.Parallel()
	c := flowClient(t)
	mustCreate(t, c, "fifo", QueueOptions{Policy: PolicyKeyStrictFIFO})
	missing := "00000000-0000-4000-8000-000000000001"
	cases := map[string]struct {
		jobs []FlowJob
		msg  string
	}{
		"empty":          {nil, "at least one job"},
		"no dependency":  {[]FlowJob{{Key: "a", Queue: "s1"}, {Key: "b", Queue: "s1"}}, "at least one job with DependsOn"},
		"empty key":      {[]FlowJob{{Queue: "s1"}, {Key: "b", Queue: "s1", DependsOn: []string{"a"}}}, "non-empty Key"},
		"duplicate key":  {[]FlowJob{{Key: "a", Queue: "s1"}, {Key: "a", Queue: "s2", DependsOn: []string{"a"}}}, `duplicate Key "a"`},
		"empty queue":    {[]FlowJob{{Key: "a"}, {Key: "b", Queue: "s1", DependsOn: []string{"a"}}}, "non-empty Queue"},
		"bad queue":      {[]FlowJob{{Key: "a", Queue: "no spaces"}, {Key: "b", Queue: "s1", DependsOn: []string{"a"}}}, "queue name"},
		"unknown ref":    {[]FlowJob{{Key: "a", Queue: "s1"}, {Key: "b", Queue: "s1", DependsOn: []string{"x"}}}, `depends on "x", which is not in the flow`},
		"empty ref":      {[]FlowJob{{Key: "a", Queue: "s1"}, {Key: "b", Queue: "s1", DependsOn: []string{""}}}, "must be non-empty"},
		"self":           {[]FlowJob{{Key: "a", Queue: "s1"}, {Key: "b", Queue: "s1", DependsOn: []string{"b"}}}, "cannot depend on itself"},
		"cycle":          {[]FlowJob{{Key: "a", Queue: "s1", DependsOn: []string{"c"}}, {Key: "b", Queue: "s1", DependsOn: []string{"a"}}, {Key: "c", Queue: "s1", DependsOn: []string{"b"}}, {Key: "d", Queue: "s1", DependsOn: []string{"a"}}}, "cycle: a -> b -> c -> a"},
		"bad option":     {[]FlowJob{{Key: "a", Queue: "s1", Heartbeat: time.Second}, {Key: "b", Queue: "s1", DependsOn: []string{"a"}}}, "Heartbeat"},
		"bad data":       {[]FlowJob{{Key: "a", Queue: "s1", Data: make(chan int)}, {Key: "b", Queue: "s1", DependsOn: []string{"a"}}}, "marshal"},
		"bad parent id":  {[]FlowJob{{Key: "a", Queue: "s1", DependsOnJobs: []JobRef{{Queue: "s1", ID: "nope"}}}}, "not a uuid"},
		"bad parent q":   {[]FlowJob{{Key: "a", Queue: "s1", DependsOnJobs: []JobRef{{Queue: "", ID: missing}}}}, "DependsOnJobs"},
		"missing parent": {[]FlowJob{{Key: "a", Queue: "s1", DependsOnJobs: []JobRef{{Queue: "s2", ID: missing}}}}, "parent job " + missing + " in queue s2 does not exist"},
		"strict fifo":    {[]FlowJob{{Key: "a", Queue: "s1"}, {Key: "b", Queue: "fifo", DependsOn: []string{"a"}}}, "singletonKey"},
		"same id":        {[]FlowJob{{Key: "a", Queue: "s1", ID: missing}, {Key: "b", Queue: "s1", ID: missing, DependsOn: []string{"a"}}}, "same ID"},
	}
	for name, tc := range cases {
		_, err := c.Flow(bg, tc.jobs, FlowOptions{})
		if !errors.Is(err, ErrInvalidArgument) || !strings.Contains(err.Error(), tc.msg) {
			t.Errorf("%s: got %v, want ErrInvalidArgument with %q", name, err, tc.msg)
		}
	}
	if _, err := c.Flow(bg, []FlowJob{{Key: "a", Queue: "s1"}, {Key: "b", Queue: "nope", DependsOn: []string{"a"}}}, FlowOptions{}); !errors.Is(err, ErrQueueNotFound) {
		t.Errorf("unknown queue: %v", err)
	}
	if n := queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.job`); n != 0 {
		t.Fatalf("invalid flows created %d jobs", n)
	}
	if n := countDeps(t, c); n != 0 {
		t.Fatalf("invalid flows created %d dependency rows", n)
	}
}

// A job the queue refuses aborts the whole flow: ErrFlowRefused, nothing created (pg-boss's
// division-by-zero guard in insertFlowJobs). In a caller's transaction the refusal rolls back only
// the flow's savepoint, so the transaction stays usable.
func TestFlowRefused(t *testing.T) {
	t.Parallel()
	c := flowClient(t)
	mustCreate(t, c, "short", QueueOptions{Policy: PolicyShort})
	kept := mustSend(t, c, "short", nil, SendOptions{SingletonKey: "k"})
	jobs := []FlowJob{
		{Key: "a", Queue: "s1"},
		{Key: "b", Queue: "short", SingletonKey: "k", DependsOn: []string{"a"}},
	}
	if _, err := c.Flow(bg, jobs, FlowOptions{}); !errors.Is(err, ErrFlowRefused) {
		t.Fatalf("Flow into a taken short slot: %v", err)
	}
	if n := queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.job`); n != 1 || countDeps(t, c) != 0 {
		t.Fatalf("refused flow left %d jobs and %d dependency rows", n, countDeps(t, c))
	}

	rt, _ := c.runtime()
	tx, err := rt.pool.Begin(bg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(bg) }()
	if _, err := c.Flow(bg, jobs, FlowOptions{DB: tx}); !errors.Is(err, ErrFlowRefused) {
		t.Fatalf("Flow in a transaction: %v", err)
	}
	id, err := c.Send(bg, "s2", nil, SendOptions{DB: tx})
	if err != nil || id == "" {
		t.Fatalf("Send after the refused flow in the same transaction = %q, %v", id, err)
	}
	if err := tx.Commit(bg); err != nil {
		t.Fatal(err)
	}
	if n := queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.job`); n != 2 {
		t.Fatalf("%d jobs, want the short job and the send", n)
	}
	wantState(t, c, "short", kept, JobCreated)
}

// A flow in a caller's transaction exists only once it commits: a rollback leaves no job and no
// dependency row.
func TestFlowCallerTransaction(t *testing.T) {
	t.Parallel()
	c := flowClient(t)
	rt, _ := c.runtime()
	jobs := []FlowJob{{Key: "a", Queue: "s1"}, {Key: "b", Queue: "p1", DependsOn: []string{"a"}}}
	for _, commit := range []bool{false, true} {
		err := pgx.BeginFunc(bg, rt.pool, func(tx pgx.Tx) error {
			if _, err := c.Flow(bg, jobs, FlowOptions{DB: tx}); err != nil {
				return err
			}
			if !commit {
				return errRollback
			}
			return nil
		})
		if err != nil && !errors.Is(err, errRollback) {
			t.Fatal(err)
		}
		want := 0
		if commit {
			want = 2
		}
		if n := queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.job`); n != want {
			t.Fatalf("commit %v: %d jobs, want %d", commit, n, want)
		}
		if n := countDeps(t, c); n != want/2 {
			t.Fatalf("commit %v: %d dependency rows, want %d", commit, n, want/2)
		}
	}
}

var errRollback = errors.New("roll back")

// abay addition: DependsOnJobs names existing jobs. One not yet completed becomes blocking and
// holds the child back; one already completed and passed on counts as done; a flow of one job is
// enough when it has an existing parent.
func TestFlowExistingParents(t *testing.T) {
	t.Parallel()
	c := flowClient(t)
	waiting := mustSend(t, c, "s1", nil, SendOptions{})
	done := mustSend(t, c, "s2", nil, SendOptions{})
	fetchOne(t, c, "s2", done)
	mustComplete(t, c, "s2", done)

	ids := mustFlow(t, c, []FlowJob{
		{Key: "x", Queue: "p1", DependsOnJobs: []JobRef{{Queue: "s1", ID: waiting}, {Queue: "s2", ID: strings.ToUpper(done)}}},
	})
	if got := flowState(t, c, "p1", ids["x"]); got != (flowCounts{blocked: true, pending: 1}) {
		t.Fatalf("x: %+v, want blocked on one parent", got)
	}
	if got := flowState(t, c, "s1", waiting); !got.blocking {
		t.Fatal("the waiting parent is not blocking")
	}
	if got := flowState(t, c, "s2", done); got.blocking {
		t.Fatal("the completed parent was marked blocking")
	}
	deps, err := c.GetDependencies(bg, "p1", ids["x"], DependencyOptions{})
	if err != nil || len(deps) != 2 {
		t.Fatalf("GetDependencies = %v, %v", deps, err)
	}

	ids2 := mustFlow(t, c, []FlowJob{{Key: "y", Queue: "p1", DependsOnJobs: []JobRef{{Queue: "s2", ID: done}}}})
	if got := flowState(t, c, "p1", ids2["y"]); got != (flowCounts{}) {
		t.Fatalf("y on a completed parent: %+v, want free", got)
	}
	if got := fetchIDs(t, c, "p1"); !slices.Equal(got, sorted(ids2["y"])) {
		t.Fatalf("p1 fetched %v, want y", got)
	}

	fetchOne(t, c, "s1", waiting)
	mustComplete(t, c, "s1", waiting)
	mustResolve(t, c, 1)
	if got := fetchIDs(t, c, "p1"); !slices.Equal(got, sorted(ids["x"])) {
		t.Fatalf("p1 fetched %v, want x", got)
	}
}

// pg-boss flowTest: a parent that fails or is cancelled never releases its children; one retried,
// resumed or retried after a failure keeps blocking and releases them once it completes. A deleted
// parent leaves its child blocked. A child completed by hand with IncludeQueued is unblocked, and
// an Update leaves a blocked child blocked.
func TestFlowParentOutcomes(t *testing.T) {
	t.Parallel()
	c := flowClient(t)
	mustCreate(t, c, "once", QueueOptions{RetryLimit: Ptr(0)})
	mustCreate(t, c, "twice", QueueOptions{RetryLimit: Ptr(1)})
	ids := mustFlow(t, c, []FlowJob{
		{Key: "failed", Queue: "once"}, {Key: "c1", Queue: "s2", DependsOn: []string{"failed"}},
		{Key: "cancelled", Queue: "s1"}, {Key: "c2", Queue: "s2", DependsOn: []string{"cancelled"}},
		{Key: "deleted", Queue: "p1"}, {Key: "c3", Queue: "s2", DependsOn: []string{"deleted"}},
		{Key: "retried", Queue: "twice"}, {Key: "c4", Queue: "s2", DependsOn: []string{"retried"}},
		{Key: "c5", Queue: "s2", DependsOn: []string{"retried"}},
	})
	fetchOne(t, c, "once", ids["failed"])
	if _, err := c.FailByID(bg, "once", []string{ids["failed"]}, nil, SettleOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.CancelByID(bg, "s1", []string{ids["cancelled"]}, SettleOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.DeleteJobByID(bg, "p1", []string{ids["deleted"]}, SettleOptions{}); err != nil {
		t.Fatal(err)
	}
	fetchOne(t, c, "twice", ids["retried"])
	if _, err := c.FailByID(bg, "twice", []string{ids["retried"]}, nil, SettleOptions{}); err != nil {
		t.Fatal(err)
	}
	mustResolve(t, c, 0)
	for _, k := range []string{"c1", "c2", "c3", "c4", "c5"} {
		if got := flowState(t, c, "s2", ids[k]); !got.blocked || got.pending != 1 {
			t.Fatalf("%s after its parent ended without completing: %+v", k, got)
		}
	}
	fetchNone(t, c, "s2", FetchOptions{BatchSize: 10})
	wantState(t, c, "once", ids["failed"], JobFailed)
	if !flowState(t, c, "twice", ids["retried"]).blocking || !flowState(t, c, "once", ids["failed"]).blocking {
		t.Fatal("a failed or retrying parent lost blocking")
	}

	// An update edits a blocked child without releasing it.
	if res, err := c.Update(bg, "s2", map[string]int{"v": 2}, UpdateOptions{ID: ids["c1"]}); err != nil || res.Updated != 1 {
		t.Fatalf("Update = %+v, %v", res, err)
	}
	if got := flowState(t, c, "s2", ids["c1"]); !got.blocked {
		t.Fatal("Update released a blocked child")
	}
	// Completing a blocked child by hand unblocks it.
	mustComplete2 := func(queue, id string) {
		t.Helper()
		if res, err := c.CompleteByID(bg, queue, []string{id}, nil, CompleteOptions{IncludeQueued: true}); err != nil || res.Affected != 1 {
			t.Fatalf("complete %s = %+v, %v", id, res, err)
		}
	}
	mustComplete2("s2", ids["c3"])
	if got := flowState(t, c, "s2", ids["c3"]); got.blocked || got.pending != 0 {
		t.Fatalf("c3 completed by hand: %+v", got)
	}

	// Retry, resume and the retry after a failure release their children once they complete.
	if res, err := c.Retry(bg, "once", []string{ids["failed"]}, SettleOptions{}); err != nil || res.Affected != 1 {
		t.Fatalf("Retry = %+v, %v", res, err)
	}
	if res, err := c.Resume(bg, "s1", []string{ids["cancelled"]}, SettleOptions{}); err != nil || res.Affected != 1 {
		t.Fatalf("Resume = %+v, %v", res, err)
	}
	fetchOne(t, c, "once", ids["failed"])
	fetchOne(t, c, "s1", ids["cancelled"])
	fetchOne(t, c, "twice", ids["retried"])
	mustComplete(t, c, "once", ids["failed"])
	mustComplete(t, c, "s1", ids["cancelled"])
	mustComplete(t, c, "twice", ids["retried"])
	mustResolve(t, c, 3)
	if got := fetchIDs(t, c, "s2"); !slices.Equal(got, sorted(ids["c1"], ids["c2"], ids["c4"], ids["c5"])) {
		t.Fatalf("s2 fetched %v, want c1, c2, c4, c5", got)
	}
}

// pg-boss redrive with flows: a parent that failed into a dead letter queue resumes its flow when
// it is redriven. The dependency rows follow it to the new job, which is blocking, and its
// completion releases the child.
func TestFlowRedriveDeadLetteredParent(t *testing.T) {
	t.Parallel()
	c := flowClient(t)
	mustCreate(t, c, "dlq", QueueOptions{})
	mustCreate(t, c, "work", QueueOptions{RetryLimit: Ptr(0), DeadLetter: "dlq"})
	ids := mustFlow(t, c, []FlowJob{
		{Key: "p", Queue: "work", Data: map[string]string{"k": "v"}},
		{Key: "c", Queue: "s1", DependsOn: []string{"p"}},
		{Key: "d", Queue: "p1", DependsOn: []string{"p"}},
	})
	fetchOne(t, c, "work", ids["p"])
	if _, err := c.FailByID(bg, "work", []string{ids["p"]}, nil, SettleOptions{}); err != nil {
		t.Fatal(err)
	}
	mustResolve(t, c, 0)
	res, err := c.Redrive(bg, "dlq", RedriveOptions{})
	if err != nil || res.Moved != 1 {
		t.Fatalf("Redrive = %+v, %v", res, err)
	}
	moved := mustFetch(t, c, "work", FetchOptions{IncludeMetadata: true})
	if len(moved) != 1 || moved[0].ID == ids["p"] || !moved[0].Blocking {
		t.Fatalf("redriven job: %+v", moved)
	}
	deps, err := c.GetDependents(bg, "work", moved[0].ID, DependencyOptions{})
	if err != nil || !slices.Equal(deps, sortedRefs(JobRef{"p1", ids["d"]}, JobRef{"s1", ids["c"]})) {
		t.Fatalf("GetDependents of the redriven job = %v, %v", deps, err)
	}
	if old, _ := c.GetDependents(bg, "work", ids["p"], DependencyOptions{}); len(old) != 0 {
		t.Fatalf("the failed job kept dependents %v", old)
	}
	fetchNone(t, c, "s1", FetchOptions{})
	mustComplete(t, c, "work", moved[0].ID)
	mustResolve(t, c, 1)
	fetchOne(t, c, "s1", ids["c"])
	fetchOne(t, c, "p1", ids["d"])
}

func sortedRefs(refs ...JobRef) []JobRef {
	out := slices.Clone(refs)
	slices.SortFunc(out, func(a, b JobRef) int {
		if a.Queue != b.Queue {
			return strings.Compare(a.Queue, b.Queue)
		}
		return strings.Compare(a.ID, b.ID)
	})
	return out
}

// The supervisor's dependency cleanup (pg-boss cleanupDependencies) removes the rows of deleted
// jobs, on either side, and keeps the rows of jobs that exist.
func TestFlowDependencyCleanup(t *testing.T) {
	t.Parallel()
	c := flowClient(t)
	ids := mustFlow(t, c, []FlowJob{
		{Key: "a", Queue: "s1"}, {Key: "b", Queue: "p1", DependsOn: []string{"a"}},
		{Key: "c", Queue: "s1"}, {Key: "d", Queue: "p1", DependsOn: []string{"c"}},
		{Key: "e", Queue: "s2"}, {Key: "f", Queue: "s2", DependsOn: []string{"e"}},
	})
	// a and d go: the a->b row loses its parent, the c->d row its child.
	if _, err := c.DeleteJobByID(bg, "s1", []string{ids["a"]}, SettleOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.DeleteJobByID(bg, "p1", []string{ids["d"]}, SettleOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := c.Supervise(bg); err != nil {
		t.Fatal(err)
	}
	rt, _ := c.runtime()
	rows, err := rt.pool.Query(bg, `SELECT parent_name || '>' || child_name FROM `+c.Schema()+`.job_dependency`)
	if err != nil {
		t.Fatal(err)
	}
	left, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || !slices.Equal(left, []string{"s2>s2"}) {
		t.Fatalf("rows left %v, %v; want the e->f row only", left, err)
	}
}

// pg-boss getDependencies and getDependents: (queue, id) order, keyset pages, list limits.
func TestGetDependenciesPaging(t *testing.T) {
	t.Parallel()
	c := flowClient(t)
	jobs := []FlowJob{{Key: "child", Queue: "s1"}, {Key: "parent", Queue: "s2"}}
	for i := range 5 {
		q := []string{"s1", "s2", "p1"}[i%3]
		jobs = append(jobs, FlowJob{Key: fmt.Sprint("p", i), Queue: q}, FlowJob{Key: fmt.Sprint("c", i), Queue: q, DependsOn: []string{"parent"}})
		jobs[0].DependsOn = append(jobs[0].DependsOn, fmt.Sprint("p", i))
	}
	ids := mustFlow(t, c, jobs)
	var wantParents, wantChildren []JobRef
	for i := range 5 {
		q := []string{"s1", "s2", "p1"}[i%3]
		wantParents = append(wantParents, JobRef{q, ids[fmt.Sprint("p", i)]})
		wantChildren = append(wantChildren, JobRef{q, ids[fmt.Sprint("c", i)]})
	}
	wantParents, wantChildren = sortedRefs(wantParents...), sortedRefs(wantChildren...)

	for _, tc := range []struct {
		name, queue, id string
		get             func(context.Context, string, string, DependencyOptions) ([]JobRef, error)
		want            []JobRef
	}{
		{"GetDependencies", "s1", ids["child"], c.GetDependencies, wantParents},
		{"GetDependents", "s2", ids["parent"], c.GetDependents, wantChildren},
	} {
		all, err := tc.get(bg, tc.queue, tc.id, DependencyOptions{})
		if err != nil || !slices.Equal(all, tc.want) {
			t.Fatalf("%s = %v, %v; want %v", tc.name, all, err, tc.want)
		}
		var paged []JobRef
		opts := DependencyOptions{Limit: 2}
		for {
			page, err := tc.get(bg, tc.queue, strings.ToUpper(tc.id), opts)
			if err != nil {
				t.Fatal(err)
			}
			paged = append(paged, page...)
			if len(page) < 2 {
				break
			}
			opts.After = &page[len(page)-1]
		}
		if !slices.Equal(paged, tc.want) {
			t.Fatalf("%s pages = %v, want %v", tc.name, paged, tc.want)
		}
		for _, bad := range []DependencyOptions{{Limit: -1}, {Limit: 100001}, {After: &JobRef{Queue: "s1", ID: "x"}}, {After: &JobRef{ID: tc.id}}} {
			if _, err := tc.get(bg, tc.queue, tc.id, bad); !errors.Is(err, ErrInvalidArgument) {
				t.Errorf("%s %+v: %v", tc.name, bad, err)
			}
		}
		if _, err := tc.get(bg, tc.queue, "x", DependencyOptions{}); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%s with a bad id: %v", tc.name, err)
		}
		if none, err := tc.get(bg, "s1", "00000000-0000-4000-8000-000000000001", DependencyOptions{}); err != nil || len(none) != 0 {
			t.Errorf("%s of an unknown job = %v, %v", tc.name, none, err)
		}
	}
}

// ResolveFlow needs a started client, works with Config.ResolveFlows off, and returns how many
// parents it passed on.
func TestResolveFlowLifecycle(t *testing.T) {
	t.Parallel()
	c := newClient(t, testConfig(t))
	if _, err := c.ResolveFlow(bg); !errors.Is(err, ErrNotStarted) {
		t.Fatalf("before Start: %v", err)
	}
	if err := c.Start(bg); err != nil {
		t.Fatal(err)
	}
	mustCreate(t, c, "q", QueueOptions{})
	ids := mustFlow(t, c, []FlowJob{{Key: "a", Queue: "q"}, {Key: "b", Queue: "q", DependsOn: []string{"a"}}})
	fetchOne(t, c, "q", ids["a"])
	mustComplete(t, c, "q", ids["a"])
	mustResolve(t, c, 1)
	mustResolve(t, c, 0)
	if err := c.Stop(bg); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ResolveFlow(bg); !errors.Is(err, ErrNotStarted) {
		t.Fatalf("after Stop: %v", err)
	}
	if _, err := c.GetDependents(bg, "q", ids["a"], DependencyOptions{}); !errors.Is(err, ErrNotStarted) {
		t.Fatalf("GetDependents after Stop: %v", err)
	}
	if _, err := c.Flow(bg, []FlowJob{{Key: "a", Queue: "q"}, {Key: "b", Queue: "q", DependsOn: []string{"a"}}}, FlowOptions{}); !errors.Is(err, ErrNotStarted) {
		t.Fatalf("Flow after Stop: %v", err)
	}
}

// Stop returns while a resolver pass is held up inside its statement: a row lock on the child
// makes the pass wait, Stop cancels it, and the pass's work rolls back for the next pass to do.
func TestStopWithResolverRunning(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	cfg.ResolveFlows = nil // on
	c := startClient(t, cfg)
	mustCreate(t, c, "q", QueueOptions{})
	ids := mustFlow(t, c, []FlowJob{{Key: "a", Queue: "q"}, {Key: "b", Queue: "q", DependsOn: []string{"a"}}})

	// The lock lives on a pool of its own: Stop closes the client's pool, which waits for every
	// connection to come back.
	lock, err := testdb.Pool(t, 1).Begin(bg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lock.Rollback(bg) }()
	if _, err := lock.Exec(bg, `SELECT 1 FROM `+c.Schema()+`.job WHERE id = $1 FOR UPDATE`, ids["b"]); err != nil {
		t.Fatal(err)
	}
	fetchOne(t, c, "q", ids["a"])
	mustComplete(t, c, "q", ids["a"]) // hints a pass, which waits for the lock on b
	// Wait until the pass is waiting on the lock.
	deadline := time.Now().Add(10 * time.Second)
	for queryInt(t, c, `SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%locked_parents%'`) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the resolver pass never waited on the lock")
		}
		time.Sleep(10 * time.Millisecond)
	}
	// The lock is released only after Stop returns, so a Stop that waited for the pass would
	// return only when ctx ends, with its error.
	ctx, cancel := context.WithTimeout(bg, eventually)
	defer cancel()
	started := time.Now()
	if err := c.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	t.Logf("Stop returned after %s", time.Since(started))
	if err := lock.Rollback(bg); err != nil {
		t.Fatal(err)
	}
	if err := c.Start(bg); err != nil {
		t.Fatal(err)
	}
	// The cancelled pass rolled back; the pass at Start, or this one, passes a on.
	mustResolveEventually(t, c, ids["b"])
}

// A fail rewrites the job's row (a delete and an insert of the same id). A flow naming the job as
// a parent while the fail commits waits for it and finds the job as the fail left it, rather than
// reporting it missing.
func TestFlowParentFailedMeanwhile(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{RetryLimit: Ptr(1)})
	parent := mustSend(t, c, "q", nil, SendOptions{})
	fetchOne(t, c, "q", parent)
	tx, err := testdb.Pool(t, 1).Begin(bg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(bg) }()
	if _, err := c.FailByID(bg, "q", []string{parent}, nil, SettleOptions{DB: tx}); err != nil {
		t.Fatal(err)
	}
	type result struct {
		ids map[string]string
		err error
	}
	done := make(chan result, 1)
	go func() {
		ids, err := c.Flow(bg, []FlowJob{{Key: "child", Queue: "q", DependsOnJobs: []JobRef{{Queue: "q", ID: parent}}}}, FlowOptions{})
		done <- result{ids, err}
	}()
	waitFor(t, eventually, "the flow waiting on the parent's row lock", func() bool {
		return queryInt(t, c, `SELECT count(*)::int FROM pg_stat_activity WHERE wait_event_type = 'Lock'
			AND query LIKE '%FOR NO KEY UPDATE OF j%' AND query LIKE '%' || $1 || '%'`, c.Schema()) > 0
	})
	if err := tx.Commit(bg); err != nil {
		t.Fatal(err)
	}
	r := <-done
	if r.err != nil {
		t.Fatalf("Flow: %v", r.err)
	}
	wantState(t, c, "q", parent, JobRetry)
	if child := wantState(t, c, "q", r.ids["child"], JobCreated); !child.Blocked {
		t.Fatalf("child of a parent in retry is not blocked")
	}
}

// mustResolveEventually runs ResolveFlow until the child is unblocked.
func mustResolveEventually(t *testing.T, c *Client, child string) {
	t.Helper()
	deadline := time.Now().Add(eventually)
	for {
		if _, err := c.ResolveFlow(bg); err != nil {
			t.Fatal(err)
		}
		if queryInt(t, c, `SELECT blocked::int FROM `+c.Schema()+`.job WHERE id = $1`, child) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the child was never released")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// waitListening waits until each client's LISTEN connection is subscribed, so a NOTIFY sent from
// now on reaches it.
func waitListening(t *testing.T, cs ...*Client) {
	t.Helper()
	deadline := time.Now().Add(eventually)
	for _, c := range cs {
		for !c.workers.listening.Load() {
			if time.Now().After(deadline) {
				t.Fatal("the LISTEN connection did not subscribe")
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
}

// latencyQueues creates a parent queue and a notify child queue on c.
func latencyQueues(t *testing.T, c *Client) {
	t.Helper()
	mustCreate(t, c, "parent", QueueOptions{})
	mustCreate(t, c, "child", QueueOptions{Notify: true})
}

// childStarts runs a worker on the child queue that polls every 30s and reports when each handler
// starts.
func childStarts(t *testing.T, c *Client) <-chan time.Time {
	t.Helper()
	starts := make(chan time.Time, 10)
	_, err := c.Work(bg, "child", func(_ context.Context, _ []*Job) error {
		starts <- time.Now()
		return nil
	}, WorkOptions{PollingInterval: 30 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	return starts
}

// releaseLatency sends a flow through producer, completes its parent there with Fetch and Complete,
// and returns how long the child took to start in a worker after the complete began.
func releaseLatency(t *testing.T, producer *Client, starts <-chan time.Time, limit time.Duration) time.Duration {
	t.Helper()
	ids := mustFlow(t, producer, []FlowJob{{Key: "p", Queue: "parent"}, {Key: "c", Queue: "child", DependsOn: []string{"p"}}})
	fetchOne(t, producer, "parent", ids["p"])
	began := time.Now()
	mustComplete(t, producer, "parent", ids["p"])
	select {
	case at := <-starts:
		return at.Sub(began)
	case <-time.After(limit):
		t.Fatalf("the child did not start within %s", limit)
		return 0
	}
}

// abay addition, the fast release: with the resolver's interval at an hour and the child worker
// polling every 30s, a child starts within milliseconds of its parent's completion, and always well
// within a third of the poll (wakeLimit). Local:
// the complete hints this process's resolver, and the released child wakes the local worker.
// Remote: the complete's NOTIFY reaches another client's resolver, whose statement's NOTIFY wakes
// the worker back on the first client.
func TestFlowReleaseLatency(t *testing.T) {
	t.Parallel()
	t.Run("local", func(t *testing.T) {
		t.Parallel()
		cfg := testConfig(t)
		cfg.ResolveFlows = nil
		cfg.FlowInterval = time.Hour
		c := startClient(t, cfg)
		latencyQueues(t, c)
		waitListening(t, c)
		starts := childStarts(t, c)
		for i := range 3 {
			d := releaseLatency(t, c, starts, wakeLimit)
			t.Logf("local release %d: %s", i, d)
		}
	})
	t.Run("remote", func(t *testing.T) {
		t.Parallel()
		cfg := testConfig(t) // producer: resolver off
		producer := startClient(t, cfg)
		latencyQueues(t, producer)
		cfgR := cfg
		cfgR.ResolveFlows = nil
		cfgR.FlowInterval = time.Hour
		resolving := startClient(t, cfgR)
		waitListening(t, producer, resolving)
		starts := childStarts(t, producer)
		for i := range 3 {
			d := releaseLatency(t, producer, starts, wakeLimit)
			t.Logf("remote release %d: %s", i, d)
		}
	})
}

// A flow on an existing parent that completed but was not passed on yet (its pass skipped it while
// the flow held its lock) asks the resolver for a pass at once, instead of leaving the new child to
// the next FlowInterval.
func TestFlowHintsUnresolvedParent(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	cfg.ResolveFlows = nil
	cfg.FlowInterval = time.Hour
	c := startClient(t, cfg)
	mustCreate(t, c, "s1", QueueOptions{})
	mustCreate(t, c, "p1", QueueOptions{})
	parent := mustSend(t, c, "s1", nil, SendOptions{})
	fetchOne(t, c, "s1", parent)
	mustComplete(t, c, "s1", parent)
	// Completed, and still blocking: no pass has passed it on.
	execSQL(t, c, `UPDATE `+c.Schema()+`.job SET blocking = true WHERE id = $1`, parent)

	ids := mustFlow(t, c, []FlowJob{{Key: "x", Queue: "p1", DependsOnJobs: []JobRef{{Queue: "s1", ID: parent}}}})
	waitFor(t, 5*time.Second, "the child's release", func() bool {
		return flowState(t, c, "p1", ids["x"]) == (flowCounts{})
	})
	if flowState(t, c, "s1", parent).blocking {
		t.Fatal("the parent is still blocking after the pass")
	}
}

// The pass for an existing parent completed but not yet passed on is asked for with a NOTIFY in
// the flow's transaction, so it reaches a resolver in another process when the flow comes from a
// producer-only client, on abay's pool or in a caller's transaction.
func TestFlowNotifiesUnresolvedParent(t *testing.T) {
	t.Parallel()
	for _, inTx := range []bool{false, true} {
		t.Run(map[bool]string{false: "pool", true: "caller tx"}[inTx], func(t *testing.T) {
			t.Parallel()
			cfg := testConfig(t) // producer: resolver off, not listening
			producer := startClient(t, cfg)
			mustCreate(t, producer, "s1", QueueOptions{})
			mustCreate(t, producer, "p1", QueueOptions{})
			cfgR := cfg
			cfgR.ListenNotify = nil
			cfgR.ResolveFlows = nil
			cfgR.FlowInterval = time.Hour
			resolving := startClient(t, cfgR)
			waitListening(t, resolving)

			parent := mustSend(t, producer, "s1", nil, SendOptions{})
			fetchOne(t, producer, "s1", parent)
			mustComplete(t, producer, "s1", parent)
			execSQL(t, producer, `UPDATE `+producer.Schema()+`.job SET blocking = true WHERE id = $1`, parent)

			jobs := []FlowJob{{Key: "x", Queue: "p1", DependsOnJobs: []JobRef{{Queue: "s1", ID: parent}}}}
			var ids map[string]string
			if inTx {
				rt, _ := producer.runtime()
				err := pgx.BeginFunc(bg, rt.pool, func(tx pgx.Tx) error {
					var err error
					ids, err = producer.Flow(bg, jobs, FlowOptions{DB: tx})
					return err
				})
				if err != nil {
					t.Fatal(err)
				}
			} else {
				ids = mustFlow(t, producer, jobs)
			}
			waitFor(t, 5*time.Second, "the child's release by the other process", func() bool {
				return flowState(t, producer, "p1", ids["x"]) == (flowCounts{})
			})
		})
	}
}

// With the hints off, the interval pass is the backstop: a parent completed just after a claim is
// passed on by the next claim, one 5s interval later.
func TestFlowReleaseBackstop(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	producer := startClient(t, cfg)
	latencyQueues(t, producer)
	starts := childStarts(t, producer)
	ids := mustFlow(t, producer, []FlowJob{{Key: "p", Queue: "parent"}, {Key: "c", Queue: "child", DependsOn: []string{"p"}}})
	fetchOne(t, producer, "parent", ids["p"])

	// A claim stamped just now: the resolver's attempt at Start is refused, and its next attempt,
	// one interval later, claims.
	execSQL(t, producer, `UPDATE `+producer.Schema()+`.version SET flow_on = `+producer.Schema()+`.job_now()`)
	cfgR := cfg
	cfgR.ResolveFlows = nil
	r := newClient(t, cfgR)
	r.flows.noHints = true
	if err := r.Start(bg); err != nil {
		t.Fatal(err)
	}
	waitListening(t, producer, r)
	began := time.Now()
	mustComplete(t, producer, "parent", ids["p"])
	select {
	case at := <-starts:
		d := at.Sub(began)
		t.Logf("backstop release: %s", d)
		if d < 3*time.Second {
			t.Fatalf("released after %s, before the interval pass could run", d)
		}
	case <-time.After(eventually):
		t.Fatal("the interval pass did not release the child")
	}
}

// abay addition: a parent completed while the resolving client was not listening, so its NOTIFY
// was lost, is passed on when the listener reconnects, not at the next interval pass an hour away.
// The parent is completed by a plain UPDATE, which sends no NOTIFY and hints nobody, and the hints
// are off while the client starts, so only the reconnect's pass can release the child.
func TestFlowReleaseOnReconnect(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	producer := startClient(t, cfg)
	latencyQueues(t, producer)
	ids := mustFlow(t, producer, []FlowJob{{Key: "p", Queue: "parent"}, {Key: "c", Queue: "child", DependsOn: []string{"p"}}})
	// A claim stamped just now, with an interval of an hour: the resolver's attempt at Start is
	// refused and its next one is an hour away.
	execSQL(t, producer, `UPDATE `+producer.Schema()+`.version SET flow_on = `+producer.Schema()+`.job_now()`)

	var b [6]byte
	_, _ = rand.Read(b[:])
	app := "abaytest_" + hex.EncodeToString(b[:])
	cfgR := cfg
	cfgR.ResolveFlows = nil
	cfgR.FlowInterval = time.Hour
	cfgR.ConnString += "&application_name=" + app
	r := newClient(t, cfgR)
	r.flows.noHints = true // the first subscribe's pass would find the parent below
	if err := r.Start(bg); err != nil {
		t.Fatal(err)
	}
	waitListening(t, r)
	starts := childStarts(t, r)
	r.flows.mu.Lock()
	r.flows.noHints = false
	r.flows.mu.Unlock()

	execSQL(t, producer, `UPDATE `+producer.Schema()+`.job SET state = 'completed', completed_on = `+
		producer.Schema()+`.job_now() WHERE name = 'parent' AND id = $1`, ids["p"])
	if got := flowState(t, producer, "child", ids["c"]); !got.blocked {
		t.Fatalf("the child was released before the reconnect: %+v", got)
	}
	began := time.Now()
	killed := queryInt(t, producer, `SELECT count(pg_terminate_backend(pid))::int FROM pg_stat_activity
		WHERE application_name = $1 AND pid <> pg_backend_pid()
		  AND (query ILIKE 'listen %' OR query ILIKE '%pg_listening_channels%')`, app)
	if killed != 1 {
		t.Fatalf("terminated %d listener backends, want 1", killed)
	}
	select {
	case at := <-starts:
		d := at.Sub(began)
		t.Logf("release after reconnect: %s", d) // the listener's reconnect backoff starts at about 1s
		if d > wakeLimit {
			t.Fatalf("released %s after the listener was cut", d)
		}
	case <-time.After(2 * wakeLimit):
		t.Fatal("the reconnect did not release the child")
	}
}

// abay addition: a parent completed after the resolving client's listener subscribed, and before
// its resolver started, is passed on as the resolver starts, not at the next interval pass an hour
// away. The start is held until the first subscribe's hintAll and the hint of the parent's NOTIFY
// have both been dropped for want of a resolver, and the claim at Start is refused, so only the
// pass that start asks for can release the child.
func TestFlowReleaseAtStart(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t) // producer: resolver off, so its complete releases nothing itself
	producer := startClient(t, cfg)
	latencyQueues(t, producer)
	ids := mustFlow(t, producer, []FlowJob{{Key: "p", Queue: "parent"}, {Key: "c", Queue: "child", DependsOn: []string{"p"}}})
	fetchOne(t, producer, "parent", ids["p"])
	// A claim stamped just now, with an interval of an hour: the resolver's attempt at Start is
	// refused and its next one is an hour away.
	execSQL(t, producer, `UPDATE `+producer.Schema()+`.version SET flow_on = `+producer.Schema()+`.job_now()`)

	cfgR := cfg
	cfgR.ResolveFlows = nil
	cfgR.FlowInterval = time.Hour
	r := newClient(t, cfgR)
	dropped := make(chan string, 16)
	r.flows.onHint = func(queue string, taken bool) {
		if !taken {
			select {
			case dropped <- queue:
			default:
			}
		}
	}
	awaitDropped := func(want string) {
		t.Helper()
		timeout := time.After(10 * time.Second)
		for {
			select {
			case q := <-dropped:
				if q == want {
					return
				}
			case <-timeout:
				t.Fatalf("no dropped hint for %q", want)
			}
		}
	}
	var began time.Time
	r.flows.beforeStart = func() {
		awaitDropped("") // the first subscribe's hintAll
		began = time.Now()
		mustComplete(t, producer, "parent", ids["p"])
		awaitDropped("parent") // its NOTIFY
	}
	if err := r.Start(bg); err != nil {
		t.Fatal(err)
	}

	deadline := began.Add(wakeLimit)
	for queryInt(t, producer, `SELECT blocked::int FROM `+producer.Schema()+`.job WHERE name = 'child' AND id = $1`, ids["c"]) != 0 {
		if time.Now().After(deadline) {
			t.Fatal("the child was not released when the resolver started")
		}
		time.Sleep(5 * time.Millisecond)
	}
	d := time.Since(began)
	t.Logf("release at start: %s after the complete", d)
	if d > wakeLimit {
		t.Fatalf("released %s after the complete", d)
	}
}

// Workers along a chain of five steps across two queues, with 30s polling and an hour's interval:
// each worker's completion hints the resolver, so the chain finishes in well under one poll.
func TestFlowChainWithWorkers(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	cfg.ResolveFlows = nil
	cfg.FlowInterval = time.Hour
	c := startClient(t, cfg)
	mustCreate(t, c, "a", QueueOptions{Notify: true})
	mustCreate(t, c, "b", QueueOptions{Notify: true, Partition: true})
	var jobs []FlowJob
	for i := range 5 {
		j := FlowJob{Key: fmt.Sprint(i), Queue: []string{"a", "b"}[i%2]}
		if i > 0 {
			j.DependsOn = []string{fmt.Sprint(i - 1)}
		}
		jobs = append(jobs, j)
	}
	var mu sync.Mutex
	var order []string
	var running atomic.Int32
	done := make(chan struct{})
	handler := func(_ context.Context, jobs []*Job) error {
		if running.Add(1) != 1 {
			t.Error("two steps of the chain ran at once")
		}
		defer running.Add(-1)
		var step struct{ Step int }
		if err := jobs[0].Unmarshal(&step); err != nil {
			return err
		}
		mu.Lock()
		order = append(order, fmt.Sprint(step.Step))
		mu.Unlock()
		if step.Step == 4 {
			close(done)
		}
		return nil
	}
	for i := range jobs {
		jobs[i].Data = map[string]int{"Step": i}
	}
	for _, q := range []string{"a", "b"} {
		if _, err := c.Work(bg, q, handler, WorkOptions{PollingInterval: 30 * time.Second}); err != nil {
			t.Fatal(err)
		}
	}
	began := time.Now()
	ids := mustFlow(t, c, jobs)
	select {
	case <-done:
	case <-time.After(wakeLimit):
		mu.Lock()
		defer mu.Unlock()
		t.Fatalf("the chain did not finish within %s; ran %v", wakeLimit, order)
	}
	t.Logf("five steps in %s", time.Since(began))
	// The last step's handler returned; its completion commits after.
	deadline := time.Now().Add(5 * time.Second)
	for wantStateNow(t, c, "a", ids["4"]) != JobCompleted {
		if time.Now().After(deadline) {
			t.Fatal("the last step was not completed")
		}
		time.Sleep(10 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(order, []string{"0", "1", "2", "3", "4"}) {
		t.Fatalf("order %v", order)
	}
}

func wantStateNow(t *testing.T, c *Client, queue, id string) JobState {
	t.Helper()
	return mustGetJob(t, c, queue, id).State
}

// Two clients complete parents of shared children at once, each completion hinting its own
// resolver and notifying the other's, so passes from both run concurrently. Once no completed
// parent is left blocking, every child's pending count is exactly the number of its parents not
// completed yet, never less (a parent passed on twice) and never below zero, and a child is blocked
// exactly while that count is above zero.
func TestFlowTwoClientsConcurrent(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	cfg.ResolveFlows = nil
	a := startClient(t, cfg)
	b := startClient(t, cfg)
	waitListening(t, a, b)
	mustCreate(t, a, "s", QueueOptions{})
	mustCreate(t, a, "p", QueueOptions{Partition: true})

	var jobs []FlowJob
	var parents []string
	queueOf := map[string]string{}
	for i := range 16 {
		k := fmt.Sprint("parent", i)
		q := []string{"s", "p"}[i%2]
		jobs = append(jobs, FlowJob{Key: k, Queue: q})
		parents = append(parents, k)
		queueOf[k] = q
	}
	parentsOf := map[string][]string{}
	for i := range 24 {
		k := fmt.Sprint("child", i)
		deps := []string{parents[i%16], parents[(i*5+3)%16], parents[(i*7+1)%16]}
		jobs = append(jobs, FlowJob{Key: k, Queue: []string{"p", "s"}[i%2], DependsOn: deps})
		parentsOf[k] = deps
		queueOf[k] = jobs[len(jobs)-1].Queue
	}
	ids := mustFlow(t, a, jobs)

	completed := map[string]bool{}
	for _, phase := range [][]string{parents[:9], parents[9:]} {
		var wg sync.WaitGroup
		for i, k := range phase {
			completed[k] = true
			c := []*Client{a, b}[i%2]
			wg.Go(func() {
				if res, err := c.CompleteByID(bg, queueOf[k], []string{ids[k]}, nil, CompleteOptions{IncludeQueued: true}); err != nil || res.Affected != 1 {
					t.Errorf("complete %s = %+v, %v", k, res, err)
				}
			})
		}
		wg.Wait()
		deadline := time.Now().Add(10 * time.Second)
		for queryInt(t, a, `SELECT count(*) FROM `+a.Schema()+`.job WHERE blocking AND state = 'completed'`) > 0 {
			if time.Now().After(deadline) {
				t.Fatal("completed parents were not passed on")
			}
			time.Sleep(5 * time.Millisecond)
		}
		for k, deps := range parentsOf {
			want := 0
			for _, p := range slices.Compact(slices.Sorted(slices.Values(deps))) {
				if !completed[p] {
					want++
				}
			}
			if got := flowState(t, a, queueOf[k], ids[k]); got.pending != want || got.blocked != (want > 0) {
				t.Fatalf("%s: %+v, want %d parents left", k, got, want)
			}
		}
	}
}

// A child failed by id while the resolver passes on its parent is still passed on. Failing deletes
// the child and inserts it again; a resolver whose lock on the child waits for that fail finds the
// old row deleted and, under READ COMMITTED, cannot see the new one in that statement. The
// resolver must still decrement the new row, or a child left with retries would stay blocked
// forever: its parent's blocking flag is cleared, so no later pass looks at it again.
func TestFlowChildFailedWhileResolving(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{RetryLimit: Ptr(1)})
	ids := mustFlow(t, c, []FlowJob{
		{Key: "parent", Queue: "q"},
		{Key: "child", Queue: "q", DependsOn: []string{"parent"}},
	})
	parent, child := ids["parent"], ids["child"]
	fetchOne(t, c, "q", parent)
	mustComplete(t, c, "q", parent)

	tx, err := testdb.Pool(t, 1).Begin(bg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(bg) }()
	if _, err := c.FailByID(bg, "q", []string{child}, nil, SettleOptions{DB: tx}); err != nil {
		t.Fatal(err)
	}
	type result struct {
		n   int
		err error
	}
	done := make(chan result, 1)
	go func() {
		n, err := c.ResolveFlow(bg)
		done <- result{n, err}
	}()
	waitFor(t, eventually, "the resolver waiting on the child's row lock", func() bool {
		return queryInt(t, c, `SELECT count(*)::int FROM pg_stat_activity WHERE wait_event_type = 'Lock'
			AND query LIKE '%locked_children%' AND query LIKE '%' || $1 || '%'`, c.Schema()) > 0
	})
	if err := tx.Commit(bg); err != nil {
		t.Fatal(err)
	}
	if r := <-done; r.err != nil || r.n != 1 {
		t.Fatalf("ResolveFlow = %d, %v; want the parent passed on", r.n, r.err)
	}

	wantState(t, c, "q", child, JobRetry)
	if got := flowState(t, c, "q", child); got.blocked || got.pending != 0 {
		t.Fatalf("child after its parent was passed on = %+v, want unblocked with nothing pending", got)
	}
	fetchOne(t, c, "q", child)
}
