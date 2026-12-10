package abay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dagimg-dot/abay/internal/pgdb"
	"github.com/dagimg-dot/abay/internal/plans"
	"github.com/dagimg-dot/abay/internal/resolver"
)

// JobRef names a job by its queue and id. The primary key of a job is the pair, so an id alone
// does not name a job.
type JobRef struct {
	Queue string
	ID    string
}

// FlowJob is one job of a Flow. Key names it within the call, and DependsOn and DependsOnJobs name
// its parents. The other fields mean what JobInsert's fields of the same name mean: Data is the
// payload, and each setting falls back to the queue's when left unset.
type FlowJob struct {
	// Key names the job within the call, for DependsOn and the returned map. Required, unique in
	// the call.
	Key string
	// Queue is the queue the job goes to. Required. Each job of a flow may go to another queue.
	Queue string
	// Data is the payload, any value encoding/json can marshal. nil stores no payload.
	Data any

	// DependsOn are the keys of jobs in the same call that must complete before this job can run.
	// A key named twice counts once.
	DependsOn []string
	// DependsOnJobs are jobs that already exist and must complete before this job can run. Each
	// must exist when Flow runs. A parent that has already completed, and whose completion was
	// passed on, counts as done. abay addition: pg-boss's flow takes parents from the same call
	// only.
	DependsOnJobs []JobRef

	ID            string
	Priority      int
	StartAfter    time.Duration
	StartAt       time.Time
	SingletonKey  string
	Throttle      time.Duration
	Group         *Group
	DeadLetter    string
	RetryLimit    *int
	RetryDelay    *time.Duration
	RetryBackoff  *bool
	RetryDelayMax *time.Duration
	ExpireIn      time.Duration
	Retention     time.Duration
	DeleteAfter   *time.Duration
	Heartbeat     time.Duration
}

func (j FlowJob) fields() jobFields {
	return jobFields{
		ID: j.ID, Priority: j.Priority, StartAfter: j.StartAfter, StartAt: j.StartAt,
		SingletonKey: j.SingletonKey, Throttle: j.Throttle, Group: j.Group, DeadLetter: j.DeadLetter,
		RetryLimit: j.RetryLimit, RetryDelay: j.RetryDelay, RetryBackoff: j.RetryBackoff,
		RetryDelayMax: j.RetryDelayMax, ExpireIn: j.ExpireIn, Retention: j.Retention,
		DeleteAfter: j.DeleteAfter, Heartbeat: j.Heartbeat,
	}
}

// FlowOptions configures Flow.
type FlowOptions struct {
	// DB runs the flow on this DB instead of abay's pool, for example a caller's pgx.Tx: the jobs
	// and their dependencies then exist only if that transaction commits. A DB that can Begin (a
	// pgx.Tx, *pgx.Conn or *pgxpool.Pool) runs the flow in a savepoint or transaction of its own,
	// so a refused flow leaves nothing behind and a caller's transaction stays usable. On a DB that
	// cannot, a refused flow can leave the statements that ran before the refusal.
	DB DB
}

// DependencyOptions pages GetDependencies and GetDependents.
type DependencyOptions struct {
	// DB reads through this DB instead of abay's pool.
	DB DB
	// Limit caps the jobs returned. Default 1000; 1 to 100000.
	Limit int
	// After continues past this job in (queue, id) order: pass the last one of the previous page.
	After *JobRef
}

// flowJob is a FlowJob after validation.
type flowJob struct {
	key, queue string
	rec        jobRecord
	parents    []string // keys in the call, deduplicated, in the order given
	existing   []JobRef // existing parents, canonical and deduplicated
}

// Flow creates jobs and the dependencies between them in one transaction, and returns the id of
// each job by its Key. A job with parents is created blocked: no fetch or worker takes it until
// every parent has completed. Ported from pg-boss 12.41.0 (manager.ts flow, attorney.ts
// validateFlowJobs).
//
// Jobs may go to different queues and may reference each other in any order. Flow checks, before
// it writes anything, that there is at least one job and at least one dependency, that every Key is
// non-empty and unique, that every DependsOn key names another job of the call, that the
// dependencies have no cycle (the error names one), and that each job's settings are valid as for
// Insert. Each of those is ErrInvalidArgument, as is a parent in DependsOnJobs that does not exist.
// A queue that does not exist is ErrQueueNotFound.
//
// A flow is all or nothing. When a queue refuses a job (its policy, a throttle slot, or an existing
// job with the same ID), Flow creates nothing and returns an error wrapping ErrFlowRefused.
//
// A completed parent is passed on to its children by the flow resolver (see ResolveFlow and
// Config.ResolveFlows), which unblocks a child once its last parent has completed and moves its
// start time up to then. Completing a parent on abay's own pool starts a resolver pass in this
// process at once, and the complete statement sends a NOTIFY that starts one in every other
// listening process, so a released child normally runs within milliseconds; the resolver's
// interval pass (Config.FlowInterval) is the backstop (abay addition). A parent that fails for
// good or is cancelled never releases its children, as in pg-boss: they stay blocked until they
// are cancelled, failed or completed with IncludeQueued by hand, or the parent is retried,
// resumed or redriven from a dead letter queue and completes.
//
// The jobs that can run at once are announced like Send's: a NOTIFY on a queue with Notify set, and
// on abay's own pool a wake of this process's workers.
func (c *Client) Flow(ctx context.Context, jobs []FlowJob, opts FlowOptions) (map[string]string, error) {
	flow, err := validateFlow(jobs)
	if err != nil {
		return nil, err
	}
	rt, err := c.runtime()
	if err != nil {
		return nil, err
	}
	queues := map[string]*Queue{}
	for _, j := range flow {
		if queues[j.queue] != nil {
			continue
		}
		q, err := c.resolveQueue(ctx, rt, j.queue)
		if err != nil {
			return nil, err
		}
		queues[j.queue] = q
	}
	for _, j := range flow {
		if queues[j.queue].Policy == PolicyKeyStrictFIFO && j.rec.SingletonKey == nil {
			return nil, invalidArg("Flow: job %q: %s queues require a singletonKey", j.key, PolicyKeyStrictFIFO)
		}
	}

	ids := make(map[string]string, len(flow))
	seen := map[JobRef]string{}
	for _, j := range flow {
		id := plans.NewID()
		if j.rec.ID != nil {
			id = *j.rec.ID
		}
		ref := JobRef{Queue: j.queue, ID: id}
		if other, dup := seen[ref]; dup {
			return nil, invalidArg("Flow: jobs %q and %q have the same ID %s in queue %s", other, j.key, id, j.queue)
		}
		seen[ref] = j.key
		ids[j.key] = id
	}

	var due map[string][]jobRecord
	var unresolved map[string]bool
	run := func(db DB) error {
		var err error
		due, unresolved, err = c.insertFlow(ctx, rt, db, flow, queues, ids)
		return err
	}
	switch {
	case opts.DB == nil:
		for attempt := 1; ; attempt++ {
			err = pgdb.Transaction(ctx, rt.pool, func(tx pgx.Tx) error { return run(tx) })
			// A deadlock with a resolver pass over an existing parent rolled everything back and
			// is run again, as Upsert runs again after a serialization failure.
			code := pgdb.SQLState(err)
			if (code != pgdb.CodeDeadlockDetected && code != pgdb.CodeSerialization) || attempt == flowAttempts {
				break
			}
		}
	default:
		if b, ok := opts.DB.(pgdb.Beginner); ok {
			err = pgdb.InTx(ctx, b, func(tx pgx.Tx) error { return run(tx) })
		} else {
			err = run(opts.DB)
		}
	}
	if err != nil {
		return nil, err
	}
	// Committed on abay's own pool, so this process's workers can be woken now. Never on a caller's
	// transaction, which may not commit; NOTIFY covers those.
	if opts.DB == nil {
		for name, recs := range due {
			c.workers.inserted(name, recs)
		}
		// insertFlow's NOTIFY reaches this process's resolver only through its listener; hint it
		// directly too, for a client that does not listen.
		for name := range unresolved {
			c.flows.hint(name)
		}
	}
	return ids, nil
}

// flowAttempts bounds how often Flow on abay's own pool runs again after a deadlock or
// serialization failure.
const flowAttempts = 3

// flowParentPasses bounds how often Flow locks the existing parents it has not found yet.
const flowParentPasses = 3

// insertFlow writes a validated flow on db: it locks and marks the existing parents, inserts each
// queue's jobs in queue name order and then the dependency rows. It returns, per queue, the jobs
// created unblocked, for the local wake.
func (c *Client) insertFlow(ctx context.Context, rt *runtime, db DB, flow []flowJob, queues map[string]*Queue, ids map[string]string) (map[string][]jobRecord, map[string]bool, error) {
	s := c.cfg.schema

	// Existing parents: lock them, then count those not yet passed on and mark them blocking.
	var refs []JobRef
	seen := map[JobRef]bool{}
	for _, j := range flow {
		for _, p := range j.existing {
			if !seen[p] {
				seen[p] = true
				refs = append(refs, p)
			}
		}
	}
	done := map[JobRef]bool{}
	unresolved := map[string]bool{} // queues of existing parents completed but not passed on yet
	if len(refs) > 0 {
		found := map[JobRef]bool{}
		var mark []JobRef
		// A fail rewrites a job's row, a delete and an insert of the same id. A lock that waited
		// for one finds the old row gone, and its statement cannot see the new one, so the parents
		// a pass missed are locked again by a new statement, which can.
		missing := refs
		for pass := 0; pass < flowParentPasses && len(missing) > 0; pass++ {
			names, pids := refColumns(missing)
			rows, err := db.Query(ctx, plans.LockFlowParents(s), names, pids)
			if err != nil {
				return nil, nil, err
			}
			var name, id, state string
			var blocking bool
			_, err = pgx.ForEachRow(rows, []any{&name, &id, &state, &blocking}, func() error {
				ref := JobRef{Queue: name, ID: id}
				found[ref] = true
				switch {
				case state == plans.StateCompleted && !blocking:
					done[ref] = true
				case state == plans.StateCompleted:
					unresolved[name] = true
				case !blocking:
					mark = append(mark, ref)
				}
				return nil
			})
			if err != nil {
				return nil, nil, err
			}
			missing = slices.DeleteFunc(slices.Clone(missing), func(p JobRef) bool { return found[p] })
		}
		if len(missing) > 0 {
			return nil, nil, invalidArg("Flow: parent job %s in queue %s does not exist", missing[0].ID, missing[0].Queue)
		}
		if len(mark) > 0 {
			names, pids := refColumns(mark)
			if _, err := db.Exec(ctx, plans.SetFlowBlocking(s), names, pids); err != nil {
				return nil, nil, err
			}
		}
	}

	type edge struct {
		ChildName  string `json:"child_name"`
		ChildID    string `json:"child_id"`
		ParentName string `json:"parent_name"`
		ParentID   string `json:"parent_id"`
	}
	isParent := map[string]bool{}
	byKey := map[string]flowJob{}
	for _, j := range flow {
		byKey[j.key] = j
		for _, p := range j.parents {
			isParent[p] = true
		}
	}
	var edges []edge
	byQueue := map[string][]jobRecord{}
	due := map[string][]jobRecord{}
	for _, j := range flow {
		rec := j.rec
		id := ids[j.key]
		rec.ID = &id
		pending := len(j.parents)
		for _, p := range j.parents {
			edges = append(edges, edge{ChildName: j.queue, ChildID: id, ParentName: byKey[p].queue, ParentID: ids[p]})
		}
		for _, p := range j.existing {
			edges = append(edges, edge{ChildName: j.queue, ChildID: id, ParentName: p.Queue, ParentID: p.ID})
			if !done[p] {
				pending++
			}
		}
		if pending > 0 {
			rec.Blocked, rec.PendingDependencies = true, pending
		} else {
			due[j.queue] = append(due[j.queue], rec)
		}
		rec.Blocking = isParent[j.key]
		byQueue[j.queue] = append(byQueue[j.queue], rec)
	}

	// Queues in name order, so two flows over the same queues take their index entries in one
	// order. pg-boss inserts in the order the queues first appear.
	for _, name := range slices.Sorted(maps.Keys(byQueue)) {
		q, recs := queues[name], byQueue[name]
		body, err := json.Marshal(recs)
		if err != nil {
			return nil, nil, err
		}
		// Only a queue that gets a job that can run sends its NOTIFY; a blocked job wakes nobody.
		sql := plans.InsertJobs(s, plans.InsertJobsOptions{Table: q.Table, Notify: q.Notify && len(due[name]) > 0})
		rows, err := db.Query(ctx, sql, string(body), name)
		var got []string
		if err == nil {
			got, err = pgx.CollectRows(rows, pgx.RowTo[string])
		}
		if err != nil {
			return nil, nil, c.insertError(ctx, rt, name, err)
		}
		if len(got) != len(recs) {
			return nil, nil, fmt.Errorf("%w: queue %s took %d of its %d jobs. A job ID was used twice or collided with an existing "+
				"job, or the queue's policy or a throttle slot refused a job. Nothing was created",
				ErrFlowRefused, name, len(got), len(recs))
		}
	}

	if len(edges) > 0 {
		body, err := json.Marshal(edges)
		if err != nil {
			return nil, nil, err
		}
		if _, err := db.Exec(ctx, plans.InsertDependencies(s), string(body)); err != nil {
			return nil, nil, err
		}
	}
	// An existing parent that completed but was not passed on yet may have had its pass already: one
	// that skipped it while this flow held its lock, so nothing would pass it on to the new children
	// until the next FlowInterval. Ask every listening resolver for a pass, as the parent's
	// completion did. The NOTIFY goes out when the flow commits, from a producer-only client or a
	// caller's transaction too, and not at all when it rolls back.
	if len(unresolved) > 0 {
		if _, err := db.Exec(ctx, plans.NotifyFlowQueues(s), slices.Sorted(maps.Keys(unresolved))); err != nil {
			return nil, nil, err
		}
	}
	return due, unresolved, nil
}

// refColumns splits refs into the aligned queue and id arrays the flow statements take.
func refColumns(refs []JobRef) ([]string, []string) {
	names, ids := make([]string, len(refs)), make([]string, len(refs))
	for i, r := range refs {
		names[i], ids[i] = r.Queue, r.ID
	}
	return names, ids
}

// validateFlow checks a flow as pg-boss's validateFlowJobs does (attorney.ts:271-332), with abay's
// existing parents, and builds each job's record.
func validateFlow(jobs []FlowJob) ([]flowJob, error) {
	if len(jobs) == 0 {
		return nil, invalidArg("Flow requires at least one job")
	}
	out := make([]flowJob, len(jobs))
	keys := make(map[string]bool, len(jobs))
	for i, j := range jobs {
		if j.Key == "" {
			return nil, invalidArg("Flow: each job must have a non-empty Key")
		}
		if keys[j.Key] {
			return nil, invalidArg("Flow: duplicate Key %q", j.Key)
		}
		keys[j.Key] = true
		if j.Queue == "" {
			return nil, invalidArg("Flow: job %q must have a non-empty Queue", j.Key)
		}
		if err := validQueueName(j.Queue); err != nil {
			return nil, fmt.Errorf("Flow: job %q: %w", j.Key, err)
		}
		body, err := payload(j.Data)
		if err != nil {
			return nil, fmt.Errorf("Flow: job %q: %w", j.Key, err)
		}
		rec, err := j.fields().record(body)
		if err != nil {
			return nil, fmt.Errorf("Flow: job %q: %w", j.Key, err)
		}
		out[i] = flowJob{key: j.Key, queue: j.Queue, rec: rec}
	}

	edges := 0
	for i, j := range jobs {
		for _, dep := range j.DependsOn {
			switch {
			case dep == "":
				return nil, invalidArg("Flow: job %q: DependsOn entries must be non-empty", j.Key)
			case dep == j.Key:
				return nil, invalidArg("Flow: job %q cannot depend on itself", j.Key)
			case !keys[dep]:
				return nil, invalidArg("Flow: job %q depends on %q, which is not in the flow", j.Key, dep)
			}
			if !slices.Contains(out[i].parents, dep) {
				out[i].parents = append(out[i].parents, dep)
			}
		}
		for _, p := range j.DependsOnJobs {
			if err := validQueueName(p.Queue); err != nil {
				return nil, fmt.Errorf("Flow: job %q: DependsOnJobs: %w", j.Key, err)
			}
			id, ok := plans.CanonicalUUID(p.ID)
			if !ok {
				return nil, invalidArg("Flow: job %q: DependsOnJobs: %q is not a uuid", j.Key, p.ID)
			}
			ref := JobRef{Queue: p.Queue, ID: id}
			if !slices.Contains(out[i].existing, ref) {
				out[i].existing = append(out[i].existing, ref)
			}
		}
		edges += len(out[i].parents) + len(out[i].existing)
	}
	if edges == 0 {
		return nil, invalidArg("Flow requires at least one job with DependsOn or DependsOnJobs")
	}
	if cycle := flowCycle(out); cycle != nil {
		return nil, invalidArg("Flow contains a dependency cycle: %s", strings.Join(cycle, " -> "))
	}
	return out, nil
}

// flowCycle returns a dependency cycle among the jobs, starting and ending with the same key, or
// nil. Kahn's algorithm tells whether there is one; a depth-first walk then names it, as pg-boss's
// findDependencyCycle does.
func flowCycle(jobs []flowJob) []string {
	children := map[string][]string{}
	inDegree := map[string]int{}
	for _, j := range jobs {
		inDegree[j.key] += 0
		for _, p := range j.parents {
			children[p] = append(children[p], j.key)
			inDegree[j.key]++
		}
	}
	var ready []string
	for _, j := range jobs {
		if inDegree[j.key] == 0 {
			ready = append(ready, j.key)
		}
	}
	visited := 0
	for len(ready) > 0 {
		k := ready[0]
		ready = ready[1:]
		visited++
		for _, ch := range children[k] {
			if inDegree[ch]--; inDegree[ch] == 0 {
				ready = append(ready, ch)
			}
		}
	}
	if visited == len(jobs) {
		return nil
	}

	const (
		unvisited = iota
		visiting
		finished
	)
	mark := map[string]int{}
	var path []string
	var visit func(k string) []string
	visit = func(k string) []string {
		switch mark[k] {
		case visiting:
			start := slices.Index(path, k)
			return append(slices.Clone(path[start:]), k)
		case finished:
			return nil
		}
		mark[k] = visiting
		path = append(path, k)
		for _, ch := range children[k] {
			if cycle := visit(ch); cycle != nil {
				return cycle
			}
		}
		path = path[:len(path)-1]
		mark[k] = finished
		return nil
	}
	for _, j := range jobs {
		if cycle := visit(j.key); cycle != nil {
			return cycle
		}
	}
	return nil
}

// ResolveFlow runs one flow resolver pass over every queue now, instead of waiting for the next
// interval pass, and returns how many completed parents it passed on to their children (pg-boss
// resolveFlow, navigator.ts resolveNow). It skips the resolver's claim and does not move its timer.
// It works whether or not Config.ResolveFlows is set, so a deployment that turned the resolver off
// can drive it itself. A pass already running in this client is waited for, not joined. It returns
// ErrNotStarted before Start, after Stop, and when Stop ends the pass.
func (c *Client) ResolveFlow(ctx context.Context) (int, error) {
	rt, err := c.runtime()
	if err != nil {
		return 0, err
	}
	r := c.flows.current(rt)
	if r == nil {
		return 0, ErrNotStarted
	}
	n, err := r.Resolve(ctx)
	switch {
	case err == nil:
		return n, nil
	case errors.Is(err, resolver.ErrStopped):
		return n, ErrNotStarted
	}
	return n, fmt.Errorf("abay: resolve flow: %w", err)
}

// GetDependencies returns the parents of job id in queue name: the jobs it waits for, as Flow
// recorded them, in (queue, id) order. Page through them by passing the last one of each page as
// the next call's After. A parent deleted since stays listed until the supervisor's dependency
// cleanup removes the row. Ported from pg-boss 12.41.0 (manager.ts getDependencies).
func (c *Client) GetDependencies(ctx context.Context, name, id string, opts DependencyOptions) ([]JobRef, error) {
	return c.dependencies(ctx, "GetDependencies", name, id, opts, plans.GetDependencies)
}

// GetDependents returns the children of job id in queue name: the jobs that wait for it, in
// (queue, id) order, paged as GetDependencies is. Ported from pg-boss 12.41.0 (manager.ts
// getDependents).
func (c *Client) GetDependents(ctx context.Context, name, id string, opts DependencyOptions) ([]JobRef, error) {
	return c.dependencies(ctx, "GetDependents", name, id, opts, plans.GetDependents)
}

func (c *Client) dependencies(ctx context.Context, method, name, id string, opts DependencyOptions, build func(string, bool) string) ([]JobRef, error) {
	if err := validQueueName(name); err != nil {
		return nil, err
	}
	cid, ok := plans.CanonicalUUID(id)
	if !ok {
		return nil, invalidArg("%s: %q is not a uuid", method, id)
	}
	limit := opts.Limit
	switch {
	case limit == 0:
		limit = listLimitDefault
	case limit < 1 || limit > listLimitMax:
		return nil, invalidArg("%s: Limit must be between 1 and %d, got %d", method, listLimitMax, limit)
	}
	args := []any{name, cid}
	if a := opts.After; a != nil {
		if err := validQueueName(a.Queue); err != nil {
			return nil, fmt.Errorf("%s: After: %w", method, err)
		}
		aid, ok := plans.CanonicalUUID(a.ID)
		if !ok {
			return nil, invalidArg("%s: After: %q is not a uuid", method, a.ID)
		}
		args = append(args, a.Queue, aid)
	}
	args = append(args, limit)
	rt, err := c.runtime()
	if err != nil {
		return nil, err
	}
	rows, err := rt.db(opts.DB).Query(ctx, build(c.cfg.schema, opts.After != nil), args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (JobRef, error) {
		var r JobRef
		err := row.Scan(&r.Queue, &r.ID)
		return r, err
	})
}

// flowComponent is the component that owns the flow resolver of a started client. Each Start
// builds a new one on that runtime's pool; its interval pass and hints run only with
// Config.ResolveFlows, but it is always there for ResolveFlow.
type flowComponent struct {
	mu sync.Mutex
	r  *resolver.Resolver
	rt *runtime

	// Test hooks, set before Start. noHints turns the hints off, so only the interval pass
	// releases children. beforeStart runs at the top of start, before the resolver exists.
	// onHint runs after every hint, with the queue ("" for hintAll) and whether it was handed to
	// a resolver.
	noHints     bool
	beforeStart func()
	onHint      func(queue string, taken bool)
}

func (f *flowComponent) start(c *Client, rt *runtime) error {
	if f.beforeStart != nil {
		f.beforeStart()
	}
	r, err := resolver.New(resolver.Config{
		Pool:     rt.pool,
		Schema:   c.cfg.schema,
		Interval: c.cfg.flowInterval,
		OnError: func(err error) {
			c.reportError(opError("resolve flows", "", err))
		},
		// A released child can run now or at its start time; wake this process's workers, as a
		// Send on the client's pool does. The statement's NOTIFY covers the other processes.
		OnReleased: func(due map[string]time.Duration) {
			for name, d := range due {
				c.workers.dueIn(name, d)
			}
		},
	})
	if err != nil {
		// Config.resolve checked every value, so this is a bug rather than a configuration error.
		return fmt.Errorf("abay: flow resolver: %w", err)
	}
	if c.cfg.resolveFlows {
		r.Start(rt.ctx)
	}
	f.mu.Lock()
	f.r, f.rt = r, rt
	off := f.noHints
	f.mu.Unlock()
	// The listener starts first, so its first subscribe's hintAll, and the hint of each flow
	// NOTIFY it received since, can have come before the resolver above and been dropped. One pass
	// over every queue, asked for once the resolver takes hints, covers them: a parent whose hint
	// was dropped completed before this point, and every hint from here on reaches the resolver.
	// abay addition.
	if c.cfg.resolveFlows && c.cfg.listenNotify && !off {
		r.HintAll()
	}
	return nil
}

// hint asks the resolver for a pass over queue now, because a flow parent of it completed. It
// does nothing while the resolver is not running; start covers a hint dropped before the resolver
// ran (abay addition).
func (f *flowComponent) hint(queue string) {
	f.mu.Lock()
	r, off, hook := f.r, f.noHints, f.onHint
	f.mu.Unlock()
	if r != nil && !off {
		r.Hint(queue)
	}
	if hook != nil {
		hook(queue, r != nil && !off)
	}
}

// hintAll asks the resolver for a pass over every queue now, because flow notifications may have
// been missed while the listener was not listening. It does nothing while the resolver is not
// running; start covers a call dropped before the resolver ran (abay addition).
func (f *flowComponent) hintAll() {
	f.mu.Lock()
	r, off, hook := f.r, f.noHints, f.onHint
	f.mu.Unlock()
	if r != nil && !off {
		r.HintAll()
	}
	if hook != nil {
		hook("", r != nil && !off)
	}
}

// stop stops the resolver: it disarms the timer, cancels a pass in flight and waits for it.
// Resolver.Stop takes no context, so it runs in its own goroutine and stop returns when ctx ends
// first; the pass, already cancelled, then finishes on its own.
func (f *flowComponent) stop(ctx context.Context) error {
	f.mu.Lock()
	r := f.r
	f.r, f.rt = nil, nil
	f.mu.Unlock()
	if r == nil {
		return nil
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.Stop()
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("abay: stop flow resolver: %w", ctx.Err())
	}
}

// current returns the resolver of rt, or nil when rt is no longer the live runtime.
func (f *flowComponent) current(rt *runtime) *resolver.Resolver {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.rt != rt {
		return nil
	}
	return f.r
}
