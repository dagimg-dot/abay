package abay

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dagimg-dot/abay/internal/pgdb"
	"github.com/dagimg-dot/abay/internal/plans"
)

// GroupLimit is how many jobs of one concurrency group (SendOptions.Group) may run at once. Jobs
// without a group are never limited.
type GroupLimit struct {
	// Default is the limit of a group whose jobs have no tier, or a tier Tiers does not name. At
	// least 1; required.
	Default int

	// Tiers maps a tier name (Group.Tier) to the limit that applies instead of Default to the jobs
	// of that tier. Names must not be empty, and each limit is at least 1. Optional.
	Tiers map[string]int
}

// groupSpec is a validated GroupLimit.
type groupSpec struct {
	def   int
	tiers map[string]int
	// tiersJSON is tiers as the JSON text bound to the fetch, "" without tiers.
	tiersJSON string
	// max is the largest limit of any tier, the default included.
	max int
}

// resolveGroupLimit validates a GroupLimit option named name. A nil option is no limit.
func resolveGroupLimit(name string, g *GroupLimit) (*groupSpec, error) {
	if g == nil {
		return nil, nil
	}
	if g.Default < 1 {
		return nil, invalidArg("%s.Default must be at least 1, got %d", name, g.Default)
	}
	s := &groupSpec{def: g.Default, max: g.Default}
	if len(g.Tiers) > 0 {
		s.tiers = make(map[string]int, len(g.Tiers))
		for _, tier := range slices.Sorted(maps.Keys(g.Tiers)) {
			limit := g.Tiers[tier]
			if tier == "" {
				return nil, invalidArg("%s.Tiers names must not be empty", name)
			}
			if limit < 1 {
				return nil, invalidArg("%s.Tiers[%q] must be at least 1, got %d", name, tier, limit)
			}
			s.tiers[tier] = limit
			s.max = max(s.max, limit)
		}
		b, err := json.Marshal(s.tiers)
		if err != nil {
			return nil, err
		}
		s.tiersJSON = string(b)
	}
	return s, nil
}

// limit is the limit for a job of tier.
func (g *groupSpec) limit(tier string) int {
	if l, ok := g.tiers[tier]; ok && tier != "" {
		return l
	}
	return g.def
}

// FetchOptions configures Fetch.
type FetchOptions struct {
	// DB runs the fetch instead of abay's pool, for example a caller's pgx.Tx: the claim then
	// commits or rolls back with that transaction.
	DB DB

	// BatchSize is the most jobs one fetch claims. Default 1; at least 1.
	BatchSize int

	// IncludeMetadata reads every column of the claimed jobs (Job.HasMetadata).
	IncludeMetadata bool

	// IgnoreStartAfter also claims jobs whose start time has not come yet.
	IgnoreStartAfter bool

	// MinPriority and MaxPriority, when set, claim only jobs whose priority is within these bounds,
	// for example to reserve workers for urgent jobs. MinPriority must not exceed MaxPriority. On a
	// key_strict_fifo queue they cannot skip a key's head: a key whose next job is out of bounds
	// yields nothing.
	MinPriority *int
	MaxPriority *int

	// GroupConcurrency, when set, claims a job of a concurrency group only while fewer active jobs
	// of its group than the group's limit exist, counted across every process. Jobs without a group
	// are not limited. See Fetch for how concurrent fetches keep to the limit, and when they cannot.
	GroupConcurrency *GroupLimit
}

// fetchSpec is a validated FetchOptions.
type fetchSpec struct {
	limit            int
	includeMetadata  bool
	ignoreStartAfter bool
	minPriority      *int
	maxPriority      *int
	group            *groupSpec
	// ignoreGroups are groups whose jobs this fetch skips: a worker's groups at their local limit.
	ignoreGroups []string
}

// Fetch claims up to BatchSize jobs of a queue that are ready to run: created or waiting for a
// retry, not blocked, due, and allowed by the queue's policy. They become active, with RetryCount
// raised by one when the job ran before. Jobs are claimed in priority order, then oldest first;
// the jobs of one batch come back in no particular order. An empty result with a nil error means
// nothing was ready, the queue is paused, or a concurrent fetch won a policy slot this one also
// reached. A queue that does not exist is ErrQueueNotFound.
//
// With GroupConcurrency, a job whose group already has as many active jobs as its limit is skipped,
// and a batch takes no more of a group than it has free slots. Fetches that run at once cannot see
// each other's claims, so they can claim past a limit together. Each fetch counts its groups again
// once its claim has committed and gives the jobs past a limit back before returning, from the end
// of the batch. A given-back job returns to created without spending an attempt. A fetch that gave
// back its whole batch waits a random 0 to 50 ms and tries again, at most three times in all, and a
// give-back wakes this process's workers and, on a queue with Notify set, sends a NOTIFY. A job the
// queue's policy refuses to take back stays claimed and is returned.
//
// With DB the give-back runs in that transaction, each restore inside a savepoint of its own, so a
// refused restore leaves the transaction usable. A DB that cannot begin a transaction or savepoint
// returns an error for a refused restore instead, since a transaction around it is aborted. The
// fetch is not tried again inside DB. Other fetches cannot see its claim until the transaction
// commits, so the group can exceed its limit there (as in pg-boss).
//
// Settle each job with Complete or Fail (or Cancel, DeleteJob) before its ExpireIn passes, and Touch
// it within its Heartbeat when it has one; otherwise the supervisor fails it.
func (c *Client) Fetch(ctx context.Context, name string, opts FetchOptions) ([]*Job, error) {
	if err := validQueueName(name); err != nil {
		return nil, err
	}
	spec := fetchSpec{
		limit:            opts.BatchSize,
		includeMetadata:  opts.IncludeMetadata,
		ignoreStartAfter: opts.IgnoreStartAfter,
		minPriority:      opts.MinPriority,
		maxPriority:      opts.MaxPriority,
	}
	switch {
	case spec.limit == 0:
		spec.limit = 1
	case spec.limit < 0:
		return nil, invalidArg("BatchSize must be an integer > 0, got %d", spec.limit)
	}
	if spec.minPriority != nil && spec.maxPriority != nil && *spec.minPriority > *spec.maxPriority {
		return nil, invalidArg("MinPriority must be <= MaxPriority")
	}
	group, err := resolveGroupLimit("GroupConcurrency", opts.GroupConcurrency)
	if err != nil {
		return nil, err
	}
	spec.group = group
	rt, err := c.runtime()
	if err != nil {
		return nil, err
	}
	q, err := c.resolveQueue(ctx, rt, name)
	if err != nil {
		return nil, err
	}
	return rt.fetchers.get(name).fetch(ctx, c, rt, opts.DB, q, spec)
}

// fetchers holds one queueFetcher per queue name for the life of a runtime.
type fetchers struct {
	mu sync.Mutex
	m  map[string]*queueFetcher
}

func newFetchers() *fetchers { return &fetchers{m: map[string]*queueFetcher{}} }

func (f *fetchers) get(name string) *queueFetcher {
	f.mu.Lock()
	defer f.mu.Unlock()
	qf, ok := f.m[name]
	if !ok {
		qf = &queueFetcher{name: name}
		f.m[name] = qf
	}
	return qf
}

// queueFetcher claims jobs from one queue. Every fetch of a queue, by Fetch and by workers, goes
// through its fetch method, which is the one place a claim strategy lives: pg-boss 12.41.0's single
// statement, and with group concurrency its give-back after the claim commits. Strategies that keep
// state between claims of a queue (a bounded window over a skipped group's backlog) belong here too.
type queueFetcher struct {
	name string
}

// giveBackAttempts is how many times a fetch with group concurrency runs when every attempt gives
// back its whole batch (pg-boss manager.ts #fetch: attempt < 3).
const giveBackAttempts = 3

// giveBackJitter is the bound of the random wait before a fetch that gave back its whole batch tries
// again, so fetches that raced do not race again (pg-boss: Math.random() * 50 ms).
const giveBackJitter = 50 * time.Millisecond

// fetchDeadlockAttempts bounds how often a fetch on abay's own pool claims again after a deadlock.
const fetchDeadlockAttempts = 3

// fetch claims a batch on override, or on the runtime's pool when override is nil. With group
// concurrency it then gives back what it claimed past a limit (pg-boss manager.ts #fetch).
func (f *queueFetcher) fetch(ctx context.Context, c *Client, rt *runtime, override DB, q *Queue, spec fetchSpec) ([]*Job, error) {
	db := rt.db(override)
	for attempt := 1; ; attempt++ {
		jobs, err := f.claim(ctx, c, db, q, spec)
		// Two fetches that claim jobs of several policy keys add their entries to the policy's unique
		// index in different orders, and can deadlock. On abay's own pool the aborted statement
		// claimed nothing, so it runs again; one that keeps deadlocking is an empty fetch, as a
		// unique violation is. In a caller's transaction the deadlock aborted the transaction, so it
		// is returned.
		for try := 1; err != nil && override == nil && pgdb.SQLState(err) == pgdb.CodeDeadlockDetected; try++ {
			if try == fetchDeadlockAttempts {
				return nil, nil
			}
			jobs, err = f.claim(ctx, c, db, q, spec)
		}
		if err != nil || spec.group == nil {
			return jobs, err
		}
		if h := c.workers.hooks.afterClaim; h != nil {
			h(q.Name, attempt, jobs)
		}
		excess, err := overLimit(ctx, c, db, q, spec.group, jobs)
		if err != nil {
			if override == nil {
				c.release(rt, q, jobs, nil)
			}
			return nil, err
		}
		if len(excess) == 0 {
			return jobs, nil
		}
		given, err := c.giveBack(ctx, db, override != nil, q, excess)
		if err != nil {
			if override == nil {
				c.release(rt, q, jobs, given)
			}
			return nil, err
		}
		kept := slices.DeleteFunc(jobs, func(j *Job) bool { return given[j.ID] })

		// Fetches that raced can all give back. A random pause before trying again lets one win.
		// Not inside the caller's transaction: the jobs given back are its own, so it would claim
		// them again.
		if len(kept) == 0 && attempt < giveBackAttempts && override == nil {
			t := time.NewTimer(rand.N(giveBackJitter))
			select {
			case <-t.C:
				continue
			case <-ctx.Done():
				t.Stop()
				return nil, ctx.Err()
			}
		}

		// Every racing fetch may have given its jobs back, and a restore sends no NOTIFY of its own.
		// Ask for another round before the free slot waits out a polling interval. A batch that kept
		// other jobs asks too, because its given-back jobs wait the same way.
		if len(given) > 0 {
			if q.Notify {
				if _, err := db.Exec(ctx, plans.NotifyQueue(c.cfg.schema), q.Name); err != nil {
					// In a caller's transaction the failed statement aborted it. On abay's own pool
					// the claim and the give-back are committed and the jobs kept are this fetch's:
					// the NOTIFY is only a wakeup, so its failure is reported and they are returned.
					if override != nil {
						return nil, err
					}
					c.reportError(opError("fetch: notify", q.Name, err))
				}
			}
			// A caller's transaction has not committed the restore yet.
			if override == nil {
				c.workers.wakeQueue(q.Name)
			}
		}
		return kept, nil
	}
}

// fetchReleaseTimeout bounds release's give-back.
const fetchReleaseTimeout = 5 * time.Second

// release gives back, on the runtime's pool, the jobs a fetch claimed and committed but cannot
// return because a statement after the claim failed, so they do not sit active until they expire.
// Jobs in given went back already. As the fetch's own give-back does, it then sends the queue's
// NOTIFY and wakes this process's workers, since a restore sends no NOTIFY of its own. It runs
// apart from the fetch's context, which may be what ended the fetch, and a failure goes to OnError:
// the jobs then expire as before. abay addition.
func (c *Client) release(rt *runtime, q *Queue, jobs []*Job, given map[string]bool) {
	rest := slices.DeleteFunc(slices.Clone(jobs), func(j *Job) bool { return given[j.ID] })
	if len(rest) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(rt.ctx, fetchReleaseTimeout)
	defer cancel()
	back, err := c.giveBack(ctx, rt.pool, false, q, rest)
	if err != nil {
		c.reportError(opError("fetch: give back after a failed fetch", q.Name, err))
	}
	if len(back)+len(given) == 0 {
		return
	}
	if q.Notify {
		if _, err := rt.pool.Exec(ctx, plans.NotifyQueue(c.cfg.schema), q.Name); err != nil {
			c.reportError(opError("fetch: notify", q.Name, err))
		}
	}
	c.workers.wakeQueue(q.Name)
}

// claim runs one fetch statement.
func (f *queueFetcher) claim(ctx context.Context, c *Client, db DB, q *Queue, spec fetchSpec) ([]*Job, error) {
	o := plans.FetchOptions{
		Table:            q.Table,
		Policy:           string(q.Policy),
		Limit:            spec.limit,
		IncludeMetadata:  spec.includeMetadata,
		IgnoreStartAfter: spec.ignoreStartAfter,
		IgnoreGroups:     len(spec.ignoreGroups) > 0,
		MinPriority:      spec.minPriority != nil,
		MaxPriority:      spec.maxPriority != nil,
	}
	args := []any{q.Name, spec.limit}
	if o.IgnoreGroups {
		args = append(args, spec.ignoreGroups)
	}
	if g := spec.group; g != nil {
		o.GroupConcurrency, o.GroupTiers, o.GroupLimitOne = true, g.tiersJSON != "", g.def == 1
		args = append(args, g.def)
		if o.GroupTiers {
			args = append(args, g.tiersJSON)
		}
	}
	if spec.minPriority != nil {
		args = append(args, *spec.minPriority)
	}
	if spec.maxPriority != nil {
		args = append(args, *spec.maxPriority)
	}
	scan := scanJobMin
	if spec.includeMetadata {
		scan = scanJobAll
	}
	rows, err := db.Query(ctx, plans.FetchNextJob(c.cfg.schema, o), args...)
	var jobs []*Job
	if err == nil {
		jobs, err = pgx.CollectRows(rows, scan)
	}
	if err != nil {
		// A unique violation means a concurrent fetch claimed a policy slot this one also reached
		// (two jobs of one singleton key). That is an empty fetch, not a failure; anything else is
		// returned.
		if pgdb.IsUniqueViolation(err) {
			return nil, nil
		}
		return nil, err
	}
	return jobs, nil
}

// overLimit returns the ids of the jobs of a batch that took their group past its limit. The fetch
// statement cannot see a concurrent claim until it commits. This count runs after the claim
// committed, so of two racing fetches at least the later count sees both. It walks the batch from
// the end, so where the jobs came back in claim order the first-ranked are kept (pg-boss
// manager.ts #fetch).
func overLimit(ctx context.Context, c *Client, db DB, q *Queue, g *groupSpec, jobs []*Job) ([]*Job, error) {
	var groups []string
	for _, j := range jobs {
		if j.GroupID != "" && !slices.Contains(groups, j.GroupID) {
			groups = append(groups, j.GroupID)
		}
	}
	if len(groups) == 0 {
		return nil, nil
	}
	rows, err := db.Query(ctx, plans.GetActiveGroupCounts(c.cfg.schema, q.Table), q.Name, groups)
	if err != nil {
		return nil, err
	}
	active := map[string]int{}
	var group string
	var count int
	if _, err := pgx.ForEachRow(rows, []any{&group, &count}, func() error {
		active[group] = count
		return nil
	}); err != nil {
		return nil, err
	}
	var excess []*Job
	for _, j := range slices.Backward(jobs) {
		if j.GroupID == "" {
			continue
		}
		if n := active[j.GroupID]; n > g.limit(j.GroupTier) {
			excess = append(excess, j)
			active[j.GroupID] = n - 1
		}
	}
	return excess, nil
}

// giveBack restores claimed jobs to created without spending an attempt, at the attempt they were
// claimed at, and returns the ids that went back. A policy index can refuse a job its way back (a
// stately key whose created slot filled after the claim), and one refusal fails the whole
// statement, so on a unique violation each job is tried alone and the refused ones stay claimed
// (pg-boss manager.ts #giveBack).
//
// On a caller's DB that can begin a transaction (a pgx.Tx begins a savepoint), each restore runs
// inside its own, so a refusal rolls back only that restore and the caller's transaction stays
// usable. abay addition: pg-boss runs the restore on the caller's transaction itself, where the
// first refusal aborts it. A caller's DB that cannot begin one gets that refusal back as an error,
// since a surrounding transaction is aborted by then.
func (c *Client) giveBack(ctx context.Context, db DB, callerDB bool, q *Queue, jobs []*Job) (map[string]bool, error) {
	sql := plans.RestoreJobs(c.cfg.schema, q.Table)
	beginner, nested := db.(pgdb.Beginner)
	nested = nested && callerDB
	restore := func(js []*Job) error {
		ids, attempts := make([]string, len(js)), make([]int, len(js))
		for i, j := range js {
			ids[i], attempts[i] = j.ID, j.RetryCount
		}
		pairs := plans.AttemptPairs(ids, attempts)
		if nested {
			return pgdb.InTx(ctx, beginner, func(tx pgx.Tx) error {
				_, err := tx.Exec(ctx, sql, q.Name, ids, pairs)
				return err
			})
		}
		_, err := db.Exec(ctx, sql, q.Name, ids, pairs)
		return err
	}
	given := make(map[string]bool, len(jobs))
	err := restore(jobs)
	if err == nil {
		for _, j := range jobs {
			given[j.ID] = true
		}
		return given, nil
	}
	if !pgdb.IsUniqueViolation(err) {
		return nil, err
	}
	if callerDB && !nested {
		return nil, fmt.Errorf("abay: fetch: giving back jobs claimed past a group limit failed, "+
			"and a transaction around the fetch is aborted: %w", err)
	}
	if len(jobs) == 1 {
		return given, nil
	}
	for _, j := range jobs {
		switch err := restore([]*Job{j}); {
		case err == nil:
			given[j.ID] = true
		case !pgdb.IsUniqueViolation(err):
			return given, err
		}
	}
	return given, nil
}
