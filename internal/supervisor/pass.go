package supervisor

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dagimg-dot/abay/internal/pgdb"
	"github.com/dagimg-dot/abay/internal/plans"
	"github.com/dagimg-dot/abay/internal/schema"
)

// Operation names, as Error.Op reports them.
const (
	opReadQueues      = "read queues"
	opMonitorClaim    = "monitor claim"
	opExpireTimeout   = "expire by timeout"
	opExpireHeartbeat = "expire by heartbeat"
	opMaintainClaim   = "maintain claim"
	opReadTime        = "read time"
	opRetention       = "retention"
	opRetainedCount   = "retained count"
	opDependencies    = "dependency cleanup"
	opReleaseMaintain = "release maintain claim"
	opReduceRetained  = "reduce retained count"
	opCacheStats      = "cache stats"
	opMonitorBackoff  = "monitor backoff"
	opJobTableGarbage = "job table garbage"
	opXminHorizon     = "xmin horizon"
	opEnsurePartition = "queue stats partitions"
	opInsertStats     = "insert queue stats"
	opTrueUpStats     = "true up queue stats"
	opStatsRetention  = "queue stats retention"
	opWarnRetention   = "warning retention"
	opDeleteInstances = "delete old instances"
	opTrimInstances   = "trim dead instances"
)

// queueRef is a queue the pass works on.
type queueRef struct {
	name, table string
}

// tableGroup is the queues of one physical job table, in name order.
type tableGroup struct {
	table string
	names []string
}

// pass is one supervise pass (boss.ts:361-427). opts are a manual pass's options, zero for the
// background pass. anchor is the timer's Anchor for the background pass and nil for a manual one.
// report receives the failures of the pass's parts, which do not stop the pass; the returned error
// is a failure to read the queues or ctx's error.
func (s *Supervisor) pass(ctx context.Context, names []string, opts PassOptions, anchor func(), report func(error)) error {
	queues, err := s.readQueues(ctx, names)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return &Error{Op: opReadQueues, Err: err}
	}

	// boss.ts:370-377: today's and tomorrow's queue_stats partitions exist before any snapshot of
	// this pass is inserted. A failure is reported; the inserts that need the missing partition then
	// fail and are reported too.
	if s.cfg.persistQueueStats {
		s.ensurePartitions(ctx, report)
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}

	// boss.ts:379-386: group by table, in the order the tables first appear.
	var groups []*tableGroup
	byTable := map[string]*tableGroup{}
	for _, q := range queues {
		if err := schema.ValidateTableName(q.table); err != nil {
			report(&Error{Op: opReadQueues, Table: q.table, Queues: []string{q.name}, Err: err})
			continue
		}
		g := byTable[q.table]
		if g == nil {
			g = &tableGroup{table: q.table}
			byTable[q.table] = g
			groups = append(groups, g)
		}
		g.names = append(g.names, q.name)
	}

	// boss.ts:388-402
	for _, g := range groups {
		for chunk := range slices.Chunk(g.names, queueChunk) {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			s.monitor(ctx, g.table, chunk, report)
			if ctx.Err() != nil {
				return ctx.Err()
			}
			s.maintain(ctx, g.table, chunk, report)
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}

	// boss.ts:404-408: every claim of the pass is stamped, so the next background pass is measured
	// from here.
	if anchor != nil {
		anchor()
	}
	if s.afterAnchor != nil {
		s.afterAnchor(ctx)
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}

	// boss.ts:410-422: the backoff right after the aggregates it measures, the vacuum check, then
	// warning retention, queue_stats retention and the instance registry.
	s.applyMonitorBackoff(ctx, report)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	s.checkVacuum(ctx, report)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if s.cfg.persistWarnings {
		s.maintainWarnings(ctx, report)
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	if s.cfg.persistQueueStats {
		s.dropOldPartitions(ctx, report)
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	s.maintainInstances(ctx, report)
	if ctx.Err() != nil {
		return ctx.Err()
	}

	// boss.ts:423-426: last in the pass, since a rebuild is DDL that can run for seconds and nothing
	// time-sensitive should wait behind it. It covers the job tables of the pass's queues, or every
	// job table when there are none.
	tables := make([]string, len(groups))
	for i, g := range groups {
		tables[i] = g.table
	}
	s.reindex(ctx, tables, opts, report)
	return ctx.Err()
}

// fail reports a failed part of the pass, unless the pass's context has ended, in which case the
// error is the cancellation and the pass is about to return it.
func (s *Supervisor) fail(ctx context.Context, report func(error), op, table string, queues []string, err error) {
	if ctx.Err() != nil {
		return
	}
	report(&Error{Op: op, Table: table, Queues: queues, Err: err})
}

// timed runs one statement or one batch transaction through fn, and emits WarningSlowQuery when it
// succeeded but took longer than Config.SlowQuery (#executeQuery, boss.ts:245-269). It measures
// real time: the claim timer's clock may be a fake that does not move during I/O.
func (s *Supervisor) timed(ctx context.Context, op, table string, queues []string, sql string, args []any, fn func() error) error {
	if s.beforeStatement != nil {
		if err := s.beforeStatement(ctx, op, table, queues); err != nil {
			return err
		}
	}
	started := time.Now()
	if err := fn(); err != nil {
		return err
	}
	if elapsed := time.Since(started); elapsed > s.cfg.slowQuery || s.warnAlways {
		s.warn(WarningSlowQuery, slowQueryMessage, map[string]any{"elapsed": elapsed.Seconds(), "sql": sql, "values": args})
	}
	return nil
}

// readQueues reads the queues the pass covers, in name order (boss.ts:285, 367).
func (s *Supervisor) readQueues(ctx context.Context, names []string) ([]queueRef, error) {
	sql := plans.SupervisedQueues(s.cfg.schema, len(names) > 0)
	var args []any
	if len(names) > 0 {
		args = []any{names}
	}
	var queues []queueRef
	err := s.timed(ctx, opReadQueues, "", names, sql, args, func() error {
		rows, err := s.cfg.pool.Query(ctx, sql, args...)
		if err != nil {
			return err
		}
		queues, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (queueRef, error) {
			var q queueRef
			err := row.Scan(&q.name, &q.table)
			return q, err
		})
		return err
	})
	return queues, err
}

// monitorClaim is one row of the monitor claim: a queue this pass monitors.
type monitorClaim struct {
	name string
	// refreshStats is false while version.monitor_backoff_on is in the future. Every row of one
	// claim carries the same value.
	refreshStats bool
	pausedOn     *time.Time
	// queuedCount is the count the previous stats pass wrote.
	queuedCount int
}

// monitor claims the queues of one chunk whose monitor interval has passed, counts them unless the
// monitor backoff is in force, emits the backlog and paused-queue warnings, and fails their expired
// and heartbeat-lost jobs (#monitor, boss.ts:429-538). The backoff defers only the aggregate:
// expiry and heartbeat failure are narrow indexed updates that pin nothing, so they run either way.
func (s *Supervisor) monitor(ctx context.Context, table string, names []string, report func(error)) {
	sql := plans.TrySetQueueMonitorTime(s.cfg.schema)
	args := []any{names, s.cfg.monitorInterval.Seconds()}
	var rows []monitorClaim
	err := s.timed(ctx, opMonitorClaim, table, names, sql, args, func() error {
		res, err := s.cfg.pool.Query(ctx, sql, args...)
		if err != nil {
			return err
		}
		rows, err = pgx.CollectRows(res, func(row pgx.CollectableRow) (monitorClaim, error) {
			var c monitorClaim
			var queued int32
			err := row.Scan(&c.name, &c.refreshStats, &c.pausedOn, &queued)
			c.queuedCount = int(queued)
			return c, err
		})
		return err
	})
	if err != nil {
		s.fail(ctx, report, opMonitorClaim, table, names, err)
		return
	}
	if len(rows) == 0 || ctx.Err() != nil {
		return
	}
	slices.SortFunc(rows, func(a, b monitorClaim) int { return cmp.Compare(a.name, b.name) })
	claimed := make([]string, len(rows))
	for i, r := range rows {
		claimed[i] = r.name
	}

	// boss.ts:440-517: this pass's counts, by queue, when the aggregate ran. A failed aggregate is
	// reported, and the paused-queue warning and the sweeps still run.
	var counted map[string]int
	if rows[0].refreshStats {
		written, err := s.cacheStats(ctx, table, claimed)
		if err != nil {
			s.fail(ctx, report, opCacheStats, table, claimed, err)
		} else {
			counted = make(map[string]int, len(written))
			for _, w := range written {
				counted[w.name] = w.queuedCount
			}
			// boss.ts:476-497: one snapshot per queue this pass wrote counts for, never for a chunk
			// whose count lost the stats lock, then the true-up of the queues counted late.
			if s.cfg.persistQueueStats && len(written) > 0 {
				s.recordHistory(ctx, table, written, report)
				if ctx.Err() != nil {
					return
				}
			}
			s.warnBacklog(written)
		}
	}
	if ctx.Err() != nil {
		return
	}
	s.warnPaused(rows, counted)
	if ctx.Err() != nil {
		return
	}

	// boss.ts:526-536: timeouts, then heartbeats, each repeated while a batch comes back full.
	if err := s.expire(ctx, opExpireTimeout, table, claimed, plans.LockFailJobsByTimeout(table), plans.FailJobsByTimeout(s.cfg.schema, table)); err != nil {
		s.fail(ctx, report, opExpireTimeout, table, claimed, err)
	}
	if ctx.Err() != nil {
		return
	}
	if err := s.expire(ctx, opExpireHeartbeat, table, claimed, plans.LockFailJobsByHeartbeat(table), plans.FailJobsByHeartbeat(s.cfg.schema, table)); err != nil {
		s.fail(ctx, report, opExpireHeartbeat, table, claimed, err)
	}
}

// expire runs one expiry sweep in batches, each in its own transaction under the sweep's advisory
// lock, until a batch picks fewer than ExpiryBatchSize jobs (#repeatWhileFull and #expiryBatch,
// boss.ts:574-584).
func (s *Supervisor) expire(ctx context.Context, op, table string, queues []string, lock, sql string) error {
	limit := s.cfg.expiryBatchSize
	args := []any{queues, limit}
	for ctx.Err() == nil {
		var picked int
		err := s.timed(ctx, op, table, queues, sql, args, func() error {
			return pgdb.Locked(ctx, s.cfg.pool, s.cfg.schema, lock, func(tx pgx.Tx) error {
				return tx.QueryRow(ctx, sql, args...).Scan(&picked)
			})
		})
		if err != nil {
			return err
		}
		if picked > 0 {
			s.expired(queues)
		}
		if picked < limit {
			return nil
		}
	}
	return ctx.Err()
}

// maintain claims the queues of one chunk whose maintenance interval has passed and runs the
// retention sweep and dependency cleanup of each (#maintain, boss.ts:586-612). Unlike pg-boss, a
// queue whose work fails is reported and the next queue is still maintained. Every claimed queue
// that did not finish, by failure or because the pass was cancelled, is handed back so it is due
// again on the next pass.
func (s *Supervisor) maintain(ctx context.Context, table string, names []string, report func(error)) {
	sql := plans.TrySetQueueDeletionTime(s.cfg.schema)
	args := []any{names, s.cfg.maintenanceInterval.Seconds()}
	type claim struct{ name, claimedOn string }
	var claims []claim
	err := s.timed(ctx, opMaintainClaim, table, names, sql, args, func() error {
		rows, err := s.cfg.pool.Query(ctx, sql, args...)
		if err != nil {
			return err
		}
		claims, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (claim, error) {
			var c claim
			err := row.Scan(&c.name, &c.claimedOn)
			return c, err
		})
		return err
	})
	if err != nil {
		s.fail(ctx, report, opMaintainClaim, table, names, err)
		return
	}
	if len(claims) == 0 {
		return
	}
	slices.SortFunc(claims, func(a, b claim) int { return cmp.Compare(a.name, b.name) })
	// One statement stamps every queue it claims with the same time (boss.ts:593-594).
	claimedOn := claims[0].claimedOn

	var unfinished []string
	for i, c := range claims {
		if ctx.Err() != nil {
			for _, rest := range claims[i:] {
				unfinished = append(unfinished, rest.name)
			}
			break
		}
		done, err := s.maintainQueue(ctx, table, c.name)
		if e := (*Error)(nil); errors.As(err, &e) {
			s.fail(ctx, report, e.Op, table, e.Queues, e.Err)
		}
		if !done {
			unfinished = append(unfinished, c.name)
		}
	}
	if len(unfinished) > 0 {
		s.release(ctx, table, unfinished, claimedOn)
	}
}

// release hands back the maintenance claims of queues the pass did not finish (boss.ts:601-610).
// It runs on a detached context, since a stop is one of the reasons it runs, and reports a failure
// through Config.OnError, as pg-boss emits it rather than failing the pass.
func (s *Supervisor) release(ctx context.Context, table string, queues []string, claimedOn string) {
	dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), detachedTimeout)
	defer cancel()
	sql := plans.ReleaseQueueDeletionTime(s.cfg.schema)
	args := []any{queues, claimedOn}
	err := s.timed(dctx, opReleaseMaintain, table, queues, sql, args, func() error {
		_, err := s.cfg.pool.Exec(dctx, sql, args...)
		return err
	})
	if err != nil {
		s.reportError(&Error{Op: opReleaseMaintain, Table: table, Queues: queues, Err: err})
	}
}

// walkBatch is one batch's result row.
type walkBatch struct {
	cursor                             *string
	deleted, deletedRetained, retained int
}

// maintainQueue runs the retention sweep and the dependency cleanup of one queue and reports
// whether every walk covered the whole queue (#maintainQueue, boss.ts:616-654). An error is an
// *Error.
func (s *Supervisor) maintainQueue(ctx context.Context, table, name string) (bool, error) {
	queues := []string{name}
	sch := s.cfg.schema

	// boss.ts:625-626: the sweep counts the completed and cancelled jobs that finished by
	// DELTA_LAG before it started.
	var nowMillis float64
	timeSQL := plans.GetTime(sch)
	err := s.timed(ctx, opReadTime, table, queues, timeSQL, nil, func() error {
		return s.cfg.pool.QueryRow(ctx, timeSQL).Scan(&nowMillis)
	})
	if err != nil {
		return false, &Error{Op: opReadTime, Table: table, Queues: queues, Err: err}
	}
	retainedBefore := nowMillis - plans.DeltaLagSeconds*1000

	var tally walkBatch
	batch := s.cfg.walkBatchSize
	done, walkErr := s.walk(ctx, opRetention, table, name, plans.LockDeletion(table),
		func(after bool) string { return plans.Deletion(sch, table, after) },
		func(after string) []any {
			if after == "" {
				return []any{name, batch, retainedBefore}
			}
			return []any{name, batch, retainedBefore, after}
		},
		func(row pgx.Row, b *walkBatch) error {
			return row.Scan(&b.cursor, &b.deleted, &b.deletedRetained, &b.retained)
		},
		&tally)

	// boss.ts:632-643: a walk that a stop or a failed batch cut short has not counted what it kept,
	// so it only takes what it deleted off the counts. A failed update is reported and does not hide
	// the walk's own error; the next full walk sets the count.
	if !done && tally.deleted > 0 {
		s.reduceRetained(ctx, table, name, tally.deletedRetained, tally.deleted)
	}
	if walkErr != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		return false, &Error{Op: opRetention, Table: table, Queues: queues, Err: walkErr}
	}

	// boss.ts:645-648: only a walk that covered the whole queue has counted all of what it kept.
	if done {
		sql := plans.SetRetainedCount(sch, table)
		args := []any{name, tally.retained, retainedBefore}
		err := s.timed(ctx, opRetainedCount, table, queues, sql, args, func() error {
			_, err := s.cfg.pool.Exec(ctx, sql, args...)
			return err
		})
		if err != nil {
			return false, &Error{Op: opRetainedCount, Table: table, Queues: queues, Err: err}
		}
	}

	// boss.ts:650-653
	all := done
	for _, side := range []plans.DependencySide{plans.DependencyChild, plans.DependencyParent} {
		covered, err := s.walk(ctx, opDependencies, table, name, plans.LockCleanupDependencies(table),
			func(after bool) string { return plans.CleanupDependencies(sch, table, side, after) },
			func(after string) []any {
				if after == "" {
					return []any{name, batch}
				}
				return []any{name, batch, after}
			},
			func(row pgx.Row, b *walkBatch) error {
				return row.Scan(&b.cursor, &b.deleted)
			},
			nil)
		if err != nil {
			if ctx.Err() != nil {
				return false, ctx.Err()
			}
			return false, &Error{Op: opDependencies, Table: table, Queues: queues, Err: err}
		}
		all = all && covered
	}
	return all, nil
}

// reduceRetained takes the jobs a partial retention walk deleted off the queue's cached counts
// (reduceRetainedCount, plans.ts:4425-4432). It runs on a detached context, since a stop is one of
// the reasons a walk is partial, and reports a failure through Config.OnError.
func (s *Supervisor) reduceRetained(ctx context.Context, table, name string, retained, deleted int) {
	dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), detachedTimeout)
	defer cancel()
	sql := plans.ReduceRetainedCount(s.cfg.schema)
	args := []any{name, retained, deleted}
	err := s.timed(dctx, opReduceRetained, table, []string{name}, sql, args, func() error {
		_, err := s.cfg.pool.Exec(dctx, sql, args...)
		return err
	})
	if err != nil {
		s.reportError(&Error{Op: opReduceRetained, Table: table, Queues: []string{name}, Err: err})
	}
}

// walk runs one queue's walk a batch at a time, each batch in its own transaction under lock,
// carrying each batch's cursor into the next until a batch returns none, and reports whether it got
// there (#walk, boss.ts:661-682). tally, when not nil, totals the counts of the batches that
// committed, so it holds them even when a later batch fails. A cancelled context ends the walk
// between batches with ctx's error.
func (s *Supervisor) walk(ctx context.Context, op, table, name, lock string,
	sqlFor func(after bool) string, argsFor func(after string) []any,
	scan func(pgx.Row, *walkBatch) error, tally *walkBatch,
) (bool, error) {
	queues := []string{name}
	after := ""
	for ctx.Err() == nil {
		sql := sqlFor(after != "")
		args := argsFor(after)
		var b walkBatch
		err := s.timed(ctx, op, table, queues, sql, args, func() error {
			return pgdb.Locked(ctx, s.cfg.pool, s.cfg.schema, lock, func(tx pgx.Tx) error {
				return scan(tx.QueryRow(ctx, sql, args...), &b)
			})
		})
		if err != nil {
			return false, err
		}
		if tally != nil {
			tally.deleted += b.deleted
			tally.deletedRetained += b.deletedRetained
			tally.retained += b.retained
		}
		if b.cursor == nil {
			return true, nil
		}
		after = *b.cursor
	}
	return false, ctx.Err()
}

// maintainWarnings deletes the warnings older than WarningRetentionDays (#maintainWarnings,
// boss.ts:299-306). Every pass of every instance with PersistWarnings runs it, without a claim, as
// in pg-boss. A failure is reported and the pass goes on; in pg-boss it rejects the pass.
func (s *Supervisor) maintainWarnings(ctx context.Context, report func(error)) {
	sql := plans.DeleteOldWarnings(s.cfg.schema)
	args := []any{s.cfg.warningRetention}
	err := s.timed(ctx, opWarnRetention, "", nil, sql, args, func() error {
		_, err := s.cfg.pool.Exec(ctx, sql, args...)
		return err
	})
	if err != nil {
		s.fail(ctx, report, opWarnRetention, "", nil, err)
	}
}

// maintainInstances deletes the registry rows whose heartbeat has not moved for
// plans.InstanceRetentionDays, then keeps the newest plans.InstanceDeadKept dead rows in all
// (#maintainInstances, boss.ts:308-317). It runs whether or not this instance registers, since the
// registry is the database's. A failure is reported and the pass goes on, since a role granted
// privileges table by table may have none on the instance table. Unlike pg-boss, a failed delete
// does not skip the trim.
func (s *Supervisor) maintainInstances(ctx context.Context, report func(error)) {
	steps := []struct {
		op, sql string
		args    []any
	}{
		{opDeleteInstances, plans.DeleteOldInstances(s.cfg.schema), []any{plans.InstanceRetentionDays}},
		{opTrimInstances, plans.TrimDeadInstances(s.cfg.schema), []any{plans.InstanceDeadKept}},
	}
	for _, st := range steps {
		err := s.timed(ctx, st.op, "", nil, st.sql, st.args, func() error {
			_, err := s.cfg.pool.Exec(ctx, st.sql, st.args...)
			return err
		})
		if err != nil {
			s.fail(ctx, report, st.op, "", nil, err)
		}
		if ctx.Err() != nil {
			return
		}
	}
}
