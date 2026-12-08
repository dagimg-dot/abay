package supervisor

import (
	"context"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dagimg-dot/abay/internal/pgdb"
	"github.com/dagimg-dot/abay/internal/plans"
	"github.com/dagimg-dot/abay/internal/schema"
)

// The kinds of the warnings the statistics part of the pass emits (WARNING_TYPES, boss.ts:34-42).
// Each data key is listed on the constant.
const (
	// WarningQueueBacklog is emitted for each queue a stats pass counted with more queued (created
	// and retry) jobs than its threshold: the queue's warning_queued, else Config.WarningQueueSize.
	// Data holds "name", "queuedCount", "warningQueueSize" (the queue's own setting, 0 when unset),
	// "pinSeconds" and "threshold" (the threshold applied, an abay addition).
	WarningQueueBacklog = "queue_backlog"
	// WarningQueuePaused is emitted for a monitored queue that is paused and holds queued jobs. Data
	// holds "name", "pausedOn" (time.Time) and "queuedCount".
	WarningQueuePaused = "queue_paused"
	// WarningMonitorBackoff is emitted when a pass's stats aggregates pinned the horizon long enough
	// that the next aggregate is deferred. Data holds "elapsedSeconds", "naptimeSeconds",
	// "backoffSeconds" (float64) and "backoffUntil" (time.Time).
	WarningMonitorBackoff = "monitor_backoff"
	// WarningXminHorizon is emitted when a vacuum ran on a job table over its autovacuum budget and
	// reclaimed nothing, and a horizon holder old enough to explain it exists. Data holds "source",
	// "holder", "holderClass", "holderPid", "holderApplicationName", "holderUserName",
	// "holderState", "holderTransactionSeconds", "self", "opaqueBackends", "transactions", "table",
	// "liveTuples", "deadTuples", "budget", "vacuumAgeSeconds", "tables",
	// "oldestTransactionSeconds" and "unreadableSources". "self" is true when the holder is this
	// connection's application_name, or both carry the "abay:" names of registered instances. It is
	// also emitted once, with "type", "instance" (Config.InstanceID) and "error", when this role can
	// read none of the horizon sources.
	WarningXminHorizon = "xmin_horizon"
	// WarningAutovacuumDisabled is emitted when a job table with autovacuum_enabled = false is over
	// its autovacuum budget and its dead rows grew with no vacuum between two passes. Data holds
	// "table", "tables", "liveTuples", "deadTuples", "budget" and "vacuumAgeSeconds".
	WarningAutovacuumDisabled = "autovacuum_disabled"
)

// DefaultWarningQueueSize is the backlog threshold of a queue without its own (WARNINGS.LARGE_QUEUE,
// boss.ts:18).
const DefaultWarningQueueSize = 10000

// pausedWarningInterval is how often warnPaused repeats WarningQueuePaused for a queue that stays
// paused (PAUSED_WARNING_INTERVAL_MS, boss.ts:32).
const pausedWarningInterval = time.Hour

// Warning messages (WARNINGS, boss.ts:16-30).
const (
	largeQueueMessage     = "Warning: large queue backlog"
	pausedQueueMessage    = "Warning: paused queue holds jobs"
	xminHorizonMessage    = "Warning: the database transaction horizon is pinned, so completed jobs cannot be cleaned up"
	autovacuumMessage     = "Warning: autovacuum is disabled, so nothing is reclaiming completed jobs"
	monitorBackoffMessage = "Warning: queue monitoring spent long enough scanning the job table to risk holding back autovacuum, so the next stats refresh is deferred"
)

// xminHolders names each horizon source's holder class so an operator knows what to look for
// (XMIN_HOLDERS, boss.ts:46-52).
var xminHolders = map[plans.XminSource]string{
	plans.XminBackends:     "a backend holding an open transaction",
	plans.XminSlots:        "a replication slot",
	plans.XminSlotsCatalog: "a replication slot (catalog xmin)",
	plans.XminStandbys:     "a standby with hot_standby_feedback enabled",
	plans.XminPrepared:     "a prepared transaction",
}

// statsRow is one queue a stats aggregate wrote counts for.
type statsRow struct {
	name             string
	queuedCount      int
	warningQueueSize int
	// trueUp is set, with PersistQueueStats, when jobs committed after the pass that counted their
	// window, so the recorded snapshots fall short of them.
	trueUp     bool
	pinSeconds float64
}

// pausedWarned is the pause warnPaused last warned about for a queue, and when.
type pausedWarned struct {
	pausedOn, at time.Time
}

// garbageSeen is a job table's dead rows and last vacuum as the previous pass saw them while it was
// over its autovacuum budget.
type garbageSeen struct {
	deadTuples int64
	lastVacuum float64
}

// tableGarbage is one job table's garbage, as two consecutive passes saw it.
type tableGarbage struct {
	name                   string
	liveTuples, deadTuples int64
	budget                 float64
	vacuumAgeSeconds       *int64
	lastVacuum             float64
}

// vacuumState is what the statistics part of the pass keeps between passes on this instance. Only
// the pass in flight touches it, and passes never overlap (Supervisor.sem).
type vacuumState struct {
	// statsSeconds is how long this pass's stats aggregates pinned the horizon, summed over every
	// table and chunk (#statsElapsedSeconds, boss.ts:179-185).
	statsSeconds float64
	// warnedPaused is, by queue, the pause last warned about (#warnedPaused, boss.ts:160).
	warnedPaused map[string]pausedWarned
	// garbage is, by job table, the evidence the vacuum check compares against (#garbageEvidence).
	garbage map[string]garbageSeen
	// warnedXmin and warnedAutovacuum latch their warning for the length of an episode.
	warnedXmin, warnedAutovacuum bool
	// xminSources are the horizon sources this role can read, once narrowed after a failure;
	// xminNarrowed says whether they were (#xminHorizonSources).
	xminSources  []plans.XminSource
	xminNarrowed bool
}

func newVacuumState() vacuumState {
	return vacuumState{warnedPaused: map[string]pausedWarned{}, garbage: map[string]garbageSeen{}}
}

// cacheStats counts the claimed queues of one chunk and writes the counts to their rows
// (cacheQueueStats, boss.ts:448-474). It returns the queues it wrote, none when another instance
// held the stats lock (the statement then handed back their monitor claim). When it wrote counts,
// it adds the server's measure of how long the aggregate pinned the horizon to this pass's total,
// or the client's elapsed time when no row carries one.
func (s *Supervisor) cacheStats(ctx context.Context, table string, names []string) ([]statsRow, error) {
	persist := s.cfg.persistQueueStats
	sql := plans.CacheQueueStats(s.cfg.schema, table, persist)
	args := []any{names, pgdb.AdvisoryLockName(s.cfg.schema, plans.LockQueueStats)}
	if persist {
		// boss.ts:451-453: a pass needs both timers, so passes are as far apart as the longer.
		pass := max(s.cfg.monitorInterval, s.cfg.superviseInterval)
		args = append(args, plans.DeltaResetMax(int(pass/time.Second)))
	}
	var written []statsRow
	started := time.Now()
	err := s.timed(ctx, opCacheStats, table, names, sql, args, func() error {
		return pgdb.Transaction(ctx, s.cfg.pool, func(tx pgx.Tx) error {
			rows, err := tx.Query(ctx, sql, args...)
			if err != nil {
				return err
			}
			written, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (statsRow, error) {
				var r statsRow
				var queued, warning int32
				dest := []any{&r.name, &queued, &warning, &r.pinSeconds}
				if persist {
					dest = []any{&r.name, &queued, &warning, &r.trueUp, &r.pinSeconds}
				}
				err := row.Scan(dest...)
				r.queuedCount, r.warningQueueSize = int(queued), int(warning)
				return r, err
			})
			return err
		})
	})
	if err != nil {
		return nil, err
	}
	if s.afterCacheStats != nil {
		names := make([]string, len(written))
		for i, w := range written {
			names[i] = w.name
		}
		s.afterCacheStats(names)
	}
	if len(written) > 0 {
		pinned := 0.0
		for _, r := range written {
			pinned = math.Max(pinned, r.pinSeconds)
		}
		if pinned == 0 {
			pinned = time.Since(started).Seconds()
		}
		s.vacuum.statsSeconds += pinned
	}
	return written, nil
}

// ensurePartitions creates today's and tomorrow's queue_stats partitions when they are missing
// (#ensureQueueStatsPartitions, boss.ts:320-323). It runs in a pgdb.Transaction, so a partition
// that has to wait for the lock on queue_stats gives up after its lock_timeout (abay addition).
func (s *Supervisor) ensurePartitions(ctx context.Context, report func(error)) {
	sql := plans.EnsureQueueStatsPartitions(s.cfg.schema)
	err := s.timed(ctx, opEnsurePartition, "", nil, sql, nil, func() error {
		return pgdb.Transaction(ctx, s.cfg.pool, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, sql)
			return err
		})
	})
	if err != nil {
		s.fail(ctx, report, opEnsurePartition, "", nil, err)
	}
}

// dropOldPartitions drops the queue_stats partitions older than QueueStatRetentionDays
// (#maintainQueueStats, boss.ts:325-338), in a pgdb.Transaction for its lock_timeout (abay
// addition).
func (s *Supervisor) dropOldPartitions(ctx context.Context, report func(error)) {
	sql := plans.DropOldQueueStatsPartitions(s.cfg.schema, s.cfg.queueStatRetention)
	err := s.timed(ctx, opStatsRetention, "", nil, sql, nil, func() error {
		return pgdb.Transaction(ctx, s.cfg.pool, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, sql)
			return err
		})
	})
	if err != nil {
		s.fail(ctx, report, opStatsRetention, "", nil, err)
	}
}

// recordHistory inserts one queue_stats snapshot per queue the count wrote, under the
// queue-stats-insert advisory lock, then trues up the queues whose count flagged late commits
// (boss.ts:476-497). The true-up runs under the stats try-lock, and its pin counts toward the
// backoff as the count's does. A failed insert is reported and skips the true-up; the next pass's
// snapshot then covers both windows, and a true-up restores the shortfall there.
func (s *Supervisor) recordHistory(ctx context.Context, table string, written []statsRow, report func(error)) {
	names := make([]string, len(written))
	var late []string
	for i, w := range written {
		names[i] = w.name
		if w.trueUp {
			late = append(late, w.name)
		}
	}
	sql := plans.InsertQueueStats(s.cfg.schema)
	args := []any{names}
	err := s.timed(ctx, opInsertStats, table, names, sql, args, func() error {
		return pgdb.Locked(ctx, s.cfg.pool, s.cfg.schema, plans.LockQueueStatsInsert, func(tx pgx.Tx) error {
			_, err := tx.Exec(ctx, sql, args...)
			return err
		})
	})
	if err != nil {
		s.fail(ctx, report, opInsertStats, table, names, err)
		return
	}
	if len(late) == 0 || ctx.Err() != nil {
		return
	}

	sql = plans.TrueUpQueueStats(s.cfg.schema, table)
	args = []any{late, pgdb.AdvisoryLockName(s.cfg.schema, plans.LockQueueStats)}
	var ran bool
	var pinned float64
	started := time.Now()
	err = s.timed(ctx, opTrueUpStats, table, late, sql, args, func() error {
		return pgdb.Transaction(ctx, s.cfg.pool, func(tx pgx.Tx) error {
			var raised int
			err := tx.QueryRow(ctx, sql, args...).Scan(&raised, &pinned)
			if pgdb.IsNoRows(err) {
				return nil
			}
			ran = err == nil
			return err
		})
	})
	if err != nil {
		s.fail(ctx, report, opTrueUpStats, table, late, err)
		return
	}
	if ran {
		if pinned == 0 {
			pinned = time.Since(started).Seconds()
		}
		s.vacuum.statsSeconds += pinned
	}
}

// warnBacklog emits WarningQueueBacklog for each written queue whose queued count is over its
// threshold: its own warning_queued, else Config.WarningQueueSize (boss.ts:500-514). It warns on
// every pass that counted the queue, as pg-boss does.
func (s *Supervisor) warnBacklog(written []statsRow) {
	for _, r := range written {
		threshold := r.warningQueueSize
		if threshold == 0 {
			threshold = s.cfg.warningQueueSize
		}
		if r.queuedCount <= threshold {
			continue
		}
		s.warn(WarningQueueBacklog,
			fmt.Sprintf(`%s: queue "%s" has %d jobs in the created or retry state, over its warning threshold of %d. Your queue should be reviewed`,
				largeQueueMessage, r.name, r.queuedCount, threshold),
			map[string]any{
				"name":             r.name,
				"queuedCount":      r.queuedCount,
				"warningQueueSize": r.warningQueueSize,
				"pinSeconds":       r.pinSeconds,
				"threshold":        threshold,
			})
	}
}

// warnPaused emits WarningQueuePaused for each claimed queue that is paused and holds queued jobs,
// at most once per pausedWarningInterval per queue on this instance; a new pause warns again at once
// (#warnPaused, boss.ts:543-572). The count is this pass's when the aggregate wrote the queue
// (counted), and the previous pass's otherwise.
func (s *Supervisor) warnPaused(rows []monitorClaim, counted map[string]int) {
	now := s.cfg.clock.Now()
	for _, r := range rows {
		if r.pausedOn == nil {
			delete(s.vacuum.warnedPaused, r.name)
			continue
		}
		queued, ok := counted[r.name]
		if !ok {
			queued = r.queuedCount
		}
		if queued == 0 {
			continue
		}
		pausedOn := *r.pausedOn
		if w, ok := s.vacuum.warnedPaused[r.name]; ok && w.pausedOn.Equal(pausedOn) && now.Sub(w.at) < pausedWarningInterval {
			continue
		}
		s.vacuum.warnedPaused[r.name] = pausedWarned{pausedOn: pausedOn, at: now}
		s.warn(WarningQueuePaused,
			fmt.Sprintf(`%s: queue "%s" has been paused since %s and has %d jobs in the created or retry state. Fetches return none of them until ResumeQueue is called`,
				pausedQueueMessage, r.name, pausedOn.UTC().Format("2006-01-02T15:04:05.000Z"), queued),
			map[string]any{"name": r.name, "pausedOn": pausedOn, "queuedCount": queued})
	}
}

// applyMonitorBackoff defers the next stats aggregate when this pass's aggregates pinned the
// horizon long enough to threaten autovacuum, and emits WarningMonitorBackoff when it did
// (#applyMonitorBackoff, boss.ts:684-740). The threshold and the length come from the server's
// autovacuum_naptime (plans.SetMonitorBackoff). It warns on every pass that engages it.
func (s *Supervisor) applyMonitorBackoff(ctx context.Context, report func(error)) {
	elapsed := s.vacuum.statsSeconds
	if s.monitorStatsSeconds != nil {
		elapsed = *s.monitorStatsSeconds
	}
	s.vacuum.statsSeconds = 0
	if elapsed == 0 || s.cfg.noMonitorVacuum {
		return
	}
	sql := plans.SetMonitorBackoff(s.cfg.schema)
	args := []any{elapsed}
	var engaged bool
	var naptime, backoff float64
	var until time.Time
	err := s.timed(ctx, opMonitorBackoff, "", nil, sql, args, func() error {
		err := s.cfg.pool.QueryRow(ctx, sql, args...).Scan(&naptime, &backoff, &until)
		if pgdb.IsNoRows(err) {
			return nil
		}
		engaged = err == nil
		return err
	})
	if err != nil {
		s.fail(ctx, report, opMonitorBackoff, "", nil, err)
		return
	}
	if !engaged {
		return
	}
	s.warn(WarningMonitorBackoff,
		fmt.Sprintf("%s: %.1fs of aggregate against an autovacuum_naptime of %ss. Shrink the job table (Retention, DeleteAfter) or partition its busiest queues.",
			monitorBackoffMessage, elapsed, formatNumber(naptime)),
		map[string]any{
			"elapsedSeconds": elapsed,
			"naptimeSeconds": naptime,
			"backoffSeconds": backoff,
			"backoffUntil":   until,
		})
}

// checkVacuum warns when the job tables produce garbage that nothing reclaims (#checkVacuum,
// boss.ts:742-853). A table over its autovacuum budget (autovacuum_vacuum_threshold plus
// scale_factor times its live rows, storage parameters first) is compared with the previous pass's
// observation of it: a vacuum that ran and left at least as many dead rows means the horizon is
// pinned (WarningXminHorizon); no vacuum on a table with autovacuum off while the dead rows grew
// means nothing vacuums it (WarningAutovacuumDisabled). Two passes are needed, so the first pass
// after a problem starts never warns. Each warning is emitted once per episode, which ends when no
// table of its kind is over budget any more.
func (s *Supervisor) checkVacuum(ctx context.Context, report func(error)) {
	if s.cfg.noMonitorVacuum {
		return
	}
	sql := plans.JobTableGarbage(s.cfg.schema)
	args := []any{schema.Resolve(s.cfg.schema)}
	type garbageRow struct {
		name                   string
		liveTuples, deadTuples int64
		lastVacuum             *float64
		vacuumAgeSeconds       *int32
		threshold              int32
		scaleFactor            float64
		autovacuumEnabled      bool
	}
	var rows []garbageRow
	err := s.timed(ctx, opJobTableGarbage, "", nil, sql, args, func() error {
		res, err := s.cfg.pool.Query(ctx, sql, args...)
		if err != nil {
			return err
		}
		rows, err = pgx.CollectRows(res, func(row pgx.CollectableRow) (garbageRow, error) {
			var g garbageRow
			err := row.Scan(&g.name, &g.liveTuples, &g.deadTuples, &g.lastVacuum, &g.vacuumAgeSeconds,
				&g.threshold, &g.scaleFactor, &g.autovacuumEnabled)
			return g, err
		})
		return err
	})
	if err != nil {
		s.fail(ctx, report, opJobTableGarbage, "", nil, err)
		return
	}

	// Queue tables come and go, so evidence of a table the query no longer returns is dropped.
	present := make(map[string]bool, len(rows))
	for _, r := range rows {
		present[r.name] = true
	}
	for name := range s.vacuum.garbage {
		if !present[name] {
			delete(s.vacuum.garbage, name)
		}
	}

	var stuck, unvacuumed []tableGarbage
	vacuumedOver, disabledOver := false, false
	for _, r := range rows {
		budget := float64(r.threshold) + r.scaleFactor*float64(r.liveTuples)
		lastVacuum := 0.0
		if r.lastVacuum != nil {
			lastVacuum = *r.lastVacuum
		}
		if float64(r.deadTuples) <= budget {
			delete(s.vacuum.garbage, r.name)
			continue
		}
		disabled := !r.autovacuumEnabled
		if disabled {
			disabledOver = true
		} else {
			vacuumedOver = true
		}
		prev, seen := s.vacuum.garbage[r.name]
		s.vacuum.garbage[r.name] = garbageSeen{deadTuples: r.deadTuples, lastVacuum: lastVacuum}
		if !seen {
			continue
		}
		g := tableGarbage{name: r.name, liveTuples: r.liveTuples, deadTuples: r.deadTuples, budget: budget, lastVacuum: lastVacuum}
		if r.vacuumAgeSeconds != nil {
			age := int64(*r.vacuumAgeSeconds)
			g.vacuumAgeSeconds = &age
		}
		switch {
		case disabled:
			if lastVacuum == prev.lastVacuum && r.deadTuples > prev.deadTuples {
				unvacuumed = append(unvacuumed, g)
			}
		case lastVacuum > prev.lastVacuum && r.deadTuples >= prev.deadTuples:
			stuck = append(stuck, g)
		}
	}
	if !vacuumedOver {
		s.vacuum.warnedXmin = false
	}
	if !disabledOver {
		s.vacuum.warnedAutovacuum = false
	}
	s.warnAutovacuumDisabled(unvacuumed)
	if ctx.Err() != nil {
		return
	}
	s.warnXminHorizon(ctx, stuck, report)
}

// worstTable is the table with the most dead rows.
func worstTable(tables []tableGarbage) tableGarbage {
	w := tables[0]
	for _, t := range tables[1:] {
		if t.deadTuples > w.deadTuples {
			w = t
		}
	}
	return w
}

func tableNames(tables []tableGarbage) []string {
	out := make([]string, len(tables))
	for i, t := range tables {
		out[i] = t.name
	}
	return out
}

// ageOrNil returns a table's vacuum age for warning data: nil when it was never vacuumed.
func ageOrNil(p *int64) any {
	if p == nil {
		return nil
	}
	return *p
}

// warnAutovacuumDisabled emits WarningAutovacuumDisabled once per episode (#warnAutovacuumDisabled,
// boss.ts:855-882). It names no horizon holder: no vacuum ran that could have failed.
func (s *Supervisor) warnAutovacuumDisabled(unvacuumed []tableGarbage) {
	if len(unvacuumed) == 0 || s.vacuum.warnedAutovacuum {
		return
	}
	s.vacuum.warnedAutovacuum = true
	worst := worstTable(unvacuumed)
	since := "has never been vacuumed"
	if worst.vacuumAgeSeconds != nil {
		since = fmt.Sprintf("was last vacuumed %ds ago", *worst.vacuumAgeSeconds)
	}
	budget := math.Round(worst.budget)
	s.warn(WarningAutovacuumDisabled,
		fmt.Sprintf("%s: %s has autovacuum_enabled = false, holds %d dead rows and is still growing, and %s (Postgres would vacuum this table at %s)",
			autovacuumMessage, worst.name, worst.deadTuples, since, formatNumber(budget)),
		map[string]any{
			"table":            worst.name,
			"tables":           tableNames(unvacuumed),
			"liveTuples":       worst.liveTuples,
			"deadTuples":       worst.deadTuples,
			"budget":           budget,
			"vacuumAgeSeconds": ageOrNil(worst.vacuumAgeSeconds),
		})
}

// xminRow is the horizon read: each source's oldest holder in transactions, and who the oldest
// holding backend is.
type xminRow struct {
	ages          map[plans.XminSource]int64
	oldestSeconds *int64
	holder        map[string]any // backendHolder, nil when none
	opaque        int64
	self          string
}

// warnXminHorizon emits WarningXminHorizon once per episode when garbage survived a vacuum and a
// holder old enough to explain it exists (#warnXminHorizon, boss.ts:884-958). Garbage that survived
// with no such holder stays quiet.
func (s *Supervisor) warnXminHorizon(ctx context.Context, stuck []tableGarbage, report func(error)) {
	if len(stuck) == 0 || s.vacuum.warnedXmin {
		return
	}
	// The vacuum a holder has to predate is the most recent one that failed.
	latest := 0.0
	for _, t := range stuck {
		latest = math.Max(latest, t.lastVacuum)
	}
	row, unreadable, ok := s.readXminHorizon(ctx, time.UnixMilli(int64(latest)), report)
	if !ok || ctx.Err() != nil {
		return
	}
	source, age, found := attributeXmin(row)
	if !found {
		return
	}
	s.vacuum.warnedXmin = true
	worst := worstTable(stuck)
	var backend map[string]any
	if source == plans.XminBackends {
		backend = row.holder
	}
	holder := describeXminHolder(source, row)
	opaqueNote := ""
	if row.opaque > 0 && backend == nil {
		opaqueNote = fmt.Sprintf(" %d backend(s) could not be inspected by this role; GRANT pg_read_all_stats to name them.", row.opaque)
	}
	vacuumAge := "an unknown time"
	if worst.vacuumAgeSeconds != nil {
		vacuumAge = fmt.Sprintf("%ds", *worst.vacuumAgeSeconds)
	}
	budget := math.Round(worst.budget)
	data := map[string]any{
		"source":                   string(source),
		"holder":                   holder,
		"holderClass":              xminHolders[source],
		"holderPid":                nil,
		"holderApplicationName":    nil,
		"holderUserName":           nil,
		"holderState":              nil,
		"holderTransactionSeconds": nil,
		"self":                     nil,
		"opaqueBackends":           row.opaque,
		"transactions":             age,
		"table":                    worst.name,
		"liveTuples":               worst.liveTuples,
		"deadTuples":               worst.deadTuples,
		"budget":                   budget,
		"vacuumAgeSeconds":         ageOrNil(worst.vacuumAgeSeconds),
		"tables":                   tableNames(stuck),
		"oldestTransactionSeconds": nil,
		"unreadableSources":        unreadable,
	}
	if row.oldestSeconds != nil {
		data["oldestTransactionSeconds"] = *row.oldestSeconds
	}
	if backend != nil {
		data["holderPid"] = backend["pid"]
		data["holderApplicationName"] = backend["applicationName"]
		data["holderUserName"] = backend["userName"]
		data["holderState"] = backend["state"]
		data["holderTransactionSeconds"] = backend["xactSeconds"]
		app, _ := backend["applicationName"].(string)
		data["self"] = isAbayHolder(app, row.self)
	}
	s.warn(WarningXminHorizon,
		fmt.Sprintf("%s: %s, holding it %d transactions back. %s has %d dead rows that a vacuum %s ago could not reclaim (Postgres vacuums this table at %s).%s",
			xminHorizonMessage, holder, age, worst.name, worst.deadTuples, vacuumAge, formatNumber(budget), opaqueNote),
		data)
}

// readXminHorizon reads the horizon from the sources this role can read (#readXminHorizon,
// boss.ts:986-1017). When the read fails, it probes each source alone, keeps the readable ones for
// every later pass, and, when none is readable, emits WarningXminHorizon once to say the check is
// off. ok is false when there is no row to judge.
func (s *Supervisor) readXminHorizon(ctx context.Context, lastVacuum time.Time, report func(error)) (row xminRow, unreadable []string, ok bool) {
	attempted := plans.XminSources
	if s.vacuum.xminNarrowed {
		attempted = s.vacuum.xminSources
	}
	if len(attempted) == 0 {
		return xminRow{}, nil, false
	}
	row, err := s.queryXmin(ctx, lastVacuum, attempted)
	if err == nil {
		unreadable = []string{}
		for _, src := range plans.XminSources {
			if !containsSource(attempted, src) {
				unreadable = append(unreadable, string(src))
			}
		}
		return row, unreadable, true
	}
	if ctx.Err() != nil {
		return xminRow{}, nil, false
	}
	// A role that cannot read one catalog fails the whole statement. Narrow to the sources that work,
	// once per instance (#narrowXminHorizonSources, boss.ts:1019-1033).
	var readable []plans.XminSource
	for _, src := range attempted {
		if _, err := s.queryXmin(ctx, lastVacuum, []plans.XminSource{src}); err == nil {
			readable = append(readable, src)
		} else if ctx.Err() != nil {
			return xminRow{}, nil, false
		}
	}
	s.vacuum.xminSources, s.vacuum.xminNarrowed = readable, true
	if len(readable) == 0 {
		s.warn(WarningXminHorizon,
			"Unable to read the transaction horizon; the xmin_horizon check is disabled for this instance.",
			map[string]any{"type": WarningXminHorizon, "instance": s.cfg.instanceID, "error": err.Error()})
	}
	return xminRow{}, nil, false
}

func containsSource(list []plans.XminSource, src plans.XminSource) bool {
	for _, s := range list {
		if s == src {
			return true
		}
	}
	return false
}

// queryXmin runs plans.XminHorizon for sources and reads its one row by column name.
func (s *Supervisor) queryXmin(ctx context.Context, lastVacuum time.Time, sources []plans.XminSource) (xminRow, error) {
	sql := plans.XminHorizon(sources)
	var args []any
	if containsSource(sources, plans.XminBackends) {
		args = []any{lastVacuum}
	}
	var row xminRow
	err := s.timed(ctx, opXminHorizon, "", nil, sql, args, func() error {
		if s.beforeXmin != nil {
			if err := s.beforeXmin(sources); err != nil {
				return err
			}
		}
		res, err := s.cfg.pool.Query(ctx, sql, args...)
		if err != nil {
			return err
		}
		m, err := pgx.CollectExactlyOneRow(res, pgx.RowToMap)
		if err != nil {
			return err
		}
		row = xminRow{ages: map[plans.XminSource]int64{}}
		for _, src := range sources {
			if v, ok := toInt64(m[string(src)]); ok {
				row.ages[src] = v
			}
		}
		if v, ok := toInt64(m["oldestTransactionSeconds"]); ok {
			row.oldestSeconds = &v
		}
		if h, ok := m["backendHolder"].(map[string]any); ok {
			row.holder = h
		}
		row.opaque, _ = toInt64(m["opaqueBackends"])
		row.self, _ = m["selfApplicationName"].(string)
		return nil
	})
	return row, err
}

// toInt64 converts an integer column or a JSON number to int64.
func toInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case int16:
		return int64(n), true
	case int32:
		return int64(n), true
	case int64:
		return n, true
	case float64:
		return int64(n), true
	}
	return 0, false
}

// attributeXmin returns the source with the widest holder (#attributeXminHorizon, boss.ts:966-984).
// Every source the query returns is already qualified, so it is a straight maximum.
func attributeXmin(row xminRow) (plans.XminSource, int64, bool) {
	var worst plans.XminSource
	var age int64
	found := false
	for _, src := range plans.XminSources {
		a, ok := row.ages[src]
		if ok && (!found || a > age) {
			worst, age, found = src, a, true
		}
	}
	return worst, age, found
}

// isAbayName reports whether an application_name is one abay gives the pools it opens for a
// registered instance: "abay:" and the start of the instance id (isPgBossName, boss.ts:75-79).
// abay names no pool of an instance that does not register, so it has no bare "abay" form.
func isAbayName(name string) bool { return strings.HasPrefix(name, "abay:") }

// isAbayHolder reports whether a backend's application_name says it is abay, as this connection is:
// the same name, or both one of abay's own names (isPgBossHolder, boss.ts:81-89). Another abay
// instance pinning the horizon takes the same fix as this one doing it.
func isAbayHolder(app, self string) bool {
	if app == "" {
		return false
	}
	return app == self || isAbayName(app) && isAbayName(self)
}

// describeXminHolder names the holder as specifically as the catalog allowed (describeXminHolder,
// boss.ts:90-127): the holder class, or for a backend who it is, where, and for how long. A backend
// is this application's own connection when its application_name equals this connection's, another
// abay instance's when both carry abay's registry names, and another application otherwise.
func describeXminHolder(source plans.XminSource, row xminRow) string {
	if source != plans.XminBackends || row.holder == nil {
		return xminHolders[source]
	}
	h := row.holder
	app, _ := h["applicationName"].(string)
	user, _ := h["userName"].(string)
	pid, _ := toInt64(h["pid"])
	var where []string
	if app != "" {
		where = append(where, fmt.Sprintf("application_name '%s'", app))
	}
	if user != "" {
		where = append(where, "role "+user)
	}
	where = append(where, fmt.Sprintf("pid %d", pid))
	open := "for an unreadable length of time"
	if secs, ok := toInt64(h["xactSeconds"]); ok {
		open = fmt.Sprintf("for %ds", secs)
	}
	who := "another application"
	switch {
	case app == "":
		who = "a backend with no application_name"
	case app == row.self:
		who = "this application's own connection"
	case isAbayHolder(app, row.self):
		who = "another abay instance's connection"
	}
	return fmt.Sprintf("%s (%s) has held a transaction open %s", who, strings.Join(where, ", "), open)
}

// formatNumber formats a float as JavaScript prints a number: no fraction when it is whole.
func formatNumber(f float64) string {
	if f == math.Trunc(f) && math.Abs(f) < 1e15 {
		return fmt.Sprintf("%d", int64(f))
	}
	return fmt.Sprintf("%g", f)
}
