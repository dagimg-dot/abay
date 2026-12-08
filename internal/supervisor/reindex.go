package supervisor

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dagimg-dot/abay/internal/pgdb"
	"github.com/dagimg-dot/abay/internal/plans"
	"github.com/dagimg-dot/abay/internal/schema"
)

// WarningIndexBloat is emitted for a job index that the density check found bloated and the pass did
// not rebuild: rebuilds are off, the connected role does not own the index, the index is larger
// than MaxIndexBytes, or its REINDEX failed. The message names the reason. It is emitted once per
// index until the index stops qualifying (#warnIndexBloat, boss.ts:1161-1198). Data holds "name",
// "table", "pages", "entries", "bytes" (int64 each but the names) and "owned" (bool).
const WarningIndexBloat = "index_bloat"

// DefaultReindexInterval is reindexIntervalSeconds' default and its bound,
// POLICY.MAX_EXPIRATION_HOURS (attorney.ts:906-912).
const DefaultReindexInterval = 24 * time.Hour

// inTransactionCode is SQLSTATE 25001 (active_sql_transaction), which REINDEX CONCURRENTLY raises
// inside a transaction block (IN_TRANSACTION_ERROR, boss.ts:136-140).
const inTransactionCode = "25001"

// Operation names of the reindex step, as Error.Op reports them.
const (
	opReindexClaim     = "reindex claim"
	opIndexBloat       = "index bloat"
	opJobIndexes       = "job indexes"
	opReindexLeftovers = "reindex leftovers"
	opDropLeftover     = "drop reindex leftover"
	opReindex          = "reindex"
)

// ReindexOptions are the thresholds of the index density check and the rebuild (pg-boss's
// ReindexOptions, types.ts:208-240). A zero or nil field selects its default.
type ReindexOptions struct {
	// MinPages is the page count an index must exceed before it is judged. Nil means
	// plans.ReindexMinPages (128); at least 0.
	MinPages *int
	// MaxEntriesPerPage is the live entries a page under which an index counts as bloated. Zero
	// means plans.ReindexMaxEntriesPerPage (5); otherwise a finite number above 0.
	MaxEntriesPerPage float64
	// MinSizeRatio is how many times the pages its live entries need an index must exceed. Nil
	// means plans.ReindexMinSizeRatio (4); otherwise a finite number of at least 0.
	MinSizeRatio *float64
	// MaxIndexBytes is the size above which an index is never rebuilt. Zero means
	// plans.ReindexMaxIndexBytes (2 GiB) for a pass, and no cap for ReindexCommands; at least 0.
	MaxIndexBytes int64
	// Force rebuilds every job index in scope, bloated or not, and skips the interval claim. Only a
	// manual pass and ReindexCommands accept it.
	Force bool
}

// Validate checks the thresholds as pg-boss's validateReindexConfig and numericThreshold do
// (attorney.ts:885-904, plans.ts:6057-6064). It does not check Force.
func (o ReindexOptions) Validate() error {
	var errs []error
	if o.MinPages != nil && *o.MinPages < 0 {
		errs = append(errs, fmt.Errorf("MinPages must be at least 0, got %d", *o.MinPages))
	}
	if f := o.MaxEntriesPerPage; math.IsNaN(f) || math.IsInf(f, 0) || f < 0 {
		errs = append(errs, fmt.Errorf("MaxEntriesPerPage must be a finite number above 0, got %v", f))
	}
	if o.MinSizeRatio != nil {
		if f := *o.MinSizeRatio; math.IsNaN(f) || math.IsInf(f, 0) || f < 0 {
			errs = append(errs, fmt.Errorf("MinSizeRatio must be a finite number of at least 0, got %v", f))
		}
	}
	if o.MaxIndexBytes < 0 {
		errs = append(errs, fmt.Errorf("MaxIndexBytes must be at least 0, got %d", o.MaxIndexBytes))
	}
	return errors.Join(errs...)
}

// thresholds are a ReindexOptions with its defaults applied.
type thresholds struct {
	minPages          int
	maxEntriesPerPage float64
	minSizeRatio      float64
	// maxIndexBytes is 0 when the caller set no cap and the caller applies none.
	maxIndexBytes int64
	force         bool
}

// resolve applies the defaults of the density check. The size cap stays as set.
func (o ReindexOptions) resolve() thresholds {
	t := thresholds{
		minPages:          plans.ReindexMinPages,
		maxEntriesPerPage: orDefault(o.MaxEntriesPerPage, plans.ReindexMaxEntriesPerPage),
		minSizeRatio:      plans.ReindexMinSizeRatio,
		maxIndexBytes:     o.MaxIndexBytes,
		force:             o.Force,
	}
	if o.MinPages != nil {
		t.minPages = *o.MinPages
	}
	if o.MinSizeRatio != nil {
		t.minSizeRatio = *o.MinSizeRatio
	}
	return t
}

// args are the density check's parameters after the schema name.
func (t thresholds) args() []any {
	return []any{t.minPages, t.maxEntriesPerPage, t.minSizeRatio}
}

// PassOptions change one manual pass (pg-boss's SuperviseOptions, types.ts:241-247).
type PassOptions struct {
	// Reindex overrides Config.NoIndexRebuild for this pass: true rebuilds, false only checks. Nil
	// keeps the configured setting, or rebuilds when ReindexOptions is set.
	Reindex *bool
	// ReindexOptions replace Config.Reindex for this pass and turn rebuilds on unless Reindex is
	// false. Force is accepted here.
	ReindexOptions *ReindexOptions
}

// Validate checks the pass's reindex thresholds. Force needs rebuilds on.
func (o PassOptions) Validate() error {
	if o.ReindexOptions == nil {
		return nil
	}
	if err := o.ReindexOptions.Validate(); err != nil {
		return err
	}
	if o.ReindexOptions.Force && o.Reindex != nil && !*o.Reindex {
		return errors.New("ReindexOptions.Force needs Reindex on")
	}
	return nil
}

// reindexState is what the reindex step keeps between passes on this instance. Only the pass holding
// Supervisor.sem touches it.
type reindexState struct {
	// unavailable is the error that proved REINDEX CONCURRENTLY cannot run on this pool, once one
	// did. Rebuilds then stay off for the life of the Supervisor and the check goes on
	// (#reindexUnavailable, boss.ts:152-154).
	unavailable string
	// warned are the indexes WarningIndexBloat was emitted for and that still qualified at the last
	// check (#warnedBloat, boss.ts:155-157).
	warned map[string]bool
	// detectOnlyUntil is when a pass that only checks may check again. Such a pass leaves the shared
	// claim to an instance that can rebuild (#detectOnly, boss.ts:160-162).
	detectOnlyUntil time.Time
}

// indexBloat is one job index the check or the forced list returned (IndexBloat, types.ts:249-263).
type indexBloat struct {
	name, table           string
	pages, entries, bytes int64
	owned                 bool
}

// data is WarningIndexBloat's data.
func (b indexBloat) data() map[string]any {
	return map[string]any{
		"name":    b.name,
		"table":   b.table,
		"pages":   b.pages,
		"entries": b.entries,
		"bytes":   b.bytes,
		"owned":   b.owned,
	}
}

// resolveReindex is the reindex setting of a pass: whether it rebuilds, and its thresholds
// (#resolveReindexOptions, boss.ts:1045-1052). A pass that only checks never forces.
func (s *Supervisor) resolveReindex(opts PassOptions) (bool, thresholds) {
	rebuild := !s.cfg.noIndexRebuild
	o := s.cfg.reindex
	if opts.ReindexOptions != nil {
		o = *opts.ReindexOptions
		rebuild = true
	}
	if opts.Reindex != nil {
		rebuild = *opts.Reindex
	}
	t := o.resolve()
	if t.maxIndexBytes == 0 {
		t.maxIndexBytes = plans.ReindexMaxIndexBytes
	}
	if !rebuild {
		t.force = false
	}
	return rebuild, t
}

// scopeArgs adds the job tables of a scoped statement to args. No tables means every job table.
func scopeArgs(args []any, tables []string) []any {
	if len(tables) > 0 {
		return append(args, tables)
	}
	return args
}

// reindex finds the bloated indexes of the pass's job tables and, unless rebuilds are off or
// unavailable, rebuilds each one the role owns and MaxIndexBytes allows with REINDEX INDEX
// CONCURRENTLY, after dropping the stubs earlier rebuilds left (#reindex, boss.ts:1054-1144). Then
// it warns about each bloated index it did not rebuild. tables are the job tables of the pass's
// queues, none for every job table.
//
// A pass that can rebuild runs at most once per ReindexInterval across every instance, through the
// claim on version.reindex_on. A pass that only checks runs at most once per ReindexInterval on this
// instance and leaves the claim alone, so a peer that can rebuild still finds it free. Force skips
// both. Each failure is reported and the step goes on where pg-boss's does: a failed REINDEX is
// recorded for its warning and the next index is tried, except after SQLSTATE 25001, which turns
// rebuilds off for the life of the Supervisor.
func (s *Supervisor) reindex(ctx context.Context, tables []string, opts PassOptions, report func(error)) {
	rebuild, t := s.resolveReindex(opts)
	rebuilding := rebuild && s.rebuild.unavailable == ""

	if !t.force {
		if rebuilding {
			sql := plans.TrySetReindexTime(s.cfg.schema)
			args := []any{s.cfg.reindexInterval.Seconds()}
			var claimed bool
			err := s.timed(ctx, opReindexClaim, "", nil, sql, args, func() error {
				var on time.Time
				err := s.cfg.pool.QueryRow(ctx, sql, args...).Scan(&on)
				if pgdb.IsNoRows(err) {
					return nil
				}
				claimed = err == nil
				return err
			})
			if err != nil {
				s.fail(ctx, report, opReindexClaim, "", nil, err)
				return
			}
			if !claimed {
				return
			}
		} else {
			now := s.cfg.clock.Now()
			if now.Before(s.rebuild.detectOnlyUntil) {
				return
			}
			s.rebuild.detectOnlyUntil = now.Add(s.cfg.reindexInterval)
		}
	}
	if ctx.Err() != nil {
		return
	}

	scoped := len(tables) > 0
	nsp := schema.Resolve(s.cfg.schema)
	bloated, err := s.readIndexes(ctx, opIndexBloat, plans.BloatedIndexes(s.cfg.schema, scoped),
		scopeArgs(append([]any{nsp}, t.args()...), tables))
	if err != nil {
		s.fail(ctx, report, opIndexBloat, "", nil, err)
		return
	}

	var targets []indexBloat
	if rebuilding {
		candidates := bloated
		if t.force {
			candidates, err = s.readIndexes(ctx, opJobIndexes, plans.JobIndexes(s.cfg.schema, scoped), scopeArgs([]any{nsp}, tables))
			if err != nil {
				s.fail(ctx, report, opJobIndexes, "", nil, err)
				candidates = nil
			}
		}
		for _, c := range candidates {
			if c.owned && c.bytes <= t.maxIndexBytes {
				targets = append(targets, c)
			}
		}
		if len(targets) > 0 {
			s.dropReindexLeftovers(ctx, nsp, tables, report)
		}
	}

	rebuilt := map[string]bool{}
	failed := map[string]string{}
	for _, target := range targets {
		if ctx.Err() != nil {
			return
		}
		err := s.ddl(ctx, opReindex, target.table, plans.ReindexIndex(s.cfg.schema, target.name))
		if err == nil {
			rebuilt[target.name] = true
			continue
		}
		if ctx.Err() != nil {
			return
		}
		reason := errorMessage(err)
		failed[target.name] = reason
		s.fail(ctx, report, opReindex, target.table, nil, fmt.Errorf("index %s: %w", target.name, err))
		if pgdb.SQLState(err) == inTransactionCode {
			// Every remaining index would fail the same way: the transaction is the connection's,
			// not this index's.
			s.rebuild.unavailable = reason
			break
		}
	}
	if ctx.Err() != nil {
		return
	}
	s.warnIndexBloat(bloated, rebuilt, failed, rebuilding)
}

// errorMessage is a server error's message without its severity and SQLSTATE, as pg-boss's
// err.message reads, or err's text for any other error.
func errorMessage(err error) string {
	if pe := pgdb.PgError(err); pe != nil {
		return pe.Message
	}
	return err.Error()
}

// readIndexes runs a BloatedIndexes or JobIndexes statement.
func (s *Supervisor) readIndexes(ctx context.Context, op, sql string, args []any) ([]indexBloat, error) {
	var out []indexBloat
	err := s.timed(ctx, op, "", nil, sql, args, func() error {
		rows, err := s.cfg.pool.Query(ctx, sql, args...)
		if err != nil {
			return err
		}
		out, err = scanIndexes(rows)
		return err
	})
	return out, err
}

func scanIndexes(rows pgx.Rows) ([]indexBloat, error) {
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (indexBloat, error) {
		var b indexBloat
		err := row.Scan(&b.name, &b.table, &b.pages, &b.entries, &b.bytes, &b.owned)
		return b, err
	})
}

// dropReindexLeftovers drops the invalid _ccnew stubs this role owns on the pass's job tables
// before the rebuilds (#dropReindexLeftovers, boss.ts:1146-1159). It is best effort: a failure is
// reported and the rebuilds go on, since a retry's own stub is dropped by REINDEX itself.
func (s *Supervisor) dropReindexLeftovers(ctx context.Context, nsp string, tables []string, report func(error)) {
	sql := plans.ReindexLeftovers(s.cfg.schema, len(tables) > 0, false)
	args := scopeArgs([]any{nsp}, tables)
	var names []string
	err := s.timed(ctx, opReindexLeftovers, "", nil, sql, args, func() error {
		rows, err := s.cfg.pool.Query(ctx, sql, args...)
		if err != nil {
			return err
		}
		names, err = pgx.CollectRows(rows, pgx.RowTo[string])
		return err
	})
	if err != nil {
		s.fail(ctx, report, opReindexLeftovers, "", nil, err)
		return
	}
	for _, name := range names {
		if ctx.Err() != nil {
			return
		}
		if err := s.ddl(ctx, opDropLeftover, "", plans.DropIndexConcurrently(s.cfg.schema, name)); err != nil {
			s.fail(ctx, report, opDropLeftover, "", nil, fmt.Errorf("index %s: %w", name, err))
			return
		}
	}
}

// ddl runs one DDL statement on the pool, outside any transaction and outside the slow-query timer:
// a rebuild is expected to take seconds (#executeDdl, boss.ts:1039-1043). A statement without
// arguments goes over pgx's simple protocol, so no implicit transaction wraps it either.
func (s *Supervisor) ddl(ctx context.Context, op, table, sql string) error {
	if s.beforeStatement != nil {
		if err := s.beforeStatement(ctx, op, table, nil); err != nil {
			return err
		}
	}
	if s.execDDL != nil {
		return s.execDDL(ctx, sql)
	}
	_, err := s.cfg.pool.Exec(ctx, sql)
	return err
}

// warnIndexBloat emits WarningIndexBloat for each bloated index the pass did not rebuild, once per
// index: an index leaves the warned set as soon as a check no longer returns it, so a later episode
// warns again (#warnIndexBloat, boss.ts:1161-1198). The reason is the rebuild's error, else that the
// role does not own the index, else why rebuilds are unavailable, else that they are off, else the
// size cap.
func (s *Supervisor) warnIndexBloat(bloated []indexBloat, rebuilt map[string]bool, failed map[string]string, rebuilding bool) {
	still := make(map[string]bool, len(bloated))
	for _, b := range bloated {
		if rebuilt[b.name] {
			continue
		}
		still[b.name] = true
		if s.rebuild.warned[b.name] {
			continue
		}
		reason, ok := failed[b.name]
		switch {
		case ok:
		case !b.owned:
			reason = "the connected role does not own the index"
		case s.rebuild.unavailable != "":
			reason = s.rebuild.unavailable
		case !rebuilding:
			reason = "automatic reindexing is disabled"
		default:
			reason = "the index is larger than MaxIndexBytes"
		}
		s.warn(WarningIndexBloat,
			fmt.Sprintf(`Warning: index "%s" is bloated (%d MB across %d pages for ~%d live entries) and was not rebuilt: %s. See Client.GetReindexCommands`,
				b.name, int64(math.Round(float64(b.bytes)/1024/1024)), b.pages, b.entries, reason),
			b.data())
	}
	s.rebuild.warned = still
}

// ReindexCommands returns the statements that rebuild the bloated job indexes of schemaName, in the
// order to run them: a DROP INDEX CONCURRENTLY for each invalid stub an interrupted rebuild left,
// then a REINDEX INDEX CONCURRENTLY for each index (getReindexCommands, boss.ts:1200-1228). It is
// for a role or a deployment that cannot run them itself. Unlike the pass it filters on no owner,
// and caps sizes only when opts.MaxIndexBytes is set, since an operator may run them as the owner.
// With opts.Force it lists every job index. Nothing bloated returns an empty slice. Each statement
// must run outside a transaction block. opts must have passed Validate.
func ReindexCommands(ctx context.Context, db pgdb.DB, schemaName string, opts ReindexOptions) ([]string, error) {
	t := opts.resolve()
	nsp := schema.Resolve(schemaName)
	sql, args := plans.BloatedIndexes(schemaName, false), append([]any{nsp}, t.args()...)
	if t.force {
		sql, args = plans.JobIndexes(schemaName, false), []any{nsp}
	}
	rows, err := db.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	found, err := scanIndexes(rows)
	if err != nil {
		return nil, err
	}
	var targets []string
	for _, b := range found {
		if t.maxIndexBytes == 0 || b.bytes <= t.maxIndexBytes {
			targets = append(targets, b.name)
		}
	}
	if len(targets) == 0 {
		return []string{}, nil
	}
	rows, err = db.Query(ctx, plans.ReindexLeftovers(schemaName, false, true), nsp)
	if err != nil {
		return nil, err
	}
	leftovers, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	return plans.ReindexCommands(schemaName, targets, leftovers), nil
}
