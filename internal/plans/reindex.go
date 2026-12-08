package plans

import "strings"

// Statements of the index bloat check and rebuild (issue #876), ported from pg-boss 12.41.0
// src/plans.ts (plans.ts:5997-6200, 6377-6402): the interval claim on version.reindex_on, the
// density check over the job indexes, the list of every job index for a forced rebuild, the invalid
// _ccnew stubs an interrupted rebuild leaves, and the DDL that drops a stub and rebuilds an index.
//
// Autovacuum reclaims heap space but never returns btree pages to the operating system, so a job
// index keeps the size of the largest backlog its queue ever held, and every later vacuum walks all
// of those pages. The trigger is the index's density against what its live entries need, not
// elapsed time (plans.ts:5999-6007).
//
// pg-boss interpolates the thresholds, the schema literal and the table list. These bind them as
// parameters. Only the index names in the DDL are interpolated, quoted, because DDL takes no
// parameters.

// Defaults of the density check and the rebuild (REINDEX_DEFAULTS, plans.ts:6009-6031).
const (
	// ReindexMinPages is the page count an index must exceed before it is judged (minPages): 128
	// pages of 8 kB, 1 MB. Below it the waste is small and reltuples / relpages is noisy.
	ReindexMinPages = 128
	// ReindexMaxEntriesPerPage is the density under which an index counts as bloated
	// (maxEntriesPerPage). A freshly built job index holds 140 to 170 entries a page.
	ReindexMaxEntriesPerPage = 5.0
	// ReindexMinSizeRatio is how many times the pages its live entries need an index must exceed
	// (minSizeRatio). It keeps a healthy index over wide singleton keys, which packs fewer than five
	// entries a page, from being rebuilt on every interval.
	ReindexMinSizeRatio = 4.0
	// ReindexMaxIndexBytes is the size above which the supervisor never rebuilds an index
	// (maxIndexBytes): 2 GiB. Such a rebuild is left to an operator who chooses the moment.
	ReindexMaxIndexBytes int64 = 2 * 1024 * 1024 * 1024
)

// TrySetReindexTime is the interval claim of the index rebuild (trySetReindexTime and
// trySetTimestamp, plans.ts:1682-1707). $1 is the interval in seconds (float8). It stamps
// version.reindex_on with job_now() when the stamp is at least $1 seconds old, or was never set,
// and returns "claimed_on". The instance whose statement returns a row runs that interval's check
// and rebuild for the whole deployment. The comparison is >= so a clock that fires exactly one
// interval later still wins.
func TrySetReindexTime(s string) string {
	now := q(s, "job_now()")
	return `
    UPDATE ` + q(s, "version") + `
    SET reindex_on = ` + now + `
    WHERE EXTRACT( EPOCH FROM (` + now + ` - COALESCE(reindex_on, ` + now + ` - interval '1 week') ) ) >= $1::float8
    RETURNING reindex_on as claimed_on
  `
}

// indexWidthJoin estimates the width of an index's key from pg_stats: a plain column reads the
// table's statistics, an expression column (attnum 0) the index's own, which ANALYZE collects for
// expression indexes (INDEX_WIDTH_JOIN, plans.ts:6037-6049).
const indexWidthJoin = `LEFT JOIN LATERAL (
      SELECT COALESCE(sum(COALESCE(ts.avg_width, xs.avg_width, 0)), 0) AS key_width
      FROM unnest(x.indkey::int2[]) WITH ORDINALITY AS k(attnum, pos)
      LEFT JOIN pg_attribute a ON a.attrelid = x.indrelid AND a.attnum = k.attnum
      LEFT JOIN pg_stats ts ON ts.schemaname = n.nspname AND ts.tablename = t.relname AND ts.attname = a.attname
      LEFT JOIN pg_attribute ia ON ia.attrelid = i.oid AND ia.attnum = k.pos::int2
      LEFT JOIN pg_stats xs ON xs.schemaname = n.nspname AND xs.tablename = i.relname AND xs.attname = ia.attname
    ) w ON true`

// expectedPages is the pages an index's live entries need: their count times the key width plus 20
// bytes of tuple header and line pointer, over 8 kB pages, at least one (EXPECTED_PAGES,
// plans.ts:6051).
const expectedPages = `GREATEST(ceil((i.reltuples * (w.key_width + 20)) / 8192.0), 1)`

// indexColumns are the columns BloatedIndexes and JobIndexes return. entries and bytes are bigint:
// pg-boss casts them to float8 only because node-postgres returns int8 as a string
// (INDEX_STAT_COLUMNS, plans.ts:6033-6036, 6053-6055).
const indexColumns = `
      i.relname as name,
      t.relname as "table",
      i.relpages::bigint as pages,
      floor(i.reltuples)::bigint as entries,
      pg_relation_size(i.oid) as bytes,
      pg_has_role(current_user, i.relowner, 'USAGE') as owned`

// indexJoins are the catalogs every statement here reads: the index, its pg_index row, its table and
// its schema.
const indexJoins = `
    FROM pg_class i
    JOIN pg_index x ON x.indexrelid = i.oid
    JOIN pg_class t ON t.oid = x.indrelid
    JOIN pg_namespace n ON n.oid = i.relnamespace`

// jobTableScope restricts t to the job tables (jobTableScope, plans.ts:6066-6081). With param, the
// tables are the text[] it names. Without, they are every table a queue row names plus job and
// job_common, which outlive every queue: a drained backlog leaves its bloat behind exactly when no
// queue points at the table any more. On the partitioned install job is the parent, whose indexes
// are partitioned (relkind 'I') and fall to the relkind = 'i' filter.
func jobTableScope(s, param string) string {
	if param != "" {
		return `t.relname = ANY(` + param + `::text[])`
	}
	return `t.relname IN (SELECT table_name FROM ` + q(s, "queue") + ` UNION SELECT '` + BaseJobTable + `' UNION SELECT '` + CommonJobTable + `')`
}

// BloatedIndexes is the density check over the job indexes (getBloatedIndexes, plans.ts:6083-6134).
// $1 is the resolved schema name (schema.Resolve), $2 the minimum pages (int), $3 the maximum
// entries per page (float8) and $4 the minimum size ratio (float8). With scoped, $5 is the job
// tables (text[]); without, every job table. Each row is a valid leaf index over $2 pages, holding
// fewer than $3 live entries a page and more than $4 times the pages its entries need, largest
// first: name, "table", pages, entries, bytes and owned (whether current_user can rebuild it,
// returned rather than filtered on so a role that cannot rebuild is still told). It reads the
// statistics VACUUM and ANALYZE keep, so it costs a catalog read and no index scan.
//
// The reltuples >= 0 gate matters: PostgreSQL 14 and later write -1 for a relation never vacuumed
// or analyzed, which would pass both thresholds on statistics that mean unknown.
func BloatedIndexes(s string, scoped bool) string {
	scope := ""
	if scoped {
		scope = "$5"
	}
	return `
    SELECT` + indexColumns + indexJoins + `
    ` + indexWidthJoin + `
    WHERE n.nspname = $1
      AND i.relkind = 'i'
      AND x.indisvalid
      AND ` + jobTableScope(s, scope) + `
      AND i.relpages > $2::int
      AND i.reltuples >= 0
      AND i.reltuples / GREATEST(i.relpages, 1) < $3::float8
      AND i.relpages > $4::float8 * ` + expectedPages + `
    ORDER BY pg_relation_size(i.oid) DESC
  `
}

// JobIndexes lists every valid leaf index on the job tables, without the density check: the
// candidates of a forced rebuild (getJobIndexes, plans.ts:6136-6158). $1 is the resolved schema
// name; with scoped, $2 is the job tables (text[]). It returns BloatedIndexes' columns, largest
// first.
func JobIndexes(s string, scoped bool) string {
	scope := ""
	if scoped {
		scope = "$2"
	}
	return `
    SELECT` + indexColumns + indexJoins + `
    WHERE n.nspname = $1
      AND i.relkind = 'i'
      AND x.indisvalid
      AND ` + jobTableScope(s, scope) + `
    ORDER BY pg_relation_size(i.oid) DESC
  `
}

// ReindexLeftovers lists the invalid _ccnew stubs an interrupted REINDEX INDEX CONCURRENTLY left on
// the job tables (getReindexLeftovers, plans.ts:6160-6199). PostgreSQL names a stub after its
// index with _ccnew, then _ccnew1 and so on, truncating the base to fit 63 bytes. $1 is the resolved
// schema name; with scoped, $2 is the job tables (text[]). It returns name.
//
// A rebuild still running holds an invalid stub too, so a table with an index build in
// pg_stat_progress_create_index is skipped. A role sees only its own backends there, so this is
// best effort. Without anyOwner only the stubs current_user can drop are listed, as the supervisor
// needs. With it every stub is, for an operator's command list that may run as the owner.
func ReindexLeftovers(s string, scoped, anyOwner bool) string {
	scope := ""
	if scoped {
		scope = "$2"
	}
	owner := ""
	if !anyOwner {
		owner = `
      AND pg_has_role(current_user, i.relowner, 'USAGE')`
	}
	return `
    SELECT i.relname as name` + indexJoins + `
    WHERE n.nspname = $1
      AND i.relkind = 'i'
      AND NOT x.indisvalid
      AND i.relname ~ '_ccnew[0-9]*$'
      AND ` + jobTableScope(s, scope) + owner + `
      AND NOT EXISTS (SELECT 1 FROM pg_stat_progress_create_index p WHERE p.relid = x.indrelid)
  `
}

// quoteIdent quotes a catalog name for DDL, doubling its quotes (quoteIdentifier,
// plans.ts:6202-6207).
func quoteIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// ReindexIndex rebuilds the job index name of schema s without blocking writes (reindexIndex,
// plans.ts:6377-6379). It must run outside a transaction block. Interrupted, it leaves an invalid
// _ccnew stub that ReindexLeftovers lists.
func ReindexIndex(s, name string) string {
	return `REINDEX INDEX CONCURRENTLY ` + s + `.` + quoteIdent(name)
}

// DropIndexConcurrently drops the index name of schema s, if it exists, without blocking writes
// (dropIndexConcurrently, plans.ts:6381-6383). It must run outside a transaction block.
func DropIndexConcurrently(s, name string) string {
	return `DROP INDEX CONCURRENTLY IF EXISTS ` + s + `.` + quoteIdent(name)
}

// ReindexCommands is the statement list an operator runs by hand: a drop of every leftover stub,
// then a rebuild of every target, or nothing when there is no target (buildReindexCommands,
// plans.ts:6385-6402). Stubs are not paired with their index: PostgreSQL truncates a long base
// name, so a stub's name need not start with its index's.
func ReindexCommands(s string, targets, leftovers []string) []string {
	if len(targets) == 0 {
		return []string{}
	}
	out := make([]string, 0, len(leftovers)+len(targets))
	for _, name := range leftovers {
		out = append(out, DropIndexConcurrently(s, name))
	}
	for _, name := range targets {
		out = append(out, ReindexIndex(s, name))
	}
	return out
}
