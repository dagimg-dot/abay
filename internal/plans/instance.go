package plans

import "strconv"

// Statements of the instance registry, ported from pg-boss 12.41.0 src/plans.ts (plans.ts:570-811):
// the registration, heartbeat and stop of one instance's row, the pruning of the dead rows a crash
// loop leaves, the crash restart count, the retention and trim the supervise pass runs, and the
// read behind Client.GetInstances.
//
// pg-boss interpolates the retention days and the kept counts. These bind them as parameters. The
// statements write go_version where pg-boss writes node_version.

// Registry constants (plans.ts:570-581).
const (
	// InstanceQuietBeats is how many heartbeats an instance may miss before it reads as dead
	// (INSTANCE_QUIET_BEATS).
	InstanceQuietBeats = 3
	// InstanceRetentionDays is how many days a row's heartbeat may stand still before the supervise
	// pass deletes it, stopped or quiet alike (INSTANCE_RETENTION_DAYS).
	InstanceRetentionDays = 7
	// InstanceDeadKeptPerName is how many dead rows an instance keeps for its own name, or for its
	// host when it has no name, when it registers (INSTANCE_DEAD_KEPT_PER_NAME). A crash loop
	// leaves one quiet row per life, and this bounds them.
	InstanceDeadKeptPerName = 20
	// InstanceDeadKept is how many dead rows the supervise pass keeps in all (INSTANCE_DEAD_KEPT).
	InstanceDeadKept = 1000
)

// quietBeats is InstanceQuietBeats as SQL text.
var quietBeats = strconv.Itoa(InstanceQuietBeats)

// quietSince is the predicate of a row whose heartbeat is older than InstanceQuietBeats of its own
// intervals.
func quietSince(s string) string {
	return `heartbeat_on < ` + q(s, "job_now()") + ` - heartbeat_seconds * ` + quietBeats + ` * interval '1 second'`
}

// instanceDead is the complement of GetInstances' live: stopped, or quiet (instanceDead,
// plans.ts:583-586).
func instanceDead(s string) string {
	return `(stopped_on IS NOT NULL OR ` + quietSince(s) + `)`
}

// pruneDeadInstances deletes the dead rows ranked past keep, newest start first, among those where
// selects (pruneDeadInstances, plans.ts:588-609). The rows are ranked before they are locked, and
// locked with SKIP LOCKED, so a registration and the supervise pass pruning at once cannot deadlock,
// and neither deletes a row the other's ranking kept. keep is the placeholder of the kept count.
func pruneDeadInstances(s, where, keep string) string {
	return `
    DELETE FROM ` + q(s, "instance") + `
    WHERE id IN (
      SELECT id FROM ` + q(s, "instance") + `
      WHERE id IN (
        SELECT id FROM (
          SELECT id, row_number() OVER (ORDER BY started_on DESC, id DESC) as n
          FROM ` + q(s, "instance") + `
          WHERE ` + where + ` AND ` + instanceDead(s) + `
        ) ranked
        WHERE n > ` + keep + `
      )
      FOR UPDATE SKIP LOCKED
    )
  `
}

// PruneInstanceLives runs after an instance registers (pruneInstanceLives, plans.ts:611-614): $1 its
// id, $2 its name (NULL when it has none), $3 its host, $4 the kept count (InstanceDeadKeptPerName).
// It keeps the newest $4 dead rows of the same name, or of the same host among the unnamed rows.
func PruneInstanceLives(s string) string {
	return pruneDeadInstances(s,
		`id <> $1::uuid AND (CASE WHEN $2::text IS NULL THEN name IS NULL AND host = $3::text ELSE name = $2::text END)`,
		`$4::int`)
}

// TrimDeadInstances keeps the newest $1 dead rows in all (trimDeadInstances, plans.ts:616-618). The
// supervise pass runs it with InstanceDeadKept.
func TrimDeadInstances(s string) string {
	return pruneDeadInstances(s, `true`, `$1::int`)
}

// crashSlot is the rows a crash restart count looks at (crashSlot, plans.ts:620-651): the earlier
// lives on this name and host that started before this one and last beat no later than its start,
// minus another instance of this same process ($4 its pid, $5 when the process started); then the
// streak of those not stopped since the last one that was.
func crashSlot(s string) string {
	return `
    me AS (SELECT id, started_on FROM ` + q(s, "instance") + ` WHERE id = $1::uuid),
    slot AS (
      SELECT i.*
      FROM ` + q(s, "instance") + ` i, me
      WHERE i.id <> me.id
        AND i.host = $3::text
        AND (i.name = $2::text OR (i.name IS NULL AND $2::text IS NULL))
        AND i.started_on < me.started_on
        AND i.heartbeat_on <= me.started_on
        AND NOT (i.pid = $4::int AND i.started_on >= $5::timestamptz)
    ),
    boundary AS (SELECT max(started_on) as at FROM slot WHERE stopped_on IS NOT NULL),
    streak AS (
      SELECT s.*
      FROM slot s, boundary b
      WHERE s.stopped_on IS NULL
        AND (b.at IS NULL OR s.started_on > b.at)
    )`
}

// crashDead is a streak row known to have ended: quiet, or an earlier process that reused this pid
// and last beat before this process started (crashDead, plans.ts:653-656).
func crashDead(s string) string {
	return `(` + quietSince(s) + `
        OR (pid = $4::int AND heartbeat_on < $5::timestamptz))`
}

// CountCrashRestarts numbers the dead lives of the current streak from the earliest one still kept,
// whose count stands for any the pruning has taken, and writes each later life's count and this
// instance's (countCrashRestarts, plans.ts:658-690). Rewriting the streak keeps the counts exact: a
// life that crashed before its own recount is corrected by its successor. $1 this instance's id, $2
// its name or NULL, $3 its host, $4 its pid, $5 when its process started.
func CountCrashRestarts(s string) string {
	return `
    WITH ` + crashSlot(s) + `,
    crashed AS (
      SELECT id, crash_restarts, crash_restarts_since, heartbeat_on,
        row_number() OVER (ORDER BY started_on, id) as n,
        count(*) OVER () as k
      FROM streak
      WHERE ` + crashDead(s) + `
    ),
    head AS (
      SELECT crash_restarts as base, COALESCE(crash_restarts_since, heartbeat_on) as since, k
      FROM crashed WHERE n = 1
    ),
    counts AS (
      SELECT c.id, h.base + c.n - 1 as restarts, h.since
      FROM crashed c, head h
      WHERE c.n > 1
      UNION ALL
      SELECT me.id, COALESCE(h.base + h.k, 0), h.since
      FROM me LEFT JOIN head h ON true
    )
    UPDATE ` + q(s, "instance") + ` i
    SET crash_restarts = counts.restarts::int,
      crash_restarts_since = counts.since
    FROM counts
    WHERE i.id = counts.id
  `
}

// CrashRecountAt returns "recountAt": when the streak rows CountCrashRestarts could not judge yet
// would go quiet, or NULL when there are none (crashRecountAt, plans.ts:692-701). The registry
// counts again then. Its parameters are CountCrashRestarts'.
func CrashRecountAt(s string) string {
	return `
    WITH ` + crashSlot(s) + `
    SELECT max(heartbeat_on + heartbeat_seconds * ` + quietBeats + ` * interval '1 second') as "recountAt"
    FROM streak
    WHERE NOT ` + crashDead(s) + `
  `
}

// instanceColumns are the columns a registration and a heartbeat write, in the order of their
// parameters (INSTANCE_COLUMNS, plans.ts:707-709).
const instanceColumns = `id, name, host, pid, version, go_version, heartbeat_seconds,
      supervise, schedule, migrate, persist_queue_stats, persist_warnings,
      pool_max, pool_total, pool_idle, pool_waiting, workers, metrics, config, application_name, started_on, heartbeat_on`

// instanceValues binds $1 to $19 and reads application_name from the writing session
// (INSTANCE_VALUES, plans.ts:711-712).
const instanceValues = `$1::uuid, $2::text, $3::text, $4::int, $5::text, $6::text, $7::int, $8::bool, $9::bool, $10::bool, $11::bool, $12::bool,
      $13::int, $14::int, $15::int, $16::int, $17::text::jsonb, $18::text::jsonb, $19::text::jsonb,
      current_setting('application_name')`

// instanceBeat is what every heartbeat refreshes (INSTANCE_BEAT, plans.ts:714-720).
const instanceBeat = `pool_max = EXCLUDED.pool_max,
        pool_total = EXCLUDED.pool_total,
        pool_idle = EXCLUDED.pool_idle,
        pool_waiting = EXCLUDED.pool_waiting,
        workers = EXCLUDED.workers,
        metrics = EXCLUDED.metrics,
        heartbeat_on = EXCLUDED.heartbeat_on`

// RegisterInstance writes this instance's row and returns its "startedOn" (registerInstance,
// plans.ts:722-747). $1 the id, $2 the name or NULL, $3 the host, $4 the pid, $5 the abay version,
// $6 the Go version, $7 the heartbeat in seconds, $8 to $12 supervise, schedule, migrate,
// persist_queue_stats and persist_warnings, $13 to $16 the pool counts or NULL, $17 workers, $18
// metrics and $19 config as JSON text. Registering replaces the row, so a client started again after
// Stop reads as live again from a new started_on, with its crash count reset.
func RegisterInstance(s string) string {
	now := q(s, "job_now()")
	return `
    INSERT INTO ` + q(s, "instance") + ` (` + instanceColumns + `)
    VALUES (` + instanceValues + `, ` + now + `, ` + now + `)
    ON CONFLICT (id) DO UPDATE SET
      name = EXCLUDED.name,
      host = EXCLUDED.host,
      pid = EXCLUDED.pid,
      version = EXCLUDED.version,
      go_version = EXCLUDED.go_version,
      heartbeat_seconds = EXCLUDED.heartbeat_seconds,
      supervise = EXCLUDED.supervise,
      schedule = EXCLUDED.schedule,
      migrate = EXCLUDED.migrate,
      persist_queue_stats = EXCLUDED.persist_queue_stats,
      persist_warnings = EXCLUDED.persist_warnings,
      application_name = EXCLUDED.application_name,
      config = EXCLUDED.config,
      started_on = EXCLUDED.started_on,
      stopped_on = NULL,
      crash_restarts = 0,
      crash_restarts_since = NULL,
      ` + instanceBeat + `
    RETURNING started_on as "startedOn"
  `
}

// HeartbeatInstance refreshes this instance's row (heartbeatInstance, plans.ts:749-756). Its
// parameters are RegisterInstance's, and $20 the started_on the registration returned. It is an
// upsert, so a row the retention deleted while the process was paused comes back on the next beat,
// with the start it registered.
func HeartbeatInstance(s string) string {
	return `
    INSERT INTO ` + q(s, "instance") + ` (` + instanceColumns + `)
    VALUES (` + instanceValues + `, $20::timestamptz, ` + q(s, "job_now()") + `)
    ON CONFLICT (id) DO UPDATE SET
      ` + instanceBeat + `
  `
}

// StopInstance marks the row of instance $1 stopped (stopInstance, plans.ts:758-760).
func StopInstance(s string) string {
	return `UPDATE ` + q(s, "instance") + ` SET stopped_on = ` + q(s, "job_now()") + ` WHERE id = $1::uuid`
}

// DeleteOldInstances deletes the rows whose heartbeat has not moved for $1 days, stopped or quiet
// alike (deleteOldInstances, plans.ts:762-769). A live row never qualifies, since its heartbeat keeps
// moving. The supervise pass runs it with InstanceRetentionDays.
func DeleteOldInstances(s string) string {
	return `
    DELETE FROM ` + q(s, "instance") + `
    WHERE heartbeat_on < ` + q(s, "job_now()") + ` - $1::int * interval '1 day'
  `
}

// GetInstances reads the registry in (started_on, id) order (getInstances, plans.ts:771-807). With
// after, $1 is the previous page's last instance id, whose started_on is read back from its row, and
// the limit is $2; without, the limit is $1. live is the complement of instanceDead.
func GetInstances(s string, after bool) string {
	where, limit := "", "$1::int"
	if after {
		where = `WHERE (started_on, id) > ((SELECT started_on FROM ` + q(s, "instance") + ` WHERE id = $1::uuid), $1::uuid)`
		limit = "$2::int"
	}
	return `
    SELECT
      id::text,
      name,
      host,
      pid,
      version,
      go_version,
      application_name,
      heartbeat_seconds,
      supervise,
      schedule,
      migrate,
      persist_queue_stats,
      persist_warnings,
      pool_max,
      pool_total,
      pool_idle,
      pool_waiting,
      workers::text,
      metrics::text,
      config::text,
      crash_restarts,
      crash_restarts_since,
      started_on,
      heartbeat_on,
      stopped_on,
      stopped_on IS NULL AND heartbeat_on >= ` + q(s, "job_now()") + ` - heartbeat_seconds * ` + quietBeats + ` * interval '1 second' as live
    FROM ` + q(s, "instance") + `
    ` + where + `
    ORDER BY started_on, id
    LIMIT ` + limit + `
  `
}

// InstanceExists returns a row when instance $1 has a row (instanceExists, plans.ts:809-811).
// GetInstances runs it after an empty page read after an id, to tell the end of the list from an id
// that was deleted since.
func InstanceExists(s string) string {
	return `SELECT 1 FROM ` + q(s, "instance") + ` WHERE id = $1::uuid`
}
