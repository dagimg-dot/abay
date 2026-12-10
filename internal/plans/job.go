package plans

import (
	"regexp"
	"strconv"
	"strings"

	"github.com/dagimg-dot/abay/internal/schema"
)

// Job states, in the declaration order of the job_state enum. The order is load-bearing: the
// statements below use state < 'active' for "queued" (created or retry) and state > 'active' for
// "finished".
const (
	StateCreated   = "created"
	StateRetry     = "retry"
	StateActive    = "active"
	StateCompleted = "completed"
	StateCancelled = "cancelled"
	StateFailed    = "failed"
)

// Queue policies, as stored in queue.policy and copied onto each job.
const (
	PolicyStandard      = "standard"
	PolicyShort         = "short"
	PolicySingleton     = "singleton"
	PolicyStately       = "stately"
	PolicyExclusive     = "exclusive"
	PolicyKeyStrictFIFO = "key_strict_fifo"
)

// Defaults an inserted job falls back to when neither the job nor its queue row sets a value. They
// only apply to a queue deleted after the caller cached it, since a queue's own columns are NOT
// NULL; the insert then reaches the q_fkey foreign key and fails there.
const (
	defaultExpireSeconds    = 900
	defaultDeletionSeconds  = 7 * 24 * 60 * 60
	defaultRetentionSeconds = 14 * 24 * 60 * 60
	defaultRetryLimit       = 2
	defaultRetryDelay       = 0
)

// JobColumnsMin is what a fetch returns without metadata, in scan order: id, name, data,
// retryCount, expireInSeconds, heartbeatSeconds, groupId, groupTier.
const JobColumnsMin = `id, name, data, retry_count as "retryCount", expire_seconds as "expireInSeconds", heartbeat_seconds as "heartbeatSeconds", group_id as "groupId", group_tier as "groupTier"`

// JobColumnsAll is JobColumnsMin followed by every metadata column, in scan order.
const JobColumnsAll = JobColumnsMin + `,
  policy,
  state,
  priority,
  retry_limit as "retryLimit",
  retry_delay as "retryDelay",
  retry_backoff as "retryBackoff",
  retry_delay_max as "retryDelayMax",
  start_after as "startAfter",
  started_on as "startedOn",
  singleton_key as "singletonKey",
  singleton_on as "singletonOn",
  deletion_seconds as "deleteAfterSeconds",
  heartbeat_on as "heartbeatOn",
  created_on as "createdOn",
  completed_on as "completedOn",
  keep_until as "keepUntil",
  dead_letter as "deadLetter",
  blocked,
  blocking,
  pending_dependencies as "pendingDependencies",
  output,
  source_name as "sourceName",
  source_id as "sourceId",
  source_created_on as "sourceCreatedOn",
  source_retry_count as "sourceRetryCount",
  source_output as "sourceOutput",
  source_root_id as "sourceRootId"
`

// policyLiteral returns a policy as a SQL literal, or "" for a value that is not a policy. Only
// these constants are ever interpolated, never the string read from the database.
func policyLiteral(policy string) string {
	switch policy {
	case PolicyStandard, PolicyShort, PolicySingleton, PolicyStately, PolicyExclusive, PolicyKeyStrictFIFO:
		return "'" + policy + "'"
	}
	return ""
}

// ---------------------------------------------------------------------------------------------
// Insert

// isDateTimeString reports, in SQL, whether a startAfter string is an absolute date time rather
// than a delay: one ending in 'Z' or starting with an ISO 8601 calendar date. Anything else is cast
// as a Postgres interval. abay sends either RFC 3339 in UTC (ending in 'Z') or a number of seconds.
func isDateTimeString(expression string) string {
	return `(right(` + expression + `, 1) = 'Z' OR ` + expression + ` ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}')`
}

// JobInsertColumns are the columns a job insert writes, in the order of JobInsertValues. InsertJobs
// and the scheduler's statement share them, so a scheduled job is built exactly as a sent one.
const JobInsertColumns = `
      id,
      name,
      data,
      priority,
      start_after,
      created_on,
      singleton_key,
      singleton_on,
      group_id,
      group_tier,
      expire_seconds,
      deletion_seconds,
      keep_until,
      retry_limit,
      retry_delay,
      retry_backoff,
      retry_delay_max,
      policy,
      dead_letter,
      heartbeat_seconds,
      blocked,
      blocking,
      pending_dependencies,
      trace_context`

// JobInsertValues is the select list matching JobInsertColumns, read off a recordset row aliased j
// (with start_after resolved by JobStartAfter) and its queue row aliased q. nameExpr is the SQL
// expression for the queue name, a bind parameter such as "$2::text" or a recordset column.
// slotClause is an optional leading WHEN branch of the singleton_on CASE that lets a row name its
// throttle slot outright (the scheduler's), or "".
//
// Each inheritable setting is the job's own value, else the queue's, else the schema default. The
// throttle slot is the start of the fixed-width slot, aligned to the Unix epoch, that holds
// job_now() + singletonOffset. keep_until is the retention window counted from start_after.
func JobInsertValues(s, nameExpr, slotClause string) string {
	now := q(s, "job_now()")
	return `COALESCE(id, gen_random_uuid()) as id,
      ` + nameExpr + ` as name,
      data,
      COALESCE(priority, 0) as priority,
      j.start_after,
      ` + now + ` as created_on,
      "singletonKey",
      CASE
        ` + slotClause + `
        WHEN "singletonSeconds" IS NOT NULL THEN 'epoch'::timestamp + '1s'::interval * ("singletonSeconds"::float8 * floor(( date_part('epoch', ` + now + `) + COALESCE("singletonOffset",0)::float8) / "singletonSeconds"::float8 ))
        ELSE NULL
        END as singleton_on,
      "groupId" as group_id,
      "groupTier" as group_tier,
      COALESCE("expireInSeconds", q.expire_seconds, ` + strconv.Itoa(defaultExpireSeconds) + `) as expire_seconds,
      COALESCE("deleteAfterSeconds", q.deletion_seconds, ` + strconv.Itoa(defaultDeletionSeconds) + `) as deletion_seconds,
      j.start_after + (COALESCE("retentionSeconds", q.retention_seconds, ` + strconv.Itoa(defaultRetentionSeconds) + `) * interval '1s') as keep_until,
      COALESCE("retryLimit", q.retry_limit, ` + strconv.Itoa(defaultRetryLimit) + `) as retry_limit,
      COALESCE("retryDelay", q.retry_delay, ` + strconv.Itoa(defaultRetryDelay) + `) as retry_delay,
      COALESCE("retryBackoff", q.retry_backoff, false) as retry_backoff,
      COALESCE("retryDelayMax", q.retry_delay_max) as retry_delay_max,
      q.policy,
      COALESCE("deadLetter", q.dead_letter) as dead_letter,
      COALESCE("heartbeatSeconds", q.heartbeat_seconds) as heartbeat_seconds,
      COALESCE(blocked, false) as blocked,
      COALESCE(blocking, false) as blocking,
      COALESCE("pendingDependencies", 0) as pending_dependencies,
      "__traceContext" as trace_context`
}

// JobStartAfter resolves a recordset row's "startAfter" text into the start_after column: an
// absolute date time is cast to timestamptz, anything else is an interval added to job_now(), and
// a missing value is now.
func JobStartAfter(s string) string {
	return `CASE
          WHEN ` + isDateTimeString(`"startAfter"`) + ` THEN CAST("startAfter" as timestamp with time zone)
          ELSE ` + q(s, "job_now()") + ` + CAST(COALESCE("startAfter",'0') as interval)
          END as start_after`
}

// JobRecordsetColumns is the column definition list of the json_to_recordset a job insert reads.
// extra is inserted before "groupId" for statements that declare more columns, or "". The JSON
// keys follow pg-boss's names; the SQL send functions accept the same keys.
func JobRecordsetColumns(extra string) string {
	return `id uuid,
        priority integer,
        data jsonb,
        "startAfter" text,
        "retryLimit" integer,
        "retryDelay" integer,
        "retryDelayMax" integer,
        "retryBackoff" boolean,
        "singletonKey" text,
        "singletonSeconds" integer,
        "singletonOffset" integer,
        ` + extra + `
        "groupId" text,
        "groupTier" text,
        "expireInSeconds" integer,
        "deleteAfterSeconds" integer,
        "retentionSeconds" integer,
        "deadLetter" text,
        "heartbeatSeconds" integer,
        blocked boolean,
        blocking boolean,
        "pendingDependencies" integer,
        "__traceContext" jsonb`
}

// InsertJobsOptions shapes InsertJobs.
type InsertJobsOptions struct {
	// Table is the queue's physical job table, validated.
	Table string
	// Notify sends one NOTIFY on the schema's channel, with the queue name as payload, in the same
	// transaction when at least one inserted job can run now. For queues with notify set.
	Notify bool
	// Slots declares a "__singletonSlot" recordset column with which a row names its throttle slot
	// outright. Only the scheduler asks for it.
	Slots bool
	// UpsertByKey marks every inserted job with upsert_by_key, for job_i13.
	UpsertByKey bool
}

// InsertJobs inserts jobs into one queue and returns the id of each job inserted. $1 is the JSON
// text of an array of job objects with the keys of JobRecordsetColumns, $2 the queue name.
//
// A job a unique index refuses (a queue policy, a throttle slot, a duplicate id) is skipped by ON
// CONFLICT DO NOTHING and returns no row, so the returned ids are not aligned with the input once
// any is skipped. Rows go in sorted by singleton key: an insert that meets another transaction's
// uncommitted row on a unique index waits for it, and two batches taking the same keys in opposite
// orders would deadlock (pg-boss #1015).
//
// The queue row is LEFT JOINed and every NOT NULL column it supplies falls back to a default, so a
// job for a queue deleted after the caller cached it still reaches the q_fkey foreign key and fails
// there (23503) rather than producing no row, which would read the same as a policy refusal.
func InsertJobs(s string, o InsertJobsOptions) string {
	returning := "RETURNING id"
	if o.Notify {
		returning = "RETURNING id, start_after"
	}
	slotClause, extra := "", ""
	if o.Slots {
		slotClause = `WHEN "__singletonSlot" IS NOT NULL THEN CAST("__singletonSlot" as timestamp)`
		extra = `"__singletonSlot" text,`
	}
	upsertCol, upsertVal := "", ""
	if o.UpsertByKey {
		upsertCol, upsertVal = ", upsert_by_key", ", true as upsert_by_key"
	}
	insert := `
    INSERT INTO ` + q(s, o.Table) + ` (
      ` + JobInsertColumns + upsertCol + `
    )
    SELECT
      ` + JobInsertValues(s, "$2::text", slotClause) + upsertVal + `
    FROM (
      SELECT *, ` + JobStartAfter(s) + `
      FROM json_to_recordset($1::text::json) as x (
        ` + JobRecordsetColumns(extra) + `
      )
    ) j
    LEFT JOIN ` + q(s, "queue") + ` q ON q.name = $2::text
    ORDER BY "singletonKey"
    ON CONFLICT DO NOTHING
    ` + returning + `
  `
	if !o.Notify {
		return insert
	}
	// One NOTIFY, committed with the insert, only when an inserted job can run now. The notified CTE
	// is referenced from the final WHERE so Postgres evaluates it.
	return `
    WITH ins AS (
      ` + insert + `
    ),
    notified AS (
      SELECT pg_notify(` + schema.NotifyChannelSQL(s) + `, $2::text)
      FROM ins WHERE start_after <= ` + q(s, "job_now()") + ` LIMIT 1
    )
    SELECT id FROM ins WHERE (SELECT count(*) FROM notified) >= 0
  `
}

// GetTime reads job_now() as Unix milliseconds ("time").
func GetTime(s string) string {
	return `SELECT round(date_part('epoch', ` + q(s, "job_now()") + `) * 1000)::float8 as time`
}

// ---------------------------------------------------------------------------------------------
// Fetch

// FetchOptions shapes FetchNextJob.
type FetchOptions struct {
	// Table is the queue's physical job table, validated.
	Table string
	// Policy is the queue's policy. singleton and stately add the active-key probe,
	// key_strict_fifo the per-key heads.
	Policy string
	// Limit is the batch size. It is bound as $2; above 1 on a singleton or stately queue it also
	// adds the one-job-per-key ranking.
	Limit int
	// IncludeMetadata returns JobColumnsAll instead of JobColumnsMin.
	IncludeMetadata bool
	// IgnoreStartAfter fetches jobs whose start_after is still in the future.
	IgnoreStartAfter bool
	// IgnoreGroups skips the jobs of the groups in a text[] parameter. Jobs without a group are
	// never skipped. A worker's local group concurrency passes the groups it has saturated.
	IgnoreGroups bool
	// GroupConcurrency limits how many jobs of one group_id may be active at once. The default
	// limit is an int parameter. Jobs without a group are not limited.
	GroupConcurrency bool
	// GroupTiers adds a parameter holding the JSON text of an object that maps group_tier to its
	// limit, which applies instead of the default limit.
	GroupTiers bool
	// GroupLimitOne says the default limit is 1. Without GroupTiers that selects the shortcut: a
	// live probe for an active job of the group instead of the map of active counts.
	GroupLimitOne bool
	// MinPriority and MaxPriority add priority bounds.
	MinPriority bool
	MaxPriority bool
}

// FetchNextJob claims up to $2 jobs of queue $1: they become active with started_on and
// heartbeat_on set to now, and retry_count goes up by one when the job was started before. It
// returns the claimed jobs as updated. The parameters after $2 are present only when their option
// is set, in this order: IgnoreGroups, GroupConcurrency (the default limit), GroupTiers,
// MinPriority, MaxPriority. The order follows pg-boss's buildFetchParams.
//
// Jobs are taken in priority, then creation order, which the job_i11 index serves without a sort.
// FOR UPDATE SKIP LOCKED lets concurrent fetchers take disjoint rows, and a row claimed and
// committed meanwhile drops out when Postgres re-checks state < 'active' on the locked version. The
// pause gate reads the queue row live and is planned as a one-time filter, so a paused queue does
// not scan the job table.
//
// On a singleton or stately queue, a job whose key already has an active job is skipped by a live
// probe, so it does not lose the claim to a unique violation and hold up the keys behind it; a
// batch takes one job per key. A unique violation can still come from a concurrent fetch, and the
// caller treats it as an empty fetch. On a key_strict_fifo queue only the head of each key may be
// taken (a retry job is always its key's head, since retry sorts after created), and only while no
// other job of the key is active, retrying or failed.
//
// Group concurrency is pg-boss 12.41.0's. With a default limit of 1 and no tiers, a job whose group
// has an active job is skipped by a live probe (job_i7 serves it). Otherwise the active jobs of
// each group are counted once into a JSONB map, MATERIALIZED, and each candidate looks its group up
// in it: a pre-filter in "next" drops groups already at their limit, and group_ranking keeps, per
// group, only as many of the candidates as the group has free slots, in claim order. With a
// singleton ranking the group ranking runs on its survivors. The UPDATE matches the survivors
// through an uncorrelated ARRAY(...) InitPlan, so stale estimates cannot make Postgres run the
// ranking once per job table row. The counts come from the statement's snapshot, so two fetches
// that run at once can both take a group's last slot; the caller counts again after the claim
// commits and gives the excess back (pg-boss manager.ts #fetch).
func FetchNextJob(s string, o FetchOptions) string {
	jobs := q(s, o.Table)
	now := q(s, "job_now()")
	keyStrictFIFO := o.Policy == PolicyKeyStrictFIFO
	singletonPolicy := o.Policy == PolicySingleton || o.Policy == PolicyStately
	singletonFetch := o.Limit > 1 && singletonPolicy
	hasGroups := o.GroupConcurrency
	singleGroup := hasGroups && !o.GroupTiers && o.GroupLimitOne
	groupCounts := hasGroups && !singleGroup

	n := 2
	next := func() string {
		n++
		return "$" + strconv.Itoa(n)
	}
	ignoreParam, defaultParam, tiersParam, minParam, maxParam := "", "", "", "", ""
	if o.IgnoreGroups {
		ignoreParam = next() + "::text[]"
	}
	if hasGroups {
		defaultParam = next() + "::int"
		if o.GroupTiers {
			tiersParam = next() + "::text::jsonb"
		}
	}
	if o.MinPriority {
		minParam = next() + "::int"
	}
	if o.MaxPriority {
		maxParam = next() + "::int"
	}
	// groupLimit is unqualified on purpose: in "next" group_tier is j's, in group_filtered it is
	// group_ranking's.
	groupLimit := defaultParam
	if o.GroupTiers {
		groupLimit = "COALESCE((" + tiersParam + " ->> group_tier)::int, " + defaultParam + ")"
	}
	activeCount := "COALESCE(((SELECT counts FROM active_group_count_map) ->> j.group_id)::int, 0)"

	selectCols := "j.id"
	if singletonFetch {
		selectCols += ", j.singleton_key"
	}
	if hasGroups {
		selectCols += ", j.group_id, j.group_tier"
	}
	if singletonFetch || hasGroups {
		// The rankings pick jobs within a key or a group, so they need the order of next.
		selectCols += ", j.priority, j.created_on"
	}
	if groupCounts {
		selectCols += ", " + activeCount + " as active_cnt"
	}

	countsCTE := ""
	if groupCounts {
		countsCTE = `active_group_count_map AS MATERIALIZED (
        SELECT COALESCE(jsonb_object_agg(group_id, active_cnt), '{}'::jsonb) as counts
        FROM (
          SELECT group_id, COUNT(*)::int as active_cnt
          FROM ` + jobs + `
          WHERE name = $1 AND state = '` + StateActive + `' AND group_id IS NOT NULL
          GROUP BY group_id
        ) active_groups
      ), `
	}

	headsCTE := ""
	if keyStrictFIFO {
		due := ""
		if !o.IgnoreStartAfter {
			due = "AND h.start_after <= " + now
		}
		headsCTE = `strict_fifo_heads AS MATERIALIZED (
        SELECT DISTINCT ON (h.singleton_key) h.id
        FROM ` + jobs + ` h
        WHERE h.name = $1
          AND h.state < '` + StateActive + `'
          AND NOT h.blocked
          AND h.policy = '` + PolicyKeyStrictFIFO + `'
          ` + due + `
        ORDER BY h.singleton_key, h.state DESC, h.created_on, h.id
      ), `
	}

	conds := []string{
		"j.name = $1",
		"j.state < '" + StateActive + "'",
		"NOT j.blocked",
		"NOT EXISTS (SELECT 1 FROM " + q(s, "queue") + " pq WHERE pq.name = $1 AND pq.paused_on IS NOT NULL)",
	}
	if !o.IgnoreStartAfter {
		conds = append(conds, "j.start_after <= "+now)
	}
	if keyStrictFIFO {
		conds = append(conds,
			"j.id IN (SELECT id FROM strict_fifo_heads)",
			`NOT EXISTS (
            SELECT 1
            FROM `+jobs+` b
            WHERE b.name = j.name
              AND b.singleton_key = j.singleton_key
              AND b.state IN ('`+StateActive+`', '`+StateRetry+`', '`+StateFailed+`')
              AND b.policy = '`+PolicyKeyStrictFIFO+`'
              AND b.id <> j.id
          )`)
	}
	if singletonPolicy {
		conds = append(conds, `NOT EXISTS (
            SELECT 1
            FROM `+jobs+` singleton_probe
            WHERE singleton_probe.name = j.name
              AND singleton_probe.state = '`+StateActive+`'
              AND singleton_probe.policy = `+policyLiteral(o.Policy)+`
              AND COALESCE(singleton_probe.singleton_key, '') = COALESCE(j.singleton_key, '')
          )`)
	}
	if o.IgnoreGroups {
		conds = append(conds, "(j.group_id IS NULL OR j.group_id <> ALL("+ignoreParam+"))")
	}
	if o.MinPriority {
		conds = append(conds, "j.priority >= "+minParam)
	}
	if o.MaxPriority {
		conds = append(conds, "j.priority <= "+maxParam)
	}
	switch {
	case singleGroup:
		conds = append(conds, `(j.group_id IS NULL
            OR NOT EXISTS (
              SELECT 1
              FROM `+jobs+` active_group_probe
              WHERE active_group_probe.name = $1
                AND active_group_probe.state = '`+StateActive+`'
                AND active_group_probe.group_id IS NOT NULL
                AND active_group_probe.group_id = j.group_id
            ))`)
	case groupCounts:
		conds = append(conds, "(j.group_id IS NULL\n            OR "+activeCount+" < "+groupLimit+")")
	}

	nextCTE := `
      next AS (
        SELECT ` + selectCols + `
        FROM ` + jobs + ` j
        WHERE ` + strings.Join(conds, "\n          AND ") + `
        ORDER BY j.priority desc, j.created_on
        LIMIT $2
        FOR UPDATE OF j SKIP LOCKED
      )`

	singletonCTE, final, rankFilter := "", "next", ""
	if singletonFetch {
		carried := ""
		if hasGroups {
			carried = "priority, created_on, group_id, group_tier, "
		}
		if groupCounts {
			carried += "active_cnt, "
		}
		singletonCTE = `, singleton_ranking AS (
        SELECT id, ` + carried + `
          row_number() OVER (PARTITION BY singleton_key ORDER BY priority desc, created_on) as singleton_rn
        FROM next
      )`
		final, rankFilter = "singleton_ranking", "AND singleton_rn = 1"
	}

	groupCTEs := ""
	if hasGroups {
		source, singletonRN, survivors, activeCnt := "next", "", "", "0"
		if singletonFetch {
			source, singletonRN, survivors = "singleton_ranking", ", singleton_rn", "WHERE singleton_rn = 1"
		}
		if groupCounts {
			activeCnt = "t.active_cnt"
		}
		groupCTEs = `,
      group_ranking AS (
        SELECT t.id
          , t.group_id
          , t.group_tier
          ` + singletonRN + `
          , ROW_NUMBER() OVER (PARTITION BY t.group_id ORDER BY t.priority desc, t.created_on) as group_rn
          , ` + activeCnt + ` as active_cnt
        FROM ` + source + ` t
        ` + survivors + `
      ),
      group_filtered AS (
        SELECT id FROM group_ranking
        WHERE group_id IS NULL
          OR (active_cnt + group_rn) <= ` + groupLimit + `
      )`
	}

	// Without groups the UPDATE joins the last CTE. With groups it matches the survivors through an
	// uncorrelated ARRAY InitPlan, and the singleton filter has already run in group_ranking.
	source := "FROM " + final
	match := "j.id = " + final + ".id"
	if hasGroups {
		source, rankFilter = "", ""
		match = "j.id = ANY (ARRAY(SELECT id FROM group_filtered))"
	}

	cols := JobColumnsMin
	if o.IncludeMetadata {
		cols = JobColumnsAll
	}
	return `
      WITH
      ` + headsCTE + `
      ` + countsCTE + `
      ` + nextCTE + `
      ` + singletonCTE + `
      ` + groupCTEs + `
      UPDATE ` + jobs + ` j SET
        state = '` + StateActive + `',
        started_on = ` + now + `,
        heartbeat_on = ` + now + `,
        retry_count = CASE WHEN started_on IS NOT NULL THEN retry_count + 1 ELSE retry_count END
      ` + source + `
      WHERE name = $1 AND ` + match + `
      ` + rankFilter + `
      RETURNING j.` + cols + `
    `
}

// GetActiveGroupCounts counts the active jobs of queue $1 in each group of $2 (text[]), as rows of
// group_id and "count". Groups with no active job have no row. job_i7 serves it. A fetch with group
// concurrency runs it after its claim committed, to find what it claimed past a limit (pg-boss
// getActiveGroupCounts).
func GetActiveGroupCounts(s, table string) string {
	return `
    SELECT group_id, COUNT(*)::int AS count
    FROM ` + q(s, table) + `
    WHERE name = $1
      AND state = '` + StateActive + `'
      AND group_id = ANY($2::text[])
    GROUP BY group_id
  `
}

// ---------------------------------------------------------------------------------------------
// Attempt fence

// attemptFence limits a settle to the attempt each job was fetched at (pg-boss #925). A worker whose
// claim lapsed keeps running its handler, and by the time it settles the job can be active again
// under a newer claim. Every re-claim increments retry_count, so the value a fetch returned names
// its attempt. param is a text[] of 'id:retry_count' pairs (AttemptPairs). Always paired with
// state = 'active': a job failed back to retry still carries the stale attempt's retry_count until
// it is claimed again. A single = ANY over a parameter array is hashed by Postgres, so a fenced
// settle costs about the same as an unfenced one.
//
// restoreJobs clears started_on, so the claim after a restore does not increment retry_count and
// the fence cannot tell those two attempts apart.
func attemptFence(param int) string {
	return `AND state = '` + StateActive + `'
        AND (id::text || ':' || retry_count::text) = ANY($` + strconv.Itoa(param) + `::text[])`
}

// AttemptPairs builds the attempt fence parameter for jobs ids fetched at attempts (parallel
// slices). The ids must be canonical (CanonicalUUID), since the fence compares id::text, which
// Postgres always renders lower case and hyphenated.
func AttemptPairs(ids []string, attempts []int) []string {
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = id + ":" + strconv.Itoa(attempts[i])
	}
	return out
}

// uuidInput is every spelling the uuid type accepts: 32 hex digits, a hyphen allowed after any group
// of four but the last, optionally inside one pair of braces.
var uuidInput = regexp.MustCompile(`^(?:\{[0-9a-fA-F]{4}(?:-?[0-9a-fA-F]{4}){7}\}|[0-9a-fA-F]{4}(?:-?[0-9a-fA-F]{4}){7})$`)

// CanonicalUUID returns id in the form Postgres renders a uuid (lower case, hyphenated) and true,
// or "" and false when id is not a spelling the uuid type accepts.
func CanonicalUUID(id string) (string, bool) {
	if !uuidInput.MatchString(id) {
		return "", false
	}
	h := strings.ToLower(strings.NewReplacer("{", "", "}", "", "-", "").Replace(id))
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:], true
}

// ---------------------------------------------------------------------------------------------
// Settle

// settledCountAndIds is the tail of the fail and touch statements: how many rows the mutation
// touched ("count") and which ("ids"). Cancel and delete end with settledFreed, and complete with
// its own tail that adds "blocking".
const settledCountAndIds = "SELECT COUNT(*), COALESCE(array_agg(id), '{}'::uuid[]) AS ids FROM results"

// retentionWindow is a job's retention window, keepUntil - startAfter, as a number of seconds.
// Every statement that moves start_after adds it to the new value, so a job never loses its
// retention by moving. A plain difference would be justified into days, and a day across DST is 23
// or 25 hours.
func retentionWindow(keepUntil, startAfter string) string {
	return `(extract(epoch from (` + keepUntil + ` - ` + startAfter + `)) * interval '1s')`
}

// retainedOn is the queue's retained_on, for statements that report how many of the finished jobs
// they moved were counted in retained_count. $1 is the queue name.
func retainedOn(s string) string {
	return `(SELECT retained_on FROM ` + q(s, "queue") + ` WHERE name = $1)`
}

// slotPolicies are the policies whose fetch holds a key's jobs back while another job of the key
// holds a slot: an active job for singleton and stately, an active, retry or failed one for
// key_strict_fifo.
const slotPolicies = `('` + PolicySingleton + `', '` + PolicyStately + `', '` + PolicyKeyStrictFIFO + `')`

// freesSlot is true for a settled job row whose settle can let a fetch claim a job it held back:
// one in a concurrency group, or one of a policy in slotPolicies.
const freesSlot = `(group_id IS NOT NULL OR policy IN ` + slotPolicies + `)`

// slotNotified returns, with notify, the "notified" CTE of CompleteJobs, CancelJobs and
// DeleteJobsByID and the condition that makes their final SELECT reference it: one pg_notify for queue
// $1 when a settled row ("results", with its "frees" column) may have freed a slot. Without notify
// both are empty. The caller passes the queue's cached notify setting, as it does to InsertJobs. abay
// addition: pg-boss 12.41.0 sends no NOTIFY when a job is settled, so a job held back by a group
// limit or a policy waits for the next poll.
func slotNotified(s string, notify bool) (cte, cond string) {
	if !notify {
		return "", ""
	}
	return `,
    notified AS (
      SELECT pg_notify(` + schema.NotifyChannelSQL(s) + `, $1::text)
      FROM results WHERE frees LIMIT 1
    )`, notifiedCond
}

// whereAll returns a WHERE clause, with a leading space, of the conditions that are not empty
// joined by AND, or "" when every one is empty.
func whereAll(conds ...string) string {
	var kept []string
	for _, c := range conds {
		if c != "" {
			kept = append(kept, c)
		}
	}
	if len(kept) == 0 {
		return ""
	}
	return " WHERE " + strings.Join(kept, " AND ")
}

// settledFreed is settledCountAndIds plus "freed": whether a settled row may have freed a slot, so
// the caller wakes this process's workers.
const settledFreed = "SELECT COUNT(*), COALESCE(array_agg(id), '{}'::uuid[]) AS ids, COALESCE(bool_or(frees), false) AS freed FROM results"

// flowNotified is the "flow_notified" CTE of CompleteJobs: one pg_notify with the payload
// schema.FlowNotifyPrefix followed by queue $1 when a completed row ("results", with its
// "blocking" column) is a flow parent, so the flow resolver of every listening instance passes it
// on at once. It is sent whatever the queue's notify setting, because it is meant for the
// resolvers, not the queue's workers. abay addition: pg-boss leaves a completed parent to the
// resolver's next interval.
func flowNotified(s string) string {
	return `,
    flow_notified AS (
      SELECT pg_notify(` + schema.NotifyChannelSQL(s) + `, '` + schema.FlowNotifyPrefix + `' || $1::text)
      FROM results WHERE blocking LIMIT 1
    )`
}

// CompleteJobs completes jobs: active ones, or with includeQueued created, retry and active ones,
// which also clears blocked and pending_dependencies (a flow child completed by hand). $1 is the
// queue name, $2 the ids (uuid[]), $3 the output as JSON text or NULL, and with fenced $4 the
// attempt pairs. It returns "count", "ids", "freed", true when a completed job had a group or a
// policy in slotPolicies, and "blocking", true when a completed job is a flow parent. With notify,
// a freeing job also sends one NOTIFY (slotNotified). A completed flow parent always sends one
// NOTIFY for the flow resolvers (flowNotified). Dependents are released by the flow resolver, not
// here, so completion does not scale with partition count.
func CompleteJobs(s, table string, includeQueued, fenced, notify bool) string {
	blocked, pending, state := "blocked", "pending_dependencies", "state = '"+StateActive+"'"
	if includeQueued {
		blocked, pending, state = "false", "0", "state < '"+StateCompleted+"'"
	}
	fence := ""
	if fenced {
		fence = attemptFence(4)
	}
	notified, cond := slotNotified(s, notify)
	return `
    WITH results AS (
      UPDATE ` + q(s, table) + `
      SET completed_on = ` + q(s, "job_now()") + `,
        state = '` + StateCompleted + `',
        output = $3::text::jsonb,
        blocked = ` + blocked + `,
        pending_dependencies = ` + pending + `
      WHERE name = $1
        AND id = ANY($2::uuid[])
        AND ` + state + `
        ` + fence + `
      RETURNING id, ` + freesSlot + ` AS frees, blocking
    )` + notified + flowNotified(s) + `
    SELECT COUNT(*), COALESCE(array_agg(id), '{}'::uuid[]) AS ids, COALESCE(bool_or(frees), false) AS freed,
      COALESCE(bool_or(blocking), false) AS blocking
    FROM results` + whereAll(`(SELECT count(*) FROM flow_notified) >= 0`, cond) + `
  `
}

// CancelJobs cancels created, retry and active jobs. $1 is the queue name, $2 the ids, with fenced
// $3 the attempt pairs. It returns "count", "ids" and "freed", as CompleteJobs does, and with notify
// sends a NOTIFY as CompleteJobs does. Cancelling frees the job's throttle slot and every policy
// slot.
func CancelJobs(s, table string, fenced, notify bool) string {
	fence := ""
	if fenced {
		fence = attemptFence(3)
	}
	notified, cond := slotNotified(s, notify)
	return `
    WITH results as (
      UPDATE ` + q(s, table) + `
      SET completed_on = ` + q(s, "job_now()") + `,
        state = '` + StateCancelled + `'
      WHERE name = $1
        AND id = ANY($2::uuid[])
        AND state < '` + StateCompleted + `'
        ` + fence + `
      RETURNING id, ` + freesSlot + ` AS frees
    )` + notified + `
    ` + settledFreed + whereAll(cond) + `
  `
}

// TouchJobs refreshes heartbeat_on of active jobs. $1 is the queue name, $2 the ids, with fenced $3
// the attempt pairs. It returns "count" and "ids": a fenced touch that leaves a job out says its
// claim was lost.
func TouchJobs(s, table string, fenced bool) string {
	fence := ""
	if fenced {
		fence = attemptFence(3)
	}
	return `
    WITH results AS (
      UPDATE ` + q(s, table) + `
      SET heartbeat_on = ` + q(s, "job_now()") + `
      WHERE name = $1
        AND id = ANY($2::uuid[])
        AND state = '` + StateActive + `'
        ` + fence + `
      RETURNING id
    )
    ` + settledCountAndIds + `
  `
}

// ResumeJobs moves cancelled jobs back to created. $1 is the queue name, $2 the ids. start_after
// moves up to now when it is earlier and keep_until moves with it; upsert_by_key is cleared so the
// job never collides in job_i13 with a newer upserted job. It returns "count" and "retained", how
// many of the resumed jobs the queue's retained_count held, read from their completed_on before the
// update (RETURNING sees the new NULL). Resuming into a taken policy slot raises 23505. On a queue
// with notify set, a resumed job due at once sends one NOTIFY (queueNotified).
func ResumeJobs(s, table string) string {
	jobs := q(s, table)
	now := q(s, "job_now()")
	return `
    WITH resumable as (
      SELECT id, completed_on
      FROM ` + jobs + `
      WHERE name = $1
        AND id = ANY($2::uuid[])
        AND state = '` + StateCancelled + `'
    ),
    results as (
      UPDATE ` + jobs + ` j
      SET completed_on = NULL,
        state = '` + StateCreated + `',
        upsert_by_key = NULL,
        start_after = GREATEST(j.start_after, ` + now + `),
        keep_until = GREATEST(j.start_after, ` + now + `) + ` + retentionWindow("j.keep_until", "j.start_after") + `
      FROM resumable r
      WHERE j.name = $1
        AND j.id = r.id
        AND j.state = '` + StateCancelled + `'
      RETURNING r.completed_on, j.start_after
    ),
    notified AS (` + queueNotified(s) + `
    )
    SELECT COUNT(*), (COUNT(*) FILTER (WHERE completed_on <= ` + retainedOn(s) + `))::int AS retained
    FROM results` + notifiedRef + `
  `
}

// RestoreJobs gives jobs back to created without spending an attempt: started_on is cleared, so the
// next claim does not increment retry_count. $1 is the queue name, $2 the ids, $3 the attempt pairs
// of the claim (AttemptPairs). It is for jobs claimed but not yet handed to a handler. Only the
// attempt that was claimed goes back, fenced as a settle is (attemptFence): a job cancelled,
// completed or failed by id after the claim stays as it was, and so does one that was retried or
// resumed and claimed again meanwhile. Only a restore clears started_on, so every claim after this
// one raises retry_count and the fence tells them apart. pg-boss's restoreJobs has no guard. A
// policy index can refuse a job its way back (23505).
func RestoreJobs(s, table string) string {
	return `
    UPDATE ` + q(s, table) + `
    SET state = '` + StateCreated + `',
        started_on = NULL,
        heartbeat_on = NULL,
        upsert_by_key = NULL
    WHERE name = $1
      AND id = ANY($2::uuid[])
      ` + attemptFence(3) + `
  `
}

// RetryJobs moves failed jobs to retry and raises their retry_limit by one, so a manual retry does
// not need a spare attempt. $1 is the queue name, $2 the ids. It goes through the parent job table,
// as pg-boss's does. start_after moves up to now and keep_until with it. It returns "count". A
// stately key whose retry slot is taken raises 23505. On a queue with notify set, a retried job due
// at once sends one NOTIFY (queueNotified).
func RetryJobs(s string) string {
	jobs := q(s, BaseJobTable)
	now := q(s, "job_now()")
	return `
    WITH results as (
      UPDATE ` + jobs + `
      SET state = '` + StateRetry + `',
        retry_limit = retry_limit + 1,
        completed_on = NULL,
        start_after = GREATEST(start_after, ` + now + `),
        keep_until = GREATEST(start_after, ` + now + `) + ` + retentionWindow("keep_until", "start_after") + `
      WHERE name = $1
        AND id = ANY($2::uuid[])
        AND state = '` + StateFailed + `'
      RETURNING start_after
    ),
    notified AS (` + queueNotified(s) + `
    )
    SELECT COUNT(*) from results` + notifiedRef + `
  `
}

// DeleteJobsByID deletes jobs in any state. $1 is the queue name, $2 the ids, with fenced $3 the
// attempt pairs. It returns "count", "ids", "retained", how many of the deleted jobs the queue's
// retained_count held, which the caller takes off it with ReduceRetainedCount, and "freed" as
// CompleteJobs does. A deleted job frees a slot only when it was not completed or cancelled. With
// notify it sends a NOTIFY as CompleteJobs does.
func DeleteJobsByID(s, table string, fenced, notify bool) string {
	fence := ""
	if fenced {
		fence = attemptFence(3)
	}
	notified, cond := slotNotified(s, notify)
	return `
    WITH results as (
      DELETE FROM ` + q(s, table) + `
      WHERE name = $1
        AND id = ANY($2::uuid[])
        ` + fence + `
      RETURNING id, state, completed_on,
        (state NOT IN ('` + StateCompleted + `', '` + StateCancelled + `') AND ` + freesSlot + `) AS frees
    )` + notified + `
    SELECT COUNT(*), COALESCE(array_agg(id), '{}'::uuid[]) AS ids,
      (COUNT(*) FILTER (WHERE state IN ('` + StateCompleted + `', '` + StateCancelled + `')
        AND completed_on <= ` + retainedOn(s) + `))::int AS retained,
      COALESCE(bool_or(frees), false) AS freed
    FROM results` + whereAll(cond) + `
  `
}

// ---------------------------------------------------------------------------------------------
// Fail

// FailJobsByID fails created, retry and active jobs. $1 is the queue name, $2 the ids, $3 the
// output as JSON text or NULL, and with fenced $4 the attempt pairs. Each job is retried when it has
// retries left, else failed and copied to its dead letter queue; see failJobsBody. It returns
// "count" and "ids". A retry due at once and a dead letter copy send a NOTIFY on a queue with
// notify set (failNotified).
func FailJobsByID(s, table string, fenced bool) string {
	return failJobsByID(s, table, fenced, false)
}

// FailJobsByIDFinal is FailJobsByID without retries: every job it fails ends failed, and is copied
// to its dead letter queue, whatever retries it has left (abay addition, for a payload that cannot
// decode and would fail the same way on every attempt).
func FailJobsByIDFinal(s, table string, fenced bool) string {
	return failJobsByID(s, table, fenced, true)
}

func failJobsByID(s, table string, fenced, final bool) string {
	fence := ""
	if fenced {
		fence = attemptFence(4)
	}
	where := `name = $1 AND id = ANY($2::uuid[]) AND state < '` + StateCompleted + `' ` + fence
	return `
    WITH ` + failJobsBody(s, table, where, "$3::text::jsonb", final) + `
    ` + settledCountAndIds + notifiedRef + `
  `
}

// ExpiryBatchSize is how many jobs one batch of FailJobsByTimeout or FailJobsByHeartbeat fails at
// most.
const ExpiryBatchSize = 1000

// Outputs stored on jobs failed by the supervisor, as pg-boss stores them.
const (
	timeoutOutput   = `'{ "value": { "message": "job timed out" } }'::jsonb`
	heartbeatOutput = `'{ "value": { "message": "job heartbeat timeout" } }'::jsonb`
)

// timedOut matches active jobs of the queues in $1 that have been active longer than their
// expire_seconds.
func timedOut(s string) string {
	return `state = '` + StateActive + `'
            AND (started_on + expire_seconds * interval '1s') < ` + q(s, "job_now()") + `
            AND name = ANY($1::text[])`
}

// heartbeatLost matches active jobs of the queues in $1 with heartbeats whose last heartbeat is
// older than their heartbeat_seconds.
func heartbeatLost(s string) string {
	return `state = '` + StateActive + `'
            AND heartbeat_seconds IS NOT NULL
            AND (heartbeat_on + heartbeat_seconds * interval '1s') < ` + q(s, "job_now()") + `
            AND name = ANY($1::text[])`
}

// LockFailJobsByTimeout is the advisory lock key FailJobsByTimeout runs under for table (with
// pgdb.Locked), so sweeps of one table never overlap across instances. The key's form follows
// pg-boss.
func LockFailJobsByTimeout(table string) string { return table + "failJobsByTimeout" }

// LockFailJobsByHeartbeat is the advisory lock key FailJobsByHeartbeat runs under for table.
func LockFailJobsByHeartbeat(table string) string { return table + "failJobsByHeartbeat" }

// FailJobsByTimeout is one batch of the supervisor's expiry sweep over one table: it fails at most
// $2 active jobs of the queues in $1 (text[]) that ran past their expire_seconds, storing
// {"value": {"message": "job timed out"}} as output, exactly as a fail would (retry, or failed and
// dead letter). It returns "expiryPicked", how many jobs the batch picked; the caller repeats while
// a batch picks a full $2. Run it inside pgdb.Locked with LockFailJobsByTimeout(table), each batch
// in its own transaction.
func FailJobsByTimeout(s, table string) string {
	return expireJobs(s, table, timedOut(s), timeoutOutput)
}

// FailJobsByHeartbeat is FailJobsByTimeout for active jobs whose last heartbeat is older than their
// heartbeat_seconds, storing {"value": {"message": "job heartbeat timeout"}}. Run it under
// LockFailJobsByHeartbeat(table).
func FailJobsByHeartbeat(s, table string) string {
	return expireJobs(s, table, heartbeatLost(s), heartbeatOutput)
}

// expireJobs fails at most $2 of the jobs predicate matches. Unordered: nothing indexes the
// predicate, and an ORDER BY would sort every match to pick a batch. The predicate is repeated on
// the DELETE so a job a worker settled after it was picked is left alone, and a failed job is
// re-inserted in a state the predicate no longer matches, so the next batch cannot pick it again.
func expireJobs(s, table, predicate, output string) string {
	return `
    WITH picked AS (
      SELECT id FROM ` + q(s, table) + ` WHERE ` + predicate + ` LIMIT $2
    ),
    ` + failJobsBody(s, table, predicate+` AND id IN (SELECT id FROM picked)`, output, false) + `
    SELECT (SELECT count(*) FROM picked)::int AS "expiryPicked"` + notifiedRef + `
  `
}

// failColumns are the columns failJobsBody's re-inserts write, in order.
const failColumns = `
        id,
        name,
        priority,
        data,
        state,
        retry_limit,
        retry_count,
        retry_delay,
        retry_backoff,
        retry_delay_max,
        start_after,
        started_on,
        singleton_key,
        singleton_on,
        group_id,
        group_tier,
        expire_seconds,
        deletion_seconds,
        created_on,
        completed_on,
        keep_until,
        policy,
        output,
        dead_letter,
        heartbeat_on,
        heartbeat_seconds,
        blocked,
        blocking,
        pending_dependencies,
        source_name,
        source_id,
        source_created_on,
        source_retry_count,
        source_output,
        source_root_id,
        trace_context`

// failJobsBody is the CTE chain every fail shares, without the leading WITH or the final SELECT, so
// callers can put CTEs before it. where selects the jobs to fail and output is the SQL expression
// stored on each. It defines "results", the re-inserted rows, and "notified" (see failNotified),
// which the final SELECT must reference.
//
// Failing is DELETE plus re-INSERT rather than UPDATE, because an UPDATE cannot do ON CONFLICT. A
// job is re-inserted as retry when retry_count < retry_limit (forceTerminal never retries). A retry
// that a policy index refuses (a stately key that already has a job in retry) is skipped by ON
// CONFLICT DO NOTHING and inserted as failed instead, bypassing its remaining retries, rather than
// aborting the statement.
//
// The retry delay is computed once per row in the LATERAL, since random() would otherwise be
// evaluated per reference: retry_delay seconds, or with retry_backoff a delay drawn from
// [base * 2^c, base * 2^(c+1)) for c = retry_count (exponent capped at 16) where base is
// retry_delay floored at 1, then LEAST(retry_delay_max, delay). LEAST ignores NULL, so a NULL cap
// is no cap while 0 is a real cap. keep_until moves by as much as start_after, so retention never
// deletes a job waiting for its retry. heartbeat_on is cleared and started_on kept, so the next
// claim increments retry_count.
//
// Every job that ends failed and has a dead letter queue is copied into it as a new created job
// with the dead letter queue's settings, inserted through the parent table so the partition router
// places it. The copy keeps the job's data, priority, singleton key and group, records where it
// came from in the source_* columns (with the failed job's output as source_output), and sets no
// policy, dead letter, retry cap, throttle slot or output of its own. Both re-inserts carry the
// source_* columns too, so a dead-lettered job failed again in its dead letter queue stays
// routable.
func failJobsBody(s, table, where, output string, forceTerminal bool) string {
	jobs := q(s, table)
	now := q(s, "job_now()")
	jobState := q(s, "job_state")
	state := `CASE
          WHEN retry_count < retry_limit THEN '` + StateRetry + `'::` + jobState + `
          ELSE '` + StateFailed + `'::` + jobState + `
          END`
	completedOn := `CASE WHEN retry_count < retry_limit THEN NULL ELSE ` + now + ` END`
	// A job that ends failed keeps its start_after, and so its keep_until: only a retry waits.
	retries := `retry_count < retry_limit`
	if forceTerminal {
		state = `'` + StateFailed + `'::` + jobState
		completedOn = now
		retries = `false`
	}
	return `deleted_jobs AS (
      DELETE FROM ` + jobs + `
      WHERE ` + where + `
      RETURNING *
    ),
    retried_jobs AS (
      INSERT INTO ` + jobs + ` (` + failColumns + `
      )
      SELECT
        id,
        name,
        priority,
        data,
        ` + state + ` as state,
        retry_limit,
        retry_count,
        retry_delay,
        retry_backoff,
        retry_delay_max,
        r.next_start_after as start_after,
        started_on,
        singleton_key,
        singleton_on,
        group_id,
        group_tier,
        expire_seconds,
        deletion_seconds,
        created_on,
        ` + completedOn + ` as completed_on,
        r.next_start_after + ` + retentionWindow("keep_until", "start_after") + ` as keep_until,
        policy,
        ` + output + `,
        dead_letter,
        NULL as heartbeat_on,
        heartbeat_seconds,
        blocked,
        blocking,
        pending_dependencies,
        source_name,
        source_id,
        source_created_on,
        source_retry_count,
        source_output,
        source_root_id,
        trace_context
      FROM deleted_jobs, LATERAL (
        SELECT CASE WHEN NOT (` + retries + `) THEN start_after
             WHEN NOT retry_backoff THEN ` + now + ` + retry_delay * interval '1'
             ELSE ` + now + ` + LEAST(
               retry_delay_max,
               GREATEST(retry_delay, 1) * (
                2 ^ LEAST(16, retry_count + 1) / 2 +
                2 ^ LEAST(16, retry_count + 1) / 2 * random()
               )
             ) * interval '1s'
        END as next_start_after
      ) r
      ON CONFLICT DO NOTHING
      RETURNING *
    ),
    failed_jobs as (
      INSERT INTO ` + jobs + ` (` + failColumns + `
      )
      SELECT
        id,
        name,
        priority,
        data,
        '` + StateFailed + `'::` + jobState + ` as state,
        retry_limit,
        retry_count,
        retry_delay,
        retry_backoff,
        retry_delay_max,
        start_after,
        started_on,
        singleton_key,
        singleton_on,
        group_id,
        group_tier,
        expire_seconds,
        deletion_seconds,
        created_on,
        ` + now + ` as completed_on,
        keep_until,
        policy,
        ` + output + `,
        dead_letter,
        NULL as heartbeat_on,
        heartbeat_seconds,
        blocked,
        blocking,
        pending_dependencies,
        source_name,
        source_id,
        source_created_on,
        source_retry_count,
        source_output,
        source_root_id,
        trace_context
      FROM deleted_jobs
      WHERE id NOT IN (SELECT id from retried_jobs)
      RETURNING *
    ),
    results as (
      SELECT * FROM retried_jobs
      UNION ALL
      SELECT * FROM failed_jobs
    ),
    dlq_jobs as (
      INSERT INTO ` + q(s, BaseJobTable) + ` (name, priority, data, retry_limit, retry_backoff, retry_delay, start_after, created_on, keep_until, deletion_seconds,
        expire_seconds, singleton_key, group_id, group_tier, heartbeat_seconds,
        source_name, source_id, source_created_on, source_retry_count, source_output, source_root_id, trace_context)
      SELECT
        r.dead_letter,
        r.priority,
        r.data,
        q.retry_limit,
        q.retry_backoff,
        q.retry_delay,
        ` + now + `,
        ` + now + `,
        ` + now + ` + q.retention_seconds * interval '1s',
        q.deletion_seconds,
        q.expire_seconds,
        r.singleton_key,
        r.group_id,
        r.group_tier,
        q.heartbeat_seconds,
        r.name,
        r.id,
        r.created_on,
        r.retry_count,
        r.output,
        COALESCE(r.source_root_id, r.id),
        r.trace_context
      FROM results r
        JOIN ` + q(s, "queue") + ` q ON q.name = r.dead_letter
      WHERE state = '` + StateFailed + `'
      RETURNING name, start_after
    ),
    notified AS (` + failNotified(s) + `
    )`
}

// failNotified is the body of failJobsBody's "notified" CTE: one pg_notify per queue that has notify
// set and now holds a job a fetch can claim at once, committed with the fail. That is the job's own
// queue when a retry was re-inserted with a start_after that has already come (no retry delay), or
// when an active job in a concurrency group, or of a singleton or stately queue, was failed and so
// freed a slot, and the dead letter queue when a copy was inserted there. A key_strict_fifo job
// frees nothing when it fails, since its retry or failed row still holds its key. A retry with a
// delay sends nothing; workers find it through their next-due timer or their next poll. The gate is
// InsertJobs's (start_after <= job_now()). The statement that ends the CTE chain must reference
// "notified", as InsertJobs does, so Postgres evaluates it. abay addition: pg-boss 12.41.0 sends no
// NOTIFY when it fails a job.
func failNotified(s string) string {
	now := q(s, "job_now()")
	return `
      SELECT pg_notify(` + schema.NotifyChannelSQL(s) + `, n.name)
      FROM (
        SELECT name FROM retried_jobs WHERE state = '` + StateRetry + `' AND start_after <= ` + now + `
        UNION
        SELECT name FROM deleted_jobs WHERE state = '` + StateActive + `'
          AND (group_id IS NOT NULL OR policy IN ('` + PolicySingleton + `', '` + PolicyStately + `'))
        UNION
        SELECT name FROM dlq_jobs WHERE start_after <= ` + now + `
      ) n
      JOIN ` + q(s, "queue") + ` nq ON nq.name = n.name
      WHERE nq.notify`
}

// queueNotified is the body of the "notified" CTE of ResumeJobs and RetryJobs: one pg_notify for
// queue $1 when it has notify set and a job the statement moved ("results", with its new
// start_after) can be fetched at once. abay addition, as failNotified.
func queueNotified(s string) string {
	return `
      SELECT pg_notify(` + schema.NotifyChannelSQL(s) + `, $1::text)
      FROM results r
      JOIN ` + q(s, "queue") + ` nq ON nq.name = $1::text
      WHERE nq.notify AND r.start_after <= ` + q(s, "job_now()") + `
      LIMIT 1`
}

// notifiedCond is the condition that makes a statement's final SELECT reference its "notified"
// CTE, so Postgres evaluates it. It is always true.
const notifiedCond = `(SELECT count(*) FROM notified) >= 0`

// notifiedRef is notifiedCond as the WHERE clause of a final SELECT that has no other condition.
const notifiedRef = ` WHERE ` + notifiedCond

// ---------------------------------------------------------------------------------------------
// Reads

// GetJobByID reads one job with every column of JobColumnsAll. $1 is the queue name, $2 the id.
func GetJobByID(s, table string) string {
	return `
    SELECT ` + JobColumnsAll + `
    FROM ` + q(s, table) + `
    WHERE name = $1
      AND id = $2::uuid
    `
}

// FindJobsOptions shapes FindJobs. Parameters after $1 (the queue name) are numbered in field
// order, each present only when its flag is set: the id, the singleton key, the data (JSON text,
// matched by containment), then with After the anchor's created_on and id; the limit comes last.
type FindJobsOptions struct {
	ByID   bool
	ByKey  bool
	ByData bool
	Queued bool
	After  bool
}

// FindJobs reads one queue's jobs with every column of JobColumnsAll, oldest first, filtered as o
// says. Jobs written in one transaction share a created_on, and id keeps their order the same on
// every page. With After, a page continues past the job the caller anchored with FindJobsAnchor; the
// created_on bound beside the row comparison lets the index scan start there.
func FindJobs(s, table string, o FindJobsOptions) string {
	n := 1
	next := func() string {
		n++
		return "$" + strconv.Itoa(n)
	}
	var conds []string
	if o.ByID {
		conds = append(conds, "AND id = "+next()+"::uuid")
	}
	if o.ByKey {
		conds = append(conds, "AND singleton_key = "+next())
	}
	if o.ByData {
		conds = append(conds, "AND data @> "+next()+"::text::jsonb")
	}
	if o.Queued {
		conds = append(conds, "AND state < '"+StateActive+"'")
	}
	if o.After {
		createdOn := next() + "::timestamptz"
		id := next() + "::uuid"
		conds = append(conds, "AND created_on >= "+createdOn, "AND (created_on, id) > ("+createdOn+", "+id+")")
	}
	return `
    SELECT ` + JobColumnsAll + `
    FROM ` + q(s, table) + `
    WHERE name = $1
      ` + strings.Join(conds, "\n      ") + `
    ORDER BY created_on, id
    LIMIT ` + next() + `
    `
}

// FindJobsAnchor reads the created_on of the job a FindJobs page continues after. $1 is the queue
// name, $2 the id. No row means that job no longer exists.
func FindJobsAnchor(s, table string) string {
	return `SELECT created_on FROM ` + q(s, table) + ` WHERE name = $1 AND id = $2::uuid`
}
