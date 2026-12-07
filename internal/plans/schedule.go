package plans

import (
	"strconv"

	"github.com/dagimg-dot/abay/internal/schema"
)

// Schedule kinds, as stored in schedule.kind. pg-boss stores 'cron' and 'rrule' (plans.ts:77);
// 'every' is abay's interval schedule (DESIGN D8).
const (
	ScheduleKindCron  = "cron"
	ScheduleKindRRule = "rrule"
	ScheduleKindEvery = "every"
)

// scheduleColumns is pg-boss's SCHEDULE_COLUMNS (plans.ts:1923-1934) in scan order: name, key,
// kind, cron, timezone, data, options, created_on, updated_on, last_job_id. The zone is coalesced
// because the column is nullable. data and options are read as JSON text, and last_job_id as text,
// so the reader does not depend on the driver's type mapping.
const scheduleColumns = `
      name,
      key,
      kind,
      cron,
      COALESCE(timezone, 'UTC') as timezone,
      data::text as data,
      options::text as options,
      created_on as "createdOn",
      updated_on as "updatedOn",
      last_job_id::text as "lastJobId"`

// UpsertSchedule stores a schedule, pg-boss schedule() (plans.ts:2007-2026). $1 queue name, $2 key,
// $3 kind, $4 expression (or interval text), $5 time zone, $6 data as JSON text or NULL, $7 options
// as JSON text.
//
// A new row, or a changed expression, zone or precision, starts sent_on at job_now(), so that
// definition sends no job for an occurrence before it. Anything else keeps the cursor, which lets a
// deployment that registers its schedules on every boot keep its place across restarts. A missing
// queue fails the foreign key (23503).
//
// The statement also sends a NOTIFY with schema.ScheduleNotifyPayload, committed with the write, so
// the instance holding the scheduler's lease reads its schedules again (abay addition). It returns
// one row, which callers discard.
func UpsertSchedule(s string) string {
	now := q(s, "job_now()")
	t := q(s, "schedule")
	return `
    WITH stored AS (
    INSERT INTO ` + t + ` (name, key, kind, cron, timezone, data, options, created_on, updated_on, sent_on)
    VALUES ($1, $2, $3, $4, $5, $6::text::jsonb, $7::text::jsonb, ` + now + `, ` + now + `, ` + now + `)
    ON CONFLICT (name, key) DO UPDATE SET
      kind = EXCLUDED.kind,
      cron = EXCLUDED.cron,
      timezone = EXCLUDED.timezone,
      data = EXCLUDED.data,
      options = EXCLUDED.options,
      updated_on = ` + now + `,
      sent_on = CASE
        WHEN ` + t + `.cron = EXCLUDED.cron
          AND COALESCE(` + t + `.timezone, 'UTC') = COALESCE(EXCLUDED.timezone, 'UTC')
          AND COALESCE(` + t + `.options->>'precision', 'minute') = COALESCE(EXCLUDED.options->>'precision', 'minute')
        THEN ` + t + `.sent_on
        ELSE ` + now + `
      END
    RETURNING name
    )
    ` + scheduleNotify(s, "stored") + `
  `
}

// scheduleNotify is the tail of a statement that wrote the schedule rows in CTE from: one NOTIFY with
// schema.ScheduleNotifyPayload when it wrote any. Postgres also folds identical notifications of
// one transaction into one.
func scheduleNotify(s, from string) string {
	return `SELECT pg_notify(` + schema.NotifyChannelSQL(s) + `, '` + schema.ScheduleNotifyPayload + `')
    WHERE EXISTS (SELECT 1 FROM ` + from + `)`
}

// Unschedule deletes one schedule, pg-boss unschedule() (plans.ts:2028-2034). $1 queue name, $2 key.
// When it deletes one it sends the NOTIFY UpsertSchedule sends.
func Unschedule(s string) string {
	return `
    WITH removed AS (
      DELETE FROM ` + q(s, "schedule") + `
      WHERE name = $1
        AND COALESCE(key, '') = $2
      RETURNING name
    )
    ` + scheduleNotify(s, "removed") + `
  `
}

// UnscheduleAll deletes every schedule of a queue, whatever its key. $1 queue name. abay addition:
// pg-boss documents unschedule(name) as removing all of a queue's schedules but its code removes
// only the default key. When it deletes any it sends the NOTIFY UpsertSchedule sends.
func UnscheduleAll(s string) string {
	return `
    WITH removed AS (
      DELETE FROM ` + q(s, "schedule") + ` WHERE name = $1 RETURNING name
    )
    ` + scheduleNotify(s, "removed") + `
  `
}

// GetSchedules reads every schedule in (name, key) order, pg-boss getSchedules (plans.ts:1939-1946).
// With after, $1 and $2 are the name and key of the previous page's last schedule; with limited,
// the next parameter is the limit.
func GetSchedules(s string, limited, after bool) string {
	sql := `SELECT ` + scheduleColumns + ` FROM ` + q(s, "schedule")
	n := 0
	if after {
		sql += ` WHERE (name, key) > ($1, $2)`
		n = 2
	}
	sql += ` ORDER BY name, key`
	if limited {
		sql += ` LIMIT $` + strconv.Itoa(n+1)
	}
	return sql
}

// GetSchedulesByQueue reads one queue's schedules in key order, pg-boss getSchedulesByQueue
// (plans.ts:1948-1956). $1 is the queue name; with after, $2 and $3 are the previous page's last
// name and key; with limited, the next parameter is the limit.
func GetSchedulesByQueue(s string, limited, after bool) string {
	sql := `SELECT ` + scheduleColumns + ` FROM ` + q(s, "schedule") + ` WHERE name = $1`
	n := 1
	if after {
		sql += ` AND (name, key) > ($2, $3)`
		n = 3
	}
	sql += ` ORDER BY key`
	if limited {
		sql += ` LIMIT $` + strconv.Itoa(n+1)
	}
	return sql
}

// GetScheduleByQueueAndKey reads one schedule by its primary key, pg-boss getSchedulesByQueueAndKey
// (plans.ts:1958-1960). $1 queue name, $2 key.
func GetScheduleByQueueAndKey(s string) string {
	return `SELECT ` + scheduleColumns + ` FROM ` + q(s, "schedule") + ` WHERE name = $1 AND COALESCE(key, '') = $2`
}

// passColumns are what a cron pass reads per schedule: scheduleColumns followed by the queue's
// table_name, policy and notify. abay reads the queue beside the schedule instead of through a
// queue cache, so a pass always files jobs into the table and under the policy the queue has now.
const passColumns = `
      s.name,
      s.key,
      s.kind,
      s.cron,
      COALESCE(s.timezone, 'UTC') as timezone,
      s.data::text as data,
      s.options::text as options,
      s.created_on as "createdOn",
      s.updated_on as "updatedOn",
      s.last_job_id::text as "lastJobId",
      q.table_name as "tableName",
      q.policy,
      q.notify`

// GetSchedulesForPass reads every schedule with its queue's table, policy and notify flag, in
// (name, key) order. The cron pass runs it once per won claim (timekeeper.ts:816).
func GetSchedulesForPass(s string) string {
	return `
    SELECT ` + passColumns + `
    FROM ` + q(s, "schedule") + ` s
    JOIN ` + q(s, "queue") + ` q ON q.name = s.name
    ORDER BY s.name, s.key
  `
}

// GetScheduleForPass is GetSchedulesForPass for one schedule. $1 queue name, $2 key. The pass
// re-reads a schedule this way when its send matched nothing because the definition changed or
// was removed since the lease read it (timekeeper.ts:1330-1348).
func GetScheduleForPass(s string) string {
	return `
    SELECT ` + passColumns + `
    FROM ` + q(s, "schedule") + ` s
    JOIN ` + q(s, "queue") + ` q ON q.name = s.name
    WHERE s.name = $1 AND COALESCE(s.key, '') = $2
  `
}

// GetQueueForSchedule reads what storing a schedule checks about its queue: policy and notify.
// $1 queue name. No row means no such queue.
func GetQueueForSchedule(s string) string {
	return `SELECT policy, notify FROM ` + q(s, "queue") + ` WHERE name = $1`
}

// TrySetCronTime is the cron claim, pg-boss trySetCronTime with trySetTimestamp
// (plans.ts:1661-1672, 1700-1707). $1 is the cron interval in whole seconds, bound rather than
// interpolated. It answers on both outcomes: "priorCronOn" is the stamp the row held before
// (when any instance last ran a pass), "elapsed" its age in seconds in this statement's snapshot,
// "claimed" whether this UPDATE stamped the row, and "claimedOn" the new stamp. A data-modifying
// CTE runs exactly once whether or not the outer query reads it.
func TrySetCronTime(s string) string {
	now := q(s, "job_now()")
	v := q(s, "version")
	return `
    WITH prior AS (
      SELECT cron_on, EXTRACT( EPOCH FROM (` + now + ` - cron_on) )::float8 as elapsed FROM ` + v + `
    ), claim AS (
      UPDATE ` + v + `
      SET cron_on = ` + now + `
      WHERE EXTRACT( EPOCH FROM (` + now + ` - COALESCE(cron_on, ` + now + ` - interval '1 week') ) ) >= $1::int
      RETURNING cron_on as claimed_on
    )
    SELECT prior.cron_on as "priorCronOn", prior.elapsed as "elapsed", EXISTS (SELECT 1 FROM claim) as "claimed",
      (SELECT claimed_on FROM claim) as "claimedOn"
    FROM prior
  `
}

// SendScheduledJobsOptions shapes SendScheduledJobs.
type SendScheduledJobsOptions struct {
	// Table is the physical job table every job of the statement goes into, validated. The
	// timekeeper runs one statement per table.
	Table string
	// Notify adds the NOTIFY of each queue named in $3 (text[]) that received a job it can run now.
	Notify bool
	// NextSlot adds a row per job asking for singletonNextSlot that was eligible, so the caller can
	// tell which of them a conflict dropped.
	NextSlot bool
}

// SendScheduledJobs is the statement that sends schedules' jobs and moves their cursors, pg-boss
// sendScheduledJobs (plans.ts:3381-3460) without the rolling-upgrade bridge to the send-it queue.
//
// $1 is the JSON text of an array of schedules as the pass read them: {name, key, cron, timezone,
// data, options, through}. $2 is the JSON text of an array of jobs, each with the keys of
// JobRecordsetColumns plus name, "scheduleKey", occurrence and "nextSlot", and an explicit id.
// With Notify, $3 is a text[] of the queues to notify.
//
// The "claimed" UPDATE is a compare-and-set on schedule.sent_on: it moves the cursor to through
// only when the row still holds the definition the pass read (expression, zone, data, options),
// still holds the cursor value the statement read (prev), and only forward. Under READ COMMITTED a
// statement blocked on the row lock re-checks its WHERE against the committed row, finds sent_on
// moved, claims nothing, and its insert, which joins claimed, inserts nothing. A job goes in only
// when its occurrence is after the cursor it replaced. Jobs and cursor commit together.
//
// The result has a row per schedule that still matched its definition (name, key, prev, claimed),
// then a row per inserted job (name, id, inserted true, due: whether it can run now). With
// NextSlot, a row (inserted false) per eligible job asking for singletonNextSlot.
func SendScheduledJobs(s string, o SendScheduledJobsOptions) string {
	now := q(s, "job_now()")
	sched := q(s, "schedule")

	eligible := `
      SELECT x.*, ` + JobStartAfter(s) + `
      FROM json_to_recordset($2::text::json) as x (
        name text,
        "scheduleKey" text,
        occurrence timestamptz,
        "nextSlot" boolean,
        ` + JobRecordsetColumns("") + `
      )
      JOIN claimed c ON c.name = x.name AND c.key = x."scheduleKey"
      WHERE (c.prev IS NULL OR x.occurrence > c.prev)`

	from := `(` + eligible + `
      )`
	if o.NextSlot {
		from = `eligible`
	}

	ins := `
      INSERT INTO ` + q(s, o.Table) + ` (
        ` + JobInsertColumns + `
      )
      SELECT
        ` + JobInsertValues(s, "j.name", "") + `
      FROM ` + from + ` j
      LEFT JOIN ` + q(s, "queue") + ` q ON q.name = j.name
      ORDER BY j.name, j."singletonKey"
      ON CONFLICT DO NOTHING
      RETURNING id, name, start_after`

	notified, notifiedRef := "", ""
	if o.Notify {
		notified = `, notified AS (
      SELECT pg_notify(` + schema.NotifyChannelSQL(s) + `, n.name)
      FROM (SELECT DISTINCT name FROM ins WHERE start_after <= ` + now + ` AND name = ANY($3::text[])) n
    )`
		notifiedRef = ` WHERE (SELECT count(*) FROM notified) >= 0`
	}

	matched := `
      SELECT d.*, s.sent_on as prev
      FROM json_to_recordset($1::text::json) as d (name text, key text, cron text, timezone text, data jsonb, options jsonb, through timestamptz)
      JOIN ` + sched + ` s
        ON s.name = d.name
        AND s.key = d.key
        AND s.cron = d.cron
        AND COALESCE(s.timezone, 'UTC') = d.timezone
        AND s.data IS NOT DISTINCT FROM d.data
        AND s.options IS NOT DISTINCT FROM d.options`

	eligibleCTE, nextSlotRows := "", ""
	if o.NextSlot {
		eligibleCTE = `, eligible AS (` + eligible + `
    )`
		nextSlotRows = `
    UNION ALL
    SELECT name, NULL, NULL, NULL, id, false, NULL FROM eligible WHERE "nextSlot" IS TRUE`
	}

	return `
    WITH due AS (` + matched + `
    ), report AS (` + matched + `
    ), claimed AS (
      UPDATE ` + sched + ` s
      SET sent_on = d.through
      FROM due d
      WHERE s.name = d.name
        AND s.key = d.key
        AND s.cron = d.cron
        AND COALESCE(s.timezone, 'UTC') = d.timezone
        AND s.options IS NOT DISTINCT FROM d.options
        AND s.data IS NOT DISTINCT FROM d.data
        AND s.sent_on IS NOT DISTINCT FROM d.prev
        AND (d.prev IS NULL OR d.prev < d.through)
      RETURNING d.name, d.key, d.prev
    )` + eligibleCTE + `, ins AS (` + ins + `
    )` + notified + `
    SELECT r.name, r.key, r.prev, EXISTS (SELECT 1 FROM claimed c WHERE c.name = r.name AND c.key = r.key) as claimed,
      NULL::uuid as id, NULL::boolean as inserted, NULL::boolean as due
    FROM report r
    UNION ALL
    SELECT name, NULL, NULL, NULL, id, true, start_after <= ` + now + ` FROM ins` + notifiedRef + nextSlotRows + `
  `
}

// SetScheduleLastJobIDs records the job each schedule most recently produced, pg-boss
// setScheduleLastJobIds (plans.ts:1972-1980). $1 is the JSON text of an array of
// {name, key, jobId}, at most one per (name, key). updated_on is left alone: it tracks edits to the
// definition, and a firing schedule has not been edited.
func SetScheduleLastJobIDs(s string) string {
	return `
    UPDATE ` + q(s, "schedule") + ` s
    SET last_job_id = x."jobId"
    FROM json_to_recordset($1::text::json) AS x (name text, key text, "jobId" uuid)
    WHERE s.name = x.name
      AND COALESCE(s.key, '') = x.key
  `
}
