package plans

import (
	"strings"

	"github.com/dagimg-dot/abay/internal/schema"
)

// ---------------------------------------------------------------------------------------------
// Update and upsert (pg-boss 12.41.0 plans.ts updateJob, manager.ts update and upsert)

// Match strategies of an update by singleton key (pg-boss JobMatchStrategy): which of several
// queued jobs sharing the key are edited, by created_on.
const (
	MatchNewest = "newest"
	MatchOldest = "oldest"
	MatchAll    = "all"
)

// UpdateJobOptions shapes UpdateJob.
type UpdateJobOptions struct {
	// Table is the queue's physical job table, validated.
	Table string
	// ByKey targets the jobs whose singleton_key is the payload's "singletonKey". Without it the
	// target is the job whose id is the payload's "id".
	ByKey bool
	// Match is MatchNewest, MatchOldest or MatchAll. Only read with ByKey.
	Match string
	// Data writes the payload's "data" into the data column. Without it the statement does not
	// name the data column.
	Data bool
	// Notify sends one NOTIFY for the queue when an updated job can run now.
	Notify bool
}

// UpdateJob edits queued (created or retry) jobs of one queue in place. $1 is the JSON text of an
// object holding only the fields to change, with the keys of JobRecordsetColumns; $2 is the queue
// name. Each column is left as it is unless its key is present: (o.data -> 'key') IS NOT NULL is
// true for a key holding JSON null, which sets a nullable column to NULL, and false only for an
// absent key. The job's id, state, singleton key, throttle slot and policy are never changed. It
// returns one row per edited job: "id" and "due_in", the seconds until the job may start (0 or less
// means now).
//
// Ported from pg-boss 12.41.0 (plans.ts updateJob). Its guards are kept: a startAfter moves
// keep_until by the job's retention window (keep_until - start_after), so moving a job never puts
// keep_until in the past, and the UPDATE checks state < 'active' again on the locked row, so a job
// a concurrent fetch claimed after the target CTE read it is not edited. With Notify it sends one
// NOTIFY when an edited job can run now, as pg-boss does.
//
// abay changes, each recorded in DESIGN M5d:
//   - The queue name is bound as $2, never interpolated (D4).
//   - The UPDATE also matches name, so it reaches its rows through the (name, id) primary key on a
//     table shared by many queues. pg-boss matches id alone.
//   - The data column is written only with Data, and then as NULL for a JSON null. pg-boss always
//     names it (reading job.data back when the key is absent) and stores JSON null as a jsonb null.
//     Not naming it is what lets the SQL upsert run without SELECT on data.
//   - It returns due_in, so the caller can wake this process's workers.
func UpdateJob(s string, o UpdateJobOptions) string {
	return updateJob(s, q(s, o.Table), updateTarget(o.ByKey, o.Match), updateData(o.Data), updateTail(s, o.Notify))
}

// updateTarget is the target CTE's predicate on the id or the singleton key, with the ordering that
// picks one match unless every match is edited.
func updateTarget(byKey bool, match string) string {
	if !byKey {
		return `AND job.id = (o.data->>'id')::uuid`
	}
	switch match {
	case MatchAll:
		return `AND job.singleton_key = o.data->>'singletonKey'`
	case MatchOldest:
		return `AND job.singleton_key = o.data->>'singletonKey'
      ORDER BY job.created_on ASC LIMIT 1`
	}
	return `AND job.singleton_key = o.data->>'singletonKey'
      ORDER BY job.created_on DESC LIMIT 1`
}

// updateData is the assignment of the data column, or "" when the data is kept.
func updateData(set bool) string {
	if !set {
		return ""
	}
	return `data = NULLIF(o.data->'data', 'null'::jsonb),
          `
}

// updateTail ends the statement: the rows edited, and with notify the NOTIFY CTE they reference.
func updateTail(s string, notify bool) string {
	now := q(s, "job_now()")
	sel := `
    SELECT id, extract(epoch from start_after - ` + now + `)::float8 AS due_in FROM upd`
	if !notify {
		return sel + `
  `
	}
	return `,
    notified AS (
      SELECT pg_notify(` + schema.NotifyChannelSQL(s) + `, $2::text)
      FROM upd WHERE start_after <= ` + now + ` LIMIT 1
    )` + sel + notifiedRef + `
  `
}

// updateJob assembles UpdateJob from its parts: table is the qualified table, target the target
// CTE's predicate, data the data assignment, tail the end of the statement. The SQL upsert function
// assembles the same text with format().
func updateJob(s, table, target, data, tail string) string {
	now := q(s, "job_now()")
	// The incoming startAfter is resolved as InsertJobs resolves it (an absolute date time or an
	// interval from now), and the job's own start_after is kept when the key is absent.
	startAfter := `
        CASE WHEN (o.data -> 'startAfter') IS NOT NULL
          THEN CASE WHEN ` + isDateTimeString("o.data->>'startAfter'") + `
                 THEN (o.data->>'startAfter')::timestamptz
                 ELSE ` + now + ` + CAST(o.data->>'startAfter' AS interval) END
          ELSE job.start_after END`
	return `
    WITH o AS (SELECT $1::text::jsonb AS data),
    target AS (
      SELECT job.id
      FROM ` + table + ` job, o
      WHERE job.name = $2::text
        AND job.state < '` + StateActive + `'
        ` + target + `
    ),
    upd AS (
      UPDATE ` + table + ` job
      SET ` + data + `priority = COALESCE((o.data->>'priority')::int, job.priority),
          start_after = ` + startAfter + `,
          keep_until = CASE
            WHEN (o.data -> 'retentionSeconds') IS NOT NULL
              THEN (` + startAfter + `) + ((o.data->>'retentionSeconds')::int * interval '1s')
            WHEN (o.data -> 'startAfter') IS NOT NULL
              THEN (` + startAfter + `) + ` + retentionWindow("job.keep_until", "job.start_after") + `
            ELSE job.keep_until END,
          expire_seconds = COALESCE((o.data->>'expireInSeconds')::int, job.expire_seconds),
          deletion_seconds = COALESCE((o.data->>'deleteAfterSeconds')::int, job.deletion_seconds),
          retry_limit = COALESCE((o.data->>'retryLimit')::int, job.retry_limit),
          retry_delay = COALESCE((o.data->>'retryDelay')::int, job.retry_delay),
          retry_backoff = COALESCE((o.data->>'retryBackoff')::bool, job.retry_backoff),
          retry_delay_max = CASE WHEN (o.data -> 'retryDelayMax') IS NOT NULL THEN (o.data->>'retryDelayMax')::int ELSE job.retry_delay_max END,
          dead_letter = CASE WHEN (o.data -> 'deadLetter') IS NOT NULL THEN o.data->>'deadLetter' ELSE job.dead_letter END,
          heartbeat_seconds = CASE WHEN (o.data -> 'heartbeatSeconds') IS NOT NULL THEN (o.data->>'heartbeatSeconds')::int ELSE job.heartbeat_seconds END,
          group_id = CASE WHEN (o.data -> 'groupId') IS NOT NULL THEN o.data->>'groupId' ELSE job.group_id END,
          group_tier = CASE WHEN (o.data -> 'groupTier') IS NOT NULL THEN o.data->>'groupTier' ELSE job.group_tier END
      FROM o
      WHERE job.name = $2::text
        AND job.id IN (SELECT id FROM target)
        AND job.state < '` + StateActive + `'
      RETURNING job.id, job.start_after
    )` + tail
}

// Tags and tokens of the update statement embedded in the SQL upsert function.
const (
	apiUpdateTag     = "$abay_update$"
	apiPartTag       = "$abay_part$"
	apiTargetToken   = "__abay_update_target__"
	apiDataToken     = "__abay_update_data__"
	apiTailToken     = "__abay_update_tail__"
	apiUpdateFormats = "%1$I.%2$I"
)

// apiUpdate returns updateJob as a dollar-quoted format() template: %1$I.%2$I is the table (the
// resolved schema name and the table name), %3$s the target predicate, %4$s the data assignment and
// %5$s the tail, and every other % is doubled. Filled with the parts UpdateJob uses, it is
// UpdateJob's text.
func apiUpdate(s string) string {
	table := q(s, apiTableToken)
	sql := updateJob(s, table, apiTargetToken, apiDataToken, apiTailToken)
	sql = strings.ReplaceAll(sql, "%", "%%")
	if strings.Count(sql, table) != 2 || strings.Count(sql, apiTargetToken) != 1 || strings.Count(sql, apiDataToken) != 1 ||
		strings.Count(sql, apiTailToken) != 1 || strings.Contains(sql, apiUpdateTag) {
		panic("plans: UpdateJob cannot be embedded in the SQL API")
	}
	sql = strings.NewReplacer(table, apiUpdateFormats, apiTargetToken, "%3$s", apiDataToken, "%4$s", apiTailToken, "%5$s").Replace(sql)
	return apiUpdateTag + sql + apiUpdateTag
}

// apiPart returns one part of UpdateJob as a dollar-quoted string literal.
func apiPart(sql string) string {
	if strings.Contains(sql, apiPartTag) {
		panic("plans: an UpdateJob part cannot be embedded in the SQL API")
	}
	return apiPartTag + sql + apiPartTag
}

// upsertClearKeys are the upsert options in which a JSON null clears the column of an edited job, as
// UpdateOptions clears it in Go. In every other key a JSON null is a missing key. For an inserted job
// a JSON null inherits the queue's setting, as a missing key does. Ported from pg-boss 12.41.0
// (plans.ts updateJob): (o.data -> 'key') IS NOT NULL holds for a JSON null, so a null clears the
// column and an absent key keeps it.
var upsertClearKeys = []string{
	"deadLetter",
	"heartbeatSeconds",
	"retryDelayMax",
}

// upsertStripNulls drops from v_job every JSON null but those of upsertClearKeys.
func upsertStripNulls() string {
	quoted := make([]string, len(upsertClearKeys))
	for i, k := range upsertClearKeys {
		quoted[i] = "'" + k + "'"
	}
	return `
      v_job := (SELECT COALESCE(jsonb_object_agg(e.key, e.value), '{}'::jsonb)
        FROM jsonb_each(v_job) AS e
        WHERE jsonb_typeof(e.value) <> 'null' OR e.key IN (` + strings.Join(quoted, ", ") + `));`
}

// upsertFunction is <schema>.upsert(queue, data, options): Go's Upsert in SQL. It edits the queued
// job the options select, by id or by singletonKey (with match), and when none matched inserts one;
// when that insert is refused it edits again. It returns one row per job edited or inserted, (id,
// inserted), and no rows when nothing matched and the insert was refused. abay addition.
//
// The statements are Go's: UpdateJob, assembled with format() from the same parts, and InsertJobs,
// with upsert_by_key when the target is a singleton key, as Go's Upsert runs them. Each runs with a
// new snapshot, since the function is VOLATILE, so the second update sees the job whose insert made
// this one's insert conflict, and concurrent upserts of one key converge on one job (job_i13).
//
// The options are upsert's keys (UpsertOptionKeys), validated as send validates its own. A JSON
// null is a missing key, as in send, except in the keys of upsertClearKeys, where it clears the
// value of an edited job. Exactly one of id and singletonKey is required, match only with
// singletonKey. A key_strict_fifo queue requires singletonKey. data NULL keeps an edited job's
// payload and inserts none; JSON null clears it. A groupId without groupTier clears the tier, as Go's
// Group does.
func upsertFunction(s string) string {
	resolved := schema.SQLLiteral(schema.Resolve(s))
	insert := func(notify, byKey bool) string {
		return `format(` + apiInsertWith(s, InsertJobsOptions{Notify: notify, UpsertByKey: byKey}) + `, ` + resolved + `, v_table)`
	}
	return `
    CREATE OR REPLACE FUNCTION ` + q(s, "upsert") + `(queue text, data jsonb DEFAULT NULL, options jsonb DEFAULT NULL)
    RETURNS TABLE (id uuid, inserted boolean) AS
    $$
    DECLARE
      v_ctx text := 'abay upsert';` + apiDeclare + `
      v_by_key bool;
      v_match text;
      v_target text;
      v_update text;
      v_id uuid;
      v_due float8;
      v_found bool := false;
      v_round int;
    BEGIN` + apiLookupQueue(s, "upsert.queue") + `
      IF jsonb_typeof(upsert.options) NOT IN ('object', 'null') THEN
        ` + raiseInvalid(`options must be a JSON object, got %`, "upsert.options") + `
      END IF;
      v_job := CASE WHEN jsonb_typeof(upsert.options) = 'object' THEN upsert.options ELSE '{}'::jsonb END;` + apiValidate(s, upsertKeys()) + upsertStripNulls() + `
      v_by_key := (v_job->'singletonKey') IS NOT NULL;
      IF v_by_key = ((v_job->'id') IS NOT NULL) THEN
        ` + raiseInvalid(`exactly one of the options id and singletonKey is required`) + `
      END IF;
      IF NOT v_by_key AND (v_job->'` + apiMatchOption + `') IS NOT NULL THEN
        ` + raiseInvalid(`option `+apiMatchOption+` is only valid with singletonKey`) + `
      END IF;
      v_match := COALESCE(v_job->>'` + apiMatchOption + `', '` + MatchNewest + `');
      v_job := v_job - '` + apiMatchOption + `';
      IF (v_job->'groupId') IS NOT NULL AND (v_job->'groupTier') IS NULL THEN
        v_job := v_job || jsonb_build_object('groupTier', NULL::text);
      END IF;
      IF upsert.data IS NOT NULL THEN
        v_job := v_job || jsonb_build_object('data', upsert.data);
      END IF;

      IF NOT v_by_key THEN
        v_target := ` + apiPart(updateTarget(false, "")) + `;
      ELSIF v_match = '` + MatchOldest + `' THEN
        v_target := ` + apiPart(updateTarget(true, MatchOldest)) + `;
      ELSIF v_match = '` + MatchAll + `' THEN
        v_target := ` + apiPart(updateTarget(true, MatchAll)) + `;
      ELSE
        v_target := ` + apiPart(updateTarget(true, MatchNewest)) + `;
      END IF;
      v_update := format(` + apiUpdate(s) + `, ` + resolved + `, v_table, v_target,
        CASE WHEN upsert.data IS NULL THEN '' ELSE ` + apiPart(updateData(true)) + ` END,
        CASE WHEN v_notify THEN ` + apiPart(updateTail(s, true)) + ` ELSE ` + apiPart(updateTail(s, false)) + ` END);
      IF v_notify AND v_by_key THEN
        v_sql := ` + insert(true, true) + `;
      ELSIF v_notify THEN
        v_sql := ` + insert(true, false) + `;
      ELSIF v_by_key THEN
        v_sql := ` + insert(false, true) + `;
      ELSE
        v_sql := ` + insert(false, false) + `;
      END IF;

      FOR v_round IN 1..2 LOOP
        FOR v_id, v_due IN EXECUTE v_update USING v_job::text, upsert.queue LOOP
          id := v_id;
          inserted := false;
          v_found := true;
          RETURN NEXT;
        END LOOP;
        IF v_found OR v_round = 2 THEN
          RETURN;
        END IF;
        EXECUTE v_sql INTO v_id USING jsonb_build_array(v_job)::text, upsert.queue;
        IF v_id IS NOT NULL THEN
          id := v_id;
          inserted := true;
          RETURN NEXT;
          RETURN;
        END IF;
      END LOOP;
    END;
    $$
    LANGUAGE plpgsql VOLATILE SECURITY INVOKER
  `
}
