package plans

import (
	"strings"

	"github.com/dagimg-dot/abay/internal/schema"
)

// ---------------------------------------------------------------------------------------------
// Pub/sub (pg-boss 12.41.0 plans.ts subscribe, unsubscribe, getSubscriptions,
// getSubscriptionsByEvent, getQueuesForEvent)

// Subscribe stores the subscription of queue $2 to event $1, or refreshes its updated_on when it
// exists (pg-boss subscribe). A missing queue fails the foreign key (23503).
func Subscribe(s string) string {
	return `
    INSERT INTO ` + q(s, "subscription") + ` (event, name, created_on, updated_on)
    VALUES ($1, $2, ` + q(s, "job_now()") + `, ` + q(s, "job_now()") + `)
    ON CONFLICT (event, name) DO UPDATE SET
      event = EXCLUDED.event,
      name = EXCLUDED.name,
      updated_on = ` + q(s, "job_now()") + `
  `
}

// Unsubscribe deletes the subscription of queue $2 to event $1 (pg-boss unsubscribe).
func Unsubscribe(s string) string {
	return `
    DELETE FROM ` + q(s, "subscription") + `
    WHERE event = $1 and name = $2
  `
}

// subscriptionColumns is pg-boss's SUBSCRIPTION_COLUMNS, in scan order.
const subscriptionColumns = `
  event,
  name,
  created_on as "createdOn",
  updated_on as "updatedOn"
`

// GetSubscriptions lists subscriptions ordered by (event, name), at most the last parameter. With
// after, $1 and $2 are the event and queue of the row the page continues after (pg-boss
// getSubscriptions). pg-boss also builds it without the LIMIT; abay always passes one.
func GetSubscriptions(s string, after bool) string {
	where, limit := "", "$1"
	if after {
		where, limit = "WHERE (event, name) > ($1, $2)", "$3"
	}
	return `
    SELECT ` + subscriptionColumns + ` FROM ` + q(s, "subscription") + `
    ` + where + `
    ORDER BY event, name
    LIMIT ` + limit + `
  `
}

// GetSubscriptionsByEvent lists the subscriptions of event $1 ordered by queue name, at most the
// last parameter. With after, $2 and $3 are the event and queue of the row the page continues
// after (pg-boss getSubscriptionsByEvent).
func GetSubscriptionsByEvent(s string, after bool) string {
	cond, limit := "", "$2"
	if after {
		cond, limit = "AND (event, name) > ($2, $3)", "$4"
	}
	return `
    SELECT ` + subscriptionColumns + ` FROM ` + q(s, "subscription") + `
    WHERE event = $1
      ` + cond + `
    ORDER BY name
    LIMIT ` + limit + `
  `
}

// PublishJobsOptions shapes PublishJobs.
type PublishJobsOptions struct {
	// Debounce sends the job once more, into the next throttle slot, to every subscribed queue that
	// refused it, as Send does with Debounce (pg-boss singletonNextSlot).
	Debounce bool
}

// PublishJobs sends one job to every queue subscribed to an event, in one statement. $1 is the JSON
// text of an array holding one job object with the keys of JobRecordsetColumns, as InsertJobs takes
// it, and $2 the event. abay addition: pg-boss's publish reads the subscribed queues
// (getQueuesForEvent) and calls send for each from JavaScript, so its sends are neither atomic nor
// one round trip.
//
// Each subscribed queue gets the row InsertJobs would build for it: JobInsertValues against that
// queue's row, so the job takes the queue's policy, its defaults and its dead letter queue. The rows
// go in through the parent job table, which routes each to its queue's partition, with ON CONFLICT
// DO NOTHING, so a queue whose policy, throttle slot or an existing id refuses the job is skipped and
// the others still get it. The rows are inserted in queue name order, so two publishes that reach
// the same queues take their unique index entries in the same order (as InsertJobs sorts by
// singleton key, pg-boss #1015).
//
// With Debounce, every subscribed queue that took nothing in the first insert is tried once more
// with the job deferred to the start of the next slot (singletonOffset set to the slot width), the
// deferral computed from job_now() by pg-boss's getDebounceStartAfter, as the SQL send function
// computes it.
//
// A key_strict_fifo queue requires a singleton key. When the job has none and such a queue is
// subscribed, nothing is inserted and the statement reports that queue as "unkeyed", so the caller
// can refuse the publish as Send refuses the job.
//
// One NOTIFY goes out per subscribed queue that has notify set and received a job due now, joined to
// the live queue row as failNotified is.
//
// It returns one row per subscribed queue, ordered by name: "name"; "id" (text), NULL when the queue
// took no job; "due_in", the seconds until the job may start (0 or less means now), NULL with id;
// and "unkeyed". A subscription whose queue was deleted after the statement's snapshot reaches the
// q_fkey foreign key and fails the statement (23503, at commit).
func PublishJobs(s string, o PublishJobsOptions) string {
	now := q(s, "job_now()")
	recordset := func(source string) string {
		return `(
        SELECT *, ` + JobStartAfter(s) + `
        FROM json_to_recordset(` + source + `) as x (
          ` + JobRecordsetColumns("") + `
        )
      ) j`
	}
	insert := func(source, cond string) string {
		return `
      INSERT INTO ` + q(s, BaseJobTable) + ` (
        ` + JobInsertColumns + `
      )
      SELECT
        ` + JobInsertValues(s, "q.name", "") + `
      FROM ` + recordset(source) + `
      CROSS JOIN subscribers q
      WHERE NOT EXISTS (SELECT 1 FROM unkeyed)` + cond + `
      ORDER BY q.name
      ON CONFLICT DO NOTHING
      RETURNING name, id, start_after`
	}

	created := "SELECT name, id, start_after FROM ins"
	next := ""
	if o.Debounce {
		// The job of $1 deferred to the next slot: getDebounceStartAfter's whole seconds to the start
		// of the next slot of width p, never 0, plus one when p is longer than a second.
		source := `(
        SELECT json_agg(e.value || jsonb_build_object(
          'startAfter', ((CASE WHEN d.secs = 0 THEN 1 ELSE d.secs END) + (CASE WHEN t.p > 1 THEN 1 ELSE 0 END))::text,
          'singletonOffset', t.p))
        FROM jsonb_array_elements($1::text::jsonb) e,
          LATERAL (SELECT (e.value->>'singletonSeconds')::bigint as p,
                          round(date_part('epoch', ` + now + `) * 1000)::bigint as now_ms) t,
          LATERAL (SELECT t.p - (t.now_ms - (t.now_ms / (t.p * 1000)) * (t.p * 1000)) / 1000 as secs) d
      )`
		next = `,
    ins_next AS (` + insert(source, `
        AND NOT EXISTS (SELECT 1 FROM ins WHERE ins.name = q.name)`) + `
    )`
		created += `
      UNION ALL
      SELECT name, id, start_after FROM ins_next`
	}

	return `
    WITH subscribers AS (
      SELECT q.*
      FROM ` + q(s, "subscription") + ` sub
      JOIN ` + q(s, "queue") + ` q ON q.name = sub.name
      WHERE sub.event = $2::text
    ),
    unkeyed AS (
      SELECT q.name
      FROM subscribers q
      WHERE q.policy = '` + PolicyKeyStrictFIFO + `'
        AND NOT EXISTS (
          SELECT 1 FROM json_to_recordset($1::text::json) as k ("singletonKey" text)
          WHERE k."singletonKey" IS NOT NULL
        )
    ),
    ins AS (` + insert("$1::text::json", "") + `
    )` + next + `,
    created AS (
      ` + created + `
    ),
    notified AS (
      SELECT pg_notify(` + schema.NotifyChannelSQL(s) + `, n.name)
      FROM (SELECT DISTINCT name FROM created WHERE start_after <= ` + now + `) n
      JOIN subscribers nq ON nq.name = n.name
      WHERE nq.notify
    )
    SELECT q.name,
      c.id::text as id,
      extract(epoch from c.start_after - ` + now + `)::float8 as due_in,
      EXISTS (SELECT 1 FROM unkeyed u WHERE u.name = q.name) as unkeyed
    FROM subscribers q
    LEFT JOIN created c ON c.name = q.name
    WHERE (SELECT count(*) FROM notified) >= 0
    ORDER BY q.name
  `
}

// publishTag is the dollar-quote tag around PublishJobs embedded in the publish function.
const publishTag = "$abay_publish$"

// apiPublish returns PublishJobs as a dollar-quoted string literal for EXECUTE.
func apiPublish(s string, debounce bool) string {
	sql := PublishJobs(s, PublishJobsOptions{Debounce: debounce})
	if strings.Contains(sql, publishTag) {
		panic("plans: PublishJobs cannot be embedded in the SQL API")
	}
	return publishTag + sql + publishTag
}

// publishFunction is <schema>.publish(event, data, options): it sends one job to every queue
// subscribed to event, with the statement Go's Publish runs (PublishJobs), and returns one row per
// subscribed queue, (queue, id), with id NULL where the queue's policy, a throttle slot or an
// existing id refused the job. An event nobody subscribes to returns no rows. abay addition.
//
// It takes send's options and validates them as send does. A key_strict_fifo queue subscribed to an
// event published without singletonKey raises 22023 and creates nothing, as send raises for that
// queue.
func publishFunction(s string) string {
	return `
    CREATE OR REPLACE FUNCTION ` + q(s, "publish") + `(event text, data jsonb DEFAULT NULL, options jsonb DEFAULT NULL)
    RETURNS TABLE (queue text, id uuid) AS
    $$
    DECLARE
      v_ctx text := 'abay publish';` + apiDeclare + `
      v_name text;
      v_id text;
      v_due float8;
      v_unkeyed bool;
    BEGIN
      IF publish.event IS NULL OR publish.event = '' THEN
        ` + raiseInvalid(`event must be a non-empty string`) + `
      END IF;
      IF jsonb_typeof(publish.options) NOT IN ('object', 'null') THEN
        ` + raiseInvalid(`options must be a JSON object, got %`, "publish.options") + `
      END IF;
      v_job := CASE WHEN jsonb_typeof(publish.options) = 'object' THEN publish.options ELSE '{}'::jsonb END;` + apiValidate(s, sendKeys()) + `
      IF (v_job->'` + apiDebounceOption + `') = 'true'::jsonb AND jsonb_typeof(v_job->'singletonSeconds') IS DISTINCT FROM 'number' THEN
        ` + raiseInvalid(`option `+apiDebounceOption+` requires singletonSeconds`) + `
      END IF;
      IF (v_job->'` + apiDebounceOption + `') = 'true'::jsonb THEN
        v_sql := ` + apiPublish(s, true) + `;
      ELSE
        v_sql := ` + apiPublish(s, false) + `;
      END IF;
      v_job := (v_job - '` + apiDebounceOption + `') || jsonb_build_object('data', publish.data);

      FOR v_name, v_id, v_due, v_unkeyed IN EXECUTE v_sql USING jsonb_build_array(v_job)::text, publish.event LOOP
        IF v_unkeyed THEN
          ` + raiseInvalid(`option singletonKey is required: queue % has the `+PolicyKeyStrictFIFO+` policy`, "v_name") + `
        END IF;
        queue := v_name;
        id := v_id::uuid;
        RETURN NEXT;
      END LOOP;
    END;
    $$
    LANGUAGE plpgsql VOLATILE SECURITY INVOKER
  `
}
