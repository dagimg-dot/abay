package plans

import (
	"math"
	"strconv"
	"strings"

	"github.com/dagimg-dot/abay/internal/schema"
)

// The SQL API (DESIGN D7): <schema>.send, <schema>.send_batch, <schema>.publish and
// <schema>.upsert, plpgsql functions installed with the schema that create jobs from SQL, for
// triggers, pg_cron, psql or services in other languages. The insert of send and send_batch is
// InsertJobs, the statement Go's Send and Insert run, embedded as a format() template: the text is
// identical except that the target table is spelled %I.%I, filled from the queue's table_name at run
// time, and every other % is doubled. publish embeds PublishJobs, the statement Go's Publish runs,
// unchanged, since the tables it names do not vary. upsert embeds InsertJobs as send does and
// UpdateJob as a format() template of its parts (upsertFunction). The functions validate the
// options first, from the key table below, then run the statement with EXECUTE ... USING, binding
// the recordset JSON as $1 and the queue name (the event, for publish) as $2 exactly as Go binds
// them.

func init() { schema.RegisterAPIFunctions(SQLAPIFunctions) }

// SQLSTATEs the SQL API raises.
const (
	// SQLStateQueueNotFound is raised by send, send_batch and upsert when the queue, or by any
	// function when a deadLetter queue named in the options, does not exist. It is an abay code in
	// an implementation-defined class.
	SQLStateQueueNotFound = "QB001"
	// SQLStateInvalidOption is raised for an option key that is unknown, a value of the wrong type
	// or out of range, a missing required option and a malformed argument. It is PostgreSQL's
	// invalid_parameter_value. The message names the key.
	SQLStateInvalidOption = "22023"
)

type apiKind int

const (
	kindAny apiKind = iota
	kindUUID
	kindInt
	kindBool
	kindText
	kindStartAfter
	kindDeadLetter
	kindMatch
)

// apiKey is one option key of the SQL API and the rule its value must follow. Every key but
// singletonNextSlot is a column of JobRecordsetColumns.
type apiKey struct {
	name     string
	kind     apiKind
	min, max int64
}

// Bounds mirrored from the Go API's validation of SendOptions (send.go, queue.go).
const (
	apiMaxInt32       = math.MaxInt32
	apiMaxExpire      = 14 * 24 * 60 * 60
	apiMinHeartbeat   = 10
	apiDebounceOption = "singletonNextSlot"
	apiMatchOption    = "match"
)

// apiJobKeys are the options every job accepts, in documentation order.
var apiJobKeys = []apiKey{
	{name: "id", kind: kindUUID},
	{name: "priority", kind: kindInt, min: math.MinInt32, max: apiMaxInt32},
	{name: "startAfter", kind: kindStartAfter},
	{name: "singletonKey", kind: kindText},
	{name: "singletonSeconds", kind: kindInt, min: 1, max: apiMaxInt32},
	{name: "groupId", kind: kindText},
	{name: "groupTier", kind: kindText},
	{name: "deadLetter", kind: kindDeadLetter},
	{name: "retryLimit", kind: kindInt, min: 0, max: apiMaxInt32},
	{name: "retryDelay", kind: kindInt, min: 0, max: apiMaxInt32},
	{name: "retryBackoff", kind: kindBool},
	{name: "retryDelayMax", kind: kindInt, min: 0, max: apiMaxInt32},
	{name: "expireInSeconds", kind: kindInt, min: 1, max: apiMaxExpire},
	{name: "retentionSeconds", kind: kindInt, min: 1, max: apiMaxInt32},
	{name: "deleteAfterSeconds", kind: kindInt, min: 0, max: apiMaxInt32},
	{name: "heartbeatSeconds", kind: kindInt, min: apiMinHeartbeat, max: apiMaxInt32},
}

// sendKeys are send's option keys: every job key plus the debounce switch.
func sendKeys() []apiKey {
	return append(append([]apiKey(nil), apiJobKeys...), apiKey{name: apiDebounceOption, kind: kindBool})
}

// batchKeys are the keys of one send_batch job: data plus every job key.
func batchKeys() []apiKey {
	return append([]apiKey{{name: "data", kind: kindAny}}, apiJobKeys...)
}

// upsertKeys are upsert's option keys: every job key but the throttle slot width, which an update
// does not act on (pg-boss UpdateOptions leaves out singletonSeconds and singletonNextSlot), plus
// match.
func upsertKeys() []apiKey {
	var keys []apiKey
	for _, k := range apiJobKeys {
		if k.name != "singletonSeconds" {
			keys = append(keys, k)
		}
	}
	return append(keys, apiKey{name: apiMatchOption, kind: kindMatch})
}

func keyNames(keys []apiKey) []string {
	out := make([]string, len(keys))
	for i, k := range keys {
		out[i] = k.name
	}
	return out
}

// SendOptionKeys returns the keys the options object of <schema>.send and <schema>.publish
// accepts.
func SendOptionKeys() []string { return keyNames(sendKeys()) }

// SendBatchJobKeys returns the keys each object of <schema>.send_batch's jobs array accepts.
func SendBatchJobKeys() []string { return keyNames(batchKeys()) }

// UpsertOptionKeys returns the keys the options object of <schema>.upsert accepts.
func UpsertOptionKeys() []string { return keyNames(upsertKeys()) }

// SQLAPIFunctions returns the CREATE OR REPLACE FUNCTION statements of send, send_batch, publish
// and upsert for the configured schema string s, which must have passed schema.ValidateName. The
// schema package installs them with every schema version.
func SQLAPIFunctions(s string) []string {
	return []string{sendFunction(s), sendBatchFunction(s), publishFunction(s), upsertFunction(s)}
}

// apiTableToken stands for the target table while InsertJobs is turned into a format() template.
const apiTableToken = "__abay_api_table__"

// apiInsertTag is the dollar-quote tag around an embedded insert statement.
const apiInsertTag = "$abay_insert$"

// apiInsert returns InsertJobs for the queue's table as a dollar-quoted format() template whose two
// %I take the resolved schema name and the table name, in that order.
func apiInsert(s string, notify bool) string {
	return apiInsertWith(s, InsertJobsOptions{Notify: notify})
}

// apiInsertWith is apiInsert for any InsertJobsOptions; o.Table is ignored.
func apiInsertWith(s string, o InsertJobsOptions) string {
	o.Table = apiTableToken
	sql := InsertJobs(s, o)
	sql = strings.ReplaceAll(sql, "%", "%%")
	target := q(s, apiTableToken)
	if strings.Count(sql, target) != 1 || strings.Contains(sql, apiInsertTag) {
		panic("plans: InsertJobs cannot be embedded in the SQL API")
	}
	return apiInsertTag + strings.Replace(sql, target, "%I.%I", 1) + apiInsertTag
}

// apiChooseInsert sets v_sql to the insert for the queue's table, with the NOTIFY variant on a
// notify queue, as InsertJobs is built for Go.
func apiChooseInsert(s string) string {
	resolved := schema.SQLLiteral(schema.Resolve(s))
	return `
      IF v_notify THEN
        v_sql := format(` + apiInsert(s, true) + `, ` + resolved + `, v_table);
      ELSE
        v_sql := format(` + apiInsert(s, false) + `, ` + resolved + `, v_table);
      END IF;`
}

// apiLookupQueue reads the queue's table, policy and notify flag, or raises SQLStateQueueNotFound.
// param is the qualified queue parameter, such as send.queue.
func apiLookupQueue(s, param string) string {
	return `
      SELECT q.table_name, q.policy, q.notify INTO v_table, v_policy, v_notify
      FROM ` + q(s, "queue") + ` q
      WHERE q.name = ` + param + `;
      IF NOT FOUND THEN
        RAISE EXCEPTION '%: queue % does not exist', v_ctx, ` + param + ` USING ERRCODE = '` + SQLStateQueueNotFound + `';
      END IF;`
}

// raiseInvalid is a RAISE of SQLStateInvalidOption with the message v_ctx || ': ' || msg; msg may
// hold % placeholders for args.
func raiseInvalid(msg string, args ...string) string {
	a := ""
	for _, x := range args {
		a += ", " + x
	}
	return `RAISE EXCEPTION '%: ` + msg + `', v_ctx` + a + ` USING ERRCODE = '` + SQLStateInvalidOption + `';`
}

// apiValidate checks the jsonb object in v_job against keys and rewrites each number to the form
// the recordset reads: integers as JSON integers, startAfter as text. JSON null is the same as a
// missing key. It uses v_ctx for messages and v_type, v_num, v_text and v_unknown as scratch.
func apiValidate(s string, keys []apiKey) string {
	quoted := make([]string, len(keys))
	for i, k := range keys {
		quoted[i] = "'" + k.name + "'"
	}
	var b strings.Builder
	b.WriteString(`
      SELECT string_agg(k, ', ' ORDER BY k) INTO v_unknown
      FROM jsonb_object_keys(v_job) AS k
      WHERE k <> ALL (ARRAY[` + strings.Join(quoted, ", ") + `]);
      IF v_unknown IS NOT NULL THEN
        ` + raiseInvalid(`unknown option %; the options are `+strings.Join(keyNames(keys), ", "), "v_unknown") + `
      END IF;`)
	for _, k := range keys {
		if k.kind == kindAny {
			continue
		}
		value := "v_job->'" + k.name + "'"
		text := "v_job->>'" + k.name + "'"
		b.WriteString(`
      v_type := jsonb_typeof(` + value + `);`)
		switch k.kind {
		case kindInt:
			lo, hi := strconv.FormatInt(k.min, 10), strconv.FormatInt(k.max, 10)
			b.WriteString(`
      IF v_type <> 'null' THEN
        IF v_type = 'number' THEN
          v_num := (` + text + `)::numeric;
        END IF;
        IF v_type <> 'number' OR v_num <> trunc(v_num) OR v_num < ` + lo + ` OR v_num > ` + hi + ` THEN
          ` + raiseInvalid(`option `+k.name+` must be an integer from `+lo+` to `+hi+`, got %`, value) + `
        END IF;
        v_job := v_job || jsonb_build_object('` + k.name + `', v_num::int);
      END IF;`)
		case kindBool:
			b.WriteString(`
      IF v_type NOT IN ('null', 'boolean') THEN
        ` + raiseInvalid(`option `+k.name+` must be true or false, got %`, value) + `
      END IF;`)
		case kindText:
			b.WriteString(`
      IF v_type <> 'null' AND (v_type <> 'string' OR ` + text + ` = '') THEN
        ` + raiseInvalid(`option `+k.name+` must be a non-empty string, got %`, value) + `
      END IF;`)
		case kindUUID:
			b.WriteString(`
      IF v_type <> 'null' AND (v_type <> 'string' OR ` + text + ` !~ '` + apiUUIDPattern + `') THEN
        ` + raiseInvalid(`option `+k.name+` must be a uuid, got %`, value) + `
      END IF;`)
		case kindStartAfter:
			b.WriteString(`
      IF v_type = 'number' THEN
        v_job := v_job || jsonb_build_object('` + k.name + `', (` + text + `)::numeric::text);
      ELSIF v_type = 'string' THEN
        v_text := ` + text + `;
        BEGIN
          IF ` + isDateTimeString("v_text") + ` THEN
            PERFORM CAST(v_text as timestamp with time zone);
          ELSE
            PERFORM CAST(v_text as interval);
          END IF;
        EXCEPTION WHEN data_exception THEN
          ` + raiseInvalid(`option `+k.name+` must be a number of seconds, an interval or a timestamp, got %`, value) + `
        END;
      ELSIF v_type <> 'null' THEN
        ` + raiseInvalid(`option `+k.name+` must be a number of seconds, an interval or a timestamp, got %`, value) + `
      END IF;`)
		case kindMatch:
			b.WriteString(`
      IF v_type <> 'null' AND (v_type <> 'string' OR ` + text + ` NOT IN ('` + MatchNewest + `', '` + MatchOldest + `', '` + MatchAll + `')) THEN
        ` + raiseInvalid(`option `+k.name+` must be one of `+MatchNewest+`, `+MatchOldest+`, `+MatchAll+`, got %`, value) + `
      END IF;`)
		case kindDeadLetter:
			b.WriteString(`
      IF v_type <> 'null' THEN
        IF v_type <> 'string' THEN
          ` + raiseInvalid(`option `+k.name+` must be a queue name, got %`, value) + `
        END IF;
        IF NOT EXISTS (SELECT 1 FROM ` + q(s, "queue") + ` dq WHERE dq.name = ` + text + `) THEN
          RAISE EXCEPTION '%: dead letter queue % does not exist', v_ctx, ` + text + ` USING ERRCODE = '` + SQLStateQueueNotFound + `';
        END IF;
      END IF;`)
		}
	}
	b.WriteString(`
      IF jsonb_typeof(v_job->'retryDelayMax') <> 'null' AND (v_job->'retryBackoff') IS DISTINCT FROM 'true'::jsonb THEN
        ` + raiseInvalid(`option retryDelayMax can only be set when retryBackoff is true`) + `
      END IF;
      IF jsonb_typeof(v_job->'groupTier') <> 'null' AND jsonb_typeof(v_job->'groupId') IS DISTINCT FROM 'string' THEN
        ` + raiseInvalid(`option groupTier can only be set with groupId`) + `
      END IF;
      IF v_policy = '` + PolicyKeyStrictFIFO + `' AND jsonb_typeof(v_job->'singletonKey') IS DISTINCT FROM 'string' THEN
        ` + raiseInvalid(`option singletonKey is required on a `+PolicyKeyStrictFIFO+` queue`) + `
      END IF;`)
	return b.String()
}

// apiUUIDPattern accepts every spelling CanonicalUUID accepts: 32 hex digits, a hyphen allowed
// after any group of four but the last, optionally inside one pair of braces. It holds no
// backslash, so it reads the same whatever standard_conforming_strings says.
const apiUUIDPattern = `^([{][0-9a-fA-F]{4}(-?[0-9a-fA-F]{4}){7}[}]|[0-9a-fA-F]{4}(-?[0-9a-fA-F]{4}){7})$`

// apiDeclare declares the variables apiLookupQueue, apiValidate and apiChooseInsert use.
const apiDeclare = `
      v_table text;
      v_policy text;
      v_notify bool;
      v_sql text;
      v_job jsonb;
      v_type text;
      v_num numeric;
      v_text text;
      v_unknown text;`

// sendFunction is <schema>.send(queue, data, options): it creates one job and returns its id, or
// NULL when the queue's policy, a throttle slot or an existing id refused it.
//
// It mirrors Go's Send: the options are validated, the queue looked up live (its table, policy and
// notify flag), and the insert run once. With singletonNextSlot (SendDebounced), a job its throttle
// slot refused is tried once more in the next slot, deferred to that slot's start, with
// pg-boss's getDebounceStartAfter computed from job_now() as Go computes it.
func sendFunction(s string) string {
	return `
    CREATE OR REPLACE FUNCTION ` + q(s, "send") + `(queue text, data jsonb DEFAULT NULL, options jsonb DEFAULT NULL)
    RETURNS uuid AS
    $$
    DECLARE
      v_ctx text := 'abay send';` + apiDeclare + `
      v_id uuid;
      v_period int;
      v_now_ms bigint;
      v_slot_ms bigint;
      v_start_after int;
    BEGIN` + apiLookupQueue(s, "send.queue") + `
      IF jsonb_typeof(send.options) NOT IN ('object', 'null') THEN
        ` + raiseInvalid(`options must be a JSON object, got %`, "send.options") + `
      END IF;
      v_job := CASE WHEN jsonb_typeof(send.options) = 'object' THEN send.options ELSE '{}'::jsonb END;` + apiValidate(s, sendKeys()) + `
      IF (v_job->'` + apiDebounceOption + `') = 'true'::jsonb AND jsonb_typeof(v_job->'singletonSeconds') IS DISTINCT FROM 'number' THEN
        ` + raiseInvalid(`option `+apiDebounceOption+` requires singletonSeconds`) + `
      END IF;
      v_job := v_job || jsonb_build_object('data', send.data);` + apiChooseInsert(s) + `

      EXECUTE v_sql INTO v_id USING jsonb_build_array(v_job)::text, send.queue;
      IF v_id IS NOT NULL OR (v_job->'` + apiDebounceOption + `') IS DISTINCT FROM 'true'::jsonb THEN
        RETURN v_id;
      END IF;

      v_period := (v_job->>'singletonSeconds')::int;
      v_now_ms := round(date_part('epoch', ` + q(s, "job_now()") + `) * 1000)::bigint;
      v_slot_ms := v_period * 1000::bigint;
      v_start_after := v_period - ((v_now_ms - (v_now_ms / v_slot_ms) * v_slot_ms) / 1000)::int;
      IF v_start_after = 0 THEN
        v_start_after := 1;
      END IF;
      IF v_period > 1 THEN
        v_start_after := v_start_after + 1;
      END IF;
      v_job := v_job || jsonb_build_object('startAfter', v_start_after::text, 'singletonOffset', v_period);
      EXECUTE v_sql INTO v_id USING jsonb_build_array(v_job)::text, send.queue;
      RETURN v_id;
    END;
    $$
    LANGUAGE plpgsql VOLATILE SECURITY INVOKER
  `
}

// sendBatchFunction is <schema>.send_batch(queue, jobs): it creates the jobs of a JSON array in one
// statement and returns the ids created, which may be fewer than the jobs and are not aligned with
// them, as Go's Insert returns them. Each job is an object of SendBatchJobKeys; an id given twice
// raises, naming the later job.
//
// The jobs and ids are gathered in arrays, which PL/pgSQL appends to in place, and the duplicate
// ids are found by one query after the loop, so the work grows with the batch rather than with its
// square, as appending to a jsonb value and scanning the ids for each job did.
func sendBatchFunction(s string) string {
	return `
    CREATE OR REPLACE FUNCTION ` + q(s, "send_batch") + `(queue text, jobs jsonb)
    RETURNS SETOF uuid AS
    $$
    DECLARE
      v_ctx text := 'abay send_batch';` + apiDeclare + `
      v_jobs jsonb[] := '{}'::jsonb[];
      v_ids uuid[] := '{}'::uuid[];
      v_at int[] := '{}'::int[];
      v_i int := 0;
      v_dup int;
    BEGIN` + apiLookupQueue(s, "send_batch.queue") + `
      IF jsonb_typeof(send_batch.jobs) IS DISTINCT FROM 'array' THEN
        ` + raiseInvalid(`jobs must be a JSON array, got %`, "send_batch.jobs") + `
      END IF;
      FOR v_job IN SELECT e.value FROM jsonb_array_elements(send_batch.jobs) AS e LOOP
        v_i := v_i + 1;
        v_ctx := 'abay send_batch: job ' || v_i;
        IF jsonb_typeof(v_job) <> 'object' THEN
          ` + raiseInvalid(`a job must be a JSON object, got %`, "v_job") + `
        END IF;` + apiValidate(s, batchKeys()) + `
        IF jsonb_typeof(v_job->'id') = 'string' THEN
          v_ids := array_append(v_ids, (v_job->>'id')::uuid);
          v_at := array_append(v_at, v_i);
        END IF;
        v_jobs := array_append(v_jobs, v_job);
      END LOOP;
      IF v_i = 0 THEN
        RETURN;
      END IF;
      SELECT d.at INTO v_dup
      FROM (
        SELECT u.at, row_number() OVER (PARTITION BY u.id ORDER BY u.at) AS rn
        FROM unnest(v_ids, v_at) AS u(id, at)
      ) d
      WHERE d.rn > 1
      ORDER BY d.at
      LIMIT 1;
      IF v_dup IS NOT NULL THEN
        v_ctx := 'abay send_batch: job ' || v_dup;
        ` + raiseInvalid(`duplicate job id %`, "send_batch.jobs->(v_dup - 1)->>'id'") + `
      END IF;` + apiChooseInsert(s) + `

      RETURN QUERY EXECUTE v_sql USING to_jsonb(v_jobs)::text, send_batch.queue;
    END;
    $$
    LANGUAGE plpgsql VOLATILE SECURITY INVOKER
  `
}
