package schema

import (
	"strconv"
	"strings"
)

// The DDL below is abay's schema. It began as pg-boss's create() for plain PostgreSQL (the
// partitioned shape, pg-boss schema 48), ported statement for statement; abay owns it from there and
// changes it through numbered versions (see Version and migrations). Each statement is written with
// the literal token ${schema}, which installStatements replaces with the configured schema string.
// A schema name can never contain '$' (see ValidateName), so the token cannot collide with the name.
//
// Function bodies are compared byte for byte against abay's manifest (testdata/schema.json), so
// their whitespace is part of the contract. Do not reformat them.

const schemaToken = "${schema}"

// Version is the abay schema version this release installs and runs on. abay numbers its own
// versions, starting at 1: version 1 is the layout copied from pg-boss schema 48 with 'every' added
// to schedule.kind, the leader table of Client.Leader, plus the SQL API functions send,
// send_batch, publish and upsert. Raising it requires a step in migrations from the previous
// version and the matching edit to testdata/schema.json.
const Version = 1

func createSchemaSQL() string {
	return `CREATE SCHEMA IF NOT EXISTS ${schema}`
}

// The enum order is load-bearing: SQL compares states ordinally (state < 'active' means queued).
func createEnumJobState() string {
	return `
    CREATE TYPE ${schema}.job_state AS ENUM (
      'created',
      'retry',
      'active',
      'completed',
      'cancelled',
      'failed'
    )
  `
}

// job_now() is the single source of "now" for every statement. It is an inlinable SQL function so
// production plans are the same as calling now(), and a test clock can swap its body.
func createClockFunction() string {
	return `
    CREATE FUNCTION ${schema}.job_now()
    RETURNS timestamp with time zone AS
    $$
      SELECT pg_catalog.now();
    $$
    LANGUAGE sql STABLE;
  `
}

func createTableVersion() string {
	return `
    CREATE TABLE ${schema}.version (
      version int primary key,
      cron_on timestamp with time zone,
      bam_on timestamp with time zone,
      flow_on timestamp with time zone,
      reindex_on timestamp with time zone,
      monitor_backoff_on timestamp with time zone
    )
  `
}

func createTableQueue() string {
	return `
    CREATE TABLE ${schema}.queue (
      name text NOT NULL,
      policy text NOT NULL,
      retry_limit int NOT NULL,
      retry_delay int NOT NULL,
      retry_backoff bool NOT NULL,
      retry_delay_max int,
      expire_seconds int NOT NULL,
      retention_seconds int NOT NULL,
      deletion_seconds int NOT NULL,
      dead_letter text REFERENCES ${schema}.queue (name) CHECK (dead_letter IS DISTINCT FROM name),
      partition bool NOT NULL,
      table_name text NOT NULL,
      deferred_count int NOT NULL default 0,
      blocked_count int NOT NULL default 0,
      queued_count int NOT NULL default 0,
      ready_count int NOT NULL default 0,
      warning_queued int NOT NULL default 0,
      active_count int NOT NULL default 0,
      failed_count int NOT NULL default 0,
      total_count int NOT NULL default 0,
      retained_count int,
      retained_on timestamp with time zone,
      created_delta int NOT NULL default 0,
      completed_delta int NOT NULL default 0,
      failed_delta int NOT NULL default 0,
      delta_on timestamp with time zone,
      delta_seconds int,
      wait_bins int[],
      run_bins int[],
      ready_oldest_seconds int,
      ready_history int[] NOT NULL default '{}',
      heartbeat_seconds int,
      notify bool NOT NULL DEFAULT false,
      paused_on timestamp with time zone,
      singletons_active text[],
      monitor_claim_on timestamp with time zone,
      monitor_on timestamp with time zone,
      maintain_on timestamp with time zone,
      created_on timestamp with time zone not null default now(),
      updated_on timestamp with time zone not null default now(),
      PRIMARY KEY (name)
    )
  `
}

func createTableSchedule() string {
	return `
    CREATE TABLE ${schema}.schedule (
      name text REFERENCES ${schema}.queue ON DELETE CASCADE,
      key text not null DEFAULT '',
      kind text not null DEFAULT 'cron' CHECK (kind IN ('cron', 'rrule', 'every')),
      cron text not null,
      timezone text DEFAULT 'UTC',
      data jsonb,
      options jsonb,
      created_on timestamp with time zone not null default now(),
      updated_on timestamp with time zone not null default now(),
      last_job_id uuid,
      sent_on timestamp with time zone,
      PRIMARY KEY (name, key)
    )
  `
}

// leader holds one lease per Client.Leader name (abay addition, DESIGN D8): the holder that last
// claimed or renewed it and when the lease runs out by job_now().
func createTableLeader() string {
	return `
    CREATE TABLE ${schema}.leader (
      name text PRIMARY KEY,
      holder uuid not null,
      expires_on timestamp with time zone not null
    )
  `
}

func createTableSubscription() string {
	return `
    CREATE TABLE ${schema}.subscription (
      event text not null,
      name text not null REFERENCES ${schema}.queue ON DELETE CASCADE,
      created_on timestamp with time zone not null default now(),
      updated_on timestamp with time zone not null default now(),
      PRIMARY KEY(event, name)
    )
  `
}

// bam.created_on defaults to clock_timestamp() so several enqueues in one transaction keep their
// order. abay never writes this table; it is carried over from the copied layout.
func createTableBam() string {
	return `
    CREATE TABLE ${schema}.bam (
      id uuid PRIMARY KEY default gen_random_uuid(),
      name text NOT NULL,
      version int NOT NULL,
      status text NOT NULL DEFAULT 'pending',
      queue text,
      table_name text NOT NULL,
      command text NOT NULL,
      error text,
      created_on timestamp with time zone NOT NULL DEFAULT clock_timestamp(),
      started_on timestamp with time zone,
      completed_on timestamp with time zone
    )
  `
}

func createTableWarning() string {
	return `
    CREATE TABLE ${schema}.warning (
      id uuid PRIMARY KEY default gen_random_uuid(),
      type text NOT NULL,
      message text NOT NULL,
      data jsonb,
      created_on timestamp with time zone NOT NULL DEFAULT now()
    )
  `
}

func createIndexWarning() string {
	return `CREATE INDEX warning_i1 ON ${schema}.warning (created_on DESC)`
}

func createTableJobDependency() string {
	return `
    CREATE TABLE ${schema}.job_dependency (
      child_name text NOT NULL,
      child_id uuid NOT NULL,
      parent_name text NOT NULL,
      parent_id uuid NOT NULL,
      PRIMARY KEY (child_name, child_id, parent_name, parent_id)
    )
  `
}

func createIndexJobDependencyParent() string {
	return `CREATE INDEX IF NOT EXISTS job_dep_parent_idx ON ${schema}.job_dependency (parent_name, parent_id)`
}

// createTableInstance is the instance registry (createTableInstance, plans.ts:817-858): one row per
// started Client, written by the client itself at Start and on each heartbeat (see
// Client.GetInstances). go_version replaces pg-boss's node_version and holds runtime.Version().
func createTableInstance() string {
	return `
    CREATE TABLE ${schema}.instance (
      id uuid PRIMARY KEY,
      name text,
      host text NOT NULL,
      pid int NOT NULL,
      version text NOT NULL,
      go_version text NOT NULL,
      application_name text,
      heartbeat_seconds int NOT NULL,
      supervise bool NOT NULL,
      schedule bool NOT NULL,
      migrate bool NOT NULL,
      persist_queue_stats bool NOT NULL,
      persist_warnings bool NOT NULL,
      pool_max int,
      pool_total int,
      pool_idle int,
      pool_waiting int,
      workers jsonb NOT NULL DEFAULT '[]'::jsonb,
      metrics jsonb,
      config jsonb NOT NULL DEFAULT '{}'::jsonb,
      crash_restarts int NOT NULL DEFAULT 0,
      crash_restarts_since timestamptz,
      started_on timestamptz NOT NULL DEFAULT now(),
      heartbeat_on timestamptz NOT NULL DEFAULT now(),
      stopped_on timestamptz
    )
  `
}

// job_table_format rewrites DDL written against ${schema}.job and job_iN so it targets a physical
// job table. The regexes are anchored so a schema name containing "job_i" is not mangled.
func jobTableFormatFunction() string {
	return `
    CREATE FUNCTION ${schema}.job_table_format(command text, table_name text)
    RETURNS text AS
    $$
      SELECT format(
        regexp_replace(
          regexp_replace(command, '\.job\y', '.%1$I', 'g'),
          '\yjob_i(\d+)', '%1$s_i\1', 'g'
        ),
        table_name
      );
    $$
    LANGUAGE sql IMMUTABLE;
  `
}

func jobTableRunFunction() string {
	return `
    CREATE FUNCTION ${schema}.job_table_run(command text, tbl_name text DEFAULT NULL, queue_name text DEFAULT NULL)
    RETURNS VOID AS
    $$
    DECLARE
      tbl RECORD;
    BEGIN
      IF queue_name IS NOT NULL THEN
        SELECT table_name INTO tbl_name FROM ${schema}.queue WHERE name = queue_name;
      END IF;

      IF tbl_name IS NOT NULL THEN
        EXECUTE ${schema}.job_table_format(command, tbl_name);
        RETURN;
      END IF;

      EXECUTE ${schema}.job_table_format(command, 'job_common');

      FOR tbl IN SELECT table_name FROM ${schema}.queue WHERE partition = true
      LOOP
        EXECUTE ${schema}.job_table_format(command, tbl.table_name);
      END LOOP;
    END;
    $$
    LANGUAGE plpgsql;
  `
}

func jobTableRunAsyncFunction() string {
	return `
    CREATE FUNCTION ${schema}.job_table_run_async(command_name text, version int, command text, tbl_name text DEFAULT NULL, queue_name text DEFAULT NULL)
    RETURNS VOID AS
    $$
    BEGIN
      IF queue_name IS NOT NULL THEN
        SELECT table_name INTO tbl_name FROM ${schema}.queue WHERE name = queue_name;
      END IF;

      IF tbl_name IS NOT NULL THEN
        INSERT INTO ${schema}.bam (name, version, status, queue, table_name, command)
        VALUES (
          command_name,
          version,
          'pending',
          queue_name,
          tbl_name,
          ${schema}.job_table_format(command, tbl_name)
        );
        RETURN;
      END IF;

      INSERT INTO ${schema}.bam (name, version, status, queue, table_name, command)
      SELECT
        command_name,
        version,
        'pending',
        NULL,
        'job_common',
        ${schema}.job_table_format(command, 'job_common')
      UNION ALL
      SELECT
        command_name,
        version,
        'pending',
        queue.name,
        queue.table_name,
        ${schema}.job_table_format(command, queue.table_name)
      FROM ${schema}.queue
      WHERE partition = true;
    END;
    $$
    LANGUAGE plpgsql;
  `
}

// The job table is list-partitioned by queue name. Column defaults stay on now(): every write names
// its timestamps through job_now().
func createTableJob() string {
	return `
    CREATE TABLE ${schema}.job (
      id uuid not null default gen_random_uuid(),
      name text not null,
      priority integer not null default(0),
      data jsonb,
      state ${schema}.job_state not null default 'created',
      retry_limit integer not null default 2,
      retry_count integer not null default 0,
      retry_delay integer not null default 0,
      retry_backoff boolean not null default false,
      retry_delay_max integer,
      expire_seconds int not null default 900,
      deletion_seconds int not null default 604800,
      singleton_key text,
      singleton_on timestamp without time zone,
      group_id text,
      group_tier text,
      start_after timestamp with time zone not null default now(),
      created_on timestamp with time zone not null default now(),
      started_on timestamp with time zone,
      completed_on timestamp with time zone,
      keep_until timestamp with time zone NOT NULL default now() + interval '1209600',
      output jsonb,
      dead_letter text,
      policy text,
      heartbeat_on timestamp with time zone,
      heartbeat_seconds int,
      blocked boolean not null default false,
      blocking boolean not null default false,
      pending_dependencies int not null default 0,
      source_name text,
      source_id uuid,
      source_created_on timestamp with time zone,
      source_retry_count int,
      source_output jsonb,
      source_root_id uuid,
      trace_context jsonb,
      upsert_by_key bool
    ) PARTITION BY LIST (name)
  `
}

// The job table builders below are written against ${schema}.job and job_iN. job_table_format
// rewrites them for each physical table, so job_i1 becomes job_common_i1 on the shared partition and
// j<hash>_i1 on a queue's own partition.

func createPrimaryKeyJob() string {
	return `ALTER TABLE ${schema}.job ADD PRIMARY KEY (name, id)`
}

func createQueueForeignKeyJob() string {
	return `ALTER TABLE ${schema}.job ADD CONSTRAINT q_fkey FOREIGN KEY (name) REFERENCES ${schema}.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED`
}

func createQueueForeignKeyJobDeadLetter() string {
	return `ALTER TABLE ${schema}.job ADD CONSTRAINT dlq_fkey FOREIGN KEY (dead_letter) REFERENCES ${schema}.queue (name) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED`
}

// short: at most one created job per key.
func createIndexJobPolicyShort() string {
	return `CREATE UNIQUE INDEX job_i1 ON ${schema}.job (name, COALESCE(singleton_key, '')) WHERE state = 'created' AND policy = 'short'`
}

// singleton: at most one active job per key.
func createIndexJobPolicySingleton() string {
	return `CREATE UNIQUE INDEX job_i2 ON ${schema}.job (name, COALESCE(singleton_key, '')) WHERE state = 'active' AND policy = 'singleton'`
}

// stately: at most one job per key in each of created, retry and active.
func createIndexJobPolicyStately() string {
	return `CREATE UNIQUE INDEX job_i3 ON ${schema}.job (name, state, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'stately'`
}

// Throttle and debounce: one job per time slot per key, on every policy.
func createIndexJobThrottle() string {
	return `CREATE UNIQUE INDEX job_i4 ON ${schema}.job (name, singleton_on, COALESCE(singleton_key, '')) WHERE state <> 'cancelled' AND singleton_on IS NOT NULL`
}

// The main fetch index. It matches the fetch's ORDER BY priority DESC, created_on, and start_after
// is a trailing key so not-yet-due rows are filtered inside the index.
func createIndexJobFetch() string {
	return `CREATE INDEX job_i11 ON ${schema}.job (name, priority DESC, created_on, start_after) WHERE state < 'active' AND NOT blocked`
}

// exclusive: one job per key across created, retry and active.
func createIndexJobPolicyExclusive() string {
	return `CREATE UNIQUE INDEX job_i6 ON ${schema}.job (name, COALESCE(singleton_key, '')) WHERE state <= 'active' AND policy = 'exclusive'`
}

// key_strict_fifo: a key is blocked while one of its jobs is active, retrying or failed.
func createIndexJobPolicyKeyStrictFifo() string {
	return `CREATE UNIQUE INDEX job_i8 ON ${schema}.job (name, singleton_key) WHERE state IN ('active', 'retry', 'failed') AND policy = 'key_strict_fifo'`
}

// key_strict_fifo fetch: the head job per key, index-only thanks to INCLUDE (start_after).
func createIndexJobPolicyKeyStrictFifoHeads() string {
	return `CREATE INDEX job_i10 ON ${schema}.job (name, singleton_key, state DESC, created_on, id) INCLUDE (start_after) WHERE state < 'active' AND NOT blocked AND policy = 'key_strict_fifo'`
}

func createCheckConstraintKeyStrictFifo() string {
	return `ALTER TABLE ${schema}.job ADD CONSTRAINT job_key_strict_fifo_singleton_key_check CHECK (NOT (policy = 'key_strict_fifo' AND singleton_key IS NULL))`
}

// Group concurrency: active jobs per group.
func createIndexJobGroupConcurrency() string {
	return `CREATE INDEX job_i7 ON ${schema}.job (name, group_id) WHERE state = 'active' AND group_id IS NOT NULL`
}

// Flow resolver: completed blocking parents.
func createIndexJobBlocking() string {
	return `CREATE INDEX job_i9 ON ${schema}.job (name, id) WHERE blocking AND state = 'completed'`
}

// Dead letter lineage lookup across queues.
func createIndexJobSourceRoot() string {
	return `CREATE INDEX job_i12 ON ${schema}.job (source_root_id) WHERE source_root_id IS NOT NULL`
}

// upsert(): one waiting job per key among the jobs upsert inserted.
func createIndexJobUpsert() string {
	return `CREATE UNIQUE INDEX job_i13 ON ${schema}.job (name, singleton_key) WHERE state = 'created' AND upsert_by_key`
}

// Monitor gauges over live jobs.
func createIndexJobLive() string {
	return `CREATE INDEX job_i14 ON ${schema}.job (name, state, blocked, start_after) WHERE state IN ('created', 'retry', 'active', 'failed')`
}

// Jobs created in a window.
func createIndexJobCreated() string {
	return `CREATE INDEX job_i15 ON ${schema}.job (name, created_on)`
}

// Jobs finished in a window, and deletion by completed_on.
func createIndexJobCompleted() string {
	return `CREATE INDEX job_i16 ON ${schema}.job (name, completed_on) WHERE completed_on IS NOT NULL`
}

// update() and upsert() by singletonKey on queued jobs.
func createIndexJobQueuedKey() string {
	return `CREATE INDEX job_i17 ON ${schema}.job (name, singleton_key, created_on) WHERE state < 'active' AND singleton_key IS NOT NULL`
}

// createTableJobCommon builds the shared default partition job_common with every policy index, and
// attaches it last so the index builds never lock the parent.
func createTableJobCommon() []string {
	run := func(cmd string) string {
		return `SELECT ${schema}.job_table_run($cmd$` + cmd + `$cmd$, 'job_common')`
	}
	return []string{
		`CREATE TABLE ${schema}.job_common (LIKE ${schema}.job INCLUDING GENERATED INCLUDING DEFAULTS)`,
		run(createPrimaryKeyJob()),
		run(createQueueForeignKeyJob()),
		run(createQueueForeignKeyJobDeadLetter()),
		run(createIndexJobPolicyShort()),
		run(createIndexJobPolicySingleton()),
		run(createIndexJobPolicyStately()),
		run(createIndexJobPolicyExclusive()),
		run(createIndexJobPolicyKeyStrictFifo()),
		run(createIndexJobPolicyKeyStrictFifoHeads()),
		run(createCheckConstraintKeyStrictFifo()),
		run(createIndexJobThrottle()),
		run(createIndexJobFetch()),
		run(createIndexJobGroupConcurrency()),
		run(createIndexJobBlocking()),
		run(createIndexJobSourceRoot()),
		run(createIndexJobUpsert()),
		run(createIndexJobLive()),
		run(createIndexJobCreated()),
		run(createIndexJobCompleted()),
		run(createIndexJobQueuedKey()),
		`ALTER TABLE ${schema}.job ATTACH PARTITION ${schema}.job_common DEFAULT`,
	}
}

func createTableQueueStats() string {
	return `
    CREATE TABLE ${schema}.queue_stats (
      id uuid NOT NULL DEFAULT gen_random_uuid(),
      name text NOT NULL,
      deferred_count int NOT NULL DEFAULT 0,
      queued_count   int NOT NULL DEFAULT 0,
      ready_count    int NOT NULL DEFAULT 0,
      active_count   int NOT NULL DEFAULT 0,
      failed_count   int NOT NULL DEFAULT 0,
      total_count    int NOT NULL DEFAULT 0,
      created_delta   int,
      completed_delta int,
      failed_delta    int,
      delta_seconds   int,
      delta_on        timestamptz,
      wait_bins       int[],
      run_bins        int[],
      ready_oldest_seconds int,
      captured_on timestamptz NOT NULL DEFAULT now(),
      PRIMARY KEY (id, captured_on)
    ) PARTITION BY RANGE (captured_on)
  `
}

func createIndexQueueStats() string {
	return `CREATE INDEX queue_stats_i1 ON ${schema}.queue_stats (name, captured_on DESC) INCLUDE (deferred_count, queued_count, ready_count, active_count, failed_count, total_count)`
}

// ensureQueueStatsPartitions creates today's and tomorrow's (UTC) daily queue_stats partitions when
// they are missing. The bounds are explicit +00 literals so the session TimeZone cannot shift them.
// resolvedLiteral is the resolved schema name as an SQL literal, compared with pg_namespace.
func ensureQueueStatsPartitions(resolvedLiteral string) string {
	return `
    DO $$
    DECLARE
      d date;
      i int;
      part_name text;
    BEGIN
      FOR i IN 0..1 LOOP
        d := (${schema}.job_now() AT TIME ZONE 'UTC')::date + i;
        part_name := 'queue_stats_' || to_char(d, 'YYYYMMDD');
        IF NOT EXISTS (
          SELECT 1 FROM pg_class c
          JOIN pg_namespace n ON n.oid = c.relnamespace
          WHERE n.nspname = ` + resolvedLiteral + ` AND c.relname = part_name
        ) THEN
          LOCK TABLE ONLY ${schema}.queue_stats IN ACCESS EXCLUSIVE MODE;
          EXECUTE format(
            'CREATE TABLE IF NOT EXISTS ${schema}.%I PARTITION OF ${schema}.queue_stats FOR VALUES FROM (%L) TO (%L)',
            part_name,
            to_char(d, 'YYYY-MM-DD') || ' 00:00:00+00',
            to_char(d + 1, 'YYYY-MM-DD') || ' 00:00:00+00'
          );
        END IF;
      END LOOP;
    END;
    $$
  `
}

// create_queue inserts the queue row (ON CONFLICT DO NOTHING, so creating an existing queue changes
// nothing) and, for a newly created partition: true queue, builds and attaches its own table with
// the base indexes plus only its own policy's indexes.
func createQueueFunction() string {
	exec := func(cmd string) string {
		return `EXECUTE ${schema}.job_table_format($cmd$` + cmd + `$cmd$, tablename);`
	}
	return `
    CREATE FUNCTION ${schema}.create_queue(queue_name text, options jsonb)
    RETURNS VOID AS
    $$
    DECLARE
      tablename varchar := CASE WHEN options->>'partition' = 'true'
                            THEN 'j' || encode(sha224(queue_name::bytea), 'hex')
                            ELSE 'job_common'
                            END;
      queue_created_on timestamptz;
    BEGIN

      WITH q as (
        INSERT INTO ${schema}.queue (
          name,
          policy,
          retry_limit,
          retry_delay,
          retry_backoff,
          retry_delay_max,
          expire_seconds,
          retention_seconds,
          deletion_seconds,
          warning_queued,
          dead_letter,
          partition,
          table_name,
          heartbeat_seconds,
          notify,
          created_on,
          updated_on
        )
        VALUES (
          queue_name,
          options->>'policy',
          COALESCE((options->>'retryLimit')::int, 2),
          COALESCE((options->>'retryDelay')::int, 0),
          COALESCE((options->>'retryBackoff')::bool, false),
          (options->>'retryDelayMax')::int,
          COALESCE((options->>'expireInSeconds')::int, 900),
          COALESCE((options->>'retentionSeconds')::int, 1209600),
          COALESCE((options->>'deleteAfterSeconds')::int, 604800),
          COALESCE((options->>'warningQueueSize')::int, 0),
          options->>'deadLetter',
          COALESCE((options->>'partition')::bool, false),
          tablename,
          (options->>'heartbeatSeconds')::int,
          COALESCE((options->>'notify')::bool, false),
          ${schema}.job_now(),
          ${schema}.job_now()
        )
        ON CONFLICT DO NOTHING
        RETURNING created_on
      )
      SELECT created_on into queue_created_on from q;

      IF queue_created_on IS NULL OR options->>'partition' IS DISTINCT FROM 'true' THEN
        RETURN;
      END IF;

      EXECUTE format('CREATE TABLE ${schema}.%I (LIKE ${schema}.job INCLUDING DEFAULTS)', tablename);

      ` + exec(createPrimaryKeyJob()) + `
      ` + exec(createQueueForeignKeyJob()) + `
      ` + exec(createQueueForeignKeyJobDeadLetter()) + `

      ` + exec(createIndexJobFetch()) + `
      ` + exec(createIndexJobThrottle()) + `
      ` + exec(createIndexJobGroupConcurrency()) + `
      ` + exec(createIndexJobBlocking()) + `
      ` + exec(createIndexJobSourceRoot()) + `
      ` + exec(createIndexJobUpsert()) + `
      ` + exec(createIndexJobLive()) + `
      ` + exec(createIndexJobCreated()) + `
      ` + exec(createIndexJobCompleted()) + `
      ` + exec(createIndexJobQueuedKey()) + `

      IF options->>'policy' = 'short' THEN
        ` + exec(createIndexJobPolicyShort()) + `
      ELSIF options->>'policy' = 'singleton' THEN
        ` + exec(createIndexJobPolicySingleton()) + `
      ELSIF options->>'policy' = 'stately' THEN
        ` + exec(createIndexJobPolicyStately()) + `
      ELSIF options->>'policy' = 'exclusive' THEN
        ` + exec(createIndexJobPolicyExclusive()) + `
      ELSIF options->>'policy' = 'key_strict_fifo' THEN
        ` + exec(createIndexJobPolicyKeyStrictFifo()) + `
        ` + exec(createIndexJobPolicyKeyStrictFifoHeads()) + `
        ` + exec(createCheckConstraintKeyStrictFifo()) + `
      END IF;

      EXECUTE format('ALTER TABLE ${schema}.%I ADD CONSTRAINT cjc CHECK (name=%L)', tablename, queue_name);
      EXECUTE format('ALTER TABLE ${schema}.job ATTACH PARTITION ${schema}.%I FOR VALUES IN (%L)', tablename, queue_name);
    END;
    $$
    LANGUAGE plpgsql;
  `
}

// delete_queue drops a queue's own table or deletes its rows from the shared one, then deletes the
// queue row. Schedules and subscriptions cascade. Two lines of the body carry trailing spaces in
// pg-boss's source; they are spelled out as separate strings so no editor strips them.
func deleteQueueFunction() string {
	return `
    CREATE FUNCTION ${schema}.delete_queue(queue_name text)
    RETURNS VOID AS
    $$
    DECLARE
      v_table varchar;
      v_partition bool;
    BEGIN
` + "      " + `
      SELECT table_name, partition
      FROM ${schema}.queue
      WHERE name = queue_name
      INTO v_table, v_partition;

      IF v_partition THEN
        EXECUTE format('DROP TABLE IF EXISTS ${schema}.%I', v_table);
      ELSE
        EXECUTE format('DELETE FROM ${schema}.%I WHERE name = %L', v_table, queue_name);
      END IF;
` + "    " + `
      DELETE FROM ${schema}.queue WHERE name = queue_name;
    END;
    $$
    LANGUAGE plpgsql;
  `
}

func insertVersion() string {
	return `INSERT INTO ${schema}.version(version) VALUES (` + strconv.Itoa(Version) + `)`
}

// installStatements returns the install of schema Version as single statements, with the schema
// substituted: pg-boss's create() for the partitioned shape in pg-boss's order, then the SQL API
// functions, then the version row. The caller runs them inside one transaction holding the global
// advisory lock. It fails when no SQL API builder is registered (see RegisterAPIFunctions).
func installStatements(schema string, createSchema bool) ([]string, error) {
	api, err := APIFunctions(schema)
	if err != nil {
		return nil, err
	}
	var stmts []string
	if createSchema {
		stmts = append(stmts, createSchemaSQL())
	}
	stmts = append(stmts,
		createEnumJobState(),
		createClockFunction(),

		createTableVersion(),
		createTableQueue(),
		createTableSchedule(),
		createTableSubscription(),
		createTableBam(),

		jobTableFormatFunction(),
		jobTableRunFunction(),
		jobTableRunAsyncFunction(),

		createTableJob(),
		createPrimaryKeyJob(),
	)
	stmts = append(stmts, createTableJobCommon()...)
	stmts = append(stmts,
		createTableWarning(),
		createIndexWarning(),

		createTableQueueStats(),
		createIndexQueueStats(),
		ensureQueueStatsPartitions(SQLLiteral(Resolve(schema))),

		createTableJobDependency(),
		createIndexJobDependencyParent(),

		createTableInstance(),
		createTableLeader(),

		createQueueFunction(),
		deleteQueueFunction(),
	)
	for i, s := range stmts {
		stmts[i] = strings.ReplaceAll(s, schemaToken, schema)
	}
	stmts = append(stmts, api...)
	return append(stmts, strings.ReplaceAll(insertVersion(), schemaToken, schema)), nil
}

// EnsureQueueStatsPartitions returns the DO block that creates today's and tomorrow's daily
// queue_stats partitions, by the UTC date of job_now(), when they are missing, for the configured
// schema string s, which must have passed ValidateName. The install runs the same block, and the
// supervisor runs it at the start of each pass with Config.PersistQueueStats.
func EnsureQueueStatsPartitions(s string) string {
	return strings.ReplaceAll(ensureQueueStatsPartitions(SQLLiteral(Resolve(s))), schemaToken, s)
}
