// Package abay is a PostgreSQL job queue for Go. Its design and SQL are derived from pg-boss
// (Node.js, MIT; see NOTICE), but abay is a standalone Go project: it owns its schema and does not
// interoperate with pg-boss.
//
// Queues are rows in a queue table and jobs are rows in a job table, in one PostgreSQL schema
// ("abay" by default, Config.Schema); there is no broker and no leader.
//
// Create a Client with New, Start it, create queues, and Stop it when done:
//
//	abayClient, err := abay.New(abay.Config{ConnString: "postgres://localhost/app"})
//	if err != nil { ... }
//	if err := abayClient.Start(ctx); err != nil { ... }
//	defer abayClient.Stop(context.Background())
//
//	err = abayClient.CreateQueue(ctx, "email", abay.QueueOptions{RetryLimit: abay.Ptr(5)})
//	id, err := abayClient.Send(ctx, "email", payload, abay.SendOptions{})
//
// Stop gives running handlers Config.StopTimeout to finish, then fails their jobs so they are
// retried, cancels their contexts and waits at most StopHandlerWait more for them to return; a
// handler still running then is reported as a *HandlersRunningError and left behind. On a shutdown
// signal, call Stop with a fresh context with a deadline, not the signal's context: a context that
// is already done makes Stop skip the grace period.
//
// # Schema versions
//
// abay numbers its own schema versions (SchemaVersion). Start installs the schema when it is
// missing and upgrades an older abay schema step by step under an advisory lock, unless
// Config.Migrate is false, in which case it only checks (ErrSchemaNotInstalled, ErrSchemaTooOld).
// A schema newer than the release, including any schema created by pg-boss, is refused with
// ErrSchemaTooNew.
//
// # Supervision
//
// The supervisor counts each queue's jobs into its row, fails active jobs that ran past their
// ExpireIn or missed their heartbeat, so they are retried while they have retries left, and deletes
// jobs past their retention. Client.GetQueueStats and Client.GetQueue read the counts. With
// Config.PersistQueueStats, each count also measures the queue's throughput and records a snapshot,
// and Client.GetQueueStats reads that history, raw or downsampled. Config.OnWarning hears about a
// large backlog, a paused queue that holds jobs, and vacuum that
// cannot keep up with the job tables. It runs every Config.SuperviseInterval in every started
// client unless Config.Supervise is false, and Client.Supervise runs a pass on demand. Every
// instance on a schema may run it: per-queue claims in the database decide which instance does
// each interval's work, so no job is failed or deleted twice. A job whose worker died, hung or lost
// its connection is run again by another worker, and so may also be one that did finish its work
// but could not record it: a job can run more than once, and handlers must be safe to repeat.
//
// # Instances
//
// Each started client keeps a row in the schema's instance registry unless
// Config.RegisterInstance is false: written at Start, refreshed every Config.InstanceHeartbeat
// with its pool, workers and Go runtime figures, and marked stopped by Stop. Client.GetInstances
// lists every instance on the schema, and Instance.Live tells a running one from one that stopped
// or went quiet after a crash. Client.InstanceID is this client's id; on a pool abay opens, its
// connections carry it in application_name as "abay:" and the id's first 8 characters.
//
// # Warnings
//
// Config.OnWarning receives every warning, as a Warning with one of the Warning* types. With
// Config.PersistWarnings, the warnings are also written to the schema's warning table, which
// Client.GetWarnings reads newest first, and each supervise pass deletes the rows older than
// Config.WarningRetentionDays.
//
// # Scheduling
//
// Schedule stores a cron schedule that sends a job to a queue at each occurrence of a 5- or
// 6-field cron expression, read in a time zone, at minute or second precision; Unschedule and
// GetSchedules remove and list schedules, and DeleteQueue removes a queue's schedules with it. A
// schedule can be stored in a caller's transaction (ScheduleOptions.DB), and its jobs take the same
// options Send takes (ScheduleOptions.Job).
//
// Every started client with Config.Schedule (the default) takes part: every
// Config.CronMonitorInterval each instance tries one claim in the database, and the winner sends
// what is due for the whole deployment and holds a lease until the next claim. Each occurrence is
// sent at most once, because the statement that inserts its jobs also moves the schedule's cursor by
// compare-and-set. A client with Config.Schedule off can still store and list schedules. Storing,
// changing or removing a schedule sends a NOTIFY, so the lease holder reads its schedules again at
// once rather than at its next claim.
//
// # Interval schedules
//
//	err := abayClient.ScheduleEvery(ctx, "dispatch.tick", 250*time.Millisecond, data, abay.ScheduleOptions{})
//
// ScheduleEvery sends a job at every multiple of an interval since the Unix epoch, from 100ms
// (MinScheduleEvery) up, ticked by the lease holder on its own timer. Missed ticks are skipped,
// never sent as a backlog. The queue must have Notify set, so workers are woken at once, and should
// have PolicyShort, so a slow tick drops the next job instead of queueing it (PolicyStandard needs
// ScheduleOptions.AllowBacklog).
//
// # Leader
//
//	l, err := abayClient.Leader(ctx, "dispatch", 20*time.Millisecond, func(ctx context.Context) error {
//		return dispatchOnce(ctx)
//	}, abay.LeaderOptions{})
//	defer l.Stop(ctx)
//
// Leader runs a function in process, every interval, on whichever started client holds a named
// lease in the database, with no job rows. The lease lasts LeaderOptions.LeaseTTL (default 5s) and
// is renewed every third of that, so the database sees one write about every 1.7s however short
// the interval. Runs never overlap and skipped ticks are not replayed. A holder that cannot renew
// steps down by its own clock before another instance can take over and cancels the running
// function's context (cause ErrLeaseLost); failover takes up to LeaseTTL, a clean Stop hands over
// within a third of it. The function must still tolerate a rare overlapping run, as with any lease.
//
// Use ScheduleEvery when each tick should be a durable job: retried on failure, visible in the job
// table, handled by whichever worker is free. Use Leader for a loop that re-reads current state
// each time, where a skipped tick is harmless, or for intervals below 100ms.
//
// # Pub/sub
//
//	err := abayClient.Subscribe(ctx, "user.signed-up", "email.welcome", abay.SubscribeOptions{})
//	res, err := abayClient.Publish(ctx, "user.signed-up", signup, abay.SendOptions{})
//
// Subscribe stores that a queue receives a job when an event is published; Unsubscribe and
// GetSubscriptions remove and list subscriptions, and DeleteQueue removes a queue's subscriptions
// with it. Publish sends one job to every subscribed queue in one statement: each queue applies its
// own settings, policy and dead letter queue as Send would, a queue whose policy refuses the job is
// reported in PublishResult.Dropped without affecting the others, and the jobs commit together (in
// a caller's transaction with SendOptions.DB). An event nobody subscribes to creates nothing and is
// not an error.
//
// # Updating and upserting jobs
//
//	res, err := abayClient.Update(ctx, "article", article, abay.UpdateOptions{SingletonKey: "article-42"})
//	up, err := abayClient.Upsert(ctx, "article", article, abay.UpdateOptions{SingletonKey: "article-42"})
//
// Update edits queued (created or retry) jobs in place, selected by UpdateOptions.ID or by
// SingletonKey and Match, and changes only the fields set: the payload is replaced whole when data
// is not nil, and the job's id, state, singleton key and throttle slot never change. A job already
// fetched is not edited. Upsert edits the same way and inserts a job when nothing matched; when that
// insert loses a race to a concurrent Upsert of the same key it edits that job instead, so
// concurrent Upserts of one key agree on one job.
//
// # Flows
//
//	ids, err := abayClient.Flow(ctx, []abay.FlowJob{
//		{Key: "extract", Queue: "extract"},
//		{Key: "load", Queue: "load", DependsOn: []string{"extract"}},
//	}, abay.FlowOptions{})
//
// Flow creates jobs and the dependencies between them in one transaction, each job in its own
// queue with its own options, and returns their ids by Key. A job names its parents by key in
// DependsOn, or as existing jobs in DependsOnJobs. A job with parents is created blocked, and no
// fetch takes it until every parent has completed. Flow rejects an unknown key, a duplicate key, a
// cycle or a missing parent with ErrInvalidArgument, and creates nothing when a queue refuses a
// job (ErrFlowRefused).
//
// The flow resolver releases the children of completed parents. A completion on abay's own pool
// starts a pass in this process at once, and the complete statement sends a NOTIFY that starts one
// in every other listening process, so a child usually starts within milliseconds. Every
// Config.FlowInterval one instance wins a claim and runs a pass over every queue, the backstop for
// a lost notification; a reconnect of the LISTEN connection also runs a pass over every queue. Config.ResolveFlows turns the resolver off in a process, and ResolveFlow
// runs a pass on demand. A parent that fails for good or is cancelled never releases its children,
// as in pg-boss. GetDependencies and GetDependents read the graph.
//
// # Sending jobs from SQL
//
// Every schema has functions that create jobs with the same statements Send, Insert, Publish and
// Upsert run, so a trigger, a pg_cron entry, psql or a service in another language can enqueue in
// its own transaction. Use them rather than inserting into the job table: they copy the queue's policy
// onto the job, inherit the queue's settings, compute throttle slots, skip a job a policy refuses
// instead of failing the transaction, and send NOTIFY on a notify queue.
//
//	abay.send(queue text, data jsonb DEFAULT NULL, options jsonb DEFAULT NULL) RETURNS uuid
//	abay.send_batch(queue text, jobs jsonb) RETURNS SETOF uuid
//	abay.publish(event text, data jsonb DEFAULT NULL, options jsonb DEFAULT NULL) RETURNS TABLE (queue text, id uuid)
//	abay.upsert(queue text, data jsonb DEFAULT NULL, options jsonb DEFAULT NULL) RETURNS TABLE (id uuid, inserted boolean)
//
// send returns the new job's id, or NULL when the queue's policy, a throttle slot or an existing id
// refused the job, which is when Send returns "". send_batch takes a JSON array of job objects and
// returns the ids it created, which may be fewer than the jobs and are not in their order, as
// Insert returns them. publish sends one job to every queue subscribed to event, as Publish does,
// and returns one row per subscribed queue in name order, with id NULL where that queue refused the
// job; an event nobody subscribes to returns no rows. It returns the queue with each id because the
// id option, when given, is the job's id in every queue. upsert does what Upsert does and returns
// one row per job it edited (inserted false) or the one job it inserted (inserted true); several
// rows with match "all", none when nothing matched and the queue refused the insert. The schema name
// is the configured one: myschema.send for Schema "myschema".
//
//	SELECT abay.send('orders.assign', '{"orderId": 42}');
//	SELECT abay.send('orders.assign', '{"orderId": 42}', '{"startAfter": 30, "singletonKey": "42"}');
//	SELECT abay.send_batch('orders.assign', '[{"data": {"orderId": 1}}, {"data": {"orderId": 2}, "priority": 5}]');
//	SELECT queue, id FROM abay.publish('user.signed-up', '{"userId": 7}');
//	SELECT id, inserted FROM abay.upsert('article', '{"articleId": 42}', '{"singletonKey": "article-42"}');
//
// The options object of send and publish, and each job object of send_batch, takes these keys. A
// missing key or a JSON null inherits the queue's setting, then the default, as SendOptions does.
// Durations are whole seconds:
//
//	id                  uuid of the job (SendOptions.ID)
//	priority            integer, higher is fetched first (Priority)
//	startAfter          seconds as a number, an interval such as "5 minutes", or a timestamp such
//	                    as "2026-12-05T10:00:00Z" (StartAfter, StartAt)
//	singletonKey        non-empty string (SingletonKey); required on a key_strict_fifo queue
//	singletonSeconds    throttle slot width, at least 1 (Throttle)
//	groupId, groupTier  concurrency group (Group); groupTier needs groupId
//	deadLetter          name of an existing queue (DeadLetter)
//	retryLimit          at least 0 (RetryLimit)
//	retryDelay          at least 0 (RetryDelay)
//	retryBackoff        true or false (RetryBackoff)
//	retryDelayMax       at least 0, only with retryBackoff true (RetryDelayMax)
//	expireInSeconds     1 to 1209600, 14 days (ExpireIn)
//	retentionSeconds    at least 1 (Retention)
//	deleteAfterSeconds  at least 0; 0 keeps the job forever (DeleteAfter)
//	heartbeatSeconds    at least 10 (Heartbeat)
//
// The options of send and publish also take singletonNextSlot (true or false): with
// singletonSeconds, a job its slot refuses is sent once more into the next slot, deferred to that
// slot's start, as SendDebounced does. Each send_batch job object also takes data, the job's
// payload; send, publish and upsert take the payload as their data argument instead.
//
// upsert takes the keys above but singletonSeconds and singletonNextSlot, since an edit keeps the
// job's throttle slot, plus match ("newest", the default, "oldest" or "all", as UpdateOptions.Match).
// Exactly one of id and singletonKey selects the job; on a key_strict_fifo queue it must be
// singletonKey. A key that is present is changed on an edited job and a missing key leaves it. A
// JSON null leaves it too, except in deadLetter, heartbeatSeconds and retryDelayMax, where it clears
// the value as Update does (DeadLetter Ptr(""), Heartbeat Ptr(0), ClearRetryDelayMax); a JSON null
// in retryDelayMax needs no retryBackoff. On an inserted job a JSON null inherits the queue's
// setting. A groupId without groupTier clears the tier. data NULL keeps an edited job's payload and
// inserts none; JSON null clears it.
//
// Errors raise and abort the statement, and with it the caller's transaction. A queue, or a
// deadLetter queue, that does not exist raises SQLSTATE QB001. An unknown key, a value of the wrong
// type or out of range, a missing required key or a malformed argument raises SQLSTATE 22023
// (invalid_parameter_value) with the key in the message, as does an empty event for publish, or a
// publish without singletonKey to an event a key_strict_fifo queue subscribes to (then no queue
// gets a job), and an upsert with both or neither of id and singletonKey, or match without
// singletonKey. A job a policy or throttle refuses never raises.
//
// The functions are SECURITY INVOKER, so they run with the caller's privileges. This is the minimal
// set a role needs to call send and send_batch, here for schema abay and role app (each grant is
// required, which a test checks):
//
//	GRANT USAGE ON SCHEMA abay TO app;
//	GRANT EXECUTE ON FUNCTION abay.send(text, jsonb, jsonb) TO app;
//	GRANT EXECUTE ON FUNCTION abay.send_batch(text, jsonb) TO app;
//	GRANT EXECUTE ON FUNCTION abay.job_now() TO app;
//	GRANT SELECT ON abay.queue TO app;
//	GRANT INSERT, SELECT (id, start_after) ON abay.job_common TO app;
//
// The EXECUTE grants matter only where EXECUTE was revoked from PUBLIC; PostgreSQL grants it to
// PUBLIC by default. The column SELECT is what the insert's RETURNING reads (start_after only on a
// notify queue), so the role cannot read other jobs' data. job_common holds every queue created
// without Partition. A queue with Partition has its own table, which needs the same INSERT and
// SELECT grant; it is created with the queue, so grant on it after CreateQueue:
//
//	SELECT table_name FROM abay.queue WHERE name = 'orders.assign';
//	GRANT INSERT, SELECT (id, start_after) ON abay.<table_name> TO app;
//
// publish needs the USAGE, job_now and queue grants above and these three. It inserts through the
// parent job table, and PostgreSQL checks only that table's privileges, so it needs no grant per
// partition. The column SELECT is what its RETURNING reads; through the parent it covers those
// three columns of every queue's jobs, never their data:
//
//	GRANT EXECUTE ON FUNCTION abay.publish(text, jsonb, jsonb) TO app;
//	GRANT SELECT ON abay.subscription TO app;
//	GRANT INSERT, SELECT (name, id, start_after) ON abay.job TO app;
//
// upsert needs every grant send needs, on each table it upserts into, and these. Its update reads
// the columns it matches on and keeps and writes the columns it edits, on the queue's own table, so
// a queue with Partition needs the same SELECT and UPDATE on its table. data is written, never read,
// so the role still cannot read other jobs' data; it can change the listed columns of any job of
// that table directly, as UPDATE allows:
//
//	GRANT EXECUTE ON FUNCTION abay.upsert(text, jsonb, jsonb) TO app;
//	GRANT SELECT (name, state, singleton_key, created_on, priority, keep_until, expire_seconds, deletion_seconds, retry_limit, retry_delay, retry_backoff, retry_delay_max, dead_letter, heartbeat_seconds, group_id, group_tier) ON abay.job_common TO app;
//	GRANT UPDATE (data, priority, start_after, keep_until, expire_seconds, deletion_seconds, retry_limit, retry_delay, retry_backoff, retry_delay_max, dead_letter, heartbeat_seconds, group_id, group_tier) ON abay.job_common TO app;
//	GRANT SELECT (name, state, singleton_key, created_on, priority, keep_until, expire_seconds, deletion_seconds, retry_limit, retry_delay, retry_backoff, retry_delay_max, dead_letter, heartbeat_seconds, group_id, group_tier) ON abay.<table_name> TO app;
//	GRANT UPDATE (data, priority, start_after, keep_until, expire_seconds, deletion_seconds, retry_limit, retry_delay, retry_backoff, retry_delay_max, dead_letter, heartbeat_seconds, group_id, group_tier) ON abay.<table_name> TO app;
//
// The functions run in the caller's transaction, so a job sent from a trigger commits or rolls
// back with the row that fired it:
//
//	CREATE FUNCTION app.enqueue_order() RETURNS trigger AS $$
//	BEGIN
//	  PERFORM abay.send('orders.assign', jsonb_build_object('orderId', NEW.id),
//	                    jsonb_build_object('singletonKey', NEW.id::text));
//	  RETURN NEW;
//	END;
//	$$ LANGUAGE plpgsql;
//
//	CREATE TRIGGER enqueue_order AFTER INSERT ON app.orders
//	  FOR EACH ROW EXECUTE FUNCTION app.enqueue_order();
//
// Jobs created this way are ordinary jobs, fetched and settled by Go like any other.
package abay
