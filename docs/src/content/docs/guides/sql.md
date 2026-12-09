---
title: "Creating jobs from SQL"
---

Every abay schema has functions that create jobs with the same statements `Send`, `Insert`, `Publish` and `Upsert` run. A trigger, a `pg_cron` entry, `psql`, or a service in another language can use them to enqueue in its own transaction. Use them rather than inserting into the job table: they copy the queue's policy onto the job, inherit the queue's settings, compute throttle slots, skip a job a policy refuses instead of failing the transaction, and send NOTIFY on a notify queue.

```sql
abay.send(queue text, data jsonb DEFAULT NULL, options jsonb DEFAULT NULL) RETURNS uuid
abay.send_batch(queue text, jobs jsonb) RETURNS SETOF uuid
abay.publish(event text, data jsonb DEFAULT NULL, options jsonb DEFAULT NULL) RETURNS TABLE (queue text, id uuid)
abay.upsert(queue text, data jsonb DEFAULT NULL, options jsonb DEFAULT NULL) RETURNS TABLE (id uuid, inserted boolean)
```

```sql
SELECT abay.send('orders.assign', '{"orderId": 42}');
SELECT abay.send('orders.assign', '{"orderId": 42}', '{"startAfter": 30, "singletonKey": "42"}');
SELECT abay.send_batch('orders.assign', '[{"data": {"orderId": 1}}, {"data": {"orderId": 2}, "priority": 5}]');
SELECT queue, id FROM abay.publish('user.signed-up', '{"userId": 7}');
SELECT id, inserted FROM abay.upsert('article.publish', '{"articleId": 42}', '{"singletonKey": "article-42"}');
```

`send` returns the new job's id, or NULL when a policy, a throttle slot or an existing id refused the job. `send_batch` returns the ids it created, which may be fewer than the jobs and are not in their order. `publish` sends one job to every queue subscribed to the event, as [`Publish`](/guides/pubsub/) does, and returns one row per subscribed queue in name order, with `id` NULL where that queue refused the job. An event nobody subscribes to returns no rows. It returns the queue with each id because the `id` option, when given, is the job's id in every queue. `upsert` does what [`Upsert`](/guides/update-and-upsert/) does. It returns one row per job it edited, with `inserted` false, or one row for the job it inserted, with `inserted` true. It returns several rows with `match` `"all"`, and none when nothing matched and the queue refused the insert. The functions live in the configured schema: `myschema.send` for `Schema: "myschema"`.

The options object of `send` and `publish`, and each job object of `send_batch`, take these keys. A missing key or a JSON null inherits the queue's setting, then the default. Durations are whole seconds.

| Key | Value | Go equivalent |
|---|---|---|
| `id` | uuid | `SendOptions.ID` |
| `priority` | integer, higher is fetched first | `Priority` |
| `startAfter` | seconds as a number, an interval such as `"5 minutes"`, or a timestamp such as `"2026-12-05T10:00:00Z"` | `StartAfter`, `StartAt` |
| `singletonKey` | non-empty string; required on a `key_strict_fifo` queue | `SingletonKey` |
| `singletonSeconds` | throttle slot width, at least 1 | `Throttle` |
| `singletonNextSlot` | true or false; `send` and `publish` only | `Debounce` |
| `groupId`, `groupTier` | concurrency group; `groupTier` needs `groupId` | `Group` |
| `deadLetter` | name of an existing queue | `DeadLetter` |
| `retryLimit` | at least 0 | `RetryLimit` |
| `retryDelay` | at least 0 | `RetryDelay` |
| `retryBackoff` | true or false | `RetryBackoff` |
| `retryDelayMax` | at least 0, only with `retryBackoff` true | `RetryDelayMax` |
| `expireInSeconds` | 1 to 1209600 (14 days) | `ExpireIn` |
| `retentionSeconds` | at least 1 | `Retention` |
| `deleteAfterSeconds` | at least 0; 0 keeps the job forever | `DeleteAfter` |
| `heartbeatSeconds` | at least 10 | `Heartbeat` |
| `data` | the payload; `send_batch` job objects only | the `data` argument |
| `match` | `"newest"` (default), `"oldest"` or `"all"`; `upsert` only, with `singletonKey` | `UpdateOptions.Match` |

`upsert` takes these keys except `singletonSeconds` and `singletonNextSlot`, since an edit keeps the job's throttle slot. Exactly one of `id` and `singletonKey` selects the job; on a `key_strict_fifo` queue it must be `singletonKey`. On an edited job a key that is present is changed, and a missing key leaves the value as it is. A JSON null also leaves it, except in `deadLetter`, `heartbeatSeconds` and `retryDelayMax`: there it clears the value, as `Update` clears it with `DeadLetter: abay.Ptr("")`, `Heartbeat: abay.Ptr(time.Duration(0))` and `ClearRetryDelayMax`. A JSON null in `retryDelayMax` needs no `retryBackoff`. On an inserted job a JSON null inherits the queue's setting, as a missing key does. A `groupId` without `groupTier` clears the tier. A NULL `data` keeps an edited job's payload and inserts none; a JSON `null` clears it.

Errors raise and abort the statement, and with it the caller's transaction:

| SQLSTATE | When |
|---|---|
| `QB001` | The queue, or the `deadLetter` queue, does not exist. |
| `22023` (`invalid_parameter_value`) | An unknown key, a value of the wrong type or out of range, a missing required key, or a malformed argument. The message names the key. For `publish` also an empty event, or no `singletonKey` while a `key_strict_fifo` queue is subscribed; then no queue gets a job. For `upsert` also both or neither of `id` and `singletonKey`, or `match` without `singletonKey`. |

A job a policy or throttle refuses never raises.

The functions run in the caller's transaction, so a job sent from a trigger commits or rolls back with the row that fired it:

```sql
CREATE FUNCTION app.enqueue_order() RETURNS trigger AS $$
BEGIN
  PERFORM abay.send('orders.assign', jsonb_build_object('orderId', NEW.id),
                    jsonb_build_object('singletonKey', NEW.id::text));
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER enqueue_order AFTER INSERT ON app.orders
  FOR EACH ROW EXECUTE FUNCTION app.enqueue_order();
```

**Permissions.** The functions are `SECURITY INVOKER`, so they run with the caller's privileges. This is the minimal set a role needs to call `send` and `send_batch`, here for schema `abay` and role `app`. A test revokes each grant in turn and checks that the call then fails.

```sql
GRANT USAGE ON SCHEMA abay TO app;
GRANT EXECUTE ON FUNCTION abay.send(text, jsonb, jsonb) TO app;
GRANT EXECUTE ON FUNCTION abay.send_batch(text, jsonb) TO app;
GRANT EXECUTE ON FUNCTION abay.job_now() TO app;
GRANT SELECT ON abay.queue TO app;
GRANT INSERT, SELECT (id, start_after) ON abay.job_common TO app;
```

The `EXECUTE` grants matter only where `EXECUTE` was revoked from `PUBLIC`; PostgreSQL grants it to `PUBLIC` by default. The column-level `SELECT` is what the insert's `RETURNING` reads, so the role cannot read other jobs' data. `job_common` holds every queue created without `Partition`. A queue with `Partition` has its own table, which needs the same grant after `CreateQueue`:

```sql
SELECT table_name FROM abay.queue WHERE name = 'orders.assign';
GRANT INSERT, SELECT (id, start_after) ON abay.<table_name> TO app;
```

`publish` needs the `USAGE`, `job_now` and `queue` grants above, and these three. It inserts through the parent job table, and PostgreSQL checks privileges only on that table, so `publish` needs no grant per partition. Its column `SELECT` is what its `RETURNING` reads. Through the parent it covers those three columns of every queue's jobs, never their data.

```sql
GRANT EXECUTE ON FUNCTION abay.publish(text, jsonb, jsonb) TO app;
GRANT SELECT ON abay.subscription TO app;
GRANT INSERT, SELECT (name, id, start_after) ON abay.job TO app;
```

`upsert` needs every grant `send` needs, on each table it upserts into, and the three below. Its update reads the columns it matches on and keeps, and writes the columns it edits, on the queue's own table. A queue with `Partition` needs the same `SELECT` and `UPDATE` on its table. `data` is written but never read, so the role still cannot read other jobs' data. It can change the listed columns of any job in that table directly, as `UPDATE` allows.

```sql
GRANT EXECUTE ON FUNCTION abay.upsert(text, jsonb, jsonb) TO app;
GRANT SELECT (name, state, singleton_key, created_on, priority, keep_until, expire_seconds, deletion_seconds,
              retry_limit, retry_delay, retry_backoff, retry_delay_max, dead_letter, heartbeat_seconds, group_id, group_tier)
  ON abay.job_common TO app;
GRANT UPDATE (data, priority, start_after, keep_until, expire_seconds, deletion_seconds,
              retry_limit, retry_delay, retry_backoff, retry_delay_max, dead_letter, heartbeat_seconds, group_id, group_tier)
  ON abay.job_common TO app;
```

Jobs created this way are ordinary jobs, worked by Go workers like any other.
