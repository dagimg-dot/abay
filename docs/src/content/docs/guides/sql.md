---
title: "Creating jobs from SQL"
---

Create jobs from a trigger, `pg_cron`, `psql` or another language, in that client's own transaction, with the functions `send`, `send_batch`, `publish` and `upsert`. This trigger sends a job for each new order:

```sql
CREATE FUNCTION enqueue_order() RETURNS trigger AS $$
BEGIN
  PERFORM abay.send('orders.assign', jsonb_build_object('orderId', NEW.id),
                    jsonb_build_object('singletonKey', NEW.id::text));
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER enqueue_order AFTER INSERT ON orders
  FOR EACH ROW EXECUTE FUNCTION enqueue_order();
```

Any client's `INSERT` fires it. Here a Go program inserts an order, and a Go worker handles the job:

<!-- example: example_sql_test.go sql -->
```go
// The trigger sends an orders.assign job in the same transaction as the row.
_, err = pool.Exec(ctx, `INSERT INTO orders (id, item) VALUES ($1, $2)`, 42, "desk lamp")
if err != nil {
	log.Fatal(err)
}

// A Go worker handles it like any other job.
assigned := make(chan int, 1)
_, err = abayClient.WorkJob(ctx, "orders.assign", func(ctx context.Context, job *abay.Job) error {
	var o orderAssignment
	if err := job.Unmarshal(&o); err != nil {
		return err
	}
	assigned <- o.OrderID
	return nil
}, abay.WorkOptions{})
if err != nil {
	log.Fatal(err)
}
fmt.Println("assigned order", <-assigned)
```

Output:

<!-- output: example_sql_test.go Example_sqlTrigger -->
```text
assigned order 42
```

## What happens

1. The `INSERT` fires `enqueue_order`, which calls `abay.send` with the queue, the payload `{"orderId": 42}` and options.
2. `send` creates the job in the same transaction: the order and its job commit or roll back together.
3. The job takes the queue's settings and policy, as with `Send`.
4. The Go worker fetches it like any other job.

## Good to know

- **Use the functions, not `INSERT`.** Inserting into the job table yourself skips the queue's policy and settings, throttle slots and worker wake-ups.
- **A refused job is not an error.** A job the queue's policy, a throttle slot or an existing id refuses is skipped, and your transaction goes on. Real [errors](#errors) abort it.
- **Schema.** The functions live in the configured schema: `myschema.send` for `Schema: "myschema"`.

## The functions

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

- `send` returns the job's id, or NULL if the job was refused.
- `send_batch` takes a JSON array of job objects and returns the ids it created, in no particular order. Refused jobs have none.
- `publish` works as [`Publish`](/guides/pubsub/) does: one row per subscribed queue, in name order, with `id` NULL where that queue refused the job.
- `upsert` works as [`Upsert`](/guides/update-and-upsert/) does: one row per job it edited (`inserted` false), or one for the job it inserted (`inserted` true).

## Options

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

### Upsert options

- `upsert` takes the keys above except `singletonSeconds` and `singletonNextSlot`.
- Exactly one of `id` and `singletonKey` selects the job; on a `key_strict_fifo` queue it must be `singletonKey`.
- On an edited job, a missing key or a JSON null keeps the value. A JSON null clears `deadLetter`, `heartbeatSeconds` and `retryDelayMax` instead.
- A `groupId` without `groupTier` clears the tier. A NULL `data` keeps an edited job's payload; a JSON `null` clears it.

## Errors

Errors raise and abort the statement, and with it the caller's transaction:

| SQLSTATE | When |
|---|---|
| `QB001` | The queue, or the `deadLetter` queue, does not exist. |
| `22023` (`invalid_parameter_value`) | An invalid argument, such as an unknown key or a value out of range. The message says which. |

## Permissions

The functions run with the caller's privileges (`SECURITY INVOKER`). These are the minimal grants, for schema `abay` and role `app`. The `EXECUTE` grants matter only where `EXECUTE` was revoked from `PUBLIC`.

### send and send_batch

```sql
GRANT USAGE ON SCHEMA abay TO app;
GRANT EXECUTE ON FUNCTION abay.send(text, jsonb, jsonb) TO app;
GRANT EXECUTE ON FUNCTION abay.send_batch(text, jsonb) TO app;
GRANT EXECUTE ON FUNCTION abay.job_now() TO app;
GRANT SELECT ON abay.queue TO app;
GRANT INSERT, SELECT (id, start_after) ON abay.job_common TO app;
```

A queue created with `Partition` has its own table, which needs the same grant after `CreateQueue`:

```sql
SELECT table_name FROM abay.queue WHERE name = 'orders.assign';
GRANT INSERT, SELECT (id, start_after) ON abay.<table_name> TO app;
```

### publish

`publish` needs the `USAGE`, `job_now` and `queue` grants above, and these three, with none per partitioned queue:

```sql
GRANT EXECUTE ON FUNCTION abay.publish(text, jsonb, jsonb) TO app;
GRANT SELECT ON abay.subscription TO app;
GRANT INSERT, SELECT (name, id, start_after) ON abay.job TO app;
```

### upsert

`upsert` needs `send`'s grants and these, on each table it writes to (`job_common`, or a `Partition` queue's own table):

```sql
GRANT EXECUTE ON FUNCTION abay.upsert(text, jsonb, jsonb) TO app;
GRANT SELECT (name, state, singleton_key, created_on, priority, keep_until, expire_seconds, deletion_seconds,
              retry_limit, retry_delay, retry_backoff, retry_delay_max, dead_letter, heartbeat_seconds, group_id, group_tier)
  ON abay.job_common TO app;
GRANT UPDATE (data, priority, start_after, keep_until, expire_seconds, deletion_seconds,
              retry_limit, retry_delay, retry_backoff, retry_delay_max, dead_letter, heartbeat_seconds, group_id, group_tier)
  ON abay.job_common TO app;
```

None of these grants lets the role read other jobs' data, but the last one lets it change those columns of any job directly.

Why use the functions rather than `INSERT`, and why each grant is needed: [How it works: creating jobs from SQL](/run/how-it-works/#creating-jobs-from-sql).
