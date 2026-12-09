---
title: "Delivery guarantees"
---

abay runs every job at least once: until it is completed, cancelled, deleted, or out of retries. It can run a job more than once, so your handlers must be safe to repeat.

## When a job runs twice

- A worker is killed, or loses its connection, after doing the work but before recording it. The job stays active until its `ExpireIn` passes (or its heartbeat is late, with `Heartbeat` set), the supervisor fails it, and it is retried.
- A handler runs past its timeout. Its job is failed and retried, possibly while the first run is still going if the handler ignores its context.
- The supervisor fails a job whose heartbeat was late although its worker was only slow.

## Make handlers safe to repeat

Check whether the work was already done, use an idempotency key with external services, or make the effect idempotent. A job keeps its `ID` across its retries, so the ID can serve as that key.

Two runs of the same job can overlap in time. abay stops a stale run from settling the job: once a job was failed and claimed again, the old run's `Complete`, `Fail` and `Touch` change nothing. `Work` reports that as `WarningJobNotSettled`, and `Complete` and the other calls that take fetched jobs return an error wrapping `ErrNotSettled`. The stale run's own side effects still happen.

## Stopping cleanly

`Stop` lets running handlers finish, then fails the jobs still held so they are retried at once:

<!-- example: example_ops_test.go stop -->
```go
// On shutdown, call Stop with a fresh context: a signal context is already done,
// and a done context makes Stop fail the running jobs without waiting.
stopCtx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
defer cancel()
err = abayClient.Stop(stopCtx)
var running *abay.HandlersRunningError
if errors.As(err, &running) {
	log.Print(err) // handlers that ignored their context; their jobs were failed and will be retried
} else if err != nil {
	log.Fatal(err)
}
```

1. The scheduler and any `Leader` loops stop first, so this instance creates no more jobs.
2. Workers stop fetching. Running handlers get `Config.StopTimeout` (30 seconds by default) to finish.
3. Jobs still held after that are failed, so they are retried at once rather than after `ExpireIn`. The handlers' contexts are cancelled with cause `abay.ErrShutdown`.
4. `Stop` waits up to `abay.StopHandlerWait` (3 seconds) for those handlers to return. Handlers that ignore their context are left running, and `Stop` returns a `*abay.HandlersRunningError`.
5. `Stop` closes the listener, the supervisor, and the pool if abay opened it. The client can be started again.

## Good to know

- **Use a fresh context for `Stop`.** A context that is already done makes `Stop` skip the grace period. The context from `signal.NotifyContext` is done once the signal arrives, so give `Stop` a new one whose deadline is longer than `StopTimeout` plus `StopHandlerWait`, as the [quick start](/start/quick-start/) does.
- **Container platforms.** Kubernetes kills the process 30 seconds after SIGTERM by default. Keep `StopTimeout` plus `StopHandlerWait` shorter than the platform's grace period: with the defaults (30 + 3 seconds), lower `StopTimeout` or raise the grace period.
- **How long `Stop` takes.** With `context.Background()`, at most `StopTimeout` plus `StopHandlerWait`, plus a few seconds for statements in flight.

Exact `Stop` timings when the database does not answer, and how attempt fencing works: [How it works: delivery guarantees](/run/how-it-works/#delivery-guarantees).
