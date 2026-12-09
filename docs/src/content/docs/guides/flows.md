---
title: "Flows"
---

`Flow` creates jobs and the dependencies between them in one transaction. A job with parents is created blocked. It runs once every parent has completed.

```go
ids, err := abayClient.Flow(ctx, []abay.FlowJob{
	{Key: "extract-a", Queue: "extract", Data: file{Name: "1.csv"}},
	{Key: "extract-b", Queue: "extract", Data: file{Name: "2.csv"}},
	{Key: "load", Queue: "load", Data: report{Output: "report.csv"}, DependsOn: []string{"extract-a", "extract-b"}},
}, abay.FlowOptions{})
if err != nil {
	return err
}
// ids["load"] is the id of the load job. It waits for both extract jobs.
```

- **Each job as `Insert` would.** Each job names its own queue, payload and options. `Key` names it within the call; `DependsOn` lists the keys of its parents in the call, in any order. The result maps each key to the job's id.
- **Parents that already exist.** `DependsOnJobs` names jobs created earlier, by queue and id. Each must exist. One that has completed, and whose completion was passed on, counts as done. pg-boss takes parents from the same call only; this is an abay addition.
- **Checked before anything is written.** An empty key, a duplicate key, a `DependsOn` key that names no job of the call, a cycle (the error names it), a flow without any dependency, or a parent in `DependsOnJobs` that does not exist: each is `ErrInvalidArgument`. A queue that does not exist is `ErrQueueNotFound`.
- **All or nothing.** A queue that refuses a job (its policy, a throttle slot, or an existing job with the same `ID`) makes `Flow` create nothing. The error wraps `ErrFlowRefused`. With `FlowOptions.DB` the flow commits with your transaction. It runs in a savepoint, so a refused flow leaves your transaction usable.
- **Release.** The flow resolver passes a completed parent on to its children. A child whose last parent completed is unblocked. It can run from then on, or at its own start time if that is later. Completing a parent on abay's own pool starts a pass in this process at once. The complete statement also sends a NOTIFY that starts one in every listening client, so a released child usually starts within milliseconds (see [Latency](/run/latency/)). Every `FlowInterval` (5 seconds by default) one instance wins a claim and runs a pass over every queue. That pass is the backstop for a lost notification. When a client's LISTEN connection reconnects, the client runs a pass over every queue, for the notifications it missed. A starting client runs one too, once its resolver is up, for the notifications that arrived before it. `ResolveFlow` runs a pass now.
- **Parents that do not complete.** A parent that fails for good, is cancelled or is deleted never releases its children, as in pg-boss. They stay blocked until you cancel, delete or complete them (`CompleteOptions.IncludeQueued`). A parent that is retried, resumed or redriven from a dead letter queue releases them once it completes.
- **Blocked jobs.** No fetch or worker takes a blocked job. `Update` and `Upsert` can edit it; it stays blocked. Its retention deadline is set when it is created and does not move at release. A child still blocked at that deadline is deleted by the supervisor, as any queued job would be.
- **Reading the graph.** `GetDependencies` lists a job's parents and `GetDependents` its children, in queue and id order, paged with `Limit` and `After`. The supervisor removes the rows of deleted jobs.
- **Several instances.** Resolver passes are safe on several instances at once: each locks the parents it passes on and skips those another pass holds. Turn the resolver off on some instances with `ResolveFlows: abay.Ptr(false)`.
- **No SQL function.** Flows are created from Go only. `abay.send` and the other functions create single jobs.
