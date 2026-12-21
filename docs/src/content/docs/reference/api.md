---
title: "API at a glance"
description: Every method of abay's Client and TypedQueue, grouped by task, with its exact signature.
---

Every method on one page, grouped by task. Each group links to the guide that explains it; [pkg.go.dev](https://pkg.go.dev/github.com/dagimg-dot/abay) has the full documentation of every type.

## Client

```go
func New(cfg Config) (*Client, error)
func (c *Client) Start(ctx context.Context) error
func (c *Client) Stop(ctx context.Context) error
func (c *Client) Schema() string
func (c *Client) InstanceID() string
```

`New` checks the `Config`; `Start` connects, installs or upgrades the schema and starts the background work. See [Configuration](/reference/configuration/).

## Queues

```go
func (c *Client) CreateQueue(ctx context.Context, name string, opts QueueOptions) error
func (c *Client) UpdateQueue(ctx context.Context, name string, opts UpdateQueueOptions) error
func (c *Client) DeleteQueue(ctx context.Context, name string) error
func (c *Client) GetQueue(ctx context.Context, name string) (*Queue, error)
func (c *Client) GetQueues(ctx context.Context, opts GetQueuesOptions) ([]*Queue, error)
func (c *Client) PauseQueue(ctx context.Context, name string) error
func (c *Client) ResumeQueue(ctx context.Context, name string) error
```

See [Queues and policies](/guides/queues-and-policies/).

## Sending

```go
func (c *Client) Send(ctx context.Context, name string, data any, opts SendOptions) (string, error)
func (c *Client) SendAfter(ctx context.Context, name string, data any, delay time.Duration, opts SendOptions) (string, error)
func (c *Client) SendAt(ctx context.Context, name string, data any, at time.Time, opts SendOptions) (string, error)
func (c *Client) SendThrottled(ctx context.Context, name string, data any, period time.Duration, key string, opts SendOptions) (string, error)
func (c *Client) SendDebounced(ctx context.Context, name string, data any, period time.Duration, key string, opts SendOptions) (string, error)
func (c *Client) Insert(ctx context.Context, name string, jobs []JobInsert, opts InsertOptions) ([]string, error)
```

A refused send returns `""` and no error. See [Sending](/guides/sending/).

## Workers

```go
func (c *Client) WorkJob(ctx context.Context, queue string, handler JobHandler, opts WorkOptions) (string, error)
func (c *Client) Work(ctx context.Context, queue string, handler WorkHandler, opts WorkOptions) (string, error)
func (c *Client) OffWork(ctx context.Context, queueOrID string) error
func (c *Client) NotifyWorker(id string)
func (c *Client) WipData() []WipData
func SetOutput(ctx context.Context, output any) error
func JobContext(ctx context.Context, job *Job) context.Context
```

`JobContext` gives one job of a `Work` batch its own context, which a lost claim on that job cancels. `WipData` lists this process's workers from memory; see [Worker health](/run/operations/#worker-health).

See [Workers](/guides/workers/).

## Fetching and settling by hand

```go
func (c *Client) Fetch(ctx context.Context, name string, opts FetchOptions) ([]*Job, error)
func (c *Client) Complete(ctx context.Context, name string, jobs []*Job, output any, opts CompleteOptions) (SettleResult, error)
func (c *Client) Fail(ctx context.Context, name string, jobs []*Job, output any, opts SettleOptions) (SettleResult, error)
func (c *Client) Cancel(ctx context.Context, name string, jobs []*Job, opts SettleOptions) (SettleResult, error)
func (c *Client) Touch(ctx context.Context, name string, jobs []*Job, opts SettleOptions) (SettleResult, error)
func (c *Client) DeleteJob(ctx context.Context, name string, jobs []*Job, opts SettleOptions) (SettleResult, error)
func (c *Client) CompleteByID(ctx context.Context, name string, ids []string, output any, opts CompleteOptions) (SettleResult, error)
func (c *Client) FailByID(ctx context.Context, name string, ids []string, output any, opts SettleOptions) (SettleResult, error)
func (c *Client) CancelByID(ctx context.Context, name string, ids []string, opts SettleOptions) (SettleResult, error)
func (c *Client) TouchByID(ctx context.Context, name string, ids []string, opts SettleOptions) (SettleResult, error)
func (c *Client) DeleteJobByID(ctx context.Context, name string, ids []string, opts SettleOptions) (SettleResult, error)
func (c *Client) Resume(ctx context.Context, name string, ids []string, opts SettleOptions) (SettleResult, error)
func (c *Client) Retry(ctx context.Context, name string, ids []string, opts SettleOptions) (SettleResult, error)
```

The `[]*Job` forms are fenced to the attempt that was fetched: a job that expired or was claimed again is left alone and the call returns `ErrNotSettled`. See [Manual fetch and settle](/guides/manual-fetch/).

## Reading jobs

```go
func (c *Client) GetJob(ctx context.Context, name, id string, opts GetJobOptions) (*Job, error)
func (c *Client) FindJobs(ctx context.Context, name string, opts FindJobsOptions) ([]*Job, error)
```

## Updating jobs

```go
func (c *Client) Update(ctx context.Context, name string, data any, opts UpdateOptions) (UpdateResult, error)
func (c *Client) Upsert(ctx context.Context, name string, data any, opts UpdateOptions) (UpsertResult, error)
```

See [Updating and upserting](/guides/update-and-upsert/).

## Retries and dead letters

```go
func (c *Client) Redrive(ctx context.Context, name string, opts RedriveOptions) (RedriveResult, error)
func (c *Client) PreviewRedrive(ctx context.Context, name string, opts RedriveOptions) (RedrivePreview, error)
```

See [Retries and dead letters](/guides/retries/) and [Redriving dead letter jobs](/guides/redrive/).

## Scheduling

```go
func (c *Client) Schedule(ctx context.Context, queue, cron string, data any, opts ScheduleOptions) error
func (c *Client) ScheduleEvery(ctx context.Context, queue string, every time.Duration, data any, opts ScheduleOptions) error
func (c *Client) Unschedule(ctx context.Context, queue string, opts UnscheduleOptions) error
func (c *Client) GetSchedules(ctx context.Context, opts GetSchedulesOptions) ([]*Schedule, error)
func (c *Client) PreviewSchedule(cron string, opts PreviewScheduleOptions) ([]time.Time, error)
func (c *Client) PreviewScheduleEvery(every time.Duration, opts PreviewScheduleOptions) ([]time.Time, error)
func (c *Client) Leader(ctx context.Context, name string, interval time.Duration, fn func(ctx context.Context) error, opts LeaderOptions) (*Leader, error)
```

See [Scheduling](/guides/scheduling/).

## Pub/sub

```go
func (c *Client) Subscribe(ctx context.Context, event, queue string, opts SubscribeOptions) error
func (c *Client) Unsubscribe(ctx context.Context, event, queue string, opts UnsubscribeOptions) error
func (c *Client) Publish(ctx context.Context, event string, data any, opts SendOptions) (PublishResult, error)
func (c *Client) GetSubscriptions(ctx context.Context, opts GetSubscriptionsOptions) ([]*Subscription, error)
```

See [Pub/sub](/guides/pubsub/).

## Flows

```go
func (c *Client) Flow(ctx context.Context, jobs []FlowJob, opts FlowOptions) (map[string]string, error)
func (c *Client) GetDependencies(ctx context.Context, name, id string, opts DependencyOptions) ([]JobRef, error)
func (c *Client) GetDependents(ctx context.Context, name, id string, opts DependencyOptions) ([]JobRef, error)
func (c *Client) ResolveFlow(ctx context.Context) (int, error)
```

See [Flows](/guides/flows/).

## Operations

```go
func (c *Client) Supervise(ctx context.Context, queues ...string) error
func (c *Client) SuperviseWith(ctx context.Context, opts SuperviseOptions, queues ...string) error
func (c *Client) GetQueueStats(ctx context.Context, name string, opts QueueStatsOptions) ([]QueueStats, error)
func (c *Client) GetInstances(ctx context.Context, opts GetInstancesOptions) ([]Instance, error)
func (c *Client) GetWarnings(ctx context.Context, opts GetWarningsOptions) ([]PersistedWarning, error)
func (c *Client) GetReindexCommands(ctx context.Context, opts ReindexOptions) ([]string, error)
func Percentile(bins []int, p float64) (float64, bool)
func AddBins(a, b []int) []int
```

`Percentile` reads a percentile, such as p95, from a statistics row's `WaitBins` or `RunBins`; `AddBins` adds two of those histograms.

See [Operations](/run/operations/).

## Typed queues

```go
func NewTypedQueue[T any](c *Client, name string) *TypedQueue[T]
func (q *TypedQueue[T]) Send(ctx context.Context, data T, opts SendOptions) (string, error)
func (q *TypedQueue[T]) SendAfter(ctx context.Context, data T, delay time.Duration, opts SendOptions) (string, error)
func (q *TypedQueue[T]) SendAt(ctx context.Context, data T, at time.Time, opts SendOptions) (string, error)
func (q *TypedQueue[T]) SendThrottled(ctx context.Context, data T, period time.Duration, key string, opts SendOptions) (string, error)
func (q *TypedQueue[T]) SendDebounced(ctx context.Context, data T, period time.Duration, key string, opts SendOptions) (string, error)
func (q *TypedQueue[T]) Insert(ctx context.Context, jobs []TypedInsert[T], opts InsertOptions) ([]string, error)
func (q *TypedQueue[T]) WorkJob(ctx context.Context, handler TypedJobHandler[T], opts WorkOptions) (string, error)
func (q *TypedQueue[T]) Work(ctx context.Context, handler TypedWorkHandler[T], opts WorkOptions) (string, error)
func (q *TypedQueue[T]) Fetch(ctx context.Context, opts FetchOptions) ([]*TypedJob[T], error)
func (q *TypedQueue[T]) GetJob(ctx context.Context, id string, opts GetJobOptions) (*TypedJob[T], error)
func (q *TypedQueue[T]) FindJobs(ctx context.Context, opts FindJobsOptions) ([]*TypedJob[T], error)
func (q *TypedQueue[T]) Update(ctx context.Context, data *T, opts UpdateOptions) (UpdateResult, error)
func (q *TypedQueue[T]) Upsert(ctx context.Context, data *T, opts UpdateOptions) (UpsertResult, error)
func (q *TypedQueue[T]) Schedule(ctx context.Context, cron string, data T, opts ScheduleOptions) error
func (q *TypedQueue[T]) ScheduleEvery(ctx context.Context, every time.Duration, data T, opts ScheduleOptions) error
func (q *TypedQueue[T]) FlowJob(key string, data T) FlowJob
func (q *TypedQueue[T]) Name() string
func (q *TypedQueue[T]) Client() *Client
```

See [Typed queues](/guides/typed-queues/).

## Helpers

```go
func Ptr[T any](v T) *T
func IsTransient(err error) bool
```

`Ptr` makes a pointer for an optional setting. `IsTransient` reports whether an error, such as a lost connection or a deadlock, may clear up on its own.
