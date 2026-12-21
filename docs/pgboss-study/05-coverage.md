# 5. Coverage: every public part of pg-boss 12.41.0, and what abay has

Checked on 2026-12-21 against pg-boss's source (`src/index.ts`, `src/types.ts`) and abay's code after v0.3.0. The earlier notes tagged some methods "secondary, port soon" (`getWipData`, `drain`, the bulk deletes), but those never reached the milestones in `docs/DESIGN.md`, and nothing compared the two lists afterwards. This file is that comparison. Update it when abay ports something or moves to a newer pg-boss.

"Same" comes from reading both sides. The side-by-side tests in `compat/` run only part of it: no worker loops and no schedules.

States: **same**, **differs** (present, behaves differently), **missing**, **n/a** (no meaning in Go or on PostgreSQL alone). "Recorded" says whether `docs/DESIGN.md` or the docs site already gave the difference as a decision.

## 1. Bugs found by the check

| What | pg-boss | abay | Shown by |
|---|---|---|---|
| A completion the database rejects | Fails the batch with the error, so it retries under the queue's settings (`manager.ts` `processJobs`) | Fixed after v0.3.0. It reported to `OnError` and left the jobs `active` until `ExpireIn`, 15 minutes by default. `03-api-workers.md` 3.5 item 6 describes pg-boss wrongly here | `TestWorkCompletionRejected` |
| A handler that completes or deletes its own job | Accepted silently; `docs/api/workers.md` shows it | Fixed after v0.3.0, for calls made with the handler's `ctx`. It warned `job_not_settled`, saying the job "expired or was claimed again", which was false | `TestWorkHandlerSettlesItself` |
| Cron day fields that cover the whole range next to a restricted one: `0 0 1-31 * 1`, `0 0 */1 * 1`, `0 0 1 * 0-6` | cron-parser treats a day field as unrestricted only when written `*` or `?`, so these run every day | Treats any full range as `*`: Mondays only, Mondays only, the 1st only. The comment in `internal/cron/parse.go` calls that cron-parser's rule, which is wrong | Reading both sources (cron-parser 5.10.6; pg-boss pins 5.10.7) |

## 2. Methods

| pg-boss | abay | State | Recorded |
|---|---|---|---|
| `constructor` | `New` | same | |
| `start` | `Start`, attempts in `Config.StartAttempts` | same | |
| `stop` | `Stop`. No `close: false` (stop workers, keep sending): every call returns `ErrNotStarted` afterwards. `graceful: false` is a done ctx; `timeout` is `Config.StopTimeout` | differs | no |
| `send`, `sendAfter`, `sendThrottled`, `sendDebounced` | `Send`, `SendAfter`, `SendAt`, `SendThrottled`, `SendDebounced` | same | |
| `insert`, `update`, `upsert`, `flow` | the same names | same | |
| `fetch` | `Fetch`, without `ignoreGroups` | differs | no |
| `work` | `Work`, `WorkJob`. The queue must exist and the client be started. Options: section 3 | differs | in the doc comment |
| `offWork` | `OffWork`; a short ctx is `wait: false` | same | |
| `notifyWorker` | `NotifyWorker` | same | |
| `getWipData` | `WipData`, without the last error's text | same | yes |
| `drain` | none | missing | as a later addition |
| `subscribe`, `unsubscribe`, `getSubscriptions` | the same names | same | |
| `publish` | `Publish`, one atomic statement | differs | yes |
| `complete`, `fail`, `cancel`, `resume`, `retry`, `touch`, `deleteJob` | the same names, and `ByID` forms. Given fetched jobs that are gone they return `ErrNotSettled` | differs | yes |
| `deleteQueuedJobs`, `deleteStoredJobs`, `deleteAllJobs` | none public. The SQL and the batch loop exist (`internal/plans/queue.go`, `queue.go` `deleteInBatches`) | missing | no |
| `redrive`, `previewRedrive` | the same names | same | |
| `getJobById`, `findJobs` | `GetJob`, `FindJobs` | same | |
| `createQueue`, `updateQueue`, `deleteQueue`, `pauseQueue`, `resumeQueue`, `getQueue`, `getQueues`, `getQueueStats` | the same names | same | |
| `getBlockedKeys` | none. abay has `PolicyKeyStrictFIFO` but cannot list the keys a failed job blocks | missing | no |
| `getDependencies`, `getDependents`, `resolveFlow` | the same names | same | |
| `getInstances`, `getWarnings`, `supervise`, `getReindexCommands` | the same names | same | |
| `schedule`, `unschedule`, `getSchedules`, `previewSchedule` | the same names | same | |
| `getSchedule` | `GetSchedules` with `Queue` and `Key` | differs | no |
| `isInstalled`, `schemaVersion` | none public; both exist in `internal/schema` | missing | no |
| `detectSchemaDrift` | `Start` checks the job indexes only | missing | no |
| `isMaintaining`, `isResolvingFlow`, `isCheckingSkew`, `isTimekeeping` | none | missing | no |
| `getDb` | none; pass your own `Config.Pool` | missing | no |
| `getSpy`, `clearSpies` | none | missing | no |
| `isBamWorking`, `getBamStatus`, `getBamEntries` | none; abay has no background migrations | n/a | yes |

## 3. Options

| pg-boss | abay | State | Recorded |
|---|---|---|---|
| Work: `batchSize`, `includeMetadata`, `minPriority`, `maxPriority`, `localConcurrency`, `localGroupConcurrency`, `groupConcurrency`, `pollingIntervalSeconds`, `notifyPollingIntervalSeconds`, `heartbeatRefreshSeconds` | `WorkOptions` | same | |
| Work: `perJobResults` (complete, fail or dead-letter each job of a batch on its own) | none; one error for the whole batch | missing | no |
| Work: `transactional`, `transactionTimeoutSeconds` (the handler's writes and the completion commit together) | none in `Work`. `Fetch` with your own `pgx.Tx` and `Complete` does it, with a loop of your own | missing | no |
| Failing one job for good (`status: 'deadletter'`) | internal only, for payloads that do not decode | missing | as a later addition |
| Work: `burstWhenBatchFull`, `burstWhenReadyExceeds` | none; a worker always fetches again at once after a full batch, so `PollingInterval` does not limit the rate | differs | no |
| Fetch: `ignoreStartAfter` | `FetchOptions` | same | |
| Fetch: `priority`, `orderByCreatedOn` | none; deprecated and ignored in pg-boss | n/a | |
| Constructor: `connectionString`, `max`, `host`, `port`, `user`, `password`, `database`, `ssl`, `options`, `application_name`, `connectionTimeoutMillis` | `ConnString` or `Pool`, with pgx's settings and defaults | differs | in part |
| Constructor: `db` | `Pool`, and `DB` on each call; pgx only | differs | yes |
| Constructor: `schema`, `migrate`, `createSchema`, `allowSchemaCaseVariant`, `supervise`, `schedule` | the same names | same | |
| Constructor: `superviseIntervalSeconds`, `maintenanceIntervalSeconds`, `monitorIntervalSeconds`, `queueCacheIntervalSeconds`, `flowIntervalSeconds`, `cronMonitorIntervalSeconds`, `clockMonitorIntervalSeconds`, `reindex`, `reindexIntervalSeconds`, `monitorVacuum`, `persistWarnings`, `warningRetentionDays`, `persistQueueStats`, `queueStatRetentionDays`, `warningSlowQuerySeconds`, `warningQueueSize`, `registerInstance`, `instanceName`, `instanceHeartbeatSeconds` | the same settings on `Config` | same | |
| Constructor: `useListenNotify`, off by default | `ListenNotify`, on by default | differs | yes |
| Constructor: `notifyHeartbeatIntervalMs`, `notifyHeartbeatTimeoutMs`, `notifyKeepAliveInitialDelayMs` | fixed at pg-boss's defaults | missing | no |
| Constructor: `openTelemetry` | none. The `trace_context` column is there and nothing fills it | missing | listed as "No" in `vs-river.md` |
| Constructor: `clock` | none public | missing | no |
| Constructor: `cronWorkerIntervalSeconds` | none; deprecated and without effect in pg-boss | n/a | |
| Constructor: `backend`, `bamIntervalSeconds`, `debug`, `migrations` | none | n/a | in part |

## 4. Events, warnings and exports

| pg-boss | abay | State | Recorded |
|---|---|---|---|
| `error`, `warning` events | `Config.OnError`, `Config.OnWarning`. An `OpError` does not name the worker | same | |
| `wip` event | call `WipData` on a timer | differs | yes |
| `listening` event | none: `OnWarning` reports that LISTEN was lost, nothing reports that it is back | missing | no |
| `flow` event | none; `ResolveFlow` returns the count of a manual pass | missing | no |
| `stopped` event | `Stop` returning | n/a | |
| `bam` event | none | n/a | yes |
| A database newer than the release | pg-boss warns `schema_newer` and runs; `Start` returns `ErrSchemaTooNew` | differs | yes |
| `transactional_pool_headroom`, `transaction_timeout_probe` warnings | none; they go with `transactional` | missing | no |
| `getConstructionPlans`, `getMigrationPlans`, `getRollbackPlans`, `getUninstallPlans` | none, so with `Migrate: false` there is no way to get the SQL to run | missing | no |
| `getIndexBloatPlans` | `GetReindexCommands` runs the query, but does not print it | differs | no |
| `addBins`, `percentile`, `states`, `policies`, `scheduleKinds`, `scheduleMissedPolicies`, `schedulePrecisions`, `previewScheduleMaxCount` | functions and constants of the package | same | |
| `systemClock`, `TestClock`, `enableClockOverride`, `disableClockOverride`, `CLOCK_OVERRIDE_SETTING` | none public | missing | no |
| ORM adapters (`fromKnex`, `fromKysely`, `fromDrizzle`, `fromPrisma`, `fromPglite`, `fromBunSql`), the command line, the dashboard, the HTTP proxy | none | missing | yes |

## 5. Smaller differences

- Cron: abay refuses expressions of 1 to 4 fields and `H` fields, and accepts some forms cron-parser refuses (`15W`, `LW`, `@DAILY`).
- Time zone names are case-sensitive in abay.
- `SetOutput` stores its value on every job of a batch. pg-boss stores a handler's result only for a batch of one.
- A stored error has no stack, unless the handler panicked.
- Instance figures: no container memory limit or CPU throttling (recorded in `docs/DESIGN.md`).
