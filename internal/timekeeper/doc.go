// Package timekeeper is abay's scheduler, the database side of pg-boss 12.41.0's Timekeeper
// (src/timekeeper.ts) over the expression engines in internal/cron and internal/rrule.
//
// # Storage
//
// Store, StoreEvery, Remove, RemoveAll, List and Get read and write the schedule table. A schedule
// is a row keyed (queue, key) holding a recurrence, a payload and the send options of its jobs.
// The row's kind is 'cron', 'rrule' or 'every'. Store decides between 'cron' and 'rrule' once, with
// rrule.IsRule (pg-boss isRrule), and every reader takes the kind from the row. Validation happens
// at write time, so a row the API wrote can always be evaluated.
//
// # The pass
//
// Every instance tries the cron claim, a conditional UPDATE of version.cron_on, every
// CronInterval. The instance whose UPDATE goes through runs a pass for the whole deployment: it
// reads every schedule with its queue, evaluates each at one instant of database time with
// internal/cron (minute precision: the latest occurrence of the 60-second due window, filed as the
// first occurrence of its UTC minute; second precision: every occurrence after the cursor;
// `missed: once` after a gap), and sends what came due with one statement per job table. An RRULE
// schedule is always minute precision, and the pass reads every one of its occurrences in the due
// window rather than only the latest (pg-boss readOccurrences), so two occurrences in different
// minutes of one window each get a job. That
// statement inserts the jobs and moves schedule.sent_on by compare-and-set in the same
// transaction, so an occurrence is created exactly once even when two instances race or the lease
// changes hands. An instance whose claim was refused retries when the row it lost to comes due,
// timed from the age the claim read (pg-boss #914).
//
// # The lease
//
// A won claim is a lease of one CronInterval. While it lasts, the holder evaluates the
// second-precision schedules its pass read on a one-second grid, and the interval schedules
// (kind 'every', DESIGN D8) on their own epoch-aligned grids. No other instance evaluates them
// during the lease; at a handoff the compare-and-set keeps occurrences from being sent twice.
// Interval schedules never send a backlog: a tick sends the current occurrence only.
//
// The statements that store and remove schedules send a NOTIFY (schema.ScheduleNotifyPayload),
// and the root package calls Reload when one arrives or when it wrote on its own pool. The holder
// then reads every schedule again and replaces its caches without a new claim (abay addition;
// pg-boss reads them at the next pass). A holder that loses the hint reads the change at its next
// claim. Reads that replace cache entries are serialized with their swaps (loadMu), so an older
// read never overwrites a newer one; cursor hints are kept, and the send's compare-and-set still
// guards every occurrence.
//
// # Not ported
//
// The rolling-upgrade bridge to pg-boss's send-it queue and the kind relabel of rows written by
// older pg-boss releases (dueOccurrences reading a row the other way when its kind disagrees with
// its expression) are not needed in a Go-only deployment.
//
// # Preview
//
// Preview and PreviewEvery list a schedule's next occurrences without the database, for the root
// package's PreviewSchedule (pg-boss previewSchedule). Timekeeper.Now is the default reference
// point, the database time the pass evaluates against.
package timekeeper
