---
title: "Scheduling"
---

Schedules are stored in the database. Every started client with `Config.Schedule` (the default) takes part: every `CronMonitorInterval` (30 seconds by default) each instance tries one claim, and the winner sends what is due for the whole deployment and holds a lease until the next claim. Each occurrence is sent at most once, because the statement that inserts its jobs also moves the schedule's cursor. A schedule you store, change or remove takes effect at once on the instance that holds the lease: the statement that writes it also sends a NOTIFY, and that instance reads its schedules again when it arrives (and right away when the write ran on its own pool). Without LISTEN (`ListenNotify` off on the lease holder), or when the notification is lost, the change takes effect at the next claim, up to `CronMonitorInterval` later. A schedule written in your transaction takes effect when it commits. Cron schedules at the default minute precision are evaluated at each claim, so they are sent up to `CronMonitorInterval` after their minute begins, as before.

## Cron

```go
err := abayClient.Schedule(ctx, "digest", "0 7 * * 1-5", digest{Edition: "morning"}, abay.ScheduleOptions{
	Key:      "weekday-morning", // several schedules per queue; default ""
	TimeZone: "Europe/Berlin",   // IANA zone, default UTC; daylight saving is handled as cron does
	Missed:   abay.MissedOnce,   // default MissedSkip
	Job:      abay.SendOptions{Priority: 5},
})
```

- Expressions have 5 fields (minute hour day-of-month month day-of-week) or 6 with seconds first.
- `Precision: abay.PrecisionSecond` evaluates the schedule every second on the lease holder, so a 6-field expression can fire several times a minute. The default, `PrecisionMinute`, sends at most one job per minute.
- `Missed` decides what happens to occurrences that came due while no instance was scheduling: `MissedSkip` sends nothing for them, `MissedOnce` sends one job for all of them.
- `Unschedule` removes a schedule, `GetSchedules` lists them, and `DeleteQueue` removes a queue's schedules with it.

## RRULE

`Schedule` also takes an RFC 5545 recurrence rule, for calendars cron cannot express. abay tells one from a cron expression as pg-boss does: an iCalendar property at the start of a line, or a `FREQ=` part. `GetSchedules` reports it with `Kind` `abay.ScheduleKindRRule` and the rule in `Cron`.

```go
// 17:00 on the last weekday of every month, New York time.
err := abayClient.Schedule(ctx, "invoices", "FREQ=MONTHLY;BYDAY=MO,TU,WE,TH,FR;BYSETPOS=-1;BYHOUR=17;BYMINUTE=0", nil, abay.ScheduleOptions{
	Key:      "month-end",
	TimeZone: "America/New_York",
})

// The recurrence lines of a calendar entry: weekdays at 09:00 Berlin time from September,
// except Christmas Eve, plus one Sunday.
err = abayClient.Schedule(ctx, "standup", strings.Join([]string{
	"DTSTART;TZID=Europe/Berlin:20260901T090000",
	"RRULE:FREQ=WEEKLY;BYDAY=MO,TU,WE,TH,FR",
	"EXDATE;TZID=Europe/Berlin:20261224T090000",
	"RDATE;TZID=Europe/Berlin:20261227T100000",
}, "\n"), nil, abay.ScheduleOptions{Key: "weekdays", Missed: abay.MissedOnce})
```

- A rule is either the RRULE value on its own or the `DTSTART`, `RRULE`, `RDATE` and `EXDATE` lines of a calendar entry. Every `FREQ`, `INTERVAL`, `COUNT`, `UNTIL`, `WKST` and BYxxx part is supported. `RSCALE` is accepted only as `GREGORIAN`.
- A rule without `DTSTART` recurs from midnight on 1970-01-01 in `TimeZone`, so an `INTERVAL` has the same phase on every instance. `COUNT` needs a `DTSTART` to count from.
- A `DTSTART` with a `TZID` decides the zone the rule is read in. `TimeZone` must still be a valid zone.
- Daylight saving follows RFC 5545. A daily or coarser rule keeps its local time, skips an occurrence whose local time the clocks skip, and sends a repeated local time once, at its first instant. An hourly, minutely or secondly rule counts elapsed time, so it keeps running through both copies of a repeated hour.
- A rule is sent by the minute: one job for each UTC minute that holds an occurrence. `PrecisionSecond` is accepted and changes nothing.
- `Missed` works as for cron: `MissedOnce` sends one job for the latest occurrence of the gap.
- `Schedule` refuses a rule pg-boss refuses, with pg-boss's messages, and a rule with no occurrence left after the database's clock, which would never send a job (`ErrInvalidArgument`). That includes a rule that can never match, such as `FREQ=MINUTELY;INTERVAL=22;BYMINUTE=31` from minute 0, which only reaches even minutes. A search for an occurrence stops after a million steps. A rule whose next occurrence lies further than that, and that abay cannot prove empty, is refused as one whose evaluation gave up. A stored rule that runs out sends nothing more and stays in the table until you remove it.
- abay evaluates the rules itself, with no dependency. Every read is bounded and gives up after a million steps. `Schedule` refuses a rule whose next occurrence takes more than that to find. The pass skips a rule whose due window does, and reports it with `WarningInvalidSchedule`. A catch-up that does is reported the same way, and the occurrences due now are still sent.

## Interval schedules

`ScheduleEvery` sends a job at every multiple of an interval since the Unix epoch, so every instance computes the same instants. The lease holder ticks each interval on its own timer.

```go
err := abayClient.CreateQueue(ctx, "dispatch.tick", abay.QueueOptions{Policy: abay.PolicyShort, Notify: true})
err = abayClient.ScheduleEvery(ctx, "dispatch.tick", 250*time.Millisecond, nil, abay.ScheduleOptions{})
```

- The floor is 100 ms (`abay.MinScheduleEvery`), and the interval must be a whole number of milliseconds. Each tick is one insert and one cursor update.
- The queue must have `Notify` set. Pickup below a second depends on NOTIFY waking workers; polling alone would add up to a polling interval to every tick.
- The queue must not have `PolicyStandard` unless you set `AllowBacklog`. With `PolicyShort`, if handling a tick takes longer than the interval, the next tick is dropped instead of queued behind it.
- Missed ticks are always skipped. After a pause or a handoff of the claim (up to `CronMonitorInterval`), the schedule resumes from the current occurrence and never sends a backlog.

## Previewing a schedule

`PreviewSchedule` lists the next occurrences of a cron expression or an RRULE, as pg-boss's `previewSchedule` does. It stores nothing and reads no database, so it works before `Start`.

```go
upcoming, err := abayClient.PreviewSchedule("0 7 * * 1-5", abay.PreviewScheduleOptions{
	TimeZone: "Europe/Berlin", // default UTC
	Count:    3,               // default 5, at most abay.PreviewScheduleMaxCount (1000)
})

// A stored schedule, from what GetSchedules reports.
s := schedules[0]
upcoming, err = abayClient.PreviewSchedule(s.Cron, abay.PreviewScheduleOptions{TimeZone: s.TimeZone})
```

- Occurrences are strictly after `From`, oldest first, in UTC. Pass the last one back as `From` for the next page.
- `From` defaults to database time as the client's scheduler reads it: this process's clock plus the skew the scheduler measured. Only a client started with `Config.Schedule` measures the skew. On any other client, and before `Start`, the default is this process's clock. Set `From` when the reference point must be exact.
- The expression and zone are checked as `Schedule` checks them, with the same messages (`ErrInvalidArgument`), so anything it lists can be stored. A finite rule lists what is left of it, possibly nothing.
- A walk that would take more than a second returns an error. Ask for fewer and page with `From`.
- The list describes the expression, not the delivery. A minute-precision schedule sends at most one job per UTC minute, at or shortly after its occurrence. A 6-field expression or a rule that names several instants in one minute lists each of them. Cron expressions are listed as pg-boss lists them, which differs from what is sent on the nights the clocks change. In New York, when they go back, a run such as `*/30 0-3 * * *` is listed in the first copy of the repeated hour only, and sent in both. When they go forward, `30 2 * * *` is listed at 03:30, and nothing is sent.
- `PreviewScheduleEvery` lists an interval schedule's ticks: the multiples of the interval since the Unix epoch (abay addition).

## Leader

`Leader` runs a function in process, every interval, on whichever started client holds a named lease. It creates no jobs.

```go
l, err := abayClient.Leader(ctx, "dispatcher", 20*time.Millisecond, func(ctx context.Context) error {
	return dispatchOnce(ctx) // re-read current state and act on it
}, abay.LeaderOptions{})
if err != nil {
	return err
}
defer l.Stop(context.Background())
```

The lease lasts `LeaseTTL` (5 seconds by default) and is renewed every third of that, so the database sees about one write every 1.7 seconds however short the interval. Runs never overlap, and skipped ticks are not replayed. A holder that cannot renew steps down by its own clock before another instance can take over, and cancels the running function's context with cause `abay.ErrLeaseLost`. Failover after a crash takes up to `LeaseTTL`; a clean `Stop` hands over within a third of it. A rare overlapping run on two instances is still possible (for example after a long process pause), so the function must tolerate it. Errors and panics from the function go to `OnError` and do not end leadership.

## Which one to use

| You need | Use |
|---|---|
| Work at fixed wall-clock times (daily, hourly, weekdays at 07:00), in a time zone | `Schedule` (cron) |
| A calendar cron cannot express (the last weekday of the month, every other Tuesday, with exceptions) | `Schedule` (RRULE) |
| A durable job every N seconds or milliseconds, retried on failure and visible in the job table | `ScheduleEvery` |
| An in-process loop on one instance, where a skipped tick is harmless, or an interval below 100 ms | `Leader` |
