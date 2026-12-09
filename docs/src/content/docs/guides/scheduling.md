---
title: "Scheduling"
---

Send jobs on a timetable: at cron times, on a calendar rule, or every few milliseconds. Schedules are stored in the database, and each occurrence is sent once, however many instances you run.

<!-- example: example_schedule_test.go cron -->
```go
// 07:00 on weekdays, Berlin time.
err = abayClient.Schedule(ctx, "digest", "0 7 * * 1-5", digest{Edition: "morning"}, abay.ScheduleOptions{
	Key:      "weekday-morning", // a queue can hold several schedules
	TimeZone: "Europe/Berlin",
	Missed:   abay.MissedOnce, // if every instance was down at 07:00, send one job when back
})
if err != nil {
	log.Fatal(err)
}

// The jobs it sends are ordinary jobs.
_, err = abayClient.WorkJob(ctx, "digest", func(ctx context.Context, job *abay.Job) error {
	return sendDigest(ctx, job)
}, abay.WorkOptions{})
if err != nil {
	log.Fatal(err)
}

// When will it run? The next three times after noon on Saturday 28 February 2026.
next, err := abayClient.PreviewSchedule("0 7 * * 1-5", abay.PreviewScheduleOptions{
	TimeZone: "Europe/Berlin",
	From:     time.Date(2026, 2, 28, 12, 0, 0, 0, time.UTC),
	Count:    3,
})
if err != nil {
	log.Fatal(err)
}
berlin, err := time.LoadLocation("Europe/Berlin")
if err != nil {
	log.Fatal(err)
}
for _, t := range next {
	fmt.Println(t.In(berlin).Format("Mon 2006-01-02 15:04 MST"))
}
```

Output:

<!-- output: example_schedule_test.go ExampleClient_Schedule -->
```text
Mon 2026-03-02 07:00 CET
Tue 2026-03-03 07:00 CET
Wed 2026-03-04 07:00 CET
```

## What happens

1. `Schedule` stores the schedule. Calling it again with the same queue and `Key` replaces it.
2. Every started client takes part in scheduling, and one of them at a time sends what is due.
3. At 07:00 Berlin time on each weekday, a `digest` job is sent with `{"edition": "morning"}`, within `CronMonitorInterval` (30 s by default).
4. Your `digest` worker handles it like any other job, with the queue's retries.
5. `PreviewSchedule` lists the next times without storing or sending anything, so you can check an expression before you trust it.

## Good to know

- **Cron syntax.** 5 fields (minute hour day-of-month month day-of-week), or 6 with seconds first. To fire more than once a minute, set `Precision: abay.PrecisionSecond`.
- **Time zones.** `TimeZone` takes an IANA name and defaults to UTC. Daylight saving is handled as cron does.
- **Missed runs.** With the default `MissedSkip`, nothing is sent for times when no instance was running. `MissedOnce` sends one job for all of them.
- **Job options.** `ScheduleOptions.Job` takes the `SendOptions` each job is sent with, such as `Priority`.
- **Managing schedules.** `GetSchedules` lists them, `Unschedule` removes one, and `DeleteQueue` removes a queue's schedules with it. A change usually takes effect at once.

## Calendar rules (RRULE)

For calendars cron cannot express, `Schedule` also takes an RFC 5545 recurrence rule:

<!-- example: example_schedule_test.go rrule -->
```go
// 17:00 on the last weekday of every month, New York time.
err = abayClient.Schedule(ctx, "invoices", "FREQ=MONTHLY;BYDAY=MO,TU,WE,TH,FR;BYSETPOS=-1;BYHOUR=17;BYMINUTE=0", nil, abay.ScheduleOptions{
	Key:      "month-end",
	TimeZone: "America/New_York",
})
if err != nil {
	log.Fatal(err)
}
```

A rule can also be the `DTSTART`, `RRULE`, `RDATE` and `EXDATE` lines of a calendar entry, for exceptions and extra dates. `PreviewSchedule` lists a rule's times the same way. A rule that can never fire is refused.

## Every few milliseconds

`ScheduleEvery` sends a job at every multiple of an interval, down to 100 ms:

<!-- example: example_schedule_test.go every -->
```go
// Notify wakes workers at once; PolicyShort drops a tick instead of queueing it behind a slow one.
err = abayClient.CreateQueue(ctx, "dispatch.tick", abay.QueueOptions{Policy: abay.PolicyShort, Notify: true})
if err != nil {
	log.Fatal(err)
}
if err := abayClient.ScheduleEvery(ctx, "dispatch.tick", 200*time.Millisecond, nil, abay.ScheduleOptions{}); err != nil {
	log.Fatal(err)
}
```

- The queue must have `Notify` set, and a policy other than `PolicyStandard` (or `AllowBacklog`).
- Missed ticks are skipped, never sent as a backlog.

## A loop on one instance

`Leader` runs a function every interval on whichever instance holds a named lease. It sends no jobs:

<!-- example: example_schedule_test.go leader -->
```go
l, err := abayClient.Leader(ctx, "dispatcher", 50*time.Millisecond, func(ctx context.Context) error {
	return dispatch(ctx) // re-read current state and act on it; ctx ends if the lease is lost
}, abay.LeaderOptions{})
if err != nil {
	log.Fatal(err)
}
```

Stop it with `l.Stop`. A rare overlapping run on two instances is possible, so make the function safe to repeat.

## Which one to use

| You need | Use |
|---|---|
| Work at fixed wall-clock times (daily, hourly, weekdays at 07:00), in a time zone | `Schedule` (cron) |
| A calendar cron cannot express (the last weekday of the month, every other Tuesday, with exceptions) | `Schedule` (RRULE) |
| A durable job every N seconds or milliseconds, retried on failure and visible in the job table | `ScheduleEvery` |
| An in-process loop on one instance, where a skipped tick is harmless, or an interval below 100 ms | `Leader` |

How the instances share the work, the full RRULE rules and the Leader lease: [How it works: scheduling](/run/how-it-works/#scheduling).
