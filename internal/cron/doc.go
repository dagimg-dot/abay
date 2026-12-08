// Package cron evaluates cron expressions the way pg-boss 12.41 does, for abay's scheduler.
//
// pg-boss does not fire schedules from a cron library's next(). Every pass evaluates each
// schedule at one instant of database time and asks, per instant, whether the expression matches
// in the schedule's time zone (timekeeper.ts cronMatches). This package reproduces that: parsing
// (Parse, the cron-parser dialect pg-boss accepts), zones (LoadLocation), the per-instant rule
// with pg-boss's DST handling (Schedule.Matches), the occurrence queries built on it (Next, Prev,
// Latest, Between, Due, FirstInMinute), previewSchedule's listing (Preview, Walk), and the pure
// part of a pass (Pass, State, PlanMinute, PlanSecond, MissedOccurrence). MinuteSend and
// MissedRange are the part of a pass that a cron expression and an RRULE share; the timekeeper
// feeds them a rule's occurrences from package rrule. Nothing here touches the database.
//
// # Instants and bounds
//
// Occurrences are whole-second instants, returned as time.Time in UTC. A bound's sub-second part
// only decides which side of it a whole second falls on: (after, upTo] holds the whole seconds w
// with after < w <= upTo.
//
// # Time zones and DST
//
// Fields describe local wall time in the schedule's zone. An instant matches when its local time
// matches, with one exception for clocks going back:
//
//   - A local time the clocks skip never matches, because no instant shows it. `30 2 * * *` in
//     America/New_York sends nothing on 2026-03-08.
//   - When the clocks go back, local times repeat. The first copy is an ordinary instant. An
//     instant in the second copy, [change, change+shift), matches only when its local time matches
//     and the expression keeps the repeated hour: its hour field names all 24 hours, or it names
//     more than one hour and more than one minute (Expression.KeepsRepeatedHour). So on
//     2026-11-01 in New York `30 1 * * *` and `0,30 1 * * *` fire once, `0 * * * *` stays hourly,
//     `*/5 0-3 * * *` keeps running through both copies, and `0,30 1,13 * * *` fires 01:00 and
//     01:30 twice. The rule is the same for half-hour changes (Australia/Lord_Howe) and two-hour
//     changes (Antarctica/Troll).
//
// Preview and Walk alone follow cron-parser's walk instead, which differs on those nights; see
// Preview.
//
// # The pass
//
// A minute-precision pass at database time now sends, per schedule, the latest occurrence in the
// due window (now-60s, now], filed as the first occurrence of its UTC minute, plus under
// `missed: once` the latest occurrence of a gap. A second-precision schedule sends every occurrence
// after its cursor. The database side (the cron claim, reading rows, the compare-and-set send
// statement on schedule.sent_on) belongs to the timekeeper; PlanMinute and PlanSecond say what to
// hand that statement.
package cron
