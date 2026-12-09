// Package rrule evaluates RFC 5545 recurrence rules for RRULE schedules. It uses the standard
// library only.
//
// The validation is a port of pg-boss's rrule.ts (pg-boss 12.41.0): IsRule is isRrule, Validate is
// assertRrule, and Rule.CheckSends is assertRruleSends. The error messages are pg-boss's, or
// rrule-temporal's where pg-boss passes rrule-temporal's on. pg-boss evaluates a rule with
// rrule-temporal. abay writes its own evaluator instead, which follows RFC 5545 where pg-boss
// defers to rrule-temporal, and takes pg-boss's test/rruleTest.ts as its specification.
//
// # Input
//
// An expression is either a bare RRULE value (FREQ=DAILY;BYHOUR=9) or iCalendar content lines:
// DTSTART, RRULE, RDATE and EXDATE, one per line, with folded lines unfolded. Property names and
// rule parts are case-insensitive. A rule without DTSTART recurs from midnight on 1970-01-01 in the
// schedule's zone, so every instance agrees on the phase of an INTERVAL. COUNT needs a DTSTART.
//
// # Supported
//
//   - Every FREQ, with INTERVAL, COUNT and UNTIL.
//   - BYSECOND, BYMINUTE, BYHOUR, BYDAY (with ordinals), BYMONTHDAY, BYYEARDAY, BYWEEKNO,
//     BYMONTH and BYSETPOS, with negative values where RFC 5545 allows them.
//   - WKST, which moves weekly periods and week numbers.
//   - DTSTART as a DATE, a floating DATE-TIME, a UTC DATE-TIME or a DATE-TIME with a TZID.
//   - RDATE (DATE, DATE-TIME or PERIOD, which stands for its start) and EXDATE, each with a list of
//     values. RDATE adds occurrences that UNTIL and COUNT do not bound. EXDATE removes any
//     occurrence it names.
//   - RSCALE=GREGORIAN, with SKIP=OMIT or no SKIP.
//   - X- rule parts, which are accepted and ignored, as pg-boss accepts them.
//
// # Daylight saving time
//
//   - A DTSTART, RDATE, EXDATE or floating UNTIL that names a local time the clock skips means the
//     instant the same distance past the change (RFC 5545 3.3.5). One the clock names twice means
//     the first of the two instants.
//   - DAILY and coarser rules recur at a local time of day. An occurrence at a skipped time is
//     dropped (RFC 5545 3.3.10), as rrule-temporal and abay's cron schedules do. One at a repeated
//     time happens once, at the first of the two instants.
//   - HOURLY, MINUTELY and SECONDLY rules recur in elapsed time, so a repeated hour holds
//     occurrences in both copies. BYHOUR, BYMINUTE and BYSECOND limit them by local time.
//
// # Not supported
//
//   - RSCALE other than GREGORIAN, and SKIP=BACKWARD or SKIP=FORWARD. They are rejected as
//     unsupported. pg-boss accepts them and rrule-temporal evaluates them.
//   - BYHOUR, BYMINUTE or BYSECOND with a DATE DTSTART, which RFC 5545 forbids. It is rejected
//     (abay addition).
//   - A BYDAY ordinal beyond 53 or a BYSETPOS beyond 366 either way. They can never match and
//     are rejected (abay addition).
//   - A DTSTART that does not match the rule is not an occurrence, as in rrule-temporal. RFC 5545
//     counts it as the first one.
//
// # Bounds
//
// Every query is bounded. A query that examines more than MaxSteps periods, days or candidates
// fails with an error wrapping ErrSearchLimit, unless the rule provably generates nothing: no day
// passes its day filters, its steps never land on a time of day BYHOUR, BYMINUTE and BYSECOND
// allow in any offset of its zone, or every BYSETPOS lies beyond what a period holds. Such a rule
// has no occurrence, and CheckSends proves it before searching. Rule.Next looks 401 years ahead
// and reports a rule with nothing in that span as having no occurrence left, which CheckSends
// turns into ErrSpent. A COUNT rule counts its occurrences from DTSTART once per Rule, under the
// same step bound.
package rrule
