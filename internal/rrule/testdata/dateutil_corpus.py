#!/usr/bin/env python3
"""Generate internal/rrule/testdata/dateutil_corpus.json, the golden recurrences abay's RFC 5545
evaluator is checked against in dateutil_test.go. CI reads the JSON and never runs this script.

The occurrences come from python-dateutil (an independent RFC 5545 implementation). To regenerate,
from the repository root, with no network needed once dateutil is installed:

    python3 -m venv /tmp/dateutil-venv
    /tmp/dateutil-venv/bin/pip install python-dateutil==4.0.0
    /tmp/dateutil-venv/bin/python -I internal/rrule/testdata/dateutil_corpus.py \
        --seed 5545 --rules 3000 internal/rrule/testdata/dateutil_corpus.json

The same seed, dateutil version and system time zone data give the same file. Time zones come from
the standard library's zoneinfo, read from the system tzdata as Go's time package reads it.

Each generated rule is random but valid under RFC 5545 3.3.10 (and abay's stricter checks). Its
first occurrences, up to a per-rule N of 20 to 40, are computed by dateutil within a span of years
that depends on FREQ (SPAN_YEARS). A rule is left out of the golden set when it falls in a class
where dateutil departs from RFC 5545 or from abay's documented reading of it; the classes, each with
its reason, are counted in the file's "excluded" map (see EXCLUDED below). A class whose RFC answer
can be derived from dateutil's is corrected instead and kept (NORMALISED). Every rule left in is one
abay must agree with exactly.

Output: one JSON object. "cases" holds one case per line:
    expr  the DTSTART and RRULE lines abay parses
    tz    the schedule zone handed to rrule.New
    from  the DTSTART instant, Unix seconds
    end   the last instant the case covers, Unix seconds: the N-th occurrence when there are N,
          else the end of the span dateutil was run over
    want  the occurrences in [from, end]: the first as Unix seconds, each later one as the seconds
          after the one before it
    empty        present when dateutil raised to say the rule can have no occurrence
    normalised   present when dateutil's answer was corrected, naming the NORMALISED class
"""

import argparse
import datetime as dt
import json
import random
import signal
import sys
import zoneinfo

import dateutil
import dateutil.rrule as du

UTC = dt.timezone.utc

# EXCLUDED: the classes left out of the golden set, with why. dateutil follows RFC 5545 elsewhere,
# so a disagreement outside these classes is a bug in one side to be judged against the RFC.
EXCLUDED = {
    # RFC 5545 3.3.10: "Recurrence rules may generate recurrence instances with ... [a] nonexistent
    # local time ... Such recurrence instances MUST be ignored and MUST NOT be counted as part of
    # the recurrence set." dateutil generates the nonexistent wall time instead, and counts it.
    # A rule that does is normalised rather than left out (see NORMALISED) unless it has
    # BYSETPOS, whose positions count the nonexistent time: that one is left out. Detected when a
    # time of day the rule generates falls in a gap the zone has in the span covered.
    "dst_gap_bysetpos": "a generated local time falls in a daylight saving gap and BYSETPOS counts it: dateutil emits and counts it, RFC 5545 3.3.10 drops it uncounted",
    # The same for a DATE DTSTART, whose occurrences abay starts at the day's first instant.
    "dst_gap_date": "a DATE rule's day starts in a daylight saving gap",
    # dateutil steps HOURLY, MINUTELY and SECONDLY in wall-clock time, so across a change of
    # offset it skips or repeats an hour of occurrences. abay steps them in elapsed time, its
    # documented choice (doc.go, as pg-boss documents its own rules). RFC 5545 3.3.10 speaks only
    # of "an interval of an hour or more" and does not say which, so this is a difference of
    # reading, not a bug on either side. Detected as an offset change within the span covered.
    "elapsed_across_offset_change": "an HOURLY, MINUTELY or SECONDLY rule in a zone that changes offset within the span: dateutil steps wall-clock time",
    # dateutil splits BYDAY into plain weekdays and ordinal ones (rrule.__init__ _byweekday and
    # _bynweekday) and keeps a day only when it passes both (_iter's filter), so BYDAY=4TU,TH
    # yields nothing and BYDAY=1SA,SA,TU only first Saturdays. RFC 5545 3.3.10 makes BYDAY a list
    # of days, each value an alternative ("a COMMA-separated list of days of the week"; an
    # ordinal "indicates the nth occurrence of a specific day"), so the set is their union, as
    # abay reads it.
    "byday_mixed_ordinal": "BYDAY mixes plain weekdays with ordinal ones: dateutil intersects them, RFC 5545 3.3.10 lists alternatives",
    # dateutil's first WEEKLY interval is the part of the week from DTSTART on (iterinfo.wdayset
    # starts at DTSTART's day), so BYSETPOS counts from there. RFC 5545 3.3.10: "BYSETPOS operates
    # on a set of recurrence instances in one interval of the recurrence rule. For example, in a
    # WEEKLY rule, the interval would be one week. A set of recurrence instances starts at the
    # beginning of the interval defined by the FREQ rule part", and a week starts on WKST. The
    # RFC's own example "FREQ=MONTHLY;COUNT=3;BYDAY=TU,WE,TH;BYSETPOS=3" from 1997-09-04 counts
    # the 2nd and 3rd of September, before DTSTART; dateutil does that for MONTHLY, not WEEKLY.
    # Detected as a WEEKLY rule with BYSETPOS whose DTSTART is not on WKST.
    "weekly_bysetpos_first_week": "WEEKLY with BYSETPOS and a DTSTART not on WKST: dateutil counts positions in the first week from DTSTART, RFC 5545 3.3.10 from WKST",
    # dateutil places the days of a week that straddles New Year wrongly: the last week of the
    # previous year is numbered with a formula (iterinfo.rebuild's lnumweeks) that uses the
    # current year's length, so 2039-01-01 (ISO 2038-W52) counts as week 53; and the days of
    # next year's week 1 at the end of a year are found for BYWEEKNO=1 but not for its negative
    # form (the source's "TODO: Check -numweeks for next year"), so BYWEEKNO=-52 misses
    # 2012-12-31 (ISO 2013-W01, a 52-week year). RFC 5545 3.3.10 numbers weeks as ISO 8601 does
    # ("Week number one of the calendar year is the first week that contains at least four (4)
    # days in that calendar year"), with seven-day weeks starting on WKST. Detected as BYWEEKNO
    # holding 52, 53, -52 or -53, the only values either mistake touches.
    "byweekno_year_boundary": "BYWEEKNO holds 52, 53, -52 or -53: dateutil misnumbers weeks that straddle New Year",
    # dateutil runs out of time on a rule (a dense candidate set with sparse matches).
    "dateutil_slow": "dateutil took more than the per-rule time budget",
    # dateutil raised for a reason other than proving the rule empty.
    "dateutil_error": "dateutil raised an error",
}

# NORMALISED: the classes kept after correcting dateutil's answer to RFC 5545's.
NORMALISED = {
    # dateutil is run again without COUNT, the nonexistent wall times are dropped, and COUNT is
    # applied to what is left: the recurrence set RFC 5545 3.3.10 describes.
    "dst_gap": "a generated local time falls in a daylight saving gap: dropped from dateutil's answer and not counted",
}

FREQS = ["YEARLY", "MONTHLY", "WEEKLY", "DAILY", "HOURLY", "MINUTELY", "SECONDLY"]
FREQ_WEIGHTS = [20, 22, 17, 20, 9, 6, 6]
DAYS = ["MO", "TU", "WE", "TH", "FR", "SA", "SU"]

# Zones without daylight saving in the years used, and the first year their offset is fixed.
FIXED_ZONES = {
    "Asia/Tokyo": 1952, "Asia/Kolkata": 1946, "Asia/Kathmandu": 1987, "Africa/Addis_Ababa": 1960,
    "America/Phoenix": 1969, "Asia/Shanghai": 1992, "Pacific/Honolulu": 1948, "Asia/Dubai": 1921,
}
# Zones with daylight saving, used from a year their current rules hold.
DST_ZONES = {
    "America/New_York": 2008, "Europe/Berlin": 1997, "Europe/London": 1997,
    "Australia/Sydney": 2009, "America/Chicago": 2008, "Pacific/Auckland": 2008,
}

# The years past DTSTART each frequency is run over.
SPAN_YEARS = {"YEARLY": 250, "MONTHLY": 60, "WEEKLY": 25, "DAILY": 25, "HOURLY": 3, "MINUTELY": 1, "SECONDLY": 1}

# Seconds of dateutil per rule. Generous, so that no rule of the committed corpus comes near it
# and the output does not depend on the machine's speed: "dateutil_slow" should count 0.
TIME_BUDGET = 30.0


class Slow(Exception):
    pass


def on_alarm(signum, frame):
    raise Slow()


def pick(rng, lo, hi, k, signed=False, neg_share=0.3):
    """k distinct values from lo..hi, some negated when signed."""
    out = set()
    while len(out) < k:
        v = rng.randint(lo, hi)
        if signed and rng.random() < neg_share:
            v = -v
        out.add(v)
    return sorted(out)


def nvals(rng, most=4):
    return rng.choice([1, 1, 1, 2, 2, 3, most])


def gen_rule(rng):
    """One random valid rule: (expr, tz, DTSTART wall time, RRULE value, DTSTART kind, FREQ,
    the zone, the BYxxx values)."""
    freq = rng.choices(FREQS, FREQ_WEIGHTS)[0]
    elapsed = freq in ("HOURLY", "MINUTELY", "SECONDLY")

    r = rng.random()
    if r < 0.66:
        kind = "utc"
    elif r < 0.86:
        kind = "tzid"
    elif r < 0.93:
        kind = "floating"
    else:
        kind = "date" if not elapsed else "utc"

    if kind == "tzid" and rng.random() < 0.5:
        zone = rng.choice(sorted(DST_ZONES))
        y0 = DST_ZONES[zone]
    elif kind in ("tzid", "floating", "date") and rng.random() < 0.8:
        zone = rng.choice(sorted(FIXED_ZONES))
        y0 = max(FIXED_ZONES[zone], 1995)
    else:
        zone = "UTC"
        y0 = 1995
    if kind == "date" and rng.random() < 0.5:
        zone = "UTC"
    year = rng.randint(y0, 2035)
    month = rng.randint(1, 12)
    day = rng.randint(1, 28) if rng.random() < 0.8 else rng.randint(29, 31)
    while True:
        try:
            dt.date(year, month, day)
            break
        except ValueError:
            day -= 1
    if kind == "date":
        hh = mm = ss = 0
    else:
        hh = rng.randint(0, 23)
        mm = rng.choice([0, 0, 0, 15, 30, 45, rng.randint(0, 59)])
        ss = rng.choice([0, 0, 0, 0, rng.randint(0, 59)])
    start = dt.datetime(year, month, day, hh, mm, ss)
    # Some rules in a zone with daylight saving start a few days before one of its changes, at a
    # time of night near it, so the gap and the repeated hour are exercised.
    near_change = False
    if zone in DST_ZONES and kind == "tzid" and rng.random() < 0.8:
        loc = zoneinfo.ZoneInfo(zone)
        y = dt.datetime(year, 1, 1, tzinfo=UTC)
        changes = offset_changes(loc, y, y.replace(year=year + 1))
        # Mostly a fall back: a rule near a spring forward is usually left out as dst_gap.
        backs = [c for c in changes if c[2] < c[1]]
        change = rng.choice(backs if backs and rng.random() < 0.7 else changes)
        # The local hour the clock shows just after the change: the repeated hour after a fall
        # back, the hour after the gap after a spring forward.
        at = change[0].astimezone(loc).replace(tzinfo=None)
        near_hours = [h % 24 for h in (at.hour - 1, at.hour, at.hour + 1)]
        start = dt.datetime(at.year, at.month, at.day, rng.choice([at.hour] + near_hours), rng.choice([0, 0, 30, rng.randint(0, 59)]), 0)
        start -= dt.timedelta(days=rng.choice([0, 1, 2, 3, 6, 7, 14, 30]))
        freq = rng.choice(["DAILY", "DAILY", "WEEKLY", "MONTHLY", "YEARLY", freq])
        elapsed = freq in ("HOURLY", "MINUTELY", "SECONDLY")
        near_change = True

    parts = [("FREQ", freq)]
    if rng.random() < 0.45:
        top = {"YEARLY": 4, "MONTHLY": 18, "WEEKLY": 5, "DAILY": 10, "HOURLY": 30, "MINUTELY": 90, "SECONDLY": 150}[freq]
        if rng.random() < 0.15:
            # Now and then a long one, which strides over many periods the filters reject.
            top = {"YEARLY": 30, "MONTHLY": 60, "WEEKLY": 60, "DAILY": 400, "HOURLY": 500, "MINUTELY": 3000, "SECONDLY": 9000}[freq]
        parts.append(("INTERVAL", str(rng.randint(2, top))))

    # Filters, each where RFC 5545 3.3.10 allows it.
    by = {}
    if rng.random() < (0.5 if freq == "YEARLY" else 0.25):
        by["BYMONTH"] = pick(rng, 1, 12, nvals(rng, 5))
    if freq == "YEARLY" and rng.random() < 0.2:
        vals = set(pick(rng, 1, 53, nvals(rng), signed=True, neg_share=0.25))
        if rng.random() < 0.3:
            vals.add(rng.choice([1, 52, 53, -1, -52, -53]))
        by["BYWEEKNO"] = sorted(vals)
    if freq in ("YEARLY", "HOURLY", "MINUTELY", "SECONDLY") and rng.random() < (0.2 if freq == "YEARLY" else 0.1):
        vals = set(pick(rng, 1, 366, nvals(rng), signed=True))
        if rng.random() < 0.3:
            vals.add(rng.choice([1, 59, 60, 365, 366, -1, -365, -366]))
        by["BYYEARDAY"] = sorted(vals)
    if freq != "WEEKLY" and rng.random() < 0.3:
        vals = set(pick(rng, 1, 31, nvals(rng), signed=True))
        if rng.random() < 0.25:
            vals.add(rng.choice([29, 30, 31, -29, -30, -31]))
        by["BYMONTHDAY"] = sorted(vals)
    if rng.random() < 0.45:
        ordinal_ok = freq in ("MONTHLY", "YEARLY") and "BYWEEKNO" not in by
        toks = set()
        for _ in range(nvals(rng)):
            d = rng.choice(DAYS)
            if ordinal_ok and rng.random() < 0.5:
                if freq == "MONTHLY" or "BYMONTH" in by:
                    n = rng.randint(1, 5)
                else:
                    n = rng.choice([rng.randint(1, 5), rng.randint(1, 53)])
                if rng.random() < 0.35:
                    n = -n
                toks.add(("+" if rng.random() < 0.1 and n > 0 else "") + str(n) + d)
            else:
                toks.add(d)
        by["BYDAY"] = sorted(toks)
    if kind != "date":
        if rng.random() < 0.3:
            by["BYHOUR"] = sorted({start.hour} | {rng.choice(near_hours) for _ in range(nvals(rng, 3) - 1)}) if near_change else pick(rng, 0, 23, nvals(rng))
        if rng.random() < (0.25 if freq != "SECONDLY" else 0.4):
            by["BYMINUTE"] = pick(rng, 0, 59, nvals(rng))
        if rng.random() < (0.15 if freq != "SECONDLY" else 0.4):
            by["BYSECOND"] = pick(rng, 0, 59, nvals(rng, 3))
    if by and rng.random() < 0.25:
        # A period of an HOURLY, MINUTELY or SECONDLY rule holds at most this many candidates. A
        # BYSETPOS beyond them never selects anything, and dateutil walks such an empty SECONDLY
        # rule a second at a time, so they are mostly kept within reach.
        reach = {"HOURLY": len(by.get("BYMINUTE", [0])) * len(by.get("BYSECOND", [0])),
                 "MINUTELY": len(by.get("BYSECOND", [0])), "SECONDLY": 1}.get(freq)
        if reach is not None and (freq == "SECONDLY" or rng.random() < 0.85):
            vals = set(pick(rng, 1, reach, min(reach, nvals(rng, 3)), signed=True, neg_share=0.4))
        else:
            vals = set(pick(rng, 1, 5, nvals(rng, 3), signed=True, neg_share=0.4))
            if rng.random() < 0.15:
                vals.add(rng.choice([7, 10, 31, 53, 100, 366, -7, -31, -366]))
        by["BYSETPOS"] = sorted(vals)
    order = ["BYMONTH", "BYWEEKNO", "BYYEARDAY", "BYMONTHDAY", "BYDAY", "BYHOUR", "BYMINUTE", "BYSECOND", "BYSETPOS"]
    keys = [k for k in order if k in by]
    rng.shuffle(keys)
    for k in keys:
        parts.append((k, ",".join(str(v) for v in by[k])))
    if rng.random() < 0.3:
        parts.append(("WKST", rng.choice(DAYS)))

    # The end: COUNT, UNTIL or neither.
    e = rng.random()
    if e < 0.35:
        parts.append(("COUNT", str(rng.randint(1, 60))))
    elif e < 0.6:
        span = {"YEARLY": 365 * 40, "MONTHLY": 365 * 6, "WEEKLY": 365 * 2, "DAILY": 120,
                "HOURLY": 10, "MINUTELY": 1, "SECONDLY": 0.05}[freq]
        until = start + dt.timedelta(days=rng.uniform(0, span))
        until = until.replace(microsecond=0)
        if rng.random() < 0.3:
            until = until.replace(minute=start.minute, second=start.second)
        if kind == "date":
            text = until.strftime("%Y%m%d")
        elif kind == "floating":
            text = until.strftime("%Y%m%dT%H%M%S")
        else:
            # UTC for a UTC or TZID DTSTART (RFC 5545 3.3.10). For a TZID start, the local time
            # is read as UTC, which only shifts where it falls.
            text = until.strftime("%Y%m%dT%H%M%SZ")
        parts.append(("UNTIL", text))
    head = parts[:1]
    tail = parts[1:]
    rng.shuffle(tail)
    parts = head + tail
    rule_text = ";".join(f"{k}={v}" for k, v in parts)

    if kind == "utc":
        dtstart = "DTSTART:" + start.strftime("%Y%m%dT%H%M%SZ")
        tz = "UTC"
    elif kind == "tzid":
        dtstart = f"DTSTART;TZID={zone}:" + start.strftime("%Y%m%dT%H%M%S")
        tz = "UTC"
    elif kind == "floating":
        dtstart = "DTSTART:" + start.strftime("%Y%m%dT%H%M%S")
        tz = zone
    else:
        dtstart = "DTSTART;VALUE=DATE:" + start.strftime("%Y%m%d")
        tz = zone
    loc = UTC if (kind == "utc" or zone == "UTC") else zoneinfo.ZoneInfo(zone)
    return dtstart + "\nRRULE:" + rule_text, tz, start, rule_text, kind, freq, loc, by


def rule_parts(rule_text):
    return [tuple(p.split("=", 1)) for p in rule_text.split(";")]


def to_utc(wall, loc):
    """The instant a wall time names in loc, the first one when it names two (fold=0)."""
    return wall.replace(tzinfo=loc).astimezone(UTC)


def exists(wall, loc):
    back = to_utc(wall, loc).astimezone(loc).replace(tzinfo=None)
    return back == wall


def offset_changes(loc, lo, hi):
    """The (instant, old offset, new offset) changes of loc in [lo, hi], sampled every 6 hours and
    bisected to the second. No zone used changes twice within 6 hours."""
    if loc is UTC:
        return []
    out = []
    step = dt.timedelta(hours=6)
    t = lo
    prev = t.astimezone(loc).utcoffset()
    while t < hi:
        n = min(t + step, hi)
        off = n.astimezone(loc).utcoffset()
        if off != prev:
            a, b = t, n
            while (b - a) > dt.timedelta(seconds=1):
                m = a + (b - a) / 2
                m = m.replace(microsecond=0)
                if m.astimezone(loc).utcoffset() == prev:
                    a = m
                else:
                    b = m
            out.append((b, prev, off))
            prev = off
        t = n
    return out


def gap_hit(changes, tod):
    """Whether a time of day in tod falls in a gap one of the changes opens."""
    for at, old, new in changes:
        if new <= old:
            continue
        a = (at + old).replace(tzinfo=None)  # the first local time skipped
        b = (at + new).replace(tzinfo=None)  # the first local time after the gap
        day0 = dt.datetime(a.year, a.month, a.day)
        for d in (day0 - dt.timedelta(days=1), day0, day0 + dt.timedelta(days=1)):
            if any(a <= d + t < b for t in tod):
                return True
    return False


def times_of_day(start, by, freq):
    """The local times of day a DAILY or coarser rule generates (RFC 5545 3.3.10 defaults)."""
    hours = by.get("BYHOUR", [start.hour])
    minutes = by.get("BYMINUTE", [start.minute])
    seconds = by.get("BYSECOND", [start.second])
    return [dt.timedelta(hours=h, minutes=m, seconds=s) for h in hours for m in minutes for s in seconds]


def run_dateutil(rule_text, dtstart, last_year, end_wall, n_want, drop_gaps_in=None):
    """dateutil's first n_want occurrences before end_wall, as wall times. With drop_gaps_in, the
    wall times that zone skips are dropped and not counted, COUNT included, as RFC 5545 3.3.10
    has it. Returns (occurrences, empty, excluded reason)."""
    limit = n_want
    if drop_gaps_in is not None:
        parts = rule_parts(rule_text)
        count = dict(parts).get("COUNT")
        if count is not None:
            limit = min(limit, int(count))
        rule_text = ";".join(f"{k}={v}" for k, v in parts if k != "COUNT")
    occ = []
    reason = None
    empty = False
    signal.setitimer(signal.ITIMER_REAL, TIME_BUDGET)
    saved = dt.MAXYEAR
    try:
        rule = du.rrulestr(rule_text, dtstart=dtstart)
        # dateutil stops at datetime.MAXYEAR, which it reads at each step. Lower it so an empty or
        # sparse rule stops at the end of the span instead of walking to the year 9999. It changes
        # no occurrence inside the span.
        dt.MAXYEAR = last_year
        for o in rule:
            if len(occ) >= limit:
                break
            w = o.replace(tzinfo=None)  # the wall time, in the rule's zone
            if w >= end_wall:
                break
            if drop_gaps_in is not None and not exists(w, drop_gaps_in):
                continue
            occ.append(w)
    except Slow:
        reason = "dateutil_slow"
    except ValueError as err:
        if not occ and "empty" in str(err):
            # dateutil proves a BYHOUR, BYMINUTE or BYSECOND set unreachable at the INTERVAL
            # (rrule.__construct_byset and the MINUTELY and SECONDLY steps): the rule has no
            # occurrence at all.
            empty = True
        else:
            reason = "dateutil_error"
    except Exception:
        reason = "dateutil_error"
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        dt.MAXYEAR = saved
    return occ, empty, reason


def compute(rng, expr, tz, start, rule_text, kind, freq, loc, by, n_want):
    """Runs dateutil. Returns (case, None) or (None, excluded reason) or (None, "regenerate")."""
    if kind == "date":
        dtstart = start  # naive midnight; UNTIL is a naive date
    elif kind == "floating":
        dtstart = start
    elif kind == "utc":
        dtstart = start.replace(tzinfo=UTC)
    else:
        dtstart = start.replace(tzinfo=loc)

    # A DTSTART the zone skips is resolved differently by design (RFC 5545 3.3.5); not this
    # corpus's concern.
    if loc is not UTC and not exists(start, loc):
        return None, "regenerate"

    days = by.get("BYDAY", [])
    if any(d[-2:] != d for d in days) and any(d[-2:] == d for d in days):
        return None, "byday_mixed_ordinal"

    if freq == "WEEKLY" and "BYSETPOS" in by:
        wkst = DAYS.index(dict(rule_parts(rule_text)).get("WKST", "MO"))
        if start.weekday() != wkst:
            return None, "weekly_bysetpos_first_week"

    if any(v in (52, 53, -52, -53) for v in by.get("BYWEEKNO", [])):
        return None, "byweekno_year_boundary"

    last_year = min(start.year + SPAN_YEARS[freq], 9998)
    end_wall = dt.datetime(last_year + 1, 1, 1)

    occ, empty, reason = run_dateutil(rule_text, dtstart, last_year, end_wall, n_want)
    if reason:
        return None, reason

    normalised = None
    start_u = to_utc(start, loc)
    complete = len(occ) >= n_want
    if complete:
        end_u = to_utc(occ[-1], loc)
    else:
        end_u = to_utc(end_wall, loc) - dt.timedelta(seconds=1)

    if loc is not UTC:
        changes = offset_changes(loc, start_u - dt.timedelta(days=1), end_u + dt.timedelta(days=1))
        if changes and freq in ("HOURLY", "MINUTELY", "SECONDLY"):
            return None, "elapsed_across_offset_change"
        if changes and kind != "date" and gap_hit(changes, times_of_day(start, by, freq)):
            if "BYSETPOS" in by:
                return None, "dst_gap_bysetpos"
            # Normalise: run dateutil again, dropping the skipped wall times before counting.
            occ, empty, reason = run_dateutil(rule_text, dtstart, last_year, end_wall, n_want, drop_gaps_in=loc)
            if reason:
                return None, reason
            normalised = "dst_gap"
            if len(occ) >= n_want:
                end_u = to_utc(occ[-1], loc)
            else:
                end_u = to_utc(end_wall, loc) - dt.timedelta(seconds=1)
        if changes and kind == "date":
            # A DATE occurrence is a day, which abay starts at the day's first instant when the
            # clocks skip midnight; dateutil names a midnight that does not exist. None of the
            # zones used changes at midnight.
            for at, old, new in changes:
                if new <= old:
                    continue
                a = (at + old).replace(tzinfo=None)
                b = (at + new).replace(tzinfo=None)
                mid = dt.datetime(b.year, b.month, b.day)
                if a <= mid < b:
                    return None, "dst_gap_date"

    want = []
    prev = None
    for w in occ:
        u = int(to_utc(w, loc).timestamp())
        want.append(u if prev is None else u - prev)
        prev = u
    case = {
        "expr": expr,
        "tz": tz,
        "from": int(start_u.timestamp()),
        "end": int(end_u.timestamp()),
        "want": want,
    }
    if empty:
        case["empty"] = True
    if normalised:
        case["normalised"] = normalised
    return case, None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seed", type=int, default=5545)
    ap.add_argument("--rules", type=int, default=3000)
    ap.add_argument("out")
    args = ap.parse_args()

    signal.signal(signal.SIGALRM, on_alarm)
    rng = random.Random(args.seed)
    cases = []
    excluded = {k: 0 for k in EXCLUDED}
    normalised = {k: 0 for k in NORMALISED}
    generated = 0
    while generated < args.rules:
        g = gen_rule(rng)
        n_want = rng.randint(20, 40)
        case, reason = compute(rng, *g, n_want)
        if reason == "regenerate":
            continue
        generated += 1
        if reason:
            excluded[reason] += 1
            continue
        case["id"] = generated
        if "normalised" in case:
            normalised[case["normalised"]] += 1
        cases.append(case)

    with open(args.out, "w") as f:
        f.write("{\n")
        head = {
            "generator": "internal/rrule/testdata/dateutil_corpus.py",
            "dateutil": dateutil.__version__,
            "python": sys.version.split()[0],
            "seed": args.seed,
            "generated": generated,
            "kept": len(cases),
            "excluded": excluded,
            "excluded_reasons": EXCLUDED,
            "normalised": normalised,
            "normalised_reasons": NORMALISED,
        }
        for k, v in head.items():
            f.write(f"{json.dumps(k)}: {json.dumps(v, sort_keys=True)},\n")
        f.write('"cases": [\n')
        for i, c in enumerate(cases):
            line = json.dumps({k: c[k] for k in ("id", "expr", "tz", "from", "end", "want", "empty", "normalised") if k in c},
                              separators=(",", ":"))
            f.write(line + (",\n" if i < len(cases) - 1 else "\n"))
        f.write("]\n}\n")
    print(f"generated {generated}, kept {len(cases)}, excluded {excluded}, normalised {normalised}", file=sys.stderr)


if __name__ == "__main__":
    main()
