package cron

import (
	"errors"
	"slices"
	"time"
)

// OccurrenceWindow is how long an occurrence stays due: a pass at database time now sends
// occurrences in (now - OccurrenceWindow, now]. It is also the width of the throttle slot a
// minute-precision job is filed under (MinuteSlot). pg-boss OCCURRENCE_WINDOW_SECONDS.
const OccurrenceWindow = 60 * time.Second

// MissedPolicy is a schedule's `missed` option: what it sends for occurrences that came due while
// no pass ran.
type MissedPolicy string

const (
	// MissedSkip sends nothing for a gap. The default.
	MissedSkip MissedPolicy = "skip"
	// MissedOnce sends one job, for the latest occurrence since the gap opened (the due window
	// included).
	MissedOnce MissedPolicy = "once"
)

// ValidateMissedPolicy is schedule()'s check of the `missed` option. "" stands for an absent or
// null value, which is allowed and means the default.
func ValidateMissedPolicy(v string) error {
	if v == "" || v == string(MissedSkip) || v == string(MissedOnce) {
		return nil
	}
	return errors.New("missed must be one of: skip, once")
}

// ReadMissedPolicy is how a pass reads the `missed` value stored on a schedule row: "once" is
// MissedOnce, and anything else, including "" and values no release recognizes, is MissedSkip.
func ReadMissedPolicy(v string) MissedPolicy {
	if v == string(MissedOnce) {
		return MissedOnce
	}
	return MissedSkip
}

// Precision is a schedule's `precision` option.
type Precision string

const (
	PrecisionMinute Precision = "minute" // the default: at most one job per UTC minute
	PrecisionSecond Precision = "second" // one job per occurrence, evaluated every second
)

// ValidatePrecision is schedule()'s check of the `precision` option. "" stands for an absent or null
// value, which is allowed and means minute.
func ValidatePrecision(v string) error {
	if v == "" || v == string(PrecisionMinute) || v == string(PrecisionSecond) {
		return nil
	}
	return errors.New("precision must be one of: minute, second")
}

// IsSecondCron reports whether a schedule is evaluated every second (PlanSecond) rather than by the
// pass (PlanMinute). pg-boss isSecondCron: the stored precision is exactly "second", the expression
// parses as cron, and its seconds field names anything other than exactly {0} (`@secondly` does,
// `0 * * * * *` and every 5-field expression do not). Call it only for rows of kind 'cron'; a rule is
// always minute precision.
func IsSecondCron(expr string, precision string) bool {
	if precision != string(PrecisionSecond) {
		return false
	}
	e, err := Parse(expr)
	return err == nil && e.NamesNonZeroSecond()
}

// Pass is the clock of one cron pass.
type Pass struct {
	// Now is database time (instance clock plus measured skew), read once for the whole pass.
	Now time.Time
	// LastPass is when any instance last ran a pass: version.cron_on as the winning claim replaced
	// it ("priorCronOn"). The zero Time means none, which also covers a value that cannot be read
	// as an instant; then no schedule has a gap.
	LastPass time.Time
}

// WindowStart is the excluded lower bound of the due window, Now - OccurrenceWindow.
func (p Pass) WindowStart() time.Time { return p.Now.Add(-OccurrenceWindow) }

// GapSince reports a gap no pass covered: LastPass is set and strictly before WindowStart. The gap
// is (LastPass, WindowStart]. A deployment whose passes keep running (every 30s, 46s at worst,
// against a 60s window) never has one.
func (p Pass) GapSince() (time.Time, bool) {
	if p.LastPass.IsZero() || !p.LastPass.Before(p.WindowStart()) {
		return time.Time{}, false
	}
	return p.LastPass, true
}

// State is what a pass knows about one schedule besides its expression and zone.
type State struct {
	// Missed is the policy as read off the row (see ReadMissedPolicy). Any value but MissedOnce is
	// treated as MissedSkip.
	Missed MissedPolicy
	// CreatedOn is schedule.created_on, which bounds a catch-up: nothing from before the row
	// existed is sent. Zero if unknown. Not updated_on, which re-registering on every boot rewrites.
	CreatedOn time.Time
	// Hint is the cursor value this instance's own last successful send statement moved the
	// schedule to (pg-boss cursorHint), or zero. It only saves statements: it is never ahead of
	// schedule.sent_on, and the send statement filters by sent_on itself.
	Hint time.Time
}

// Job is one job a send statement inserts for a schedule.
type Job struct {
	// Occurrence is the instant the statement compares with the cursor it replaced: the job is
	// inserted only when Occurrence > schedule.sent_on (or sent_on is NULL).
	Occurrence time.Time
	// Slot is the UTC minute the occurrence falls in, as MinuteSlot formats it, for a minute
	// precision job (it is what pg-boss's rolling-upgrade bridge files the job under). Empty for a
	// second-precision job.
	Slot string
}

// Send is what one schedule sends in a pass or tick.
type Send struct {
	// Jobs in ascending Occurrence order. Empty only for a second-precision schedule after a gap
	// under MissedSkip, where the statement must still run to move the cursor.
	Jobs []Job
	// Through is the value the statement's compare-and-set moves schedule.sent_on to (only forward:
	// it claims when sent_on IS NULL or sent_on < Through). It is the newest occurrence the jobs
	// cover, or Pass.Now itself (full precision) for a second-precision gap under MissedSkip.
	Through time.Time
}

// MissedRange is the range pg-boss missedOccurrence reads a schedule's catch-up from:
// (max(LastPass, CreatedOn), WindowStart]. False under MissedSkip, without a LastPass, or when the
// range is empty. The latest occurrence in it is the one a schedule under MissedOnce owes a job for.
func MissedRange(p Pass, st State) (after, upTo time.Time, ok bool) {
	if ReadMissedPolicy(string(st.Missed)) != MissedOnce || p.LastPass.IsZero() {
		return time.Time{}, time.Time{}, false
	}
	after = p.LastPass
	if st.CreatedOn.After(after) {
		after = st.CreatedOn
	}
	upTo = p.WindowStart()
	if !after.Before(upTo) {
		return time.Time{}, time.Time{}, false
	}
	return after, upTo, true
}

// MissedOccurrence is pg-boss missedOccurrence for a cron expression: the latest occurrence in
// MissedRange. False when there is no range or it holds no occurrence.
func (s *Schedule) MissedOccurrence(p Pass, st State) (time.Time, bool) {
	after, upTo, ok := MissedRange(p, st)
	if !ok {
		return time.Time{}, false
	}
	return s.Latest(after, upTo)
}

// PlanMinute is pg-boss's minute-precision evaluation of one cron schedule in a pass (cron()
// reading dueOccurrences and missedOccurrence, then minuteSend). False means the pass sends nothing
// for it and runs no statement for it. Due(p.Now) gives at most one due occurrence, since a cron
// expression needs only the latest one in the window. MinuteSend says what is sent.
func (s *Schedule) PlanMinute(p Pass, st State) (Send, bool) {
	var due []time.Time
	if d, ok := s.Due(p.Now); ok {
		due = append(due, d)
	}
	missed, hasMissed := s.MissedOccurrence(p, st)
	send, ok, _ := MinuteSend(p, st, due, missed, hasMissed, func(t time.Time) (time.Time, bool, error) {
		first, ok := s.FirstInMinute(t)
		return first, ok, nil
	})
	return send, ok
}

// MinuteSend is pg-boss minuteSend (timekeeper.ts): what a minute-precision schedule sends in a
// pass, for a cron expression or a rule. due are the occurrences in the due window, oldest first.
// missed is the catch-up occurrence when hasMissed. firstInMinute is the expression's first
// occurrence in the UTC minute holding an instant. False means the pass sends nothing for it and
// runs no statement for it.
//
//   - After a gap under MissedOnce only the latest of all the occurrences is sent.
//   - Nothing when the newest occurrence is at or before st.Hint.
//   - One job per UTC minute holding an occurrence. Its Occurrence is firstInMinute of that minute,
//     so a later occurrence of a minute already sent compares at or before the cursor and inserts
//     nothing, and its Slot is MinuteSlot of the minute. An occurrence stands for its minute when
//     firstInMinute finds none.
//   - Through is the newest occurrence, which can be later than the last job's Occurrence.
//
// An error from firstInMinute is returned, and the pass skips the schedule.
func MinuteSend(p Pass, st State, due []time.Time, missed time.Time, hasMissed bool, firstInMinute func(time.Time) (time.Time, bool, error)) (Send, bool, error) {
	all := slices.Clone(due)
	if hasMissed {
		all = append(all, missed)
	}
	slices.SortFunc(all, func(a, b time.Time) int { return a.Compare(b) })

	sent := all
	if _, gap := p.GapSince(); gap && ReadMissedPolicy(string(st.Missed)) == MissedOnce && len(all) > 0 {
		sent = all[len(all)-1:]
	}
	if len(sent) == 0 {
		return Send{}, false, nil
	}

	through := sent[len(sent)-1]
	if !st.Hint.IsZero() && !through.After(st.Hint) {
		return Send{}, false, nil
	}

	var jobs []Job
	for _, occurrence := range sent {
		slot := MinuteSlot(occurrence)
		if len(jobs) > 0 && jobs[len(jobs)-1].Slot == slot {
			continue
		}
		first, ok, err := firstInMinute(occurrence)
		if err != nil {
			return Send{}, false, err
		}
		if !ok {
			first = occurrence
		}
		jobs = append(jobs, Job{Occurrence: first, Slot: slot})
	}
	return Send{Jobs: jobs, Through: through}, true, nil
}

// PlanSecond is pg-boss secondSend: the evaluation of a schedule for which IsSecondCron is true,
// by the pass (with p.LastPass) and by every per-second tick of the lease holder (with a zero
// p.LastPass, so never a gap). False means it sends nothing and runs no statement for it.
//
//   - No gap: a job for every occurrence in (max(st.Hint, WindowStart), p.Now], each with an empty
//     Slot. Through is the last one. The statement drops the ones at or before sent_on.
//   - Gap under MissedSkip: no jobs, Through = p.Now, true: the statement moves the cursor past the
//     gap and the due window, whose occurrences get no job.
//   - Gap under MissedOnce: one job for the latest occurrence in (max(gap start, st.CreatedOn),
//     p.Now], and Through is that occurrence; false when there is none.
func (s *Schedule) PlanSecond(p Pass, st State) (Send, bool) {
	if since, gap := p.GapSince(); gap {
		if ReadMissedPolicy(string(st.Missed)) != MissedOnce {
			return Send{Through: p.Now}, true
		}
		from := since
		if st.CreatedOn.After(from) {
			from = st.CreatedOn
		}
		latest, ok := s.Latest(from, p.Now)
		if !ok {
			return Send{}, false
		}
		return Send{Jobs: []Job{{Occurrence: latest}}, Through: latest}, true
	}

	after := p.WindowStart()
	if st.Hint.After(after) {
		after = st.Hint
	}
	occurrences := s.Between(after, p.Now)
	if len(occurrences) == 0 {
		return Send{}, false
	}
	jobs := make([]Job, len(occurrences))
	for i, occurrence := range occurrences {
		jobs[i] = Job{Occurrence: occurrence}
	}
	return Send{Jobs: jobs, Through: occurrences[len(occurrences)-1]}, true
}

// MinuteSlot formats the UTC minute containing t as pg-boss's throttleSlot does for a 60-second
// slot: "YYYY-MM-DD HH:MM:00", UTC wall time without a zone, which is how `singleton_on` (a
// timestamp without time zone) holds it.
func MinuteSlot(t time.Time) string {
	return t.UTC().Truncate(time.Minute).Format("2006-01-02 15:04:05")
}
