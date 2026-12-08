package timekeeper

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dagimg-dot/abay/internal/claimtimer"
	"github.com/dagimg-dot/abay/internal/cron"
	"github.com/dagimg-dot/abay/internal/pgdb"
	"github.com/dagimg-dot/abay/internal/plans"
	"github.com/dagimg-dot/abay/internal/rrule"
	"github.com/dagimg-dot/abay/internal/schema"
)

// sendChunk is how many schedules one send statement covers at most, pg-boss SEND_CHUNK
// (timekeeper.ts:90). It bounds the statement's size and the row locks it holds.
const sendChunk = 500

// row is a schedule as a pass reads it (plans.GetSchedulesForPass).
type row struct {
	name, key, kind, cron, timezone string
	data, options                   *string
	createdOn                       time.Time
	table, policy                   string
	notify                          bool
}

// entry is a schedule cached for a pass or a lease: its row, and what evaluating and sending it
// needs, resolved once (pg-boss CursorSchedule, timekeeper.ts:70-78).
type entry struct {
	id       ref
	row      row
	missed   cron.MissedPolicy
	sched    *cron.Schedule // kind cron
	rule     *rrule.Rule    // kind rrule, always minute precision
	second   bool           // kind cron evaluated every second
	every    time.Duration  // kind every
	job      jobRow         // the job fields every job of the schedule is inserted with
	nextSlot bool
}

// jobRow is one element of the send statement's job recordset: the keys of
// plans.JobRecordsetColumns plus the schedule's own.
type jobRow struct {
	ID                 string          `json:"id,omitempty"`
	Name               string          `json:"name,omitempty"`
	ScheduleKey        string          `json:"scheduleKey"`
	Occurrence         string          `json:"occurrence,omitempty"`
	NextSlot           bool            `json:"nextSlot,omitempty"`
	Data               json.RawMessage `json:"data"`
	Priority           int             `json:"priority"`
	StartAfter         *string         `json:"startAfter,omitempty"`
	SingletonKey       *string         `json:"singletonKey,omitempty"`
	SingletonSeconds   *int            `json:"singletonSeconds,omitempty"`
	SingletonOffset    *int            `json:"singletonOffset,omitempty"`
	GroupID            *string         `json:"groupId,omitempty"`
	GroupTier          *string         `json:"groupTier,omitempty"`
	ExpireInSeconds    *int            `json:"expireInSeconds,omitempty"`
	DeleteAfterSeconds *int            `json:"deleteAfterSeconds,omitempty"`
	RetentionSeconds   *int            `json:"retentionSeconds,omitempty"`
	RetryLimit         *int            `json:"retryLimit,omitempty"`
	RetryDelay         *int            `json:"retryDelay,omitempty"`
	RetryDelayMax      *int            `json:"retryDelayMax,omitempty"`
	RetryBackoff       *bool           `json:"retryBackoff,omitempty"`
	DeadLetter         *string         `json:"deadLetter,omitempty"`
	HeartbeatSeconds   *int            `json:"heartbeatSeconds,omitempty"`
}

// jobFields resolves a schedule's job fields from its data and options as send() would
// (manager.ts scheduledJobFields, 2075-2079).
func jobFields(data *string, o JobOptions) jobRow {
	j := jobRow{
		Priority:           o.Priority,
		RetryLimit:         o.RetryLimit,
		RetryDelay:         o.RetryDelay,
		RetryBackoff:       o.RetryBackoff,
		RetryDelayMax:      o.RetryDelayMax,
		ExpireInSeconds:    o.ExpireInSeconds,
		RetentionSeconds:   o.RetentionSeconds,
		DeleteAfterSeconds: o.DeleteAfterSeconds,
		HeartbeatSeconds:   o.HeartbeatSeconds,
	}
	if data != nil {
		j.Data = json.RawMessage(*data)
	}
	if o.StartAfterSeconds > 0 {
		s := strconv.Itoa(o.StartAfterSeconds)
		j.StartAfter = &s
	}
	if o.SingletonKey != "" {
		k := o.SingletonKey
		j.SingletonKey = &k
	}
	if o.SingletonSeconds > 0 {
		n := o.SingletonSeconds
		j.SingletonSeconds = &n
	}
	if o.Group != nil {
		id, tier := o.Group.ID, o.Group.Tier
		j.GroupID = &id
		if tier != "" {
			j.GroupTier = &tier
		}
	}
	if o.DeadLetter != "" {
		dl := o.DeadLetter
		j.DeadLetter = &dl
	}
	return j
}

// plan is what one schedule sends in a statement (pg-boss CursorSend).
type plan struct {
	e    *entry
	send cron.Send
}

// ---------------------------------------------------------------------------------------------
// The pass (onCron, timekeeper.ts:768-840; cron(), 879-1016)

// onCron tries the cron claim and, when it wins, runs a pass. The claim answers on both outcomes:
// a won claim anchors the next attempt one interval from now, a refused one anchors it for when the
// row it lost to comes due plus a beat, timed from the age the claim read (pg-boss #914).
func (tk *Timekeeper) onCron(ctx context.Context, t *claimtimer.Timer, r *lifetime) error {
	tk.enter()
	defer tk.leave()

	var prior, claimedOn *time.Time
	var elapsed *float64
	var claimed bool
	err := tk.db.QueryRow(ctx, plans.TrySetCronTime(tk.schema), int(tk.interval/time.Second)).Scan(&prior, &elapsed, &claimed, &claimedOn)
	if err != nil {
		return fmt.Errorf("timekeeper: cron claim: %w", err)
	}
	if !claimed {
		var age time.Duration
		if elapsed != nil && *elapsed > 0 {
			age = time.Duration(*elapsed * float64(time.Second))
		}
		t.AnchorLost(age)
		return nil
	}
	t.Anchor()

	// The read, the lease and the cache swap happen under loadMu, so a reload that waits for it
	// sees this lease and reads after this pass did.
	tk.loadMu.Lock()
	rows, err := tk.readRows(ctx, plans.GetSchedulesForPass(tk.schema))
	if err != nil {
		tk.loadMu.Unlock()
		return fmt.Errorf("timekeeper: read schedules: %w", err)
	}

	// The lease runs from the stamp the claim wrote, on this instance's clock
	// (timekeeper.ts:818-822).
	tk.mu.Lock()
	stamp := tk.clock.Now().Add(tk.skew)
	if claimedOn != nil {
		stamp = *claimedOn
	}
	tk.leaseUntil = stamp.Add(-tk.skew).Add(tk.interval)
	tk.mu.Unlock()

	// Armed whatever the pass did after reading, so a failed send does not leave the lease's
	// schedules silent (timekeeper.ts:826-832).
	defer tk.armLease(r)
	var last time.Time
	if prior != nil {
		last = *prior
	}
	todo := tk.plan(last, rows)
	tk.loadMu.Unlock()
	tk.emitPending()
	if len(todo) == 0 || ctx.Err() != nil {
		return nil
	}
	return tk.sendAll(ctx, todo)
}

// reload reads every schedule again and replaces the lease's caches, then arms the ticks of new
// intervals, when this instance holds the lease (abay addition). It sends nothing itself: the ticks
// do. It runs when a NOTIFY or a write on this client says a schedule was stored, changed or
// removed, so the change takes effect at once rather than at the next claim. An instance without
// the lease does nothing; the holder's next pass reads the change anyway.
func (tk *Timekeeper) reload(r *lifetime) {
	tk.enter()
	defer tk.leave()
	tk.loadMu.Lock()
	tk.mu.Lock()
	active := tk.leaseActiveLocked()
	tk.mu.Unlock()
	if !active || r.ctx.Err() != nil {
		tk.loadMu.Unlock()
		return
	}
	rows, err := tk.readRows(r.ctx, plans.GetSchedulesForPass(tk.schema))
	if err != nil {
		tk.loadMu.Unlock()
		if r.ctx.Err() == nil {
			tk.reportError(fmt.Errorf("timekeeper: reload schedules: %w", err))
		}
		return
	}
	broken := map[string]bool{}
	var seconds, everys []*entry
	for _, e := range tk.cache(rows, broken) {
		switch {
		case e.every > 0:
			everys = append(everys, e)
		case e.second:
			seconds = append(seconds, e)
		}
	}
	tk.mu.Lock()
	tk.warned = broken
	tk.secondCache, tk.everyCache = seconds, everys
	tk.mu.Unlock()
	tk.loadMu.Unlock()
	tk.emitPending()
	tk.armLease(r)
}

// readRows runs a schedule read for a pass.
func (tk *Timekeeper) readRows(ctx context.Context, sql string, args ...any) ([]row, error) {
	rows, err := tk.db.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (row, error) {
		var x row
		var updatedOn time.Time
		var lastJob *string
		err := r.Scan(&x.name, &x.key, &x.kind, &x.cron, &x.timezone, &x.data, &x.options, &x.createdOn, &updatedOn, &lastJob, &x.table, &x.policy, &x.notify)
		return x, err
	})
}

// pass evaluates every schedule at one instant of database time and sends what came due.
// lastPass is version.cron_on as the won claim replaced it, zero when no pass ever ran.
func (tk *Timekeeper) pass(ctx context.Context, lastPass time.Time, rows []row) error {
	todo := tk.plan(lastPass, rows)
	tk.emitPending()
	if len(todo) == 0 || ctx.Err() != nil {
		return nil
	}
	return tk.sendAll(ctx, todo)
}

// plan evaluates every schedule at one instant of database time, replaces the lease's caches with
// the second-precision and interval schedules of rows, and returns what came due.
func (tk *Timekeeper) plan(lastPass time.Time, rows []row) []plan {
	p := cron.Pass{Now: tk.dbNow(), LastPass: lastPass.UTC().Truncate(time.Microsecond)}

	broken := map[string]bool{}
	entries := tk.cache(rows, broken)

	var todo []plan
	var seconds, everys []*entry
	for _, e := range entries {
		switch {
		case e.every > 0:
			everys = append(everys, e)
			if pl, ok := tk.planEvery(e, p.Now); ok {
				todo = append(todo, pl)
			}
		case e.second:
			seconds = append(seconds, e)
			if s, ok := e.sched.PlanSecond(p, tk.state(e)); ok {
				todo = append(todo, plan{e, s})
			}
		case e.rule != nil:
			if s, ok := tk.planRule(e, p, broken); ok {
				todo = append(todo, plan{e, s})
			}
		default:
			if s, ok := e.sched.PlanMinute(p, tk.state(e)); ok {
				todo = append(todo, plan{e, s})
			}
		}
	}

	tk.mu.Lock()
	tk.warned = broken
	tk.secondCache, tk.everyCache = seconds, everys
	tk.mu.Unlock()
	return todo
}

// planRule is the minute-precision evaluation of an RRULE schedule in a pass, pg-boss cron()
// (timekeeper.ts:945-990) for kind rrule, with ruleSend's errors reported as invalid_schedule
// warnings: once per definition, like every other unusable row.
func (tk *Timekeeper) planRule(e *entry, p cron.Pass, broken map[string]bool) (cron.Send, bool) {
	send, ok, skip, missedErr := ruleSend(e.rule, p, tk.state(e))
	switch {
	case skip != nil:
		tk.warnRow(e.row, broken, skipped(e.row, skip))
	case missedErr != nil:
		tk.warnRow(e.row, broken, fmt.Sprintf("Warning: schedule for queue %q (key %q) could not be caught up on the gap since the last cron pass: %v", e.row.name, e.row.key, missedErr))
	}
	return send, ok
}

// ruleSend is what an RRULE schedule sends in a pass at p: every occurrence in the due window
// (pg-boss readOccurrences, which reads a rule's whole window where it reads only a cron
// expression's latest occurrence), the latest one in cron.MissedRange under `missed: once`
// (missedOccurrence), then cron.MinuteSend (minuteSend). A due window or a minute that cannot be
// read returns skip, and the schedule sends nothing. A catch-up that cannot be read returns
// missedErr and the due occurrences are still sent, since pg-boss keeps the two reads in separate
// tries so a catch-up failure does not cost the occurrence due now.
func ruleSend(r *rrule.Rule, p cron.Pass, st cron.State) (send cron.Send, ok bool, skip, missedErr error) {
	due, err := r.Between(p.WindowStart(), p.Now)
	if err != nil {
		return cron.Send{}, false, err, nil
	}
	var missed time.Time
	hasMissed := false
	if after, upTo, inGap := cron.MissedRange(p, st); inGap {
		missed, hasMissed, missedErr = r.Latest(after, upTo)
		if missedErr != nil {
			hasMissed = false
		}
	}
	send, ok, err = cron.MinuteSend(p, st, due, missed, hasMissed, r.FirstInMinute)
	if err != nil {
		return cron.Send{}, false, err, missedErr
	}
	return send, ok, nil, missedErr
}

// skipped is the warning for a schedule a pass could not evaluate and skipped (timekeeper.ts:940).
func skipped(x row, err error) string {
	return fmt.Sprintf("Warning: schedule for queue %q (key %q) could not be evaluated and was skipped: %v", x.name, x.key, err)
}

// state is what the cron package needs to know about a schedule besides its expression.
func (tk *Timekeeper) state(e *entry) cron.State {
	tk.mu.Lock()
	hint := tk.hints[e.id]
	tk.mu.Unlock()
	return cron.State{Missed: e.missed, CreatedOn: e.row.createdOn.UTC().Truncate(time.Microsecond), Hint: hint}
}

// planEvery is the send of an interval schedule at database time now: its current occurrence,
// unless this instance already sent it. Missed occurrences are never sent.
func (tk *Timekeeper) planEvery(e *entry, now time.Time) (plan, bool) {
	occ := EveryLatest(now, e.every)
	tk.mu.Lock()
	hint := tk.hints[e.id]
	tk.mu.Unlock()
	if !hint.IsZero() && !occ.After(hint) {
		return plan{}, false
	}
	return plan{e, cron.Send{Jobs: []cron.Job{{Occurrence: occ}}, Through: occ}}, true
}

// cache resolves every row into an entry. A row that cannot be evaluated is reported as an
// invalid_schedule warning once, rather than on every pass, and skipped; its warning key is added
// to broken (timekeeper.ts:912-923, 1046-1074).
func (tk *Timekeeper) cache(rows []row, broken map[string]bool) []*entry {
	out := make([]*entry, 0, len(rows))
	for _, x := range rows {
		e, err := resolve(x)
		if err != nil {
			tk.warnRow(x, broken, skipped(x, err))
			continue
		}
		out = append(out, e)
	}
	return out
}

// resolve builds an entry from a row, or says why the row cannot be evaluated.
func resolve(x row) (*entry, error) {
	e := &entry{id: ref{x.name, x.key}, row: x}
	var so storedOptions
	if x.options != nil {
		if err := json.Unmarshal([]byte(*x.options), &so); err != nil {
			return nil, fmt.Errorf("options cannot be read: %w", err)
		}
	}
	if err := so.JobOptions.validate(); err != nil {
		return nil, err
	}
	if err := schema.ValidateTableName(x.table); err != nil {
		return nil, err
	}
	if x.policy == plans.PolicyKeyStrictFIFO && so.SingletonKey == "" {
		// send() refuses the job up front, where the statement would fail on the CHECK
		// (timekeeper.ts:1060-1061).
		return nil, fmt.Errorf("%s queues require a singletonKey", plans.PolicyKeyStrictFIFO)
	}
	switch x.kind {
	case plans.ScheduleKindCron:
		s, err := cron.New(x.cron, x.timezone)
		if err != nil {
			return nil, err
		}
		e.sched = s
		e.missed = cron.ReadMissedPolicy(so.Missed)
		e.second = cron.IsSecondCron(x.cron, so.Precision)
	case plans.ScheduleKindEvery:
		d, err := ParseEvery(x.cron)
		if err != nil {
			return nil, err
		}
		e.every = d
	case plans.ScheduleKindRRule:
		// rrule.New, not rrule.Validate: a TZID decides the zone, and the pass evaluates a rule
		// whose stored zone is wrong as pg-boss's does, in DTSTART's zone.
		r, err := rrule.New(x.cron, x.timezone)
		if err != nil {
			return nil, err
		}
		e.rule = r
		e.missed = cron.ReadMissedPolicy(so.Missed)
	default:
		return nil, fmt.Errorf("unknown schedule kind %q", x.kind)
	}
	e.job = jobFields(x.data, so.JobOptions)
	e.nextSlot = so.SingletonNextSlot && e.every == 0 && !e.second
	return e, nil
}

// warnRow reports a row that cannot be evaluated with message, once per definition until it is
// repaired.
func (tk *Timekeeper) warnRow(x row, broken map[string]bool, message string) {
	options := ""
	if x.options != nil {
		options = *x.options
	}
	id := strings.Join([]string{x.name, x.key, x.kind, x.cron, x.timezone, options}, "\x00")
	broken[id] = true
	tk.mu.Lock()
	seen := tk.warned[id]
	tk.mu.Unlock()
	if seen {
		return
	}
	// Held until loadMu, which every caller of cache holds, is released.
	tk.deferWarn(WarningInvalidSchedule, message, map[string]any{"queue": x.name, "key": x.key, "cron": x.cron, "timezone": x.timezone})
}

// ---------------------------------------------------------------------------------------------
// Lease ticks

// onSecond files every occurrence of the cached second-precision schedules since this instance
// last sent them, while the lease lasts (timekeeper.ts:660-699).
func (tk *Timekeeper) onSecond(ctx context.Context) {
	tk.enter()
	defer tk.leave()
	tk.mu.Lock()
	cached := slices.Clone(tk.secondCache)
	active := tk.leaseActiveLocked()
	tk.mu.Unlock()
	if !active || len(cached) == 0 || ctx.Err() != nil {
		return
	}
	p := cron.Pass{Now: tk.dbNow()}
	var todo []plan
	for _, e := range cached {
		if s, ok := e.sched.PlanSecond(p, tk.state(e)); ok {
			todo = append(todo, plan{e, s})
		}
	}
	if len(todo) > 0 {
		if err := tk.sendAll(ctx, todo); err != nil && ctx.Err() == nil {
			tk.reportError(err)
		}
	}
}

// onEvery files the current occurrence of the cached interval schedules with interval every.
func (tk *Timekeeper) onEvery(ctx context.Context, every time.Duration) {
	tk.enter()
	defer tk.leave()
	tk.mu.Lock()
	var cached []*entry
	for _, e := range tk.everyCache {
		if e.every == every {
			cached = append(cached, e)
		}
	}
	active := tk.leaseActiveLocked()
	tk.mu.Unlock()
	if !active || len(cached) == 0 || ctx.Err() != nil {
		return
	}
	now := tk.dbNow()
	var todo []plan
	for _, e := range cached {
		if pl, ok := tk.planEvery(e, now); ok {
			todo = append(todo, pl)
		}
	}
	if len(todo) > 0 {
		if err := tk.sendAll(ctx, todo); err != nil && ctx.Err() == nil {
			tk.reportError(err)
		}
	}
}

// ---------------------------------------------------------------------------------------------
// Sending (sendCursors and sendCursorChunk, timekeeper.ts:1177-1363)

// sendAll sends plans with the send statement: one statement per physical job table and chunk of
// sendChunk schedules. A chunk that fails is sent again a schedule at a time, so one bad row costs
// only its own jobs, and that schedule is warned about once until a send of it succeeds. A failed
// send moves no cursor: the next pass or tick sends the same occurrences while they are due.
func (tk *Timekeeper) sendAll(ctx context.Context, all []plan) error {
	byTable := map[string][]plan{}
	var tables []string
	for _, pl := range all {
		t := pl.e.row.table
		if _, ok := byTable[t]; !ok {
			tables = append(tables, t)
		}
		byTable[t] = append(byTable[t], pl)
	}
	slices.Sort(tables)
	for _, t := range tables {
		group := byTable[t]
		for i := 0; i < len(group); i += sendChunk {
			chunk := group[i:min(i+sendChunk, len(group))]
			if err := tk.sendChunk(ctx, t, chunk); err == nil {
				continue
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
			for _, pl := range chunk {
				err := tk.sendChunk(ctx, t, []plan{pl})
				if err == nil || pgdb.SQLState(err) == pgdb.CodeSerialization {
					// A serialization failure is a race another statement won (timekeeper.ts:373-375).
					continue
				}
				if ctx.Err() != nil {
					return ctx.Err()
				}
				tk.warnSend(pl.e, err)
				// Read the row again, so a schedule whose queue was deleted (its table dropped) or
				// re-created with another table leaves the lease's cache now rather than at the next
				// pass. abay addition.
				tk.reread(ctx, []*entry{pl.e})
			}
		}
	}
	return nil
}

// warnSend reports a schedule whose send failed, once until one succeeds.
func (tk *Timekeeper) warnSend(e *entry, err error) {
	tk.mu.Lock()
	seen := tk.sendWarned[e.id]
	tk.sendWarned[e.id] = true
	tk.mu.Unlock()
	if seen {
		return
	}
	tk.warn(WarningInvalidSchedule,
		fmt.Sprintf("Warning: schedule for queue %q (key %q) could not be sent: %v", e.row.name, e.row.key, err),
		map[string]any{"queue": e.row.name, "key": e.row.key, "cron": e.row.cron, "timezone": e.row.timezone})
}

// schedulePayload is one element of the send statement's schedule recordset: the definition as the
// pass read it, and the cursor value to move to.
type schedulePayload struct {
	Name     string          `json:"name"`
	Key      string          `json:"key"`
	Cron     string          `json:"cron"`
	Timezone string          `json:"timezone"`
	Data     json.RawMessage `json:"data"`
	Options  json.RawMessage `json:"options"`
	Through  string          `json:"through"`
}

// rawOrNull returns a JSON column as read, or JSON null.
func rawOrNull(s *string) json.RawMessage {
	if s == nil {
		return json.RawMessage("null")
	}
	return json.RawMessage(*s)
}

// timestamp renders an instant for a timestamptz recordset column: RFC 3339 in UTC, microseconds.
func timestamp(t time.Time) string {
	return t.UTC().Truncate(time.Microsecond).Format(time.RFC3339Nano)
}

// sendChunk runs the send statement for schedules whose jobs all go into one table.
func (tk *Timekeeper) sendChunk(ctx context.Context, table string, unsorted []plan) error {
	// In key order, so two statements at a lease handoff take the schedules' row locks the same way
	// (timekeeper.ts:1201-1202).
	chunk := slices.Clone(unsorted)
	slices.SortFunc(chunk, func(a, b plan) int {
		if c := strings.Compare(a.e.id.name, b.e.id.name); c != 0 {
			return c
		}
		return strings.Compare(a.e.id.key, b.e.id.key)
	})

	type jobOf struct {
		e          *entry
		occurrence time.Time
	}
	jobsOf := map[string]jobOf{}
	var schedules []schedulePayload
	var jobs []jobRow
	var notify []string
	nextSlot := false
	for _, pl := range chunk {
		x := pl.e.row
		schedules = append(schedules, schedulePayload{
			Name: x.name, Key: x.key, Cron: x.cron, Timezone: x.timezone,
			Data: rawOrNull(x.data), Options: rawOrNull(x.options),
			Through: timestamp(pl.send.Through),
		})
		for _, j := range pl.send.Jobs {
			id := newUUID()
			job := pl.e.job
			job.ID, job.Name, job.ScheduleKey, job.Occurrence, job.NextSlot = id, x.name, x.key, timestamp(j.Occurrence), pl.e.nextSlot
			jobs = append(jobs, job)
			jobsOf[id] = jobOf{pl.e, j.Occurrence}
			if pl.e.nextSlot {
				nextSlot = true
			}
		}
		if x.notify && !slices.Contains(notify, x.name) {
			notify = append(notify, x.name)
		}
	}
	sb, err := json.Marshal(schedules)
	if err != nil {
		return err
	}
	if jobs == nil {
		jobs = []jobRow{}
	}
	jb, err := json.Marshal(jobs)
	if err != nil {
		return err
	}
	sql := plans.SendScheduledJobs(tk.schema, plans.SendScheduledJobsOptions{Table: table, Notify: len(notify) > 0, NextSlot: nextSlot})
	args := []any{string(sb), string(jb)}
	if len(notify) > 0 {
		args = append(args, notify)
	}
	rs, err := tk.db.Query(ctx, sql, args...)
	if err != nil {
		return err
	}

	byID := map[ref]plan{}
	for _, pl := range chunk {
		byID[pl.e.id] = pl
	}
	matched := map[ref]bool{}
	type last struct {
		jobID      string
		occurrence time.Time
	}
	latest := map[ref]last{}
	inserted := map[string]bool{}
	var dropped []string
	var woken []string

	for rs.Next() {
		var name string
		var key *string
		var prev *time.Time
		var claimed, ins, due *bool
		var id *string
		if err := rs.Scan(&name, &key, &prev, &claimed, &id, &ins, &due); err != nil {
			rs.Close()
			return err
		}
		if id != nil {
			if ins != nil && !*ins {
				dropped = append(dropped, *id)
				continue
			}
			inserted[*id] = true
			if due != nil && *due && !slices.Contains(woken, name) {
				woken = append(woken, name)
			}
			if j, ok := jobsOf[*id]; ok {
				if l, ok := latest[j.e.id]; !ok || l.occurrence.Before(j.occurrence) {
					latest[j.e.id] = last{*id, j.occurrence}
				}
			}
			continue
		}
		if key == nil {
			continue
		}
		r := ref{name, *key}
		pl, ok := byID[r]
		if !ok {
			continue
		}
		matched[r] = true
		// Claimed, or already past by a cursor someone else moved: every occurrence up to through
		// has been sent. A race lost to a cursor still short of it leaves the hint, and the next
		// tick sends the rest (timekeeper.ts:1293-1300).
		tk.mu.Lock()
		delete(tk.sendWarned, r)
		if (claimed != nil && *claimed) || (prev != nil && !prev.Before(pl.send.Through)) {
			if h := tk.hints[r]; h.Before(pl.send.Through) {
				tk.hints[r] = pl.send.Through
			}
		}
		tk.mu.Unlock()
	}
	if err := rs.Err(); err != nil {
		return err
	}

	for _, q := range woken {
		tk.callWake(q)
	}

	// A job asking for singletonNextSlot that its slot's conflict dropped goes to the next slot, as
	// send() sends it (timekeeper.ts:1303-1328).
	for _, id := range dropped {
		if inserted[id] || ctx.Err() != nil {
			continue
		}
		j, ok := jobsOf[id]
		if !ok {
			continue
		}
		jobID, err := tk.sendNextSlot(ctx, j.e)
		if err != nil {
			tk.reportError(fmt.Errorf("timekeeper: schedule %q (key %q) next slot send: %w", j.e.row.name, j.e.row.key, err))
			continue
		}
		if jobID != "" {
			if l, ok := latest[j.e.id]; !ok || !j.occurrence.Before(l.occurrence) {
				latest[j.e.id] = last{jobID, j.occurrence}
			}
		}
	}

	// A schedule removed or changed since the lease read it matches nothing. Its row is read again,
	// so the next tick sends a changed one under its new definition and nothing for a removed one
	// (timekeeper.ts:1330-1348).
	var unmatched []*entry
	for _, pl := range chunk {
		if !matched[pl.e.id] {
			unmatched = append(unmatched, pl.e)
		}
	}
	if len(unmatched) > 0 && ctx.Err() == nil {
		tk.reread(ctx, unmatched)
		// A changed interval, or a schedule moved to second precision, needs a tick loop the lease
		// may not run yet. abay addition: pg-boss waits for the next pass.
		if r := tk.current(); r != nil {
			tk.mu.Lock()
			active := tk.leaseActiveLocked()
			tk.mu.Unlock()
			if active {
				tk.armLease(r)
			}
		}
	}

	if len(latest) > 0 && ctx.Err() == nil {
		type fired struct {
			Name  string `json:"name"`
			Key   string `json:"key"`
			JobID string `json:"jobId"`
		}
		var fs []fired
		for r, l := range latest {
			fs = append(fs, fired{r.name, r.key, l.jobID})
		}
		b, _ := json.Marshal(fs)
		if _, err := tk.db.Exec(ctx, plans.SetScheduleLastJobIDs(tk.schema), string(b)); err != nil && ctx.Err() == nil {
			var names []string
			for _, f := range fs {
				names = append(names, fmt.Sprintf("%q (key %q)", f.Name, f.Key))
			}
			tk.reportError(fmt.Errorf("timekeeper: schedules fired but their last job id could not be recorded for %s: %w", strings.Join(names, ", "), err))
		}
	}
	return nil
}

// reread reads changed or removed schedules again and replaces them in the lease's caches.
func (tk *Timekeeper) reread(ctx context.Context, gone []*entry) {
	tk.loadMu.Lock()
	defer tk.emitPending()
	defer tk.loadMu.Unlock()
	var fresh []*entry
	broken := map[string]bool{}
	for _, e := range gone {
		rows, err := tk.readRows(ctx, plans.GetScheduleForPass(tk.schema), e.id.name, e.id.key)
		if err != nil {
			if ctx.Err() == nil {
				tk.reportError(fmt.Errorf("timekeeper: re-read schedule %q (key %q): %w", e.id.name, e.id.key, err))
			}
			return
		}
		fresh = append(fresh, tk.cache(rows, broken)...)
	}
	isGone := func(x *entry) bool {
		return slices.ContainsFunc(gone, func(g *entry) bool { return g.id == x.id })
	}
	tk.mu.Lock()
	defer tk.mu.Unlock()
	for id := range broken {
		tk.warned[id] = true
	}
	tk.secondCache = slices.DeleteFunc(slices.Clone(tk.secondCache), isGone)
	tk.everyCache = slices.DeleteFunc(slices.Clone(tk.everyCache), isGone)
	for _, e := range fresh {
		switch {
		case e.second:
			tk.secondCache = append(tk.secondCache, e)
		case e.every > 0:
			tk.everyCache = append(tk.everyCache, e)
		}
	}
}

// sendNextSlot sends one job of a schedule asking for singletonNextSlot, as send() does: into the
// current throttle slot, else into the next one, deferred to its start (manager.ts createJob).
func (tk *Timekeeper) sendNextSlot(ctx context.Context, e *entry) (string, error) {
	rec := e.job
	rec.ScheduleKey = ""
	sql := plans.InsertJobs(tk.schema, plans.InsertJobsOptions{Table: e.row.table, Notify: e.row.notify})
	insert := func(r jobRow) (string, error) {
		b, err := json.Marshal([]jobRow{r})
		if err != nil {
			return "", err
		}
		rows, err := tk.db.Query(ctx, sql, string(b), e.row.name)
		if err != nil {
			return "", err
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil || len(ids) == 0 {
			return "", err
		}
		return ids[0], nil
	}
	id, err := insert(rec)
	if err != nil || id != "" {
		return id, err
	}
	period := *rec.SingletonSeconds
	var nowMs float64
	if err := tk.db.QueryRow(ctx, plans.GetTime(tk.schema)).Scan(&nowMs); err != nil {
		return "", err
	}
	after := strconv.Itoa(debounceStartAfter(period, int64(nowMs)))
	rec.StartAfter = &after
	rec.SingletonOffset = &period
	id, err = insert(rec)
	if err == nil && id != "" {
		tk.callWake(e.row.name)
	}
	return id, err
}

// debounceStartAfter is pg-boss getDebounceStartAfter: the whole seconds from nowMs to the start of
// the next slot of width period seconds, never 0, plus one when the period is longer than a second.
func debounceStartAfter(period int, nowMs int64) int {
	interval := int64(period) * 1000
	slot := (nowMs / interval) * interval
	startAfter := period - int((nowMs-slot)/1000)
	if startAfter == 0 {
		startAfter = 1
	}
	if period > 1 {
		startAfter++
	}
	return startAfter
}

// newUUID returns a random version 4 UUID, the id a job is sent with so its row in the result can
// be traced to its schedule and occurrence.
func newUUID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	h := hex.EncodeToString(b[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
}
