package abay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dagimg-dot/abay/internal/plans"
)

// Warning persistence, ported from pg-boss 12.41.0: the shared write (warning.ts
// emitAndPersistWarning, persistWarning), the handler overrun tally (manager.ts #recordOverrun,
// #closeOverrunWindow, #writeOverrun, #flushOverruns) and getWarnings (index.ts:786-805).

const (
	// overrunWindow is how long a tally counts a queue's overruns before it writes them as one row
	// (HANDLER_OVERRUN_WINDOW_MS, manager.ts:110).
	overrunWindow = time.Hour
	// overrunSampleJobs is how many job ids a tallied row carries (HANDLER_OVERRUN_SAMPLE_JOBS,
	// manager.ts:111).
	overrunSampleJobs = 10
	// warningWriteTimeout bounds each warning write, the pool acquire included, so a database that
	// hangs holds the code that warned for at most this long. Several warnings fire exactly when the
	// database is unhealthy (a lost LISTEN connection, a slow query). pg-boss sets no bound.
	warningWriteTimeout = 5 * time.Second
)

// persistence is how a warning type reaches the warning table.
type persistence int

const (
	// persistNone: emitted only. pg-boss's startup and configuration warnings (events.md).
	persistNone persistence = iota
	// persistEach: one row per warning, written before warn returns (emitAndPersistWarning), or
	// in its own goroutine through warnAsync.
	persistEach
	// persistTallied: the first at once, then a count per window (manager.ts #recordOverrun).
	persistTallied
)

// persistenceOf says how warnings of typ are persisted. A type not listed is never written, so a
// warning added later stays out of the table until it is placed here.
func persistenceOf(typ string) persistence {
	switch typ {
	case WarningSlowQuery, WarningQueueBacklog, WarningQueuePaused, WarningClockSkew,
		WarningInvalidSchedule, WarningMonitorBackoff, WarningXminHorizon, WarningAutovacuumDisabled,
		WarningIndexBloat, WarningListenNotifyUnavailable, WarningWorkerQueueDeleted:
		return persistEach
	case WarningHandlerOverrun, WarningJobNotSettled:
		return persistTallied
	default:
		// WarningStartRetry (index.ts:229, events only) and WarningJobIndexes, which Start emits on
		// every restart, as pg-boss's startup warnings are.
		return persistNone
	}
}

// warningSink writes the warnings of one runtime to the warning table. It exists only with
// Config.PersistWarnings. Writes run on the runtime's pool under its context, never on a caller's
// DB or under a caller's context, and a failed write goes to OnError only.
type warningSink struct {
	c       *Client
	pool    *pgxpool.Pool
	ctx     context.Context
	window  time.Duration
	timeout time.Duration // bound of one write

	mu sync.Mutex
	// stopping is set when Stop begins: no tally records anything more (manager.ts stop() sets
	// this.stopped first).
	stopping bool
	// closed is set once every component has stopped and the tallies are flushed: nothing more is
	// written.
	closed  bool
	tallies map[tallyKey]*tally
	// writes counts the writes in flight. Add runs under mu while not closed.
	writes sync.WaitGroup
}

// tallyKey names one tally: a warning type and queue, and for WarningJobNotSettled the operation.
type tallyKey struct {
	typ, queue, op string
}

// tally counts the tallied warnings of one key since the row that opened its window.
type tally struct {
	since   time.Time
	count   int
	expire  int      // largest expireInSeconds counted
	jobs    []string // the newest overrunSampleJobs job ids counted
	message string   // the last warning's message, for a window that counted one
	timer   *time.Timer
}

// warningRow is one row to insert.
type warningRow struct {
	typ, message string
	data         map[string]any
}

// newWarningSink returns the sink of rt. window is how long a tally counts, timeout how long one
// write may take.
func newWarningSink(c *Client, rt *runtime, window, timeout time.Duration) *warningSink {
	return &warningSink{c: c, pool: rt.pool, ctx: rt.ctx, window: window, timeout: timeout, tallies: map[tallyKey]*tally{}}
}

// persist writes w as its type is persisted (warning.ts emitAndPersistWarning). warn has already
// handed it to OnWarning.
func (s *warningSink) persist(w Warning) {
	switch persistenceOf(w.Type) {
	case persistEach:
		if !s.begin() {
			return
		}
		defer s.writes.Done()
		s.insert(warningRow{typ: w.Type, message: w.Message, data: w.Data})
	case persistTallied:
		s.record(w)
	}
}

// persistAsync is persist with a persistEach write run in its own goroutine, counted with the
// writes in flight that Stop's flush waits for.
func (s *warningSink) persistAsync(w Warning) {
	if persistenceOf(w.Type) != persistEach {
		s.persist(w)
		return
	}
	if !s.begin() {
		return
	}
	go func() {
		defer s.writes.Done()
		s.insert(warningRow{typ: w.Type, message: w.Message, data: w.Data})
	}()
}

// begin counts a write in flight, or reports false once the sink is closed.
func (s *warningSink) begin() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false
	}
	s.writes.Add(1)
	return true
}

// insert writes one row (persistWarning, warning.ts). It runs on the pool directly, outside the
// supervisor's slow-query timer, so a slow write warns about nothing. It gives up after
// s.timeout (warningWriteTimeout). A failure, a timeout included, goes to OnError once and never
// to OnWarning, so it cannot loop. A write cut short by Stop is not reported.
func (s *warningSink) insert(r warningRow) {
	data, err := json.Marshal(r.data)
	if err != nil {
		s.c.reportError(opError("persist warning", "", fmt.Errorf("%s: data: %w", r.typ, err)))
		return
	}
	ctx, cancel := context.WithTimeout(s.ctx, s.timeout)
	defer cancel()
	if _, err := s.pool.Exec(ctx, plans.InsertWarning(s.c.cfg.schema), r.typ, r.message, string(data)); err != nil {
		if s.ctx.Err() != nil {
			return
		}
		queue, _ := r.data["queue"].(string)
		s.c.reportError(opError("persist warning", queue, fmt.Errorf("%s: %w", r.typ, err)))
	}
}

// record tallies a WarningHandlerOverrun or WarningJobNotSettled (manager.ts #recordOverrun). The
// first of a key is written at once, in its own goroutine, and opens a window. Later ones in the
// window are only counted; the window's end writes one row with the count, if it counted any,
// and opens the next window. A window that counted none closes the tally, so the next warning is
// written at once again. Once Stop has begun nothing is recorded.
func (s *warningSink) record(w Warning) {
	key := tallyKey{typ: w.Type}
	key.queue, _ = w.Data["queue"].(string)
	if w.Type == WarningJobNotSettled {
		key.op, _ = w.Data["op"].(string)
	}
	jobs, _ := w.Data["jobs"].([]string)
	expire, _ := w.Data["expireInSeconds"].(int)

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopping || s.closed {
		return
	}
	if t := s.tallies[key]; t != nil {
		t.count++
		t.expire = max(t.expire, expire)
		t.jobs = lastJobs(append(t.jobs, jobs...))
		t.message = w.Message
		return
	}
	now := time.Now()
	row := s.tallyRow(key, now, now, 1, expire, jobs, w.Message)
	s.open(key, now)
	s.writes.Add(1)
	go func() {
		defer s.writes.Done()
		s.insert(row)
	}()
}

// open starts a new window for key at since. It runs under mu.
func (s *warningSink) open(key tallyKey, since time.Time) {
	t := &tally{since: since}
	t.timer = time.AfterFunc(s.window, func() { s.closeWindow(key, t) })
	s.tallies[key] = t
}

// closeWindow ends t's window (manager.ts #closeOverrunWindow): it writes the count when there is
// one and, unless Stop has begun, opens the next window. A window that counted none drops the
// tally. A timer of a tally that was replaced or flushed does nothing.
func (s *warningSink) closeWindow(key tallyKey, t *tally) {
	s.mu.Lock()
	if s.tallies[key] != t || s.closed {
		s.mu.Unlock()
		return
	}
	t.timer.Stop()
	reopen := !s.stopping
	if t.count == 0 || !reopen {
		delete(s.tallies, key)
	}
	if t.count == 0 {
		s.mu.Unlock()
		return
	}
	now := time.Now()
	row := s.tallyRow(key, t.since, now, t.count, t.expire, t.jobs, t.message)
	if reopen {
		s.open(key, now)
	}
	s.writes.Add(1)
	s.mu.Unlock()
	defer s.writes.Done()
	s.insert(row)
}

// tallyRow builds the row of count warnings of key between since and until (manager.ts
// #writeOverrun). The first warning of a window is a row with count 1 and since equal to until.
func (s *warningSink) tallyRow(key tallyKey, since, until time.Time, count, expire int, jobs []string, message string) warningRow {
	from, to := since.UTC().Format(isoMillis), until.UTC().Format(isoMillis)
	if len(jobs) > overrunSampleJobs {
		jobs = jobs[:overrunSampleJobs]
	}
	data := map[string]any{
		"type":     key.typ,
		"instance": s.c.instanceID,
		"queue":    key.queue,
		"count":    count,
		"since":    from,
		"until":    to,
		"jobs":     append([]string{}, jobs...),
	}
	switch key.typ {
	case WarningHandlerOverrun:
		data["expireInSeconds"] = expire
		if count > 1 {
			message = fmt.Sprintf("%d handlers on queue %s kept running after exceeding their timeout of up to %ds between %s and %s. "+
				"Their jobs were failed and their contexts cancelled, and each held its worker until it returned. Return when ctx is done.",
				count, key.queue, expire, from, to)
		}
	case WarningJobNotSettled:
		// abay addition: pg-boss has no such warning, so it is tallied as handler_overrun is.
		data["op"] = key.op
		if count > 1 {
			message = fmt.Sprintf("%d %s calls of workers on queue %s settled fewer jobs than they held between %s and %s: "+
				"the jobs expired or were claimed again while the handler ran", count, key.op, key.queue, from, to)
		}
	}
	return warningRow{typ: key.typ, message: message, data: data}
}

// lastJobs keeps the newest overrunSampleJobs ids (manager.ts:999).
func lastJobs(jobs []string) []string {
	if len(jobs) > overrunSampleJobs {
		return append([]string{}, jobs[len(jobs)-overrunSampleJobs:]...)
	}
	return jobs
}

// beginStop stops the tallies recording (manager.ts stop(): this.stopped = true). Stop calls it
// before it stops any component.
func (s *warningSink) beginStop() {
	s.mu.Lock()
	s.stopping = true
	s.mu.Unlock()
}

// flush writes what each open window has counted, closes the sink and waits for the writes in
// flight until ctx ends (manager.ts #flushOverruns; pg-boss waits without a bound). Stop calls it once
// every component has stopped, while the pool is still open, with the budget of its last steps.
func (s *warningSink) flush(ctx context.Context) {
	s.mu.Lock()
	s.stopping = true
	open := make(map[tallyKey]*tally, len(s.tallies))
	for k, t := range s.tallies {
		open[k] = t
	}
	s.mu.Unlock()
	for k, t := range open {
		s.closeWindow(k, t)
	}
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	done := make(chan struct{})
	go func() {
		s.writes.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
	}
}

// GetWarningsOptions select and page the warnings Client.GetWarnings returns.
type GetWarningsOptions struct {
	// Type returns only warnings of this type, for example WarningSlowQuery. "" returns every type.
	Type string
	// Limit caps the warnings returned. Default 1000; 1 to 100000.
	Limit int
	// After continues below the warning with this ID: pass the last ID of the previous page.
	After string
}

// PersistedWarning is one row of the warning table.
type PersistedWarning struct {
	// ID is the row's uuid.
	ID string
	// Type is the warning's type, one of the Warning* constants.
	Type string
	// Message is the message OnWarning received, or the message of a tallied row.
	Message string
	// Data is the warning's data as stored, decoded from JSON: numbers are float64 and times are
	// RFC 3339 strings. Nil when the row has none.
	Data map[string]any
	// CreatedOn is when it was written, by the database's job_now().
	CreatedOn time.Time
}

// GetWarnings returns the warnings in the schema's warning table, newest first: in descending
// (CreatedOn, ID) order. Clients with Config.PersistWarnings write them, and the supervise pass
// deletes them after Config.WarningRetentionDays. It reads the table whether or not this client
// persists warnings, so it returns an empty slice when none ever did. Ported from pg-boss 12.41.0
// (index.ts getWarnings).
//
// A tallied type (WarningHandlerOverrun, WarningJobNotSettled) has one row for the first warning
// of a queue, then one row an hour while they continue, whose data carries "count", "since",
// "until" and up to 10 "jobs". Stop writes the count so far.
//
// A Limit out of range or an After that is not a uuid returns an error wrapping
// ErrInvalidArgument, as does an After naming a warning whose row is gone. It returns
// ErrNotStarted before Start.
func (c *Client) GetWarnings(ctx context.Context, opts GetWarningsOptions) ([]PersistedWarning, error) {
	limit := opts.Limit
	switch {
	case limit == 0:
		limit = listLimitDefault
	case limit < 1 || limit > listLimitMax:
		return nil, invalidArg("GetWarnings: Limit must be between 1 and %d, got %d", listLimitMax, limit)
	}
	var after string
	if opts.After != "" {
		id, ok := plans.CanonicalUUID(opts.After)
		if !ok {
			return nil, invalidArg("GetWarnings: After %q is not a uuid", opts.After)
		}
		after = id
	}
	rt, err := c.runtime()
	if err != nil {
		return nil, err
	}
	var typ *string
	if opts.Type != "" {
		typ = &opts.Type
	}
	args := []any{typ, limit}
	if after != "" {
		args = append(args, after)
	}
	rows, err := rt.pool.Query(ctx, plans.GetWarnings(c.cfg.schema, after != ""), args...)
	if err != nil {
		return nil, fmt.Errorf("abay: get warnings: %w", err)
	}
	out, err := pgx.CollectRows(rows, scanWarning)
	if err != nil {
		return nil, fmt.Errorf("abay: get warnings: %w", err)
	}
	// index.ts:797-800: an empty page is the end of the list, unless the warning After names was
	// deleted since the previous page.
	if after != "" && len(out) == 0 {
		var one int
		err := rt.pool.QueryRow(ctx, plans.WarningExists(c.cfg.schema), after).Scan(&one)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			return nil, invalidArg("GetWarnings: After %s names a warning that no longer exists", opts.After)
		case err != nil:
			return nil, fmt.Errorf("abay: get warnings: %w", err)
		}
	}
	if out == nil {
		out = []PersistedWarning{}
	}
	return out, nil
}

// scanWarning reads one row of plans.GetWarnings.
func scanWarning(row pgx.CollectableRow) (PersistedWarning, error) {
	var (
		w    PersistedWarning
		data *string
	)
	if err := row.Scan(&w.ID, &w.Type, &w.Message, &data, &w.CreatedOn); err != nil {
		return w, err
	}
	if data != nil {
		if err := json.Unmarshal([]byte(*data), &w.Data); err != nil {
			return w, fmt.Errorf("warning %s: data: %w", w.ID, err)
		}
	}
	return w, nil
}
