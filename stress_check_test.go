package abay

import (
	"context"
	"fmt"
	"math"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"
)

// installAudit records every row change of the job table, all partitions included, into
// stress_audit: one row per insert, update and delete, with the transaction id, the transaction's
// now() (which job_now() returns) and the columns the checks read, before and after. A fail is a
// delete and an insert of the same job in one transaction. A sequence orders the rows; for one
// job it is the order its changes committed in, since each change waits on the row lock of the
// one before (or, for a fail's re-inserted row, is made by a statement that started after the fail
// committed and so could see it).
func (w *stressWorld) installAudit() {
	s := w.schema
	stmts := []string{`
    CREATE TABLE ` + s + `.stress_audit (
      seq bigserial PRIMARY KEY,
      tx bigint NOT NULL DEFAULT txid_current(),
      at_now timestamptz NOT NULL DEFAULT now(),
      op text NOT NULL,
      name text NOT NULL,
      id uuid NOT NULL,
      o_state text, n_state text,
      o_rc int, n_rc int,
      o_started bool, n_started bool,
      o_limit int, n_limit int,
      retry_delay int, retry_backoff bool, retry_delay_max int,
      policy text, skey text, grp text, tier text,
      o_blocked bool, n_blocked bool,
      dead_letter text, src_id uuid, src_rc int,
      output text, start_after timestamptz, created_on timestamptz,
      o_flow text, n_flow text
    )`, `
    CREATE FUNCTION ` + s + `.stress_audit_row() RETURNS trigger LANGUAGE plpgsql AS $f$
    BEGIN
      IF TG_OP = 'INSERT' THEN
        INSERT INTO ` + s + `.stress_audit (op, name, id, n_state, n_rc, n_started, n_limit, retry_delay, retry_backoff,
          retry_delay_max, policy, skey, grp, tier, n_blocked, dead_letter, src_id, src_rc, output, start_after, created_on, n_flow)
        VALUES ('I', NEW.name, NEW.id, NEW.state::text, NEW.retry_count, NEW.started_on IS NOT NULL, NEW.retry_limit,
          NEW.retry_delay, NEW.retry_backoff, NEW.retry_delay_max, NEW.policy, NEW.singleton_key, NEW.group_id,
          NEW.group_tier, NEW.blocked, NEW.dead_letter, NEW.source_id, NEW.source_retry_count, NEW.output::text,
          NEW.start_after, NEW.created_on, format('blocking=%s pending=%s', NEW.blocking, NEW.pending_dependencies));
      ELSIF TG_OP = 'UPDATE' THEN
        INSERT INTO ` + s + `.stress_audit (op, name, id, o_state, n_state, o_rc, n_rc, o_started, n_started, o_limit,
          n_limit, retry_delay, retry_backoff, retry_delay_max, policy, skey, grp, tier, o_blocked, n_blocked,
          dead_letter, src_id, src_rc, output, start_after, created_on, o_flow, n_flow)
        VALUES ('U', NEW.name, NEW.id, OLD.state::text, NEW.state::text, OLD.retry_count, NEW.retry_count,
          OLD.started_on IS NOT NULL, NEW.started_on IS NOT NULL, OLD.retry_limit, NEW.retry_limit, NEW.retry_delay,
          NEW.retry_backoff, NEW.retry_delay_max, NEW.policy, NEW.singleton_key, NEW.group_id, NEW.group_tier,
          OLD.blocked, NEW.blocked, NEW.dead_letter, NEW.source_id, NEW.source_retry_count, NEW.output::text,
          NEW.start_after, NEW.created_on, format('blocking=%s pending=%s', OLD.blocking, OLD.pending_dependencies),
          format('blocking=%s pending=%s', NEW.blocking, NEW.pending_dependencies));
      ELSE
        INSERT INTO ` + s + `.stress_audit (op, name, id, o_state, o_rc, o_started, o_limit, retry_delay, retry_backoff,
          retry_delay_max, policy, skey, grp, tier, o_blocked, dead_letter, src_id, src_rc, output, start_after, created_on, o_flow)
        VALUES ('D', OLD.name, OLD.id, OLD.state::text, OLD.retry_count, OLD.started_on IS NOT NULL, OLD.retry_limit,
          OLD.retry_delay, OLD.retry_backoff, OLD.retry_delay_max, OLD.policy, OLD.singleton_key, OLD.group_id,
          OLD.group_tier, OLD.blocked, OLD.dead_letter, OLD.source_id, OLD.source_retry_count, OLD.output::text,
          OLD.start_after, OLD.created_on, format('blocking=%s pending=%s', OLD.blocking, OLD.pending_dependencies));
      END IF;
      RETURN NULL;
    END
    $f$`,
		`CREATE TRIGGER stress_audit AFTER INSERT OR UPDATE OR DELETE ON ` + s + `.job FOR EACH ROW EXECUTE FUNCTION ` + s + `.stress_audit_row()`,
	}
	for _, sql := range stmts {
		if _, err := w.pool.Exec(bg, sql); err != nil {
			w.t.Fatalf("install audit: %v", err)
		}
	}
}

// sample reads, in one snapshot each time, every group of rows a queue policy allows only one of,
// until ctx ends. The unique indexes enforce these, so a row here means an index or the policy a
// row carries is wrong. Each is a moment of the database, not only its end.
func (w *stressWorld) sample(ctx context.Context) {
	s := w.schema
	sql := `
    SELECT 'singleton active', name, COALESCE(singleton_key, ''), count(*) FROM ` + s + `.job
      WHERE policy = 'singleton' AND state = 'active' GROUP BY 2, 3 HAVING count(*) > 1
    UNION ALL
    SELECT 'short created', name, COALESCE(singleton_key, ''), count(*) FROM ` + s + `.job
      WHERE policy = 'short' AND state = 'created' GROUP BY 2, 3 HAVING count(*) > 1
    UNION ALL
    SELECT 'stately ' || state::text, name, COALESCE(singleton_key, ''), count(*) FROM ` + s + `.job
      WHERE policy = 'stately' AND state <= 'active' GROUP BY state, 2, 3 HAVING count(*) > 1
    UNION ALL
    SELECT 'exclusive queued or active', name, COALESCE(singleton_key, ''), count(*) FROM ` + s + `.job
      WHERE policy = 'exclusive' AND state <= 'active' GROUP BY 2, 3 HAVING count(*) > 1
    UNION ALL
    SELECT 'key_strict_fifo active, retry or failed', name, singleton_key, count(*) FROM ` + s + `.job
      WHERE policy = 'key_strict_fifo' AND state IN ('active', 'retry', 'failed') GROUP BY 2, 3 HAVING count(*) > 1
    UNION ALL
    SELECT 'upserted created', name, singleton_key, count(*) FROM ` + s + `.job
      WHERE upsert_by_key AND state = 'created' GROUP BY 2, 3 HAVING count(*) > 1`
	for ctx.Err() == nil {
		rows, err := w.pool.Query(ctx, sql)
		if err == nil {
			for rows.Next() {
				var rule, name, key string
				var n int
				if err := rows.Scan(&rule, &name, &key, &n); err == nil {
					w.samplerMu.Lock()
					w.samplerViolations = append(w.samplerViolations, fmt.Sprintf("%s: queue %s key %q has %d jobs", rule, name, key, n))
					w.samplerMu.Unlock()
				}
			}
			rows.Close()
			err = rows.Err()
		}
		if err != nil && ctx.Err() == nil {
			w.ledger.problem("sampler: %v", err)
		}
		w.samplerMu.Lock()
		w.samples++
		w.samplerMu.Unlock()
		sleepCtx(ctx, 20*time.Millisecond)
	}
}

// auditRow is one stress_audit row. Integers that were NULL read as -1.
type auditRow struct {
	seq, tx               int64
	at                    time.Time
	op                    string
	name, id              string
	oState, nState        string
	oRC, nRC              int
	oStarted, nStarted    bool
	oLimit, nLimit        int
	delay                 int
	backoff               bool
	delayMax              int
	policy, key           string
	group, tier           string
	oBlocked, nBlocked    bool
	deadLetter            string
	srcID                 string
	srcRC                 int
	output                string
	startAfter, createdOn time.Time
	oFlow, nFlow          string // blocking and pending_dependencies, before and after
}

// jobImage is a job row as an event left or found it.
type jobImage struct {
	state   string
	rc      int
	started bool
	limit   int
	blocked bool
}

// jobEvent is one change of a job: an insert, an update, a delete, or a fail's delete and insert
// in one transaction ("replace").
type jobEvent struct {
	kind     string
	seq, tx  int64
	at       time.Time
	old, new jobImage
	row      *auditRow // the insert's or update's row, the delete's for a delete
	oldRow   *auditRow // the delete's row of a replace, else row
}

// stressClaim is one claim of a job: an event that made it active, and the event that ended it.
type stressClaim struct {
	id, queue string
	attempt   int
	start     *jobEvent
	end       *jobEvent
	endKind   string // complete, fail, cancel, delete, restore; "" while still active
	run       *stressRun
}

// stressFinal is a job row at the end of a round.
type stressFinal struct {
	name, state, key, policy string
	rc                       int
	blocked                  bool
}

// stressCheck collects what check finds.
type stressCheck struct {
	w        *stressWorld
	failures map[string][]string
	events   map[string][]*jobEvent
}

// timeline describes a job's events for a failure message.
func (c *stressCheck) timeline(id string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "\n      job %s:", id)
	for _, e := range c.events[id] {
		r := e.row
		fmt.Fprintf(&b, "\n        seq %d tx %d %s %s %s->%s rc %d->%d started %v->%v blocked %v->%v flow [%s]->[%s] created %s start %s out %s",
			e.seq, e.tx, e.at.Format("15:04:05.000000"), e.kind, e.old.state, e.new.state, e.old.rc, e.new.rc,
			e.old.started, e.new.started, e.old.blocked, e.new.blocked, e.oldRow.oFlow, r.nFlow,
			r.createdOn.Format("15:04:05.000000"), r.startAfter.Format("15:04:05.000000"), r.output)
	}
	for _, f := range c.w.ledger.flows {
		if f.child == id {
			fmt.Fprintf(&b, "\n        flow child of %v", f.parents)
		} else if slices.Contains(f.parents, id) {
			fmt.Fprintf(&b, "\n        flow parent of %s", f.child)
		}
	}
	if ops := c.w.ledger.ops[id]; len(ops) > 0 {
		fmt.Fprintf(&b, "\n        ops by id: %v", ops)
	}
	if rec := c.w.ledger.jobs[id]; rec != nil {
		fmt.Fprintf(&b, "\n        sent by %s", rec.via)
	}
	return b.String()
}

func (c *stressCheck) fail(category, format string, args ...any) {
	c.failures[category] = append(c.failures[category], fmt.Sprintf(format, args...))
}

var stressTagRE = regexp.MustCompile(`\[[rlo][0-9]+\]`)

// systemEnds are the outputs abay itself stores when it fails a job whose handler did not settle
// it: the supervisor's expiry and heartbeat sweeps, a worker's handler timeout, and Stop.
var systemEnds = []string{"job timed out", "job heartbeat timeout", "handler execution exceeded", shutdownActiveOutput, shutdownPendingOutput}

// check runs every check on what the round recorded and reports what fails.
func (w *stressWorld) check() {
	c := &stressCheck{w: w, failures: map[string][]string{}}
	finals := c.readFinal()
	w.counts.merge(w.ledger.counts)
	w.counts["runs"] = len(w.tr.runs)
	w.counts["samples"] = w.samples

	for _, v := range w.samplerViolations {
		c.fail("policy at a sampled moment", "%s", v)
	}
	for _, p := range w.ledger.problems {
		c.fail("operation error", "%s", p)
	}
	for i, rec := range w.recs {
		rec.mu.Lock()
		for _, err := range rec.errs {
			c.fail("OnError", "client %d: %v", i, err)
		}
		w.counts["warnings"] += len(rec.warnings)
		for _, wn := range rec.warnings {
			w.counts["warning_"+wn.Type]++
		}
		rec.mu.Unlock()
	}
	for _, id := range w.ledger.rolledBack {
		if _, ok := finals[id]; ok {
			c.fail("rolled back job exists", "job %s was sent in a transaction that rolled back", id)
		}
	}

	if w.cfg.audit {
		events, rows := c.readAudit()
		c.events = events
		w.counts["audit_rows"] = rows
		claims := c.checkTimelines(events, finals)
		c.checkDeadLetters(events)
		c.checkRuns(claims)
		c.checkSettles(events, claims)
		c.checkLive(claims)
		c.checkFIFO(events)
		c.checkFlows(events)
	} else {
		for id, rec := range w.ledger.jobs {
			if _, ok := finals[id]; !ok && !w.ledger.hadOp(id, "delete") && !c.manualDeleted(id) && w.cfg.queue(rec.queue).deleteAfter == 0 {
				c.fail("job lost", "job %s of %s is gone, and nothing deleted it", id, rec.queue)
			}
		}
	}

	for _, id := range w.ledger.flowMissing {
		// A manual fetcher may have deleted the parent by hand, which is a fair refusal.
		if c.manualDeleted(id) {
			w.counts["flow_parent_gone"]++
			continue
		}
		c.fail("flow refused an existing parent", "Flow said parent %s does not exist; the test never deleted it\n%s", id, c.timeline(id))
	}

	cats := make([]string, 0, len(c.failures))
	for cat := range c.failures {
		cats = append(cats, cat)
	}
	slices.Sort(cats)
	for _, cat := range cats {
		list := c.failures[cat]
		for i, f := range list {
			if i == 10 {
				w.t.Errorf("%s: %d more", cat, len(list)-i)
				break
			}
			w.t.Errorf("%s: %s", cat, f)
		}
	}
}

func (c *stressCheck) readFinal() map[string]*stressFinal {
	w := c.w
	rows, err := w.pool.Query(bg, `SELECT id::text, name, state::text, COALESCE(singleton_key, ''), COALESCE(policy, ''), retry_count, blocked FROM `+w.schema+`.job`)
	if err != nil {
		w.t.Fatalf("read jobs: %v", err)
	}
	out := map[string]*stressFinal{}
	for rows.Next() {
		var id string
		f := &stressFinal{}
		if err := rows.Scan(&id, &f.name, &f.state, &f.key, &f.policy, &f.rc, &f.blocked); err != nil {
			w.t.Fatalf("read jobs: %v", err)
		}
		out[id] = f
		w.counts["final_"+f.state]++
	}
	if err := rows.Err(); err != nil {
		w.t.Fatalf("read jobs: %v", err)
	}
	return out
}

// readAudit reads the audit and groups it into each job's events in commit order.
func (c *stressCheck) readAudit() (map[string][]*jobEvent, int) {
	w := c.w
	rows, err := w.pool.Query(bg, `
    SELECT seq, tx, at_now, op, name, id::text, COALESCE(o_state, ''), COALESCE(n_state, ''), COALESCE(o_rc, -1),
      COALESCE(n_rc, -1), COALESCE(o_started, false), COALESCE(n_started, false), COALESCE(o_limit, -1),
      COALESCE(n_limit, -1), COALESCE(retry_delay, 0), COALESCE(retry_backoff, false), COALESCE(retry_delay_max, -1),
      COALESCE(policy, ''), COALESCE(skey, ''), COALESCE(grp, ''), COALESCE(tier, ''), COALESCE(o_blocked, false),
      COALESCE(n_blocked, false), COALESCE(dead_letter, ''), COALESCE(src_id::text, ''), COALESCE(src_rc, -1),
      COALESCE(output, ''), start_after, created_on, COALESCE(o_flow, ''), COALESCE(n_flow, '')
    FROM `+w.schema+`.stress_audit ORDER BY seq`)
	if err != nil {
		w.t.Fatalf("read audit: %v", err)
	}
	byJob := map[string][]*auditRow{}
	n := 0
	for rows.Next() {
		r := &auditRow{}
		if err := rows.Scan(&r.seq, &r.tx, &r.at, &r.op, &r.name, &r.id, &r.oState, &r.nState, &r.oRC, &r.nRC,
			&r.oStarted, &r.nStarted, &r.oLimit, &r.nLimit, &r.delay, &r.backoff, &r.delayMax, &r.policy, &r.key,
			&r.group, &r.tier, &r.oBlocked, &r.nBlocked, &r.deadLetter, &r.srcID, &r.srcRC, &r.output,
			&r.startAfter, &r.createdOn, &r.oFlow, &r.nFlow); err != nil {
			w.t.Fatalf("read audit: %v", err)
		}
		byJob[r.id] = append(byJob[r.id], r)
		n++
	}
	if err := rows.Err(); err != nil {
		w.t.Fatalf("read audit: %v", err)
	}
	events := map[string][]*jobEvent{}
	for id, list := range byJob {
		var evs []*jobEvent
		for i := 0; i < len(list); i++ {
			r := list[i]
			old := jobImage{r.oState, r.oRC, r.oStarted, r.oLimit, r.oBlocked}
			nw := jobImage{r.nState, r.nRC, r.nStarted, r.nLimit, r.nBlocked}
			switch r.op {
			case "I":
				evs = append(evs, &jobEvent{kind: "insert", seq: r.seq, tx: r.tx, at: r.at, new: nw, row: r, oldRow: r})
			case "U":
				evs = append(evs, &jobEvent{kind: "update", seq: r.seq, tx: r.tx, at: r.at, old: old, new: nw, row: r, oldRow: r})
			case "D":
				if i+1 < len(list) && list[i+1].op == "I" && list[i+1].tx == r.tx && list[i+1].name == r.name {
					ins := list[i+1]
					evs = append(evs, &jobEvent{kind: "replace", seq: ins.seq, tx: r.tx, at: r.at, old: old,
						new: jobImage{ins.nState, ins.nRC, ins.nStarted, ins.nLimit, ins.nBlocked}, row: ins, oldRow: r})
					i++
					continue
				}
				evs = append(evs, &jobEvent{kind: "delete", seq: r.seq, tx: r.tx, at: r.at, old: old, row: r, oldRow: r})
			}
		}
		events[id] = evs
	}
	return events, n
}

func tagsOf(output string) []string { return stressTagRE.FindAllString(output, -1) }

func isSystemEnd(output string) bool {
	for _, s := range systemEnds {
		if strings.Contains(output, s) {
			return true
		}
	}
	return false
}

func terminal(state string) bool {
	return state == stCompleted || state == stCancelled || state == stFailed
}

// Job state names as the audit stores them.
const (
	stCreated   = string(JobCreated)
	stRetry     = string(JobRetry)
	stActive    = string(JobActive)
	stCompleted = string(JobCompleted)
	stCancelled = string(JobCancelled)
	stFailed    = string(JobFailed)
)

func queued(state string) bool { return state == stCreated || state == stRetry }

// checkTimelines checks each job's events against the state machine, collects its claims and
// accounts for where it ended:
//
//   - The first event inserts the job, created; later inserts only come as a fail's re-insert.
//   - Each event starts from the state the one before left. A claim (created or retry to active)
//     raises retry_count by one exactly when the job ran before, and sets started_on. An active job
//     changes in place only by a touch, which keeps its attempt. It leaves active by a complete, a
//     fail (retry or failed), a cancel, a delete, or a give-back (to created with started_on
//     cleared). Queued jobs are edited, completed only with IncludeQueued (never used here),
//     cancelled, failed or deleted; a cancelled job comes back only by Resume, a failed one only by
//     Retry, which raises its retry_limit by one. A completed job never changes again.
//   - A fail retries exactly when retry_count < retry_limit; otherwise the job ends failed, except
//     on a stately queue where a taken retry slot fails it early. A retry is due after the job's
//     retry delay, or with backoff after a delay drawn from [base*2^c, base*2^(c+1)) and capped.
//   - At the end the job's last image is its row in the table. A job gone from the table was
//     deleted by a delete the test issued, or by retention once finished. A job still queued waits
//     behind a flow parent or a failed job of its key_strict_fifo key.
//   - Every job the test created and saw committed was inserted, and every inserted job was
//     created by the test or is a dead letter copy.
func (c *stressCheck) checkTimelines(events map[string][]*jobEvent, finals map[string]*stressFinal) []*stressClaim {
	w := c.w
	var claims []*stressClaim
	ids := make([]string, 0, len(events))
	for id := range events {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		evs := events[id]
		var cur *jobImage
		var open *stressClaim
		queue := evs[0].oldRow.name
		policy := evs[0].oldRow.policy
		bad := func(e *jobEvent, why string) {
			c.fail("state machine", "%s job %s seq %d (%s %s->%s rc %d->%d): %s", queue, id, e.seq, e.kind, e.old.state, e.new.state, e.old.rc, e.new.rc, why)
		}
		for i, e := range evs {
			if i == 0 {
				if e.kind != "insert" {
					bad(e, "first event is not an insert")
				}
			} else if e.kind == "insert" {
				bad(e, "inserted again")
			}
			if cur != nil && e.kind != "insert" && (e.old.state != cur.state || e.old.rc != cur.rc) {
				bad(e, fmt.Sprintf("starts from %s rc %d, the event before left %s rc %d", e.old.state, e.old.rc, cur.state, cur.rc))
			}
			if cur == nil && e.kind != "insert" {
				bad(e, "changes a job that does not exist")
			}
			switch e.kind {
			case "insert":
				if e.new.state != stCreated {
					bad(e, "inserted in state "+e.new.state)
				}
				if e.row.srcID == "" {
					if _, ok := w.ledger.jobs[id]; !ok && !slices.Contains(w.ledger.rolledBack, id) {
						c.fail("unknown job", "%s job %s was inserted, and the test did not create it", queue, id)
					}
				}
			case "update":
				o, n := e.old, e.new
				switch {
				case queued(o.state) && n.state == stActive:
					want := o.rc
					if o.started {
						want++
					}
					if n.rc != want || !n.started {
						bad(e, fmt.Sprintf("claim set retry_count %d (want %d) started %v", n.rc, want, n.started))
					}
					if o.blocked {
						bad(e, "claimed a blocked job")
					}
					open = &stressClaim{id: id, queue: queue, attempt: n.rc, start: e}
					claims = append(claims, open)
				case o.state == stActive && n.state == stActive:
					if n.rc != o.rc || n.started != o.started {
						bad(e, "active job changed attempt in place: claimed while active")
						if open != nil {
							open.end, open.endKind = e, "reclaim"
						}
						open = &stressClaim{id: id, queue: queue, attempt: n.rc, start: e}
						claims = append(claims, open)
					}
				case o.state == stActive && n.state == stCreated:
					if n.started || n.rc != o.rc {
						bad(e, "active job back to created other than by a give-back")
					}
					c.endClaim(open, e, "restore")
					open = nil
				case o.state == stActive && n.state == stCompleted:
					c.endClaim(open, e, "complete")
					open = nil
				case n.state == stCancelled && (queued(o.state) || o.state == stActive):
					if o.state == stActive {
						c.endClaim(open, e, "cancel")
						open = nil
					}
				case o.state == stCancelled && n.state == stCreated:
					if !w.ledger.hadOp(id, "resume") {
						bad(e, "cancelled job back to created, and the test never resumed it")
					}
				case o.state == stFailed && n.state == stRetry:
					if !w.ledger.hadOp(id, "retry") {
						bad(e, "failed job back to retry, and the test never retried it")
					}
					if n.limit != o.limit+1 {
						bad(e, fmt.Sprintf("Retry set retry_limit %d, want %d", n.limit, o.limit+1))
					}
				case queued(o.state) && o.state == n.state:
					if o.started && !n.started {
						bad(e, "queued job given back: a give-back of a job that was no longer claimed")
					}
					if o.blocked && !n.blocked && !c.isFlowChild(id) {
						bad(e, "unblocked a job that is no flow child")
					}
				case o.state == n.state && n.rc == o.rc && n.started == o.started && (c.isFlowParent(id) || c.isFlowChild(id)):
					// The flow resolver counts a child down in any state and clears a passed-on
					// parent's blocking, and Flow sets blocking on a parent that already exists.
				default:
					bad(e, "transition not allowed")
				}
			case "replace":
				o, n := e.old, e.new
				if !(queued(o.state) || o.state == stActive) {
					bad(e, "failed a job that was not queued or active")
				}
				if n.rc != o.rc {
					bad(e, "fail changed retry_count")
				}
				switch n.state {
				case stRetry:
					if o.rc >= o.limit {
						bad(e, fmt.Sprintf("retried with retry_count %d at retry_limit %d", o.rc, o.limit))
					}
					c.checkRetryDelay(queue, id, e)
				case stFailed:
					if o.rc < o.limit && policy != string(PolicyStately) {
						bad(e, fmt.Sprintf("failed for good with retry_count %d below retry_limit %d", o.rc, o.limit))
					}
				default:
					bad(e, "fail re-inserted the job as "+n.state)
				}
				if o.state == stActive {
					c.endClaim(open, e, "fail")
					open = nil
				}
			case "delete":
				if e.old.state == stActive {
					c.endClaim(open, e, "delete")
					open = nil
				}
			}
			img := e.new
			if e.kind == "delete" {
				img = jobImage{}
				cur = nil
				continue
			}
			cur = &img
		}

		last := evs[len(evs)-1]
		final, exists := finals[id]
		switch {
		case last.kind == "delete":
			if exists {
				c.fail("audit", "%s job %s exists, but its last event deletes it", queue, id)
			}
			if !terminal(last.old.state) && !w.ledger.hadOp(id, "delete") && !c.manualDeleted(id) {
				c.fail("job lost", "%s job %s was deleted while %s, and the test deleted nothing of it", queue, id, last.old.state)
			}
		case !exists:
			c.fail("audit", "%s job %s is gone, but its last event is a %s", queue, id, last.kind)
		default:
			if final.state != last.new.state || final.rc != last.new.rc {
				c.fail("audit", "%s job %s is %s rc %d, its last event left %s rc %d", queue, id, final.state, final.rc, last.new.state, last.new.rc)
			}
			switch {
			case terminal(final.state):
			case final.state == stActive:
				c.fail("job lost", "%s job %s is still active after the drain", queue, id)
			case final.blocked:
				// checkFlows decides whether its parents explain it.
			case final.policy == string(PolicyKeyStrictFIFO) && c.fifoKeyFailed(finals, final):
			default:
				c.fail("job lost", "%s job %s is still %s after the drain", queue, id, final.state)
			}
		}
		if open != nil && exists && final.state == stActive {
			c.fail("job lost", "%s job %s keeps a claim of attempt %d", queue, id, open.attempt)
		}
	}
	for id, rec := range w.ledger.jobs {
		if _, ok := events[id]; !ok {
			c.fail("job lost", "%s job %s was created and committed, but never inserted", rec.queue, id)
		}
	}
	for _, id := range w.ledger.rolledBack {
		if _, ok := events[id]; ok {
			c.fail("rolled back job exists", "job %s was sent in a transaction that rolled back, and the audit has it", id)
		}
	}
	return claims
}

func (c *stressCheck) endClaim(open *stressClaim, e *jobEvent, kind string) {
	if open == nil {
		c.fail("state machine", "job %s seq %d: %s of an active job no claim started", e.row.id, e.seq, kind)
		return
	}
	open.end, open.endKind = e, kind
}

func (c *stressCheck) isFlowChild(id string) bool {
	for _, f := range c.w.ledger.flows {
		if f.child == id {
			return true
		}
	}
	return false
}

func (c *stressCheck) isFlowParent(id string) bool {
	for _, f := range c.w.ledger.flows {
		if slices.Contains(f.parents, id) {
			return true
		}
	}
	return false
}

func (c *stressCheck) manualDeleted(id string) bool {
	for _, s := range c.w.ledger.settles {
		if s.kind == "delete" && slices.Contains(s.settled, id) {
			return true
		}
	}
	return false
}

func (c *stressCheck) fifoKeyFailed(finals map[string]*stressFinal, f *stressFinal) bool {
	for _, o := range finals {
		if o.name == f.name && o.key == f.key && o.state == stFailed && o.policy == string(PolicyKeyStrictFIFO) {
			return true
		}
	}
	return false
}

// checkRetryDelay checks a retry's start time against the job's retry delay and backoff.
func (c *stressCheck) checkRetryDelay(queue, id string, e *jobEvent) {
	r := e.oldRow
	got := e.row.startAfter.Sub(e.at).Seconds()
	lo, hi := float64(r.delay), float64(r.delay)
	if r.backoff {
		base := math.Max(float64(r.delay), 1)
		exp := math.Min(16, float64(r.oRC))
		lo, hi = base*math.Pow(2, exp), base*math.Pow(2, exp+1)
		if r.delayMax >= 0 {
			lo, hi = math.Min(lo, float64(r.delayMax)), math.Min(hi, float64(r.delayMax))
		}
	}
	if got < lo-0.001 || got > hi+0.001 {
		c.fail("retry delay", "%s job %s retry %d due in %.3fs, want %.3f to %.3f (delay %d backoff %v max %d)",
			queue, id, r.oRC, got, lo, hi, r.delay, r.backoff, r.delayMax)
	}
}

// checkDeadLetters checks, per transaction, that each job failed for good with a dead letter queue
// has exactly one copy there, carrying its id and retry count, and that every copy has such a job.
func (c *stressCheck) checkDeadLetters(events map[string][]*jobEvent) {
	type failure struct {
		id, dlq string
		rc      int
	}
	failed := map[int64][]failure{}
	copies := map[int64][]*auditRow{}
	for id, evs := range events {
		for _, e := range evs {
			if e.kind == "replace" && e.new.state == stFailed && e.row.deadLetter != "" {
				failed[e.tx] = append(failed[e.tx], failure{id, e.row.deadLetter, e.new.rc})
			}
			if e.kind == "insert" && e.row.srcID != "" {
				copies[e.tx] = append(copies[e.tx], e.row)
			}
		}
	}
	dlqCopies := 0
	for tx, fs := range failed {
		for _, f := range fs {
			n := 0
			for _, cp := range copies[tx] {
				if cp.srcID == f.id {
					n++
					if cp.name != f.dlq || cp.srcRC != f.rc {
						c.fail("dead letter", "copy of job %s went to %s with source retry count %d, want %s and %d", f.id, cp.name, cp.srcRC, f.dlq, f.rc)
					}
				}
			}
			if n != 1 {
				c.fail("dead letter", "job %s failed for good with dead letter queue %s and has %d copies there", f.id, f.dlq, n)
			}
			dlqCopies += n
		}
	}
	for tx, cps := range copies {
		for _, cp := range cps {
			if !slices.ContainsFunc(failed[tx], func(f failure) bool { return f.id == cp.srcID }) {
				c.fail("dead letter", "dead letter copy %s of job %s has no failure in its transaction", cp.id, cp.srcID)
			}
		}
	}
	c.w.counts["dead_letter_copies"] = dlqCopies
}

// checkRuns matches claims and handler runs. Every claim that was not given back reached exactly
// one handler (a worker's or a manual fetch), with the attempt the claim set; a claim given back
// reached none; no handler ran a job without a claim. Two runs of one job overlap only when the
// earlier one's claim was taken from it (it expired, timed out, or a by-id op ended it), and the
// later one runs a later attempt.
func (c *stressCheck) checkRuns(claims []*stressClaim) {
	w := c.w
	type key struct {
		id      string
		attempt int
	}
	runs := map[key][]*stressRun{}
	for _, r := range w.tr.runs {
		for _, j := range r.jobs {
			runs[key{j.id, j.attempt}] = append(runs[key{j.id, j.attempt}], r)
		}
	}
	byKey := map[key][]*stressClaim{}
	for _, cl := range claims {
		k := key{cl.id, cl.attempt}
		byKey[k] = append(byKey[k], cl)
		switch cl.endKind {
		case "":
			c.fail("claim", "%s job %s attempt %d is still claimed", cl.queue, cl.id, cl.attempt)
		case "reclaim":
			c.fail("claim", "%s job %s attempt %d was claimed again while active", cl.queue, cl.id, cl.attempt)
		}
	}
	takeovers := 0
	for k, cls := range byKey {
		var kept []*stressClaim
		for _, cl := range cls {
			if cl.endKind != "restore" {
				kept = append(kept, cl)
			}
		}
		rs := runs[k]
		switch {
		case len(kept) > 1:
			c.fail("claim", "%s job %s attempt %d was claimed %d times without a give-back between", cls[0].queue, k.id, k.attempt, len(kept))
		case len(kept) == 1 && len(rs) == 0 && c.settledBeforeGiveBack(kept[0]):
			// A job settled by id between its claim and a group give-back stays settled and is left
			// out of the batch, so no handler sees it.
			w.counts["settled_before_give_back"]++
		case len(kept) == 1 && len(rs) != 1:
			c.fail("claim", "%s job %s attempt %d was claimed (ended by %s) and reached %d handlers\n%s", cls[0].queue, k.id, k.attempt, kept[0].endKind, len(rs), c.timeline(k.id))
		case len(kept) == 0 && len(rs) > 0:
			c.fail("claim", "%s job %s attempt %d was given back and still reached a handler (%s)", cls[0].queue, k.id, k.attempt, rs[0].tag)
		case len(kept) == 1:
			kept[0].run = rs[0]
			if !c.live(kept[0]) {
				takeovers++
			}
		}
		delete(runs, k)
	}
	for k, rs := range runs {
		c.fail("claim", "job %s attempt %d reached handler %s without a claim", k.id, k.attempt, rs[0].tag)
	}
	w.counts["claims"] = len(claims)
	w.counts["claims_taken_over"] = takeovers

	liveOf := map[*stressRun]map[string]bool{}
	for _, cl := range claims {
		if cl.run != nil {
			if liveOf[cl.run] == nil {
				liveOf[cl.run] = map[string]bool{}
			}
			liveOf[cl.run][cl.id] = c.live(cl)
		}
	}
	for _, pair := range w.tr.overlaps {
		e, l := pair[0], pair[1]
		for _, je := range e.jobs {
			for _, jl := range l.jobs {
				if je.id != jl.id {
					continue
				}
				if liveOf[e][je.id] {
					c.fail("two handlers at once", "job %s ran in %s (attempt %d) and %s (attempt %d) at once, and %s still held its claim",
						je.id, e.tag, je.attempt, l.tag, jl.attempt, e.tag)
				}
				if jl.attempt <= je.attempt {
					c.fail("two handlers at once", "job %s ran attempt %d in %s while %s ran attempt %d", je.id, jl.attempt, l.tag, e.tag, je.attempt)
				}
			}
		}
	}
	w.counts["overlapping_runs"] = len(w.tr.overlaps)
}

// live says whether a claim's run held it until the run's own settle: the settle carries the run's
// tag (a worker's output or error, a manual fetcher's complete or fail), or the manual fetcher's
// fenced cancel or delete reported it settled. Only then does the run's interval lie inside the
// claim.
func (c *stressCheck) live(cl *stressClaim) bool {
	if cl.run == nil || cl.end == nil {
		return false
	}
	if cl.run.work < 0 {
		return cl.run.manualSettled[cl.id]
	}
	return slices.Contains(tagsOf(cl.end.row.output), cl.run.tag)
}

// checkSettles checks every settle against the claims it ended. A complete or fail stores a tag
// naming who settled it: a run, a late settle from a handler, or a by-id op. A tag on a claim's
// end must belong to that claim: the run that held this attempt, or a fenced settle given this
// attempt. A settle that reported a job settled must have ended a claim of it, and one that
// reported it not settled must have changed nothing. A complete or fail without a tag is one
// abay made itself (expiry, handler timeout, Stop), never a complete. A claim ended by a cancel or
// a delete had such an op issued on it.
func (c *stressCheck) checkSettles(events map[string][]*jobEvent, claims []*stressClaim) {
	w := c.w
	runsByTag := map[string]*stressRun{}
	for _, r := range w.tr.runs {
		runsByTag[r.tag] = r
	}
	settlesByTag := map[string]*stressSettleRec{}
	for _, s := range w.ledger.settles {
		if s.tag != "" && s.kind != "touch" {
			settlesByTag[s.tag] = s
		}
	}
	landed := map[string]map[string]bool{} // tag -> job ids its transitions settled
	for _, cl := range claims {
		if cl.end == nil {
			continue
		}
		out := cl.end.row.output
		tags := tagsOf(out)
		switch cl.endKind {
		case "complete", "fail":
			if len(tags) == 0 {
				if cl.endKind == "complete" || !isSystemEnd(out) {
					c.fail("settle", "%s job %s attempt %d: %s with an output no settle of the test or abay wrote: %s", cl.queue, cl.id, cl.attempt, cl.endKind, out)
				}
				continue
			}
			if len(tags) > 1 {
				c.fail("settle", "%s job %s attempt %d: output carries several tags: %s", cl.queue, cl.id, cl.attempt, out)
			}
			tag := tags[0]
			if landed[tag] == nil {
				landed[tag] = map[string]bool{}
			}
			if landed[tag][cl.id] {
				c.fail("settle", "%s settled job %s twice", tag, cl.id)
			}
			landed[tag][cl.id] = true
			if r, ok := runsByTag[tag]; ok {
				if cl.run != r {
					c.fail("fencing", "%s job %s attempt %d was settled by run %s, which did not hold it", cl.queue, cl.id, cl.attempt, tag)
				}
				continue
			}
			s, ok := settlesByTag[tag]
			if !ok {
				c.fail("settle", "%s job %s: unknown tag %s", cl.queue, cl.id, tag)
				continue
			}
			if s.fenced {
				i := slices.Index(s.ids, cl.id)
				if i < 0 || s.attempts[i] != cl.attempt {
					c.fail("fencing", "%s job %s attempt %d was settled by %s, fetched at another attempt", cl.queue, cl.id, cl.attempt, tag)
				}
			}
		case "cancel":
			if !w.ledger.hadOp(cl.id, "cancel") && !c.manualSettled(cl, "cancel") {
				c.fail("settle", "%s job %s attempt %d was cancelled, and nothing of the test cancelled it", cl.queue, cl.id, cl.attempt)
			}
		case "delete":
			if !w.ledger.hadOp(cl.id, "delete") && !c.manualSettled(cl, "delete") {
				c.fail("settle", "%s job %s attempt %d was deleted while active, and nothing of the test deleted it", cl.queue, cl.id, cl.attempt)
			}
		}
	}
	// Queued jobs completed or failed by a by-id op carry its tag too.
	for id, evs := range events {
		for _, e := range evs {
			if (e.kind == "update" && e.new.state == stCompleted && e.old.state != stActive) ||
				(e.kind == "replace" && e.old.state != stActive) {
				for _, tag := range tagsOf(e.row.output) {
					if landed[tag] == nil {
						landed[tag] = map[string]bool{}
					}
					landed[tag][id] = true
				}
			}
		}
	}
	for _, s := range w.ledger.settles {
		if s.tag == "" || s.kind == "touch" {
			continue
		}
		got := landed[s.tag]
		for _, id := range s.settled {
			if !got[id] {
				c.fail("settle", "%s %s reported job %s settled, and no change of it carries its tag", s.kind, s.tag, id)
			}
		}
		for id := range got {
			if !slices.Contains(s.settled, id) {
				c.fail("late settle changed a job", "%s %s reported job %s not settled, and it changed it", s.kind, s.tag, id)
			}
		}
	}
	// A fenced touch that reported a job touched found that attempt claimed.
	claimed := map[string]bool{}
	for _, cl := range claims {
		claimed[fmt.Sprintf("%s:%d", cl.id, cl.attempt)] = true
	}
	for _, s := range w.ledger.settles {
		if s.kind != "touch" {
			continue
		}
		for i, id := range s.ids {
			if slices.Contains(s.settled, id) && !claimed[fmt.Sprintf("%s:%d", id, s.attempts[i])] {
				c.fail("fencing", "touch reported job %s attempt %d touched, and that attempt was never claimed", id, s.attempts[i])
			}
		}
	}
}

func (c *stressCheck) manualSettled(cl *stressClaim, kind string) bool {
	for _, s := range c.w.ledger.settles {
		if s.kind != kind || !slices.Contains(s.settled, cl.id) {
			continue
		}
		if i := slices.Index(s.ids, cl.id); i >= 0 && s.attempts[i] == cl.attempt {
			return true
		}
	}
	return false
}

// settledBeforeGiveBack says a claim on a queue with group concurrency was ended before its
// give-back, which then left it alone: by a producer's by-id operation, or by expiry when the
// give-back was held up past the job's expiry (waiting for a pool connection on a loaded runner).
func (c *stressCheck) settledBeforeGiveBack(cl *stressClaim) bool {
	if c.w.cfg.queue(cl.queue).groupMode == stressGroupsNone {
		return false
	}
	switch cl.endKind {
	case "fail":
		if cl.end != nil && strings.Contains(cl.end.row.output, "job timed out") {
			c.w.counts["expired_before_give_back"]++
			return true
		}
		return c.w.ledger.hadOp(cl.id, cl.endKind)
	case "cancel", "complete", "delete":
		return c.w.ledger.hadOp(cl.id, cl.endKind)
	}
	return false
}

// stressSpan is the time one job spent in a run.
type stressSpan struct {
	run        *stressRun
	job        stressRunJob
	start, end time.Duration
}

// checkLive checks the limits that must hold at every moment over the runs that held their
// claims throughout (live): on singleton, stately, exclusive and key_strict_fifo queues no two
// live runs of one key overlap; with GroupConcurrency the live runs of a group at any moment are
// at most the largest limit among their tiers (each was admitted under its own tier's limit with
// every earlier claim counted). With LocalGroupConcurrency every run of one Work call counts,
// live or not, since the call's count is held until its handler returns.
func (c *stressCheck) checkLive(claims []*stressClaim) {
	w := c.w
	keyed := map[string][]stressSpan{}
	grouped := map[string][]stressSpan{}
	local := map[string][]stressSpan{}
	live := 0
	for _, cl := range claims {
		r := cl.run
		if r == nil {
			continue
		}
		i := slices.IndexFunc(r.jobs, func(j stressRunJob) bool { return j.id == cl.id })
		sp := stressSpan{run: r, job: r.jobs[i], start: r.start, end: r.end}
		q := r.queue
		if q.groupMode == stressGroupsLocal && r.work >= 0 && sp.job.group != "" {
			k := fmt.Sprintf("%s work %d group %s", q.name, r.work, sp.job.group)
			local[k] = append(local[k], sp)
		}
		if !c.live(cl) {
			continue
		}
		live++
		switch q.policy {
		case PolicySingleton, PolicyStately, PolicyExclusive, PolicyKeyStrictFIFO:
			k := fmt.Sprintf("%s key %q", q.name, sp.job.key)
			keyed[k] = append(keyed[k], sp)
		}
		if q.groupMode == stressGroupsGlobal && sp.job.group != "" {
			k := fmt.Sprintf("%s group %s", q.name, sp.job.group)
			grouped[k] = append(grouped[k], sp)
		}
	}
	w.counts["live_claims"] = live
	limitOf := func(q *stressQueue, tier string) int {
		if l, ok := q.limit.Tiers[tier]; ok && tier != "" {
			return l
		}
		return q.limit.Default
	}
	over := func(category, k string, spans []stressSpan, limit func(stressSpan) int) {
		sort.Slice(spans, func(i, j int) bool { return spans[i].start < spans[j].start })
		var open []stressSpan
		for _, sp := range spans {
			open = slices.DeleteFunc(open, func(o stressSpan) bool { return o.end <= sp.start })
			open = append(open, sp)
			allowed := 0
			for _, o := range open {
				allowed = max(allowed, limit(o))
			}
			if len(open) > allowed {
				var names []string
				for _, o := range open {
					names = append(names, fmt.Sprintf("%s(job %s attempt %d tier %q %s-%s)", o.run.tag, o.job.id, o.job.attempt, o.job.tier, o.start, o.end))
				}
				c.fail(category, "%s: %d runs at once, limit %d: %s", k, len(open), allowed, strings.Join(names, ", "))
			}
		}
	}
	for k, spans := range keyed {
		over("one run per key", k, spans, func(stressSpan) int { return 1 })
	}
	for k, spans := range grouped {
		q := spans[0].run.queue
		over("group concurrency", k, spans, func(s stressSpan) int { return limitOf(q, s.job.tier) })
	}
	for k, spans := range local {
		q := spans[0].run.queue
		over("local group concurrency", k, spans, func(s stressSpan) int { return limitOf(q, s.job.tier) })
	}
}

// checkFIFO checks that a key_strict_fifo key's jobs started in creation order: before a job is
// first claimed, every job of its key created before it (by created_on, then id, as the fetch
// orders them) has completed, been cancelled, failed or been deleted at least once. The producers
// send each key's jobs one after another, so creation order is also the order they became visible.
//
// A job failed by id while still queued is left out as the later job: the fail puts it in retry (or
// failed, and Retry puts it in retry), and a retry job is its key's head whatever its age, so it
// runs before older jobs of its key. That is the fetch's design (the retry of a job that ran must
// run before the jobs behind it), and a fail by id is the only way a job reaches retry unclaimed.
func (c *stressCheck) checkFIFO(events map[string][]*jobEvent) {
	q := c.w.cfg.queue("s.fifo")
	type fifoJob struct {
		id         string
		created    time.Time
		firstClaim int64
		done       int64 // seq of the first event that ended it, 0 for none
		jumped     bool  // failed while queued before its first claim
	}
	byKey := map[string][]*fifoJob{}
	for id, evs := range events {
		if evs[0].row.name != q.name {
			continue
		}
		j := &fifoJob{id: id, created: evs[0].row.createdOn}
		for _, e := range evs {
			if j.firstClaim == 0 && e.kind == "update" && e.new.state == stActive && queued(e.old.state) {
				j.firstClaim = e.seq
			}
			if j.firstClaim == 0 && e.kind == "replace" && queued(e.old.state) {
				j.jumped = true
			}
			if j.done == 0 && (e.kind == "delete" || terminal(e.new.state)) {
				j.done = e.seq
			}
		}
		byKey[evs[0].row.key] = append(byKey[evs[0].row.key], j)
	}
	for key, jobs := range byKey {
		sort.Slice(jobs, func(a, b int) bool {
			if !jobs[a].created.Equal(jobs[b].created) {
				return jobs[a].created.Before(jobs[b].created)
			}
			return jobs[a].id < jobs[b].id
		})
		for i, b := range jobs {
			if b.firstClaim == 0 || b.jumped {
				if b.jumped {
					c.w.counts["fifo_failed_while_queued"]++
				}
				continue
			}
			for _, a := range jobs[:i] {
				if a.done == 0 || a.done > b.firstClaim {
					c.fail("key_strict_fifo order", "key %s: job %s started (seq %d) before the earlier job %s finished (seq %d)%s%s",
						key, b.id, b.firstClaim, a.id, a.done, c.timeline(a.id), c.timeline(b.id))
				}
			}
		}
	}
}

// checkFlows checks that a flow child is unblocked only after every parent completed, and that a
// child still blocked at the end has a parent that never completed or was deleted.
func (c *stressCheck) checkFlows(events map[string][]*jobEvent) {
	completedAt := func(id string) int64 {
		for _, e := range events[id] {
			if e.new.state == stCompleted {
				return e.seq
			}
		}
		return 0
	}
	deleted := func(id string) bool {
		evs := events[id]
		return len(evs) == 0 || evs[len(evs)-1].kind == "delete"
	}
	released := 0
	for _, f := range c.w.ledger.flows {
		evs := events[f.child]
		var unblock int64
		for _, e := range evs {
			if e.kind == "update" && e.old.blocked && !e.new.blocked {
				unblock = e.seq
				break
			}
		}
		last := evs[len(evs)-1]
		if unblock != 0 {
			released++
			for _, p := range f.parents {
				if at := completedAt(p); at == 0 || at > unblock {
					c.fail("flow", "child %s was unblocked (seq %d) before parent %s completed (seq %d)", f.child, unblock, p, at)
				}
			}
			continue
		}
		if last.kind == "delete" || !last.new.blocked {
			continue
		}
		explained := false
		for _, p := range f.parents {
			if completedAt(p) == 0 || deleted(p) {
				explained = true
			}
		}
		if !explained {
			var lines strings.Builder
			lines.WriteString(c.timeline(f.child))
			for _, p := range f.parents {
				lines.WriteString(c.timeline(p))
			}
			c.fail("flow", "child %s is still blocked, and all its parents completed: %v%s", f.child, f.parents, lines.String())
		}
	}
	c.w.counts["flow_children_released"] = released
}
