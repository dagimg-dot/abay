package compat

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/dagimg-dot/abay"
)

// rawID marks a job id in a result before it is turned into a label, which needs the snapshot
// taken after the op (a dead letter copy gets its label there).
type rawID string

// labelUUID is the id a generator label stands for, the same on both sides.
func labelUUID(label string) string {
	if label == badID {
		return badID
	}
	sum := sha256.Sum256([]byte("abay-compat:" + label))
	b := sum[:16]
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	h := hex.EncodeToString(b)
	return h[:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
}

// ids maps labels to one side's job ids and back.
type ids struct {
	byLabel map[string]string
	byID    map[string]string
	// tries is the retry count of each label's last fetch on this side, for fenced settles.
	tries map[string]int
}

func newIDs() *ids {
	return &ids{byLabel: map[string]string{}, byID: map[string]string{}, tries: map[string]int{}}
}

func (m *ids) id(label string) string {
	if id, ok := m.byLabel[label]; ok {
		return id
	}
	return labelUUID(label)
}

func (m *ids) idList(labels []string) []string {
	out := make([]string, len(labels))
	for i, l := range labels {
		out[i] = m.id(l)
	}
	return out
}

func (m *ids) set(label, id string) {
	m.byLabel[label] = id
	m.byID[id] = label
}

// errorKind classifies an error the same way for both sides, so an invalid op compares by what
// kind of refusal it got rather than by message.
func abayErrorKind(err error) string {
	var pg *pgconn.PgError
	switch {
	case errors.Is(err, abay.ErrQueueNotFound):
		return "queue not found"
	case errors.Is(err, abay.ErrInvalidArgument):
		return "invalid argument"
	case errors.Is(err, abay.ErrQueueInUse):
		return "queue in use"
	case errors.Is(err, abay.ErrFlowRefused):
		return "flow refused"
	case errors.As(err, &pg):
		return "sqlstate " + pg.Code
	}
	return "error: " + err.Error()
}

func bossErrorKind(e *jsError) string {
	switch {
	case e.Code != nil && *e.Code == "PGBOSS_QUEUE_NOT_FOUND":
		return "queue not found"
	case e.Name == "AggregateError" && len(e.Causes) > 0:
		// publish collects the error of each subscribed queue's send as "<queue>: <message>".
		// The harness runs publish only when every send would fail the same way or none would,
		// so the kind of the first names them all.
		_, msg, _ := strings.Cut(e.Causes[0], ": ")
		return bossErrorKind(&jsError{Message: msg})
	case e.Name == "AssertionError":
		return "invalid argument"
	case strings.HasPrefix(e.Message, "Dead letter queue ") && strings.HasSuffix(e.Message, " does not exist"):
		// A job's deadLetter naming a queue that does not exist; abay's ErrQueueNotFound.
		return "queue not found"
	case strings.HasPrefix(e.Message, "one or more jobs could not be created"):
		// flow() when a queue refused one of its jobs; abay's ErrFlowRefused.
		return "flow refused"
	case strings.HasPrefix(e.Message, "duplicate job id in insert batch"):
		return "invalid argument"
	case strings.Contains(e.Message, "queues require a singletonKey"):
		// send or insert without a key on a key_strict_fifo queue; abay's ErrInvalidArgument.
		return "invalid argument"
	case strings.Contains(e.Message, "was not deleted:") && strings.Contains(e.Message, "dead letter queue"):
		// deleteQueue refusing a queue that a queue or a job dead letters into; abay's
		// ErrQueueInUse.
		return "queue in use"
	case e.Code != nil && len(*e.Code) == 5:
		return "sqlstate " + *e.Code
	}
	return "error: " + e.Message
}

func errResult(kind string) map[string]any { return map[string]any{"error": kind} }

// equateRefusals checks each side's own answer to an op with a malformed id and makes them compare
// equal. abay checks every id is a uuid in Go, before it looks the queue up, and refuses a malformed
// one with ErrInvalidArgument. pg-boss looks the queue up first and then lets PostgreSQL reject the
// id (SQLSTATE 22P02). pg-boss's update compares the id with each row of the queue's table
// (job.id = (data->>'id')::uuid), so on a table with no rows the cast never runs and the call
// updates nothing. docs/DESIGN.md ("Side-by-side tests against pg-boss") keeps abay's answer as an
// intentional difference. Any other answer on either side is left as it is and diverges.
func equateRefusals(op Op, a, b any) (any, any) {
	if !slices.Contains(op.Targets, badID) {
		return a, b
	}
	abayRefused := func(v any) bool {
		m, ok := v.(map[string]any)
		return ok && m["error"] == "invalid argument"
	}
	bossRefused := func(v any) bool {
		m, ok := v.(map[string]any)
		return ok && (m["error"] == "queue not found" || m["error"] == "sqlstate 22P02")
	}
	updatedNothing := func(v any) bool {
		m, ok := v.(map[string]any)
		return ok && op.Kind == opUpdate && m["error"] == nil && fmt.Sprint(m["updated"]) == "0"
	}
	if abayRefused(a) && (bossRefused(b) || updatedNothing(b)) {
		return errResult("refused: malformed id"), errResult("refused: malformed id")
	}
	return a, b
}

// equateSuperviseUnknown checks each side's own answer to supervise of a queue that does not exist
// and makes them compare equal. abay's Supervise refuses it with ErrQueueNotFound, as its doc
// comment says; pg-boss's supervise(name) reads no queue for the name and runs a pass over nothing.
// docs/DESIGN.md ("Side-by-side tests against pg-boss") keeps abay's answer as an intentional
// difference. Any other pair of answers is left as it is and diverges.
func equateSuperviseUnknown(op Op, a, b any) (any, any) {
	if op.Kind != opSupervise || op.Queue == "" {
		return a, b
	}
	am, _ := a.(map[string]any)
	bm, _ := b.(map[string]any)
	if am["error"] == "queue not found" && bm["ok"] == true {
		return bm, bm
	}
	return a, b
}

// ---- abay ----

type abaySide struct {
	c   *abay.Client
	ids *ids
}

func secs(n int) time.Duration { return time.Duration(n) * time.Second }

func secsPtr(p *int) *time.Duration {
	if p == nil {
		return nil
	}
	return ptr(secs(*p))
}

func abayQueueOptions(s *QueueSpec) abay.QueueOptions {
	return abay.QueueOptions{
		Policy:           abay.Policy(s.Policy),
		Partition:        s.Partition,
		DeadLetter:       s.DeadLetter,
		RetryLimit:       s.RetryLimit,
		RetryDelay:       secs(s.RetryDelay),
		RetryBackoff:     s.RetryBackoff,
		RetryDelayMax:    secsPtr(s.RetryDelayMax),
		ExpireIn:         secs(s.ExpireIn),
		Retention:        secs(s.Retention),
		DeleteAfter:      secsPtr(s.DeleteAfter),
		Heartbeat:        secs(s.Heartbeat),
		WarningQueueSize: s.WarningQueueSize,
		Notify:           s.Notify,
	}
}

func abayUpdateOptions(u *UpdateQueueSpec) abay.UpdateQueueOptions {
	return abay.UpdateQueueOptions{
		RetryLimit:         u.RetryLimit,
		RetryDelay:         secsPtr(u.RetryDelay),
		RetryBackoff:       u.RetryBackoff,
		RetryDelayMax:      secsPtr(u.RetryDelayMax),
		ClearRetryDelayMax: u.ClearRetryDelayMax,
		ExpireIn:           secsPtr(u.ExpireIn),
		Retention:          secsPtr(u.Retention),
		DeleteAfter:        secsPtr(u.DeleteAfter),
		Heartbeat:          secsPtr(u.Heartbeat),
		ClearHeartbeat:     u.ClearHeartbeat,
		WarningQueueSize:   u.WarningQueueSize,
		Notify:             u.Notify,
		DeadLetter:         u.DeadLetter,
		ClearDeadLetter:    u.ClearDeadLetter,
	}
}

func (s *abaySide) jobInsert(j JobSpec) abay.JobInsert {
	in := abay.JobInsert{
		ID:            s.ids.id(j.Label),
		Priority:      j.Priority,
		StartAfter:    secs(j.StartAfter),
		SingletonKey:  j.Key,
		Throttle:      secs(j.Throttle),
		DeadLetter:    j.DeadLetter,
		RetryLimit:    j.RetryLimit,
		RetryDelay:    secsPtr(j.RetryDelay),
		RetryBackoff:  j.RetryBackoff,
		RetryDelayMax: secsPtr(j.RetryDelayMax),
		ExpireIn:      secs(j.ExpireIn),
		Retention:     secs(j.Retention),
		DeleteAfter:   secsPtr(j.DeleteAfter),
		Heartbeat:     secs(j.Heartbeat),
	}
	if j.Data != nil {
		in.Data = j.Data
	}
	if j.GroupID != "" {
		in.Group = &abay.Group{ID: j.GroupID, Tier: j.GroupTier}
	}
	return in
}

func (s *abaySide) sendOptions(j JobSpec) abay.SendOptions {
	in := s.jobInsert(j)
	return abay.SendOptions{
		ID: in.ID, Priority: in.Priority, StartAfter: in.StartAfter, SingletonKey: in.SingletonKey,
		Throttle: in.Throttle, Debounce: j.Debounce, Group: in.Group, DeadLetter: in.DeadLetter,
		RetryLimit: in.RetryLimit, RetryDelay: in.RetryDelay, RetryBackoff: in.RetryBackoff,
		RetryDelayMax: in.RetryDelayMax, ExpireIn: in.ExpireIn, Retention: in.Retention,
		DeleteAfter: in.DeleteAfter, Heartbeat: in.Heartbeat,
	}
}

func (s *abaySide) fencedJobs(op Op) []*abay.Job {
	jobs := make([]*abay.Job, len(op.Targets))
	for i, l := range op.Targets {
		try := s.ids.tries[l]
		if op.Stale {
			try++
		}
		jobs[i] = &abay.Job{ID: s.ids.id(l), RetryCount: try}
	}
	return jobs
}

func settleResult(r abay.SettleResult, err error) any {
	// abay reports a fenced settle that missed some of its jobs as ErrNotSettled with the result,
	// where pg-boss returns the result alone (docs/DESIGN.md D5, "Settling nothing is an error").
	if err != nil && !errors.Is(err, abay.ErrNotSettled) {
		return errResult(abayErrorKind(err))
	}
	out := map[string]any{"requested": r.Requested, "affected": r.Affected}
	if r.Settled != nil {
		out["settled"] = rawIDs(r.Settled)
	}
	return out
}

func rawIDs(xs []string) []any {
	out := make([]any, len(xs))
	for i, x := range xs {
		out[i] = rawID(x)
	}
	return out
}

func (s *abaySide) run(ctx context.Context, op Op) (any, error) {
	c := s.c
	switch op.Kind {
	case opCreateQueue:
		return unitResult(c.CreateQueue(ctx, op.Queue, abayQueueOptions(op.Create))), nil
	case opUpdateQueue:
		return unitResult(c.UpdateQueue(ctx, op.Queue, abayUpdateOptions(op.Update))), nil
	case opDeleteQueue:
		return unitResult(c.DeleteQueue(ctx, op.Queue)), nil
	case opPauseQueue:
		return unitResult(c.PauseQueue(ctx, op.Queue)), nil
	case opResumeQueue:
		return unitResult(c.ResumeQueue(ctx, op.Queue)), nil
	case opGetQueue:
		q, err := c.GetQueue(ctx, op.Queue)
		if err != nil {
			return errResult(abayErrorKind(err)), nil
		}
		return abayQueueResult(q), nil
	case opSend:
		j := op.Jobs[0]
		var data any
		if j.Data != nil {
			data = j.Data
		}
		id, err := c.Send(ctx, op.Queue, data, s.sendOptions(j))
		if err != nil {
			return errResult(abayErrorKind(err)), nil
		}
		if id == "" {
			return map[string]any{"id": nil}, nil
		}
		return map[string]any{"id": rawID(id)}, nil
	case opInsert:
		jobs := make([]abay.JobInsert, len(op.Jobs))
		for i, j := range op.Jobs {
			jobs[i] = s.jobInsert(j)
		}
		got, err := c.Insert(ctx, op.Queue, jobs, abay.InsertOptions{})
		if err != nil {
			return errResult(abayErrorKind(err)), nil
		}
		return map[string]any{"ids": rawIDs(got)}, nil
	case opFetch:
		var group *abay.GroupLimit
		if op.Group > 0 {
			group = &abay.GroupLimit{Default: op.Group}
		}
		jobs, err := c.Fetch(ctx, op.Queue, abay.FetchOptions{
			BatchSize: op.Batch, IncludeMetadata: op.Meta, IgnoreStartAfter: op.IgnoreStartAfter,
			MinPriority: op.MinPriority, MaxPriority: op.MaxPriority, GroupConcurrency: group,
		})
		if err != nil {
			return errResult(abayErrorKind(err)), nil
		}
		out := make([]any, len(jobs))
		for i, j := range jobs {
			out[i] = abayJobResult(j, op.Meta)
			s.ids.tries[s.ids.byID[j.ID]] = j.RetryCount
		}
		return map[string]any{"jobs": out}, nil
	case opComplete:
		var output any
		if op.HasOutput {
			output = op.Output
		}
		opts := abay.CompleteOptions{IncludeQueued: op.IncludeQueued}
		if op.Fenced {
			return settleResult(c.Complete(ctx, op.Queue, s.fencedJobs(op), output, opts)), nil
		}
		return settleResult(c.CompleteByID(ctx, op.Queue, s.ids.idList(op.Targets), output, opts)), nil
	case opFail:
		var output any
		if op.HasOutput {
			output = op.Output
		}
		if op.Fenced {
			return settleResult(c.Fail(ctx, op.Queue, s.fencedJobs(op), output, abay.SettleOptions{})), nil
		}
		return settleResult(c.FailByID(ctx, op.Queue, s.ids.idList(op.Targets), output, abay.SettleOptions{})), nil
	case opCancel:
		if op.Fenced {
			return settleResult(c.Cancel(ctx, op.Queue, s.fencedJobs(op), abay.SettleOptions{})), nil
		}
		return settleResult(c.CancelByID(ctx, op.Queue, s.ids.idList(op.Targets), abay.SettleOptions{})), nil
	case opDeleteJob:
		if op.Fenced {
			return settleResult(c.DeleteJob(ctx, op.Queue, s.fencedJobs(op), abay.SettleOptions{})), nil
		}
		return settleResult(c.DeleteJobByID(ctx, op.Queue, s.ids.idList(op.Targets), abay.SettleOptions{})), nil
	case opTouch:
		if op.Fenced {
			return settleResult(c.Touch(ctx, op.Queue, s.fencedJobs(op), abay.SettleOptions{})), nil
		}
		return settleResult(c.TouchByID(ctx, op.Queue, s.ids.idList(op.Targets), abay.SettleOptions{})), nil
	case opResume:
		return settleResult(c.Resume(ctx, op.Queue, s.ids.idList(op.Targets), abay.SettleOptions{})), nil
	case opRetry:
		return settleResult(c.Retry(ctx, op.Queue, s.ids.idList(op.Targets), abay.SettleOptions{})), nil
	case opGetJob:
		j, err := c.GetJob(ctx, op.Queue, s.ids.id(op.Targets[0]), abay.GetJobOptions{})
		if err != nil {
			return errResult(abayErrorKind(err)), nil
		}
		if j == nil {
			return map[string]any{"job": nil}, nil
		}
		return map[string]any{"job": abayJobResult(j, true)}, nil
	case opFindJobs:
		jobs, err := c.FindJobs(ctx, op.Queue, abay.FindJobsOptions{Key: op.Key, Queued: op.Queued})
		if err != nil {
			return errResult(abayErrorKind(err)), nil
		}
		out := make([]any, len(jobs))
		for i, j := range jobs {
			out[i] = abayJobResult(j, true)
		}
		return map[string]any{"jobs": out}, nil
	case opSupervise:
		var err error
		if op.Queue == "" {
			err = c.Supervise(ctx)
		} else {
			err = c.Supervise(ctx, op.Queue)
		}
		return unitResult(err), nil
	case opUpdate:
		data, opts := s.edit(op)
		r, err := c.Update(ctx, op.Queue, data, opts)
		if err != nil {
			return errResult(abayErrorKind(err)), nil
		}
		return map[string]any{"ids": rawIDs(r.Jobs), "updated": r.Updated}, nil
	case opUpsert:
		data, opts := s.edit(op)
		r, err := c.Upsert(ctx, op.Queue, data, opts)
		if err != nil {
			return errResult(abayErrorKind(err)), nil
		}
		return map[string]any{"ids": rawIDs(r.Jobs), "updated": r.Updated, "inserted": r.Inserted}, nil
	case opSubscribe:
		return unitResult(c.Subscribe(ctx, op.Event, op.Queue, abay.SubscribeOptions{})), nil
	case opUnsubscribe:
		return unitResult(c.Unsubscribe(ctx, op.Event, op.Queue, abay.UnsubscribeOptions{})), nil
	case opPublish:
		j := op.Jobs[0]
		var data any
		if j.Data != nil {
			data = j.Data
		}
		// pg-boss's publish returns nothing, so only success or the kind of error compares.
		_, err := c.Publish(ctx, op.Event, data, s.sendOptions(j))
		return unitResult(err), nil
	case opRedrive:
		r, err := c.Redrive(ctx, op.Queue, abay.RedriveOptions{Destination: op.Destination, SourceName: op.SourceName, Limit: op.Limit})
		if err != nil {
			return errResult(abayErrorKind(err)), nil
		}
		// pg-boss's redrive returns the number of jobs moved; abay's also names them by
		// destination and counts the ones failed in place (docs/DESIGN.md, "Dead letter redrive").
		return map[string]any{"moved": r.Moved}, nil
	case opPreviewRedrive:
		r, err := c.PreviewRedrive(ctx, op.Queue, abay.RedriveOptions{Destination: op.Destination, SourceName: op.SourceName, Limit: op.Limit})
		if err != nil {
			return errResult(abayErrorKind(err)), nil
		}
		dests := map[string]any{}
		for _, d := range r.Destinations {
			dests[d.Name] = d.Count
		}
		return map[string]any{"total": r.Total, "unroutable": r.Unroutable, "destinations": dests}, nil
	case opFlow:
		jobs := make([]abay.FlowJob, len(op.Flow))
		for i, f := range op.Flow {
			jobs[i] = abay.FlowJob{Key: f.Ref, Queue: f.Queue, ID: s.ids.id(f.Label), Priority: f.Priority, SingletonKey: f.Key, DependsOn: f.DependsOn}
		}
		got, err := c.Flow(ctx, jobs, abay.FlowOptions{})
		if err != nil {
			return errResult(abayErrorKind(err)), nil
		}
		out := map[string]any{}
		for k, id := range got {
			out[k] = rawID(id)
		}
		return map[string]any{"refs": out}, nil
	case opResolveFlow:
		// pg-boss's resolveFlow returns nothing; abay's the number of parents passed on.
		_, err := c.ResolveFlow(ctx)
		return unitResult(err), nil
	case opGetQueues:
		qs, err := c.GetQueues(ctx, abay.GetQueuesOptions{})
		if err != nil {
			return errResult(abayErrorKind(err)), nil
		}
		var names []any
		for _, q := range qs {
			names = append(names, q.Name)
		}
		return map[string]any{"names": names}, nil
	}
	return nil, fmt.Errorf("abay side: unknown op %q", op.Kind)
}

// edit is an update or upsert's data and options. Untyped nil data keeps the payload, a typed nil
// map (JSON null) clears it.
func (s *abaySide) edit(op Op) (any, abay.UpdateOptions) {
	e := op.Edit
	var data any
	if e.SetData {
		data = e.Data
	}
	o := abay.UpdateOptions{
		Priority:    e.Priority,
		StartAfter:  secsPtr(e.StartAfter),
		DeadLetter:  e.DeadLetter,
		RetryLimit:  e.RetryLimit,
		RetryDelay:  secsPtr(e.RetryDelay),
		ExpireIn:    secs(e.ExpireIn),
		Retention:   secs(e.Retention),
		DeleteAfter: secsPtr(e.DeleteAfter),
		Heartbeat:   secsPtr(e.Heartbeat),
		Match:       abay.JobMatch(e.Match),
	}
	if e.ByKey {
		o.SingletonKey = e.Key
	} else {
		o.ID = s.ids.id(op.Targets[0])
	}
	if e.GroupID != "" {
		o.Group = &abay.Group{ID: e.GroupID, Tier: e.GroupTier}
	}
	return data, o
}

func unitResult(err error) any {
	if err != nil {
		return errResult(abayErrorKind(err))
	}
	return map[string]any{"ok": true}
}

// The job and queue results use one vocabulary for both sides: pg-boss's field names, seconds for
// durations, nil for none. abay's Go shape uses "" for a missing string (docs/DESIGN.md D5), so an
// empty string and null both read as nil here; the table snapshot compares the stored columns
// exactly.

func optString(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func optDuration(d *time.Duration) any {
	if d == nil {
		return nil
	}
	return int(*d / time.Second)
}

func jsonValue(b []byte) any {
	if b == nil {
		return nil
	}
	var v any
	if err := json.Unmarshal(b, &v); err != nil {
		return "invalid json: " + string(b)
	}
	return v
}

// apiTime is a timestamp of an API result. pg-boss returns JavaScript Dates, which hold
// milliseconds, so both sides are compared to the millisecond.
type apiTime time.Time

func abayTime(t *time.Time) any {
	if t == nil {
		return nil
	}
	return apiTime(t.UTC().Truncate(time.Millisecond))
}

func abayJobResult(j *abay.Job, meta bool) map[string]any {
	out := map[string]any{
		"id":               rawID(j.ID),
		"name":             j.Name,
		"data":             jsonValue(j.Data),
		"retryCount":       j.RetryCount,
		"expireInSeconds":  int(j.ExpireIn / time.Second),
		"heartbeatSeconds": optDuration(j.Heartbeat),
		"groupId":          optString(j.GroupID),
		"groupTier":        optString(j.GroupTier),
	}
	if !meta {
		return out
	}
	var sourceID, sourceRoot any
	if j.SourceID != "" {
		sourceID = rawID(j.SourceID)
	}
	if j.SourceRootID != "" {
		sourceRoot = rawID(j.SourceRootID)
	}
	var sourceRetry any
	if j.SourceRetryCount != nil {
		sourceRetry = *j.SourceRetryCount
	}
	for k, v := range map[string]any{
		"policy":              optString(string(j.Policy)),
		"state":               string(j.State),
		"priority":            j.Priority,
		"retryLimit":          j.RetryLimit,
		"retryDelay":          int(j.RetryDelay / time.Second),
		"retryBackoff":        j.RetryBackoff,
		"retryDelayMax":       optDuration(j.RetryDelayMax),
		"startAfter":          abayTime(&j.StartAfter),
		"startedOn":           abayTime(j.StartedOn),
		"singletonKey":        optString(j.SingletonKey),
		"singletonOn":         abayTime(j.SingletonOn),
		"deleteAfterSeconds":  int(j.DeleteAfter / time.Second),
		"heartbeatOn":         abayTime(j.HeartbeatOn),
		"createdOn":           abayTime(&j.CreatedOn),
		"completedOn":         abayTime(j.CompletedOn),
		"keepUntil":           abayTime(&j.KeepUntil),
		"deadLetter":          optString(j.DeadLetter),
		"blocked":             j.Blocked,
		"blocking":            j.Blocking,
		"pendingDependencies": j.PendingDependencies,
		"output":              jsonValue(j.Output),
		"sourceName":          optString(j.SourceName),
		"sourceId":            sourceID,
		"sourceCreatedOn":     abayTime(j.SourceCreatedOn),
		"sourceRetryCount":    sourceRetry,
		"sourceOutput":        jsonValue(j.SourceOutput),
		"sourceRootId":        sourceRoot,
	} {
		out[k] = v
	}
	return out
}

func intSlice(xs []int) any {
	if xs == nil {
		return nil
	}
	out := make([]any, len(xs))
	for i, x := range xs {
		out[i] = x
	}
	return out
}

func abayQueueResult(q *abay.Queue) any {
	if q == nil {
		return map[string]any{"queue": nil}
	}
	var singletons any
	if q.SingletonsActive != nil {
		xs := make([]any, len(q.SingletonsActive))
		for i, s := range q.SingletonsActive {
			xs[i] = optString(s) // "" is a job without a key, pg-boss's null
		}
		singletons = xs
	}
	var deltaSeconds, readyOldest any
	if q.DeltaSeconds != nil {
		deltaSeconds = *q.DeltaSeconds
	}
	if q.ReadyOldestSeconds != nil {
		readyOldest = *q.ReadyOldestSeconds
	}
	return map[string]any{"queue": map[string]any{
		"name":               q.Name,
		"policy":             string(q.Policy),
		"retryLimit":         q.RetryLimit,
		"retryDelay":         int(q.RetryDelay / time.Second),
		"retryBackoff":       q.RetryBackoff,
		"retryDelayMax":      optDuration(q.RetryDelayMax),
		"expireInSeconds":    int(q.ExpireIn / time.Second),
		"retentionSeconds":   int(q.Retention / time.Second),
		"deleteAfterSeconds": int(q.DeleteAfter / time.Second),
		"partition":          q.Partition,
		"heartbeatSeconds":   optDuration(q.Heartbeat),
		"notify":             q.Notify,
		"paused":             q.Paused,
		"pausedOn":           abayTime(q.PausedOn),
		"deadLetter":         optString(q.DeadLetter),
		"warningQueueSize":   q.WarningQueueSize,
		"deferredCount":      q.DeferredCount,
		"blockedCount":       q.BlockedCount,
		"queuedCount":        q.QueuedCount,
		"readyCount":         q.ReadyCount,
		"activeCount":        q.ActiveCount,
		"failedCount":        q.FailedCount,
		"totalCount":         q.TotalCount,
		"createdDelta":       q.CreatedDelta,
		"completedDelta":     q.CompletedDelta,
		"failedDelta":        q.FailedDelta,
		"deltaSeconds":       deltaSeconds,
		"deltaOn":            abayTime(q.DeltaOn),
		"waitBins":           intSlice(q.WaitBins),
		"runBins":            intSlice(q.RunBins),
		"readyOldestSeconds": readyOldest,
		"singletonsActive":   singletons,
		"table":              tableKind(q.Table),
		"createdOn":          abayTime(&q.CreatedOn),
		"updatedOn":          abayTime(&q.UpdatedOn),
	}}
}

// tableKind is a queue's table without the schema-specific part: a partition's name is a hash of
// the queue name in both, so it is compared as it is.
func tableKind(t string) any { return t }

// ---- pg-boss ----

type bossSide struct {
	b   *boss
	ids *ids
}

func bossQueueOptions(s *QueueSpec) map[string]any {
	o := map[string]any{}
	if s.Policy != "" {
		o["policy"] = s.Policy
	}
	if s.Partition {
		o["partition"] = true
	}
	if s.DeadLetter != "" {
		o["deadLetter"] = s.DeadLetter
	}
	if s.RetryLimit != nil {
		o["retryLimit"] = *s.RetryLimit
	}
	if s.RetryDelay != 0 {
		o["retryDelay"] = s.RetryDelay
	}
	if s.RetryBackoff {
		o["retryBackoff"] = true
	}
	if s.RetryDelayMax != nil {
		o["retryDelayMax"] = *s.RetryDelayMax
	}
	if s.ExpireIn != 0 {
		o["expireInSeconds"] = s.ExpireIn
	}
	if s.Retention != 0 {
		o["retentionSeconds"] = s.Retention
	}
	if s.DeleteAfter != nil {
		o["deleteAfterSeconds"] = *s.DeleteAfter
	}
	if s.Heartbeat != 0 {
		o["heartbeatSeconds"] = s.Heartbeat
	}
	if s.WarningQueueSize != 0 {
		o["warningQueueSize"] = s.WarningQueueSize
	}
	if s.Notify {
		o["notify"] = true
	}
	return o
}

func bossUpdateOptions(u *UpdateQueueSpec) map[string]any {
	o := map[string]any{}
	setInt := func(k string, p *int) {
		if p != nil {
			o[k] = *p
		}
	}
	setInt("retryLimit", u.RetryLimit)
	setInt("retryDelay", u.RetryDelay)
	if u.RetryBackoff != nil {
		o["retryBackoff"] = *u.RetryBackoff
	}
	setInt("retryDelayMax", u.RetryDelayMax)
	if u.ClearRetryDelayMax {
		o["retryDelayMax"] = nil
	}
	setInt("expireInSeconds", u.ExpireIn)
	setInt("retentionSeconds", u.Retention)
	setInt("deleteAfterSeconds", u.DeleteAfter)
	setInt("heartbeatSeconds", u.Heartbeat)
	if u.ClearHeartbeat {
		o["heartbeatSeconds"] = nil
	}
	setInt("warningQueueSize", u.WarningQueueSize)
	if u.Notify != nil {
		o["notify"] = *u.Notify
	}
	if u.DeadLetter != nil {
		o["deadLetter"] = *u.DeadLetter
	}
	if u.ClearDeadLetter {
		o["deadLetter"] = nil
	}
	return o
}

func (s *bossSide) jobOptions(j JobSpec, send bool) map[string]any {
	o := map[string]any{"id": s.ids.id(j.Label)}
	if j.Priority != 0 {
		o["priority"] = j.Priority
	}
	if j.StartAfter != 0 {
		o["startAfter"] = j.StartAfter
	}
	if j.Key != "" {
		o["singletonKey"] = j.Key
	}
	if j.Throttle != 0 {
		o["singletonSeconds"] = j.Throttle
		if send && j.Debounce {
			o["singletonNextSlot"] = true
		}
	}
	if j.GroupID != "" {
		g := map[string]any{"id": j.GroupID}
		if j.GroupTier != "" {
			g["tier"] = j.GroupTier
		}
		o["group"] = g
	}
	if j.DeadLetter != "" {
		o["deadLetter"] = j.DeadLetter
	}
	if j.RetryLimit != nil {
		o["retryLimit"] = *j.RetryLimit
	}
	if j.RetryDelay != nil {
		o["retryDelay"] = *j.RetryDelay
	}
	if j.RetryBackoff != nil {
		o["retryBackoff"] = *j.RetryBackoff
	}
	if j.RetryDelayMax != nil {
		o["retryDelayMax"] = *j.RetryDelayMax
	}
	if j.ExpireIn != 0 {
		o["expireInSeconds"] = j.ExpireIn
	}
	if j.Retention != 0 {
		o["retentionSeconds"] = j.Retention
	}
	if j.DeleteAfter != nil {
		o["deleteAfterSeconds"] = *j.DeleteAfter
	}
	if j.Heartbeat != 0 {
		o["heartbeatSeconds"] = j.Heartbeat
	}
	return o
}

func (s *bossSide) targets(op Op) any {
	if !op.Fenced {
		return s.ids.idList(op.Targets)
	}
	out := make([]any, len(op.Targets))
	for i, l := range op.Targets {
		try := s.ids.tries[l]
		if op.Stale {
			try++
		}
		out[i] = map[string]any{"id": s.ids.id(l), "retryCount": try}
	}
	return out
}

type bossCommandResponse struct {
	Requested int       `json:"requested"`
	Affected  int       `json:"affected"`
	Settled   *[]string `json:"settled"`
}

func bossSettleResult(raw json.RawMessage, jsErr *jsError, err error) (any, error) {
	if err != nil {
		return nil, err
	}
	if jsErr != nil {
		return errResult(bossErrorKind(jsErr)), nil
	}
	var r bossCommandResponse
	if err := json.Unmarshal(raw, &r); err != nil {
		return nil, fmt.Errorf("decode command response %s: %w", raw, err)
	}
	out := map[string]any{"requested": r.Requested, "affected": r.Affected}
	if r.Settled != nil {
		out["settled"] = rawIDs(*r.Settled)
	}
	return out, nil
}

func (s *bossSide) unit(method string, args ...any) (any, error) {
	_, jsErr, err := s.b.call(method, args...)
	if err != nil {
		return nil, err
	}
	if jsErr != nil {
		return errResult(bossErrorKind(jsErr)), nil
	}
	return map[string]any{"ok": true}, nil
}

func (s *bossSide) run(op Op) (any, error) {
	switch op.Kind {
	case opCreateQueue:
		return s.unit("createQueue", op.Queue, bossQueueOptions(op.Create))
	case opUpdateQueue:
		return s.unit("updateQueue", op.Queue, bossUpdateOptions(op.Update))
	case opDeleteQueue:
		return s.unit("deleteQueue", op.Queue)
	case opPauseQueue:
		return s.unit("pauseQueue", op.Queue)
	case opResumeQueue:
		return s.unit("resumeQueue", op.Queue)
	case opGetQueue:
		raw, jsErr, err := s.b.call("getQueue", op.Queue)
		if err != nil {
			return nil, err
		}
		if jsErr != nil {
			return errResult(bossErrorKind(jsErr)), nil
		}
		return bossQueueResult(raw)
	case opSend:
		j := op.Jobs[0]
		var data any
		if j.Data != nil {
			data = j.Data
		}
		raw, jsErr, err := s.b.call("send", op.Queue, data, s.jobOptions(j, true))
		if err != nil {
			return nil, err
		}
		if jsErr != nil {
			return errResult(bossErrorKind(jsErr)), nil
		}
		var id *string
		if err := json.Unmarshal(raw, &id); err != nil {
			return nil, err
		}
		if id == nil {
			return map[string]any{"id": nil}, nil
		}
		return map[string]any{"id": rawID(*id)}, nil
	case opInsert:
		jobs := make([]any, len(op.Jobs))
		for i, j := range op.Jobs {
			o := s.jobOptions(j, false)
			if j.Data != nil {
				o["data"] = j.Data
			}
			jobs[i] = o
		}
		raw, jsErr, err := s.b.call("insert", op.Queue, jobs, map[string]any{"returnId": true})
		if err != nil {
			return nil, err
		}
		if jsErr != nil {
			return errResult(bossErrorKind(jsErr)), nil
		}
		// pg-boss returns null when it inserted nothing, abay an empty slice; both mean no ids.
		var got []string
		if err := json.Unmarshal(raw, &got); err != nil {
			return nil, fmt.Errorf("decode insert result %s: %w", raw, err)
		}
		return map[string]any{"ids": rawIDs(got)}, nil
	case opFetch:
		o := map[string]any{"batchSize": op.Batch, "includeMetadata": op.Meta}
		if op.IgnoreStartAfter {
			o["ignoreStartAfter"] = true
		}
		if op.MinPriority != nil {
			o["minPriority"] = *op.MinPriority
		}
		if op.MaxPriority != nil {
			o["maxPriority"] = *op.MaxPriority
		}
		if op.Group > 0 {
			o["groupConcurrency"] = op.Group
		}
		raw, jsErr, err := s.b.call("fetch", op.Queue, o)
		if err != nil {
			return nil, err
		}
		if jsErr != nil {
			return errResult(bossErrorKind(jsErr)), nil
		}
		var jobs []map[string]any
		if err := json.Unmarshal(raw, &jobs); err != nil {
			return nil, fmt.Errorf("decode fetch result %s: %w", raw, err)
		}
		out := make([]any, len(jobs))
		for i, j := range jobs {
			out[i] = bossJobResult(j, op.Meta)
			id, _ := j["id"].(string)
			n, _ := j["retryCount"].(float64)
			s.ids.tries[s.ids.byID[id]] = int(n)
		}
		return map[string]any{"jobs": out}, nil
	case opComplete:
		var output any
		if op.HasOutput {
			output = op.Output
		}
		return bossSettleResult(s.b.call("complete", op.Queue, s.targets(op), output, map[string]any{"includeQueued": op.IncludeQueued}))
	case opFail:
		var output any
		if op.HasOutput {
			output = op.Output
		}
		return bossSettleResult(s.b.call("fail", op.Queue, s.targets(op), output))
	case opCancel:
		return bossSettleResult(s.b.call("cancel", op.Queue, s.targets(op)))
	case opDeleteJob:
		return bossSettleResult(s.b.call("deleteJob", op.Queue, s.targets(op)))
	case opTouch:
		return bossSettleResult(s.b.call("touch", op.Queue, s.targets(op)))
	case opResume:
		return bossSettleResult(s.b.call("resume", op.Queue, s.ids.idList(op.Targets)))
	case opRetry:
		return bossSettleResult(s.b.call("retry", op.Queue, s.ids.idList(op.Targets)))
	case opGetJob:
		raw, jsErr, err := s.b.call("getJobById", op.Queue, s.ids.id(op.Targets[0]))
		if err != nil {
			return nil, err
		}
		if jsErr != nil {
			return errResult(bossErrorKind(jsErr)), nil
		}
		var j map[string]any
		if err := json.Unmarshal(raw, &j); err != nil {
			return nil, err
		}
		if j == nil {
			return map[string]any{"job": nil}, nil
		}
		return map[string]any{"job": bossJobResult(j, true)}, nil
	case opFindJobs:
		o := map[string]any{}
		if op.Key != "" {
			o["key"] = op.Key
		}
		if op.Queued {
			o["queued"] = true
		}
		raw, jsErr, err := s.b.call("findJobs", op.Queue, o)
		if err != nil {
			return nil, err
		}
		if jsErr != nil {
			return errResult(bossErrorKind(jsErr)), nil
		}
		var jobs []map[string]any
		if err := json.Unmarshal(raw, &jobs); err != nil {
			return nil, err
		}
		out := make([]any, len(jobs))
		for i, j := range jobs {
			out[i] = bossJobResult(j, true)
		}
		return map[string]any{"jobs": out}, nil
	case opSupervise:
		if op.Queue == "" {
			return s.unit("supervise")
		}
		return s.unit("supervise", op.Queue)
	case opUpdate, opUpsert:
		data, opts := s.edit(op)
		raw, jsErr, err := s.b.call(op.Kind, op.Queue, data, opts)
		if err != nil {
			return nil, err
		}
		if jsErr != nil {
			return errResult(bossErrorKind(jsErr)), nil
		}
		var r struct {
			Jobs     []string `json:"jobs"`
			Updated  int      `json:"updated"`
			Inserted *int     `json:"inserted"`
		}
		if err := json.Unmarshal(raw, &r); err != nil {
			return nil, fmt.Errorf("decode %s result %s: %w", op.Kind, raw, err)
		}
		out := map[string]any{"ids": rawIDs(r.Jobs), "updated": r.Updated}
		if r.Inserted != nil {
			out["inserted"] = *r.Inserted
		}
		return out, nil
	case opSubscribe:
		r, err := s.unit("subscribe", op.Event, op.Queue)
		// subscribe() to a queue that does not exist fails on the subscription's foreign key;
		// abay looks the queue up first and returns ErrQueueNotFound.
		if m, ok := r.(map[string]any); ok && m["error"] == "sqlstate 23503" {
			r = errResult("queue not found")
		}
		return r, err
	case opUnsubscribe:
		return s.unit("unsubscribe", op.Event, op.Queue)
	case opPublish:
		j := op.Jobs[0]
		var data any
		if j.Data != nil {
			data = j.Data
		}
		return s.unit("publish", op.Event, data, s.jobOptions(j, true))
	case opRedrive, opPreviewRedrive:
		o := map[string]any{}
		if op.Destination != "" {
			o["destination"] = op.Destination
		}
		if op.SourceName != "" {
			o["sourceName"] = op.SourceName
		}
		if op.Limit != 0 {
			o["limit"] = op.Limit
		}
		raw, jsErr, err := s.b.call(op.Kind, op.Queue, o)
		if err != nil {
			return nil, err
		}
		if jsErr != nil {
			return errResult(bossErrorKind(jsErr)), nil
		}
		if op.Kind == opRedrive {
			var n int
			if err := json.Unmarshal(raw, &n); err != nil {
				return nil, fmt.Errorf("decode redrive result %s: %w", raw, err)
			}
			return map[string]any{"moved": n}, nil
		}
		var r struct {
			Total        int `json:"total"`
			Unroutable   int `json:"unroutable"`
			Destinations []struct {
				Name  string `json:"name"`
				Count int    `json:"count"`
			} `json:"destinations"`
		}
		if err := json.Unmarshal(raw, &r); err != nil {
			return nil, fmt.Errorf("decode previewRedrive result %s: %w", raw, err)
		}
		dests := map[string]any{}
		for _, d := range r.Destinations {
			dests[d.Name] = d.Count
		}
		return map[string]any{"total": r.Total, "unroutable": r.Unroutable, "destinations": dests}, nil
	case opFlow:
		jobs := make([]any, len(op.Flow))
		for i, f := range op.Flow {
			o := map[string]any{"id": s.ids.id(f.Label)}
			if f.Priority != 0 {
				o["priority"] = f.Priority
			}
			if f.Key != "" {
				o["singletonKey"] = f.Key
			}
			j := map[string]any{"ref": f.Ref, "name": f.Queue, "options": o}
			if len(f.DependsOn) > 0 {
				j["dependsOn"] = f.DependsOn
			}
			jobs[i] = j
		}
		raw, jsErr, err := s.b.call("flow", jobs)
		if err != nil {
			return nil, err
		}
		if jsErr != nil {
			return errResult(bossErrorKind(jsErr)), nil
		}
		var got map[string]string
		if err := json.Unmarshal(raw, &got); err != nil {
			return nil, fmt.Errorf("decode flow result %s: %w", raw, err)
		}
		out := map[string]any{}
		for k, id := range got {
			out[k] = rawID(id)
		}
		return map[string]any{"refs": out}, nil
	case opResolveFlow:
		return s.unit("resolveFlow")
	case opGetQueues:
		raw, jsErr, err := s.b.call("getQueues")
		if err != nil {
			return nil, err
		}
		if jsErr != nil {
			return errResult(bossErrorKind(jsErr)), nil
		}
		var qs []struct {
			Name string `json:"name"`
		}
		if err := json.Unmarshal(raw, &qs); err != nil {
			return nil, err
		}
		var names []any
		for _, q := range qs {
			names = append(names, q.Name)
		}
		return map[string]any{"names": names}, nil
	}
	return nil, fmt.Errorf("pg-boss side: unknown op %q", op.Kind)
}

// undefined is the driver's stand-in for JavaScript's undefined.
var undefined = map[string]any{"$undefined": true}

// edit is an update or upsert's data and options in pg-boss's shape: undefined data keeps the
// payload and null clears it; a null deadLetter or heartbeatSeconds clears the setting.
func (s *bossSide) edit(op Op) (any, map[string]any) {
	e := op.Edit
	var data any = undefined
	if e.SetData {
		data = nil
		if e.Data != nil {
			data = e.Data
		}
	}
	o := map[string]any{}
	if e.ByKey {
		o["singletonKey"] = e.Key
		if e.Match != "" {
			o["match"] = e.Match
		}
	} else {
		o["id"] = s.ids.id(op.Targets[0])
	}
	if e.Priority != nil {
		o["priority"] = *e.Priority
	}
	if e.StartAfter != nil {
		o["startAfter"] = *e.StartAfter
	}
	if e.GroupID != "" {
		g := map[string]any{"id": e.GroupID}
		if e.GroupTier != "" {
			g["tier"] = e.GroupTier
		}
		o["group"] = g
	}
	if e.DeadLetter != nil {
		if *e.DeadLetter == "" {
			o["deadLetter"] = nil
		} else {
			o["deadLetter"] = *e.DeadLetter
		}
	}
	if e.RetryLimit != nil {
		o["retryLimit"] = *e.RetryLimit
	}
	if e.RetryDelay != nil {
		o["retryDelay"] = *e.RetryDelay
	}
	if e.ExpireIn != 0 {
		o["expireInSeconds"] = e.ExpireIn
	}
	if e.Retention != 0 {
		o["retentionSeconds"] = e.Retention
	}
	if e.DeleteAfter != nil {
		o["deleteAfterSeconds"] = *e.DeleteAfter
	}
	if e.Heartbeat != nil {
		if *e.Heartbeat == 0 {
			o["heartbeatSeconds"] = nil
		} else {
			o["heartbeatSeconds"] = *e.Heartbeat
		}
	}
	return data, o
}

var bossJobMinFields = []string{"id", "name", "data", "retryCount", "expireInSeconds", "heartbeatSeconds", "groupId", "groupTier"}

var bossJobMetaFields = []string{"policy", "state", "priority", "retryLimit", "retryDelay", "retryBackoff", "retryDelayMax",
	"startAfter", "startedOn", "singletonKey", "singletonOn", "deleteAfterSeconds", "heartbeatOn", "createdOn", "completedOn",
	"keepUntil", "deadLetter", "blocked", "blocking", "pendingDependencies", "output", "sourceName", "sourceId",
	"sourceCreatedOn", "sourceRetryCount", "sourceOutput", "sourceRootId"}

var bossTimeFields = map[string]bool{"startAfter": true, "startedOn": true, "singletonOn": true, "heartbeatOn": true,
	"createdOn": true, "completedOn": true, "keepUntil": true, "sourceCreatedOn": true, "pausedOn": true, "deltaOn": true,
	"updatedOn": true}

var bossIDFields = map[string]bool{"id": true, "sourceId": true, "sourceRootId": true}

// bossValue turns one decoded field into the shared vocabulary.
func bossValue(k string, v any) any {
	switch {
	case v == nil:
		return nil
	case bossIDFields[k]:
		if s, ok := v.(string); ok {
			return rawID(s)
		}
	case bossTimeFields[k]:
		if s, ok := v.(string); ok {
			t, err := time.Parse(time.RFC3339Nano, s)
			if err != nil {
				return "invalid time: " + s
			}
			return apiTime(t.UTC())
		}
	case k == "data" || k == "output" || k == "sourceOutput":
		return v
	}
	if s, ok := v.(string); ok && s == "" {
		return nil
	}
	if f, ok := v.(float64); ok && f == float64(int(f)) {
		return int(f)
	}
	return v
}

func bossJobResult(j map[string]any, meta bool) map[string]any {
	out := map[string]any{}
	fields := bossJobMinFields
	if meta {
		fields = append(append([]string{}, bossJobMinFields...), bossJobMetaFields...)
	}
	for _, k := range fields {
		out[k] = bossValue(k, j[k])
	}
	return out
}

var bossQueueFields = []string{"name", "policy", "retryLimit", "retryDelay", "retryBackoff", "retryDelayMax", "expireInSeconds",
	"retentionSeconds", "deleteAfterSeconds", "partition", "heartbeatSeconds", "notify", "paused", "pausedOn", "deadLetter",
	"warningQueueSize", "deferredCount", "blockedCount", "queuedCount", "readyCount", "activeCount", "failedCount",
	"totalCount", "createdDelta", "completedDelta", "failedDelta", "deltaSeconds", "deltaOn", "waitBins", "runBins",
	"readyOldestSeconds", "singletonsActive", "table", "createdOn", "updatedOn"}

func bossQueueResult(raw json.RawMessage) (any, error) {
	var q map[string]any
	if err := json.Unmarshal(raw, &q); err != nil {
		return nil, err
	}
	if q == nil {
		return map[string]any{"queue": nil}, nil
	}
	out := map[string]any{}
	for _, k := range bossQueueFields {
		v := bossValue(k, q[k])
		if xs, ok := v.([]any); ok {
			norm := make([]any, len(xs))
			for i, x := range xs {
				norm[i] = bossValue("", x)
			}
			v = norm
		}
		out[k] = v
	}
	return map[string]any{"queue": out}, nil
}

// ---- normalizing a result ----

// normalize replaces the raw ids of a result with labels and the times with offsets from the
// sequence's start, and sorts what has no defined order, so the two sides' results can be compared
// as JSON.
func normalize(v any, m *ids, base time.Time) any {
	switch x := v.(type) {
	case rawID:
		if l, ok := m.byID[string(x)]; ok {
			return l
		}
		return "unlabelled:" + string(x)
	case apiTime:
		return fmt.Sprintf("t%+.3f", time.Time(x).Sub(base).Seconds())
	case map[string]any:
		out := make(map[string]any, len(x))
		for k, e := range x {
			out[k] = normalize(e, m, base)
		}
		// A batch's jobs, the ids a statement returns and a queue's active singleton keys (an
		// array_agg with no ORDER BY) come back in no defined order in either library, so they
		// are compared as sets.
		for _, k := range []string{"jobs", "ids", "settled", "singletonsActive"} {
			if xs, ok := out[k].([]any); ok && k != "jobs" {
				sortAny(xs)
			} else if ok {
				sort.SliceStable(xs, func(i, j int) bool { return jobKey(xs[i]) < jobKey(xs[j]) })
			}
		}
		return out
	case []any:
		out := make([]any, len(x))
		for i, e := range x {
			out[i] = normalize(e, m, base)
		}
		return out
	}
	return v
}

func jobKey(v any) string {
	if m, ok := v.(map[string]any); ok {
		if s, ok := m["id"].(string); ok {
			return s
		}
	}
	return ""
}

func sortAny(xs []any) {
	sort.SliceStable(xs, func(i, j int) bool { return fmt.Sprint(xs[i]) < fmt.Sprint(xs[j]) })
}

func canonicalJSON(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return "unmarshalable: " + err.Error()
	}
	return string(b)
}

// firstDiff names the first field where two normalized values differ, for the failure message.
func firstDiff(path string, a, b any) string {
	am, aok := a.(map[string]any)
	bm, bok := b.(map[string]any)
	if aok && bok {
		keys := map[string]bool{}
		for k := range am {
			keys[k] = true
		}
		for k := range bm {
			keys[k] = true
		}
		var ks []string
		for k := range keys {
			ks = append(ks, k)
		}
		sort.Strings(ks)
		for _, k := range ks {
			if d := firstDiff(path+"."+k, am[k], bm[k]); d != "" {
				return d
			}
		}
		return ""
	}
	as, aok := a.([]any)
	bs, bok := b.([]any)
	if aok && bok && len(as) == len(bs) {
		for i := range as {
			if d := firstDiff(fmt.Sprintf("%s[%d]", path, i), as[i], bs[i]); d != "" {
				return d
			}
		}
		return ""
	}
	if canonicalJSON(a) != canonicalJSON(b) {
		return fmt.Sprintf("%s: abay %s, pg-boss %s", strings.TrimPrefix(path, "."), canonicalJSON(a), canonicalJSON(b))
	}
	return ""
}
