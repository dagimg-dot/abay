package compat

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"sort"
	"strings"
)

// An Op is one step of a sequence. It names queues and jobs the same way for both sides: queues by
// name, jobs by label. A label is the generator's name for a job whose id it chose (j001, ...), or
// a name the harness derives for a job the queue created itself, such as a dead letter copy (see
// labeler). Each side maps a label to its own id when it runs the op.
type Op struct {
	Kind  string `json:"kind,omitempty"`
	Queue string `json:"queue,omitempty"`

	Create *QueueSpec       `json:"create,omitempty"`
	Update *UpdateQueueSpec `json:"update,omitempty"`
	Jobs   []JobSpec        `json:"jobs,omitempty"`

	// Targets are the labels a settle, resume, retry or read acts on.
	Targets []string `json:"targets,omitempty"`
	// Fenced settles the targets as fetched jobs, by id and the retry count of their last fetch.
	Fenced bool `json:"fenced,omitempty"`
	// Stale fences to one attempt past the last fetch, which no job holds.
	Stale         bool `json:"stale,omitempty"`
	Output        any  `json:"output,omitempty"`
	HasOutput     bool `json:"hasOutput,omitempty"`
	IncludeQueued bool `json:"includeQueued,omitempty"`

	Batch            int  `json:"batch,omitempty"`
	Meta             bool `json:"meta,omitempty"`
	IgnoreStartAfter bool `json:"ignoreStartAfter,omitempty"`
	MinPriority      *int `json:"minPriority,omitempty"`
	MaxPriority      *int `json:"maxPriority,omitempty"`

	// Group is a fetch's group concurrency limit; 0 is none.
	Group int `json:"group,omitempty"`

	Key    string `json:"key,omitempty"`
	Queued bool   `json:"queued,omitempty"`

	Seconds int `json:"seconds,omitempty"`

	// Edit is an update or upsert; Targets[0] is its id target when Edit.ByKey is false.
	Edit *EditSpec `json:"edit,omitempty"`
	// Event is a subscribe, unsubscribe or publish event; Jobs[0] is a publish's job.
	Event string `json:"event,omitempty"`
	// Flow is a flow's jobs.
	Flow []FlowSpec `json:"flow,omitempty"`
	// Destination and SourceName filter a redrive; Limit bounds it.
	Destination string `json:"destination,omitempty"`
	SourceName  string `json:"sourceName,omitempty"`
	Limit       int    `json:"limit,omitempty"`
}

// EditSpec is an update or upsert, in pg-boss's units. A nil field is left alone.
type EditSpec struct {
	ByKey bool   `json:"byKey,omitempty"`
	Key   string `json:"key,omitempty"`
	Match string `json:"match,omitempty"`
	// SetData passes Data, which clears the payload when nil.
	SetData     bool           `json:"setData,omitempty"`
	Data        map[string]any `json:"data,omitempty"`
	Priority    *int           `json:"priority,omitempty"`
	StartAfter  *int           `json:"startAfter,omitempty"`
	GroupID     string         `json:"groupId,omitempty"`
	GroupTier   string         `json:"groupTier,omitempty"`
	DeadLetter  *string        `json:"deadLetter,omitempty"`
	RetryLimit  *int           `json:"retryLimit,omitempty"`
	RetryDelay  *int           `json:"retryDelay,omitempty"`
	ExpireIn    int            `json:"expireIn,omitempty"`
	Retention   int            `json:"retention,omitempty"`
	DeleteAfter *int           `json:"deleteAfter,omitempty"`
	Heartbeat   *int           `json:"heartbeat,omitempty"`
}

// FlowSpec is one job of a flow: its key in the call, its queue and id, and the keys it depends on.
type FlowSpec struct {
	Ref       string   `json:"ref"`
	Queue     string   `json:"queue"`
	Label     string   `json:"label"`
	Priority  int      `json:"priority,omitempty"`
	Key       string   `json:"key,omitempty"`
	DependsOn []string `json:"dependsOn,omitempty"`
}

// QueueSpec is a queue's options, in pg-boss's units (seconds). A zero value is unset.
type QueueSpec struct {
	Policy           string `json:"policy,omitempty"`
	Partition        bool   `json:"partition,omitempty"`
	DeadLetter       string `json:"deadLetter,omitempty"`
	RetryLimit       *int   `json:"retryLimit,omitempty"`
	RetryDelay       int    `json:"retryDelay,omitempty"`
	RetryBackoff     bool   `json:"retryBackoff,omitempty"`
	RetryDelayMax    *int   `json:"retryDelayMax,omitempty"`
	ExpireIn         int    `json:"expireIn,omitempty"`
	Retention        int    `json:"retention,omitempty"`
	DeleteAfter      *int   `json:"deleteAfter,omitempty"`
	Heartbeat        int    `json:"heartbeat,omitempty"`
	WarningQueueSize int    `json:"warningQueueSize,omitempty"`
	Notify           bool   `json:"notify,omitempty"`
}

// UpdateQueueSpec is an updateQueue call. A nil field is left alone; a Clear field sets the value
// back to none (pg-boss's null).
type UpdateQueueSpec struct {
	RetryLimit         *int    `json:"retryLimit,omitempty"`
	RetryDelay         *int    `json:"retryDelay,omitempty"`
	RetryBackoff       *bool   `json:"retryBackoff,omitempty"`
	RetryDelayMax      *int    `json:"retryDelayMax,omitempty"`
	ClearRetryDelayMax bool    `json:"clearRetryDelayMax,omitempty"`
	ExpireIn           *int    `json:"expireIn,omitempty"`
	Retention          *int    `json:"retention,omitempty"`
	DeleteAfter        *int    `json:"deleteAfter,omitempty"`
	Heartbeat          *int    `json:"heartbeat,omitempty"`
	ClearHeartbeat     bool    `json:"clearHeartbeat,omitempty"`
	WarningQueueSize   *int    `json:"warningQueueSize,omitempty"`
	Notify             *bool   `json:"notify,omitempty"`
	DeadLetter         *string `json:"deadLetter,omitempty"`
	ClearDeadLetter    bool    `json:"clearDeadLetter,omitempty"`
}

// JobSpec is one job of a send or insert, in pg-boss's units. A zero value is unset.
type JobSpec struct {
	Label         string         `json:"label"`
	Data          map[string]any `json:"data,omitempty"`
	Priority      int            `json:"priority,omitempty"`
	StartAfter    int            `json:"startAfter,omitempty"`
	Key           string         `json:"key,omitempty"`
	Throttle      int            `json:"throttle,omitempty"`
	Debounce      bool           `json:"debounce,omitempty"`
	GroupID       string         `json:"groupId,omitempty"`
	GroupTier     string         `json:"groupTier,omitempty"`
	DeadLetter    string         `json:"deadLetter,omitempty"`
	RetryLimit    *int           `json:"retryLimit,omitempty"`
	RetryDelay    *int           `json:"retryDelay,omitempty"`
	RetryBackoff  *bool          `json:"retryBackoff,omitempty"`
	RetryDelayMax *int           `json:"retryDelayMax,omitempty"`
	ExpireIn      int            `json:"expireIn,omitempty"`
	Retention     int            `json:"retention,omitempty"`
	DeleteAfter   *int           `json:"deleteAfter,omitempty"`
	Heartbeat     int            `json:"heartbeat,omitempty"`
}

// String is the op as one readable line: its kind, queue and the rest as compact JSON.
func (o Op) String() string {
	rest := o
	rest.Kind, rest.Queue = "", ""
	b, _ := json.Marshal(rest)
	s := strings.TrimSpace(o.Kind + " " + o.Queue)
	if string(b) != "{}" {
		s += " " + string(b)
	}
	return s
}

func formatOps(ops []Op) string {
	var sb strings.Builder
	for i, op := range ops {
		fmt.Fprintf(&sb, "  %3d  %s\n", i, op)
	}
	return sb.String()
}

func ptr[T any](v T) *T { return &v }

// Op kinds.
const (
	opCreateQueue = "createQueue"
	opUpdateQueue = "updateQueue"
	opDeleteQueue = "deleteQueue"
	opPauseQueue  = "pauseQueue"
	opResumeQueue = "resumeQueue"
	opGetQueue    = "getQueue"
	opSend        = "send"
	opInsert      = "insert"
	opFetch       = "fetch"
	opComplete    = "complete"
	opFail        = "fail"
	opCancel      = "cancel"
	opResume      = "resume"
	opRetry       = "retry"
	opDeleteJob   = "deleteJob"
	opTouch       = "touch"
	opGetJob      = "getJobById"
	opFindJobs    = "findJobs"
	opAdvance     = "advance"
	opSupervise   = "supervise"

	opUpdate         = "update"
	opUpsert         = "upsert"
	opSubscribe      = "subscribe"
	opUnsubscribe    = "unsubscribe"
	opPublish        = "publish"
	opRedrive        = "redrive"
	opPreviewRedrive = "previewRedrive"
	opFlow           = "flow"
	opResolveFlow    = "resolveFlow"
	opGetQueues      = "getQueues"
)

var events = []string{"e0", "e1"}

// Names the generator uses. unknownQueue is never created, badID is not a uuid, and missingID is a
// uuid no job has.
const (
	unknownQueue = "nope"
	badID        = "not-a-uuid"
	missingID    = "missing"
	dlqName      = "dlq"
)

var queueNames = []string{"q0", "q1", "q2", "q3"}

var policies = []string{"standard", "short", "singleton", "stately", "exclusive", "key_strict_fifo"}

var singletonKeys = []string{"k0", "k1", "k2"}

// genState is what the generator knows about the abay side after the previous step: which queues
// exist and each job's queue and state. It only steers the choices; both sides run whatever it
// picks.
type genState struct {
	queues map[string]QueueSpec // name -> options it was created with
	jobs   []jobInfo
	labels int
}

type jobInfo struct {
	label, queue, state string
}

type generator struct {
	r *rand.Rand
}

func newGenerator(seed uint64) *generator {
	return &generator{r: rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))}
}

func (g *generator) intn(n int) int        { return g.r.IntN(n) }
func (g *generator) chance(p float64) bool { return g.r.Float64() < p }

func pick[T any](g *generator, xs []T) T { return xs[g.intn(len(xs))] }

// setup is the start of every sequence: a dead letter queue and two to four queues with random
// options. They are ops like any other, so the shrinker can drop them.
func (g *generator) setup() []Op {
	ops := []Op{{Kind: opCreateQueue, Queue: dlqName, Create: &QueueSpec{RetryLimit: ptr(0)}}}
	n := 2 + g.intn(3)
	for _, name := range queueNames[:n] {
		ops = append(ops, Op{Kind: opCreateQueue, Queue: name, Create: g.queueSpec()})
	}
	return ops
}

func (g *generator) queueSpec() *QueueSpec {
	s := &QueueSpec{Policy: pick(g, policies)}
	if g.chance(0.25) {
		s.Policy = "standard"
	}
	s.Partition = g.chance(0.3)
	if g.chance(0.5) {
		s.DeadLetter = dlqName
	}
	if g.chance(0.7) {
		s.RetryLimit = ptr(g.intn(4))
	}
	if g.chance(0.5) {
		s.RetryDelay = g.intn(6)
	}
	if g.chance(0.3) {
		s.RetryBackoff = true
		if g.chance(0.5) {
			s.RetryDelayMax = ptr(1 + g.intn(10))
		}
	}
	if g.chance(0.6) {
		s.ExpireIn = 5 + g.intn(40)
	}
	if g.chance(0.4) {
		s.Retention = 60 + g.intn(600)
	}
	if g.chance(0.4) {
		s.DeleteAfter = ptr(g.intn(400))
	}
	if g.chance(0.2) {
		s.Heartbeat = 10 + g.intn(20)
	}
	if g.chance(0.2) {
		s.WarningQueueSize = 1 + g.intn(5)
	}
	s.Notify = g.chance(0.3)
	return s
}

func (g *generator) updateSpec(st *genState) *UpdateQueueSpec {
	u := &UpdateQueueSpec{}
	for n := 1 + g.intn(3); n > 0; n-- {
		switch g.intn(11) {
		case 0:
			u.RetryLimit = ptr(g.intn(4))
		case 1:
			u.RetryDelay = ptr(g.intn(6))
		case 2:
			u.RetryBackoff = ptr(g.chance(0.5))
		case 3:
			if g.chance(0.5) {
				u.RetryDelayMax, u.ClearRetryDelayMax = ptr(1+g.intn(10)), false
			} else {
				u.RetryDelayMax, u.ClearRetryDelayMax = nil, true
			}
		case 4:
			u.ExpireIn = ptr(5 + g.intn(40))
		case 5:
			u.Retention = ptr(60 + g.intn(600))
		case 6:
			u.DeleteAfter = ptr(g.intn(400))
		case 7:
			if g.chance(0.5) {
				u.Heartbeat, u.ClearHeartbeat = ptr(10+g.intn(20)), false
			} else {
				u.Heartbeat, u.ClearHeartbeat = nil, true
			}
		case 8:
			u.WarningQueueSize = ptr(g.intn(5))
		case 9:
			u.Notify = ptr(g.chance(0.5))
		case 10:
			if g.chance(0.5) {
				u.DeadLetter, u.ClearDeadLetter = ptr(dlqName), false
			} else {
				u.DeadLetter, u.ClearDeadLetter = nil, true
			}
		}
	}
	return u
}

func (g *generator) newLabel(st *genState) string {
	st.labels++
	return fmt.Sprintf("j%03d", st.labels)
}

func (g *generator) jobSpec(st *genState, queue string) JobSpec {
	j := JobSpec{Label: g.newLabel(st)}
	if g.chance(0.05) && len(st.jobs) > 0 {
		// An id that is already taken in some queue.
		j.Label = pick(g, st.jobs).label
	}
	if g.chance(0.8) {
		j.Data = map[string]any{"n": st.labels}
	}
	if g.chance(0.4) {
		j.Priority = g.intn(5) - 1
	}
	if g.chance(0.25) {
		j.StartAfter = 1 + g.intn(20)
	}
	q, known := st.queues[queue]
	keyed := q.Policy != "standard" && q.Policy != ""
	if (keyed && g.chance(0.85)) || g.chance(0.3) {
		j.Key = pick(g, singletonKeys)
	}
	if known && q.Policy == "key_strict_fifo" && g.chance(0.03) {
		j.Key = ""
	}
	if g.chance(0.12) {
		j.Throttle = pick(g, []int{2, 3, 5, 10, 60})
		j.Debounce = g.chance(0.4)
	}
	if g.chance(0.15) {
		j.GroupID = pick(g, []string{"g0", "g1"})
		if g.chance(0.5) {
			j.GroupTier = "t0"
		}
	}
	if g.chance(0.1) {
		j.DeadLetter = dlqName
	}
	if g.chance(0.2) {
		j.RetryLimit = ptr(g.intn(4))
	}
	if g.chance(0.15) {
		j.RetryDelay = ptr(g.intn(6))
	}
	if g.chance(0.1) {
		j.RetryBackoff = ptr(g.chance(0.7))
		if *j.RetryBackoff && g.chance(0.5) {
			j.RetryDelayMax = ptr(1 + g.intn(10))
		}
	}
	if g.chance(0.15) {
		j.ExpireIn = 5 + g.intn(40)
	}
	if g.chance(0.1) {
		j.Retention = 60 + g.intn(600)
	}
	if g.chance(0.1) {
		j.DeleteAfter = ptr(g.intn(400))
	}
	if g.chance(0.08) {
		j.Heartbeat = 10 + g.intn(20)
	}
	return j
}

// queue picks a queue for an op: mostly an existing one, sometimes the dead letter queue, rarely
// one that does not exist.
func (g *generator) queue(st *genState) string {
	if g.chance(0.03) {
		return unknownQueue
	}
	var names []string
	for name := range st.queues {
		names = append(names, name)
	}
	sort.Strings(names)
	if len(names) == 0 || g.chance(0.05) {
		return pick(g, queueNames)
	}
	return pick(g, names)
}

// targets picks one to three labels, preferring jobs of queue in one of the given states.
func (g *generator) targets(st *genState, queue string, states ...string) []string {
	var match, other []string
	for _, j := range st.jobs {
		ok := j.queue == queue
		if ok && len(states) > 0 {
			ok = false
			for _, s := range states {
				ok = ok || j.state == s
			}
		}
		if ok {
			match = append(match, j.label)
		} else {
			other = append(other, j.label)
		}
	}
	n := 1 + g.intn(3)
	if g.chance(0.6) {
		n = 1
	}
	var out []string
	for range n {
		switch {
		case g.chance(0.04):
			out = append(out, badID)
		case g.chance(0.04):
			out = append(out, missingID)
		case len(match) > 0 && g.chance(0.85):
			out = append(out, pick(g, match))
		case len(other) > 0:
			out = append(out, pick(g, other))
		default:
			out = append(out, missingID)
		}
	}
	return out
}

func (g *generator) output() (any, bool) {
	switch g.intn(6) {
	case 0:
		return nil, false
	case 1:
		return nil, true
	case 2:
		return map[string]any{"r": g.intn(100)}, true
	case 3:
		return g.intn(10), true
	case 4:
		return "text", true
	default:
		return []any{1, "two"}, true
	}
}

type weighted struct {
	kind   string
	weight int
}

var opWeights = []weighted{
	{opSend, 22}, {opInsert, 5}, {opFetch, 20}, {opComplete, 10}, {opFail, 10}, {opCancel, 4},
	{opResume, 3}, {opRetry, 3}, {opDeleteJob, 3}, {opTouch, 2}, {opGetJob, 3}, {opFindJobs, 2},
	{opGetQueue, 3}, {opAdvance, 7}, {opSupervise, 7}, {opCreateQueue, 1}, {opUpdateQueue, 3},
	{opPauseQueue, 1}, {opResumeQueue, 2}, {opDeleteQueue, 1},
	{opUpdate, 4}, {opUpsert, 3}, {opSubscribe, 2}, {opUnsubscribe, 1}, {opPublish, 3},
	{opRedrive, 2}, {opPreviewRedrive, 1}, {opFlow, 3}, {opResolveFlow, 2}, {opGetQueues, 1},
}

var totalWeight = func() int {
	n := 0
	for _, w := range opWeights {
		n += w.weight
	}
	return n
}()

// next picks the next op from the state after the previous step.
func (g *generator) next(st *genState) Op {
	n := g.intn(totalWeight)
	kind := opWeights[0].kind
	for _, w := range opWeights {
		if n < w.weight {
			kind = w.kind
			break
		}
		n -= w.weight
	}
	q := g.queue(st)
	op := Op{Kind: kind, Queue: q}
	switch kind {
	case opCreateQueue:
		op.Queue = pick(g, queueNames)
		op.Create = g.queueSpec()
	case opUpdateQueue:
		op.Update = g.updateSpec(st)
	case opSend:
		op.Jobs = []JobSpec{g.jobSpec(st, q)}
	case opInsert:
		for n := 1 + g.intn(4); n > 0; n-- {
			j := g.jobSpec(st, q)
			j.Debounce = false
			op.Jobs = append(op.Jobs, j)
		}
	case opFetch:
		op.Batch = 1 + g.intn(3)
		op.Meta = g.chance(0.4)
		op.IgnoreStartAfter = g.chance(0.05)
		if g.chance(0.1) {
			op.MinPriority = ptr(g.intn(3) - 1)
		}
		if g.chance(0.1) {
			op.MaxPriority = ptr(g.intn(3) + 1)
		}
		if g.chance(0.15) {
			op.Group = 1 + g.intn(2)
		}
	case opComplete:
		op.Targets = g.targets(st, q, "active")
		op.Fenced = g.chance(0.5)
		op.Stale = op.Fenced && g.chance(0.1)
		op.Output, op.HasOutput = g.output()
		op.IncludeQueued = g.chance(0.15)
	case opFail:
		op.Targets = g.targets(st, q, "active")
		op.Fenced = g.chance(0.5)
		op.Stale = op.Fenced && g.chance(0.1)
		op.Output, op.HasOutput = g.output()
	case opCancel:
		op.Targets = g.targets(st, q, "created", "retry", "active")
		op.Fenced = g.chance(0.3)
	case opDeleteJob:
		op.Targets = g.targets(st, q)
		op.Fenced = g.chance(0.3)
	case opTouch:
		op.Targets = g.targets(st, q, "active")
		op.Fenced = g.chance(0.5)
	case opResume:
		op.Targets = g.targets(st, q, "cancelled")
	case opRetry:
		op.Targets = g.targets(st, q, "failed")
	case opGetJob:
		op.Targets = g.targets(st, q)[:1]
	case opFindJobs:
		if g.chance(0.4) {
			op.Key = pick(g, singletonKeys)
		}
		op.Queued = g.chance(0.3)
	case opAdvance:
		op.Queue = ""
		op.Seconds = pick(g, []int{1, 2, 3, 5, 8, 13, 30, 61, 120, 400, 700, 3600, 86400 * 8, 86400 * 15})
	case opSupervise:
		if g.chance(0.6) {
			op.Queue = ""
		}
	case opUpdate, opUpsert:
		op.Edit = g.editSpec(st, q, kind == opUpsert)
		if !op.Edit.ByKey {
			if kind == opUpsert && g.chance(0.4) {
				op.Targets = []string{g.newLabel(st)}
			} else {
				op.Targets = g.targets(st, q, "created", "retry")[:1]
			}
		}
	case opSubscribe, opUnsubscribe:
		op.Event = pick(g, events)
	case opPublish:
		op.Queue = ""
		op.Event = pick(g, events)
		op.Jobs = []JobSpec{g.jobSpec(st, "")}
	case opRedrive, opPreviewRedrive:
		if g.chance(0.7) {
			op.Queue = dlqName
		}
		if g.chance(0.2) {
			op.Destination = pick(g, queueNames)
		}
		if g.chance(0.2) {
			op.SourceName = pick(g, queueNames)
		}
		if g.chance(0.3) {
			op.Limit = 1 + g.intn(3)
		}
	case opFlow:
		op.Queue = ""
		n := 2 + g.intn(2)
		for i := range n {
			f := FlowSpec{Ref: fmt.Sprintf("r%d", i), Queue: g.queue(st), Label: g.newLabel(st)}
			if q, ok := st.queues[f.Queue]; (ok && q.Policy != "standard") || g.chance(0.3) {
				f.Key = pick(g, singletonKeys)
			}
			if g.chance(0.3) {
				f.Priority = g.intn(3)
			}
			if i > 0 {
				f.DependsOn = []string{fmt.Sprintf("r%d", g.intn(i))}
			}
			op.Flow = append(op.Flow, f)
		}
	case opResolveFlow, opGetQueues:
		op.Queue = ""
	}
	return op
}

func (g *generator) editSpec(st *genState, queue string, upsert bool) *EditSpec {
	e := &EditSpec{}
	if g.chance(0.5) {
		e.ByKey = true
		e.Key = pick(g, singletonKeys)
		if g.chance(0.3) {
			e.Match = pick(g, []string{"newest", "oldest", "all"})
		}
	}
	if g.chance(0.6) {
		e.SetData = true
		if g.chance(0.85) {
			e.Data = map[string]any{"edit": g.intn(100)}
		}
	}
	for n := g.intn(3); n > 0; n-- {
		switch g.intn(10) {
		case 0:
			e.Priority = ptr(g.intn(5) - 1)
		case 1:
			e.StartAfter = ptr(g.intn(20) - 2)
		case 2:
			e.GroupID = pick(g, []string{"g0", "g1"})
			if g.chance(0.5) {
				e.GroupTier = "t0"
			}
		case 3:
			if g.chance(0.5) {
				e.DeadLetter = ptr(dlqName)
			} else {
				e.DeadLetter = ptr("")
			}
		case 4:
			e.RetryLimit = ptr(g.intn(4))
		case 5:
			e.RetryDelay = ptr(g.intn(6))
		case 6:
			e.ExpireIn = 5 + g.intn(40)
		case 7:
			e.Retention = 60 + g.intn(600)
		case 8:
			e.DeleteAfter = ptr(g.intn(400))
		case 9:
			if g.chance(0.5) {
				e.Heartbeat = ptr(10 + g.intn(20))
			} else {
				e.Heartbeat = ptr(0)
			}
		}
	}
	return e
}
