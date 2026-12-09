package abay

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"time"
)

// TypedQueue is a queue whose payloads are one Go type, T. It ties the queue's name to T once, so
// sending a payload of another type does not compile and handlers receive the payload already
// decoded. It wraps the Client methods of the same names, which work as they do there except for a
// payload that does not decode, which each method below describes.
//
// T is encoded and decoded with encoding/json, as the untyped methods do. A TypedQueue does not
// create its queue (see Client.CreateQueue) and keeps no state, so declare one wherever it is
// convenient; any number of them may name the same queue.
//
// Jobs can still reach the queue without going through T: a pg-boss client, the SQL API or the
// untyped Client methods can write any JSON. A payload that does not decode into T would fail the
// same way on every attempt, so Work, WorkJob and Fetch fail its job for good, without retries, and
// the reads return it with a *DecodeError.
//
// abay addition: pg-boss's payloads are untyped JavaScript values.
type TypedQueue[T any] struct {
	c    *Client
	name string
}

// NewTypedQueue returns the queue name of c, with payloads of type T.
func NewTypedQueue[T any](c *Client, name string) *TypedQueue[T] {
	return &TypedQueue[T]{c: c, name: name}
}

// Name returns the queue's name.
func (q *TypedQueue[T]) Name() string { return q.name }

// Client returns the client the queue was made with, for the calls a TypedQueue does not wrap,
// such as Complete, Fail and OffWork.
func (q *TypedQueue[T]) Client() *Client { return q.c }

// TypedJob is a job whose payload has been decoded into T. The embedded *Job is the job as Fetch or
// a worker read it: pass it to Complete, Fail, Cancel, Touch, DeleteJob or JobContext. Its Data
// field (job.Job.Data) still holds the payload as JSON.
type TypedJob[T any] struct {
	*Job
	// Data is the decoded payload. A job with no payload decodes as the zero value of T.
	Data T
	// DecodeErr is set by GetJob and FindJobs on a job whose payload does not decode into T, and
	// Data is then the zero value. Work, WorkJob and Fetch never hand out such a job.
	DecodeErr *DecodeError
}

// TypedWorkHandler handles a batch of decoded jobs, as WorkHandler does.
type TypedWorkHandler[T any] func(ctx context.Context, jobs []*TypedJob[T]) error

// TypedJobHandler handles one decoded job, as JobHandler does.
type TypedJobHandler[T any] func(ctx context.Context, job *TypedJob[T]) error

// TypedInsert is one job of a TypedQueue's Insert: its payload, and the job's settings in the
// embedded JobInsert, whose own Data must be left nil (Insert checks this when it runs).
type TypedInsert[T any] struct {
	Data T
	JobInsert
}

// DecodeError reports a job whose payload does not decode into a TypedQueue's type. Stored as a
// failed job's output, it marshals to {"name": "DecodeError", "message": ...}.
type DecodeError struct {
	// Queue is the queue's name.
	Queue string
	// Type is the Go type the payload was decoded into.
	Type string
	// Job is the job as read, its payload still in Job.Data.
	Job *Job
	// Err is the error encoding/json returned.
	Err error
}

func (e *DecodeError) Error() string {
	id := ""
	if e.Job != nil {
		id = e.Job.ID
	}
	return fmt.Sprintf("abay: job %s of queue %s: payload does not decode into %s: %v", id, e.Queue, e.Type, e.Err)
}

// Unwrap returns the encoding/json error.
func (e *DecodeError) Unwrap() error { return e.Err }

// MarshalJSON stores the error like any other error output, named DecodeError, with the
// encoding/json error as its cause.
func (e *DecodeError) MarshalJSON() ([]byte, error) {
	m := errorObject(e, 0)
	m["name"] = "DecodeError"
	return json.Marshal(m)
}

// decode decodes a job's payload into T.
func (q *TypedQueue[T]) decode(j *Job) (*TypedJob[T], *DecodeError) {
	tj := &TypedJob[T]{Job: j}
	if err := j.Unmarshal(&tj.Data); err != nil {
		return nil, &DecodeError{Queue: q.name, Type: reflect.TypeFor[T]().String(), Job: j, Err: err}
	}
	return tj, nil
}

// read decodes a job that is only read, not claimed: a payload that does not decode is recorded on
// the job.
func (q *TypedQueue[T]) read(j *Job) *TypedJob[T] {
	tj, err := q.decode(j)
	if err != nil {
		return &TypedJob[T]{Job: j, DecodeErr: err}
	}
	return tj
}

// payloadOf returns v for the untyped methods, which store a nil any as no payload. A nil pointer,
// map, slice or interface, which encoding/json would write as JSON null, is no payload too.
func payloadOf[T any](v T) any {
	a := any(v)
	if a == nil {
		return nil
	}
	switch rv := reflect.ValueOf(a); rv.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Interface:
		if rv.IsNil() {
			return nil
		}
	}
	return a
}

// replacement returns the payload of an Update or Upsert: nil leaves the stored payload as it is,
// anything else replaces it, a value that marshals to null clearing it.
func replacement[T any](data *T) (any, error) {
	if data == nil {
		return nil, nil
	}
	b, err := json.Marshal(*data)
	if err != nil {
		return nil, invalidArg("data does not marshal to JSON: %v", err)
	}
	return json.RawMessage(b), nil
}

// Send sends a job with data as its payload, as Client.Send does.
func (q *TypedQueue[T]) Send(ctx context.Context, data T, opts SendOptions) (string, error) {
	return q.c.Send(ctx, q.name, payloadOf(data), opts)
}

// SendAfter sends a job that starts after delay, as Client.SendAfter does.
func (q *TypedQueue[T]) SendAfter(ctx context.Context, data T, delay time.Duration, opts SendOptions) (string, error) {
	return q.c.SendAfter(ctx, q.name, payloadOf(data), delay, opts)
}

// SendAt sends a job that starts at at, as Client.SendAt does.
func (q *TypedQueue[T]) SendAt(ctx context.Context, data T, at time.Time, opts SendOptions) (string, error) {
	return q.c.SendAt(ctx, q.name, payloadOf(data), at, opts)
}

// SendThrottled sends a job throttled to one per period and key, as Client.SendThrottled does.
func (q *TypedQueue[T]) SendThrottled(ctx context.Context, data T, period time.Duration, key string, opts SendOptions) (string, error) {
	return q.c.SendThrottled(ctx, q.name, payloadOf(data), period, key, opts)
}

// SendDebounced sends a job debounced to one per period and key, as Client.SendDebounced does.
func (q *TypedQueue[T]) SendDebounced(ctx context.Context, data T, period time.Duration, key string, opts SendOptions) (string, error) {
	return q.c.SendDebounced(ctx, q.name, payloadOf(data), period, key, opts)
}

// Insert sends many jobs in one statement, as Client.Insert does. A job whose JobInsert.Data is set
// is ErrInvalidArgument: the payload is TypedInsert.Data.
func (q *TypedQueue[T]) Insert(ctx context.Context, jobs []TypedInsert[T], opts InsertOptions) ([]string, error) {
	raw := make([]JobInsert, len(jobs))
	for i, j := range jobs {
		if j.JobInsert.Data != nil {
			return nil, invalidArg("Insert: job %d sets JobInsert.Data; set TypedInsert.Data instead", i)
		}
		raw[i] = j.JobInsert
		raw[i].Data = payloadOf(j.Data)
	}
	return q.c.Insert(ctx, q.name, raw, opts)
}

// FlowJob returns a FlowJob for Client.Flow that goes to this queue with data as its payload. Set
// its DependsOn and other fields before passing it to Flow.
func (q *TypedQueue[T]) FlowJob(key string, data T) FlowJob {
	return FlowJob{Key: key, Queue: q.name, Data: payloadOf(data)}
}

// Schedule creates or replaces a cron schedule that sends data to this queue, as Client.Schedule
// does.
func (q *TypedQueue[T]) Schedule(ctx context.Context, cron string, data T, opts ScheduleOptions) error {
	return q.c.Schedule(ctx, q.name, cron, payloadOf(data), opts)
}

// ScheduleEvery creates or replaces an interval schedule that sends data to this queue, as
// Client.ScheduleEvery does.
func (q *TypedQueue[T]) ScheduleEvery(ctx context.Context, every time.Duration, data T, opts ScheduleOptions) error {
	return q.c.ScheduleEvery(ctx, q.name, every, payloadOf(data), opts)
}

// Update edits queued jobs, as Client.Update does. data nil leaves their payload as it is;
// otherwise *data replaces it whole.
func (q *TypedQueue[T]) Update(ctx context.Context, data *T, opts UpdateOptions) (UpdateResult, error) {
	p, err := replacement(data)
	if err != nil {
		return UpdateResult{}, err
	}
	return q.c.Update(ctx, q.name, p, opts)
}

// Upsert edits queued jobs or inserts one, as Client.Upsert does, with data as Update takes it.
func (q *TypedQueue[T]) Upsert(ctx context.Context, data *T, opts UpdateOptions) (UpsertResult, error) {
	p, err := replacement(data)
	if err != nil {
		return UpsertResult{}, err
	}
	return q.c.Upsert(ctx, q.name, p, opts)
}

// Work starts workers whose handler receives decoded jobs, as Client.Work does.
//
// A job whose payload does not decode into T is failed on its own, before the handler runs, with a
// *DecodeError as its output. It is failed for good, whatever retries it has left, since every
// attempt would fail the same way; with a dead letter queue, a copy goes there for inspection. The
// handler receives the rest of the batch, and is not called when nothing is left.
func (q *TypedQueue[T]) Work(ctx context.Context, handler TypedWorkHandler[T], opts WorkOptions) (string, error) {
	if handler == nil {
		return "", invalidArg("handler is required")
	}
	return q.c.Work(ctx, q.name, func(ctx context.Context, jobs []*Job) error {
		b, _ := ctx.Value(batchKey{}).(*batch)
		typed := make([]*TypedJob[T], 0, len(jobs))
		for _, j := range jobs {
			tj, err := q.decode(j)
			if err != nil {
				if b == nil {
					return err
				}
				b.failApart(j, err)
				continue
			}
			typed = append(typed, tj)
		}
		if len(typed) == 0 {
			return nil
		}
		return handler(ctx, typed)
	}, opts)
}

// WorkJob is Work with a handler that takes one decoded job, as Client.WorkJob is. Its ctx is the
// job's own context (JobContext). opts.BatchSize must be 0 or 1.
func (q *TypedQueue[T]) WorkJob(ctx context.Context, handler TypedJobHandler[T], opts WorkOptions) (string, error) {
	if handler == nil {
		return "", invalidArg("handler is required")
	}
	if opts.BatchSize > 1 {
		return "", invalidArg("WorkJob handles one job at a time; BatchSize must be 0 or 1, got %d", opts.BatchSize)
	}
	return q.Work(ctx, func(ctx context.Context, jobs []*TypedJob[T]) error {
		return handler(JobContext(ctx, jobs[0].Job), jobs[0])
	}, opts)
}

// Fetch claims jobs and decodes them, as Client.Fetch does. Settle each with Complete or Fail,
// passing its embedded *Job.
//
// A job whose payload does not decode into T is failed at once for good, as Work fails it, fenced
// to the attempt fetched, and is left out of the result. With opts.DB the fail runs on that DB, and
// if it errors Fetch returns the error alone: the caller's transaction is then aborted, claims and
// all. On abay's own pool a fail that errors goes to Config.OnError instead and the job stays
// active until it expires; the jobs that decoded are returned all the same.
func (q *TypedQueue[T]) Fetch(ctx context.Context, opts FetchOptions) ([]*TypedJob[T], error) {
	jobs, err := q.c.Fetch(ctx, q.name, opts)
	if err != nil {
		return nil, err
	}
	out := make([]*TypedJob[T], 0, len(jobs))
	for _, j := range jobs {
		tj, derr := q.decode(j)
		if derr == nil {
			out = append(out, tj)
			continue
		}
		_, err := q.c.settleJobs(ctx, settleFailFinal, q.name, []*Job{j}, derr, opts.DB, false)
		switch {
		case err == nil || isNotSettled(err):
		case opts.DB != nil:
			return nil, err
		default:
			q.c.reportError(opError("fetch: fail undecodable job", q.name, err))
		}
	}
	return out, nil
}

// GetJob reads one job, as Client.GetJob does, and decodes its payload. It returns nil when the
// queue has no job with that id. A payload that does not decode into T is not an error: the job
// comes back with DecodeErr set.
func (q *TypedQueue[T]) GetJob(ctx context.Context, id string, opts GetJobOptions) (*TypedJob[T], error) {
	j, err := q.c.GetJob(ctx, q.name, id, opts)
	if err != nil || j == nil {
		return nil, err
	}
	return q.read(j), nil
}

// FindJobs reads jobs, as Client.FindJobs does, and decodes their payloads. Every job comes back, in
// order, so paging by the last id works as there; a job whose payload does not decode into T has
// DecodeErr set. Jobs failed by Work or Fetch for that reason are among them until retention
// deletes them.
func (q *TypedQueue[T]) FindJobs(ctx context.Context, opts FindJobsOptions) ([]*TypedJob[T], error) {
	jobs, err := q.c.FindJobs(ctx, q.name, opts)
	if err != nil {
		return nil, err
	}
	out := make([]*TypedJob[T], len(jobs))
	for i, j := range jobs {
		out[i] = q.read(j)
	}
	return out, nil
}
