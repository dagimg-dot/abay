package abay

import (
	"bytes"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dagimg-dot/abay/internal/plans"
)

// JobState is the state of a job.
type JobState string

// Job states. A job is created, becomes active when fetched, and ends completed, cancelled or
// failed; a failure with retries left puts it in retry until it is fetched again.
const (
	JobCreated   JobState = plans.StateCreated
	JobRetry     JobState = plans.StateRetry
	JobActive    JobState = plans.StateActive
	JobCompleted JobState = plans.StateCompleted
	JobCancelled JobState = plans.StateCancelled
	JobFailed    JobState = plans.StateFailed
)

// Job is a job as Fetch, GetJob or FindJobs read it.
//
// The fields up to GroupTier are always set. A fetched job is settled by passing it to Complete,
// Fail, Cancel, Touch or DeleteJob, which use ID and RetryCount to act on the attempt that was
// fetched and no later one. The remaining fields are the job's metadata: Fetch sets them only with
// FetchOptions.IncludeMetadata, GetJob and FindJobs always do. HasMetadata says which.
type Job struct {
	ID   string
	Name string
	// Data is the payload as JSON; nil when the job has none. Decode it with Unmarshal.
	Data json.RawMessage
	// RetryCount is how many times the job was claimed again after its first attempt. It names the
	// attempt a fetch handed out.
	RetryCount int
	// ExpireIn is how long the job may stay active before the supervisor fails it.
	ExpireIn time.Duration
	// Heartbeat is how often the job must be touched while active; nil when heartbeats are off.
	Heartbeat *time.Duration
	// GroupID and GroupTier are the job's concurrency group, "" when it has none.
	GroupID   string
	GroupTier string

	// HasMetadata is true when the fields below were read.
	HasMetadata bool

	// Policy is the policy copied from the queue when the job was sent; "" for a dead letter copy,
	// which takes no policy.
	Policy        Policy
	State         JobState
	Priority      int
	RetryLimit    int
	RetryDelay    time.Duration
	RetryBackoff  bool
	RetryDelayMax *time.Duration // nil: no cap
	StartAfter    time.Time
	StartedOn     *time.Time
	SingletonKey  string
	// SingletonOn is the start of the throttle slot the job holds, in UTC; nil when not throttled.
	SingletonOn *time.Time
	// DeleteAfter is how long the job is kept once finished; 0 keeps it forever.
	DeleteAfter time.Duration
	HeartbeatOn *time.Time
	CreatedOn   time.Time
	CompletedOn *time.Time
	// KeepUntil is when a job still waiting to start is deleted by retention.
	KeepUntil  time.Time
	DeadLetter string
	// Blocked is set on a flow child waiting for its parents, Blocking on a parent whose completion
	// has not been passed on yet. PendingDependencies counts the parents not yet completed.
	Blocked             bool
	Blocking            bool
	PendingDependencies int
	// Output is what the job was completed or failed with, as JSON; nil when there is none.
	Output json.RawMessage

	// The Source fields are set on a dead letter copy: the queue, id, creation time, retry count and
	// output of the job that failed, and the id of the first job of a chain of dead letter copies
	// and redrives.
	SourceName       string
	SourceID         string
	SourceCreatedOn  *time.Time
	SourceRetryCount *int
	SourceOutput     json.RawMessage
	SourceRootID     string
}

// Unmarshal decodes the job's payload into v with encoding/json. A job without a payload decodes as
// JSON null, which leaves v unchanged.
func (j *Job) Unmarshal(v any) error {
	if len(j.Data) == 0 {
		return json.Unmarshal([]byte("null"), v)
	}
	return json.Unmarshal(j.Data, v)
}

func str(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

func rawJSON(b []byte) json.RawMessage {
	if b == nil {
		return nil
	}
	return json.RawMessage(b)
}

// scanJob scans a row of plans.JobColumnsMin, or of plans.JobColumnsAll with metadata.
func scanJob(row pgx.CollectableRow, metadata bool) (*Job, error) {
	var (
		j                  Job
		data               []byte
		expire             int32
		heartbeat          *int32
		groupID, groupTier *string
	)
	dest := []any{&j.ID, &j.Name, &data, &j.RetryCount, &expire, &heartbeat, &groupID, &groupTier}

	var (
		policy, singletonKey, deadLetter, sourceName, sourceID, sourceRootID *string
		state                                                                string
		retryDelay, deletion                                                 int32
		retryDelayMax                                                        *int32
		output, sourceOutput                                                 []byte
	)
	if metadata {
		dest = append(dest,
			&policy, &state, &j.Priority, &j.RetryLimit, &retryDelay, &j.RetryBackoff, &retryDelayMax,
			&j.StartAfter, &j.StartedOn, &singletonKey, &j.SingletonOn, &deletion, &j.HeartbeatOn,
			&j.CreatedOn, &j.CompletedOn, &j.KeepUntil, &deadLetter, &j.Blocked, &j.Blocking,
			&j.PendingDependencies, &output, &sourceName, &sourceID, &j.SourceCreatedOn,
			&j.SourceRetryCount, &sourceOutput, &sourceRootID,
		)
	}
	if err := row.Scan(dest...); err != nil {
		return nil, err
	}
	j.Data = rawJSON(data)
	j.ExpireIn = time.Duration(expire) * time.Second
	j.Heartbeat = secondsPtr(heartbeat)
	j.GroupID, j.GroupTier = str(groupID), str(groupTier)
	if !metadata {
		return &j, nil
	}
	j.HasMetadata = true
	j.Policy = Policy(str(policy))
	j.State = JobState(state)
	j.RetryDelay = time.Duration(retryDelay) * time.Second
	j.RetryDelayMax = secondsPtr(retryDelayMax)
	j.SingletonKey = str(singletonKey)
	j.DeleteAfter = time.Duration(deletion) * time.Second
	j.DeadLetter = str(deadLetter)
	j.Output = rawJSON(output)
	j.SourceName, j.SourceID, j.SourceRootID = str(sourceName), str(sourceID), str(sourceRootID)
	j.SourceOutput = rawJSON(sourceOutput)
	if j.SingletonOn != nil {
		t := j.SingletonOn.UTC()
		j.SingletonOn = &t
	}
	return &j, nil
}

func scanJobMin(row pgx.CollectableRow) (*Job, error) { return scanJob(row, false) }
func scanJobAll(row pgx.CollectableRow) (*Job, error) { return scanJob(row, true) }

// outputJSON turns a value given to Complete or Fail into the JSON text stored as the job's output,
// or nil for SQL NULL. The decision is made on the marshaled JSON, not on the Go type: a JSON
// object is stored as it is, JSON null (and a nil value) as SQL NULL, and anything else, including
// an array, a string or a time.Time, as {"value": ...}, so the output column always holds a JSON
// object. The wrapping follows pg-boss.
//
// An error that does not marshal itself (no json.Marshaler) is stored as {"name": "Error",
// "message": err.Error()}, with "cause" holding the error it wraps, the way pg-boss stores a thrown
// Error, so a reader always finds the text in output.message.
func outputJSON(v any) (*string, error) {
	if v == nil {
		return nil, nil
	}
	var b []byte
	var err error
	if e, ok := v.(error); ok {
		if _, marshals := v.(json.Marshaler); !marshals {
			b, err = json.Marshal(errorObject(e, 0))
		} else {
			b, err = json.Marshal(v)
		}
	} else {
		b, err = json.Marshal(v)
	}
	if err != nil {
		return nil, invalidArg("output does not marshal to JSON: %v", err)
	}
	b = bytes.TrimSpace(b)
	switch {
	case bytes.Equal(b, []byte("null")):
		return nil, nil
	case len(b) > 0 && b[0] == '{':
		s := string(b)
		return &s, nil
	}
	s := `{"value":` + string(b) + `}`
	return &s, nil
}

// maxCauseDepth bounds how deep errorObject follows a chain of wrapped errors.
const maxCauseDepth = 16

// errorObject is the JSON shape of an error stored as output, after serialize-error's shape for a
// JavaScript Error: name, message and cause.
func errorObject(err error, depth int) map[string]any {
	m := map[string]any{"name": "Error", "message": err.Error()}
	if depth < maxCauseDepth {
		if cause := errors.Unwrap(err); cause != nil {
			if _, marshals := cause.(json.Marshaler); marshals {
				m["cause"] = cause
			} else {
				m["cause"] = errorObject(cause, depth+1)
			}
		}
	}
	return m
}

// canonicalIDs validates job ids and returns them canonical (lower case, hyphenated), the form the
// attempt fence compares.
func canonicalIDs(op string, ids []string) ([]string, error) {
	if len(ids) == 0 {
		return nil, invalidArg("%s requires at least one id", op)
	}
	out := make([]string, len(ids))
	for i, id := range ids {
		c, ok := plans.CanonicalUUID(id)
		if !ok {
			return nil, invalidArg("%s: %q is not a uuid", op, id)
		}
		out[i] = c
	}
	return out, nil
}

// attempts returns the canonical ids of fetched jobs and the attempt each was fetched at.
func attempts(op string, jobs []*Job) ([]string, []int, error) {
	if len(jobs) == 0 {
		return nil, nil, invalidArg("%s requires at least one job", op)
	}
	ids := make([]string, len(jobs))
	tries := make([]int, len(jobs))
	for i, j := range jobs {
		if j == nil {
			return nil, nil, invalidArg("%s: job %d is nil", op, i)
		}
		if j.RetryCount < 0 {
			return nil, nil, invalidArg("%s: job %s has a negative RetryCount", op, j.ID)
		}
		c, ok := plans.CanonicalUUID(j.ID)
		if !ok {
			return nil, nil, invalidArg("%s: %q is not a uuid", op, j.ID)
		}
		ids[i], tries[i] = c, j.RetryCount
	}
	return ids, tries, nil
}
