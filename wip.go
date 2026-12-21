package abay

import (
	"cmp"
	"slices"
	"time"
)

// WorkerState is what a worker listed by Client.WipData is doing (pg-boss WorkerState). pg-boss's
// other states have no counterpart: a worker starts with the Work call that makes it, and one that
// has ended is no longer listed.
type WorkerState string

const (
	// WorkerActive is a worker that fetches and handles jobs, or waits for the next fetch.
	WorkerActive WorkerState = "active"
	// WorkerStopping is a worker OffWork or Stop told to stop that has not ended yet: it finishes the
	// batch it holds and fetches no more.
	WorkerStopping WorkerState = "stopping"
)

// WipData is one worker of this client as Client.WipData finds it (pg-boss WipData). The times are
// this process's clock.
type WipData struct {
	// ID is the worker's own id, and WorkID the id Work returned, which the LocalConcurrency workers
	// of one call share.
	ID     string
	WorkID string
	Queue  string
	State  WorkerState
	// Options are the WorkOptions the call was given, unset fields included. Treat them as read-only.
	Options WorkOptions
	// Active is the jobs the worker holds. It is 0 while the worker waits for a handler that outran
	// its timeout, since those jobs were already failed.
	Active int
	// CreatedOn is when Work made the worker.
	CreatedOn time.Time
	// LastFetchedOn is when a fetch last succeeded, with or without jobs, and LastErrorOn when one
	// last failed; nil for never. The latest of these, LastJobEndedOn and CreatedOn is when the
	// worker's loop last turned. The errors themselves go to Config.OnError.
	LastFetchedOn *time.Time
	LastErrorOn   *time.Time
	// LastJobStartedOn and LastJobEndedOn are when the worker last took up a batch and last finished
	// one, its jobs settled; nil for never. LastJobDuration is how long the last finished batch took,
	// 0 before the first.
	LastJobStartedOn *time.Time
	LastJobEndedOn   *time.Time
	LastJobDuration  time.Duration
}

// WipData returns the workers of this client that have not ended, one entry each, in queue, then
// WorkID, then ID order. It reads this process's memory and never the database, so it answers while
// the database does not: use it for a health check of the process, and GetInstances for the workers
// of every process. It is empty before Start and once the workers have stopped. A worker whose queue
// was deleted ends, and is then no longer listed.
//
// The figures of an entry are read one by one while the worker runs, so they can be a moment apart.
//
// Ported from pg-boss 12.41.0 (manager.ts getWipData, worker.ts toWipData).
func (c *Client) WipData() []WipData {
	out := []WipData{}
	c.workers.each(func(*worker) bool { return true }, func(w *worker) { out = append(out, w.wipData()) })
	slices.SortFunc(out, func(a, b WipData) int {
		return cmp.Or(cmp.Compare(a.Queue, b.Queue), cmp.Compare(a.WorkID, b.WorkID), cmp.Compare(a.ID, b.ID))
	})
	return out
}

func (w *worker) wipData() WipData {
	at := func(n int64) *time.Time {
		if n == 0 {
			return nil
		}
		t := time.Unix(0, n)
		return &t
	}
	// active is read before the times: the worker stores a batch's end before it clears active.
	active := int(w.stats.active.Load())
	d := WipData{
		ID:               w.id,
		WorkID:           w.workID,
		Queue:            w.queue,
		State:            WorkerActive,
		Options:          w.opts,
		Active:           active,
		CreatedOn:        w.createdOn,
		LastFetchedOn:    at(w.stats.fetchedOn.Load()),
		LastErrorOn:      at(w.stats.erroredOn.Load()),
		LastJobStartedOn: at(w.stats.startedOn.Load()),
		LastJobEndedOn:   at(w.stats.endedOn.Load()),
		LastJobDuration:  time.Duration(w.stats.duration.Load()),
	}
	if w.stopping() {
		d.State = WorkerStopping
	}
	return d
}
