package abay

import (
	"context"
	"sync"
)

// queueCache maps queue names to their rows as last read. Send, fetch and settle resolve a queue's
// physical table, policy and notify flag through it instead of reading the queue table every call.
// Entries are immutable: an update replaces the pointer, so a *Queue handed out stays consistent.
// Their count fields are as old as the entry; GetQueue, GetQueues and GetQueueStats read the queue
// table instead.
type queueCache struct {
	mu     sync.RWMutex
	queues map[string]*Queue
}

func newQueueCache() *queueCache {
	return &queueCache{queues: map[string]*Queue{}}
}

func (qc *queueCache) get(name string) (*Queue, bool) {
	qc.mu.RLock()
	defer qc.mu.RUnlock()
	q, ok := qc.queues[name]
	return q, ok
}

func (qc *queueCache) set(q *Queue) {
	qc.mu.Lock()
	defer qc.mu.Unlock()
	qc.queues[q.Name] = q
}

func (qc *queueCache) evict(name string) {
	qc.mu.Lock()
	defer qc.mu.Unlock()
	delete(qc.queues, name)
}

// all returns every cached queue, in no particular order.
func (qc *queueCache) all() []*Queue {
	qc.mu.RLock()
	defer qc.mu.RUnlock()
	out := make([]*Queue, 0, len(qc.queues))
	for _, q := range qc.queues {
		out = append(out, q)
	}
	return out
}

func (qc *queueCache) replace(all []*Queue) {
	m := make(map[string]*Queue, len(all))
	for _, q := range all {
		m[q.Name] = q
	}
	qc.mu.Lock()
	defer qc.mu.Unlock()
	qc.queues = m
}

// loadQueueCache reads every queue into rt's cache.
func (c *Client) loadQueueCache(ctx context.Context, rt *runtime) error {
	all, err := c.readQueues(ctx, rt.pool, nil, "", 0)
	if err != nil {
		return err
	}
	rt.queues.replace(all)
	return nil
}

// refreshQueueCache is the queue cache loop's pass. A failure goes to OnError and leaves the
// previous entries in place.
func (c *Client) refreshQueueCache(ctx context.Context, rt *runtime) {
	if err := c.loadQueueCache(ctx, rt); err != nil && ctx.Err() == nil {
		c.reportError(opError("refresh queue cache", "", err))
	}
}

// resolveQueue returns a queue's cached row. A miss reads the queue table and caches what it
// finds, so a queue created by another instance is usable at once. A queue that is still missing
// is ErrQueueNotFound. Send, fetch and settle use this to find the queue's Table (the physical job
// table, already validated), Policy and Notify.
func (c *Client) resolveQueue(ctx context.Context, rt *runtime, name string) (*Queue, error) {
	if q, ok := rt.queues.get(name); ok {
		return q, nil
	}
	q, err := c.readQueue(ctx, rt.pool, name)
	if err != nil {
		return nil, err
	}
	if q == nil {
		return nil, queueNotFound(name)
	}
	rt.queues.set(q)
	return q, nil
}

// reloadQueue replaces a queue's cache entry with its current row, or evicts it when the queue is
// gone, so a queue created again or updated picks up what changed.
func (c *Client) reloadQueue(ctx context.Context, rt *runtime, name string) error {
	q, err := c.readQueue(ctx, rt.pool, name)
	if err != nil {
		return err
	}
	if q == nil {
		rt.queues.evict(name)
	} else {
		rt.queues.set(q)
	}
	return nil
}
