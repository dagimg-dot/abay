package plans

import (
	"crypto/rand"
	"encoding/hex"
)

// NewID returns a random version 4 uuid in the form Postgres renders one: the id of a job, a
// worker, a client instance or a lease holder.
func NewID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	h := hex.EncodeToString(b[:])
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}

// DebounceStartAfter is pg-boss's getDebounceStartAfter: the whole seconds from nowMs to the start
// of the next slot of width period seconds, never 0, plus one when the period is longer than a
// second. A debounced send that a throttle slot refused is deferred by this much to the next slot.
func DebounceStartAfter(period int, nowMs int64) int {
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
