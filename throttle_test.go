package abay

import (
	"errors"
	"testing"
	"time"
)

// throttleTest and debounce: a slot of width period, aligned to the epoch, takes one job per key.
// The period is an hour so the sends of one test never straddle a slot boundary.
func TestThrottleAndDebounce(t *testing.T) {
	t.Parallel()
	const period = time.Hour
	c := jobsClient(t, QueueOptions{})

	slot := dbNow(t, c).Truncate(period).UTC()
	a := mustSendThrottled(t, c, "k", period, false)
	ja := mustGetJob(t, c, "q", a)
	if ja.SingletonOn == nil || !ja.SingletonOn.Equal(slot) || ja.SingletonKey != "k" {
		t.Fatalf("singleton_on %v key %q, want slot %v", ja.SingletonOn, ja.SingletonKey, slot)
	}

	// The slot is taken for k, not for another key or no key.
	if id, err := c.SendThrottled(bg, "q", nil, period, "k", SendOptions{}); err != nil || id != "" {
		t.Fatalf("second throttled send = %q, %v; want refused", id, err)
	}
	mustSendThrottled(t, c, "other", period, false)
	mustSendThrottled(t, c, "", period, false)
	if id, err := c.SendThrottled(bg, "q", nil, period, "", SendOptions{}); err != nil || id != "" {
		t.Fatalf("second unkeyed throttled send = %q, %v; want refused", id, err)
	}

	// Debounce puts the job in the next slot, starting when that slot does.
	b := mustSendThrottled(t, c, "k", period, true)
	jb := mustGetJob(t, c, "q", b)
	next := slot.Add(period)
	if jb.SingletonOn == nil || !jb.SingletonOn.Equal(next) {
		t.Fatalf("debounced singleton_on %v, want %v", jb.SingletonOn, next)
	}
	if jb.StartAfter.Before(next) || jb.StartAfter.After(next.Add(3*time.Second)) {
		t.Fatalf("debounced start_after %v, want the start of slot %v", jb.StartAfter, next)
	}
	// Both slots are taken now.
	if id, err := c.SendDebounced(bg, "q", nil, period, "k", SendOptions{}); err != nil || id != "" {
		t.Fatalf("third debounced send = %q, %v; want refused", id, err)
	}

	// A completed job still holds its slot; a cancelled one frees it.
	if _, err := c.CompleteByID(bg, "q", []string{a}, nil, CompleteOptions{IncludeQueued: true}); err != nil {
		t.Fatal(err)
	}
	if id, err := c.SendThrottled(bg, "q", nil, period, "k", SendOptions{}); err != nil || id != "" {
		t.Fatalf("send into a completed job's slot = %q, %v; want refused", id, err)
	}
	if _, err := c.CancelByID(bg, "q", []string{a}, SettleOptions{}); err != nil {
		t.Fatal(err)
	}
	wantState(t, c, "q", a, JobCompleted) // cancel leaves settled jobs alone
	c2 := mustSendThrottled(t, c, "fresh", period, false)
	if _, err := c.CancelByID(bg, "q", []string{c2}, SettleOptions{}); err != nil {
		t.Fatal(err)
	}
	wantState(t, c, "q", c2, JobCancelled)
	mustSendThrottled(t, c, "fresh", period, false)
}

// Throttle through SendOptions and JobInsert behaves as SendThrottled; a period under a second is
// refused.
func TestThrottleOptions(t *testing.T) {
	t.Parallel()
	c := jobsClient(t, QueueOptions{})
	mustSend(t, c, "q", nil, SendOptions{Throttle: time.Hour, SingletonKey: "k"})
	mustNotSend(t, c, "q", nil, SendOptions{Throttle: time.Hour, SingletonKey: "k"})

	ids, err := c.Insert(bg, "q", []JobInsert{
		{Throttle: time.Hour, SingletonKey: "k"},
		{Throttle: time.Hour, SingletonKey: "j"},
		{Throttle: time.Hour, SingletonKey: "j"},
	}, InsertOptions{})
	if err != nil || len(ids) != 1 {
		t.Fatalf("throttled Insert = %v, %v; want only the first j", ids, err)
	}
	if _, err := c.SendThrottled(bg, "q", nil, time.Millisecond, "k", SendOptions{}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("throttle of 1ms: %v", err)
	}
}

func mustSendThrottled(t *testing.T, c *Client, key string, period time.Duration, debounce bool) string {
	t.Helper()
	send := c.SendThrottled
	if debounce {
		send = c.SendDebounced
	}
	id, err := send(bg, "q", nil, period, key, SendOptions{})
	if err != nil || id == "" {
		t.Fatalf("send (key %q, debounce %v) = %q, %v", key, debounce, id, err)
	}
	return id
}
