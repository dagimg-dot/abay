package timekeeper_test

import (
	"errors"
	"testing"
	"time"

	"github.com/dagimg-dot/abay/internal/timekeeper"
)

func TestEveryGridIsEpochAligned(t *testing.T) {
	ms := func(n int64) time.Time { return time.UnixMilli(n).UTC() }
	cases := []struct {
		at           time.Time
		every        time.Duration
		latest, next time.Time
	}{
		{ms(0), 250 * time.Millisecond, ms(0), ms(250)},
		{ms(249), 250 * time.Millisecond, ms(0), ms(250)},
		{ms(250), 250 * time.Millisecond, ms(250), ms(500)},
		{time.UnixMilli(1000).Add(999 * time.Microsecond), 250 * time.Millisecond, ms(1000), ms(1250)},
		{ms(-1), 250 * time.Millisecond, ms(-250), ms(0)},
		{ms(1_767_225_600_123), time.Second, ms(1_767_225_600_000), ms(1_767_225_601_000)},
		{ms(1_767_225_600_123), 100 * time.Millisecond, ms(1_767_225_600_100), ms(1_767_225_600_200)},
		{ms(1_767_225_607_000), 7 * time.Second, ms(1_767_225_607_000 - 1_767_225_607_000%7000), ms(1_767_225_607_000 - 1_767_225_607_000%7000 + 7000)},
	}
	for _, c := range cases {
		if got := timekeeper.EveryLatest(c.at, c.every); !got.Equal(c.latest) {
			t.Errorf("EveryLatest(%v, %s) = %v, want %v", c.at, c.every, got, c.latest)
		}
		if got := timekeeper.EveryNext(c.at, c.every); !got.Equal(c.next) {
			t.Errorf("EveryNext(%v, %s) = %v, want %v", c.at, c.every, got, c.next)
		}
	}
	// Two instances reading different instants inside one step agree on the occurrence.
	a := timekeeper.EveryLatest(time.UnixMilli(10_001).UTC(), 250*time.Millisecond)
	b := timekeeper.EveryLatest(time.UnixMilli(10_249).UTC(), 250*time.Millisecond)
	if !a.Equal(b) {
		t.Errorf("instants in one step read %v and %v", a, b)
	}
}

func TestValidateEveryFloorAndWholeMilliseconds(t *testing.T) {
	ok := []time.Duration{100 * time.Millisecond, 250 * time.Millisecond, time.Second, 90 * time.Second, time.Hour}
	for _, d := range ok {
		if err := timekeeper.ValidateEvery(d); err != nil {
			t.Errorf("ValidateEvery(%s): %v", d, err)
		}
	}
	bad := []time.Duration{0, -time.Second, 99 * time.Millisecond, 99999 * time.Microsecond, 250*time.Millisecond + 500*time.Microsecond, time.Second + time.Nanosecond}
	for _, d := range bad {
		if err := timekeeper.ValidateEvery(d); !errors.Is(err, timekeeper.ErrInvalidSchedule) {
			t.Errorf("ValidateEvery(%s) = %v, want ErrInvalidSchedule", d, err)
		}
	}
}

func TestParseEveryRoundTrip(t *testing.T) {
	for _, d := range []time.Duration{100 * time.Millisecond, 250 * time.Millisecond, 1500 * time.Millisecond, 90 * time.Second} {
		got, err := timekeeper.ParseEvery(timekeeper.EveryText(d))
		if err != nil || got != d {
			t.Errorf("ParseEvery(EveryText(%s)) = %s, %v", d, got, err)
		}
	}
	if timekeeper.EveryText(250*time.Millisecond) != "250ms" {
		t.Errorf("EveryText(250ms) = %q", timekeeper.EveryText(250*time.Millisecond))
	}
	for _, s := range []string{"", "fast", "50ms", "100.5ms", "* * * * *"} {
		if _, err := timekeeper.ParseEvery(s); !errors.Is(err, timekeeper.ErrInvalidSchedule) {
			t.Errorf("ParseEvery(%q) = %v, want ErrInvalidSchedule", s, err)
		}
	}
}

// pg-boss getDebounceStartAfter, as send() uses it.
func TestDebounceStartAfter(t *testing.T) {
	cases := []struct {
		period int
		now    int64
		want   int
	}{
		{600, 30_000, 571},
		{600, 0, 601},
		{1, 500, 1},
		{60, 59_999, 2},
	}
	for _, c := range cases {
		if got := timekeeper.DebounceStartAfter(c.period, c.now); got != c.want {
			t.Errorf("debounceStartAfter(%d, %d) = %d, want %d", c.period, c.now, got, c.want)
		}
	}
}
