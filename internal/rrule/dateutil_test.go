package rrule

// Cross-check against python-dateutil, an independent RFC 5545 implementation. The golden data in
// testdata/dateutil_corpus.json comes from testdata/dateutil_corpus.py, which generates random valid
// rules and records dateutil's first occurrences of each, leaving out the classes where dateutil
// departs from RFC 5545 or from abay's documented reading of it (the file's "excluded_reasons"),
// and correcting the one class whose RFC answer follows from dateutil's ("normalised_reasons").
// Regenerating needs Python and dateutil; this test needs neither.

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

type dateutilCase struct {
	ID    int     `json:"id"`
	Expr  string  `json:"expr"`
	TZ    string  `json:"tz"`
	From  int64   `json:"from"`
	End   int64   `json:"end"`
	Want  []int64 `json:"want"`
	Empty bool    `json:"empty"`
	// Normalised names the class dateutil's answer was corrected for, if any.
	Normalised string `json:"normalised"`
}

type dateutilCorpus struct {
	Dateutil   string         `json:"dateutil"`
	Seed       int64          `json:"seed"`
	Generated  int            `json:"generated"`
	Kept       int            `json:"kept"`
	Excluded   map[string]int `json:"excluded"`
	Normalised map[string]int `json:"normalised"`
	Cases      []dateutilCase `json:"cases"`
}

func loadDateutilCorpus(t *testing.T) dateutilCorpus {
	t.Helper()
	raw, err := os.ReadFile("testdata/dateutil_corpus.json")
	if err != nil {
		t.Fatal(err)
	}
	var c dateutilCorpus
	if err := json.Unmarshal(raw, &c); err != nil {
		t.Fatal(err)
	}
	if len(c.Cases) == 0 || len(c.Cases) != c.Kept {
		t.Fatalf("corpus holds %d cases, its header says %d", len(c.Cases), c.Kept)
	}
	return c
}

// instants decodes want: the first occurrence in Unix seconds, then the gap to each next one.
func (c dateutilCase) instants() []time.Time {
	out := make([]time.Time, len(c.Want))
	var u int64
	for i, d := range c.Want {
		if i == 0 {
			u = d
		} else {
			u += d
		}
		out[i] = time.Unix(u, 0).UTC()
	}
	return out
}

func stamp(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05Z") }

// diffTimes describes where got departs from want, with a few occurrences either side.
func diffTimes(got, want []time.Time) string {
	i := 0
	for i < len(got) && i < len(want) && got[i].Equal(want[i]) {
		i++
	}
	if i == len(got) && i == len(want) {
		return ""
	}
	var b strings.Builder
	fmt.Fprintf(&b, "first difference at occurrence %d (abay %d, dateutil %d occurrences)\n", i, len(got), len(want))
	lo, hi := max(0, i-2), i+4
	for j := lo; j < hi && (j < len(got) || j < len(want)); j++ {
		g, w := "-", "-"
		if j < len(got) {
			g = stamp(got[j])
		}
		if j < len(want) {
			w = stamp(want[j])
		}
		mark := "  "
		if g != w {
			mark = "!="
		}
		fmt.Fprintf(&b, "  %3d  abay %-20s %s dateutil %s\n", j, g, mark, w)
	}
	return b.String()
}

func TestDateutilCorpus(t *testing.T) {
	corpus := loadDateutilCorpus(t)
	t.Logf("dateutil %s, seed %d: %d rules generated, %d compared (normalised %v), excluded %v",
		corpus.Dateutil, corpus.Seed, corpus.Generated, corpus.Kept, corpus.Normalised, corpus.Excluded)
	// The cases are independent and a Rule is safe for concurrent use, so they run on every CPU;
	// the results are read back in corpus order.
	type result struct {
		msg    string
		gaveUp bool
	}
	results := make([]result, len(corpus.Cases))
	var wg sync.WaitGroup
	next := make(chan int)
	for range runtime.GOMAXPROCS(0) {
		wg.Go(func() {
			for i := range next {
				results[i].msg, results[i].gaveUp = checkDateutilCase(corpus.Cases[i])
			}
		})
	}
	for i := range corpus.Cases {
		next <- i
	}
	close(next)
	wg.Wait()

	failed, gaveUp := 0, 0
	for i, c := range corpus.Cases {
		msg := results[i].msg
		if results[i].gaveUp {
			gaveUp++
			t.Errorf("case %d, tz %s: gave up (ErrSearchLimit) where dateutil finds no occurrence:\n%s", c.ID, c.TZ, c.Expr)
		}
		if msg != "" {
			failed++
			if failed <= 40 {
				note := ""
				if c.Normalised != "" {
					note = ", dateutil's answer normalised for " + c.Normalised
				}
				t.Errorf("case %d, tz %s%s:\n%s\n%s", c.ID, c.TZ, note, c.Expr, msg)
			}
		}
	}
	if failed > 0 {
		t.Errorf("%d of %d cases disagree with dateutil", failed, len(corpus.Cases))
	}
	if gaveUp > 0 {
		t.Errorf("%d empty rules where abay gave up (ErrSearchLimit) instead of finding none", gaveUp)
	}
}

// checkDateutilCase runs the case through Next, Between and Latest and describes any disagreement.
// gaveUp reports a rule dateutil finds no occurrence of that made abay give up with ErrSearchLimit
// instead. The corpus has seven such rules, dense in candidates and empty of occurrences (a
// BYSETPOS no period reaches, a BYMINUTE or BYSECOND the INTERVAL never lands on). Rule.never
// proves each empty, so none may give up.
func checkDateutilCase(c dateutilCase) (msg string, gaveUp bool) {
	defer func() {
		if r := recover(); r != nil {
			msg = fmt.Sprintf("panic: %v", r)
		}
	}()
	r, err := New(c.Expr, c.TZ)
	if err != nil {
		return fmt.Sprintf("New: %v", err), false
	}
	// never must not call a rule with occurrences empty; dateutil's say which have some.
	if len(c.Want) > 0 && r.never() {
		return "never proves a rule with occurrences empty", false
	}
	if r.start != c.From {
		return fmt.Sprintf("DTSTART is %s, dateutil's %s", stamp(time.Unix(r.start, 0)), stamp(time.Unix(c.From, 0))), false
	}
	if msg, err := compareDateutil(r, c); err != nil {
		if len(c.Want) == 0 && errors.Is(err, ErrSearchLimit) {
			return "", true
		}
		return fmt.Sprintf("%s: %v", msg, err), false
	} else if msg != "" {
		return msg, false
	}
	return "", false
}

func compareDateutil(r *Rule, c dateutilCase) (string, error) {
	want := c.instants()
	from := time.Unix(c.From, 0).UTC()
	end := time.Unix(c.End, 0).UTC()
	before := from.Add(-time.Second)

	// Next, one occurrence after another from just before DTSTART.
	var got []time.Time
	at := before
	for range want {
		u, ok, err := r.Next(at)
		if err != nil {
			return fmt.Sprintf("Next(%s)", stamp(at)), err
		}
		if !ok || u.After(end) {
			break
		}
		got = append(got, u)
		at = u
	}
	if d := diffTimes(got, want); d != "" {
		return "Next: " + d, nil
	}

	// Next from between two occurrences, which starts the walk mid-period.
	prev := before
	for i, w := range want {
		mid := prev.Add(w.Sub(prev) / 2).Truncate(time.Second)
		if mid.After(prev) {
			u, ok, err := r.Next(mid)
			if err != nil {
				return fmt.Sprintf("Next(%s)", stamp(mid)), err
			}
			if !ok || !u.Equal(w) {
				return fmt.Sprintf("Next(%s), between occurrences %d and %d: got %s %v, want %s",
					stamp(mid), i-1, i, stamp(u), ok, stamp(w)), nil
			}
		}
		prev = w
	}

	// Between over the whole span also shows that nothing follows the last occurrence within it.
	between, err := r.Between(before, end)
	if err != nil {
		return "Between", err
	}
	if d := diffTimes(between, want); d != "" {
		return "Between: " + d, nil
	}

	last, ok, err := r.Latest(before, end)
	switch {
	case err != nil:
		return "Latest", err
	case len(want) == 0 && ok:
		return fmt.Sprintf("Latest: got %s, want none", stamp(last)), nil
	case len(want) > 0 && (!ok || !last.Equal(want[len(want)-1])):
		return fmt.Sprintf("Latest: got %s %v, want %s", stamp(last), ok, stamp(want[len(want)-1])), nil
	}
	return "", nil
}

// TestDateutilDeviations pins abay's reading in the classes the corpus leaves out because dateutil
// departs from RFC 5545 there (testdata/dateutil_corpus.py, EXCLUDED). The daylight saving classes
// are pinned by TestDaylightSaving. The week numbers were checked with Python's ISO calendar.
func TestDateutilDeviations(t *testing.T) {
	tests := []struct {
		name, expr string
		want       []string
	}{
		// RFC 5545 3.3.10: BYDAY is a list of days, each an alternative. dateutil keeps only the
		// days that are both a Thursday and the fourth Tuesday, which is none.
		{"BYDAY mixes plain and ordinal days", "DTSTART:20260101T090000Z\nRRULE:FREQ=MONTHLY;BYDAY=4TU,TH;COUNT=6",
			[]string{"2026-01-01 09:00", "2026-01-08 09:00", "2026-01-15 09:00", "2026-01-22 09:00",
				"2026-01-27 09:00", "2026-01-29 09:00"}},
		// RFC 5545 3.3.10: BYSETPOS counts in the whole interval, a week from WKST. The first week
		// holds Monday 19, Saturday 24 (DTSTART) and Sunday 25 June, so the second is DTSTART.
		// dateutil counts from DTSTART and gives Sunday 25.
		{"WEEKLY BYSETPOS counts the first week from WKST", "DTSTART:20280624T090000Z\nRRULE:FREQ=WEEKLY;BYDAY=MO,SA,SU;BYSETPOS=2;COUNT=3",
			[]string{"2028-06-24 09:00", "2028-07-01 09:00", "2028-07-08 09:00"}},
		// 2039-01-01 and 02 are in ISO week 2038-W52. dateutil numbers them week 53.
		{"BYWEEKNO=52 reaches into January", "DTSTART:20380601T000000Z\nRRULE:FREQ=YEARLY;BYWEEKNO=52;BYDAY=SA,SU;COUNT=4",
			[]string{"2039-01-01 00:00", "2039-01-02 00:00", "2039-12-31 00:00", "2040-01-01 00:00"}},
		// 2013 has 52 weeks, so week -52 is 2013-W01, which starts on 2012-12-31. dateutil finds
		// that day for BYWEEKNO=1 but not for -52.
		{"BYWEEKNO=-52 reaches back into December", "DTSTART:20120601T000000Z\nRRULE:FREQ=YEARLY;BYWEEKNO=-52;BYDAY=MO,TU;COUNT=4",
			[]string{"2012-12-31 00:00", "2013-01-01 00:00", "2013-12-30 00:00", "2013-12-31 00:00"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, finite := walk(t, mustNew(t, tt.expr, "UTC"), len(tt.want)+1)
			if !finite || strings.Join(got, " ") != strings.Join(tt.want, " ") {
				t.Errorf("got %v (finite %v)\nwant %v", got, finite, tt.want)
			}
		})
	}
}
