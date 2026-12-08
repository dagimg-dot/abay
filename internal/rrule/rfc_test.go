package rrule

// The examples of RFC 5545 section 3.8.5.3, with the occurrence sets the RFC lists. Each runs in
// America/New_York, as the RFC's do, and lists local times. Where the RFC gives an example in two
// spellings both are run.

import (
	"strings"
	"testing"
	"time"
)

var newYork = mustLoad("America/New_York")

func mustLoad(name string) *time.Location {
	loc, err := time.LoadLocation(name)
	if err != nil {
		panic(err)
	}
	return loc
}

// walk lists up to n occurrences from DTSTART on, as local times in the rule's zone, by repeated
// Next. finite reports that the rule had no occurrence after the last one listed.
func walk(t *testing.T, r *Rule, n int) (got []string, finite bool) {
	t.Helper()
	at := time.Unix(r.start-1, 0)
	if len(r.rdates) > 0 && r.rdates[0] <= r.start {
		at = time.Unix(r.rdates[0]-1, 0)
	}
	for len(got) < n {
		u, ok, err := r.Next(at)
		if err != nil {
			t.Fatalf("Next(%v): %v", at, err)
		}
		if !ok {
			return got, true
		}
		got = append(got, u.In(r.loc).Format("2006-01-02 15:04"))
		at = u
	}
	_, ok, err := r.Next(at)
	if err != nil {
		t.Fatalf("Next(%v): %v", at, err)
	}
	return got, !ok
}

// days expands "1997-09-02 09:00" style lists written as a date prefix and day numbers.
func days(month string, hhmm string, ds ...string) []string {
	out := make([]string, len(ds))
	for i, d := range ds {
		out[i] = month + "-" + d + " " + hhmm
	}
	return out
}

func join(lists ...[]string) []string {
	var out []string
	for _, l := range lists {
		out = append(out, l...)
	}
	return out
}

const ny = "DTSTART;TZID=America/New_York:"

func TestRFC5545Examples(t *testing.T) {
	tests := []struct {
		name  string
		exprs []string
		want  []string
		// finite: the rule ends after want; otherwise want is its first occurrences.
		finite bool
	}{
		{"daily for 10 occurrences",
			[]string{ny + "19970902T090000\nRRULE:FREQ=DAILY;COUNT=10"},
			days("1997-09", "09:00", "02", "03", "04", "05", "06", "07", "08", "09", "10", "11"), true},
		{"every other day",
			[]string{ny + "19970902T090000\nRRULE:FREQ=DAILY;INTERVAL=2"},
			join(days("1997-09", "09:00", "02", "04", "06", "08", "10", "12", "14", "16", "18", "20", "22", "24", "26", "28", "30"),
				days("1997-10", "09:00", "02", "04")), false},
		{"every 10 days, 5 occurrences",
			[]string{ny + "19970902T090000\nRRULE:FREQ=DAILY;INTERVAL=10;COUNT=5"},
			join(days("1997-09", "09:00", "02", "12", "22"), days("1997-10", "09:00", "02", "12")), true},
		{"weekly for 10 occurrences",
			[]string{ny + "19970902T090000\nRRULE:FREQ=WEEKLY;COUNT=10"},
			join(days("1997-09", "09:00", "02", "09", "16", "23", "30"), days("1997-10", "09:00", "07", "14", "21", "28"),
				days("1997-11", "09:00", "04")), true},
		{"weekly until December 24, 1997",
			[]string{ny + "19970902T090000\nRRULE:FREQ=WEEKLY;UNTIL=19971224T000000Z"},
			join(days("1997-09", "09:00", "02", "09", "16", "23", "30"), days("1997-10", "09:00", "07", "14", "21", "28"),
				days("1997-11", "09:00", "04", "11", "18", "25"), days("1997-12", "09:00", "02", "09", "16", "23")), true},
		{"every other week",
			[]string{ny + "19970902T090000\nRRULE:FREQ=WEEKLY;INTERVAL=2;WKST=SU"},
			join(days("1997-09", "09:00", "02", "16", "30"), days("1997-10", "09:00", "14", "28"), days("1997-11", "09:00", "11", "25"),
				days("1997-12", "09:00", "09", "23"), days("1998-01", "09:00", "06", "20"), days("1998-02", "09:00", "03", "17")), false},
		{"weekly on Tuesday and Thursday for five weeks",
			[]string{
				ny + "19970902T090000\nRRULE:FREQ=WEEKLY;UNTIL=19971007T000000Z;WKST=SU;BYDAY=TU,TH",
				ny + "19970902T090000\nRRULE:FREQ=WEEKLY;COUNT=10;WKST=SU;BYDAY=TU,TH",
			},
			join(days("1997-09", "09:00", "02", "04", "09", "11", "16", "18", "23", "25", "30"), days("1997-10", "09:00", "02")), true},
		{"every other week on Monday, Wednesday and Friday until December 24, 1997",
			[]string{ny + "19970901T090000\nRRULE:FREQ=WEEKLY;INTERVAL=2;UNTIL=19971224T000000Z;WKST=SU;BYDAY=MO,WE,FR"},
			join(days("1997-09", "09:00", "01", "03", "05", "15", "17", "19", "29"), days("1997-10", "09:00", "01", "03", "13", "15", "17", "27", "29", "31"),
				days("1997-11", "09:00", "10", "12", "14", "24", "26", "28"), days("1997-12", "09:00", "08", "10", "12", "22")), true},
		{"every other week on Tuesday and Thursday, for 8 occurrences",
			[]string{ny + "19970902T090000\nRRULE:FREQ=WEEKLY;INTERVAL=2;COUNT=8;WKST=SU;BYDAY=TU,TH"},
			join(days("1997-09", "09:00", "02", "04", "16", "18", "30"), days("1997-10", "09:00", "02", "14", "16")), true},
		{"monthly on the first Friday for 10 occurrences",
			[]string{ny + "19970905T090000\nRRULE:FREQ=MONTHLY;COUNT=10;BYDAY=1FR"},
			[]string{"1997-09-05 09:00", "1997-10-03 09:00", "1997-11-07 09:00", "1997-12-05 09:00", "1998-01-02 09:00",
				"1998-02-06 09:00", "1998-03-06 09:00", "1998-04-03 09:00", "1998-05-01 09:00", "1998-06-05 09:00"}, true},
		{"monthly on the first Friday until December 24, 1997",
			[]string{ny + "19970905T090000\nRRULE:FREQ=MONTHLY;UNTIL=19971224T000000Z;BYDAY=1FR"},
			[]string{"1997-09-05 09:00", "1997-10-03 09:00", "1997-11-07 09:00", "1997-12-05 09:00"}, true},
		{"every other month on the first and last Sunday for 10 occurrences",
			[]string{ny + "19970907T090000\nRRULE:FREQ=MONTHLY;INTERVAL=2;COUNT=10;BYDAY=1SU,-1SU"},
			join(days("1997-09", "09:00", "07", "28"), days("1997-11", "09:00", "02", "30"), days("1998-01", "09:00", "04", "25"),
				days("1998-03", "09:00", "01", "29"), days("1998-05", "09:00", "03", "31")), true},
		{"monthly on the second-to-last Monday for 6 months",
			[]string{ny + "19970922T090000\nRRULE:FREQ=MONTHLY;COUNT=6;BYDAY=-2MO"},
			[]string{"1997-09-22 09:00", "1997-10-20 09:00", "1997-11-17 09:00", "1997-12-22 09:00", "1998-01-19 09:00", "1998-02-16 09:00"}, true},
		{"monthly on the third-to-the-last day of the month",
			[]string{ny + "19970928T090000\nRRULE:FREQ=MONTHLY;BYMONTHDAY=-3"},
			[]string{"1997-09-28 09:00", "1997-10-29 09:00", "1997-11-28 09:00", "1997-12-29 09:00", "1998-01-29 09:00", "1998-02-26 09:00"}, false},
		{"monthly on the 2nd and 15th for 10 occurrences",
			[]string{ny + "19970902T090000\nRRULE:FREQ=MONTHLY;COUNT=10;BYMONTHDAY=2,15"},
			join(days("1997-09", "09:00", "02", "15"), days("1997-10", "09:00", "02", "15"), days("1997-11", "09:00", "02", "15"),
				days("1997-12", "09:00", "02", "15"), days("1998-01", "09:00", "02", "15")), true},
		{"monthly on the first and last day of the month for 10 occurrences",
			[]string{ny + "19970930T090000\nRRULE:FREQ=MONTHLY;COUNT=10;BYMONTHDAY=1,-1"},
			[]string{"1997-09-30 09:00", "1997-10-01 09:00", "1997-10-31 09:00", "1997-11-01 09:00", "1997-11-30 09:00",
				"1997-12-01 09:00", "1997-12-31 09:00", "1998-01-01 09:00", "1998-01-31 09:00", "1998-02-01 09:00"}, true},
		{"every 18 months on the 10th thru 15th for 10 occurrences",
			[]string{ny + "19970910T090000\nRRULE:FREQ=MONTHLY;INTERVAL=18;COUNT=10;BYMONTHDAY=10,11,12,13,14,15"},
			join(days("1997-09", "09:00", "10", "11", "12", "13", "14", "15"), days("1999-03", "09:00", "10", "11", "12", "13")), true},
		{"every Tuesday, every other month",
			[]string{ny + "19970902T090000\nRRULE:FREQ=MONTHLY;INTERVAL=2;BYDAY=TU"},
			join(days("1997-09", "09:00", "02", "09", "16", "23", "30"), days("1997-11", "09:00", "04", "11", "18", "25"),
				days("1998-01", "09:00", "06", "13", "20", "27"), days("1998-03", "09:00", "03", "10", "17", "24", "31")), false},
		{"yearly in June and July for 10 occurrences",
			[]string{ny + "19970610T090000\nRRULE:FREQ=YEARLY;COUNT=10;BYMONTH=6,7"},
			[]string{"1997-06-10 09:00", "1997-07-10 09:00", "1998-06-10 09:00", "1998-07-10 09:00", "1999-06-10 09:00",
				"1999-07-10 09:00", "2000-06-10 09:00", "2000-07-10 09:00", "2001-06-10 09:00", "2001-07-10 09:00"}, true},
		{"every other year on January, February and March for 10 occurrences",
			[]string{ny + "19970310T090000\nRRULE:FREQ=YEARLY;INTERVAL=2;COUNT=10;BYMONTH=1,2,3"},
			[]string{"1997-03-10 09:00", "1999-01-10 09:00", "1999-02-10 09:00", "1999-03-10 09:00", "2001-01-10 09:00",
				"2001-02-10 09:00", "2001-03-10 09:00", "2003-01-10 09:00", "2003-02-10 09:00", "2003-03-10 09:00"}, true},
		{"every third year on the 1st, 100th and 200th day for 10 occurrences",
			[]string{ny + "19970101T090000\nRRULE:FREQ=YEARLY;INTERVAL=3;COUNT=10;BYYEARDAY=1,100,200"},
			[]string{"1997-01-01 09:00", "1997-04-10 09:00", "1997-07-19 09:00", "2000-01-01 09:00", "2000-04-09 09:00",
				"2000-07-18 09:00", "2003-01-01 09:00", "2003-04-10 09:00", "2003-07-19 09:00", "2006-01-01 09:00"}, true},
		{"every 20th Monday of the year",
			[]string{ny + "19970519T090000\nRRULE:FREQ=YEARLY;BYDAY=20MO"},
			[]string{"1997-05-19 09:00", "1998-05-18 09:00", "1999-05-17 09:00"}, false},
		{"Monday of week number 20",
			[]string{ny + "19970512T090000\nRRULE:FREQ=YEARLY;BYWEEKNO=20;BYDAY=MO"},
			[]string{"1997-05-12 09:00", "1998-05-11 09:00", "1999-05-17 09:00"}, false},
		{"every Thursday in March",
			[]string{ny + "19970313T090000\nRRULE:FREQ=YEARLY;BYMONTH=3;BYDAY=TH"},
			join(days("1997-03", "09:00", "13", "20", "27"), days("1998-03", "09:00", "05", "12", "19", "26"),
				days("1999-03", "09:00", "04", "11", "18", "25")), false},
		{"every Thursday, but only during June, July and August",
			[]string{ny + "19970605T090000\nRRULE:FREQ=YEARLY;BYDAY=TH;BYMONTH=6,7,8"},
			join(days("1997-06", "09:00", "05", "12", "19", "26"), days("1997-07", "09:00", "03", "10", "17", "24", "31"),
				days("1997-08", "09:00", "07", "14", "21", "28"), days("1998-06", "09:00", "04", "11", "18", "25"),
				days("1998-07", "09:00", "02", "09", "16", "23", "30"), days("1998-08", "09:00", "06", "13", "20", "27"),
				days("1999-06", "09:00", "03", "10", "17", "24"), days("1999-07", "09:00", "01", "08", "15", "22", "29"),
				days("1999-08", "09:00", "05", "12", "19", "26")), false},
		{"every Friday the 13th, excluding DTSTART",
			[]string{ny + "19970902T090000\nEXDATE;TZID=America/New_York:19970902T090000\nRRULE:FREQ=MONTHLY;BYDAY=FR;BYMONTHDAY=13"},
			[]string{"1998-02-13 09:00", "1998-03-13 09:00", "1998-11-13 09:00", "1999-08-13 09:00", "2000-10-13 09:00"}, false},
		{"the first Saturday that follows the first Sunday of the month",
			[]string{ny + "19970913T090000\nRRULE:FREQ=MONTHLY;BYDAY=SA;BYMONTHDAY=7,8,9,10,11,12,13"},
			[]string{"1997-09-13 09:00", "1997-10-11 09:00", "1997-11-08 09:00", "1997-12-13 09:00", "1998-01-10 09:00",
				"1998-02-07 09:00", "1998-03-07 09:00", "1998-04-11 09:00", "1998-05-09 09:00", "1998-06-13 09:00"}, false},
		{"US presidential election day",
			[]string{ny + "19961105T090000\nRRULE:FREQ=YEARLY;INTERVAL=4;BYMONTH=11;BYDAY=TU;BYMONTHDAY=2,3,4,5,6,7,8"},
			[]string{"1996-11-05 09:00", "2000-11-07 09:00", "2004-11-02 09:00"}, false},
		{"the third instance of Tuesday, Wednesday or Thursday of the month, for the next 3 months",
			[]string{ny + "19970904T090000\nRRULE:FREQ=MONTHLY;COUNT=3;BYDAY=TU,WE,TH;BYSETPOS=3"},
			[]string{"1997-09-04 09:00", "1997-10-07 09:00", "1997-11-06 09:00"}, true},
		{"the second-to-last weekday of the month",
			[]string{ny + "19970929T090000\nRRULE:FREQ=MONTHLY;BYDAY=MO,TU,WE,TH,FR;BYSETPOS=-2"},
			[]string{"1997-09-29 09:00", "1997-10-30 09:00", "1997-11-27 09:00", "1997-12-30 09:00", "1998-01-29 09:00",
				"1998-02-26 09:00", "1998-03-30 09:00"}, false},
		// The RFC writes UNTIL=19970902T170000Z, which is 13:00 EDT and so excludes the 15:00 it
		// lists (RFC 5545 erratum 3747). 21:00Z is the 17:00 EDT the text means.
		{"every 3 hours from 9:00 AM to 5:00 PM on a specific day",
			[]string{ny + "19970902T090000\nRRULE:FREQ=HOURLY;INTERVAL=3;UNTIL=19970902T210000Z"},
			[]string{"1997-09-02 09:00", "1997-09-02 12:00", "1997-09-02 15:00"}, true},
		{"every 15 minutes for 6 occurrences",
			[]string{ny + "19970902T090000\nRRULE:FREQ=MINUTELY;INTERVAL=15;COUNT=6"},
			[]string{"1997-09-02 09:00", "1997-09-02 09:15", "1997-09-02 09:30", "1997-09-02 09:45", "1997-09-02 10:00", "1997-09-02 10:15"}, true},
		{"every hour and a half for 4 occurrences",
			[]string{ny + "19970902T090000\nRRULE:FREQ=MINUTELY;INTERVAL=90;COUNT=4"},
			[]string{"1997-09-02 09:00", "1997-09-02 10:30", "1997-09-02 12:00", "1997-09-02 13:30"}, true},
		{"every 20 minutes from 9:00 AM to 4:40 PM every day",
			[]string{
				ny + "19970902T090000\nRRULE:FREQ=DAILY;BYHOUR=9,10,11,12,13,14,15,16;BYMINUTE=0,20,40",
				ny + "19970902T090000\nRRULE:FREQ=MINUTELY;INTERVAL=20;BYHOUR=9,10,11,12,13,14,15,16",
			},
			everyTwenty(), false},
		{"WKST MO changes the weeks",
			[]string{ny + "19970805T090000\nRRULE:FREQ=WEEKLY;INTERVAL=2;COUNT=4;BYDAY=TU,SU;WKST=MO"},
			days("1997-08", "09:00", "05", "10", "19", "24"), true},
		{"WKST SU changes the weeks",
			[]string{ny + "19970805T090000\nRRULE:FREQ=WEEKLY;INTERVAL=2;COUNT=4;BYDAY=TU,SU;WKST=SU"},
			days("1997-08", "09:00", "05", "17", "19", "31"), true},
		{"an invalid date is ignored and not counted",
			[]string{ny + "20070115T090000\nRRULE:FREQ=MONTHLY;BYMONTHDAY=15,30;COUNT=5"},
			[]string{"2007-01-15 09:00", "2007-01-30 09:00", "2007-02-15 09:00", "2007-03-15 09:00", "2007-03-30 09:00"}, true},
	}
	for _, tt := range tests {
		want := tt.want
		for _, expr := range tt.exprs {
			r := mustNew(t, expr, "UTC")
			got, finite := walk(t, r, len(want))
			if strings.Join(got, ", ") != strings.Join(want, ", ") {
				t.Errorf("%s: %q\n got %v\nwant %v", tt.name, expr, got, want)
			}
			if finite != tt.finite {
				t.Errorf("%s: %q: finite %v, want %v", tt.name, expr, finite, tt.finite)
			}
		}
	}
}

func everyTwenty() []string {
	var out []string
	for _, d := range []string{"1997-09-02", "1997-09-03"} {
		for h := 9; h <= 16; h++ {
			for _, m := range []int{0, 20, 40} {
				out = append(out, d+" "+time.Date(0, 1, 1, h, m, 0, 0, time.UTC).Format("15:04"))
			}
		}
	}
	return out
}

// The two long RFC examples, checked by their first and last occurrences and their count.
func TestRFC5545LongExamples(t *testing.T) {
	// "Daily until December 24, 1997": 113 occurrences, at 09:00 EDT and then 09:00 EST from
	// October 26.
	r := mustNew(t, ny+"19970902T090000\nRRULE:FREQ=DAILY;UNTIL=19971224T000000Z", "UTC")
	got, finite := walk(t, r, 200)
	if len(got) != 113 || !finite || got[0] != "1997-09-02 09:00" || got[112] != "1997-12-23 09:00" {
		t.Errorf("daily until December 24: %d, finite %v, %v ... %v", len(got), finite, got[0], got[len(got)-1])
	}
	u, _, _ := r.Next(time.Date(1997, 10, 26, 0, 0, 0, 0, newYork))
	if !u.Equal(time.Date(1997, 10, 26, 14, 0, 0, 0, time.UTC)) {
		t.Errorf("09:00 EST on October 26 is 14:00Z, got %v", u)
	}

	// "Every day in January, for 3 years", in both of the RFC's spellings: 93 occurrences.
	for _, expr := range []string{
		ny + "19980101T090000\nRRULE:FREQ=YEARLY;UNTIL=20000131T140000Z;BYMONTH=1;BYDAY=SU,MO,TU,WE,TH,FR,SA",
		ny + "19980101T090000\nRRULE:FREQ=DAILY;UNTIL=20000131T140000Z;BYMONTH=1",
	} {
		got, finite := walk(t, mustNew(t, expr, "UTC"), 200)
		if len(got) != 93 || !finite || got[0] != "1998-01-01 09:00" || got[31] != "1999-01-01 09:00" || got[92] != "2000-01-31 09:00" {
			t.Errorf("every day in January: %q: %d, finite %v", expr, len(got), finite)
		}
	}
}
