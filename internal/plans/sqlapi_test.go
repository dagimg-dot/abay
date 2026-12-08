package plans

import (
	"regexp"
	"strings"
	"testing"
)

// The functions embed InsertJobs verbatim, for both the plain and the NOTIFY variant, with only the
// target table turned into %I.%I and % doubled for format().
func TestSQLAPIEmbedsInsertJobs(t *testing.T) {
	for _, s := range []string{"abay", `"My-Schema"`} {
		fns := SQLAPIFunctions(s)
		if len(fns) != 4 {
			t.Fatalf("%s: %d functions", s, len(fns))
		}
		for _, notify := range []bool{false, true} {
			want := InsertJobs(s, InsertJobsOptions{Table: "T", Notify: notify})
			want = strings.Replace(strings.ReplaceAll(want, "%", "%%"), q(s, "T"), "%I.%I", 1)
			for i, fn := range fns[:2] {
				if !strings.Contains(fn, apiInsertTag+want+apiInsertTag) {
					t.Errorf("%s: function %d does not embed InsertJobs (notify=%v)", s, i, notify)
				}
			}
		}
		// publish embeds PublishJobs verbatim, both variants.
		for _, debounce := range []bool{false, true} {
			want := PublishJobs(s, PublishJobsOptions{Debounce: debounce})
			if !strings.Contains(fns[2], publishTag+want+publishTag) {
				t.Errorf("%s: publish does not embed PublishJobs (debounce=%v)", s, debounce)
			}
		}
		// upsert embeds InsertJobs with and without upsert_by_key, both notify variants.
		for _, notify := range []bool{false, true} {
			for _, byKey := range []bool{false, true} {
				want := InsertJobs(s, InsertJobsOptions{Table: "T", Notify: notify, UpsertByKey: byKey})
				want = strings.Replace(strings.ReplaceAll(want, "%", "%%"), q(s, "T"), "%I.%I", 1)
				if !strings.Contains(fns[3], apiInsertTag+want+apiInsertTag) {
					t.Errorf("%s: upsert does not embed InsertJobs (notify=%v, upsertByKey=%v)", s, notify, byKey)
				}
			}
		}
		if !strings.Contains(fns[0], "FUNCTION "+s+".send(") || !strings.Contains(fns[1], "FUNCTION "+s+".send_batch(") ||
			!strings.Contains(fns[2], "FUNCTION "+s+".publish(") || !strings.Contains(fns[3], "FUNCTION "+s+".upsert(") {
			t.Errorf("%s: functions are not created in the schema", s)
		}
		for _, fn := range fns {
			if !strings.Contains(fn, "SECURITY INVOKER") || strings.Contains(fn, "SECURITY DEFINER") {
				t.Errorf("%s: functions must be SECURITY INVOKER", s)
			}
		}
	}
}

// The upsert function's update is UpdateJob: its format() template filled with each variant's parts,
// as the function fills it, gives UpdateJob's text, and the function holds every part.
func TestSQLAPIEmbedsUpdateJob(t *testing.T) {
	for _, s := range []string{"abay", `"My-Schema"`} {
		fn := upsertFunction(s)
		tmpl := apiUpdate(s)
		if !strings.Contains(fn, tmpl) {
			t.Fatalf("%s: upsert does not hold the update template", s)
		}
		tmpl = strings.TrimSuffix(strings.TrimPrefix(tmpl, apiUpdateTag), apiUpdateTag)
		for _, tc := range []struct {
			byKey bool
			match string
		}{{false, ""}, {true, MatchNewest}, {true, MatchOldest}, {true, MatchAll}} {
			for _, data := range []bool{false, true} {
				for _, notify := range []bool{false, true} {
					target, set, tail := updateTarget(tc.byKey, tc.match), updateData(data), updateTail(s, notify)
					// format(): %1$I.%2$I is the table, %N$s a part, %% a percent sign.
					got := strings.NewReplacer(apiUpdateFormats, q(s, "T"), "%3$s", target, "%4$s", set, "%5$s", tail, "%%", "%").Replace(tmpl)
					want := UpdateJob(s, UpdateJobOptions{Table: "T", ByKey: tc.byKey, Match: tc.match, Data: data, Notify: notify})
					if got != want {
						t.Errorf("%s %+v data=%v notify=%v: the template does not give UpdateJob\ngot:  %s\nwant: %s", s, tc, data, notify, got, want)
					}
					for _, part := range []string{target, set, tail} {
						if part != "" && !strings.Contains(fn, apiPartTag+part+apiPartTag) {
							t.Errorf("%s: upsert does not hold the part %q", s, part)
						}
					}
				}
			}
		}
	}
}

// Every option key but the debounce switch is a column the insert's recordset reads, so a key
// cannot be accepted and then silently ignored.
func TestSQLAPIKeysAreRecordsetColumns(t *testing.T) {
	cols := JobRecordsetColumns("")
	seen := map[string]bool{}
	for _, keys := range [][]string{SendOptionKeys(), SendBatchJobKeys()} {
		for _, k := range keys {
			if k == apiDebounceOption {
				continue
			}
			re := regexp.MustCompile(`(^|\s)"?` + regexp.QuoteMeta(k) + `"? `)
			if !re.MatchString(cols) {
				t.Errorf("option %s is not a recordset column", k)
			}
		}
	}
	for _, k := range SendOptionKeys() {
		if seen[k] {
			t.Errorf("option %s listed twice", k)
		}
		seen[k] = true
	}
	if seen["data"] || !seen[apiDebounceOption] {
		t.Error("send takes data as an argument and singletonNextSlot as an option")
	}
	// upsert takes every key an update acts on, plus match, and no throttle slot.
	for _, k := range UpsertOptionKeys() {
		if k == apiMatchOption {
			continue
		}
		re := regexp.MustCompile(`(^|\s)"?` + regexp.QuoteMeta(k) + `"? `)
		if !re.MatchString(cols) {
			t.Errorf("upsert option %s is not a recordset column", k)
		}
	}
	upsert := " " + strings.Join(UpsertOptionKeys(), " ") + " "
	if strings.Contains(upsert, " singletonSeconds ") || strings.Contains(upsert, " "+apiDebounceOption+" ") ||
		!strings.Contains(upsert, " "+apiMatchOption+" ") || !strings.Contains(upsert, " singletonKey ") {
		t.Errorf("upsert keys: %s", upsert)
	}
	batch := strings.Join(SendBatchJobKeys(), " ")
	if !strings.Contains(batch, "data") || strings.Contains(batch, apiDebounceOption) {
		t.Error("send_batch jobs take data and have no debounce")
	}
}
