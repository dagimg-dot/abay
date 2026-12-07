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
		if len(fns) != 3 {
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
		if !strings.Contains(fns[0], "FUNCTION "+s+".send(") || !strings.Contains(fns[1], "FUNCTION "+s+".send_batch(") ||
			!strings.Contains(fns[2], "FUNCTION "+s+".publish(") {
			t.Errorf("%s: functions are not created in the schema", s)
		}
		for _, fn := range fns {
			if !strings.Contains(fn, "SECURITY INVOKER") || strings.Contains(fn, "SECURITY DEFINER") {
				t.Errorf("%s: functions must be SECURITY INVOKER", s)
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
	batch := strings.Join(SendBatchJobKeys(), " ")
	if !strings.Contains(batch, "data") || strings.Contains(batch, apiDebounceOption) {
		t.Error("send_batch jobs take data and have no debounce")
	}
}
