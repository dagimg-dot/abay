package plans

import (
	"strings"
	"testing"
)

// NextDueDelay must read the clock through job_now() and repeat the fetch's partial-index
// predicate, so job_i11 serves it. The root package's worker tests run it against a database and
// check the plan.
func TestNextDueDelayShape(t *testing.T) {
	sql := NextDueDelay("abay", CommonJobTable)
	for _, want := range []string{
		`abay.job_now()`,
		`FROM abay.job_common`,
		`name = $1`,
		`state < 'active'`,
		`NOT blocked`,
		`min(start_after)`,
	} {
		if !strings.Contains(sql, want) {
			t.Errorf("NextDueDelay lacks %q:\n%s", want, sql)
		}
	}
	if strings.Contains(sql, "now()") && strings.Count(sql, "now()") != strings.Count(sql, "job_now()") {
		t.Errorf("NextDueDelay reads now() directly:\n%s", sql)
	}
	if strings.Contains(sql, "$2") {
		t.Errorf("NextDueDelay binds more than the queue name:\n%s", sql)
	}
}
