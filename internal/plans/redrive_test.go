package plans

import (
	"strings"
	"testing"
)

// The redrive and its preview filter by the same predicate text, so a preview can never count a job
// the redrive would skip or skip one it would move.
func TestRedriveSharesPredicate(t *testing.T) {
	for _, table := range []string{CommonJobTable, "j" + strings.Repeat("a", 56)} {
		where := redriveWhere("abay", table)
		if !strings.Contains(RedriveJobs("abay", table), where) {
			t.Errorf("RedriveJobs on %s does not use redriveWhere", table)
		}
		if n := strings.Count(PreviewRedrive("abay", table), where); n != 2 {
			t.Errorf("PreviewRedrive on %s uses redriveWhere %d times, want 2", table, n)
		}
	}
}
