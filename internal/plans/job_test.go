package plans

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/dagimg-dot/abay/internal/testdb"
)

// CanonicalUUID accepts exactly the spellings Postgres's uuid type accepts and renders them as
// uuid::text does, since the attempt fence compares id::text.
func TestCanonicalUUIDMatchesPostgres(t *testing.T) {
	pool := testdb.Pool(t, 2)
	ctx := context.Background()
	inputs := []string{
		"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
		"A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11",
		"{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11}",
		"a0eebc999c0b4ef8bb6d6bb9bd380a11",
		"a0ee-bc99-9c0b-4ef8-bb6d-6bb9-bd38-0a11",
		"{a0eebc999c0b4ef8bb6d6bb9bd380a11}",
		"",
		"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a1",
		"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a111",
		"{a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
		"a0eebc99--9c0b-4ef8-bb6d-6bb9bd380a11",
		"-a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
		"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11-",
		"g0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
		" a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11",
	}
	for _, in := range inputs {
		var pg string
		pgOK := true
		if err := pool.QueryRow(ctx, `SELECT $1::text::uuid::text`, in).Scan(&pg); err != nil {
			pgOK = false
		}
		got, ok := CanonicalUUID(in)
		// Postgres trims surrounding whitespace; abay is stricter and refuses it.
		if in == " a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11" {
			if ok {
				t.Errorf("CanonicalUUID(%q) accepted padding", in)
			}
			continue
		}
		if ok != pgOK || got != pg {
			t.Errorf("CanonicalUUID(%q) = %q, %v; Postgres says %q, %v", in, got, ok, pg, pgOK)
		}
	}
}

func TestAttemptPairs(t *testing.T) {
	got := AttemptPairs([]string{"a", "b"}, []int{0, 12})
	if !slices.Equal(got, []string{"a:0", "b:12"}) {
		t.Fatalf("AttemptPairs = %v", got)
	}
}

// The group shapes of FetchNextJob: the probe for a default limit of 1 without tiers, the count map
// otherwise, and the parameters numbered in pg-boss's order after $2.
func TestFetchNextJobGroupShapes(t *testing.T) {
	probe := FetchNextJob("abay", FetchOptions{Table: "job_common", Limit: 1, GroupConcurrency: true, GroupLimitOne: true})
	if !strings.Contains(probe, "active_group_probe") || strings.Contains(probe, "active_group_count_map") {
		t.Errorf("a default limit of 1 without tiers should take the probe:\n%s", probe)
	}
	if !strings.Contains(probe, "<= $3::int") {
		t.Errorf("the default limit should be $3:\n%s", probe)
	}
	counted := FetchNextJob("abay", FetchOptions{Table: "job_common", Limit: 1, GroupConcurrency: true})
	if strings.Contains(counted, "active_group_probe") || !strings.Contains(counted, "active_group_count_map AS MATERIALIZED") {
		t.Errorf("a default limit above 1 should take the count map:\n%s", counted)
	}
	all := FetchNextJob("abay", FetchOptions{
		Table: "job_common", Policy: PolicySingleton, Limit: 5, IgnoreGroups: true, GroupConcurrency: true,
		GroupTiers: true, GroupLimitOne: true, MinPriority: true, MaxPriority: true,
	})
	for _, want := range []string{
		"<> ALL($3::text[])",
		"COALESCE(($5::text::jsonb ->> group_tier)::int, $4::int)",
		"j.priority >= $6::int",
		"j.priority <= $7::int",
		"active_group_count_map AS MATERIALIZED",
		"FROM singleton_ranking t",
		"WHERE singleton_rn = 1",
		"j.id = ANY (ARRAY(SELECT id FROM group_filtered))",
	} {
		if !strings.Contains(all, want) {
			t.Errorf("every option set: missing %q in\n%s", want, all)
		}
	}
	if strings.Contains(all, "active_group_probe") {
		t.Errorf("tiers should take the count map even with a default limit of 1")
	}
}
