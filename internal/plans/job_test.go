package plans

import (
	"context"
	"slices"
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
