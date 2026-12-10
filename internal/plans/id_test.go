package plans

import (
	"strings"
	"testing"
)

// NewID returns distinct version 4 uuids already in Postgres's form.
func TestNewID(t *testing.T) {
	t.Parallel()
	seen := map[string]bool{}
	for range 1000 {
		id := NewID()
		if c, ok := CanonicalUUID(id); !ok || c != id {
			t.Fatalf("NewID() = %q, not a canonical uuid", id)
		}
		if id[14] != '4' || !strings.ContainsRune("89ab", rune(id[19])) {
			t.Fatalf("NewID() = %q, not version 4 with the RFC 4122 variant", id)
		}
		if seen[id] {
			t.Fatalf("NewID() returned %q twice", id)
		}
		seen[id] = true
	}
}
