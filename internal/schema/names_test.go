package schema

import (
	"errors"
	"strings"
	"testing"

	"github.com/dagimg-dot/abay/internal/pgdb"
)

func lockKeySQLForTest() string                 { return pgdb.AdvisoryLockKeySQL("$1") }
func lockNameForTest(schema, key string) string { return pgdb.AdvisoryLockName(schema, key) }

func TestValidateName(t *testing.T) {
	t.Parallel()
	valid := []string{"pgboss", "PgBoss", "_x", "a1", `"My-Schema"`, `"has space"`, `"1starts_with_digit"`, strings.Repeat("a", 50)}
	for _, n := range valid {
		if err := ValidateName(n); err != nil {
			t.Errorf("%q: unexpected error %v", n, err)
		}
	}
	invalid := []string{"", `""`, "1abc", "my-schema", "a.b", "a b", strings.Repeat("a", 51),
		`"a"b"`, `"a'b"`, `"a%b"`, `"a$b"`, `"a.b"`, `"a\b"`, "\"a\x01b\"", "pg$boss"}
	for _, n := range invalid {
		if err := ValidateName(n); !errors.Is(err, ErrInvalidName) {
			t.Errorf("%q: want ErrInvalidName, got %v", n, err)
		}
	}
	if err := ValidateName("my-schema"); err == nil || !strings.Contains(err.Error(), `"\"my-schema\""`) {
		t.Errorf("a name quoting would fix should suggest the quoted form, got %v", err)
	}
}

func TestResolve(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{"PgBoss": "pgboss", `"PgBoss"`: "PgBoss", "pgboss": "pgboss", `"a-b"`: "a-b"} {
		if got := Resolve(in); got != want {
			t.Errorf("Resolve(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestNormalizeSchemaName(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{`"pgboss"`: "pgboss", "pgboss": "pgboss", `"PgBoss"`: `"PgBoss"`, "PgBoss": "PgBoss", `"a-b"`: `"a-b"`} {
		if got := pgdb.NormalizeSchemaName(in); got != want {
			t.Errorf("NormalizeSchemaName(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestValidateQueueName(t *testing.T) {
	t.Parallel()
	for _, n := range []string{"email", "a.b-c/d_e", "Q1", "x/y/z"} {
		if err := ValidateQueueName(n); err != nil {
			t.Errorf("%q: %v", n, err)
		}
	}
	for _, n := range []string{"", "*x", "a b", "a'b", "é", "a;b", "a\nb"} {
		if err := ValidateQueueName(n); !errors.Is(err, ErrInvalidName) {
			t.Errorf("%q: want ErrInvalidName, got %v", n, err)
		}
	}
}

func TestValidateTableName(t *testing.T) {
	t.Parallel()
	good := "j" + strings.Repeat("ab", 28)
	for _, n := range []string{"job_common", good} {
		if err := ValidateTableName(n); err != nil {
			t.Errorf("%q: %v", n, err)
		}
	}
	for _, n := range []string{"job", "job_common2", "j" + strings.Repeat("a", 55), "J" + strings.Repeat("a", 56), "j" + strings.Repeat("A", 56), "x; DROP"} {
		if err := ValidateTableName(n); err == nil {
			t.Errorf("%q: accepted", n)
		}
	}
}

func TestSQLLiteral(t *testing.T) {
	t.Parallel()
	if got := SQLLiteral(`a'b\c`); got != `E'a''b\\c'` {
		t.Errorf("SQLLiteral = %s", got)
	}
}
