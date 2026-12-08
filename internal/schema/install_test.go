package schema

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/dagimg-dot/abay/internal/testdb"
)

func TestEnsureFreshInstall(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := testdb.Pool(t, 4)
	schema := testdb.Schema(t)

	res, err := Ensure(ctx, pool, EnsureOptions{Schema: schema, Migrate: true, CreateSchema: true})
	if err != nil {
		t.Fatal(err)
	}
	if !res.Installed || res.Version != Version || res.MigratedFrom != 0 {
		t.Fatalf("unexpected result %+v", res)
	}

	// Already installed: no second install, same version.
	res, err = Ensure(ctx, pool, EnsureOptions{Schema: schema, Migrate: true, CreateSchema: true})
	if err != nil {
		t.Fatal(err)
	}
	if res.Installed || res.Version != Version {
		t.Fatalf("second Ensure: %+v", res)
	}

	// Check-only on an installed schema succeeds.
	if _, err := Ensure(ctx, pool, EnsureOptions{Schema: schema}); err != nil {
		t.Fatalf("check-only on installed schema: %v", err)
	}
}

// A fresh install carries nothing of pg-boss's background async migrations (BAM): no bam table, no
// job_table_run_async function that fills it, and no version.bam_on claim column.
func TestInstallHasNoBam(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := testdb.Pool(t, 4)
	schema := testdb.Schema(t)
	if _, err := Install(ctx, pool, schema, true); err != nil {
		t.Fatal(err)
	}
	var objects []string
	rows, err := pool.Query(ctx, `
    SELECT 'table ' || c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = $1 AND c.relname = 'bam'
    UNION ALL
    SELECT 'function ' || p.proname FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
    WHERE n.nspname = $1 AND p.proname = 'job_table_run_async'
    UNION ALL
    SELECT 'column version.' || a.attname FROM pg_attribute a
    JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = $1 AND c.relname = 'version' AND a.attname = 'bam_on' AND NOT a.attisdropped`, Resolve(schema))
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var o string
		if err := rows.Scan(&o); err != nil {
			t.Fatal(err)
		}
		objects = append(objects, o)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(objects) != 0 {
		t.Fatalf("a fresh install has BAM objects: %v", objects)
	}
}

func TestEnsureCheckOnlyRefusesMissingSchema(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := testdb.Pool(t, 2)
	schema := testdb.Schema(t)

	_, err := Ensure(ctx, pool, EnsureOptions{Schema: schema, Migrate: false, CreateSchema: true})
	if !errors.Is(err, ErrNotInstalled) {
		t.Fatalf("want ErrNotInstalled, got %v", err)
	}
	if ok, _ := IsInstalled(ctx, pool, schema); ok {
		t.Fatal("check-only start installed the schema")
	}
}

func TestEnsureWithoutCreateSchemaFailsOnMissingSchema(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := testdb.Pool(t, 2)
	schema := testdb.Schema(t)

	if _, err := Ensure(ctx, pool, EnsureOptions{Schema: schema, Migrate: true, CreateSchema: false}); err == nil {
		t.Fatal("install without CreateSchema into a missing schema succeeded")
	}

	// With the schema created by someone else, the same settings install into it.
	testdb.Exec(t, `CREATE SCHEMA `+schema)
	res, err := Ensure(ctx, pool, EnsureOptions{Schema: schema, Migrate: true, CreateSchema: false})
	if err != nil || !res.Installed {
		t.Fatalf("install into existing schema: %+v, %v", res, err)
	}
}

func TestEnsureOlderVersion(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := testdb.Pool(t, 2)
	schema := testdb.Schema(t)

	if _, err := Install(ctx, pool, schema, true); err != nil {
		t.Fatal(err)
	}
	testdb.Exec(t, `UPDATE `+schema+`.version SET version = 0`)

	// Without Migrate an older schema is refused; with it, this release has no step from 0.
	for _, migrate := range []bool{false, true} {
		_, err := Ensure(ctx, pool, EnsureOptions{Schema: schema, Migrate: migrate, CreateSchema: true})
		if !errors.Is(err, ErrVersionTooOld) {
			t.Fatalf("migrate=%v: want ErrVersionTooOld, got %v", migrate, err)
		}
		if !strings.Contains(err.Error(), "version 0") {
			t.Errorf("migrate=%v: error does not name the version found: %v", migrate, err)
		}
	}
	v, ok, err := InstalledVersion(ctx, pool, schema)
	if err != nil || !ok || v != 0 {
		t.Fatalf("version row changed: %d %v %v", v, ok, err)
	}
}

// A schema newer than this release, such as any schema pg-boss created, is refused whatever
// Migrate says, and left untouched.
func TestEnsureNewerVersion(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := testdb.Pool(t, 2)
	schema := testdb.Schema(t)

	if _, err := Install(ctx, pool, schema, true); err != nil {
		t.Fatal(err)
	}
	testdb.Exec(t, `UPDATE `+schema+`.version SET version = 48`)

	for _, migrate := range []bool{true, false} {
		res, err := Ensure(ctx, pool, EnsureOptions{Schema: schema, Migrate: migrate, CreateSchema: true})
		if !errors.Is(err, ErrVersionTooNew) {
			t.Fatalf("migrate=%v: want ErrVersionTooNew, got %v", migrate, err)
		}
		if res.Version != 48 || res.Installed || res.MigratedFrom != 0 {
			t.Errorf("migrate=%v: %+v", migrate, res)
		}
		for _, want := range []string{"version 48", "version " + strconv.Itoa(Version), "pg-boss"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("migrate=%v: error does not mention %q: %v", migrate, want, err)
			}
		}
	}
	if v, _, _ := InstalledVersion(ctx, pool, schema); v != 48 {
		t.Fatalf("version row changed to %d", v)
	}
}

// A version table with no row means the version is unknown, which is refused either way.
func TestEnsureEmptyVersionTable(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := testdb.Pool(t, 2)
	schema := testdb.Schema(t)

	if _, err := Install(ctx, pool, schema, true); err != nil {
		t.Fatal(err)
	}
	testdb.Exec(t, `DELETE FROM `+schema+`.version`)

	for _, migrate := range []bool{true, false} {
		res, err := Ensure(ctx, pool, EnsureOptions{Schema: schema, Migrate: migrate})
		if err == nil || !strings.Contains(err.Error(), "no row") || res.Installed {
			t.Fatalf("migrate=%v: %+v %v", migrate, res, err)
		}
	}
}

func TestConcurrentInstall(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	schema := testdb.Schema(t)

	const starters = 12
	var wg sync.WaitGroup
	results := make([]EnsureResult, starters)
	errs := make([]error, starters)
	for i := range starters {
		// Each starter has its own pool, as separate processes would.
		pool := testdb.Pool(t, 2)
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], errs[i] = Ensure(ctx, pool, EnsureOptions{Schema: schema, Migrate: true, CreateSchema: true})
		}()
	}
	wg.Wait()

	installs := 0
	for i := range starters {
		if errs[i] != nil {
			t.Errorf("starter %d: %v", i, errs[i])
		}
		if results[i].Installed {
			installs++
		}
		if results[i].Version != Version {
			t.Errorf("starter %d saw version %d", i, results[i].Version)
		}
	}
	if installs != 1 {
		t.Errorf("%d starters installed; want exactly 1", installs)
	}

	pool := testdb.Pool(t, 2)
	var rows int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM `+schema+`.version`).Scan(&rows); err != nil || rows != 1 {
		t.Fatalf("version rows: %d, %v", rows, err)
	}
	live := introspect(t, ctx, pool, schema)
	want := loadManifest(t).Partitioned
	if len(live.Columns) != len(want.Columns) || len(live.Indexes) != len(want.Indexes) || len(live.Functions) != len(want.Functions) {
		t.Fatalf("concurrent install left an incomplete schema")
	}
}

func TestCaseVariantGuard(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := testdb.Pool(t, 2)
	lower := testdb.Schema(t)
	upper := `"` + strings.ToUpper(lower) + `"`
	t.Cleanup(func() { testdb.Drop(t, upper) })

	if _, err := Install(ctx, pool, upper, true); err != nil {
		t.Fatal(err)
	}

	_, err := Ensure(ctx, pool, EnsureOptions{Schema: lower, Migrate: true, CreateSchema: true})
	if !errors.Is(err, ErrCaseVariant) {
		t.Fatalf("want ErrCaseVariant, got %v", err)
	}
	if ok, _ := IsInstalled(ctx, pool, lower); ok {
		t.Fatal("guard did not stop the install")
	}

	res, err := Ensure(ctx, pool, EnsureOptions{Schema: lower, Migrate: true, CreateSchema: true, AllowCaseVariant: true})
	if err != nil || !res.Installed {
		t.Fatalf("AllowCaseVariant: %+v %v", res, err)
	}
}

func TestLockKeyFormula(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := testdb.Pool(t, 2)

	// The key must equal the formula written out with the name inlined, for bare and quoted schemas.
	for _, tc := range []struct{ schema, key, inlined string }{
		{"pgboss", "", "pgboss"},
		{`"pgboss"`, "create-queue", "pgbosscreate-queue"},
		{`"My-Schema"`, "delete-queue", `"My-Schema"delete-queue`},
	} {
		var want, got int64
		err := pool.QueryRow(ctx, `SELECT ('x' || encode(sha224((current_database() || '.abay.`+tc.inlined+`')::bytea), 'hex'))::bit(64)::bigint`).Scan(&want)
		if err != nil {
			t.Fatal(err)
		}
		if err := pool.QueryRow(ctx, `SELECT `+lockKeySQLForTest(), lockNameForTest(tc.schema, tc.key)).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if want != got {
			t.Errorf("%s/%s: key %d, formula key %d", tc.schema, tc.key, got, want)
		}
	}
}
