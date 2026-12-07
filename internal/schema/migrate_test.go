package schema

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dagimg-dot/abay/internal/testdb"
)

// Every version below Version must have a step, or an older abay schema could not be upgraded.
func TestMigrationsCoverEveryVersion(t *testing.T) {
	t.Parallel()
	if _, err := migrationPath(migrations, 1, Version); err != nil {
		t.Fatal(err)
	}
	seen := map[int]bool{}
	for _, m := range migrations {
		if m.from < 1 || m.from >= Version || seen[m.from] {
			t.Errorf("migration from %d is out of range or repeated", m.from)
		}
		seen[m.from] = true
	}
}

// fakeSteps upgrade Version to Version+2 through two steps that each create a table. CREATE TABLE
// without IF NOT EXISTS fails when a step runs twice.
func fakeSteps() []migration {
	step := func(from int, table string) migration {
		return migration{from: from, statements: func(schema string) ([]string, error) {
			return []string{`CREATE TABLE ` + Qualify(schema, table) + ` (id int)`}, nil
		}}
	}
	return []migration{step(Version+1, "fake_m2"), step(Version, "fake_m1")}
}

func TestEnsureMigratesStepByStep(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := testdb.Pool(t, 2)
	schema := testdb.Schema(t)
	target := Version + 2

	if _, err := Install(ctx, pool, schema, true); err != nil {
		t.Fatal(err)
	}

	// Without Migrate an older schema is refused and nothing runs.
	_, err := ensure(ctx, pool, EnsureOptions{Schema: schema}, fakeSteps(), target)
	if !errors.Is(err, ErrVersionTooOld) || !strings.Contains(err.Error(), "Migrate") {
		t.Fatalf("check-only: want ErrVersionTooOld naming Migrate, got %v", err)
	}

	res, err := ensure(ctx, pool, EnsureOptions{Schema: schema, Migrate: true}, fakeSteps(), target)
	if err != nil {
		t.Fatal(err)
	}
	if res.Installed || res.MigratedFrom != Version || res.Version != target {
		t.Fatalf("migrate: %+v", res)
	}
	for _, table := range []string{"fake_m1", "fake_m2"} {
		if !tableIn(t, ctx, pool, schema, table) {
			t.Errorf("step creating %s did not run", table)
		}
	}
	if v, _, _ := InstalledVersion(ctx, pool, schema); v != target {
		t.Fatalf("version row: %d, want %d", v, target)
	}

	// At the target nothing runs again; this release, which knows only Version, refuses it.
	res, err = ensure(ctx, pool, EnsureOptions{Schema: schema, Migrate: true}, fakeSteps(), target)
	if err != nil || res.MigratedFrom != 0 || res.Version != target {
		t.Fatalf("second ensure: %+v %v", res, err)
	}
	if _, err := Ensure(ctx, pool, EnsureOptions{Schema: schema, Migrate: true}); !errors.Is(err, ErrVersionTooNew) {
		t.Fatalf("release ensure on a migrated schema: want ErrVersionTooNew, got %v", err)
	}
}

// A missing step fails the whole upgrade: the earlier steps roll back with the version row.
func TestEnsureMigrationGapRollsBack(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := testdb.Pool(t, 2)
	schema := testdb.Schema(t)

	if _, err := Install(ctx, pool, schema, true); err != nil {
		t.Fatal(err)
	}
	_, err := ensure(ctx, pool, EnsureOptions{Schema: schema, Migrate: true}, fakeSteps(), Version+3)
	if !errors.Is(err, ErrVersionTooOld) || !strings.Contains(err.Error(), "no migration from schema version") {
		t.Fatalf("want ErrVersionTooOld for the gap, got %v", err)
	}
	if tableIn(t, ctx, pool, schema, "fake_m1") {
		t.Error("the step before the gap was not rolled back")
	}
	if v, _, _ := InstalledVersion(ctx, pool, schema); v != Version {
		t.Fatalf("version row: %d, want %d", v, Version)
	}
}

// A failing statement fails the upgrade and leaves the schema at its version.
func TestEnsureMigrationFailureRollsBack(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := testdb.Pool(t, 2)
	schema := testdb.Schema(t)

	if _, err := Install(ctx, pool, schema, true); err != nil {
		t.Fatal(err)
	}
	steps := []migration{fakeSteps()[1], {from: Version + 1, statements: func(string) ([]string, error) {
		return []string{`SELECT 1/0`}, nil
	}}}
	if _, err := ensure(ctx, pool, EnsureOptions{Schema: schema, Migrate: true}, steps, Version+2); err == nil {
		t.Fatal("failing step succeeded")
	}
	if tableIn(t, ctx, pool, schema, "fake_m1") {
		t.Error("the step before the failure was not rolled back")
	}
	if v, _, _ := InstalledVersion(ctx, pool, schema); v != Version {
		t.Fatalf("version row: %d, want %d", v, Version)
	}
}

// Concurrent starters run each step once: the version is read again under the install lock.
func TestConcurrentMigrate(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	schema := testdb.Schema(t)
	setup := testdb.Pool(t, 2)
	if _, err := Install(ctx, setup, schema, true); err != nil {
		t.Fatal(err)
	}

	const starters = 6
	var wg sync.WaitGroup
	results := make([]EnsureResult, starters)
	errs := make([]error, starters)
	for i := range starters {
		pool := testdb.Pool(t, 1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], errs[i] = ensure(ctx, pool, EnsureOptions{Schema: schema, Migrate: true}, fakeSteps(), Version+2)
		}()
	}
	wg.Wait()

	migrated := 0
	for i := range starters {
		if errs[i] != nil {
			t.Errorf("starter %d: %v", i, errs[i])
		}
		if results[i].MigratedFrom != 0 {
			migrated++
		}
	}
	if migrated != 1 {
		t.Errorf("%d starters migrated; want exactly 1", migrated)
	}
}

// tableIn reads pg_class, never to_regclass, which can miss a table another session just committed.
func tableIn(t *testing.T, ctx context.Context, pool *pgxpool.Pool, schema, table string) bool {
	t.Helper()
	var found bool
	err := pool.QueryRow(ctx, `
    SELECT EXISTS (
      SELECT 1 FROM pg_catalog.pg_class c
      JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
      WHERE n.nspname = $1 AND c.relname = $2
    )`, Resolve(schema), table).Scan(&found)
	if err != nil {
		t.Fatal(err)
	}
	return found
}
