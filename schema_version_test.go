package abay

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/dagimg-dot/abay/internal/testdb"
)

// stoppedInstall installs the schema with a client and stops it, so the test can change the
// version row before the next Start.
func stoppedInstall(t *testing.T) Config {
	t.Helper()
	cfg := testConfig(t)
	c := startClient(t, cfg)
	if err := c.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
	return cfg
}

// A fresh Start installs SchemaVersion, with the SQL API functions in the schema.
func TestStartInstallsSchemaVersion(t *testing.T) {
	t.Parallel()
	c, cfg := startNew(t)
	if v := queryInt(t, c, `SELECT version FROM `+cfg.Schema+`.version`); v != SchemaVersion {
		t.Fatalf("version row %d, want %d", v, SchemaVersion)
	}
	n := queryInt(t, c, `SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
	  WHERE n.nspname = $1 AND p.proname IN ('send', 'send_batch') AND NOT p.prosecdef`, cfg.Schema)
	if n != 2 {
		t.Fatalf("%d SECURITY INVOKER SQL API functions in the schema, want 2", n)
	}
}

// A schema newer than this release, such as one created by pg-boss, is refused whatever Migrate
// says, with a message naming both versions and pg-boss.
func TestStartRefusesNewerSchema(t *testing.T) {
	t.Parallel()
	cfg := stoppedInstall(t)
	testdb.Exec(t, `UPDATE `+cfg.Schema+`.version SET version = 48`)

	for _, migrate := range []bool{true, false} {
		cfg.Migrate = Ptr(migrate)
		c := newClient(t, cfg)
		err := c.Start(context.Background())
		if !errors.Is(err, ErrSchemaTooNew) {
			t.Fatalf("migrate=%v: want ErrSchemaTooNew, got %v", migrate, err)
		}
		for _, want := range []string{"version 48", "version " + strconv.Itoa(SchemaVersion), "pg-boss"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("migrate=%v: error does not mention %q: %v", migrate, want, err)
			}
		}
	}
}

// A schema older than this release is refused without Migrate, and with Migrate when no migration
// starts from its version. The version row is left alone.
func TestStartRefusesOlderSchema(t *testing.T) {
	t.Parallel()
	cfg := stoppedInstall(t)
	testdb.Exec(t, `UPDATE `+cfg.Schema+`.version SET version = 0`)

	for _, migrate := range []bool{false, true} {
		cfg.Migrate = Ptr(migrate)
		c := newClient(t, cfg)
		if err := c.Start(context.Background()); !errors.Is(err, ErrSchemaTooOld) {
			t.Errorf("migrate=%v: want ErrSchemaTooOld, got %v", migrate, err)
		}
	}
	cfg.Migrate = nil
	testdb.Exec(t, `UPDATE `+cfg.Schema+`.version SET version = `+strconv.Itoa(SchemaVersion))
	startClient(t, cfg)
}
