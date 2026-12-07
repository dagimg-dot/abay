// Package schema installs, checks and migrates abay's schema and validates the names abay
// interpolates into SQL.
//
// abay numbers its own schema versions (Version). The layout and SQL are derived from pg-boss
// schema 48 (see NOTICE), but abay owns the schema: it installs it on an empty database, upgrades an
// older abay schema step by step, and refuses a schema newer than it knows, which includes any
// schema created by pg-boss.
package schema

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/dagimg-dot/abay/internal/pgdb"
)

var (
	// ErrNotInstalled means the schema holds no abay install and the caller asked abay not to
	// install one.
	ErrNotInstalled = errors.New("abay schema is not installed")

	// ErrVersionTooOld means the schema holds an abay install older than Version that was not
	// upgraded: the caller did not allow migrations, or this release has no migration from that
	// version.
	ErrVersionTooOld = errors.New("abay schema is older than this release and was not upgraded")

	// ErrVersionTooNew means the schema's version is newer than Version. A later abay release
	// installed it, or it is not an abay schema at all (pg-boss's versions are all higher).
	ErrVersionTooNew = errors.New("abay schema is newer than this release supports")

	// ErrCaseVariant means the configured schema is not installed but a schema whose name differs
	// only by case is.
	ErrCaseVariant = errors.New("abay is installed in a schema whose name differs only in case")
)

// Querier is what the read-only checks need: a DB that can also begin a transaction for Install.
type Querier interface {
	pgdb.DB
	pgdb.Beginner
}

// IsInstalled reports whether the schema has a version table. The install creates it in the same
// transaction as everything else, so its presence means a committed install.
//
// It reads pg_class with an ordinary query rather than to_regclass(). to_regclass() looks the name
// up through the catalog cache, which a transaction refreshes only at its start and when it takes a
// table lock, not when it takes an advisory lock: an installer that waited on the install lock while
// another committed would still miss the new table and install a second time.
func IsInstalled(ctx context.Context, db pgdb.DB, schema string) (bool, error) {
	var found bool
	err := db.QueryRow(ctx, `
    SELECT EXISTS (
      SELECT 1 FROM pg_catalog.pg_class c
      JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
      WHERE n.nspname = $1 AND c.relname = 'version' AND c.relkind IN ('r', 'p')
    )`, Resolve(schema)).Scan(&found)
	return found, err
}

// InstalledVersion returns the version stored in the schema's version table. ok is false when the
// table has no row. The table must exist (see IsInstalled).
func InstalledVersion(ctx context.Context, db pgdb.DB, schema string) (version int, ok bool, err error) {
	rows, err := db.Query(ctx, `SELECT version from `+Qualify(schema, "version"))
	if err != nil {
		return 0, false, err
	}
	versions, err := pgx.CollectRows(rows, pgx.RowTo[int32])
	if err != nil || len(versions) == 0 {
		return 0, false, err
	}
	return int(versions[0]), true, nil
}

// caseVariants lists installed schemas whose name differs from the configured one by case
// alone. Postgres folds a bare name and stores a quoted one verbatim, so MySchema and "MySchema"
// are two schemas that look nearly the same in config.
func caseVariants(ctx context.Context, db pgdb.DB, schema string) ([]string, error) {
	rows, err := db.Query(ctx, `
    SELECT n.nspname as name
    FROM pg_namespace n
    JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = 'version' AND c.relkind IN ('r', 'p')
    WHERE lower(n.nspname) = lower($1) AND n.nspname <> $1
    ORDER BY n.nspname
  `, Resolve(schema))
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// AssertNoCaseVariant refuses to install into a schema when a schema whose name differs only by
// case already holds an install, because the caller most likely mis-spelled the quoting and
// would otherwise get a second, empty install beside their data. A catalog probe that fails is not
// evidence of a problem and never blocks the install.
func AssertNoCaseVariant(ctx context.Context, db pgdb.DB, schema string) error {
	variants, err := caseVariants(ctx, db, schema)
	if err != nil || len(variants) == 0 {
		return nil
	}
	quoted := make([]string, len(variants))
	spellings := make([]string, len(variants))
	for i, v := range variants {
		quoted[i] = `"` + v + `"`
		if bareLower.MatchString(v) {
			spellings[i] = v
		} else {
			spellings[i] = `"` + v + `"`
		}
	}
	return fmt.Errorf("%w: abay is not installed in schema %s, but is installed in %s. "+
		"PostgreSQL folds unquoted names to lower case and stores quoted names verbatim, so these are different schemas. "+
		"To use the existing installation, set Schema to %s. "+
		"To install a new schema beside it anyway, set AllowSchemaCaseVariant",
		ErrCaseVariant, schema, strings.Join(quoted, ", "), strings.Join(spellings, " or "))
}

// Install creates schema Version: every statement of installStatements runs, one at a time and in
// order, inside one transaction holding the global install advisory lock. Inside the lock it checks
// again whether the schema is installed and does nothing if so, so any number of concurrent starters
// all succeed and leave one install. With createSchema the schema itself is created if missing;
// without it, a missing schema fails the install. installed reports whether this call did the
// install.
func Install(ctx context.Context, db pgdb.Beginner, schema string, createSchema bool) (installed bool, err error) {
	stmts, err := installStatements(schema, createSchema)
	if err != nil {
		return false, err
	}
	err = pgdb.Locked(ctx, db, schema, "", func(tx pgx.Tx) error {
		done, err := IsInstalled(ctx, tx, schema)
		if err != nil || done {
			return err
		}
		for _, stmt := range stmts {
			if _, err := tx.Exec(ctx, stmt); err != nil {
				return fmt.Errorf("install abay schema %s: %w", schema, err)
			}
		}
		installed = true
		return nil
	})
	if err != nil {
		installed = false
	}
	return installed, err
}

// EnsureOptions are the settings the start decision reads.
type EnsureOptions struct {
	// Schema is the configured schema string. It must have passed ValidateName.
	Schema string
	// Migrate allows Ensure to install the schema when it is missing and to upgrade it when it is
	// older than Version. When false Ensure only checks, and a missing or older schema is an error.
	Migrate bool
	// CreateSchema lets the install create the Postgres schema itself.
	CreateSchema bool
	// AllowCaseVariant skips the case-variant guard before an install.
	AllowCaseVariant bool
}

// EnsureResult describes what Ensure found and did.
type EnsureResult struct {
	// Installed is true when this call installed the schema.
	Installed bool
	// MigratedFrom is the version this call upgraded the schema from, or 0 when it did not migrate.
	MigratedFrom int
	// Version is the schema version in the database when Ensure returned: Version on success.
	Version int
}

// Ensure makes the start decision:
//   - schema missing: installed when Migrate is set (after the case-variant guard), else
//     ErrNotInstalled;
//   - installed at Version: accepted;
//   - installed at an older version: upgraded step by step under the install advisory lock when
//     Migrate is set, else ErrVersionTooOld. A version no migration starts from is ErrVersionTooOld
//     too;
//   - installed at a newer version: ErrVersionTooNew, whatever Migrate says, because abay's later
//     versions are not guaranteed to be additive. Every pg-boss schema falls here;
//   - a version table with no row: an error, since the version is unknown.
func Ensure(ctx context.Context, db Querier, opts EnsureOptions) (EnsureResult, error) {
	return ensure(ctx, db, opts, migrations, Version)
}

// ensure is Ensure with the migration steps and the target version as parameters, so a test can
// run a fake step.
func ensure(ctx context.Context, db Querier, opts EnsureOptions, steps []migration, target int) (EnsureResult, error) {
	var res EnsureResult
	installed, err := IsInstalled(ctx, db, opts.Schema)
	if err != nil {
		return res, err
	}
	if !installed {
		if !opts.Migrate {
			return res, fmt.Errorf("%w: schema %s", ErrNotInstalled, opts.Schema)
		}
		if !opts.AllowCaseVariant {
			if err := AssertNoCaseVariant(ctx, db, opts.Schema); err != nil {
				return res, err
			}
		}
		// When another starter installed it while this one waited for the lock, Install does
		// nothing and the version check below reads what that starter wrote.
		if res.Installed, err = Install(ctx, db, opts.Schema, opts.CreateSchema); err != nil {
			return res, err
		}
	}
	v, err := checkVersion(ctx, db, opts.Schema, target)
	res.Version = v
	if err != nil || v == target {
		return res, err
	}
	if !opts.Migrate {
		return res, fmt.Errorf("%w: schema %s is at version %d and this release of abay needs version %d. "+
			"Start abay with Migrate enabled to upgrade it", ErrVersionTooOld, opts.Schema, v, target)
	}
	from, err := migrate(ctx, db, opts.Schema, steps, target)
	if err != nil {
		return res, err
	}
	res.MigratedFrom, res.Version = from, target
	return res, nil
}

// checkVersion reads the installed version and refuses a missing row or a version above target.
func checkVersion(ctx context.Context, db pgdb.DB, schema string, target int) (int, error) {
	v, ok, err := InstalledVersion(ctx, db, schema)
	switch {
	case err != nil:
		return 0, err
	case !ok:
		return 0, fmt.Errorf("schema %s has a version table with no row, so its version is unknown: "+
			"it was not installed by abay, or its install is damaged", schema)
	case v > target:
		return v, fmt.Errorf("%w: schema %s is at version %d, but this release of abay supports schema version %d. "+
			"Upgrade abay to a release that supports version %d. "+
			"A schema created by pg-boss is not usable by abay; install abay into its own schema",
			ErrVersionTooNew, schema, v, target, v)
	}
	return v, nil
}

// migrate upgrades the schema to target inside one transaction holding the install advisory lock.
// Under the lock it reads the version again, so concurrent starters run each step once: a starter
// that waited finds the upgrade done and returns 0. It returns the version it upgraded from. The
// steps and the version row update commit together or not at all.
func migrate(ctx context.Context, db pgdb.Beginner, schema string, steps []migration, target int) (from int, err error) {
	err = pgdb.Locked(ctx, db, schema, "", func(tx pgx.Tx) error {
		v, err := checkVersion(ctx, tx, schema, target)
		if err != nil || v == target {
			return err
		}
		path, err := migrationPath(steps, v, target)
		if err != nil {
			return fmt.Errorf("%w: schema %s is at version %d, which this release of abay cannot upgrade to version %d: %w",
				ErrVersionTooOld, schema, v, target, err)
		}
		for _, step := range path {
			stmts, err := step.statements(schema)
			if err != nil {
				return err
			}
			for _, stmt := range stmts {
				if _, err := tx.Exec(ctx, stmt); err != nil {
					return fmt.Errorf("migrate abay schema %s from version %d: %w", schema, step.from, err)
				}
			}
		}
		if _, err := tx.Exec(ctx, `UPDATE `+Qualify(schema, "version")+` SET version = $1`, target); err != nil {
			return fmt.Errorf("migrate abay schema %s: write version: %w", schema, err)
		}
		from = v
		return nil
	})
	if err != nil {
		return 0, err
	}
	return from, nil
}
