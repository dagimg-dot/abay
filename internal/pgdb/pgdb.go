// Package pgdb holds the database plumbing every other abay package shares: the DB interface that
// pgx pools, connections and transactions all satisfy, a transaction helper, the advisory-locked
// transaction pg-boss uses for schema and queue DDL, and error classification.
package pgdb

import (
	"context"
	"errors"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// DB runs statements. *pgxpool.Pool, *pgx.Conn and pgx.Tx all satisfy it, so every data method can
// run on abay's own pool or inside a caller's transaction.
type DB interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Beginner starts a transaction. *pgxpool.Pool and *pgx.Conn begin a real transaction; a pgx.Tx
// begins a savepoint inside the caller's transaction, so abay never issues BEGIN or COMMIT on it.
type Beginner interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

// LockTimeoutMillis is the lock_timeout and idle_in_transaction_session_timeout, in milliseconds,
// that Transaction and Locked set for the life of their transaction. It bounds how long schema and
// queue DDL waits for a table lock before the statement fails.
const LockTimeoutMillis = 30000

// rollbackTimeout bounds the rollback InTx issues after a failure.
const rollbackTimeout = 5 * time.Second

// InTx runs fn inside a transaction begun on b and commits it when fn returns nil. Any error from
// fn, or a failed commit, rolls the transaction back and is returned.
func InTx(ctx context.Context, b Beginner, fn func(tx pgx.Tx) error) (err error) {
	tx, err := b.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			// The rollback gets its own context: the caller's may be the reason fn failed, and a
			// connection left mid-transaction must still be cleaned up.
			rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackTimeout)
			defer cancel()
			_ = tx.Rollback(rctx)
		}
	}()
	if err = fn(tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// Transaction is pg-boss's transaction(): fn runs inside a transaction that first sets
// lock_timeout and idle_in_transaction_session_timeout to LockTimeoutMillis.
func Transaction(ctx context.Context, b Beginner, fn func(tx pgx.Tx) error) error {
	return InTx(ctx, b, func(tx pgx.Tx) error {
		if err := setTimeouts(ctx, tx); err != nil {
			return err
		}
		return fn(tx)
	})
}

// Locked is the port of pg-boss's locked(): fn runs inside a Transaction that first takes the
// transaction-scoped advisory lock for (schema, key). The key comes from AdvisoryLockKeySQL, so
// abay instances on the same schema exclude each other.
// schema is the configured schema string; key is "" for the global schema lock used by install.
func Locked(ctx context.Context, b Beginner, schema, key string, fn func(tx pgx.Tx) error) error {
	return Transaction(ctx, b, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock("+AdvisoryLockKeySQL("$1")+")", AdvisoryLockName(schema, key)); err != nil {
			return err
		}
		return fn(tx)
	})
}

// AdvisoryLockKeySQL returns the SQL expression for an advisory lock key, reading the lock name
// (see AdvisoryLockName) from the parameter placeholder param, for example "$1". The expression is
// the first 64 bits of sha224(current_database() || '.abay.' || name), so the key differs per
// database and per schema. The construction is pg-boss's with abay's own marker, so abay never
// contends for a lock with a pg-boss instance in the same database.
func AdvisoryLockKeySQL(param string) string {
	return "('x' || encode(sha224((current_database() || '.abay.' || " + param + "::text)::bytea), 'hex'))::bit(64)::bigint"
}

// AdvisoryLockName is the text hashed into an advisory lock key: the normalized schema name
// followed by key, with no separator.
func AdvisoryLockName(schema, key string) string {
	return NormalizeSchemaName(schema) + key
}

var redundantlyQuoted = regexp.MustCompile(`^"[a-z_][a-z0-9_]*"$`)

// NormalizeSchemaName canonicalizes a configured schema string for the values derived from it
// rather than looked up in the catalog: the advisory lock key and the NOTIFY channel. Every
// spelling of one PostgreSQL schema gives the same result, so clients configured with MySchema,
// myschema and "myschema" share their locks and their channel. An unquoted name is folded to
// lower case, as PostgreSQL folds it; quotes that change nothing are stripped ("pgboss" becomes
// pgboss); a quoted name that needs its quotes keeps them, so it never matches an unquoted one.
func NormalizeSchemaName(schema string) string {
	if redundantlyQuoted.MatchString(schema) {
		return schema[1 : len(schema)-1]
	}
	if strings.HasPrefix(schema, `"`) {
		return schema
	}
	return strings.ToLower(schema)
}

func setTimeouts(ctx context.Context, tx pgx.Tx) error {
	ms := strconv.Itoa(LockTimeoutMillis)
	if _, err := tx.Exec(ctx, "SET LOCAL lock_timeout = "+ms); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, "SET LOCAL idle_in_transaction_session_timeout = "+ms)
	return err
}

// errNoRows is re-exported so callers can test for an empty QueryRow without importing pgx.
var errNoRows = pgx.ErrNoRows

// IsNoRows reports whether err is pgx's "no rows in result set".
func IsNoRows(err error) bool { return errors.Is(err, errNoRows) }
