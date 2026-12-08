// Package testdb gives integration tests a real PostgreSQL database and a throwaway schema.
//
// Tests connect to ABAY_TEST_DATABASE_URL, or to DefaultURL when it is unset. Their LISTEN
// connections use ABAY_TEST_LISTEN_URL instead when it is set, so the suite can run through a pooler
// that cannot hold LISTEN, such as PgBouncer in transaction mode. Each call to Schema
// returns a fresh random schema name and drops that schema with CASCADE when the test ends, so
// tests can run in parallel and leave nothing behind. When the database cannot be reached the test
// is skipped with a message saying where it looked.
package testdb

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// DefaultURL is the local throwaway test database used when ABAY_TEST_DATABASE_URL is unset.
const DefaultURL = "postgres://abay:abay@127.0.0.1:5466/abay?sslmode=disable"

// EnvURL names the environment variable that overrides DefaultURL.
const EnvURL = "ABAY_TEST_DATABASE_URL"

// EnvListenURL names the environment variable that, when set, points the tests' LISTEN connections
// at a database URL other than URL's: the same database reached directly, while URL goes through a
// pooler.
const EnvListenURL = "ABAY_TEST_LISTEN_URL"

// ListenURL returns ABAY_TEST_LISTEN_URL, or "" when it is unset. Tests pass it as
// Config.ListenConnString, which keeps the default path when it is empty.
func ListenURL() string { return os.Getenv(EnvListenURL) }

// ListenOrURL returns ListenURL when it is set, else URL. Tests open their own LISTEN connections
// from it.
func ListenOrURL() string {
	if u := ListenURL(); u != "" {
		return u
	}
	return URL()
}

// URL returns the connection string tests use.
func URL() string {
	if u := os.Getenv(EnvURL); u != "" {
		return u
	}
	return DefaultURL
}

var (
	reachOnce sync.Once
	reachErr  error
)

// requireReachable skips the test when the database cannot be reached. The probe runs once per
// test binary, so an absent database costs one timeout rather than one per test.
func requireReachable(t testing.TB) {
	t.Helper()
	reachOnce.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		pool, err := pgxpool.New(ctx, URL())
		if err != nil {
			reachErr = err
			return
		}
		defer pool.Close()
		reachErr = pool.Ping(ctx)
	})
	if reachErr != nil {
		t.Skipf("test database unreachable at %s (set %s to point elsewhere): %v", URL(), EnvURL, reachErr)
	}
}

// Pool returns a new connection pool to the test database, closed when the test ends. maxConns
// caps the pool's size; zero keeps pgxpool's default.
func Pool(t testing.TB, maxConns int32) *pgxpool.Pool {
	t.Helper()
	requireReachable(t)
	cfg, err := pgxpool.ParseConfig(URL())
	if err != nil {
		t.Fatalf("parse %s: %v", EnvURL, err)
	}
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatalf("connect to test database: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// Schema returns a unique schema name of the form abay_t_<24 hex digits>. The schema is not
// created; the test decides that. It is dropped with CASCADE when the test ends, after cleanups
// registered later (such as stopping a client) have run.
func Schema(t testing.TB) string {
	t.Helper()
	requireReachable(t)
	var b [12]byte
	if _, err := rand.Read(b[:]); err != nil {
		t.Fatalf("random schema name: %v", err)
	}
	name := "abay_t_" + hex.EncodeToString(b[:])
	t.Cleanup(func() { Drop(t, name) })
	return name
}

// Drop drops a schema with CASCADE on its own short-lived connection, reporting a failure as a test
// error. Tests rarely call it directly; Schema registers it.
func Drop(t testing.TB, schema string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, URL())
	if err != nil {
		t.Errorf("drop schema %s: %v", schema, err)
		return
	}
	defer pool.Close()
	if _, err := pool.Exec(ctx, `DROP SCHEMA IF EXISTS `+schema+` CASCADE`); err != nil {
		t.Errorf("drop schema %s: %v", schema, err)
	}
}

// Exec runs one statement on a fresh connection and fails the test on error. It is for test
// setup that must happen outside the code under test, such as rewriting the version row.
func Exec(t testing.TB, sql string, args ...any) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, URL())
	if err != nil {
		t.Fatalf("exec: %v", err)
	}
	defer pool.Close()
	if _, err := pool.Exec(ctx, sql, args...); err != nil {
		t.Fatalf("exec %q: %v", sql, err)
	}
}
