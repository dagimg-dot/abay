package abay_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dagimg-dot/abay/internal/testdb"
)

// This file holds the setup the examples hide: where the database is and a throwaway schema for
// each example. Examples connect to ABAY_TEST_DATABASE_URL, or to the database compose.yaml starts
// when it is unset. Unlike the tests, examples cannot skip, so they fail when that database is not
// running.

// exampleDB returns the test database URL, a fresh schema name for one example, and a function that
// drops that schema. Call the cleanup after the example's client has stopped.
func exampleDB() (url, schema string, cleanup func()) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	url = testdb.URL()
	schema = "abay_example_" + hex.EncodeToString(b[:])
	return url, schema, func() { dropSchema(url, schema) }
}

func dropSchema(url, schema string) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		panic(fmt.Sprintf("drop example schema %s: %v", schema, err))
	}
	defer pool.Close()
	if _, err := pool.Exec(ctx, `DROP SCHEMA IF EXISTS `+schema+` CASCADE`); err != nil {
		panic(fmt.Sprintf("drop example schema %s: %v", schema, err))
	}
}

// waitForJobs waits until queue holds n jobs in state (a JobState value) in schema, polling the
// database the way an outside observer would. A schema that is not installed yet reads as no jobs.
// It panics after a minute, which fails the example.
func waitForJobs(url, schema, queue, state string, n int) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		panic(err)
	}
	defer pool.Close()
	for {
		var got int
		err := pool.QueryRow(ctx,
			`SELECT count(*) FROM `+schema+`.job WHERE name = $1 AND state::text = $2`, queue, state).Scan(&got)
		if err == nil && got >= n {
			return
		}
		if ctx.Err() != nil {
			panic(fmt.Sprintf("timed out waiting for %d %s jobs in %s (last count %d, last error %v)", n, state, queue, got, err))
		}
		time.Sleep(10 * time.Millisecond)
	}
}
