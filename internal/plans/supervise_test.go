package plans

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dagimg-dot/abay/internal/schema"
	"github.com/dagimg-dot/abay/internal/testdb"
)

// installed returns a pool and a freshly installed schema holding the named standard queues.
func installed(t *testing.T, queues ...string) (*pgxpool.Pool, string) {
	t.Helper()
	ctx := context.Background()
	pool := testdb.Pool(t, 2)
	s := testdb.Schema(t)
	if _, err := schema.Install(ctx, pool, s, true); err != nil {
		t.Fatalf("install: %v", err)
	}
	for _, name := range queues {
		if _, err := pool.Exec(ctx, CreateQueue(s), name, `{"policy": "standard"}`); err != nil {
			t.Fatalf("create queue %s: %v", name, err)
		}
	}
	return pool, s
}

func claimNames(t *testing.T, db interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}, sql string, args ...any) []string {
	t.Helper()
	rows, err := db.Query(context.Background(), sql, args...)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	names, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (string, error) {
		vals, err := row.Values()
		if err != nil {
			return "", err
		}
		return vals[0].(string), nil
	})
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	slices.Sort(names)
	return names
}

// The interval claims return a queue to one statement per interval: a second claim inside the
// interval returns nothing, and a queue stamped long enough ago is due again. A queue never claimed
// by the monitor falls back to monitor_on (plans.ts:1519-1521).
func TestQueueClaims(t *testing.T) {
	t.Parallel()
	pool, s := installed(t, "a", "b")
	names := []string{"a", "b", "missing"}

	if got := claimNames(t, pool, TrySetQueueMonitorTime(s), names, 60.0); !slices.Equal(got, []string{"a", "b"}) {
		t.Fatalf("first monitor claim = %v", got)
	}
	if got := claimNames(t, pool, TrySetQueueMonitorTime(s), names, 60.0); len(got) != 0 {
		t.Fatalf("second monitor claim = %v", got)
	}
	exec(t, pool, `UPDATE `+s+`.queue SET monitor_claim_on = `+s+`.job_now() - interval '61 seconds' WHERE name = 'a'`)
	if got := claimNames(t, pool, TrySetQueueMonitorTime(s), names, 60.0); !slices.Equal(got, []string{"a"}) {
		t.Fatalf("monitor claim after a's interval = %v", got)
	}
	exec(t, pool, `UPDATE `+s+`.queue SET monitor_claim_on = NULL, monitor_on = `+s+`.job_now() WHERE name = 'b'`)
	if got := claimNames(t, pool, TrySetQueueMonitorTime(s), []string{"b"}, 60.0); len(got) != 0 {
		t.Fatalf("monitor claim fell back to nothing: %v", got)
	}

	if got := claimNames(t, pool, TrySetQueueDeletionTime(s), names, 86400.0); !slices.Equal(got, []string{"a", "b"}) {
		t.Fatalf("first maintain claim = %v", got)
	}
	if got := claimNames(t, pool, TrySetQueueDeletionTime(s), names, 86400.0); len(got) != 0 {
		t.Fatalf("second maintain claim = %v", got)
	}
	// >= rather than >: an elapsed time of exactly the interval wins (plans.ts:1690-1695).
	if got := claimNames(t, pool, TrySetQueueDeletionTime(s), names, 0.0); !slices.Equal(got, []string{"a", "b"}) {
		t.Fatalf("zero-second maintain claim = %v", got)
	}
}

// A claim holder's locked row is skipped, never waited for.
func TestQueueClaimSkipsLockedRows(t *testing.T) {
	t.Parallel()
	pool, s := installed(t, "a", "b")
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if got := claimNames(t, tx, TrySetQueueDeletionTime(s), []string{"a"}, 60.0); !slices.Equal(got, []string{"a"}) {
		t.Fatalf("claim in tx = %v", got)
	}
	cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	rows, err := pool.Query(cctx, TrySetQueueDeletionTime(s), []string{"a", "b"}, 60.0)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for rows.Next() {
		var name, on string
		if err := rows.Scan(&name, &on); err != nil {
			t.Fatal(err)
		}
		got = append(got, name)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("concurrent claim: %v", err)
	}
	if !slices.Equal(got, []string{"b"}) {
		t.Fatalf("concurrent claim = %v, want [b]", got)
	}
}

// deleteTest: "should hand back a claim through a connection with another DateStyle and TimeZone",
// and "should leave a claim another instance took since in place".
func TestReleaseQueueDeletionTime(t *testing.T) {
	t.Parallel()
	pool, s := installed(t, "a", "b")
	ctx := context.Background()
	connect := func(dateStyle, zone string) *pgx.Conn {
		cfg, err := pgx.ParseConfig(testdb.URL())
		if err != nil {
			t.Fatal(err)
		}
		cfg.RuntimeParams["DateStyle"] = dateStyle
		cfg.RuntimeParams["TimeZone"] = zone
		conn, err := pgx.ConnectConfig(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close(context.Background()) })
		return conn
	}
	claiming := connect("SQL, DMY", "Asia/Kolkata")
	releasing := connect("SQL, MDY", "America/New_York")

	var name, claimedOn string
	rows, err := claiming.Query(ctx, TrySetQueueDeletionTime(s), []string{"a", "b"}, 0.0)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		if err := rows.Scan(&name, &claimedOn); err != nil {
			t.Fatal(err)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	exec(t, pool, `UPDATE `+s+`.queue SET maintain_on = maintain_on + interval '1 second' WHERE name = 'b'`)

	if _, err := releasing.Exec(ctx, ReleaseQueueDeletionTime(s), []string{"a", "b"}, claimedOn); err != nil {
		t.Fatal(err)
	}
	got := claimNames(t, pool, `SELECT name FROM `+s+`.queue WHERE maintain_on IS NOT NULL`)
	if !slices.Equal(got, []string{"b"}) {
		t.Fatalf("still claimed: %v, want [b]", got)
	}
}

func exec(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}
