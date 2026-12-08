package supervisor_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/dagimg-dot/abay/internal/plans"
	"github.com/dagimg-dot/abay/internal/supervisor"
)

// insertInstances inserts rows into the registry as other processes would have left them: n rows
// whose start and last heartbeat are startedAgo and beatAgo before now, with heartbeat_seconds 30.
func (e *env) insertInstances(n int, name, host, startedAgo, beatAgo string, stopped bool) {
	e.t.Helper()
	var nameArg any
	if name != "" {
		nameArg = name
	}
	_, err := e.pool.Exec(bg, `
    INSERT INTO `+e.schema+`.instance (id, name, host, pid, version, go_version, heartbeat_seconds,
      supervise, schedule, migrate, persist_queue_stats, persist_warnings, started_on, heartbeat_on, stopped_on)
    SELECT gen_random_uuid(), $1, $2, 1000 + i, 'v0.0.0', 'go1.25.0', 30, false, false, false, false, false,
      now() - $3::interval - i * interval '1 second', now() - $4::interval - i * interval '1 second',
      CASE WHEN $5::bool THEN now() - $4::interval END
    FROM generate_series(1, $6::int) i`, nameArg, host, startedAgo, beatAgo, stopped, n)
	if err != nil {
		e.t.Fatal(err)
	}
}

// countRows counts the rows of one of the schema's tables that where selects.
func (e *env) countRows(table, where string) int {
	e.t.Helper()
	var n int
	if err := e.pool.QueryRow(bg, `SELECT count(*) FROM `+e.schema+`.`+table+` WHERE `+where).Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	return n
}

func (e *env) countInstances(where string) int { return e.countRows("instance", where) }

// The pass's tail maintains the registry whatever this instance registers (#maintainInstances;
// instanceTest.ts "maintenance deletes rows quiet for more than seven days" and "maintenance keeps
// the newest dead rows in all").
func TestMaintainInstances(t *testing.T) {
	t.Parallel()
	t.Run("retention", func(t *testing.T) {
		t.Parallel()
		e := newEnv(t)
		e.insertInstances(1, "", "stale", "8 days", "8 days", false)
		e.insertInstances(1, "", "stopped", "9 days", "8 days", true)
		e.insertInstances(1, "", "recent", "6 days", "6 days", false)
		s, log := e.sup(supervisor.Config{})
		supervise(t, s)
		if n := e.countInstances(`host IN ('stale', 'stopped')`); n != 0 {
			t.Fatalf("%d rows past the retention left", n)
		}
		if n := e.countInstances(`host = 'recent'`); n != 1 {
			t.Fatalf("%d recent rows, want 1", n)
		}
		if errs := log.errors(); len(errs) != 0 {
			t.Fatalf("errors %v", errs)
		}
	})

	t.Run("trim", func(t *testing.T) {
		t.Parallel()
		e := newEnv(t)
		e.insertInstances(5, "replica", "old", "5000 minutes", "4999 minutes", false)
		e.insertInstances(plans.InstanceDeadKept, "pod", "pods", "61 minutes", "60 minutes", false)
		e.insertInstances(1, "api", "app-01", "9000 minutes", "1 second", false)
		s, _ := e.sup(supervisor.Config{})
		supervise(t, s)
		dead := `(stopped_on IS NOT NULL OR heartbeat_on < now() - heartbeat_seconds * 3 * interval '1 second')`
		if n := e.countInstances(dead); n != plans.InstanceDeadKept {
			t.Fatalf("%d dead rows, want %d", n, plans.InstanceDeadKept)
		}
		if n := e.countInstances(`host = 'old'`); n != 0 {
			t.Fatalf("%d of the oldest dead rows left", n)
		}
		if n := e.countInstances(`name = 'api'`); n != 1 {
			t.Fatalf("the live row was trimmed")
		}
	})

	// instanceTest.ts "maintenance emits an instance cleanup it cannot run and finishes the pass":
	// a role may have no privileges on the instance table.
	t.Run("failure", func(t *testing.T) {
		t.Parallel()
		e := newEnv(t)
		if err := e.c.Stop(bg); err != nil { // its registry would fail too
			t.Fatal(err)
		}
		if _, err := e.pool.Exec(bg, `ALTER TABLE `+e.schema+`.instance RENAME TO instance_unreadable`); err != nil {
			t.Fatal(err)
		}
		s, _ := e.sup(supervisor.Config{})
		err := s.Supervise(bg)
		var ops []string
		for _, part := range err.(interface{ Unwrap() []error }).Unwrap() {
			var se *supervisor.Error
			if errors.As(part, &se) {
				ops = append(ops, se.Op)
			}
		}
		if strings.Join(ops, ",") != supervisor.OpDeleteInstances+","+supervisor.OpTrimInstances {
			t.Fatalf("errors %v", err)
		}
		// The reindex, last in the pass, still ran and claimed its interval.
		if n := e.countRows("version", "reindex_on IS NOT NULL"); n != 1 {
			t.Fatal("the pass stopped before the reindex claim")
		}
	})
}

// A backend holder is named by who it is: this connection's own name, another registered abay
// instance's ("abay:" names on both sides), or another application (boss.ts describeXminHolder,
// isPgBossHolder).
func TestDescribeXminHolderNames(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		app, self, who string
		mine           bool
	}{
		{"abay:1234abcd", "abay:1234abcd", "this application's own connection", true},
		{"abay:1234abcd", "abay:9999ffff", "another abay instance's connection", true},
		{"billing", "billing", "this application's own connection", true},
		{"abay:1234abcd", "billing", "another application", false},
		{"billing", "abay:1234abcd", "another application", false},
		{"", "abay:1234abcd", "a backend with no application_name", false},
	} {
		got, mine := supervisor.DescribeXminHolder(tc.app, tc.self)
		if !strings.HasPrefix(got, tc.who+" (") || mine != tc.mine {
			t.Errorf("app %q self %q: %q, self %v", tc.app, tc.self, got, mine)
		}
	}
}
