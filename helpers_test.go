package abay

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dagimg-dot/abay/internal/testdb"
)

// eventually bounds a wait for an outcome that must come, such as a job finishing or a client
// subscribing. A passing test returns as soon as the outcome is seen, so the bound costs nothing
// there; it is long so that a slow, shared runner does not fail a test that is only slow.
const eventually = 30 * time.Second

// recorder collects what a client reports through its hooks.
type recorder struct {
	mu       sync.Mutex
	errs     []error
	warnings []Warning
}

func (r *recorder) onError(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.errs = append(r.errs, err)
}

func (r *recorder) onWarning(w Warning) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.warnings = append(r.warnings, w)
}

func (r *recorder) warningsOf(typ string) []Warning {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []Warning
	for _, w := range r.warnings {
		if w.Type == typ {
			out = append(out, w)
		}
	}
	return out
}

// smallPoolURL is the test database URL with a pool of at most 4 connections, so many parallel
// tests stay well under max_connections.
func smallPoolURL() string {
	u := testdb.URL()
	if strings.Contains(u, "?") {
		return u + "&pool_max_conns=4"
	}
	return u + "?pool_max_conns=4"
}

// testConfig returns a Config on a fresh throwaway schema with the background supervisor,
// scheduler and flow resolver off. ListenConnString is ABAY_TEST_LISTEN_URL, empty unless set.
func testConfig(t *testing.T) Config {
	t.Helper()
	return Config{
		ConnString:       smallPoolURL(),
		ListenConnString: testdb.ListenURL(),
		Schema:           testdb.Schema(t),
		Supervise:        Ptr(false),
		Schedule:         Ptr(false),
		ResolveFlows:     Ptr(false),
	}
}

// newClient creates a client from cfg and stops it when the test ends, before its schema is
// dropped.
func newClient(t *testing.T, cfg Config) *Client {
	t.Helper()
	c, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := c.Stop(ctx); err != nil {
			t.Errorf("Stop: %v", err)
		}
	})
	return c
}

// startClient creates and starts a client on cfg.
func startClient(t *testing.T, cfg Config) *Client {
	t.Helper()
	c := newClient(t, cfg)
	if err := c.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	return c
}

// startNew starts a client on a fresh schema.
func startNew(t *testing.T) (*Client, Config) {
	t.Helper()
	cfg := testConfig(t)
	return startClient(t, cfg), cfg
}

func mustCreate(t *testing.T, c *Client, name string, opts QueueOptions) {
	t.Helper()
	if err := c.CreateQueue(context.Background(), name, opts); err != nil {
		t.Fatalf("CreateQueue %s: %v", name, err)
	}
}

func mustGet(t *testing.T, c *Client, name string) *Queue {
	t.Helper()
	q, err := c.GetQueue(context.Background(), name)
	if err != nil {
		t.Fatalf("GetQueue %s: %v", name, err)
	}
	if q == nil {
		t.Fatalf("GetQueue %s: not found", name)
	}
	return q
}

// queryInt runs a counting query on the client's pool.
func queryInt(t *testing.T, c *Client, sql string, args ...any) int {
	t.Helper()
	rt, err := c.runtime()
	if err != nil {
		t.Fatal(err)
	}
	var n int
	if err := rt.pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return n
}

// insertJobs inserts n plain jobs into a queue straight through SQL, standing in for Send until it
// exists.
func insertJobs(t *testing.T, c *Client, queue string, n int) {
	t.Helper()
	rt, err := c.runtime()
	if err != nil {
		t.Fatal(err)
	}
	_, err = rt.pool.Exec(context.Background(),
		`INSERT INTO `+c.Schema()+`.job (name) SELECT $1 FROM generate_series(1, $2)`, queue, n)
	if err != nil {
		t.Fatalf("insert jobs: %v", err)
	}
}

func countJobs(t *testing.T, c *Client, queue string) int {
	t.Helper()
	return queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.job WHERE name = $1`, queue)
}

func tableExists(t *testing.T, c *Client, table string) bool {
	t.Helper()
	return queryInt(t, c, `SELECT (to_regclass($1) IS NOT NULL)::int`, c.Schema()+"."+table) == 1
}
