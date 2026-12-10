package abay

import (
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dagimg-dot/abay/internal/plans"
	"github.com/dagimg-dot/abay/internal/schema"
	"github.com/dagimg-dot/abay/internal/testdb"
)

// Tests of the SQL API (DESIGN D7): <schema>.send and <schema>.send_batch must create the same jobs
// as Go's Send and Insert.

func poolOf(t *testing.T, c *Client) *pgxpool.Pool {
	t.Helper()
	rt, err := c.runtime()
	if err != nil {
		t.Fatal(err)
	}
	return rt.pool
}

// frozenNow is the instant freezeClock pins job_now() to.
const frozenNow = "2026-06-15 12:34:56.789+00"

// freezeClock pins the schema's job_now() to frozenNow, so every timestamp a job gets (created_on,
// start_after, keep_until, singleton_on) is the same whether Go or SQL created it, and the
// comparison can be exact.
func freezeClock(t *testing.T, c *Client) {
	t.Helper()
	testdb.Exec(t, `CREATE OR REPLACE FUNCTION `+c.Schema()+`.job_now() RETURNS timestamp with time zone AS $$ SELECT '`+frozenNow+`'::timestamptz $$ LANGUAGE sql STABLE`)
}

func jsonArg(t *testing.T, v any) any {
	t.Helper()
	if v == nil {
		return nil
	}
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// sqlSend calls <schema>.send on db and returns the id, "" for NULL.
func sqlSend(t *testing.T, db DB, c *Client, queue string, data any, opts map[string]any) (string, error) {
	t.Helper()
	var id *string
	err := db.QueryRow(bg, `SELECT `+c.Schema()+`.send($1, $2::text::jsonb, $3::text::jsonb)::text`,
		queue, jsonArg(t, data), jsonArg(t, opts)).Scan(&id)
	if err != nil || id == nil {
		return "", err
	}
	return *id, nil
}

func mustSQLSend(t *testing.T, c *Client, queue string, data any, opts map[string]any) string {
	t.Helper()
	id, err := sqlSend(t, poolOf(t, c), c, queue, data, opts)
	if err != nil {
		t.Fatalf("SQL send %s %v: %v", queue, opts, err)
	}
	return id
}

// sqlSendBatch calls <schema>.send_batch and returns the ids it created.
func sqlSendBatch(t *testing.T, c *Client, queue string, jobs any) ([]string, error) {
	t.Helper()
	rows, err := poolOf(t, c).Query(bg, `SELECT id::text FROM `+c.Schema()+`.send_batch($1, $2::text::jsonb) AS id`, queue, jsonArg(t, jobs))
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// jobRow reads every column of a job as a JSON object.
func jobRow(t *testing.T, c *Client, queue, id string) map[string]any {
	t.Helper()
	var text string
	err := poolOf(t, c).QueryRow(bg, `SELECT to_jsonb(j)::text FROM `+c.Schema()+`.job j WHERE j.name = $1 AND j.id = $2::uuid`, queue, id).Scan(&text)
	if err != nil {
		t.Fatalf("read job %s: %v", id, err)
	}
	var row map[string]any
	if err := json.Unmarshal([]byte(text), &row); err != nil {
		t.Fatal(err)
	}
	return row
}

func deleteJobs(t *testing.T, c *Client, queue string) {
	t.Helper()
	if _, err := poolOf(t, c).Exec(bg, `DELETE FROM `+c.Schema()+`.job WHERE name = $1`, queue); err != nil {
		t.Fatal(err)
	}
}

// compareRows reports every column that differs, ignoring the columns named in skip.
func compareRows(t *testing.T, what string, goRow, sqlRow map[string]any, skip ...string) {
	t.Helper()
	keys := map[string]bool{}
	for k := range goRow {
		keys[k] = true
	}
	for k := range sqlRow {
		keys[k] = true
	}
	for _, s := range skip {
		delete(keys, s)
	}
	sorted := make([]string, 0, len(keys))
	for k := range keys {
		sorted = append(sorted, k)
	}
	sort.Strings(sorted)
	for _, k := range sorted {
		if !reflect.DeepEqual(goRow[k], sqlRow[k]) {
			t.Errorf("%s: column %s differs: Go %v, SQL %v", what, k, goRow[k], sqlRow[k])
		}
	}
}

// sendCase is one job sent through Go (opts) and through SQL (sqlOpts), which must be equivalent.
type sendCase struct {
	name    string
	data    any
	opts    SendOptions
	sqlOpts map[string]any
}

const caseID = "5b0c7a52-3c1e-4f36-9a51-2b8f0b6e4d11"

// otherID is a second fixed id, for batches that hold two.
const otherID = "0f7a2c61-9d4e-4b8a-8e15-6c3d2a1b9f40"

func sendCases() []sendCase {
	return []sendCase{
		{name: "defaults", data: map[string]any{"a": 1, "b": []any{true, nil, "x"}}},
		{name: "no data"},
		{name: "scalar data", data: 42, sqlOpts: map[string]any{}},
		{
			name: "every option",
			data: map[string]any{"orderId": 7},
			opts: SendOptions{
				Priority: 5, StartAfter: 30 * time.Second, SingletonKey: "k1", Group: &Group{ID: "g1", Tier: "t1"},
				DeadLetter: "dlq2", RetryLimit: Ptr(1), RetryDelay: Ptr(2 * time.Second), RetryBackoff: Ptr(true),
				RetryDelayMax: Ptr(10 * time.Second), ExpireIn: time.Minute, Retention: 10 * time.Minute,
				DeleteAfter: Ptr(time.Duration(0)), Heartbeat: 15 * time.Second,
			},
			sqlOpts: map[string]any{
				"priority": 5, "startAfter": 30, "singletonKey": "k1", "groupId": "g1", "groupTier": "t1",
				"deadLetter": "dlq2", "retryLimit": 1, "retryDelay": 2, "retryBackoff": true,
				"retryDelayMax": 10, "expireInSeconds": 60, "retentionSeconds": 600,
				"deleteAfterSeconds": 0, "heartbeatSeconds": 15,
			},
		},
		{
			name: "start at, group without tier, backoff off",
			opts: SendOptions{
				StartAt: time.Date(2026, 7, 1, 8, 30, 0, 0, time.UTC), SingletonKey: "k2", Group: &Group{ID: "g2"},
				RetryBackoff: Ptr(false), RetryLimit: Ptr(0), DeleteAfter: Ptr(100 * time.Second), Priority: -3,
			},
			sqlOpts: map[string]any{
				"startAfter": "2026-07-01T08:30:00Z", "singletonKey": "k2", "groupId": "g2",
				"retryBackoff": false, "retryLimit": 0, "deleteAfterSeconds": 100, "priority": -3,
			},
		},
		{
			name:    "fractional delay",
			opts:    SendOptions{StartAfter: 1500 * time.Millisecond, ExpireIn: 14 * 24 * time.Hour},
			sqlOpts: map[string]any{"startAfter": 1.5, "expireInSeconds": 14 * 24 * 3600},
		},
		{
			name:    "throttle",
			data:    "x",
			opts:    SendOptions{Throttle: time.Minute, SingletonKey: "k3"},
			sqlOpts: map[string]any{"singletonSeconds": 60, "singletonKey": "k3"},
		},
		{
			name:    "explicit id",
			opts:    SendOptions{ID: strings.ToUpper(caseID), RetryDelay: Ptr(time.Duration(0))},
			sqlOpts: map[string]any{"id": strings.ToUpper(caseID), "retryDelay": 0},
		},
	}
}

// equalityQueues creates, for every policy, a queue with every option set and one with none on the
// shared table, and one with every option set on its own partition. It returns their names.
func equalityQueues(t *testing.T, c *Client) []string {
	t.Helper()
	mustCreate(t, c, "dlq", QueueOptions{})
	mustCreate(t, c, "dlq2", QueueOptions{})
	rich := QueueOptions{
		RetryLimit: Ptr(4), RetryDelay: 3 * time.Second, RetryBackoff: true, RetryDelayMax: Ptr(time.Minute),
		ExpireIn: 2 * time.Minute, Retention: time.Hour, DeleteAfter: Ptr(2 * time.Hour), Heartbeat: 30 * time.Second,
		DeadLetter: "dlq", Notify: true,
	}
	var names []string
	for _, p := range allPolicies {
		for _, v := range []struct {
			suffix string
			opts   QueueOptions
		}{
			{"plain", QueueOptions{}},
			{"rich", rich},
			{"own", func() QueueOptions { o := rich; o.Partition = true; return o }()},
		} {
			o := v.opts
			o.Policy = p
			name := string(p) + "." + v.suffix
			mustCreate(t, c, name, o)
			names = append(names, name)
		}
	}
	return names
}

// withFIFOKey gives a case a singleton key on a key_strict_fifo queue, which requires one.
func withFIFOKey(c sendCase, policy Policy) sendCase {
	if policy != PolicyKeyStrictFIFO || c.opts.SingletonKey != "" {
		return c
	}
	c.opts.SingletonKey = "fifo"
	m := map[string]any{"singletonKey": "fifo"}
	for k, v := range c.sqlOpts {
		m[k] = v
	}
	c.sqlOpts = m
	return c
}

// TestSQLSendEqualsGoSend is the core of the SQL API: for every policy, on the shared table and on a
// queue's own partition, and for a matrix of options, a job created by <schema>.send equals the job
// Go's Send creates, column by column apart from the id. The clock is frozen so the timestamps
// compare exactly; each Go job is deleted before its SQL twin is sent, so policies and throttle
// slots see the same state.
func TestSQLSendEqualsGoSend(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	queues := equalityQueues(t, c)
	freezeClock(t, c)

	for _, name := range queues {
		policy := mustGet(t, c, name).Policy
		for _, tc := range sendCases() {
			tc = withFIFOKey(tc, policy)
			what := name + "/" + tc.name
			goID := mustSend(t, c, name, tc.data, tc.opts)
			goRow := jobRow(t, c, name, goID)
			deleteJobs(t, c, name)

			sqlID := mustSQLSend(t, c, name, tc.data, tc.sqlOpts)
			if sqlID == "" {
				t.Fatalf("%s: SQL send returned NULL", what)
			}
			sqlRow := jobRow(t, c, name, sqlID)
			deleteJobs(t, c, name)

			if tc.opts.ID != "" && (goID != caseID || sqlID != caseID) {
				t.Errorf("%s: ids %s and %s, want %s", what, goID, sqlID, caseID)
			}
			compareRows(t, what, goRow, sqlRow, "id")
			if goRow["policy"] != string(policy) {
				t.Errorf("%s: policy %v not copied from the queue", what, goRow["policy"])
			}
		}
	}
}

// TestSQLSendBatchEqualsGoInsert: <schema>.send_batch creates the same jobs as Go's Insert. Jobs
// are paired by their singleton key, which is distinct within the batch.
func TestSQLSendBatchEqualsGoInsert(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	queues := equalityQueues(t, c)
	freezeClock(t, c)

	cases := sendCases()
	var inserts []JobInsert
	var sqlJobs []map[string]any
	for i, tc := range cases {
		o := tc.opts
		key := "b" + strconv.Itoa(i)
		inserts = append(inserts, JobInsert{
			Data: tc.data, ID: o.ID, Priority: o.Priority, StartAfter: o.StartAfter, StartAt: o.StartAt,
			SingletonKey: key, Throttle: o.Throttle, Group: o.Group, DeadLetter: o.DeadLetter,
			RetryLimit: o.RetryLimit, RetryDelay: o.RetryDelay, RetryBackoff: o.RetryBackoff,
			RetryDelayMax: o.RetryDelayMax, ExpireIn: o.ExpireIn, Retention: o.Retention,
			DeleteAfter: o.DeleteAfter, Heartbeat: o.Heartbeat,
		})
		m := map[string]any{"data": tc.data, "singletonKey": key}
		for k, v := range tc.sqlOpts {
			if k != "singletonKey" {
				m[k] = v
			}
		}
		sqlJobs = append(sqlJobs, m)
	}

	byKey := func(name string, ids []string) map[string]map[string]any {
		out := map[string]map[string]any{}
		for _, id := range ids {
			row := jobRow(t, c, name, id)
			out[row["singleton_key"].(string)] = row
		}
		return out
	}
	for _, name := range queues {
		goIDs, err := c.Insert(bg, name, inserts, InsertOptions{})
		if err != nil {
			t.Fatalf("%s: Insert: %v", name, err)
		}
		goRows := byKey(name, goIDs)
		deleteJobs(t, c, name)

		sqlIDs, err := sqlSendBatch(t, c, name, sqlJobs)
		if err != nil {
			t.Fatalf("%s: send_batch: %v", name, err)
		}
		sqlRows := byKey(name, sqlIDs)
		deleteJobs(t, c, name)

		if len(goIDs) != len(cases) || len(sqlIDs) != len(cases) {
			t.Fatalf("%s: Insert created %d, send_batch %d, want %d", name, len(goIDs), len(sqlIDs), len(cases))
		}
		for key, goRow := range goRows {
			compareRows(t, name+"/"+key, goRow, sqlRows[key], "id")
		}
		if !contains(sqlIDs, caseID) {
			t.Errorf("%s: send_batch did not keep the explicit id", name)
		}
	}

	// An empty batch creates nothing, like an empty Insert.
	if ids, err := sqlSendBatch(t, c, queues[0], []any{}); err != nil || len(ids) != 0 {
		t.Fatalf("empty batch: %v %v", ids, err)
	}
}

func contains(ids []string, id string) bool {
	for _, x := range ids {
		if x == id {
			return true
		}
	}
	return false
}

// A job a policy refuses is NULL from SQL where Go returns "", under every policy, whichever side
// sent the first job; and send_batch skips it as Insert does.
func TestSQLSendRefusedUnderEachPolicy(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	for _, p := range allPolicies {
		name := "refuse." + string(p)
		mustCreate(t, c, name, QueueOptions{Policy: p})
		// short, stately and exclusive refuse a second queued job of a key at insert. singleton and
		// key_strict_fifo only limit active jobs, and standard nothing, so those refuse by id.
		opts := SendOptions{SingletonKey: "k"}
		sqlOpts := map[string]any{"singletonKey": "k"}
		switch p {
		case PolicyStandard, PolicySingleton, PolicyKeyStrictFIFO:
			opts.ID, sqlOpts["id"] = caseID, caseID
		}
		for _, sqlFirst := range []bool{false, true} {
			if sqlFirst {
				if mustSQLSend(t, c, name, nil, sqlOpts) == "" {
					t.Fatalf("%s: first SQL send refused", name)
				}
			} else {
				mustSend(t, c, name, nil, opts)
			}
			mustNotSend(t, c, name, nil, opts)
			if id := mustSQLSend(t, c, name, nil, sqlOpts); id != "" {
				t.Errorf("%s: SQL send returned %s, want NULL", name, id)
			}
			batch := map[string]any{"singletonKey": "k"}
			for k, v := range sqlOpts {
				batch[k] = v
			}
			if ids, err := sqlSendBatch(t, c, name, []any{batch}); err != nil || len(ids) != 0 {
				t.Errorf("%s: send_batch of a refused job: %v %v", name, ids, err)
			}
			if ids, err := c.Insert(bg, name, []JobInsert{{ID: opts.ID, SingletonKey: "k"}}, InsertOptions{}); err != nil || len(ids) != 0 {
				t.Errorf("%s: Insert of a refused job: %v %v", name, ids, err)
			}
			if n := countJobs(t, c, name); n != 1 {
				t.Errorf("%s: %d jobs, want 1", name, n)
			}
			deleteJobs(t, c, name)
		}
	}
}

// Throttle: one job per key per slot, the same slot for SQL and Go.
func TestSQLSendThrottle(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "q", QueueOptions{})
	freezeClock(t, c)

	opts := map[string]any{"singletonSeconds": 60, "singletonKey": "t"}
	if mustSQLSend(t, c, "q", nil, opts) == "" {
		t.Fatal("first throttled send refused")
	}
	if id := mustSQLSend(t, c, "q", nil, opts); id != "" {
		t.Fatalf("second send in the slot created %s", id)
	}
	if id, err := c.SendThrottled(bg, "q", nil, time.Minute, "t", SendOptions{}); err != nil || id != "" {
		t.Fatalf("Go send in the SQL job's slot: %q %v", id, err)
	}
	if mustSQLSend(t, c, "q", nil, map[string]any{"singletonSeconds": 60, "singletonKey": "other"}) == "" {
		t.Fatal("another key was throttled")
	}
	var slot string
	if err := poolOf(t, c).QueryRow(bg, `SELECT singleton_on::text FROM `+c.Schema()+`.job WHERE singleton_key = 't'`).Scan(&slot); err != nil || slot != "2026-06-15 12:34:00" {
		t.Fatalf("slot %q %v", slot, err)
	}
}

// Debounce (singletonNextSlot): a job refused by its slot goes into the next one, deferred to its
// start, exactly as SendDebounced does it; a third is dropped.
func TestSQLSendDebounce(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "q", QueueOptions{})
	freezeClock(t, c)

	var goRows []map[string]any
	for i := range 3 {
		id, err := c.SendDebounced(bg, "q", map[string]any{"n": 1}, time.Minute, "d", SendOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if (id == "") != (i == 2) {
			t.Fatalf("Go debounce %d: id %q", i, id)
		}
		if id != "" {
			goRows = append(goRows, jobRow(t, c, "q", id))
		}
	}
	deleteJobs(t, c, "q")

	opts := map[string]any{"singletonSeconds": 60, "singletonKey": "d", "singletonNextSlot": true}
	for i := range 3 {
		id := mustSQLSend(t, c, "q", map[string]any{"n": 1}, opts)
		if (id == "") != (i == 2) {
			t.Fatalf("SQL debounce %d: id %q", i, id)
		}
		if id == "" {
			continue
		}
		row := jobRow(t, c, "q", id)
		compareRows(t, "debounce "+strconv.Itoa(i), goRows[i], row, "id")
	}

	// At 12:34:56.789 in a 60s slot the next slot starts at 12:35:00, and pg-boss's
	// getDebounceStartAfter defers the job by 60-56+1 = 5 seconds.
	nowMs := time.Date(2026, 6, 15, 12, 34, 56, 789e6, time.UTC).UnixMilli()
	if s := plans.DebounceStartAfter(60, nowMs); s != 5 {
		t.Fatalf("debounceStartAfter = %d", s)
	}
	if n := queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.job
	  WHERE singleton_on = '2026-06-15 12:35:00' AND start_after = '2026-06-15 12:35:01.789+00'`); n != 1 {
		t.Errorf("%d jobs in the next slot deferred to its start, want 1", n)
	}
}

// NOTIFY goes out when the queue has notify and the job is due, as from Go.
func TestSQLSendNotify(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "loud", QueueOptions{Notify: true})
	mustCreate(t, c, "quiet", QueueOptions{})

	conn, err := pgx.Connect(bg, testdb.ListenOrURL())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(bg)
	var channel string
	if err := conn.QueryRow(bg, `SELECT `+schema.NotifyChannelSQL(c.Schema())).Scan(&channel); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(bg, `LISTEN `+pgx.Identifier{channel}.Sanitize()); err != nil {
		t.Fatal(err)
	}
	wait := func() (string, bool) {
		ctx, cancel := contextWithTimeout(500 * time.Millisecond)
		defer cancel()
		n, err := conn.WaitForNotification(ctx)
		if err != nil {
			return "", false
		}
		return n.Payload, true
	}

	mustSQLSend(t, c, "quiet", nil, nil)
	mustSQLSend(t, c, "loud", nil, map[string]any{"startAfter": 3600})
	if p, ok := wait(); ok {
		t.Fatalf("got NOTIFY %q for a quiet queue or a deferred job", p)
	}
	mustSQLSend(t, c, "loud", nil, nil)
	if p, ok := wait(); !ok || p != "loud" {
		t.Fatalf("NOTIFY = %q, %v; want \"loud\"", p, ok)
	}
	if _, err := sqlSendBatch(t, c, "loud", []any{map[string]any{}, map[string]any{}}); err != nil {
		t.Fatal(err)
	}
	if p, ok := wait(); !ok || p != "loud" {
		t.Fatalf("NOTIFY after send_batch = %q, %v", p, ok)
	}
	if p, ok := wait(); ok {
		t.Fatalf("send_batch sent a second NOTIFY %q", p)
	}
}

// The functions run in the caller's transaction: a rolled back send leaves no job, and a send from
// an AFTER INSERT trigger commits or rolls back with the application row.
func TestSQLSendIsTransactional(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "orders", QueueOptions{})
	pool := poolOf(t, c)
	s := c.Schema()

	tx, err := pool.Begin(bg)
	if err != nil {
		t.Fatal(err)
	}
	id, err := sqlSend(t, tx, c, "orders", map[string]any{"n": 1}, nil)
	if err != nil || id == "" {
		t.Fatalf("send in tx: %q %v", id, err)
	}
	if err := tx.Rollback(bg); err != nil {
		t.Fatal(err)
	}
	if j, err := c.GetJob(bg, "orders", id, GetJobOptions{}); err != nil || j != nil {
		t.Fatalf("rolled back job: %v %v", j, err)
	}

	testdb.Exec(t, `CREATE TABLE `+s+`.app_orders (id int PRIMARY KEY)`)
	testdb.Exec(t, `
    CREATE FUNCTION `+s+`.enqueue_order() RETURNS trigger AS $$
    BEGIN
      PERFORM `+s+`.send('orders', jsonb_build_object('orderId', NEW.id), '{"singletonKey": "order"}');
      RETURN NEW;
    END;
    $$ LANGUAGE plpgsql`)
	testdb.Exec(t, `CREATE TRIGGER enqueue_order AFTER INSERT ON `+s+`.app_orders FOR EACH ROW EXECUTE FUNCTION `+s+`.enqueue_order()`)

	insertOrder := func(id int, commit bool) {
		t.Helper()
		tx, err := pool.Begin(bg)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(bg, `INSERT INTO `+s+`.app_orders (id) VALUES ($1)`, id); err != nil {
			t.Fatal(err)
		}
		if commit {
			err = tx.Commit(bg)
		} else {
			err = tx.Rollback(bg)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	insertOrder(1, true)
	insertOrder(2, false)

	jobs, err := c.FindJobs(bg, "orders", FindJobsOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var order struct{ OrderID int }
	if len(jobs) != 1 || jobs[0].Unmarshal(&order) != nil || order.OrderID != 1 || jobs[0].SingletonKey != "order" {
		t.Fatalf("jobs after trigger: %+v", jobs)
	}
	if n := queryInt(t, c, `SELECT count(*) FROM `+s+`.app_orders`); n != 1 {
		t.Fatalf("%d orders", n)
	}

	// A trigger whose send fails aborts the application's insert with it.
	testdb.Exec(t, `CREATE OR REPLACE FUNCTION `+s+`.enqueue_order() RETURNS trigger AS $$
    BEGIN
      PERFORM `+s+`.send('no-such-queue', NULL);
      RETURN NEW;
    END;
    $$ LANGUAGE plpgsql`)
	if _, err := pool.Exec(bg, `INSERT INTO `+s+`.app_orders (id) VALUES (3)`); sqlState(err) != plans.SQLStateQueueNotFound {
		t.Fatalf("insert with a failing trigger: %v", err)
	}
	if n := queryInt(t, c, `SELECT count(*) FROM `+s+`.app_orders`); n != 1 {
		t.Fatalf("%d orders after the failed insert", n)
	}
}

// A job created by SQL is an ordinary job: Go fetches and completes it.
func TestSQLSendFetchedAndCompletedByGo(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "work", QueueOptions{})

	id := mustSQLSend(t, c, "work", map[string]any{"task": "resize"}, map[string]any{"priority": 2})
	ids, err := sqlSendBatch(t, c, "work", []any{map[string]any{"data": map[string]any{"task": "crop"}}})
	if err != nil || len(ids) != 1 {
		t.Fatalf("send_batch: %v %v", ids, err)
	}
	job := fetchOne(t, c, "work", id)
	var data struct{ Task string }
	if err := job.Unmarshal(&data); err != nil || data.Task != "resize" {
		t.Fatalf("data %s: %v", job.Data, err)
	}
	if _, err := c.Complete(bg, "work", []*Job{job}, map[string]any{"ok": true}, CompleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if j := mustGetJob(t, c, "work", id); j.State != JobCompleted {
		t.Fatalf("state %s", j.State)
	}
	second := fetchOne(t, c, "work", ids[0])
	if _, err := c.Complete(bg, "work", []*Job{second}, nil, CompleteOptions{}); err != nil {
		t.Fatal(err)
	}
}

func sqlState(err error) string {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}
	return ""
}

// Errors: an unknown queue raises SQLStateQueueNotFound; an unknown key, a value of the wrong type
// or out of Go's bounds raises SQLStateInvalidOption naming the key. Nothing is created.
func TestSQLSendErrors(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "q", QueueOptions{})
	mustCreate(t, c, "fifo", QueueOptions{Policy: PolicyKeyStrictFIFO})
	pool := poolOf(t, c)
	sec := func(d time.Duration) int64 { return int64(d / time.Second) }

	for _, tc := range []struct {
		queue string
		opts  any
		code  string
		says  string
	}{
		{"nope", nil, plans.SQLStateQueueNotFound, "queue nope does not exist"},
		{"q", map[string]any{"retryLimt": 1}, plans.SQLStateInvalidOption, "unknown option retryLimt"},
		{"q", map[string]any{"data": 1}, plans.SQLStateInvalidOption, "unknown option data"},
		{"q", map[string]any{"singletonOffset": 1}, plans.SQLStateInvalidOption, "unknown option singletonOffset"},
		{"q", []any{1}, plans.SQLStateInvalidOption, "options must be a JSON object"},
		{"q", map[string]any{"retryLimit": -1}, plans.SQLStateInvalidOption, "retryLimit"},
		{"q", map[string]any{"retryLimit": "3"}, plans.SQLStateInvalidOption, "retryLimit"},
		{"q", map[string]any{"priority": 1.5}, plans.SQLStateInvalidOption, "priority"},
		{"q", map[string]any{"priority": int64(1) << 31}, plans.SQLStateInvalidOption, "priority"},
		{"q", map[string]any{"retryBackoff": "yes"}, plans.SQLStateInvalidOption, "retryBackoff"},
		{"q", map[string]any{"startAfter": "soon"}, plans.SQLStateInvalidOption, "startAfter"},
		{"q", map[string]any{"startAfter": "2026-13-45"}, plans.SQLStateInvalidOption, "startAfter"},
		{"q", map[string]any{"startAfter": true}, plans.SQLStateInvalidOption, "startAfter"},
		{"q", map[string]any{"heartbeatSeconds": sec(MinHeartbeat) - 1}, plans.SQLStateInvalidOption, "heartbeatSeconds"},
		{"q", map[string]any{"expireInSeconds": sec(MaxExpireIn) + 1}, plans.SQLStateInvalidOption, "expireInSeconds"},
		{"q", map[string]any{"expireInSeconds": 0}, plans.SQLStateInvalidOption, "expireInSeconds"},
		{"q", map[string]any{"retentionSeconds": sec(maxSeconds) + 1}, plans.SQLStateInvalidOption, "retentionSeconds"},
		{"q", map[string]any{"singletonSeconds": 0}, plans.SQLStateInvalidOption, "singletonSeconds"},
		{"q", map[string]any{"singletonKey": ""}, plans.SQLStateInvalidOption, "singletonKey"},
		{"q", map[string]any{"id": "not-a-uuid"}, plans.SQLStateInvalidOption, "option id"},
		{"q", map[string]any{"id": " " + caseID}, plans.SQLStateInvalidOption, "option id"},
		{"q", map[string]any{"retryDelayMax": 5}, plans.SQLStateInvalidOption, "retryDelayMax"},
		{"q", map[string]any{"retryDelayMax": 5, "retryBackoff": false}, plans.SQLStateInvalidOption, "retryDelayMax"},
		{"q", map[string]any{"groupTier": "t"}, plans.SQLStateInvalidOption, "groupTier"},
		{"q", map[string]any{"singletonNextSlot": true}, plans.SQLStateInvalidOption, "singletonSeconds"},
		{"q", map[string]any{"deadLetter": "nope"}, plans.SQLStateQueueNotFound, "dead letter queue nope does not exist"},
		{"q", map[string]any{"deadLetter": 3}, plans.SQLStateInvalidOption, "deadLetter"},
		{"fifo", nil, plans.SQLStateInvalidOption, "singletonKey is required"},
	} {
		var raw any
		if tc.opts != nil {
			raw = jsonArg(t, tc.opts)
		}
		_, err := pool.Exec(bg, `SELECT `+c.Schema()+`.send($1, NULL, $2::text::jsonb)`, tc.queue, raw)
		if sqlState(err) != tc.code || !strings.Contains(err.Error(), tc.says) {
			t.Errorf("%s %v: got %v, want %s containing %q", tc.queue, tc.opts, err, tc.code, tc.says)
		}
	}

	// The bounds themselves are accepted, and every uuid spelling Go accepts.
	for _, opts := range []map[string]any{
		{"heartbeatSeconds": sec(MinHeartbeat), "expireInSeconds": sec(MaxExpireIn), "retentionSeconds": sec(maxSeconds)},
		{"id": "{" + strings.ReplaceAll(caseID, "-", "") + "}", "singletonKey": "a"},
		{"startAfter": "2 minutes", "singletonKey": "b"},
		{"startAfter": "2026-06-15 10:00:00+03", "singletonKey": "c"},
		{"retryDelayMax": 5, "retryBackoff": true, "priority": nil},
	} {
		if id := mustSQLSend(t, c, "q", nil, opts); id == "" {
			t.Errorf("%v: refused", opts)
		}
	}
	if _, ok := plans.CanonicalUUID("{" + strings.ReplaceAll(caseID, "-", "") + "}"); !ok {
		t.Error("Go refuses the braced uuid the SQL API accepts")
	}

	for _, tc := range []struct {
		jobs any
		says string
	}{
		{map[string]any{}, "jobs must be a JSON array"},
		{[]any{1}, "job 1: a job must be a JSON object"},
		{[]any{map[string]any{}, map[string]any{"prority": 1}}, "job 2: unknown option prority"},
		{[]any{map[string]any{"singletonNextSlot": true}}, "unknown option singletonNextSlot"},
		{[]any{map[string]any{"id": caseID}, map[string]any{"id": strings.ToUpper(caseID)}}, "job 2: duplicate job id " + strings.ToUpper(caseID)},
		// The later job of the first pair is named, with the id as it was given.
		{[]any{map[string]any{"id": otherID}, map[string]any{}, map[string]any{"id": caseID}, map[string]any{"id": strings.ToUpper(caseID)}, map[string]any{"id": otherID}},
			"job 4: duplicate job id " + strings.ToUpper(caseID)},
		{[]any{map[string]any{"priority": "high"}}, "priority"},
	} {
		_, err := sqlSendBatch(t, c, "q", tc.jobs)
		if sqlState(err) != plans.SQLStateInvalidOption || !strings.Contains(err.Error(), tc.says) {
			t.Errorf("send_batch %v: got %v, want %q", tc.jobs, err, tc.says)
		}
	}
	if _, err := sqlSendBatch(t, c, "nope", []any{}); sqlState(err) != plans.SQLStateQueueNotFound {
		t.Errorf("send_batch to a missing queue: %v", err)
	}
	if _, err := sqlSendBatch(t, c, "fifo", []any{map[string]any{"singletonKey": "a"}, map[string]any{}}); sqlState(err) != plans.SQLStateInvalidOption {
		t.Errorf("send_batch without a key on key_strict_fifo: %v", err)
	}
	if n := countJobs(t, c, "fifo"); n != 0 {
		t.Errorf("%d jobs left by failed calls", n)
	}
}

// send_batch takes a large batch in one call: every job is created, with the id it was given.
func TestSQLSendBatchLarge(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "q", QueueOptions{})
	const n = 5000
	jobs := make([]any, n)
	want := make([]string, n)
	for i := range jobs {
		want[i] = plans.NewID()
		jobs[i] = map[string]any{"id": want[i], "data": map[string]any{"i": i}, "priority": i % 3}
	}
	began := time.Now()
	got, err := sqlSendBatch(t, c, "q", jobs)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("send_batch of %d jobs took %s", n, time.Since(began).Round(time.Millisecond))
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("send_batch created %d of %d jobs, or other ids", len(got), n)
	}
}

// The package documentation lists every option key the functions accept and the SQLSTATEs they
// raise, from the same lists the functions are generated from.
func TestSQLAPIDocumented(t *testing.T) {
	t.Parallel()
	b, err := os.ReadFile("doc.go")
	if err != nil {
		t.Fatal(err)
	}
	doc := string(b)
	for _, k := range slices.Concat(plans.SendOptionKeys(), plans.SendBatchJobKeys(), plans.UpsertOptionKeys()) {
		if !strings.Contains(doc, k) {
			t.Errorf("doc.go does not document option %s", k)
		}
	}
	for _, code := range []string{plans.SQLStateQueueNotFound, plans.SQLStateInvalidOption} {
		if !strings.Contains(doc, code) {
			t.Errorf("doc.go does not document SQLSTATE %s", code)
		}
	}
}

// sqlAPIGrants is the minimal grant set a role needs to call send and send_batch, as doc.go states
// it, one privilege per statement so the test can revoke each alone. tables are the physical job
// tables of the queues the role sends to (job_common, or a partitioned queue's own table). SELECT
// on id and start_after is what the insert's RETURNING reads; start_after only on a notify queue.
func sqlAPIGrants(s, role string, tables []string) []string {
	grants := []string{
		`GRANT USAGE ON SCHEMA ` + s + ` TO ` + role,
		`GRANT EXECUTE ON FUNCTION ` + s + `.send(text, jsonb, jsonb) TO ` + role,
		`GRANT EXECUTE ON FUNCTION ` + s + `.send_batch(text, jsonb) TO ` + role,
		`GRANT EXECUTE ON FUNCTION ` + s + `.job_now() TO ` + role,
		`GRANT SELECT ON ` + s + `.queue TO ` + role,
	}
	for _, table := range tables {
		grants = append(grants,
			`GRANT INSERT ON `+s+`.`+table+` TO `+role,
			`GRANT SELECT (id) ON `+s+`.`+table+` TO `+role,
			`GRANT SELECT (start_after) ON `+s+`.`+table+` TO `+role)
	}
	// publish inserts through the parent job table, whose privileges are the only ones checked, and
	// reads the subscriptions. Its RETURNING reads name, id and start_after.
	grants = append(grants,
		`GRANT EXECUTE ON FUNCTION `+s+`.publish(text, jsonb, jsonb) TO `+role,
		`GRANT SELECT ON `+s+`.subscription TO `+role,
		`GRANT INSERT ON `+s+`.job TO `+role,
		`GRANT SELECT (name) ON `+s+`.job TO `+role,
		`GRANT SELECT (id) ON `+s+`.job TO `+role,
		`GRANT SELECT (start_after) ON `+s+`.job TO `+role)
	// upsert inserts as send does, so it needs send's grants on each table, and its update reads
	// every column it matches on or keeps (upsertSelectColumns) and writes every column it edits
	// (upsertUpdateColumns), on the queue's own table.
	grants = append(grants, `GRANT EXECUTE ON FUNCTION `+s+`.upsert(text, jsonb, jsonb) TO `+role)
	for _, table := range tables {
		for _, col := range upsertSelectColumns {
			grants = append(grants, `GRANT SELECT (`+col+`) ON `+s+`.`+table+` TO `+role)
		}
		for _, col := range upsertUpdateColumns {
			grants = append(grants, `GRANT UPDATE (`+col+`) ON `+s+`.`+table+` TO `+role)
		}
	}
	return grants
}

// The columns upsert's update reads beyond send's id and start_after, and the columns it writes,
// as doc.go grants them.
var (
	upsertSelectColumns = []string{"name", "state", "singleton_key", "created_on", "priority", "keep_until", "expire_seconds",
		"deletion_seconds", "retry_limit", "retry_delay", "retry_backoff", "retry_delay_max", "dead_letter", "heartbeat_seconds",
		"group_id", "group_tier"}
	upsertUpdateColumns = []string{"data", "priority", "start_after", "keep_until", "expire_seconds", "deletion_seconds",
		"retry_limit", "retry_delay", "retry_backoff", "retry_delay_max", "dead_letter", "heartbeat_seconds", "group_id", "group_tier"}
)

// docGrants returns the GRANT statements doc.go documents for the SQL API, for schema s, role and a
// partitioned queue's table own.
func docGrants(t *testing.T, s, role, own string) []string {
	t.Helper()
	b, err := os.ReadFile("doc.go")
	if err != nil {
		t.Fatal(err)
	}
	r := strings.NewReplacer("SCHEMA abay ", "SCHEMA "+s+" ", " abay.<table_name> ", " "+s+"."+own+" ", " abay.", " "+s+".", "TO app;", "TO "+role)
	var out []string
	for _, line := range strings.Split(string(b), "\n") {
		if g, ok := strings.CutPrefix(line, "//\tGRANT "); ok {
			out = append(out, r.Replace("GRANT "+g))
		}
	}
	if len(out) != 15 {
		t.Fatalf("doc.go documents %d GRANT statements, want 15: %q", len(out), out)
	}
	return out
}

// The documented grants are enough, and nothing less is: a restricted role calls send and
// send_batch on a notify queue on the shared table, a partitioned notify queue and a queue with a
// dead letter queue, throttled and debounced, publish to all three, and upsert on the first two,
// inserting and editing by key and by id with every option, with only sqlAPIGrants;
// without any one of those grants some call fails with insufficient_privilege; and a role with
// USAGE alone gets a permission error and creates nothing. EXECUTE is revoked from PUBLIC first, so
// every function the calls need shows up in the grant set.
func TestSQLAPIPermissions(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	s := c.Schema()
	mustCreate(t, c, "dlq", QueueOptions{})
	mustCreate(t, c, "loud", QueueOptions{Notify: true})
	mustCreate(t, c, "own", QueueOptions{Partition: true, Policy: PolicyShort, Notify: true})
	mustCreate(t, c, "dead", QueueOptions{DeadLetter: "dlq"})
	own := mustGet(t, c, "own").Table
	mustSubscribe(t, c, "ev", "loud", "own", "dead")
	pool := poolOf(t, c)

	role := "abay_r_" + strings.TrimPrefix(s, "abay_t_")
	bare := role + "_bare"
	for _, r := range []string{role, bare} {
		if _, err := pool.Exec(bg, `CREATE ROLE `+r+` NOLOGIN`); err != nil {
			t.Skipf("the test user cannot create a role (%v); skipping the permissions test", err)
		}
		t.Cleanup(func() {
			// The schema goes first so no privilege on its objects is left to block DROP ROLE.
			testdb.Drop(t, s)
			testdb.Exec(t, `DROP ROLE IF EXISTS `+r)
		})
		// SET ROLE needs membership; a superuser has it already, a CREATEROLE user gets it here.
		if _, err := pool.Exec(bg, `GRANT `+r+` TO CURRENT_USER`); err != nil {
			t.Skipf("the test user cannot become role %s (%v); skipping the permissions test", r, err)
		}
	}
	testdb.Exec(t, `REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA `+s+` FROM PUBLIC`)
	for _, g := range docGrants(t, s, role, own) {
		testdb.Exec(t, g)
	}
	grants := sqlAPIGrants(s, role, []string{plans.CommonJobTable, own})
	testdb.Exec(t, `GRANT USAGE ON SCHEMA `+s+` TO `+bare)

	// as runs sql as r in a transaction on one connection of the test user and commits it.
	as := func(r, sql string, args ...any) ([]string, error) {
		t.Helper()
		var ids []*string
		err := pgx.BeginFunc(bg, pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(bg, `SET LOCAL ROLE `+r); err != nil {
				return err
			}
			rows, err := tx.Query(bg, sql, args...)
			if err != nil {
				return err
			}
			ids, err = pgx.CollectRows(rows, pgx.RowTo[*string])
			return err
		})
		var out []string
		for _, id := range ids {
			if id != nil {
				out = append(out, *id)
			}
		}
		return out, err
	}
	send := `SELECT ` + s + `.send($1, '{"n": 1}', $2::text::jsonb)::text`
	batch := `SELECT id::text FROM ` + s + `.send_batch($1, '[{"data": {"n": 1}, "singletonKey": "b1"}, {"priority": 2, "singletonKey": "b2"}]') AS id`
	publish := `SELECT id::text FROM ` + s + `.publish('ev', '{"n": 1}', $1::text::jsonb)`
	upsert := `SELECT id::text FROM ` + s + `.upsert($1, '{"n": 1}', $2::text::jsonb)`
	const upsertID = "6f1e2d3c-4b5a-4978-8a6b-5c4d3e2f1a0b"
	everyOption := `{"singletonKey": "u", "match": "oldest", "priority": 3, "startAfter": 0, "groupId": "g", "groupTier": "t",
		"deadLetter": "dlq", "retryLimit": 2, "retryDelay": 1, "retryBackoff": true, "retryDelayMax": 9,
		"expireInSeconds": 60, "retentionSeconds": 600, "deleteAfterSeconds": 0, "heartbeatSeconds": 20}`

	for _, tc := range []struct {
		queue string
		opts  string
		want  int
	}{
		{"loud", `{}`, 1},
		{"own", `{"singletonKey": "a"}`, 1},
		{"dead", `{"deadLetter": "dlq", "retryLimit": 0}`, 1},
		{"loud", `{"singletonSeconds": 3600, "singletonKey": "t"}`, 1},
		{"loud", `{"singletonSeconds": 3600, "singletonKey": "t"}`, 0},
		{"dead", `{"singletonSeconds": 3600, "singletonKey": "d", "singletonNextSlot": true}`, 1},
		{"dead", `{"singletonSeconds": 3600, "singletonKey": "d", "singletonNextSlot": true}`, 1},
		{"dead", `{"singletonSeconds": 3600, "singletonKey": "d", "singletonNextSlot": true}`, 0},
	} {
		ids, err := as(role, send, tc.queue, tc.opts)
		if err != nil || len(ids) != tc.want {
			t.Errorf("send %s %s as %s: %v %v", tc.queue, tc.opts, role, ids, err)
		}
	}
	for _, q := range []string{"loud", "own", "dead"} {
		if ids, err := as(role, batch, q); err != nil || len(ids) != 2 {
			t.Errorf("send_batch %s as %s: %v %v", q, role, ids, err)
		}
	}
	// own has the short policy, so it drops a second job of a key; with singletonNextSlot the others
	// take the second into the next slot.
	for _, tc := range []struct {
		opts string
		want int
	}{
		{`{"singletonKey": "p1"}`, 3},
		{`{"singletonKey": "p1"}`, 2},
		{`{"singletonSeconds": 3600, "singletonKey": "pd", "singletonNextSlot": true}`, 3},
		{`{"singletonSeconds": 3600, "singletonKey": "pd", "singletonNextSlot": true}`, 2},
		{`{"singletonKey": "p2", "deadLetter": "dlq", "retryLimit": 0}`, 3},
	} {
		if ids, err := as(role, publish, tc.opts); err != nil || len(ids) != tc.want {
			t.Errorf("publish %s as %s: %v %v", tc.opts, role, ids, err)
		}
	}
	if n := queryInt(t, c, `SELECT count(*) FROM `+s+`.job`); n != 25 {
		t.Errorf("%d jobs, want 25", n)
	}

	// upsert inserts, then edits, by key and by id, on the shared table and on a queue's own table.
	for _, tc := range []struct {
		queue string
		opts  string
	}{
		{"loud", `{"singletonKey": "u"}`},
		{"loud", `{"singletonKey": "u"}`},
		{"loud", everyOption},
		{"own", `{"singletonKey": "u"}`},
		{"own", everyOption},
		{"loud", `{"id": "` + upsertID + `"}`},
		{"loud", `{"id": "` + upsertID + `", "priority": 1}`},
	} {
		if ids, err := as(role, upsert, tc.queue, tc.opts); err != nil || len(ids) != 1 {
			t.Errorf("upsert %s %s as %s: %v %v", tc.queue, tc.opts, role, ids, err)
		}
	}
	if n := queryInt(t, c, `SELECT count(*) FROM `+s+`.job`); n != 28 {
		t.Errorf("%d jobs after the upserts, want 28", n)
	}
	if n := queryInt(t, c, `SELECT count(*) FROM `+s+`.job WHERE singleton_key = 'u' AND priority = 3 AND group_tier = 't'`); n != 2 {
		t.Errorf("%d jobs edited with every option, want 2", n)
	}

	for _, call := range [][]any{{send, "loud", `{}`}, {batch, "loud"}, {publish, `{"singletonKey": "x"}`}, {upsert, "loud", `{"singletonKey": "u"}`}} {
		_, err := as(bare, call[0].(string), call[1:]...)
		if sqlState(err) != "42501" {
			t.Errorf("as %s with USAGE only: want insufficient_privilege, got %v", bare, err)
		}
	}
	if n := queryInt(t, c, `SELECT count(*) FROM `+s+`.job`); n != 28 {
		t.Errorf("%d jobs after the refused calls, want 28", n)
	}

	// Each grant is needed: without it some call fails with insufficient_privilege.
	calls := [][]any{
		{send, "loud", `{}`}, {send, "own", `{"singletonKey": "x"}`}, {send, "dead", `{"deadLetter": "dlq"}`},
		{batch, "loud"}, {batch, "own"}, {publish, `{"singletonKey": "x"}`},
		{upsert, "loud", everyOption}, {upsert, "own", everyOption},
	}
	for _, g := range grants {
		revoke := strings.Replace(strings.Replace(g, "GRANT ", "REVOKE ", 1), " TO ", " FROM ", 1)
		testdb.Exec(t, revoke)
		denied := false
		for _, call := range calls {
			if _, err := as(role, call[0].(string), call[1:]...); sqlState(err) == "42501" {
				denied = true
			} else if err != nil {
				t.Errorf("without %q: %v", g, err)
			}
		}
		if !denied {
			t.Errorf("grant is not needed: %s", g)
		}
		testdb.Exec(t, g)
	}
}
