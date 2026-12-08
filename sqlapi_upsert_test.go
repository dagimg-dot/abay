package abay

import (
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dagimg-dot/abay/internal/plans"
)

// Tests of <schema>.upsert: it must do what Go's Upsert does.

// upserted is one row of <schema>.upsert.
type upserted struct {
	id       string
	inserted bool
}

// sqlUpsert calls <schema>.upsert on db. A nil data is SQL NULL.
func sqlUpsert(t *testing.T, db DB, c *Client, queue string, data any, opts any) ([]upserted, error) {
	t.Helper()
	rows, err := db.Query(bg, `SELECT id::text, inserted FROM `+c.Schema()+`.upsert($1, $2::text::jsonb, $3::text::jsonb)`,
		queue, jsonArg(t, data), jsonArg(t, opts))
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (upserted, error) {
		var u upserted
		err := r.Scan(&u.id, &u.inserted)
		return u, err
	})
}

func mustSQLUpsert(t *testing.T, c *Client, queue string, data any, opts any) []upserted {
	t.Helper()
	rows, err := sqlUpsert(t, poolOf(t, c), c, queue, data, opts)
	if err != nil {
		t.Fatalf("SQL upsert %s %v: %v", queue, opts, err)
	}
	return rows
}

// upsertCase is one upsert made through Go (opts) and through SQL (sqlOpts), which must be
// equivalent.
type upsertCase struct {
	name    string
	data    any
	opts    UpdateOptions
	sqlOpts map[string]any
}

func upsertCases() []upsertCase {
	return []upsertCase{
		{name: "data only", data: map[string]any{"a": 1}, opts: UpdateOptions{SingletonKey: "u"}, sqlOpts: map[string]any{"singletonKey": "u"}},
		{name: "no data", opts: UpdateOptions{SingletonKey: "u", Priority: Ptr(2)}, sqlOpts: map[string]any{"singletonKey": "u", "priority": 2}},
		{name: "null data", data: json.RawMessage("null"), opts: UpdateOptions{SingletonKey: "u"}, sqlOpts: map[string]any{"singletonKey": "u"}},
		{
			name: "every option",
			data: []any{1, "x"},
			opts: UpdateOptions{
				SingletonKey: "u", Match: MatchOldest, Priority: Ptr(5), StartAfter: Ptr(30 * time.Second), Group: &Group{ID: "g1", Tier: "t1"},
				DeadLetter: Ptr("dlq2"), RetryLimit: Ptr(1), RetryDelay: Ptr(2 * time.Second), RetryBackoff: Ptr(true),
				RetryDelayMax: Ptr(10 * time.Second), ExpireIn: time.Minute, Retention: 10 * time.Minute,
				DeleteAfter: Ptr(time.Duration(0)), Heartbeat: Ptr(15 * time.Second),
			},
			sqlOpts: map[string]any{
				"singletonKey": "u", "match": "oldest", "priority": 5, "startAfter": 30, "groupId": "g1", "groupTier": "t1",
				"deadLetter": "dlq2", "retryLimit": 1, "retryDelay": 2, "retryBackoff": true,
				"retryDelayMax": 10, "expireInSeconds": 60, "retentionSeconds": 600,
				"deleteAfterSeconds": 0, "heartbeatSeconds": 15,
			},
		},
		{
			name:    "start at, group without tier, match all",
			opts:    UpdateOptions{SingletonKey: "u", Match: MatchAll, StartAt: time.Date(2026, 7, 1, 8, 30, 0, 0, time.UTC), Group: &Group{ID: "g2"}},
			sqlOpts: map[string]any{"singletonKey": "u", "match": "all", "startAfter": "2026-07-01T08:30:00Z", "groupId": "g2"},
		},
		{
			name:    "pulled forward",
			opts:    UpdateOptions{SingletonKey: "u", StartAfter: Ptr(-90 * time.Second)},
			sqlOpts: map[string]any{"singletonKey": "u", "startAfter": -90},
		},
		{name: "by id", data: "x", opts: UpdateOptions{ID: caseID, RetryLimit: Ptr(0)}, sqlOpts: map[string]any{"id": caseID, "retryLimit": 0}},
		{
			name:    "clear dead letter and heartbeat",
			opts:    UpdateOptions{SingletonKey: "u", DeadLetter: Ptr(""), Heartbeat: Ptr(time.Duration(0))},
			sqlOpts: map[string]any{"singletonKey": "u", "deadLetter": nil, "heartbeatSeconds": nil},
		},
		{
			name:    "clear retry cap",
			opts:    UpdateOptions{SingletonKey: "u", ClearRetryDelayMax: true},
			sqlOpts: map[string]any{"singletonKey": "u", "retryDelayMax": nil},
		},
	}
}

// For every policy, on the shared table and on a queue's own partition, and for a matrix of
// options, <schema>.upsert creates and edits jobs exactly as Go's Upsert does, column by column. The
// clock is frozen. For the insert the queue is empty; for the edit it holds one job sent by Go's
// Send with the key (and for "by id" with the id), sent again before the SQL twin.
func TestSQLUpsertEqualsGoUpsert(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	queues := equalityQueues(t, c)
	freezeClock(t, c)

	for _, name := range queues {
		policy := mustGet(t, c, name).Policy
		for _, tc := range upsertCases() {
			if policy == PolicyKeyStrictFIFO && tc.opts.ID != "" {
				continue // an upsert there must target a key
			}
			for _, edit := range []bool{false, true} {
				what := name + "/" + tc.name + map[bool]string{false: "/insert", true: "/edit"}[edit]
				base := func() string {
					if !edit {
						return ""
					}
					return mustSend(t, c, name, map[string]int{"base": 1}, SendOptions{SingletonKey: "u", ID: tc.opts.ID, Heartbeat: time.Minute})
				}

				baseID := base()
				res := mustUpsert(t, c, name, tc.data, tc.opts)
				if len(res.Jobs) != 1 || (res.Inserted == 1) == edit || (edit && res.Jobs[0] != baseID) {
					t.Fatalf("%s: Go upsert %+v", what, res)
				}
				goRow := jobRow(t, c, name, res.Jobs[0])
				deleteJobs(t, c, name)

				baseID = base()
				rows := mustSQLUpsert(t, c, name, tc.data, tc.sqlOpts)
				if len(rows) != 1 || rows[0].inserted == edit || (edit && rows[0].id != baseID) {
					t.Fatalf("%s: SQL upsert %+v", what, rows)
				}
				sqlRow := jobRow(t, c, name, rows[0].id)
				deleteJobs(t, c, name)

				skip := []string{"id"}
				if tc.opts.ID != "" {
					skip = nil
				}
				compareRows(t, what, goRow, sqlRow, skip...)
			}
		}
	}
}

// What the function returns and keeps: one row per job edited or inserted, no row when the insert
// is refused, data NULL keeps the payload while JSON null clears it, a JSON null in an option that
// cannot be cleared is a missing key, and NOTIFY goes out on a notify queue for an insert or an edit that leaves the job
// due, never for a deferred one.
func TestSQLUpsertBehaviour(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "q", QueueOptions{Notify: true})
	mustCreate(t, c, "x", QueueOptions{Policy: PolicyExclusive})
	wait := listenSchema(t, c)
	key := map[string]any{"singletonKey": "k"}

	rows := mustSQLUpsert(t, c, "q", map[string]int{"v": 1}, key)
	if len(rows) != 1 || !rows[0].inserted {
		t.Fatalf("first upsert: %+v", rows)
	}
	id := rows[0].id
	if got := listenAll(wait, 300*time.Millisecond); !slices.Equal(got, []string{"q"}) {
		t.Errorf("insert notified %v", got)
	}
	if n := queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.job WHERE id = $1 AND upsert_by_key`, id); n != 1 {
		t.Error("not marked upsert_by_key")
	}
	if rows := mustSQLUpsert(t, c, "q", nil, map[string]any{"singletonKey": "k", "priority": 4, "retryLimit": nil}); len(rows) != 1 || rows[0].inserted || rows[0].id != id {
		t.Fatalf("second upsert: %+v", rows)
	}
	if got := listenAll(wait, 300*time.Millisecond); !slices.Equal(got, []string{"q"}) {
		t.Errorf("editing a due job notified %v", got)
	}
	if j := mustGetJob(t, c, "q", id); dataOf(t, j) != `{"v":1}` || j.Priority != 4 {
		t.Errorf("data NULL changed the payload or priority not set: %+v", j)
	}
	mustSQLUpsert(t, c, "q", nil, map[string]any{"singletonKey": "k", "startAfter": 3600})
	if got := listenAll(wait, 300*time.Millisecond); len(got) != 0 {
		t.Errorf("deferring notified %v", got)
	}
	mustSQLUpsert(t, c, "q", json.RawMessage("null"), key)
	if j := mustGetJob(t, c, "q", id); j.Data != nil {
		t.Errorf("JSON null did not clear the payload: %s", j.Data)
	}

	// match all edits every queued job of the key and returns a row for each.
	mustSend(t, c, "q", nil, SendOptions{SingletonKey: "k"})
	if rows := mustSQLUpsert(t, c, "q", "all", map[string]any{"singletonKey": "k", "match": "all"}); len(rows) != 2 || rows[0].inserted || rows[1].inserted {
		t.Errorf("match all: %+v", rows)
	}
	if n := queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.job WHERE data = '"all"'`); n != 2 {
		t.Errorf("match all edited %d jobs", n)
	}

	// An exclusive queue whose key is held by an active job refuses the insert: no rows.
	xid := mustSend(t, c, "x", nil, SendOptions{SingletonKey: "k"})
	fetchOne(t, c, "x", xid)
	if rows := mustSQLUpsert(t, c, "x", 1, key); len(rows) != 0 {
		t.Errorf("refused upsert returned %+v", rows)
	}
	if n := countJobs(t, c, "x"); n != 1 {
		t.Errorf("%d jobs in x", n)
	}
}

// nullableColumns reads the columns of job id that upsert's JSON null can clear.
func nullableColumns(t *testing.T, c *Client, queue, id string) map[string]any {
	t.Helper()
	row := jobRow(t, c, queue, id)
	return map[string]any{"dead_letter": row["dead_letter"], "heartbeat_seconds": row["heartbeat_seconds"], "priority": row["priority"]}
}

// In upsert a JSON null in deadLetter or heartbeatSeconds clears that column of an edited job, as
// DeadLetter: Ptr("") and Heartbeat: Ptr(0) clear it in Go's Upsert, and an absent key leaves it. A
// JSON null in another key, here priority, leaves it too. Each step runs through SQL on one job and
// through Go on its twin, and the two must agree.
func TestSQLUpsertNullClearsDeadLetterAndHeartbeat(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "dlq", QueueOptions{})
	mustCreate(t, c, "q", QueueOptions{})
	send := SendOptions{DeadLetter: "dlq", Heartbeat: 30 * time.Second, Priority: 3}
	send.SingletonKey = "sql"
	sqlID := mustSend(t, c, "q", nil, send)
	send.SingletonKey = "go"
	goID := mustSend(t, c, "q", nil, send)

	for _, step := range []struct {
		name    string
		sqlOpts map[string]any
		goOpts  UpdateOptions
		want    map[string]any
	}{
		{
			name:    "absent keys leave them",
			sqlOpts: map[string]any{"retryLimit": 1},
			goOpts:  UpdateOptions{RetryLimit: Ptr(1)},
			want:    map[string]any{"dead_letter": "dlq", "heartbeat_seconds": 30.0, "priority": 3.0},
		},
		{
			name:    "null priority is a missing key",
			sqlOpts: map[string]any{"priority": nil},
			goOpts:  UpdateOptions{RetryLimit: Ptr(1)},
			want:    map[string]any{"dead_letter": "dlq", "heartbeat_seconds": 30.0, "priority": 3.0},
		},
		{
			name:    "null clears",
			sqlOpts: map[string]any{"deadLetter": nil, "heartbeatSeconds": nil},
			goOpts:  UpdateOptions{DeadLetter: Ptr(""), Heartbeat: Ptr(time.Duration(0))},
			want:    map[string]any{"dead_letter": nil, "heartbeat_seconds": nil, "priority": 3.0},
		},
		{
			name:    "set again",
			sqlOpts: map[string]any{"deadLetter": "dlq", "heartbeatSeconds": 20},
			goOpts:  UpdateOptions{DeadLetter: Ptr("dlq"), Heartbeat: Ptr(20 * time.Second)},
			want:    map[string]any{"dead_letter": "dlq", "heartbeat_seconds": 20.0, "priority": 3.0},
		},
	} {
		step.sqlOpts["singletonKey"] = "sql"
		if rows := mustSQLUpsert(t, c, "q", nil, step.sqlOpts); len(rows) != 1 || rows[0].inserted || rows[0].id != sqlID {
			t.Fatalf("%s: SQL upsert %+v", step.name, rows)
		}
		step.goOpts.SingletonKey = "go"
		if res := mustUpsert(t, c, "q", nil, step.goOpts); res.Updated != 1 || res.Jobs[0] != goID {
			t.Fatalf("%s: Go upsert %+v", step.name, res)
		}
		sqlCols, goCols := nullableColumns(t, c, "q", sqlID), nullableColumns(t, c, "q", goID)
		for col, want := range step.want {
			if sqlCols[col] != want || goCols[col] != want {
				t.Errorf("%s: %s is %v through SQL and %v through Go, want %v", step.name, col, sqlCols[col], goCols[col], want)
			}
		}
	}
}

// In upsert a JSON null in retryDelayMax clears the backoff cap of an edited job without
// retryBackoff, as ClearRetryDelayMax does in Go's Upsert, and an absent key leaves it. Each step
// runs through SQL on one job and through Go on its twin, and the two must agree.
func TestSQLUpsertNullClearsRetryDelayMax(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "q", QueueOptions{})
	send := SendOptions{RetryBackoff: Ptr(true), RetryDelayMax: Ptr(10 * time.Second)}
	send.SingletonKey = "sql"
	sqlID := mustSend(t, c, "q", nil, send)
	send.SingletonKey = "go"
	goID := mustSend(t, c, "q", nil, send)

	for _, step := range []struct {
		name    string
		sqlOpts map[string]any
		goOpts  UpdateOptions
		want    any
	}{
		{"absent key leaves it", map[string]any{"retryLimit": 1}, UpdateOptions{RetryLimit: Ptr(1)}, 10.0},
		{"null clears", map[string]any{"retryDelayMax": nil}, UpdateOptions{ClearRetryDelayMax: true}, nil},
		{"set again", map[string]any{"retryBackoff": true, "retryDelayMax": 20}, UpdateOptions{RetryBackoff: Ptr(true), RetryDelayMax: Ptr(20 * time.Second)}, 20.0},
	} {
		step.sqlOpts["singletonKey"] = "sql"
		if rows := mustSQLUpsert(t, c, "q", nil, step.sqlOpts); len(rows) != 1 || rows[0].inserted || rows[0].id != sqlID {
			t.Fatalf("%s: SQL upsert %+v", step.name, rows)
		}
		step.goOpts.SingletonKey = "go"
		if res := mustUpsert(t, c, "q", nil, step.goOpts); res.Updated != 1 || res.Jobs[0] != goID {
			t.Fatalf("%s: Go upsert %+v", step.name, res)
		}
		sqlCap, goCap := jobRow(t, c, "q", sqlID)["retry_delay_max"], jobRow(t, c, "q", goID)["retry_delay_max"]
		if sqlCap != step.want || goCap != step.want {
			t.Errorf("%s: retry_delay_max is %v through SQL and %v through Go, want %v", step.name, sqlCap, goCap, step.want)
		}
	}
}

// Errors raise 22023 naming the key, or QB001 for a missing queue or dead letter queue, and change
// nothing.
func TestSQLUpsertErrors(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "q", QueueOptions{})
	mustCreate(t, c, "fifo", QueueOptions{Policy: PolicyKeyStrictFIFO})
	pool := poolOf(t, c)
	for _, tc := range []struct {
		queue string
		opts  any
		code  string
		says  string
	}{
		{"nope", map[string]any{"singletonKey": "k"}, plans.SQLStateQueueNotFound, "queue nope does not exist"},
		{"q", nil, plans.SQLStateInvalidOption, "exactly one of the options id and singletonKey"},
		{"q", map[string]any{"id": caseID, "singletonKey": "k"}, plans.SQLStateInvalidOption, "exactly one of the options id and singletonKey"},
		{"q", map[string]any{"singletonKey": nil}, plans.SQLStateInvalidOption, "exactly one of the options id and singletonKey"},
		{"q", map[string]any{"id": caseID, "match": "all"}, plans.SQLStateInvalidOption, "option match is only valid with singletonKey"},
		{"q", map[string]any{"singletonKey": "k", "match": "latest"}, plans.SQLStateInvalidOption, "option match must be one of"},
		{"q", map[string]any{"singletonKey": "k", "match": 1}, plans.SQLStateInvalidOption, "option match"},
		{"q", map[string]any{"singletonKey": "k", "singletonSeconds": 60}, plans.SQLStateInvalidOption, "unknown option singletonSeconds"},
		{"q", map[string]any{"singletonKey": "k", "singletonNextSlot": true}, plans.SQLStateInvalidOption, "unknown option singletonNextSlot"},
		{"q", map[string]any{"singletonKey": "k", "data": 1}, plans.SQLStateInvalidOption, "unknown option data"},
		{"q", []any{1}, plans.SQLStateInvalidOption, "options must be a JSON object"},
		{"q", map[string]any{"id": "nope"}, plans.SQLStateInvalidOption, "option id"},
		{"q", map[string]any{"singletonKey": ""}, plans.SQLStateInvalidOption, "singletonKey"},
		{"q", map[string]any{"singletonKey": "k", "retryLimit": -1}, plans.SQLStateInvalidOption, "retryLimit"},
		{"q", map[string]any{"singletonKey": "k", "heartbeatSeconds": 5}, plans.SQLStateInvalidOption, "heartbeatSeconds"},
		{"q", map[string]any{"singletonKey": "k", "startAfter": "soon"}, plans.SQLStateInvalidOption, "startAfter"},
		{"q", map[string]any{"singletonKey": "k", "retryDelayMax": 5}, plans.SQLStateInvalidOption, "retryDelayMax"},
		{"q", map[string]any{"singletonKey": "k", "groupTier": "t"}, plans.SQLStateInvalidOption, "groupTier"},
		{"q", map[string]any{"singletonKey": "k", "deadLetter": "nope"}, plans.SQLStateQueueNotFound, "dead letter queue nope does not exist"},
		{"fifo", map[string]any{"id": caseID}, plans.SQLStateInvalidOption, "singletonKey is required"},
	} {
		_, err := sqlUpsert(t, pool, c, tc.queue, map[string]int{"v": 1}, tc.opts)
		if sqlState(err) != tc.code || !strings.Contains(err.Error(), tc.says) {
			t.Errorf("%s %v: got %v, want %s containing %q", tc.queue, tc.opts, err, tc.code, tc.says)
		}
	}
	if n := queryInt(t, c, `SELECT count(*) FROM `+c.Schema()+`.job`); n != 0 {
		t.Errorf("%d jobs left by failed calls", n)
	}
}

// Many upserts of one key at once, through the function and through Go's Upsert on two clients,
// converge on one job: one insert in all, no error, no second job.
func TestSQLUpsertConcurrent(t *testing.T) {
	t.Parallel()
	c, cfg := startNew(t)
	other := startClient(t, cfg)
	mustCreate(t, c, "q", QueueOptions{Partition: true, Notify: true})
	mustUpdate(t, other, "q", nil, UpdateOptions{SingletonKey: "none", Priority: Ptr(0)}) // caches the queue
	const rounds = 25

	var mu sync.Mutex
	inserted, edited := 0, 0
	var errs []error
	var wg sync.WaitGroup
	for w := range 6 {
		wg.Go(func() {
			for r := range rounds {
				data := map[string]string{"by": strconv.Itoa(w) + "." + strconv.Itoa(r)}
				ins, upd := 0, 0
				var err error
				switch w % 3 {
				case 0, 1:
					var rows []upserted
					rows, err = sqlUpsert(t, poolOf(t, []*Client{c, other}[w%3]), c, "q", data, map[string]any{"singletonKey": "k"})
					for _, row := range rows {
						if row.inserted {
							ins++
						} else {
							upd++
						}
					}
				default:
					var res UpsertResult
					res, err = other.Upsert(bg, "q", data, UpdateOptions{SingletonKey: "k"})
					ins, upd = res.Inserted, res.Updated
				}
				mu.Lock()
				if err != nil {
					errs = append(errs, err)
				}
				inserted += ins
				edited += upd
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if len(errs) > 0 {
		t.Fatalf("%d upserts failed, first: %v", len(errs), errs[0])
	}
	if inserted != 1 || edited != 6*rounds-1 {
		t.Errorf("inserted %d, edited %d, want 1 and %d", inserted, edited, 6*rounds-1)
	}
	if n := countJobs(t, c, "q"); n != 1 {
		t.Errorf("%d jobs, want 1", n)
	}
	t.Logf("%d upserts (SQL and Go, two clients): %d insert, %d edits", 6*rounds, inserted, edited)
}
