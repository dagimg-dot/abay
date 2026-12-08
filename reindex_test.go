package abay

import (
	"errors"
	"math"
	"slices"
	"strings"
	"testing"
	"time"
)

// fillAndDrain bloats the shared job table's indexes: it inserts rows jobs into queue with spread
// start_after values, deletes them, and vacuums until the primary key's statistics show them gone.
func fillAndDrain(t *testing.T, c *Client, queue string, rows int) {
	t.Helper()
	s := c.Schema()
	execSQL(t, c, `INSERT INTO `+s+`.job (id, name, data, start_after, keep_until, policy)
		SELECT gen_random_uuid(), $1, '{}'::jsonb, now() + (random() * interval '1 day'), now() + interval '14 days', 'standard'
		FROM generate_series(1, $2::int)`, queue, rows)
	execSQL(t, c, `DELETE FROM `+s+`.job WHERE name = $1`, queue)
	deadline := time.Now().Add(30 * time.Second)
	for {
		execSQL(t, c, `VACUUM (ANALYZE) `+s+`.job_common`)
		if queryInt(t, c, `SELECT reltuples::int FROM pg_class WHERE oid = to_regclass($1)`, s+".job_common_pkey") == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("vacuum never removed the deleted jobs")
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func indexSize(t *testing.T, c *Client, index string) int {
	t.Helper()
	return queryInt(t, c, `SELECT pg_relation_size(to_regclass($1))::int`, c.Schema()+"."+index)
}

// With the default thresholds, the bloat a drained backlog of 60,000 jobs leaves shows in
// GetReindexCommands. The commands run outside a transaction, shrink the indexes, leave them valid,
// and can run again. Afterwards the list is empty.
func TestGetReindexCommandsRunAndRepeat(t *testing.T) {
	t.Parallel()
	c, _ := startNew(t)
	mustCreate(t, c, "churn", QueueOptions{})
	s := c.Schema()
	if got, err := c.GetReindexCommands(bg, ReindexOptions{}); err != nil || len(got) != 0 {
		t.Fatalf("GetReindexCommands on a fresh install = %v, %v, want none", got, err)
	}
	fillAndDrain(t, c, "churn", 60000)
	execSQL(t, c, `CREATE INDEX job_common_i11_ccnew ON `+s+`.job_common (name, start_after)`)
	execSQL(t, c, `UPDATE pg_index SET indisvalid = false WHERE indexrelid = to_regclass($1)`, s+".job_common_i11_ccnew")

	cmds, err := c.GetReindexCommands(bg, ReindexOptions{})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		`DROP INDEX CONCURRENTLY IF EXISTS ` + s + `."job_common_i11_ccnew"`,
		`REINDEX INDEX CONCURRENTLY ` + s + `."job_common_i11"`,
		`REINDEX INDEX CONCURRENTLY ` + s + `."job_common_pkey"`,
	}
	for _, w := range want {
		if !slices.Contains(cmds, w) {
			t.Fatalf("commands = %v, want %s among them", cmds, w)
		}
	}
	if cmds[0] != want[0] {
		t.Fatalf("commands = %v, want the drop first", cmds)
	}
	before := indexSize(t, c, "job_common_i11")
	if before <= 1024*1024 {
		t.Fatalf("job_common_i11 is %d bytes, want over 1 MB of bloat", before)
	}
	for round := range 2 {
		for _, cmd := range cmds {
			execSQL(t, c, cmd)
		}
		if got := indexSize(t, c, "job_common_i11"); got >= 64*1024 {
			t.Fatalf("round %d: job_common_i11 is %d bytes after the commands, want under 64 kB", round, got)
		}
	}
	if n := queryInt(t, c, `SELECT count(*)::int FROM pg_index x JOIN pg_class i ON i.oid = x.indexrelid
		WHERE x.indrelid = to_regclass($1) AND NOT x.indisvalid`, s+".job_common"); n != 0 {
		t.Fatalf("%d invalid indexes on job_common after the commands", n)
	}
	if got, err := c.GetReindexCommands(bg, ReindexOptions{}); err != nil || len(got) != 0 {
		t.Fatalf("GetReindexCommands after the rebuild = %v, %v, want none", got, err)
	}
}

// GetReindexCommands checks its options and needs a started client.
func TestGetReindexCommandsArguments(t *testing.T) {
	t.Parallel()
	c := newClient(t, testConfig(t))
	if _, err := c.GetReindexCommands(bg, ReindexOptions{}); !errors.Is(err, ErrNotStarted) {
		t.Fatalf("before Start: %v, want ErrNotStarted", err)
	}
	for name, opts := range map[string]ReindexOptions{
		"negative MinPages": {MinPages: Ptr(-1)},
		"NaN entries":       {MaxEntriesPerPage: math.NaN()},
		"negative ratio":    {MinSizeRatio: Ptr(-1.0)},
		"negative bytes":    {MaxIndexBytes: -1},
	} {
		if _, err := c.GetReindexCommands(bg, opts); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%s: %v, want ErrInvalidArgument", name, err)
		}
	}
}

// SuperviseWith passes the reindex options to its pass: Force rebuilds every job index, and Reindex
// false on a client that rebuilds only checks, warning through OnWarning.
func TestSuperviseWithReindex(t *testing.T) {
	t.Parallel()
	var rec recorder
	cfg := testConfig(t)
	cfg.ReindexOptions = ReindexOptions{MinPages: Ptr(16)}
	cfg.OnWarning = rec.onWarning
	c := startClient(t, cfg)
	mustCreate(t, c, "churn", QueueOptions{})
	s := c.Schema()
	node := func() int {
		return queryInt(t, c, `SELECT relfilenode::int FROM pg_class WHERE oid = to_regclass($1)`, s+".job_common_i11")
	}

	for name, opts := range map[string]SuperviseOptions{
		"NaN entries":           {ReindexOptions: &ReindexOptions{MaxEntriesPerPage: math.NaN()}},
		"Force without rebuild": {Reindex: Ptr(false), ReindexOptions: &ReindexOptions{Force: true}},
	} {
		if err := c.SuperviseWith(bg, opts); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%s: %v, want ErrInvalidArgument", name, err)
		}
	}

	before := node()
	if err := c.SuperviseWith(bg, SuperviseOptions{ReindexOptions: &ReindexOptions{Force: true}}, "churn"); err != nil {
		t.Fatal(err)
	}
	if node() == before {
		t.Fatal("a forced pass did not rebuild job_common_i11")
	}

	fillAndDrain(t, c, "churn", 10000)
	bloated := indexSize(t, c, "job_common_i11")
	if err := c.SuperviseWith(bg, SuperviseOptions{Reindex: Ptr(false)}); err != nil {
		t.Fatal(err)
	}
	if got := indexSize(t, c, "job_common_i11"); got != bloated {
		t.Fatalf("a check-only pass changed job_common_i11 from %d to %d bytes", bloated, got)
	}
	ws := rec.warningsOf(WarningIndexBloat)
	if len(ws) == 0 {
		t.Fatal("no WarningIndexBloat from a check-only pass")
	}
	if !strings.Contains(ws[0].Message, "automatic reindexing is disabled") || ws[0].Data["table"] != "job_common" {
		t.Fatalf("warning = %+v", ws[0])
	}
	if err := c.Supervise(bg); err != nil {
		t.Fatal(err)
	}
	if got := indexSize(t, c, "job_common_i11"); got >= 64*1024 {
		t.Fatalf("the configured rebuild left job_common_i11 at %d bytes", got)
	}
}
