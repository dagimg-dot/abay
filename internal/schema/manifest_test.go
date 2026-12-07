package schema

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dagimg-dot/abay/internal/testdb"
)

// manifest is abay's schema manifest (testdata/schema.json). It began as pg-boss's src/schema.json,
// which pg-boss generates by installing the schema and reading the catalog back with the queries
// reproduced below, and is abay's own from schema version 1: every schema change, including a
// change to the SQL API functions, edits it in the same change.
type manifest struct {
	Version     int          `json:"version"`
	SchemaToken string       `json:"schemaToken"`
	Partitioned manifestPart `json:"partitioned"`
}

type manifestPart struct {
	Tables      []string             `json:"tables"`
	Columns     []manifestColumn     `json:"columns"`
	Constraints []manifestConstraint `json:"constraints"`
	Indexes     []manifestIndex      `json:"indexes"`
	Functions   []manifestFunction   `json:"functions"`
	Enum        []string             `json:"enum"`
}

type manifestColumn struct {
	Table   string  `json:"table"`
	Column  string  `json:"column"`
	Type    string  `json:"type"`
	NotNull bool    `json:"notNull"`
	Default *string `json:"default"`
}

type manifestConstraint struct {
	Table string `json:"table"`
	Def   string `json:"def"`
}

type manifestIndex struct {
	Name  string `json:"name"`
	Table string `json:"table"`
	Valid bool   `json:"valid"`
	Def   string `json:"def"`
}

type manifestFunction struct {
	Name string `json:"name"`
	Def  string `json:"def"`
}

func loadManifest(t *testing.T) manifest {
	t.Helper()
	b, err := os.ReadFile("testdata/schema.json")
	if err != nil {
		t.Fatal(err)
	}
	var m manifest
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	return m
}

// The queue_stats range partitions are named per day, so pg-boss leaves them out of the manifest.
var dynamicPartition = regexp.MustCompile(`^queue_stats_\d+$`)

// introspect reads the live catalog with the queries pg-boss's scripts/gen-manifest.ts uses
// (drifter.getSchemaColumns, getSchemaConstraints, getSchemaIndexes, getSchemaFunctions and
// getEnumDefinition), filtered and templated the same way, so the strings compare exactly.
func introspect(t *testing.T, ctx context.Context, pool *pgxpool.Pool, schema string) manifestPart {
	t.Helper()
	resolved := Resolve(schema)
	template := func(s string) string { return strings.ReplaceAll(s, resolved, "{{schema}}") }
	var part manifestPart

	query := func(sql string, scan func(pgx.Rows) error) {
		t.Helper()
		rows, err := pool.Query(ctx, sql, resolved)
		if err != nil {
			t.Fatalf("introspect: %v", err)
		}
		defer rows.Close()
		for rows.Next() {
			if err := scan(rows); err != nil {
				t.Fatalf("introspect scan: %v", err)
			}
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("introspect rows: %v", err)
		}
	}

	query(`
    SELECT c.relname AS "table", a.attname AS "column",
           format_type(a.atttypid, a.atttypmod) AS "type",
           a.attnotnull AS "notNull",
           pg_get_expr(ad.adbin, ad.adrelid) AS "default"
    FROM pg_attribute a
    JOIN pg_class c ON c.oid = a.attrelid
    JOIN pg_namespace n ON n.oid = c.relnamespace
    LEFT JOIN pg_attrdef ad ON ad.adrelid = a.attrelid AND ad.adnum = a.attnum
    WHERE n.nspname = $1
      AND a.attnum > 0 AND NOT a.attisdropped AND c.relkind IN ('r', 'p')
  `, func(r pgx.Rows) error {
		var c manifestColumn
		if err := r.Scan(&c.Table, &c.Column, &c.Type, &c.NotNull, &c.Default); err != nil {
			return err
		}
		if dynamicPartition.MatchString(c.Table) {
			return nil
		}
		c.Type = template(c.Type)
		if c.Default != nil {
			d := template(*c.Default)
			c.Default = &d
		}
		part.Columns = append(part.Columns, c)
		return nil
	})

	query(`
    SELECT rel.relname AS "table", pg_get_constraintdef(con.oid) AS def
    FROM pg_constraint con
    JOIN pg_class rel ON rel.oid = con.conrelid
    JOIN pg_namespace n ON n.oid = rel.relnamespace
    WHERE n.nspname = $1 AND con.contype <> 'n'
  `, func(r pgx.Rows) error {
		var c manifestConstraint
		if err := r.Scan(&c.Table, &c.Def); err != nil {
			return err
		}
		if !dynamicPartition.MatchString(c.Table) {
			c.Def = template(c.Def)
			part.Constraints = append(part.Constraints, c)
		}
		return nil
	})

	query(`
    SELECT c.relname AS name, t.relname AS "table", i.indisvalid AS valid, pg_get_indexdef(i.indexrelid) AS def,
           EXISTS (SELECT 1 FROM pg_constraint con WHERE con.conindid = i.indexrelid) AS "constraintBacked"
    FROM pg_index i
    JOIN pg_class c ON c.oid = i.indexrelid
    JOIN pg_class t ON t.oid = i.indrelid
    JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname = $1
  `, func(r pgx.Rows) error {
		var ix manifestIndex
		var backed bool
		if err := r.Scan(&ix.Name, &ix.Table, &ix.Valid, &ix.Def, &backed); err != nil {
			return err
		}
		if !backed && !dynamicPartition.MatchString(ix.Table) {
			ix.Def = template(ix.Def)
			part.Indexes = append(part.Indexes, ix)
		}
		return nil
	})

	query(`
    SELECT p.proname AS name, pg_get_functiondef(p.oid) AS def
    FROM pg_proc p
    JOIN pg_namespace n ON n.oid = p.pronamespace
    WHERE n.nspname = $1
  `, func(r pgx.Rows) error {
		var f manifestFunction
		if err := r.Scan(&f.Name, &f.Def); err != nil {
			return err
		}
		f.Def = template(f.Def)
		part.Functions = append(part.Functions, f)
		return nil
	})

	query(`
    SELECT e.enumlabel AS label
    FROM pg_enum e
    JOIN pg_type t ON t.oid = e.enumtypid
    JOIN pg_namespace n ON n.oid = t.typnamespace
    WHERE n.nspname = $1 AND t.typname = 'job_state'
    ORDER BY e.enumsortorder
  `, func(r pgx.Rows) error {
		var label string
		if err := r.Scan(&label); err != nil {
			return err
		}
		part.Enum = append(part.Enum, label)
		return nil
	})

	seen := map[string]bool{}
	for _, c := range part.Columns {
		if !seen[c.Table] {
			seen[c.Table] = true
			part.Tables = append(part.Tables, c.Table)
		}
	}
	return part
}

// compareSets reports every key present on one side only, and every key whose value differs.
func compareSets(t *testing.T, what string, want, got map[string]string) {
	t.Helper()
	keys := map[string]bool{}
	for k := range want {
		keys[k] = true
	}
	for k := range got {
		keys[k] = true
	}
	sorted := make([]string, 0, len(keys))
	for k := range keys {
		sorted = append(sorted, k)
	}
	sort.Strings(sorted)
	for _, k := range sorted {
		w, inWant := want[k]
		g, inGot := got[k]
		switch {
		case !inGot:
			t.Errorf("%s %s: missing from the live schema; manifest has:\n%s", what, k, w)
		case !inWant:
			t.Errorf("%s %s: not in the manifest; live schema has:\n%s", what, k, g)
		case w != g:
			t.Errorf("%s %s differs\nmanifest: %q\nlive:     %q", what, k, w, g)
		}
	}
}

// TestInstallMatchesManifest is the proof that Install creates schema Version as the manifest
// records it: the live catalog after Install must equal the manifest's partitioned section, string
// for string, function bodies included (send and send_batch among them, so a change to the insert
// builder they embed shows up here).
func TestInstallMatchesManifest(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	pool := testdb.Pool(t, 4)
	schema := testdb.Schema(t)

	m := loadManifest(t)
	if m.Version != Version {
		t.Fatalf("manifest is for schema version %d, abay installs %d", m.Version, Version)
	}

	installed, err := Install(ctx, pool, schema, true)
	if err != nil {
		t.Fatalf("install: %v", err)
	}
	if !installed {
		t.Fatal("Install reported no install on an empty schema")
	}

	live := introspect(t, ctx, pool, schema)
	want := m.Partitioned
	if len(want.Columns) == 0 || len(want.Indexes) == 0 || len(want.Functions) == 0 {
		t.Fatal("manifest has an empty section; the comparison would prove nothing")
	}
	if len(live.Columns) != len(want.Columns) || len(live.Indexes) != len(want.Indexes) || len(live.Functions) != len(want.Functions) {
		t.Errorf("object counts: columns %d/%d, indexes %d/%d, functions %d/%d (live/manifest)",
			len(live.Columns), len(want.Columns), len(live.Indexes), len(want.Indexes), len(live.Functions), len(want.Functions))
	}

	wantTables, gotTables := slices.Clone(want.Tables), slices.Clone(live.Tables)
	sort.Strings(wantTables)
	sort.Strings(gotTables)
	if !slices.Equal(wantTables, gotTables) {
		t.Errorf("tables differ\nmanifest: %v\nlive:     %v", wantTables, gotTables)
	}

	colKey := func(c manifestColumn) string { return c.Table + "." + c.Column }
	colVal := func(c manifestColumn) string {
		d := "<null>"
		if c.Default != nil {
			d = *c.Default
		}
		return fmt.Sprintf("type=%s notNull=%v default=%s", c.Type, c.NotNull, d)
	}
	wantCols, gotCols := map[string]string{}, map[string]string{}
	for _, c := range want.Columns {
		wantCols[colKey(c)] = colVal(c)
	}
	for _, c := range live.Columns {
		gotCols[colKey(c)] = colVal(c)
	}
	compareSets(t, "column", wantCols, gotCols)

	// Constraints have no name in the manifest, so they compare as a multiset per table.
	conKey := func(c manifestConstraint) string { return c.Table + ": " + c.Def }
	wantCons, gotCons := map[string]string{}, map[string]string{}
	for _, c := range want.Constraints {
		wantCons[conKey(c)] = conKey(c)
	}
	for _, c := range live.Constraints {
		gotCons[conKey(c)] = conKey(c)
	}
	if len(want.Constraints) != len(live.Constraints) {
		t.Errorf("constraint count: manifest %d, live %d", len(want.Constraints), len(live.Constraints))
	}
	compareSets(t, "constraint", wantCons, gotCons)

	ixVal := func(ix manifestIndex) string {
		return fmt.Sprintf("table=%s valid=%v def=%s", ix.Table, ix.Valid, ix.Def)
	}
	wantIx, gotIx := map[string]string{}, map[string]string{}
	for _, ix := range want.Indexes {
		wantIx[ix.Name] = ixVal(ix)
	}
	for _, ix := range live.Indexes {
		gotIx[ix.Name] = ixVal(ix)
	}
	compareSets(t, "index", wantIx, gotIx)

	wantFn, gotFn := map[string]string{}, map[string]string{}
	for _, f := range want.Functions {
		wantFn[f.Name] = f.Def
	}
	for _, f := range live.Functions {
		gotFn[f.Name] = f.Def
	}
	compareSets(t, "function", wantFn, gotFn)

	if !slices.Equal(want.Enum, live.Enum) {
		t.Errorf("enum job_state differs\nmanifest: %v\nlive:     %v", want.Enum, live.Enum)
	}

	var version int
	if err := pool.QueryRow(ctx, `SELECT version FROM `+schema+`.version`).Scan(&version); err != nil || version != Version {
		t.Errorf("version row: got %d, %v; want %d", version, err, Version)
	}

	// Today's and tomorrow's queue_stats partitions exist after the install.
	var parts int
	if err := pool.QueryRow(ctx, `
    SELECT count(*) FROM pg_inherits i
    JOIN pg_class c ON c.oid = i.inhrelid
    WHERE i.inhparent = to_regclass($1)`, schema+".queue_stats").Scan(&parts); err != nil || parts != 2 {
		t.Errorf("queue_stats partitions: got %d, %v; want 2", parts, err)
	}
}
