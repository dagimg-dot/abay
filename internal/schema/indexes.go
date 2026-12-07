package schema

import (
	"context"
	"sort"
	"strconv"

	"github.com/jackc/pgx/v5"

	"github.com/dagimg-dot/abay/internal/pgdb"
)

// Index numbers N of the job table indexes <table>_iN that schema Version builds. Every job table gets
// the base set; job_common gets every policy's indexes and a queue's own table only its policy's.
var (
	baseJobIndexes   = []int{4, 7, 9, 11, 12, 13, 14, 15, 16, 17}
	policyJobIndexes = map[string][]int{
		"short":           {1},
		"singleton":       {2},
		"stately":         {3},
		"exclusive":       {6},
		"key_strict_fifo": {8, 10},
	}
)

// CommonJobTable is the shared default partition of the job table.
const CommonJobTable = "job_common"

// ExpectedJobIndexes returns the names of the indexes schema Version builds on a job table: its primary
// key and its <table>_iN indexes. For job_common policy is ignored and every policy's indexes are
// expected; for a queue's own table only policy's are.
func ExpectedJobIndexes(table, policy string) []string {
	nums := append([]int(nil), baseJobIndexes...)
	if table == CommonJobTable {
		for _, p := range policyJobIndexes {
			nums = append(nums, p...)
		}
	} else {
		nums = append(nums, policyJobIndexes[policy]...)
	}
	sort.Ints(nums)
	names := []string{table + "_pkey"}
	for _, n := range nums {
		names = append(names, table+"_i"+strconv.Itoa(n))
	}
	return names
}

// IndexProblem is an expected job table index that is missing or not valid.
type IndexProblem struct {
	Table string
	Index string
	// Invalid is true when the index exists with indisvalid = false: a concurrent build that is
	// still running or that failed. False means the index does not exist.
	Invalid bool
}

// CheckJobIndexes compares the indexes on the given job tables with ExpectedJobIndexes. tables
// maps each table name to its queue's policy (ignored for job_common). A table that does not exist
// is skipped: the queue was deleted since the caller listed it. Extra indexes are not reported.
func CheckJobIndexes(ctx context.Context, db pgdb.DB, schema string, tables map[string]string) ([]IndexProblem, error) {
	names := make([]string, 0, len(tables))
	for t := range tables {
		names = append(names, t)
	}
	sort.Strings(names)
	rows, err := db.Query(ctx, `
    SELECT c.relname, i.relname, x.indisvalid
    FROM pg_class c
    JOIN pg_namespace n ON n.oid = c.relnamespace
    LEFT JOIN pg_index x ON x.indrelid = c.oid
    LEFT JOIN pg_class i ON i.oid = x.indexrelid
    WHERE n.nspname = $1 AND c.relname = ANY($2::text[]) AND c.relkind = 'r'`, Resolve(schema), names)
	if err != nil {
		return nil, err
	}
	have := map[string]map[string]bool{}
	var table string
	var index *string
	var valid *bool
	_, err = pgx.ForEachRow(rows, []any{&table, &index, &valid}, func() error {
		if have[table] == nil {
			have[table] = map[string]bool{}
		}
		if index != nil {
			have[table][*index] = valid != nil && *valid
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	var problems []IndexProblem
	for _, t := range names {
		idx, ok := have[t]
		if !ok {
			continue
		}
		for _, want := range ExpectedJobIndexes(t, tables[t]) {
			v, exists := idx[want]
			switch {
			case !exists:
				problems = append(problems, IndexProblem{Table: t, Index: want})
			case !v:
				problems = append(problems, IndexProblem{Table: t, Index: want, Invalid: true})
			}
		}
	}
	return problems, nil
}
