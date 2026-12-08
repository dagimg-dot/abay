package plans

// Statements of the warning table, ported from pg-boss 12.41.0 src/plans.ts (insertWarning,
// getWarnings, warningExists, deleteOldWarnings; plans.ts:2091-2134). getWarningsCount is not
// ported: no public pg-boss method runs it.
//
// pg-boss interpolates the retention days. DeleteOldWarnings binds them as a parameter.

// MaxWarningRetentionDays bounds the warning retention (POLICY.MAX_RETENTION_DAYS, attorney.ts:10,
// 598-604). It is also the default.
const MaxWarningRetentionDays = 365

// InsertWarning writes one warning (insertWarning, plans.ts:2091-2096). $1 is the type, $2 the
// message, $3 the data as JSON text. created_on is job_now(), so a test clock moves it too.
func InsertWarning(s string) string {
	return `
    INSERT INTO ` + q(s, "warning") + ` (type, message, data, created_on)
    VALUES ($1, $2, $3::text::jsonb, ` + q(s, "job_now()") + `)
  `
}

// GetWarnings reads warnings newest first, in (created_on, id) descending order (getWarnings,
// plans.ts:2098-2115). $1 is the type or NULL for every type, $2 the limit. With after, $3 is the
// id of the previous page's last row, whose created_on is read back from its row, and the page
// continues below that row. An after whose row is gone compares with NULL and returns nothing.
func GetWarnings(s string, after bool) string {
	cursor := ""
	if after {
		cursor = `AND (w.created_on, w.id) < ((SELECT created_on FROM ` + q(s, "warning") + ` WHERE id = $3::uuid), $3::uuid)`
	}
	// The ORDER BY names w.id, the uuid column, not the id::text output column.
	return `
    SELECT
      w.id::text AS id,
      w.type,
      w.message,
      w.data::text,
      w.created_on
    FROM ` + q(s, "warning") + ` w
    WHERE ($1::text IS NULL OR w.type = $1::text)
    ` + cursor + `
    ORDER BY w.created_on DESC, w.id DESC
    LIMIT $2::int
  `
}

// WarningExists returns a row when warning $1 has a row (warningExists, plans.ts:2117-2119).
// GetWarnings runs it after an empty page read after an id, to tell the end of the list from an id
// that was deleted since.
func WarningExists(s string) string {
	return `SELECT 1 FROM ` + q(s, "warning") + ` WHERE id = $1::uuid`
}

// DeleteOldWarnings deletes the warnings created more than $1 days before job_now()
// (deleteOldWarnings, plans.ts:2129-2134). The supervise pass runs it with the retention.
func DeleteOldWarnings(s string) string {
	return `
    DELETE FROM ` + q(s, "warning") + `
    WHERE created_on < ` + q(s, "job_now()") + ` - $1::int * interval '1 day'
  `
}
