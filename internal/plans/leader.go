package plans

// ClaimLeader claims or renews the lease of a Client.Leader name (abay addition, DESIGN D8) in one
// statement. $1 is the name, $2 the holder's uuid, $3 the lease's time to live in milliseconds
// (bound, never interpolated).
//
// The row is inserted when there is none, and taken over when it is already this holder's (a
// renewal) or its lease has run out by job_now(). Otherwise it is left alone. Every timestamp comes
// from job_now().
//
// It always returns one row: "held" says whether this holder holds the lease now, "expiresOn" when
// the lease runs out (this holder's new expiry, or the other holder's as this statement's snapshot
// saw it; NULL when that row was committed after the snapshot), and "remainingMs" the milliseconds
// from job_now() to expiresOn, so a caller can time its next attempt without comparing clocks.
func ClaimLeader(s string) string {
	now := q(s, "job_now()")
	l := q(s, "leader")
	return `
    WITH claim AS (
      INSERT INTO ` + l + ` AS l (name, holder, expires_on)
      VALUES ($1, $2::uuid, ` + now + ` + $3::float8 * interval '1 millisecond')
      ON CONFLICT (name) DO UPDATE SET
        holder = EXCLUDED.holder,
        expires_on = EXCLUDED.expires_on
      WHERE l.holder = EXCLUDED.holder
        OR l.expires_on <= ` + now + `
      RETURNING l.expires_on
    ), lease AS (
      SELECT COALESCE(
        (SELECT expires_on FROM claim),
        (SELECT expires_on FROM ` + l + ` WHERE name = $1)
      ) AS expires_on
    )
    SELECT EXISTS (SELECT 1 FROM claim) AS held,
      lease.expires_on AS "expiresOn",
      (EXTRACT(EPOCH FROM (lease.expires_on - ` + now + `)) * 1000)::float8 AS "remainingMs"
    FROM lease
  `
}

// ReleaseLeader gives up a lease: it deletes the row of name $1 only while holder $2 holds it, so a
// holder whose lease was taken over cannot delete the new holder's row.
func ReleaseLeader(s string) string {
	return `DELETE FROM ` + q(s, "leader") + ` WHERE name = $1 AND holder = $2::uuid`
}
