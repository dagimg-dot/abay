package plans

// NextDueDelay reads how long until the earliest queued job of queue $1 in table becomes due: the
// smallest start_after still in the future, minus job_now(), in milliseconds as float8 ("delayMs").
// It returns NULL when no queued job of the queue is deferred.
//
// abay's addition for pg-boss #969 (accepted upstream, not built there): a worker whose fetch came
// back short arms one timer from this value, so a deferred job is fetched when it becomes due
// instead of at the next poll. The predicate repeats the fetch's (name = $1, state < 'active', NOT
// blocked), so the partial index job_i11 that serves the fetch serves this read too; start_after is
// its last column, so the minimum is found without touching the heap for each row. Blocked flow
// children and paused queues are not special-cased: a timer that fires for a job the fetch then
// skips only costs one empty fetch.
func NextDueDelay(s, table string) string {
	now := q(s, "job_now()")
	return `
      SELECT (date_part('epoch', min(start_after) - ` + now + `) * 1000)::float8 AS "delayMs"
      FROM ` + q(s, table) + `
      WHERE name = $1
        AND state < '` + StateActive + `'
        AND NOT blocked
        AND start_after > ` + now
}
