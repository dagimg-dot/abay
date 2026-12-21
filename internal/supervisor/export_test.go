package supervisor

import (
	"context"

	"github.com/dagimg-dot/abay/internal/plans"
)

// Operation names for tests that inject failures by operation.
const (
	OpReadQueues      = opReadQueues
	OpMonitorClaim    = opMonitorClaim
	OpExpireTimeout   = opExpireTimeout
	OpExpireHeartbeat = opExpireHeartbeat
	OpMaintainClaim   = opMaintainClaim
	OpRetention       = opRetention
	OpRetainedCount   = opRetainedCount
	OpDependencies    = opDependencies
	OpReleaseMaintain = opReleaseMaintain
	OpReduceRetained  = opReduceRetained
	OpCacheStats      = opCacheStats
	OpMonitorBackoff  = opMonitorBackoff
	OpJobTableGarbage = opJobTableGarbage
	OpXminHorizon     = opXminHorizon
	OpEnsurePartition = opEnsurePartition
	OpInsertStats     = opInsertStats
	OpTrueUpStats     = opTrueUpStats
	OpStatsRetention  = opStatsRetention
	OpDeleteInstances = opDeleteInstances
	OpTrimInstances   = opTrimInstances

	OpReindexClaim     = opReindexClaim
	OpIndexBloat       = opIndexBloat
	OpJobIndexes       = opJobIndexes
	OpReindexLeftovers = opReindexLeftovers
	OpDropLeftover     = opDropLeftover
	OpReindex          = opReindex
)

// TimerRunning reports whether the timer still counts a background pass as in flight. It skips an
// attempt that comes due before then, so a test waits for it before moving the clock on.
func TimerRunning(s *Supervisor) bool { return s.timer.Running() }

// SetBeforeStatement installs a hook that runs before every statement or batch transaction of a
// pass. A non-nil error replaces the statement's own result. Set it before the first pass.
func SetBeforeStatement(s *Supervisor, fn func(ctx context.Context, op, table string, queues []string) error) {
	s.beforeStatement = fn
}

// SetAfterAnchor installs a hook that runs where the pass's tail begins, right after the background
// pass anchors its timer.
func SetAfterAnchor(s *Supervisor, fn func(ctx context.Context)) { s.afterAnchor = fn }

// WarnAlways makes every successful statement emit WarningSlowQuery (pg-boss's
// __test__warn_slow_query).
func WarnAlways(s *Supervisor) { s.warnAlways = true }

// SetMonitorStatsSeconds makes every pass report seconds as the time its stats aggregates pinned
// the horizon (pg-boss's __test__monitor_stats_seconds). Set it before the first pass.
func SetMonitorStatsSeconds(s *Supervisor, seconds float64) { s.monitorStatsSeconds = &seconds }

// SetBeforeXmin installs a hook that runs before each horizon read with the sources it reads. A
// non-nil error fails that read. Set it before the first pass.
func SetBeforeXmin(s *Supervisor, fn func(sources []plans.XminSource) error) { s.beforeXmin = fn }

// SetAfterCacheStats installs a hook that runs after each stats aggregate that succeeded, with the
// queues it wrote counts for (none when it lost the try-lock). Set it before the first pass.
func SetAfterCacheStats(s *Supervisor, fn func(written []string)) { s.afterCacheStats = fn }

// SetExecDDL replaces how the reindex step runs its DDL (the drops of leftover stubs and the
// REINDEX statements). The hook runs after the SetBeforeStatement hook. Set it before the first pass.
func SetExecDDL(s *Supervisor, fn func(ctx context.Context, sql string) error) { s.execDDL = fn }

// DescribeXminHolder exposes describeXminHolder for a backend holder with this application_name,
// seen from a connection named self, and whether the warning would mark it as abay's own.
func DescribeXminHolder(app, self string) (string, bool) {
	row := xminRow{holder: map[string]any{"applicationName": app, "pid": int64(7), "xactSeconds": int64(3)}, self: self}
	return describeXminHolder(plans.XminBackends, row), isAbayHolder(app, self)
}
