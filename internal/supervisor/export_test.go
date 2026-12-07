package supervisor

import "context"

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
)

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
