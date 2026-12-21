package resolver

import "context"

// Operation names for tests that inject failures or delays by operation.
const (
	OpClaim      = opClaim
	OpReadQueues = opReadQueues
	OpResolve    = opResolve
)

// TimerRunning reports whether the interval timer still counts a pass as in flight. It skips an
// attempt that comes due before then, so a test waits for it before moving the clock on.
func TimerRunning(r *Resolver) bool { return r.timer.Running() }

// SetBeforeStatement installs a hook that runs before every statement of a pass. A non-nil error
// replaces the statement's own result. Set it before Start or the first Resolve.
func SetBeforeStatement(r *Resolver, fn func(ctx context.Context, op string) error) {
	r.beforeStatement = fn
}
