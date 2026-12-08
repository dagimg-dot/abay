package resolver

import "context"

// Operation names for tests that inject failures or delays by operation.
const (
	OpClaim      = opClaim
	OpReadQueues = opReadQueues
	OpResolve    = opResolve
)

// SetBeforeStatement installs a hook that runs before every statement of a pass. A non-nil error
// replaces the statement's own result. Set it before Start or the first Resolve.
func SetBeforeStatement(r *Resolver, fn func(ctx context.Context, op string) error) {
	r.beforeStatement = fn
}
