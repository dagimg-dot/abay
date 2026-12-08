//go:build !(linux || darwin || freebsd)

package abay

import "time"

// processCPUTime reports no CPU time where abay does not read getrusage.
func processCPUTime() (time.Duration, bool) { return 0, false }
