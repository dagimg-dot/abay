package claimtimer

// SetReturnHook makes the loop call f each time it has taken a callback's return and armed what
// follows it. Set it before Start.
func SetReturnHook(t *Timer, f func()) { t.returned = f }
