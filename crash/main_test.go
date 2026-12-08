// Package crash crashes, restarts, pauses and kills the PostgreSQL server and the client processes
// under running abay clients, and checks that every job still ends as its options say and that
// every client recovers by itself.
//
// The tests are opt-in: they skip unless ABAY_CRASH=1, because they drive Docker. Each test starts
// its own PostgreSQL container (names starting abay_crash_, ports 127.0.0.1:5520-5529, images
// postgres:18.7-alpine and postgres:13-alpine, both expected to be pulled already) and removes it,
// and any volume it made, when it ends, failed or not. TestMain also removes leftovers of an earlier
// run that was killed. Every docker command names an abay_crash_ object; none acts on all
// containers.
//
// The scenarios (docs/DESIGN.md, "Crash tests", describes them and their checks):
//   - TestBackendCrash: kill -9 of one backend, so the postmaster ends every connection and runs
//     crash recovery, timed to land inside a fetch, a complete, a fail, a supervise pass, a send in
//     a caller's transaction, a flow release, a schedule claim and a leader renewal.
//   - TestServerRestart: the server stopped and started again, by fast and immediate shutdown, and
//     once for longer than the jobs' expiry and the clients' retry backoff.
//   - TestServerPause: docker pause for longer than job expiry, heartbeat timeout and lease TTL.
//   - TestClientKill: a client in a child process killed with SIGKILL while it holds jobs, an open
//     transaction, the scheduler's claim and a Leader lease.
//
// Run with -v to see what each scenario did and its final accounting. With -count, each run starts
// fresh containers.
package crash

import (
	"fmt"
	"os"
	"testing"
)

// envCrash enables the tests.
const envCrash = "ABAY_CRASH"

// envChild marks a child process of TestClientKill; it holds the child's role.
const envChild = "ABAY_CRASH_CHILD"

func TestMain(m *testing.M) {
	// A child process (TestClientKill) is the same binary: it must not touch containers.
	if os.Getenv(envCrash) != "" && os.Getenv(envChild) == "" {
		if err := sweep(); err != nil {
			fmt.Fprintln(os.Stderr, "crash: removing leftovers:", err)
		}
		code := m.Run()
		if err := sweep(); err != nil {
			fmt.Fprintln(os.Stderr, "crash: removing leftovers:", err)
			if code == 0 {
				code = 1
			}
		}
		os.Exit(code)
	}
	os.Exit(m.Run())
}

// requireCrash skips the test unless ABAY_CRASH is set.
func requireCrash(t *testing.T) {
	t.Helper()
	if os.Getenv(envCrash) == "" {
		t.Skipf("crash tests drive Docker; set %s=1 to run them", envCrash)
	}
	if os.Getenv(envChild) != "" {
		t.Skip("child process")
	}
}
