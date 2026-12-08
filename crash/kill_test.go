package crash

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// The killer crashes the server at a chosen point of a chosen statement. It finds the backend in
// pg_stat_activity and kills it with SIGKILL from inside the container, through COPY ... TO PROGRAM
// on a superuser connection: the postmaster then ends every other connection and runs crash
// recovery, while the container and its data stay. A statement only takes milliseconds, so the
// killer first makes it wait where the crash should land:
//
//   - In the middle of a statement: the killer holds the statement's table in EXCLUSIVE mode, which
//     blocks writes and FOR UPDATE but not plain reads, and kills the backend once it waits for that
//     lock (wait_event_type Lock). Nothing of the statement has committed.
//   - After the commit is durable but before the client hears of it: the killer names a standby
//     that does not exist in synchronous_standby_names. A session with synchronous_commit on then
//     writes and flushes its commit record and waits for the standby (wait_event SyncRep), unseen
//     by others, and the crash recovery replays the commit. Every session but the one under test
//     runs with synchronous_commit local, which this does not hold.
//   - Idle in a transaction: the killer kills a known pid.

// target says which backend to kill and where.
type target struct {
	// app is a LIKE pattern on the backend's application_name, and pattern one on its current
	// query.
	app, pattern string
	// active takes only a backend that is running a statement.
	active bool
	// wait is what the backend must be waiting for: "Lock" (a wait_event_type) behind lock, or
	// "SyncRep" (a wait_event) behind the trap. "" takes it in any state.
	wait string
	// lock is a table, schema-qualified, held in EXCLUSIVE mode until the kill.
	lock string
	// lockSQL, with lockArgs, takes some other lock instead, such as FOR UPDATE on one row. It
	// runs in the holder's transaction.
	lockSQL  string
	lockArgs []any
	// trap holds the commits of sessions with synchronous_commit on until the kill.
	trap bool
	// pid, when set, is the backend to kill; app and pattern are not used.
	pid int
}

// crashed is what one crash did.
type crashed struct {
	label string
	pid   int
	query string
	// killed is when the kill was sent, back when a new connection ran a query again.
	killed, back time.Time
}

func (c crashed) down() time.Duration { return c.back.Sub(c.killed) }

// trapStandby is the standby name the trap waits for. No such standby exists.
const trapStandby = "abay_crash_nobody"

// adminURL is the killer's own connection: it never waits for the trap.
func (p *pg) adminURL() string {
	return p.url("synchronous_commit=local", "connect_timeout=5", "application_name=crash-killer")
}

// connect opens one of the killer's connections, trying again until ctx ends: on a loaded host a
// connection can miss its connect_timeout.
func (p *pg) connect(ctx context.Context) (*pgx.Conn, error) {
	for {
		conn, err := pgx.Connect(ctx, p.adminURL())
		if err == nil || ctx.Err() != nil {
			return conn, err
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// setTrap turns the commit trap on or off for the whole server.
func (p *pg) setTrap(ctx context.Context, on bool) error {
	conn, err := p.connect(ctx)
	if err != nil {
		return err
	}
	defer conn.Close(context.WithoutCancel(ctx))
	sql := "ALTER SYSTEM RESET synchronous_standby_names"
	if on {
		sql = "ALTER SYSTEM SET synchronous_standby_names = '" + trapStandby + "'"
	}
	if _, err := conn.Exec(ctx, sql); err != nil {
		return err
	}
	_, err = conn.Exec(ctx, "SELECT pg_reload_conf()")
	return err
}

// crash sets up the wait tg describes, calls arm to provoke the statement, kills the backend once it
// waits there, and returns when the server accepts connections again. It fails when the backend
// never shows up within eventually.
func (p *pg) crash(label string, tg target, arm func()) (crashed, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*eventually)
	defer cancel()
	c := crashed{label: label}
	if tg.trap {
		if err := p.setTrap(ctx, true); err != nil {
			return c, fmt.Errorf("trap: %w", err)
		}
	}
	// After the crash the trap is still set: the postmaster keeps its settings across crash
	// recovery. It is reset on a new connection, and on every way out.
	defer func() {
		if tg.trap {
			rctx, rcancel := context.WithTimeout(context.Background(), eventually)
			defer rcancel()
			if err := p.setTrap(rctx, false); err != nil {
				p.t.Errorf("%s: reset the commit trap: %v", label, err)
			}
		}
	}()
	var holder *pgx.Conn
	if tg.lock != "" {
		tg.lockSQL, tg.lockArgs = "LOCK TABLE "+tg.lock+" IN EXCLUSIVE MODE", nil
	}
	if tg.lockSQL != "" {
		var err error
		holder, err = p.connect(ctx)
		if err != nil {
			return c, err
		}
		defer holder.Close(context.Background())
		if _, err := holder.Exec(ctx, "BEGIN"); err != nil {
			return c, err
		}
		if _, err := holder.Exec(ctx, tg.lockSQL, tg.lockArgs...); err != nil {
			return c, fmt.Errorf("%s: %w", tg.lockSQL, err)
		}
	}
	poll, err := p.connect(ctx)
	if err != nil {
		return c, err
	}
	defer poll.Close(context.Background())
	if arm != nil {
		arm()
	}
	deadline := time.Now().Add(eventually)
	for {
		var err error
		if tg.pid != 0 {
			c.pid = tg.pid
			err = poll.QueryRow(ctx, `SELECT pid, query FROM pg_stat_activity WHERE pid = $1`, tg.pid).Scan(&c.pid, &c.query)
		} else {
			err = poll.QueryRow(ctx, `
				SELECT pid, query FROM pg_stat_activity
				WHERE pid <> pg_backend_pid() AND application_name LIKE $1 AND query LIKE $2
				  AND ($3 = '' OR wait_event_type = $3 OR wait_event = $3)
				  AND (NOT $4 OR state = 'active')
				ORDER BY random() LIMIT 1`, tg.app, tg.pattern, tg.wait, tg.active).Scan(&c.pid, &c.query)
		}
		if err == nil {
			break
		}
		if err != pgx.ErrNoRows {
			return c, fmt.Errorf("find backend: %w", err)
		}
		if time.Now().After(deadline) {
			return c, fmt.Errorf("no backend of %s running %q waiting for %q within %s", tg.app, tg.pattern, tg.wait, eventually)
		}
		time.Sleep(2 * time.Millisecond)
	}
	c.killed = time.Now()
	// The kill takes the connection running it down with every other, so its error says nothing.
	_, _ = poll.Exec(ctx, "COPY (SELECT 1) TO PROGRAM 'kill -9 "+itoa(c.pid)+"'")
	// The crash ends every session: wait until the killer's own does.
	for {
		if _, err := poll.Exec(ctx, "SELECT 1"); err != nil {
			break
		}
		if time.Now().After(deadline) {
			return c, fmt.Errorf("the server did not crash after kill -9 of %d", c.pid)
		}
		time.Sleep(2 * time.Millisecond)
	}
	if _, err := p.waitReady(time.Now().Add(eventually)); err != nil {
		return c, err
	}
	c.back = time.Now()
	return c, nil
}
