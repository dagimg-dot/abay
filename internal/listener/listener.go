// Package listener keeps one dedicated PostgreSQL connection LISTENing on a schema's abay
// notification channel and reports the queue name carried by each NOTIFY, that schedules changed,
// or that a flow parent of a queue completed.
//
// A notification is only a latency hint: it lets a worker fetch before its polling interval ends.
// Polling stays the source of correctness, so the listener never fails its caller. When it cannot
// connect it reports a warning and retries with backoff in the background, and after every
// successful subscribe it calls OnReconnect so the caller can wake all workers to cover
// notifications sent while it was not listening.
//
// Liveness follows pg-boss: TCP keepalive on the connection, a periodic same-session check that
// the channel is still in pg_listening_channels(), and a reconnect with backoff from 1 second
// doubling to 30 seconds when the check fails, times out, or the connection drops.
package listener

import (
	"context"
	"errors"
	"fmt"
	"net"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/dagimg-dot/abay/internal/schema"
)

// Defaults for the zero values of Config's timing fields, the same as pg-boss's.
const (
	// DefaultHeartbeatInterval is how often the listener checks that its channel is still registered.
	DefaultHeartbeatInterval = 10 * time.Second
	// DefaultHeartbeatTimeout bounds each heartbeat query.
	DefaultHeartbeatTimeout = 5 * time.Second
	// DefaultKeepAlive is the TCP keepalive idle time before the first probe on the connection.
	DefaultKeepAlive = 10 * time.Second
)

const (
	// defaultSetupTimeout bounds connecting, resolving the channel and LISTEN, so an unreachable
	// host that swallows packets cannot hold an attempt open for the OS's connect timeout.
	defaultSetupTimeout = 30 * time.Second
	// defaultCloseTimeout bounds the Terminate message sent when a connection is dropped.
	defaultCloseTimeout = 2 * time.Second
)

// Warning messages passed to OnWarning.
const (
	// MsgStartFailed is reported once per Start when the listener cannot subscribe.
	MsgStartFailed = "Failed to start LISTEN/NOTIFY listener. Polling until a retry establishes it."
	// MsgConnectionLost is reported once when an established subscription is lost.
	MsgConnectionLost = "LISTEN/NOTIFY listener lost its connection. Polling until a retry re-establishes it."
)

// ErrRegistrationLost is reported when a heartbeat finds the channel missing from
// pg_listening_channels() on a connection that is otherwise alive.
var ErrRegistrationLost = errors.New("LISTEN/NOTIFY channel registration was lost")

// heartbeatSQL is pg-boss's same-session check that LISTEN is still in effect.
const heartbeatSQL = `SELECT EXISTS (
  SELECT 1
    FROM pg_listening_channels() AS active(channel)
   WHERE channel = $1
) AS listening`

// channelRE is the shape of every channel NotifyChannelSQL yields. Checking it before LISTEN keeps
// the one identifier interpolated into SQL to a known alphabet.
var channelRE = regexp.MustCompile(`^abay_[0-9a-f]{24}$`)

// Config configures a Listener.
type Config struct {
	// ConnConfig describes the database. The listener copies it and opens its own dedicated
	// connection from the copy, never one borrowed from a pool, so it cannot starve the pool and
	// a reconnect touches nothing else. Pass pool.Config().ConnConfig to reach the same database
	// as a pgxpool.Pool. Required.
	ConnConfig *pgx.ConnConfig
	// Schema is the configured schema string, validated with schema.ValidateName. The channel is
	// derived from it in SQL. Required.
	Schema string
	// HeartbeatInterval is the time between checks that the channel is still registered. Zero
	// means DefaultHeartbeatInterval.
	HeartbeatInterval time.Duration
	// HeartbeatTimeout bounds each check; a check that takes longer drops the connection. Zero
	// means DefaultHeartbeatTimeout.
	HeartbeatTimeout time.Duration
	// KeepAlive is the TCP keepalive idle time before the first probe, applied when the dialer
	// returns a *net.TCPConn (pgx's default dialer does; a custom ConnConfig.DialFunc keeps working
	// but may not). Zero means DefaultKeepAlive; negative leaves the dialed socket as it is.
	KeepAlive time.Duration

	// The callbacks run on the listener's goroutine, one at a time, and must not block or call
	// Stop: a slow callback delays the next notification and the heartbeat. A nil callback is
	// skipped.

	// OnNotify receives the queue name of each notification whose payload is a valid queue name.
	// Other payloads are ignored, apart from schema.ScheduleNotifyPayload and the flow payloads.
	OnNotify func(queue string)
	// OnSchedule runs for each notification whose payload is schema.ScheduleNotifyPayload: a
	// schedule was stored, changed or removed. That payload is not a valid queue name, so it never
	// reaches OnNotify.
	OnSchedule func()
	// OnFlow receives the queue name of each notification whose payload is
	// schema.FlowNotifyPrefix followed by a valid queue name: a flow parent of that queue was
	// completed. Those payloads hold a colon, so they never reach OnNotify.
	OnFlow func(queue string)
	// OnReconnect runs after every successful subscribe, the first included. Notifications sent
	// while the listener was not subscribed are lost, so the caller should wake every worker that
	// relies on notifications.
	OnReconnect func()
	// OnWarning reports a failure to subscribe (once per Start) and the loss of an established
	// subscription (once per loss). Retries that fail after a warning are not reported again.
	OnWarning func(err error, msg string)
}

// Listener holds the LISTEN connection for one schema. Create it with New. Start and Stop may be
// called concurrently and repeatedly; a stopped Listener can be started again.
type Listener struct {
	connConfig  *pgx.ConnConfig
	schema      string
	interval    time.Duration
	timeout     time.Duration
	onNotify    func(string)
	onSchedule  func()
	onFlow      func(string)
	onReconnect func()
	onWarning   func(error, string)

	// Timing knobs and hooks, set by New and shortened by tests before Start.
	backoff      func(retry int) time.Duration
	setupTimeout time.Duration
	closeTimeout time.Duration
	// beforeHeartbeat runs on the listener goroutine with the live connection just before each
	// heartbeat query. Tests use it to drop the registration from inside the session.
	beforeHeartbeat func(ctx context.Context, conn *pgx.Conn) error

	mu     sync.Mutex
	cancel context.CancelFunc // nil while stopped
	done   chan struct{}      // closed when the latest run goroutine has exited

	pid     atomic.Uint32          // backend pid while subscribed, 0 otherwise
	channel atomic.Pointer[string] // resolved channel name, once known
}

// New validates cfg and returns a stopped Listener.
func New(cfg Config) (*Listener, error) {
	if cfg.ConnConfig == nil {
		return nil, errors.New("listener: ConnConfig is required")
	}
	if err := schema.ValidateName(cfg.Schema); err != nil {
		return nil, fmt.Errorf("listener: %w", err)
	}
	if cfg.HeartbeatInterval < 0 || cfg.HeartbeatTimeout < 0 {
		return nil, errors.New("listener: heartbeat interval and timeout cannot be negative")
	}
	l := &Listener{
		schema:       cfg.Schema,
		interval:     orDefault(cfg.HeartbeatInterval, DefaultHeartbeatInterval),
		timeout:      orDefault(cfg.HeartbeatTimeout, DefaultHeartbeatTimeout),
		onNotify:     cfg.OnNotify,
		onSchedule:   cfg.OnSchedule,
		onFlow:       cfg.OnFlow,
		onReconnect:  cfg.OnReconnect,
		onWarning:    cfg.OnWarning,
		backoff:      RetryDelay,
		setupTimeout: defaultSetupTimeout,
		closeTimeout: defaultCloseTimeout,
	}
	cc := cfg.ConnConfig.Copy()
	// pgx buffers notifications for WaitForNotification only when no handler is set.
	cc.OnNotification = nil
	if keepAlive := orDefault(cfg.KeepAlive, DefaultKeepAlive); keepAlive > 0 {
		cc.DialFunc = withKeepAlive(cc.DialFunc, keepAlive)
	}
	l.connConfig = cc
	return l, nil
}

func orDefault(d, def time.Duration) time.Duration {
	if d == 0 {
		return def
	}
	return d
}

// withKeepAlive wraps dial so TCP connections probe after idle instead of the OS default (two
// hours on Linux when not set), which is how a half-open socket behind a proxy or NAT is noticed.
func withKeepAlive(dial pgconn.DialFunc, idle time.Duration) pgconn.DialFunc {
	if dial == nil {
		dial = (&net.Dialer{}).DialContext
	}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		c, err := dial(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		if tc, ok := c.(*net.TCPConn); ok {
			// Best effort: the heartbeat still catches a dead connection if the platform refuses.
			_ = tc.SetKeepAliveConfig(net.KeepAliveConfig{Enable: true, Idle: idle})
		}
		return c, nil
	}
}

// RetryDelay is the wait before the listener's next attempt to subscribe: 1 second doubling to at
// most 30 seconds. retry counts the attempts already made since the last success, from 0.
func RetryDelay(retry int) time.Duration {
	return min(30*time.Second, time.Second<<min(max(retry, 0), 5))
}

// Start launches the listener in the background and returns without waiting for it to connect.
// A failure to connect is reported through OnWarning and retried, never returned. Start returns
// ctx.Err() without starting when ctx is already done; otherwise the listener runs until Stop,
// independent of ctx. Calling Start on a running Listener does nothing.
func (l *Listener) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.cancel != nil {
		return nil
	}
	runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	done := make(chan struct{})
	l.cancel, l.done = cancel, done
	go l.run(runCtx, done)
	return nil
}

// Stop ends the listener, closes its connection and waits for its goroutine to exit. Once Stop
// returns nil no callback fires again until the next Start. If ctx ends first Stop returns its
// error; the goroutine still exits shortly after. Stopping a stopped Listener returns nil.
func (l *Listener) Stop(ctx context.Context) error {
	l.mu.Lock()
	cancel, done := l.cancel, l.done
	l.cancel = nil
	l.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done == nil {
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("listener: stop: %w", ctx.Err())
	}
}

// run subscribes, listens until the session ends, and retries with backoff until ctx ends.
func (l *Listener) run(ctx context.Context, done chan<- struct{}) {
	defer close(done)
	var (
		channel   string // resolved on the first connection, then reused
		retry     int
		connected bool // a session has subscribed during this run
		warned    bool // the current outage has been reported
	)
	for {
		subscribed, err := l.session(ctx, &channel)
		if ctx.Err() != nil {
			return
		}
		if subscribed {
			connected, warned, retry = true, false, 0
		}
		if !warned {
			msg := MsgStartFailed
			if connected {
				msg = MsgConnectionLost
			}
			if l.onWarning != nil {
				l.onWarning(err, msg)
			}
			warned = true
		}
		if !sleep(ctx, l.backoff(retry)) {
			return
		}
		retry++
	}
}

// session runs one connection from connect to drop. subscribed reports whether LISTEN succeeded;
// err says why the session ended.
func (l *Listener) session(ctx context.Context, channel *string) (subscribed bool, err error) {
	conn, err := l.subscribe(ctx, channel)
	if err != nil {
		return false, err
	}
	defer l.closeConn(ctx, conn)
	l.pid.Store(conn.PgConn().PID())
	defer l.pid.Store(0)
	if l.onReconnect != nil && ctx.Err() == nil {
		l.onReconnect()
	}
	return true, l.listen(ctx, conn, *channel)
}

// subscribe opens the dedicated connection and LISTENs on the schema's channel, resolving the
// channel name from SQL the first time.
func (l *Listener) subscribe(ctx context.Context, channel *string) (*pgx.Conn, error) {
	sctx, cancel := context.WithTimeout(ctx, l.setupTimeout)
	defer cancel()
	conn, err := pgx.ConnectConfig(sctx, l.connConfig)
	if err != nil {
		return nil, fmt.Errorf("listener: connect: %w", err)
	}
	if *channel == "" {
		name, err := resolveChannel(sctx, conn, l.schema)
		if err != nil {
			l.closeConn(ctx, conn)
			return nil, err
		}
		*channel = name
		l.channel.Store(&name)
	}
	if _, err := conn.Exec(sctx, "LISTEN "+pgx.Identifier{*channel}.Sanitize()); err != nil {
		l.closeConn(ctx, conn)
		return nil, fmt.Errorf("listener: listen on %s: %w", *channel, err)
	}
	return conn, nil
}

// resolveChannel asks the database for the schema's channel, from the same SQL expression
// producers inline into pg_notify, so listeners and producers always agree.
func resolveChannel(ctx context.Context, conn *pgx.Conn, schemaName string) (string, error) {
	var name string
	if err := conn.QueryRow(ctx, "SELECT "+schema.NotifyChannelSQL(schemaName)).Scan(&name); err != nil {
		return "", fmt.Errorf("listener: resolve channel: %w", err)
	}
	if !channelRE.MatchString(name) {
		return "", fmt.Errorf("listener: unexpected channel name %q", name)
	}
	return name, nil
}

// listen delivers notifications and runs the heartbeat on its own schedule, so steady traffic
// cannot postpone it, until ctx ends or the connection fails.
func (l *Listener) listen(ctx context.Context, conn *pgx.Conn, channel string) error {
	next := time.Now().Add(l.interval)
	for {
		wctx, cancel := context.WithDeadline(ctx, next)
		n, err := conn.WaitForNotification(wctx)
		expired := wctx.Err() != nil
		cancel()
		switch {
		case err == nil:
			l.dispatch(ctx, channel, n)
		case ctx.Err() != nil:
			return ctx.Err()
		case expired && !conn.IsClosed():
			if err := l.heartbeat(ctx, conn, channel); err != nil {
				return err
			}
			next = time.Now().Add(l.interval)
		default:
			return fmt.Errorf("listener: wait for notification: %w", err)
		}
	}
}

func (l *Listener) dispatch(ctx context.Context, channel string, n *pgconn.Notification) {
	if n == nil || n.Channel != channel || ctx.Err() != nil {
		return
	}
	if n.Payload == schema.ScheduleNotifyPayload {
		if l.onSchedule != nil {
			l.onSchedule()
		}
		return
	}
	if queue, ok := strings.CutPrefix(n.Payload, schema.FlowNotifyPrefix); ok {
		if l.onFlow != nil && schema.ValidateQueueName(queue) == nil {
			l.onFlow(queue)
		}
		return
	}
	// The payload comes from any session that can NOTIFY; only a queue name is a usable hint.
	if l.onNotify == nil || schema.ValidateQueueName(n.Payload) != nil {
		return
	}
	l.onNotify(n.Payload)
}

// heartbeat checks on the listening session itself that the channel is still registered.
func (l *Listener) heartbeat(ctx context.Context, conn *pgx.Conn, channel string) error {
	hctx, cancel := context.WithTimeout(ctx, l.timeout)
	defer cancel()
	if l.beforeHeartbeat != nil {
		if err := l.beforeHeartbeat(hctx, conn); err != nil {
			return err
		}
	}
	var listening bool
	if err := conn.QueryRow(hctx, heartbeatSQL, channel).Scan(&listening); err != nil {
		if hctx.Err() != nil && ctx.Err() == nil {
			return fmt.Errorf("listener: heartbeat timed out after %s: %w", l.timeout, err)
		}
		return fmt.Errorf("listener: heartbeat: %w", err)
	}
	if !listening {
		return ErrRegistrationLost
	}
	return nil
}

// closeConn closes conn on a context of its own, since ctx may be the reason the session ended.
func (l *Listener) closeConn(ctx context.Context, conn *pgx.Conn) {
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), l.closeTimeout)
	defer cancel()
	_ = conn.Close(cctx)
}

// sleep waits d, returning false if ctx ends first.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// backendPID returns the backend pid of the subscribed connection, or 0. For tests.
func (l *Listener) backendPID() uint32 { return l.pid.Load() }

// channelName returns the resolved channel, or "" before the first connection. For tests.
func (l *Listener) channelName() string {
	if p := l.channel.Load(); p != nil {
		return *p
	}
	return ""
}
