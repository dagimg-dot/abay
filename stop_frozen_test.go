package abay

import (
	"context"
	"errors"
	"io"
	"net"
	"net/url"
	"sync"
	"testing"
	"time"
)

// freezeProxy forwards TCP connections to a PostgreSQL server. Once frozen it still accepts and
// keeps every connection open but moves no bytes, as a server that stopped answering does (the
// crash tests' docker pause). Connections opened while frozen, such as pgconn's cancel requests,
// hang the same way.
type freezeProxy struct {
	ln     net.Listener
	target string

	mu     sync.Mutex
	thawed chan struct{} // nil while bytes flow; closed by thaw
	conns  []net.Conn
	closed bool
	wg     sync.WaitGroup
}

func newFreezeProxy(t *testing.T, target string) *freezeProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &freezeProxy{ln: ln, target: target}
	p.wg.Add(1)
	go p.accept()
	t.Cleanup(p.close)
	return p
}

func (p *freezeProxy) accept() {
	defer p.wg.Done()
	for {
		client, err := p.ln.Accept()
		if err != nil {
			return
		}
		server, err := net.Dial("tcp", p.target)
		if err != nil {
			_ = client.Close()
			continue
		}
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			_ = client.Close()
			_ = server.Close()
			return
		}
		p.conns = append(p.conns, client, server)
		p.mu.Unlock()
		p.wg.Add(2)
		go p.pipe(server, client)
		go p.pipe(client, server)
	}
}

// pipe copies src to dst, holding every chunk while the proxy is frozen.
func (p *freezeProxy) pipe(dst, src net.Conn) {
	defer p.wg.Done()
	buf := make([]byte, 32<<10)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			p.mu.Lock()
			gate := p.thawed
			p.mu.Unlock()
			if gate != nil {
				<-gate
			}
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			if err != io.EOF {
				_ = dst.Close()
			}
			if tc, ok := dst.(*net.TCPConn); ok {
				_ = tc.CloseWrite()
			}
			return
		}
	}
}

func (p *freezeProxy) freeze() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.thawed == nil {
		p.thawed = make(chan struct{})
	}
}

func (p *freezeProxy) thaw() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.thawed != nil {
		close(p.thawed)
		p.thawed = nil
	}
}

func (p *freezeProxy) close() {
	p.thaw()
	p.mu.Lock()
	p.closed = true
	conns := p.conns
	p.conns = nil
	p.mu.Unlock()
	_ = p.ln.Close()
	for _, c := range conns {
		_ = c.Close()
	}
	p.wg.Wait()
}

// dbAddr is the host and port of the test database URL.
func dbAddr(t *testing.T) string {
	t.Helper()
	u, err := url.Parse(smallPoolURL())
	if err != nil || u.Host == "" || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		t.Skipf("the test database URL is not a postgres:// URL with one host: %v", err)
	}
	if u.Port() == "" {
		return net.JoinHostPort(u.Hostname(), "5432")
	}
	return u.Host
}

// via is the test database URL with its host and port replaced by p's.
func (p *freezeProxy) via() string {
	u, _ := url.Parse(smallPoolURL())
	u.Host = p.ln.Addr().String()
	return u.String()
}

// Stop(context.Background()) of a client on a pool abay opened returns within its bound while the
// server answers nothing: StopTimeout and StopHandlerWait for the handlers, then stopFinalTimeout
// once for every wait on the database after them (the workers' last statements, the supervisor's
// hand-back, the registry's stop mark, the warning writes and the pool). abay does not wait for
// pgxpool's Close past that: pgx gives a connection to a server that does not answer 15 seconds to
// close, more while a ping of an abandoned Acquire holds it.
func TestStopFrozenServer(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	// The setup client connects directly; cfg connects through the proxy.
	direct := cfg
	p := newFreezeProxy(t, dbAddr(t))
	cfg.ConnString = p.via()
	cfg.StopTimeout = time.Second
	cfg.PersistWarnings = true
	cfg.InstanceHeartbeat = time.Second
	cfg.Supervise = Ptr(true)
	cfg.SuperviseInterval = time.Second
	cfg.MonitorInterval = time.Second
	cfg.MaintenanceInterval = time.Second

	setup := startClient(t, direct)
	mustCreate(t, setup, "q", QueueOptions{})
	c := newClient(t, cfg)
	if err := c.Start(bg); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if _, err := c.Send(bg, "q", nil, SendOptions{}); err != nil {
		t.Fatal(err)
	}
	running := make(chan struct{}, 1)
	cancelled := make(chan time.Time, 1)
	if _, err := c.Work(bg, "q", func(ctx context.Context, _ []*Job) error {
		select {
		case running <- struct{}{}:
		default:
		}
		<-ctx.Done()
		if errors.Is(context.Cause(ctx), ErrShutdown) {
			cancelled <- time.Now()
		}
		return ctx.Err()
	}, WorkOptions{}); err != nil {
		t.Fatal(err)
	}
	freezeWhileRunning(t, p, running)

	bound := cfg.StopTimeout + StopHandlerWait + stopFinalTimeout + 2*time.Second
	start := time.Now()
	stopped := make(chan error, 1)
	go func() { stopped <- c.Stop(bg) }()
	select {
	case err := <-stopped:
		took := time.Since(start)
		t.Logf("Stop(context.Background()) returned after %s with the server frozen (bound %s): %v", took.Round(time.Millisecond), bound, err)
		// The fail of the held job cannot land, but it holds the handler's cancellation back for
		// stopFailWait at most: the handler is cancelled with ErrShutdown well inside
		// StopHandlerWait, not when Stop's last step ends the runtime.
		select {
		case at := <-cancelled:
			if late := at.Sub(start); late > cfg.StopTimeout+stopFailWait+time.Second {
				t.Errorf("handler cancelled with ErrShutdown %s after Stop began, want within %s", late.Round(time.Millisecond), cfg.StopTimeout+stopFailWait+time.Second)
			}
		default:
			t.Error("the handler was not cancelled with ErrShutdown by the time Stop returned")
		}
	case <-time.After(bound):
		p.thaw()
		<-stopped
		t.Fatalf("Stop(context.Background()) still running %s into a frozen server; it returned %s after the thaw",
			bound, time.Since(start.Add(bound)).Round(time.Millisecond))
	}
	p.thaw()
}

// freezeWhileRunning waits for a handler to signal running, lets the pool's connections sit idle
// past pgxpool's one-second ping threshold, then freezes p.
func freezeWhileRunning(t *testing.T, p *freezeProxy, running <-chan struct{}) {
	t.Helper()
	select {
	case <-running:
	case <-time.After(eventually):
		t.Fatal("the handler never ran")
	}
	time.Sleep(1500 * time.Millisecond)
	p.freeze()
	time.Sleep(time.Second)
}

// A handler that ignores its cancellation is named in Stop's HandlersRunningError even while the
// server answers nothing, so the fail of its held job can never land.
func TestStopFrozenServerReportsRunningHandler(t *testing.T) {
	t.Parallel()
	cfg := testConfig(t)
	direct := cfg
	p := newFreezeProxy(t, dbAddr(t))
	cfg.ConnString = p.via()
	cfg.StopTimeout = time.Second

	setup := startClient(t, direct)
	mustCreate(t, setup, "q", QueueOptions{})
	c := newClient(t, cfg)
	if err := c.Start(bg); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if _, err := c.Send(bg, "q", nil, SendOptions{}); err != nil {
		t.Fatal(err)
	}
	running := make(chan struct{}, 1)
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	if _, err := c.Work(bg, "q", func(context.Context, []*Job) error {
		select {
		case running <- struct{}{}:
		default:
		}
		<-release
		return nil
	}, WorkOptions{}); err != nil {
		t.Fatal(err)
	}
	freezeWhileRunning(t, p, running)

	err := c.Stop(bg)
	p.thaw()
	var hr *HandlersRunningError
	if !errors.Is(err, ErrHandlersRunning) || !errors.As(err, &hr) || hr.Count != 1 {
		t.Fatalf("Stop with a handler ignoring its cancellation and the server frozen = %v, want a HandlersRunningError naming 1 handler", err)
	}
}
