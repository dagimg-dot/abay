//go:build linux

package listener

import (
	"context"
	"net"
	"strconv"
	"syscall"
	"testing"
	"time"
)

// The dial wrapper sets SO_KEEPALIVE and the idle time on the socket the listener connects with.
func TestKeepAliveAppliedToSocket(t *testing.T) {
	_, cc := setup(t)
	if cc.Host == "" || cc.Host[0] == '/' {
		t.Skip("test database is not reached over TCP")
	}
	dial := withKeepAlive(cc.DialFunc, 7*time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	c, err := dial(ctx, "tcp", net.JoinHostPort(cc.Host, strconv.Itoa(int(cc.Port))))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()
	tc, ok := c.(*net.TCPConn)
	if !ok {
		t.Skipf("dialer returned %T, not *net.TCPConn", c)
	}
	raw, err := tc.SyscallConn()
	if err != nil {
		t.Fatal(err)
	}
	var enabled, idle int
	var sockErr error
	if err := raw.Control(func(fd uintptr) {
		enabled, sockErr = syscall.GetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_KEEPALIVE)
		if sockErr == nil {
			idle, sockErr = syscall.GetsockoptInt(int(fd), syscall.IPPROTO_TCP, syscall.TCP_KEEPIDLE)
		}
	}); err != nil || sockErr != nil {
		t.Fatalf("getsockopt: %v, %v", err, sockErr)
	}
	if enabled != 1 || idle != 7 {
		t.Errorf("SO_KEEPALIVE=%d TCP_KEEPIDLE=%d, want 1 and 7", enabled, idle)
	}
}
