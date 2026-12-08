package compat

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sync"
	"time"
)

// driverTimeout bounds one request to the Node driver. A request that takes longer means the
// driver or the database is stuck, and the run fails rather than hanging the test.
const driverTimeout = 60 * time.Second

// jsError is an error pg-boss threw, as driver.mjs describes it.
type jsError struct {
	Name    string  `json:"name"`
	Message string  `json:"message"`
	Code    *string `json:"code"`
	// Causes are the errors an AggregateError collects, each as a string.
	Causes []string `json:"causes"`
}

func (e *jsError) Error() string {
	code := ""
	if e.Code != nil {
		code = " (" + *e.Code + ")"
	}
	return e.Name + ": " + e.Message + code
}

type driverResponse struct {
	ID     int64           `json:"id"`
	OK     bool            `json:"ok"`
	Result json.RawMessage `json:"result"`
	Error  *jsError        `json:"error"`
	Errors []jsError       `json:"errors"`
}

// driver is one running `node driver.mjs`, shared by every run of the test. Requests from several
// goroutines can be in flight at once; each waits for the response with its id.
type driver struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stderr *syncBuffer

	mu      sync.Mutex
	next    int64
	pending map[int64]chan driverResponse
	dead    error
	done    chan struct{}
}

// syncBuffer keeps the driver's stderr for the failure message.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.buf.Len() > 64<<10 {
		return len(p), nil
	}
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func startDriver(pgbossDir string) (*driver, error) {
	cmd := exec.Command("node", "driver.mjs")
	// TZ=UTC: node-postgres reads a timestamp without time zone (singleton_on) as local time, so
	// pg-boss's job.singletonOn depends on the process's zone. The table holds the same value
	// either way; UTC makes the JavaScript Date name the stored instant.
	cmd.Env = append(os.Environ(), envPgBossDir+"="+pgbossDir, "TZ=UTC")
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	d := &driver{cmd: cmd, stdin: stdin, stderr: &syncBuffer{}, pending: map[int64]chan driverResponse{}, done: make(chan struct{})}
	cmd.Stderr = d.stderr
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start node driver.mjs: %w", err)
	}
	go d.read(stdout)
	return d, nil
}

func (d *driver) read(stdout io.Reader) {
	sc := bufio.NewScanner(stdout)
	sc.Buffer(make([]byte, 1<<20), 64<<20)
	for sc.Scan() {
		var r driverResponse
		if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
			continue
		}
		d.mu.Lock()
		ch := d.pending[r.ID]
		delete(d.pending, r.ID)
		d.mu.Unlock()
		if ch != nil {
			ch <- r
		}
	}
	err := d.cmd.Wait()
	d.mu.Lock()
	d.dead = fmt.Errorf("node driver exited: %v; stderr:\n%s", err, d.stderr.String())
	for id, ch := range d.pending {
		close(ch)
		delete(d.pending, id)
	}
	d.mu.Unlock()
	close(d.done)
}

// do sends one request and waits for its response.
func (d *driver) do(req map[string]any) (driverResponse, error) {
	ch := make(chan driverResponse, 1)
	d.mu.Lock()
	if d.dead != nil {
		d.mu.Unlock()
		return driverResponse{}, d.dead
	}
	d.next++
	id := d.next
	req["id"] = id
	d.pending[id] = ch
	b, err := json.Marshal(req)
	if err == nil {
		_, err = d.stdin.Write(append(b, '\n'))
	}
	if err != nil {
		delete(d.pending, id)
		d.mu.Unlock()
		return driverResponse{}, err
	}
	d.mu.Unlock()

	timer := time.NewTimer(driverTimeout)
	defer timer.Stop()
	select {
	case r, ok := <-ch:
		if !ok {
			d.mu.Lock()
			defer d.mu.Unlock()
			return driverResponse{}, d.dead
		}
		return r, nil
	case <-timer.C:
		d.mu.Lock()
		delete(d.pending, id)
		d.mu.Unlock()
		return driverResponse{}, fmt.Errorf("node driver: no response to %s within %s", b, driverTimeout)
	}
}

// close ends the driver: closing stdin makes it stop every instance and exit.
func (d *driver) close() {
	_ = d.stdin.Close()
	select {
	case <-d.done:
	case <-time.After(30 * time.Second):
		_ = d.cmd.Process.Kill()
		<-d.done
	}
}

// boss is one PgBoss instance inside the driver.
type boss struct {
	d   *driver
	key string
}

func (d *driver) open(ctx context.Context, key, connString, schema string, clockMs int64) (*boss, error) {
	r, err := d.do(map[string]any{"op": "open", "key": key, "connectionString": connString, "schema": schema, "clockMs": clockMs})
	if err != nil {
		return nil, err
	}
	b := &boss{d: d, key: key}
	if !r.OK {
		b.close()
		return nil, fmt.Errorf("pg-boss start: %w", r.Error)
	}
	return b, nil
}

// call runs boss[method](...args). A JavaScript error comes back as *jsError; anything else that
// fails is the harness's own error, returned as the second error.
func (b *boss) call(method string, args ...any) (json.RawMessage, *jsError, error) {
	if args == nil {
		args = []any{}
	}
	r, err := b.d.do(map[string]any{"op": "call", "key": b.key, "method": method, "args": args})
	if err != nil {
		return nil, nil, err
	}
	if len(r.Errors) > 0 {
		return nil, nil, fmt.Errorf("pg-boss emitted error events during %s: %v", method, r.Errors)
	}
	if !r.OK {
		return nil, r.Error, nil
	}
	return r.Result, nil, nil
}

func (b *boss) setClock(ms int64) error {
	r, err := b.d.do(map[string]any{"op": "clock", "key": b.key, "clockMs": ms})
	if err != nil {
		return err
	}
	if !r.OK {
		return r.Error
	}
	return nil
}

func (b *boss) close() {
	_, _ = b.d.do(map[string]any{"op": "close", "key": b.key})
}
