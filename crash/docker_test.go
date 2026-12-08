package crash

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// prefix starts the name of every container, volume and network the tests create. sweep removes
// only names with this prefix.
const prefix = "abay_crash_"

// Images. Both must already be pulled; the tests never pull.
const (
	image18 = "postgres:18.7-alpine"
	image13 = "postgres:13-alpine"
)

// dockerTimeout bounds one docker command. A stop with its own grace period gets that on top.
const dockerTimeout = 2 * time.Minute

// docker runs the docker CLI and returns its trimmed output.
func docker(args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), dockerTimeout)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	s := strings.TrimSpace(string(out))
	if err != nil {
		return s, fmt.Errorf("docker %s: %w: %s", strings.Join(args, " "), err, s)
	}
	return s, nil
}

// listNames lists the names of one kind of docker object ("container", "volume", "network") that
// start with prefix. The name filter matches substrings, so the prefix is checked again here.
func listNames(kind string) ([]string, error) {
	var out string
	var err error
	switch kind {
	case "container":
		out, err = docker("ps", "-a", "--filter", "name="+prefix, "--format", "{{.Names}}")
	case "volume":
		out, err = docker("volume", "ls", "--filter", "name="+prefix, "--format", "{{.Name}}")
	case "network":
		out, err = docker("network", "ls", "--filter", "name="+prefix, "--format", "{{.Name}}")
	}
	if err != nil {
		return nil, err
	}
	var names []string
	for _, n := range strings.Fields(out) {
		if strings.HasPrefix(n, prefix) {
			names = append(names, n)
		}
	}
	return names, nil
}

// sweep removes every container, volume and network whose name starts with prefix, left by an
// earlier run that did not get to clean up.
func sweep() error {
	var errs []error
	containers, err := listNames("container")
	errs = append(errs, err)
	for _, n := range containers {
		removeContainer(n)
	}
	volumes, err := listNames("volume")
	errs = append(errs, err)
	for _, n := range volumes {
		_, err := docker("volume", "rm", "-f", n)
		errs = append(errs, err)
	}
	networks, err := listNames("network")
	errs = append(errs, err)
	for _, n := range networks {
		_, err := docker("network", "rm", n)
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// removeContainer removes one abay_crash_ container with its anonymous volumes, unpausing it first.
func removeContainer(name string) {
	if !strings.HasPrefix(name, prefix) {
		panic("crash: refusing to remove " + name)
	}
	_, _ = docker("unpause", name)
	_, _ = docker("rm", "-f", "-v", name)
}

// pg is one PostgreSQL container of a test.
type pg struct {
	t      testing.TB
	name   string // container name, prefix included
	image  string
	port   int
	volume string // named volume holding the data directory; "" for tmpfs
}

// pgOptions describes the container to start.
type pgOptions struct {
	// name is appended to prefix.
	name  string
	image string
	// port on 127.0.0.1, 5520 to 5529.
	port int
	// persistent keeps the data directory in a named volume, so it survives a stop of the
	// container. Otherwise it is on tmpfs.
	persistent bool
	// network attaches the container to this abay_crash_ network instead of the default bridge.
	network string
}

// dataPath is where the image keeps its data directory: images from 18 on keep it under
// /var/lib/postgresql/18/docker and declare /var/lib/postgresql as their volume; older ones keep
// it in /var/lib/postgresql/data, which is their volume. A mount on that exact path keeps Docker
// from creating an anonymous volume.
func dataPath(image string) string {
	if strings.HasPrefix(image, "postgres:13") {
		return "/var/lib/postgresql/data"
	}
	return "/var/lib/postgresql"
}

// startPG starts a container and waits until it accepts connections. The container, and its
// volume, are removed when the test ends.
func startPG(t testing.TB, o pgOptions) *pg {
	t.Helper()
	if o.port < 5520 || o.port > 5529 {
		t.Fatalf("port %d is outside 5520-5529", o.port)
	}
	p := &pg{t: t, name: prefix + o.name, image: o.image, port: o.port}
	removeContainer(p.name)
	args := []string{"run", "-d", "--name", p.name,
		"-p", fmt.Sprintf("127.0.0.1:%d:5432", o.port),
		"-e", "POSTGRES_USER=abay", "-e", "POSTGRES_PASSWORD=abay", "-e", "POSTGRES_DB=abay",
		"--log-opt", "max-size=5m",
	}
	if o.network != "" {
		args = append(args, "--network", o.network)
	}
	if o.persistent {
		p.volume = p.name
		_, _ = docker("volume", "rm", "-f", p.volume)
		if _, err := docker("volume", "create", p.volume); err != nil {
			t.Fatal(err)
		}
		args = append(args, "-v", p.volume+":"+dataPath(o.image))
	} else {
		args = append(args, "--tmpfs", dataPath(o.image))
	}
	// fsync=off is safe for these tests: the operating system never crashes, so WAL written to the
	// kernel survives a crashed backend, a stopped container and a paused one. The long
	// track_activity_query_size lets pg_stat_activity show the whole of abay's statements, which
	// the killer matches on.
	args = append(args, o.image,
		"-c", "fsync=off",
		"-c", "track_activity_query_size=16384",
		"-c", "max_connections=300",
	)
	t.Cleanup(func() {
		if t.Failed() {
			state, _ := docker("inspect", "-f", "status {{.State.Status}}, exit code {{.State.ExitCode}}, OOM killed {{.State.OOMKilled}}", p.name)
			logs, _ := docker("logs", "--tail", "40", p.name)
			t.Logf("container %s: %s; last server log lines:\n%s", p.name, strings.TrimSpace(state), logs)
		}
		removeContainer(p.name)
		if p.volume != "" {
			if _, err := docker("volume", "rm", "-f", p.volume); err != nil {
				t.Errorf("remove volume: %v", err)
			}
		}
	})
	if _, err := docker(args...); err != nil {
		t.Fatal(err)
	}
	if _, err := p.waitReady(time.Now().Add(eventually)); err != nil {
		logs, _ := docker("logs", "--tail", "40", p.name)
		t.Fatalf("%s did not start: %v\n%s", p.name, err, logs)
	}
	return p
}

// url is the connection string of the abay superuser. params are added to it, such as
// application_name or synchronous_commit, which pgx sends as run-time parameters. abay's clients
// get it without connect_timeout, as most deployments run; the tests' own connections add one.
func (p *pg) url(params ...string) string {
	u := fmt.Sprintf("postgres://abay:abay@127.0.0.1:%d/abay?sslmode=disable", p.port)
	for _, kv := range params {
		u += "&" + kv
	}
	return u
}

// waitReady waits until a new connection runs a query, and returns how long that took. It checks
// over TCP: while the image runs initdb, its temporary server listens only on its socket.
func (p *pg) waitReady(deadline time.Time) (time.Duration, error) {
	start := time.Now()
	var last error
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		conn, err := pgx.Connect(ctx, p.url("synchronous_commit=local", "connect_timeout=5"))
		if err == nil {
			_, err = conn.Exec(ctx, "SELECT 1")
			_ = conn.Close(ctx)
		}
		cancel()
		if err == nil {
			return time.Since(start), nil
		}
		last = err
		time.Sleep(20 * time.Millisecond)
	}
	return time.Since(start), fmt.Errorf("not ready after %s: %w", time.Since(start).Round(time.Millisecond), last)
}

// stop shuts the server down and waits for the container to exit. "fast" is docker stop, which
// sends the image's stop signal, SIGINT, a fast shutdown: sessions are ended and the server
// checkpoints. "immediate" sends SIGQUIT: the server exits without a checkpoint and runs crash
// recovery at its next start.
func (p *pg) stop(mode string) error {
	switch mode {
	case "fast":
		_, err := docker("stop", "-t", "60", p.name)
		return err
	case "immediate":
		if _, err := docker("kill", "-s", "QUIT", p.name); err != nil {
			return err
		}
		_, err := docker("wait", p.name)
		return err
	}
	return fmt.Errorf("unknown stop mode %q", mode)
}

// start starts the stopped container again, on the same port and data.
func (p *pg) start() error {
	_, err := docker("start", p.name)
	return err
}

func (p *pg) pause() error {
	_, err := docker("pause", p.name)
	return err
}

func (p *pg) unpause() error {
	_, err := docker("unpause", p.name)
	return err
}

// itoa formats a pid for the kill command.
func itoa(n int) string { return strconv.Itoa(n) }
