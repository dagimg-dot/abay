package abay

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/dagimg-dot/abay/internal/testdb"
)

// withParam appends a query parameter to a connection URL.
func withParam(url, param string) string {
	if strings.Contains(url, "?") {
		return url + "&" + param
	}
	return url + "?" + param
}

// randomApp returns an application_name no other test uses.
func randomApp(prefix string) string {
	var b [6]byte
	_, _ = rand.Read(b[:])
	return prefix + hex.EncodeToString(b[:])
}

// The LISTEN connection of ListenConnString takes the pool's application_name unless the string
// names one: abay's own name on a pool it opens, the caller's on a Pool, none when the pool has none.
func TestListenConnStringName(t *testing.T) {
	t.Parallel()
	listenName := func(c *Client) (string, bool) {
		name, ok := c.cfg.listenConnConfig.RuntimeParams["application_name"]
		return name, ok
	}

	c, err := New(Config{ConnString: testdb.URL(), ListenConnString: testdb.URL()})
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := listenName(c); got != "abay:"+c.InstanceID()[:8] {
		t.Errorf("listen application_name %q, want the pool's abay name", got)
	}

	c, err = New(Config{ConnString: testdb.URL(), ListenConnString: withParam(testdb.URL(), "application_name=direct-listen")})
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := listenName(c); got != "direct-listen" {
		t.Errorf("listen application_name %q, want the string's own", got)
	}
	if got := c.cfg.poolConfig.ConnConfig.RuntimeParams["application_name"]; got != "abay:"+c.InstanceID()[:8] {
		t.Errorf("pool application_name %q changed by the listen string", got)
	}

	c, err = New(Config{ConnString: testdb.URL(), ListenConnString: testdb.URL(), RegisterInstance: Ptr(false)})
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := listenName(c); ok {
		t.Errorf("listen application_name %q on a pool without a name", got)
	}

	pc, err := pgxpool.ParseConfig(withParam(testdb.URL(), "application_name=caller-app"))
	if err != nil {
		t.Fatal(err)
	}
	pool, err := pgxpool.NewWithConfig(context.Background(), pc) // lazy: connects on first use
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	c, err = New(Config{Pool: pool, ListenConnString: testdb.URL()})
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := listenName(c); got != "caller-app" {
		t.Errorf("listen application_name %q, want the caller pool's", got)
	}

	c, err = New(Config{ConnString: testdb.URL()})
	if err != nil {
		t.Fatal(err)
	}
	if c.cfg.listenConnConfig != nil {
		t.Error("a listen connection config without ListenConnString")
	}
}

// The LISTEN connection opens from ListenConnString, not from the pool's settings, and a NOTIFY
// from another client reaches it.
func TestListenConnString(t *testing.T) {
	t.Parallel()
	app := randomApp("abaylisten_")
	e := newWorkEnv(t, func(cfg *Config) {
		cfg.ListenNotify = nil
		cfg.ListenConnString = withParam(testdb.ListenOrURL(), "application_name="+app)
	})
	mustCreate(t, e.c, "q", QueueOptions{Notify: true})
	waitFor(t, 10*time.Second, "LISTEN established", e.c.workers.listening.Load)
	if n := queryInt(t, e.c, `SELECT count(*)::int FROM pg_stat_activity
		WHERE application_name = $1 AND (query ILIKE 'listen %' OR query ILIKE '%pg_listening_channels%')`, app); n != 1 {
		t.Fatalf("%d backends named %s ran the listener's statements, want 1", n, app)
	}

	producerCfg := testConfig(t)
	producerCfg.Schema = e.cfg.Schema
	producerCfg.ListenNotify = Ptr(false)
	producer := startClient(t, producerCfg)
	fetches := countFetches(e.c)
	h, handled := timingHandler()
	mustWorkJob(t, e.c, "q", h, WorkOptions{PollingInterval: 30 * time.Second})
	d := pickup(t, fetches, handled, func() { mustSend(t, producer, "q", nil, SendOptions{}) })
	t.Logf("NOTIFY wake latency through ListenConnString: %s", d)
	if d > 2*time.Second {
		t.Fatalf("pickup took %s", d)
	}
}

// A ListenConnString that cannot connect fails only the listener: the client starts on its pool,
// warns WarningListenNotifyUnavailable, and its workers keep their PollingInterval.
func TestListenConnStringUnreachable(t *testing.T) {
	t.Parallel()
	e := newWorkEnv(t, func(cfg *Config) {
		cfg.ListenNotify = nil
		cfg.ListenConnString = "postgres://abay:abay@127.0.0.1:1/abay?sslmode=disable&connect_timeout=2"
	})
	waitFor(t, 10*time.Second, "the listener warning", func() bool {
		return len(e.rec.warningsOf(WarningListenNotifyUnavailable)) > 0
	})
	if e.c.workers.listening.Load() {
		t.Fatal("listening with an unreachable ListenConnString")
	}
	mustCreate(t, e.c, "q", QueueOptions{Notify: true})
	mustSend(t, e.c, "q", nil, SendOptions{})
	mustWorkJob(t, e.c, "q", func(context.Context, *Job) error { return nil }, WorkOptions{PollingInterval: 5 * time.Second})
	w := e.c.workers.current().match(func(*worker) bool { return true })[0]
	if got := w.interval(); got != 5*time.Second {
		t.Fatalf("polling interval without LISTEN: %s, want the worker's 5s, not the notify interval", got)
	}
}
