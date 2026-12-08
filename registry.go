package abay

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	goruntime "runtime"
	"runtime/debug"
	"slices"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/dagimg-dot/abay/internal/plans"
)

// The instance registry, ported from pg-boss 12.41.0 (src/registrar.ts, plans.ts:570-858): each
// started Client keeps one row in the schema's instance table, written at Start, refreshed on its
// own heartbeat whether or not it supervises, and marked stopped by Stop. Client.GetInstances
// reads the rows of every instance on the schema.

// Timeouts of the registry's statements (abay choice; pg-boss sets none).
const (
	// registryOpTimeout bounds each registration, heartbeat and crash count.
	registryOpTimeout = 30 * time.Second
	// registryStopTimeout bounds the statement that marks the row stopped.
	registryStopTimeout = 5 * time.Second
)

// abayModule is the module path whose version the registry records.
const abayModule = "github.com/dagimg-dot/abay"

// processStart is when this process started, as near as the package can tell: when it was
// initialized. The crash restart count reads a row of this pid that last beat before it as an
// earlier process that reused the pid (pg-boss registrar.ts #countCrashRestarts, process.uptime).
var processStart = time.Now()

// abayVersion is the version of the abay module the binary was built with, as its build information
// records it, or "(devel)" when it records none.
var abayVersion = sync.OnceValue(func() string {
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return "(devel)"
	}
	version := ""
	if bi.Main.Path == abayModule {
		version = bi.Main.Version
	}
	for _, d := range bi.Deps {
		if d.Path == abayModule {
			version = d.Version
			if d.Replace != nil && d.Replace.Version != "" {
				version = d.Replace.Version
			}
		}
	}
	if version == "" {
		return "(devel)"
	}
	return version
})

// Instance is one row of the instance registry: a Client on this schema, what it runs with and
// when it was last heard from (pg-boss types.ts Instance). Every Start of a new Client is a new row;
// a Client started again after Stop keeps its row and id.
type Instance struct {
	// ID is the client's id (Client.InstanceID), random at New and kept across Stop and Start.
	ID string
	// Name is Config.InstanceName, or "" when it has none.
	Name string
	// Host and PID are os.Hostname and os.Getpid of its process.
	Host string
	PID  int
	// Version is the abay module version it was built with, "(devel)" when the build recorded
	// none. GoVersion is runtime.Version (pg-boss records nodeVersion).
	Version   string
	GoVersion string
	// ApplicationName is the application_name of the session that registered it, for joining
	// pg_stat_activity: "abay:" and the start of ID on a pool abay opened, or what the connection
	// settings chose. "" when none.
	ApplicationName string
	// Heartbeat is its Config.InstanceHeartbeat.
	Heartbeat time.Duration
	// Supervise, Schedule, Migrate, PersistQueueStats and PersistWarnings are its Config settings.
	Supervise         bool
	Schedule          bool
	Migrate           bool
	PersistQueueStats bool
	PersistWarnings   bool
	// PoolMax, PoolTotal and PoolIdle are its pool's MaxConns, TotalConns and IdleConns at the last
	// heartbeat. PoolWaiting is nil: pgxpool does not count waiting acquires.
	PoolMax     *int
	PoolTotal   *int
	PoolIdle    *int
	PoolWaiting *int
	// Workers is one entry per Work or WorkJob call running at the last heartbeat.
	Workers []InstanceWorker
	// Metrics are its process's figures at the last heartbeat; nil when none were recorded.
	Metrics *InstanceMetrics
	// Config is the settings it runs with, for comparing instances: the Config fields that are
	// neither connection settings nor hooks, by their lowerCamelCase names, each as resolved with
	// its default. Durations are in seconds with a "Seconds" suffix. "adapter" is "abay" for a
	// pool abay opened from ConnString and "caller" for Config.Pool, "poolMaxConns" the pool's
	// MaxConns, and "startAttempt" the Start attempt it registered on, when that was not the first.
	Config map[string]any
	// CrashRestarts is how many lives in a row on its name and host ended without Stop before this
	// one started. CrashRestartsSince is when the first of them was last heard from; nil when
	// there were none.
	CrashRestarts      int
	CrashRestartsSince *time.Time
	// StartedOn is when it registered, HeartbeatOn its last heartbeat, StoppedOn when Stop marked
	// it stopped; a crashed instance never sets StoppedOn and goes quiet instead.
	StartedOn   time.Time
	HeartbeatOn time.Time
	StoppedOn   *time.Time
	// Live is true when it is not stopped and its last heartbeat is at most three heartbeats old.
	Live bool
}

// InstanceWorker is one Work or WorkJob call of a registered instance, its workers folded together
// (pg-boss types.ts InstanceWorker). Error messages are not recorded, since they can carry job data.
type InstanceWorker struct {
	// ID is the id Work returned.
	ID    string
	Queue string
	// LocalConcurrency is how many workers the call runs, and BatchSize the jobs each fetches.
	LocalConcurrency int
	BatchSize        int
	// PollingInterval is WorkOptions.PollingInterval, 0 when the call left the default.
	PollingInterval time.Duration
	// Active is the jobs its workers held at the heartbeat.
	Active int
	// LastFetchedOn, LastJobEndedOn and LastErrorOn are its workers' latest fetch, end of a batch
	// and failed fetch; nil for never.
	LastFetchedOn  *time.Time
	LastJobEndedOn *time.Time
	LastErrorOn    *time.Time
	// Options are the other WorkOptions the call set, by pg-boss's names: includeMetadata,
	// minPriority, maxPriority, notifyPollingIntervalSeconds, heartbeatRefreshSeconds,
	// groupConcurrency and localGroupConcurrency. One left at its default is absent.
	Options map[string]any
}

// instanceWorkerJSON is an InstanceWorker as the workers column stores it, with pg-boss's keys.
type instanceWorkerJSON struct {
	ID                     string         `json:"id"`
	Queue                  string         `json:"queue"`
	LocalConcurrency       int            `json:"localConcurrency"`
	BatchSize              int            `json:"batchSize"`
	PollingIntervalSeconds *float64       `json:"pollingIntervalSeconds"`
	Active                 int            `json:"active"`
	LastFetchedOn          *string        `json:"lastFetchedOn"`
	LastJobEndedOn         *string        `json:"lastJobEndedOn"`
	LastErrorOn            *string        `json:"lastErrorOn"`
	Options                map[string]any `json:"options"`
}

// isoMillis is the timestamp form of the workers column: JavaScript's toISOString, which pg-boss
// writes.
const isoMillis = "2006-01-02T15:04:05.000Z07:00"

// GetInstancesOptions page through Client.GetInstances.
type GetInstancesOptions struct {
	// Limit caps the instances returned. Default 1000; 1 to 100000.
	Limit int
	// After returns the instances after this one: pass the ID of the previous page's last
	// instance. It must be a uuid, and an instance that has been deleted since is an error.
	After string
}

// InstanceID returns this client's id in the instance registry. It is random, made by New, and
// kept across Stop and Start. Warnings that concern this instance carry it as "instance".
func (c *Client) InstanceID() string { return c.instanceID }

// GetInstances returns the instances registered on this schema, oldest first: in (StartedOn, ID)
// order. Page through them with GetInstancesOptions. It reads the registry whether or not this
// client registers. A Client registers at Start unless Config.RegisterInstance is false,
// refreshes its row every Config.InstanceHeartbeat and marks it stopped at Stop. A process that
// crashes never says it stopped, so its row goes quiet: Live turns false once it has missed three
// heartbeats.
//
// The supervise pass deletes rows whose heartbeat has not moved for 7 days and keeps the 1,000
// newest dead rows (stopped or quiet) in all. A client that registers keeps the 20 newest dead
// rows of its Config.InstanceName, or of its host when it has no name. Ported from pg-boss 12.41.0
// (index.ts getInstances, registrar.ts getInstances).
//
// A Limit out of range or an After that is not a uuid returns an error wrapping
// ErrInvalidArgument, as does an After naming an instance whose row is gone. It returns
// ErrNotStarted before Start.
func (c *Client) GetInstances(ctx context.Context, opts GetInstancesOptions) ([]Instance, error) {
	limit := opts.Limit
	switch {
	case limit == 0:
		limit = listLimitDefault
	case limit < 1 || limit > listLimitMax:
		return nil, invalidArg("GetInstances: Limit must be between 1 and %d, got %d", listLimitMax, limit)
	}
	var after string
	if opts.After != "" {
		id, ok := plans.CanonicalUUID(opts.After)
		if !ok {
			return nil, invalidArg("GetInstances: After %q is not a uuid", opts.After)
		}
		after = id
	}
	rt, err := c.runtime()
	if err != nil {
		return nil, err
	}
	args := []any{limit}
	if after != "" {
		args = []any{after, limit}
	}
	rows, err := rt.pool.Query(ctx, plans.GetInstances(c.cfg.schema, after != ""), args...)
	if err != nil {
		return nil, fmt.Errorf("abay: get instances: %w", err)
	}
	out, err := pgx.CollectRows(rows, scanInstance)
	if err != nil {
		return nil, fmt.Errorf("abay: get instances: %w", err)
	}
	// registrar.ts getInstances: an empty page is the end of the list, unless the instance After
	// names was deleted since the previous page.
	if after != "" && len(out) == 0 {
		var one int
		err := rt.pool.QueryRow(ctx, plans.InstanceExists(c.cfg.schema), after).Scan(&one)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			return nil, invalidArg("GetInstances: After %s names an instance that no longer exists", opts.After)
		case err != nil:
			return nil, fmt.Errorf("abay: get instances: %w", err)
		}
	}
	return out, nil
}

// scanInstance reads one row of plans.GetInstances.
func scanInstance(row pgx.CollectableRow) (Instance, error) {
	var (
		in                           Instance
		name, app                    *string
		pid, heartbeat, crashes      int32
		poolMax, poolTotal, poolIdle *int32
		poolWaiting                  *int32
		workers, config              string
		metricsJSON                  *string
	)
	err := row.Scan(&in.ID, &name, &in.Host, &pid, &in.Version, &in.GoVersion, &app, &heartbeat,
		&in.Supervise, &in.Schedule, &in.Migrate, &in.PersistQueueStats, &in.PersistWarnings,
		&poolMax, &poolTotal, &poolIdle, &poolWaiting, &workers, &metricsJSON, &config,
		&crashes, &in.CrashRestartsSince, &in.StartedOn, &in.HeartbeatOn, &in.StoppedOn, &in.Live)
	if err != nil {
		return in, err
	}
	if name != nil {
		in.Name = *name
	}
	if app != nil {
		in.ApplicationName = *app
	}
	in.PID, in.Heartbeat, in.CrashRestarts = int(pid), time.Duration(heartbeat)*time.Second, int(crashes)
	in.PoolMax, in.PoolTotal, in.PoolIdle, in.PoolWaiting = intPtr(poolMax), intPtr(poolTotal), intPtr(poolIdle), intPtr(poolWaiting)
	var ws []instanceWorkerJSON
	if err := json.Unmarshal([]byte(workers), &ws); err != nil {
		return in, fmt.Errorf("instance %s: workers: %w", in.ID, err)
	}
	in.Workers = make([]InstanceWorker, len(ws))
	for i, w := range ws {
		in.Workers[i] = w.public()
	}
	if metricsJSON != nil {
		in.Metrics = new(InstanceMetrics)
		if err := json.Unmarshal([]byte(*metricsJSON), in.Metrics); err != nil {
			return in, fmt.Errorf("instance %s: metrics: %w", in.ID, err)
		}
	}
	if err := json.Unmarshal([]byte(config), &in.Config); err != nil {
		return in, fmt.Errorf("instance %s: config: %w", in.ID, err)
	}
	return in, nil
}

// public converts a stored worker entry. A timestamp that does not parse is left nil.
func (w instanceWorkerJSON) public() InstanceWorker {
	out := InstanceWorker{
		ID:               w.ID,
		Queue:            w.Queue,
		LocalConcurrency: w.LocalConcurrency,
		BatchSize:        w.BatchSize,
		Active:           w.Active,
		Options:          w.Options,
	}
	if w.PollingIntervalSeconds != nil {
		out.PollingInterval = time.Duration(*w.PollingIntervalSeconds * float64(time.Second))
	}
	parse := func(s *string) *time.Time {
		if s == nil {
			return nil
		}
		t, err := time.Parse(time.RFC3339Nano, *s)
		if err != nil {
			return nil
		}
		return &t
	}
	out.LastFetchedOn, out.LastJobEndedOn, out.LastErrorOn = parse(w.LastFetchedOn), parse(w.LastJobEndedOn), parse(w.LastErrorOn)
	if out.Options == nil {
		out.Options = map[string]any{}
	}
	return out
}

// registry is the component that keeps this client's row in the instance registry (pg-boss's
// Registrar, registrar.ts). Nothing on the job path waits for it. It starts after the other
// components and stops after them (see startOnce).
type registry struct {
	// attempt is the Start attempt the next start registers on, set by startOnce.
	attempt int

	mu  sync.Mutex
	run *registration
}

// registration is one started client's registry work: the row it registered and the goroutine
// that keeps it current. Its fields other than the channels are used by one goroutine at a time:
// start, then the loop.
type registration struct {
	c       *Client
	rt      *runtime
	attempt int
	sampler *metricsSampler

	ctx    context.Context // cancelled when Stop stops waiting for a statement in flight
	cancel context.CancelFunc
	quit   chan struct{} // closed by stop
	done   chan struct{} // closed when the loop has returned

	// startedOn is what the registration returned; zero until one has succeeded, and a heartbeat
	// registers again until then (registrar.ts #beat).
	startedOn time.Time
	// recountAt is when a crash count asked to count again, zero for no recount.
	recountAt time.Time
}

// start registers the row, then starts the heartbeat (registrar.ts start). It never fails: a
// failed registration is reported through OnError and the next heartbeat registers again. With
// Config.RegisterInstance false it does nothing.
func (g *registry) start(c *Client, rt *runtime) error {
	if !c.cfg.registerInstance {
		return nil
	}
	r := &registration{
		c:       c,
		rt:      rt,
		attempt: g.attempt,
		sampler: newMetricsSampler(),
		quit:    make(chan struct{}),
		done:    make(chan struct{}),
	}
	r.ctx, r.cancel = context.WithCancel(rt.ctx)
	r.safely(r.register)
	go r.loop()
	g.mu.Lock()
	g.run = r
	g.mu.Unlock()
	return nil
}

// stop ends the heartbeat, cancelling a statement in flight, then marks the row stopped
// (registrar.ts stop). pg-boss waits for the beat in flight; abay cancels it, so a database that does
// not answer cannot hold Stop for the beat's own timeout. A beat that still lands after the mark
// leaves stopped_on alone. The mark is best effort and silent, as in pg-boss: a row that misses it
// goes quiet after three heartbeats, as a crashed one does. It runs even when ctx has ended, bounded
// by registryStopTimeout.
func (g *registry) stop(ctx context.Context) error {
	g.mu.Lock()
	r := g.run
	g.run = nil
	g.mu.Unlock()
	if r == nil {
		return nil
	}
	close(r.quit)
	r.cancel()
	<-r.done
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), registryStopTimeout)
	defer cancel()
	_, _ = r.rt.pool.Exec(sctx, plans.StopInstance(r.c.cfg.schema), r.c.instanceID)
	return nil
}

// loop beats every Config.InstanceHeartbeat and counts crash restarts again when a count asked
// to. A slow beat is not stacked on: the ticker drops the ticks it misses (registrar.ts #beat).
func (r *registration) loop() {
	defer close(r.done)
	ticker := time.NewTicker(r.c.cfg.instanceHeartbeat)
	defer ticker.Stop()
	recount := time.NewTimer(time.Hour)
	recount.Stop()
	defer recount.Stop()
	for {
		if !r.recountAt.IsZero() {
			// registrar.ts #countCrashRestarts: a second after the row would go quiet, at least a
			// second from now.
			recount.Reset(max(time.Second, time.Until(r.recountAt)+time.Second))
			r.recountAt = time.Time{}
		}
		select {
		case <-r.quit:
			return
		case <-r.ctx.Done():
			return
		case <-ticker.C:
			r.safely(r.beat)
		case <-recount.C:
			r.safely(r.countCrashRestarts)
		}
	}
}

// safely runs one step of the registry with its timeout, reporting its error, or a panic, through
// OnError. An error caused by Stop is not reported.
func (r *registration) safely(step func(ctx context.Context) error) {
	ctx, cancel := context.WithTimeout(r.ctx, registryOpTimeout)
	defer cancel()
	defer func() {
		if p := recover(); p != nil {
			r.c.reportError(&OpError{Op: "instance registry", Err: fmt.Errorf("panic: %v", p)})
		}
	}()
	if err := step(ctx); err != nil && r.ctx.Err() == nil {
		r.c.reportError(err)
	}
}

// register writes the row, counts the crash restarts and prunes this name's dead rows
// (registrar.ts #register). The count runs before the pruning, which keeps the earliest rows' counts
// only if they are already right.
func (r *registration) register(ctx context.Context) error {
	s := r.c.cfg.schema
	vals, err := r.values()
	if err != nil {
		return opError("register instance", "", err)
	}
	var startedOn time.Time
	if err := r.rt.pool.QueryRow(ctx, plans.RegisterInstance(s), vals...).Scan(&startedOn); err != nil {
		return opError("register instance", "", err)
	}
	r.startedOn = startedOn
	if err := r.countCrashRestarts(ctx); err != nil {
		return err
	}
	// A crash-looping process registers once per life, so this is where its dead rows are bounded.
	if _, err := r.rt.pool.Exec(ctx, plans.PruneInstanceLives(s), r.c.instanceID, r.name(), hostname(), plans.InstanceDeadKeptPerName); err != nil {
		return opError("prune instance lives", "", err)
	}
	return nil
}

// beat refreshes the row, or registers it while no registration has succeeded, since the
// heartbeat needs the started_on a registration returns (registrar.ts #beat).
func (r *registration) beat(ctx context.Context) error {
	if r.startedOn.IsZero() {
		return r.register(ctx)
	}
	vals, err := r.values()
	if err != nil {
		return opError("instance heartbeat", "", err)
	}
	if _, err := r.rt.pool.Exec(ctx, plans.HeartbeatInstance(r.c.cfg.schema), append(vals, r.startedOn)...); err != nil {
		return opError("instance heartbeat", "", err)
	}
	return nil
}

// countCrashRestarts counts this instance's crash restarts and, when a row on its name and host
// still reads live without having beaten since this instance started, asks to count again once that
// row would go quiet (registrar.ts #countCrashRestarts).
func (r *registration) countCrashRestarts(ctx context.Context) error {
	s := r.c.cfg.schema
	args := []any{r.c.instanceID, r.name(), hostname(), os.Getpid(), processStart}
	if _, err := r.rt.pool.Exec(ctx, plans.CountCrashRestarts(s), args...); err != nil {
		return opError("count crash restarts", "", err)
	}
	var at *time.Time
	if err := r.rt.pool.QueryRow(ctx, plans.CrashRecountAt(s), args...).Scan(&at); err != nil {
		return opError("count crash restarts", "", err)
	}
	if at != nil {
		r.recountAt = *at
	}
	return nil
}

// name is Config.InstanceName as a parameter: NULL when there is none.
func (r *registration) name() any {
	if r.c.cfg.instanceName == "" {
		return nil
	}
	return r.c.cfg.instanceName
}

// hostname is os.Hostname, or "" when the system will not say.
func hostname() string {
	h, _ := os.Hostname()
	return h
}

// values are the parameters of plans.RegisterInstance, in its column order (registrar.ts #values).
func (r *registration) values() ([]any, error) {
	cfg := r.c.cfg
	st := r.rt.pool.Stat()
	workers, err := json.Marshal(r.c.workers.registryEntries())
	if err != nil {
		return nil, err
	}
	metricsJSON, err := json.Marshal(r.sampler.sample())
	if err != nil {
		return nil, err
	}
	config, err := json.Marshal(r.c.recordedConfig(r.rt, r.attempt))
	if err != nil {
		return nil, err
	}
	return []any{
		r.c.instanceID,
		r.name(),
		hostname(),
		os.Getpid(),
		abayVersion(),
		goruntime.Version(),
		int(cfg.instanceHeartbeat / time.Second),
		cfg.supervise,
		cfg.schedule,
		cfg.migrate,
		cfg.persistQueueStats,
		cfg.persistWarnings,
		int(st.MaxConns()),
		int(st.TotalConns()),
		int(st.IdleConns()),
		nil, // pool_waiting: pgxpool does not count waiting acquires
		string(workers),
		string(metricsJSON),
		string(config),
	}, nil
}

// recordedConfig is the configuration the registry records (registrar.ts RECORDED_OPTIONS and
// #recordedConfig): an allowlist, so a field added later that carries a credential or connection
// detail stays out unless it is added here. The hooks and connection settings never go in.
func (c *Client) recordedConfig(rt *runtime, attempt int) map[string]any {
	cfg := c.cfg
	adapter := "abay"
	if !rt.ownsPool {
		adapter = "caller"
	}
	secs := func(d time.Duration) float64 { return d.Seconds() }
	m := map[string]any{
		"adapter":                     adapter,
		"poolMaxConns":                int(rt.pool.Config().MaxConns),
		"migrate":                     cfg.migrate,
		"createSchema":                cfg.createSchema,
		"supervise":                   cfg.supervise,
		"schedule":                    cfg.schedule,
		"resolveFlows":                cfg.resolveFlows,
		"listenNotify":                cfg.listenNotify,
		"monitorVacuum":               cfg.monitorVacuum,
		"persistQueueStats":           cfg.persistQueueStats,
		"persistWarnings":             cfg.persistWarnings,
		"warningRetentionDays":        cfg.warningRetentionDays,
		"queueStatRetentionDays":      cfg.queueStatRetentionDays,
		"reindex":                     cfg.reindex,
		"warningQueueSize":            cfg.warningQueueSize,
		"startAttempts":               cfg.startAttempts,
		"superviseIntervalSeconds":    secs(cfg.superviseInterval),
		"monitorIntervalSeconds":      secs(cfg.monitorInterval),
		"maintenanceIntervalSeconds":  secs(cfg.maintenanceInterval),
		"slowQueryWarningSeconds":     secs(cfg.slowQueryWarning),
		"reindexIntervalSeconds":      secs(cfg.reindexInterval),
		"queueCacheIntervalSeconds":   secs(cfg.queueCacheInterval),
		"cronMonitorIntervalSeconds":  secs(cfg.cronMonitorInterval),
		"clockMonitorIntervalSeconds": secs(cfg.clockMonitorInterval),
		"flowIntervalSeconds":         secs(cfg.flowInterval),
		"stopTimeoutSeconds":          secs(cfg.stopTimeout),
		"instanceHeartbeatSeconds":    secs(cfg.instanceHeartbeat),
	}
	if o := cfg.reindexOptions; o != (ReindexOptions{}) {
		ro := map[string]any{}
		if o.MinPages != nil {
			ro["minPages"] = *o.MinPages
		}
		if o.MaxEntriesPerPage != 0 {
			ro["maxEntriesPerPage"] = o.MaxEntriesPerPage
		}
		if o.MinSizeRatio != nil {
			ro["minSizeRatio"] = *o.MinSizeRatio
		}
		if o.MaxIndexBytes != 0 {
			ro["maxIndexBytes"] = o.MaxIndexBytes
		}
		m["reindexOptions"] = ro
	}
	if attempt > 1 {
		m["startAttempt"] = attempt
	}
	return m
}

// registryEntries is one entry per Work call of the running workers, its workers folded together:
// jobs in hand summed, the latest times kept (registrar.ts #workers). Entries are in queue, then
// id, order.
func (m *workerManager) registryEntries() []instanceWorkerJSON {
	g := m.current()
	if g == nil {
		return []instanceWorkerJSON{}
	}
	byWork := map[string]*instanceWorkerJSON{}
	latest := map[string]*[3]int64{}
	for _, w := range g.match(func(*worker) bool { return true }) {
		e := byWork[w.workID]
		if e == nil {
			e = &instanceWorkerJSON{
				ID:        w.workID,
				Queue:     w.queue,
				BatchSize: w.spec.fetch.limit,
				Options:   recordedWorkOptions(w.opts),
			}
			if p := w.opts.PollingInterval; p != 0 {
				e.PollingIntervalSeconds = ptrFloat(p.Seconds())
			}
			byWork[w.workID] = e
			latest[w.workID] = &[3]int64{}
		}
		e.LocalConcurrency++
		e.Active += int(w.stats.active.Load())
		l := latest[w.workID]
		l[0] = max(l[0], w.stats.fetchedOn.Load())
		l[1] = max(l[1], w.stats.endedOn.Load())
		l[2] = max(l[2], w.stats.erroredOn.Load())
	}
	iso := func(n int64) *string {
		if n == 0 {
			return nil
		}
		s := time.Unix(0, n).UTC().Format(isoMillis)
		return &s
	}
	out := make([]instanceWorkerJSON, 0, len(byWork))
	for _, id := range slices.Sorted(maps.Keys(byWork)) {
		e, l := byWork[id], latest[id]
		e.LastFetchedOn, e.LastJobEndedOn, e.LastErrorOn = iso(l[0]), iso(l[1]), iso(l[2])
		out = append(out, *e)
	}
	slices.SortStableFunc(out, func(a, b instanceWorkerJSON) int { return cmp.Compare(a.Queue, b.Queue) })
	return out
}

// recordedWorkOptions are the WorkOptions a Work call set, besides the batch size and polling
// interval the entry keeps as fields, by pg-boss's names (registrar.ts RECORDED_WORK_OPTIONS).
// Group tiers are names, never job data.
func recordedWorkOptions(o WorkOptions) map[string]any {
	m := map[string]any{}
	if o.IncludeMetadata {
		m["includeMetadata"] = true
	}
	if o.MinPriority != nil {
		m["minPriority"] = *o.MinPriority
	}
	if o.MaxPriority != nil {
		m["maxPriority"] = *o.MaxPriority
	}
	if o.NotifyPollingInterval != 0 {
		m["notifyPollingIntervalSeconds"] = o.NotifyPollingInterval.Seconds()
	}
	if o.HeartbeatRefresh != 0 {
		m["heartbeatRefreshSeconds"] = o.HeartbeatRefresh.Seconds()
	}
	group := func(g *GroupLimit) map[string]any {
		out := map[string]any{"default": g.Default}
		if len(g.Tiers) > 0 {
			out["tiers"] = g.Tiers
		}
		return out
	}
	if o.GroupConcurrency != nil {
		m["groupConcurrency"] = group(o.GroupConcurrency)
	}
	if o.LocalGroupConcurrency != nil {
		m["localGroupConcurrency"] = group(o.LocalGroupConcurrency)
	}
	return m
}
