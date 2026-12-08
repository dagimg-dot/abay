package abay

import (
	"math"
	"os"
	goruntime "runtime"
	"runtime/debug"
	"runtime/metrics"
	"strconv"
	"strings"
	"time"
)

// InstanceMetrics is what the registry records about the Go process on each heartbeat. pg-boss
// records its Node process (nurse.ts): CPU against the container's quota, memory against the
// container's limit, and the event loop's delay. abay records the Go runtime's counterparts. A
// figure the platform does not provide is nil. Rates cover the time since the previous heartbeat,
// so they are nil in the row written at Start.
type InstanceMetrics struct {
	// CPU is the CPU cores the process used since the previous heartbeat (user and system time
	// from getrusage). Nil on the first sample, and off Linux, macOS and FreeBSD.
	CPU *float64 `json:"cpu"`

	// CPULimit is the cores the process may use: GOMAXPROCS, which since Go 1.25 follows the
	// container's CPU quota on Linux.
	CPULimit float64 `json:"cpuLimit"`

	// RSS is the resident set size in bytes, from /proc/self/statm. Nil off Linux.
	RSS *int64 `json:"rss"`

	// HeapUsed is the bytes held by heap objects, live and not yet swept
	// (/memory/classes/heap/objects:bytes).
	HeapUsed *int64 `json:"heapUsed"`

	// HeapLimit is the Go runtime's soft memory limit (GOMEMLIMIT or debug.SetMemoryLimit) in
	// bytes. Nil when none is set.
	HeapLimit *int64 `json:"heapLimit"`

	// Goroutines is the number of live goroutines.
	Goroutines int `json:"goroutines"`

	// SchedLatency and SchedLatencyMax are how long runnable goroutines waited for a thread since
	// the previous heartbeat, p99 and worst, in milliseconds (/sched/latencies:seconds). Each is a
	// bucket bound of the runtime's histogram. This is Go's counterpart of Node's event loop
	// delay. Nil on the first sample and when no goroutine was scheduled.
	SchedLatency    *float64 `json:"schedLatency"`
	SchedLatencyMax *float64 `json:"schedLatencyMax"`
}

// Names of the runtime/metrics samples the sampler reads.
const (
	metricHeapObjects   = "/memory/classes/heap/objects:bytes"
	metricSchedLatency  = "/sched/latencies:seconds"
	metricGoroutineSize = "/sched/goroutines:goroutines"
)

// metricsSampler takes the process's figures on each heartbeat (abay's counterpart of pg-boss's
// Nurse, nurse.ts). It keeps the previous sample's cumulative counters, so the rates cover the
// time between two heartbeats. It is used by one goroutine at a time.
type metricsSampler struct {
	samples []metrics.Sample

	// at, cpu and sched are the previous sample: when it was taken, the process CPU time, and the
	// scheduling latency histogram's counts. at is zero before the first sample.
	at    time.Time
	cpu   time.Duration
	cpuOK bool
	sched []uint64
}

func newMetricsSampler() *metricsSampler {
	return &metricsSampler{samples: []metrics.Sample{
		{Name: metricHeapObjects},
		{Name: metricSchedLatency},
		{Name: metricGoroutineSize},
	}}
}

// sample takes the figures now. Nothing in it fails: a figure that cannot be read is nil.
func (m *metricsSampler) sample() InstanceMetrics {
	now := time.Now()
	metrics.Read(m.samples)
	out := InstanceMetrics{
		CPULimit:   float64(goruntime.GOMAXPROCS(0)),
		Goroutines: goruntime.NumGoroutine(),
	}
	if v := m.samples[0].Value; v.Kind() == metrics.KindUint64 {
		out.HeapUsed = ptrInt64(int64(min(v.Uint64(), math.MaxInt64)))
	}
	if limit := debug.SetMemoryLimit(-1); limit != math.MaxInt64 {
		out.HeapLimit = ptrInt64(limit)
	}
	out.RSS = residentBytes()

	cpu, cpuOK := processCPUTime()
	var hist *metrics.Float64Histogram
	if v := m.samples[1].Value; v.Kind() == metrics.KindFloat64Histogram {
		hist = v.Float64Histogram()
	}
	if !m.at.IsZero() {
		if elapsed := now.Sub(m.at); cpuOK && m.cpuOK && elapsed > 0 {
			out.CPU = ptrFloat(round3(float64(cpu-m.cpu) / float64(elapsed)))
		}
		if hist != nil && len(m.sched) == len(hist.Counts) {
			out.SchedLatency, out.SchedLatencyMax = latencyOver(hist, m.sched)
		}
	}
	m.at, m.cpu, m.cpuOK = now, cpu, cpuOK
	if hist != nil {
		m.sched = append(m.sched[:0], hist.Counts...)
	}
	return out
}

// latencyOver reads the p99 and the worst latency, in milliseconds, of the observations hist holds
// beyond prev. A bucket stands for its upper bound, or its lower bound when that is infinite.
func latencyOver(hist *metrics.Float64Histogram, prev []uint64) (p99, worst *float64) {
	var total uint64
	diff := make([]uint64, len(hist.Counts))
	for i, n := range hist.Counts {
		diff[i] = n - prev[i]
		total += diff[i]
	}
	if total == 0 {
		return nil, nil
	}
	bound := func(i int) float64 {
		b := hist.Buckets[i+1]
		if math.IsInf(b, 1) {
			b = hist.Buckets[i]
		}
		return round3(b * 1000)
	}
	want := uint64(math.Ceil(float64(total) * 0.99))
	var seen uint64
	for i, n := range diff {
		seen += n
		if seen >= want {
			p99 = ptrFloat(bound(i))
			break
		}
	}
	for i := len(diff) - 1; i >= 0; i-- {
		if diff[i] > 0 {
			worst = ptrFloat(bound(i))
			break
		}
	}
	return p99, worst
}

// residentBytes reads the resident set size from /proc/self/statm, or returns nil where there is
// no such file.
func residentBytes() *int64 {
	b, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		return nil
	}
	fields := strings.Fields(string(b))
	if len(fields) < 2 {
		return nil
	}
	pages, err := strconv.ParseInt(fields[1], 10, 64)
	if err != nil {
		return nil
	}
	return ptrInt64(pages * int64(os.Getpagesize()))
}

func round3(f float64) float64 { return math.Round(f*1000) / 1000 }

func ptrInt64(v int64) *int64     { return &v }
func ptrFloat(v float64) *float64 { return &v }
