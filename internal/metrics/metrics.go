// Package metrics is a small Prometheus-compatible metrics registry:
// counters, histograms and gauges with labels, exposed in the Prometheus
// text format at /metrics.
//
// It is hand-written (about 200 lines) rather than pulled from
// client_golang to keep the binary dependency-light and to show what the
// format actually is: one "name{labels} value" line per series, plus
// cumulative "_bucket{le=...}" lines for histograms.
package metrics

import (
	"fmt"
	"io"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

type collector interface {
	write(w io.Writer)
}

type Registry struct {
	mu   sync.Mutex
	list []collector
}

// Default is the process-wide registry that the packages register into.
var Default = &Registry{}

func (r *Registry) add(c collector) {
	r.mu.Lock()
	r.list = append(r.list, c)
	r.mu.Unlock()
}

// Handler serves every registered metric.
func (r *Registry) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		r.mu.Lock()
		list := append([]collector(nil), r.list...)
		r.mu.Unlock()
		for _, c := range list {
			c.write(w)
		}
	})
}

// Snapshot returns every series as "name{labels}" -> value, the same
// numbers /metrics shows. The operator dashboard uses it.
func (r *Registry) Snapshot() map[string]float64 {
	var b strings.Builder
	r.mu.Lock()
	list := append([]collector(nil), r.list...)
	r.mu.Unlock()
	for _, c := range list {
		c.write(&b)
	}
	out := map[string]float64{}
	for _, line := range strings.Split(b.String(), "\n") {
		if line == "" || line[0] == '#' {
			continue
		}
		i := strings.LastIndexByte(line, ' ')
		if v, err := strconv.ParseFloat(line[i+1:], 64); err == nil {
			out[line[:i]] = v
		}
	}
	return out
}

// ---- label handling -------------------------------------------------------

type meta struct {
	name, help, kind string
	labels           []string
}

func (m meta) header(w io.Writer) {
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n", m.name, m.help, m.name, m.kind)
}

func key(values []string) string { return strings.Join(values, "\xff") }

func (m meta) labelString(values []string, extra ...string) string {
	if len(values) != len(m.labels) {
		panic(fmt.Sprintf("metric %s: want %d label values, got %d", m.name, len(m.labels), len(values)))
	}
	var parts []string
	for i, l := range m.labels {
		parts = append(parts, l+`="`+escape(values[i])+`"`)
	}
	for i := 0; i+1 < len(extra); i += 2 {
		parts = append(parts, extra[i]+`="`+extra[i+1]+`"`)
	}
	if len(parts) == 0 {
		return ""
	}
	return "{" + strings.Join(parts, ",") + "}"
}

func escape(s string) string {
	return strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`).Replace(s)
}

func num(f float64) string {
	if math.IsInf(f, 1) {
		return "+Inf"
	}
	return strconv.FormatFloat(f, 'g', -1, 64)
}

// ---- counter --------------------------------------------------------------

type CounterVec struct {
	meta
	mu     sync.RWMutex
	series map[string]*counterSeries
}

type counterSeries struct {
	values []string
	bits   atomic.Uint64 // float64 bits
}

func NewCounter(name, help string, labels ...string) *CounterVec {
	c := &CounterVec{meta: meta{name, help, "counter", labels}, series: map[string]*counterSeries{}}
	Default.add(c)
	return c
}

func (c *CounterVec) get(values []string) *counterSeries {
	k := key(values)
	c.mu.RLock()
	s := c.series[k]
	c.mu.RUnlock()
	if s != nil {
		return s
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if s = c.series[k]; s == nil {
		c.labelString(values) // validates the count
		s = &counterSeries{values: append([]string(nil), values...)}
		c.series[k] = s
	}
	return s
}

func (c *CounterVec) Inc(labels ...string) { c.Add(1, labels...) }

func (c *CounterVec) Add(v float64, labels ...string) {
	s := c.get(labels)
	for {
		old := s.bits.Load()
		if s.bits.CompareAndSwap(old, math.Float64bits(math.Float64frombits(old)+v)) {
			return
		}
	}
}

// Value reads one series (for tests and the dashboard).
func (c *CounterVec) Value(labels ...string) float64 {
	return math.Float64frombits(c.get(labels).bits.Load())
}

func (c *CounterVec) write(w io.Writer) {
	c.header(w)
	for _, s := range c.sorted() {
		fmt.Fprintf(w, "%s%s %s\n", c.name, c.labelString(s.values), num(math.Float64frombits(s.bits.Load())))
	}
}

func (c *CounterVec) sorted() []*counterSeries {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]*counterSeries, 0, len(c.series))
	for _, s := range c.series {
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool { return key(out[i].values) < key(out[j].values) })
	return out
}

// ---- histogram ----------------------------------------------------------------

// DefBuckets suits request latencies in seconds: 1 ms to 10 s.
var DefBuckets = []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10}

type HistogramVec struct {
	meta
	buckets []float64
	mu      sync.RWMutex
	series  map[string]*histSeries
}

type histSeries struct {
	values []string
	mu     sync.Mutex
	counts []uint64 // per bucket, not cumulative; last is +Inf
	sum    float64
	count  uint64
}

func NewHistogram(name, help string, buckets []float64, labels ...string) *HistogramVec {
	h := &HistogramVec{meta: meta{name, help, "histogram", labels}, buckets: buckets, series: map[string]*histSeries{}}
	Default.add(h)
	return h
}

func (h *HistogramVec) get(values []string) *histSeries {
	k := key(values)
	h.mu.RLock()
	s := h.series[k]
	h.mu.RUnlock()
	if s != nil {
		return s
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if s = h.series[k]; s == nil {
		h.labelString(values)
		s = &histSeries{values: append([]string(nil), values...), counts: make([]uint64, len(h.buckets)+1)}
		h.series[k] = s
	}
	return s
}

func (h *HistogramVec) Observe(v float64, labels ...string) {
	s := h.get(labels)
	i := sort.SearchFloat64s(h.buckets, v) // first bucket with bound >= v
	s.mu.Lock()
	s.counts[i]++
	s.sum += v
	s.count++
	s.mu.Unlock()
}

func (h *HistogramVec) write(w io.Writer) {
	h.header(w)
	h.mu.RLock()
	list := make([]*histSeries, 0, len(h.series))
	for _, s := range h.series {
		list = append(list, s)
	}
	h.mu.RUnlock()
	sort.Slice(list, func(i, j int) bool { return key(list[i].values) < key(list[j].values) })
	for _, s := range list {
		s.mu.Lock()
		var cum uint64
		for i, b := range append(append([]float64(nil), h.buckets...), math.Inf(1)) {
			cum += s.counts[i]
			fmt.Fprintf(w, "%s_bucket%s %d\n", h.name, h.labelString(s.values, "le", num(b)), cum)
		}
		fmt.Fprintf(w, "%s_sum%s %s\n%s_count%s %d\n", h.name, h.labelString(s.values), num(s.sum),
			h.name, h.labelString(s.values), s.count)
		s.mu.Unlock()
	}
}

// ---- gauge ----------------------------------------------------------------------

// GaugeFunc reports values computed at scrape time, such as queue depth
// or pool size. fn returns one value per label set.
type GaugeFunc struct {
	meta
	fn func() map[string]float64 // key: label values joined by "\xff"
}

// NewGaugeFunc registers a gauge with no labels.
func NewGaugeFunc(name, help string, fn func() float64) {
	Default.add(&GaugeFunc{meta{name, help, "gauge", nil}, func() map[string]float64 { return map[string]float64{"": fn()} }})
}

// NewGaugeVecFunc registers a gauge whose fn returns label value -> value
// for a single label.
func NewGaugeVecFunc(name, help, label string, fn func() map[string]float64) {
	Default.add(&GaugeFunc{meta{name, help, "gauge", []string{label}}, fn})
}

func (g *GaugeFunc) write(w io.Writer) {
	vals := g.fn()
	if vals == nil {
		return
	}
	g.header(w)
	keys := make([]string, 0, len(vals))
	for k := range vals {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		var lv []string
		if len(g.labels) > 0 {
			lv = []string{k}
		}
		fmt.Fprintf(w, "%s%s %s\n", g.name, g.labelString(lv), num(vals[k]))
	}
}
