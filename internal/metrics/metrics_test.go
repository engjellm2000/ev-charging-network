package metrics

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestExpositionFormat(t *testing.T) {
	c := NewCounter("t_requests_total", "Requests.", "route", "code")
	c.Inc("GET /a", "200")
	c.Add(2, "GET /a", "200")
	c.Inc(`GET /"b"`, "500")
	h := NewHistogram("t_latency_seconds", "Latency.", []float64{0.1, 1}, "route")
	h.Observe(0.05, "x")
	h.Observe(0.5, "x")
	h.Observe(3, "x")
	NewGaugeFunc("t_depth", "Depth.", func() float64 { return 7 })

	rec := httptest.NewRecorder()
	Default.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	out := rec.Body.String()
	for _, want := range []string{
		"# TYPE t_requests_total counter",
		`t_requests_total{route="GET /a",code="200"} 3`,
		`t_requests_total{route="GET /\"b\"",code="500"} 1`,
		`t_latency_seconds_bucket{route="x",le="0.1"} 1`,
		`t_latency_seconds_bucket{route="x",le="1"} 2`,
		`t_latency_seconds_bucket{route="x",le="+Inf"} 3`,
		`t_latency_seconds_sum{route="x"} 3.55`,
		`t_latency_seconds_count{route="x"} 3`,
		"t_depth 7",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in:\n%s", want, out)
		}
	}
}
