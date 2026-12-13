package api

import (
	"context"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"time"

	"evcharge/internal/app"
	"evcharge/internal/cluster"
)

var processStart = time.Now()

// opsHealth feeds the operator's System tab: counters and gauges summed
// over every running instance (each reports its own every few seconds),
// the instances themselves, and a few facts about this process. The page
// polls it and turns the change between two polls into rates and
// percentiles, so the server keeps no history of its own.
func (s *Server) opsHealth(w http.ResponseWriter, r *http.Request) {
	own := app.OwnMetrics()
	nodes, err := cluster.Instances(r.Context(), s.App.DB)
	if err != nil {
		fail(w, err)
		return
	}
	total := map[string]float64{}
	type nodeView struct {
		cluster.Instance
		Requests   float64 `json:"requests"`
		Errors     float64 `json:"errors"`
		Goroutines float64 `json:"goroutines"`
		HeapMB     float64 `json:"heap_mb"`
		This       bool    `json:"this"`
	}
	views := make([]nodeView, 0, len(nodes))
	for _, n := range nodes {
		v := nodeView{Instance: n, This: n.ID == s.App.Node.ID,
			Goroutines: n.Metrics["process_goroutines"], HeapMB: n.Metrics["process_heap_bytes"] / (1 << 20)}
		for k, x := range n.Metrics {
			if strings.HasPrefix(k, "evcharge_") {
				total[k] += x
			}
			if strings.HasPrefix(k, "evcharge_http_requests_total{") {
				v.Requests += x
				if strings.Contains(k, `code="5`) {
					v.Errors += x
				}
			}
		}
		views = append(views, v)
	}
	if len(nodes) == 0 {
		total = own // no heartbeat yet (just started)
	}
	// The queue gauge is read from the database, so every instance reports
	// the same number: take it once instead of summing it.
	for k, x := range own {
		if strings.HasPrefix(k, app.SharedGaugePrefix) {
			total[k] = x
		}
	}
	for k := range total {
		if !strings.HasPrefix(k, "evcharge_") {
			delete(total, k)
		}
	}
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	writeJSON(w, 200, map[string]any{
		"now":        time.Now(),
		"started_at": processStart,
		"goroutines": runtime.NumGoroutine(),
		"heap_mb":    float64(mem.HeapAlloc) / (1 << 20),
		"metrics":    total,
		"instances":  views,
		"this":       s.App.Node.ID,
	})
}

// ---- health and shutdown --------------------------------------------------

// shutdown is closed by BeginShutdown. Long-lived streams watch it, and
// /readyz starts failing so a load balancer stops sending new traffic.
type shutdown struct {
	once sync.Once
	ch   chan struct{}
}

// BeginShutdown marks the server as draining: /readyz answers 503 and the
// live feeds end, so http.Server.Shutdown isn't held open by streams that
// never finish on their own.
func (s *Server) BeginShutdown() {
	s.stop.once.Do(func() { close(s.stop.ch) })
}

func (s *Server) draining() bool {
	select {
	case <-s.stop.ch:
		return true
	default:
		return false
	}
}

// healthz is liveness: the process is up and serving HTTP. It deliberately
// doesn't check the database, so an outage there doesn't get every app
// instance restarted.
func (s *Server) healthz(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, map[string]string{"status": "ok"})
}

// readyz is readiness: send traffic here only if the database answers and
// the server isn't shutting down.
func (s *Server) readyz(w http.ResponseWriter, r *http.Request) {
	checks := map[string]string{"database": "ok", "shutdown": "no"}
	code := 200
	if s.draining() {
		checks["shutdown"] = "in progress"
		code = http.StatusServiceUnavailable
	}
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.App.DB.Ping(ctx); err != nil {
		checks["database"] = err.Error()
		code = http.StatusServiceUnavailable
	}
	writeJSON(w, code, checks)
}
