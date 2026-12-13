package api

import (
	"context"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"time"

	"evcharge/internal/metrics"
)

var processStart = time.Now()

// opsHealth feeds the operator's System tab: the raw counters and gauges
// from the metrics registry, plus a few process facts. The page polls it
// and turns the change between two polls into rates and percentiles, so
// the server keeps no history of its own.
func (s *Server) opsHealth(w http.ResponseWriter, r *http.Request) {
	snap := metrics.Default.Snapshot()
	for k := range snap {
		if !strings.HasPrefix(k, "evcharge_") {
			delete(snap, k)
		}
	}
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	writeJSON(w, 200, map[string]any{
		"now":        time.Now(),
		"started_at": processStart,
		"goroutines": runtime.NumGoroutine(),
		"heap_mb":    float64(mem.HeapAlloc) / (1 << 20),
		"metrics":    snap,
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
