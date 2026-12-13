// Package api is the HTTP layer: JSON endpoints, a server-sent-events feed
// of live charger status, and the embedded dashboard.
package api

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"evcharge/internal/app"
	"evcharge/internal/booking"
	"evcharge/internal/jobs"
	"evcharge/internal/planner"
	"evcharge/internal/roadgraph"
	"evcharge/internal/telemetry"
	"evcharge/internal/trip"
)

type Server struct {
	App    *app.App
	Static fs.FS
}

func (s *Server) Routes() http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("GET /api/graph", s.graph)
	m.HandleFunc("GET /api/stations", s.stations)
	m.HandleFunc("GET /api/drivers", s.drivers)

	m.HandleFunc("GET /api/bookings", s.listBookings)
	m.HandleFunc("POST /api/bookings", s.createBooking)
	m.HandleFunc("POST /api/bookings/{id}/pay", s.payBooking)
	m.HandleFunc("POST /api/bookings/{id}/cancel", s.cancelBooking)

	m.HandleFunc("POST /api/route", s.route)
	m.HandleFunc("POST /api/trips", s.planTrip)
	m.HandleFunc("GET /api/trips", s.listTrips)
	m.HandleFunc("GET /api/trips/{id}", s.getTrip)
	m.HandleFunc("POST /api/trips/{id}/pay", s.payTrip)
	m.HandleFunc("POST /api/trips/{id}/cancel", s.cancelTrip)
	m.HandleFunc("POST /api/trips/{id}/fault-next-stop", s.faultNextStop)

	m.HandleFunc("POST /api/chargers/{id}/overheat", s.overheat)
	m.HandleFunc("POST /api/chargers/{id}/cool", s.cool)
	m.HandleFunc("GET /api/chargers/{id}/series", s.series)
	m.HandleFunc("GET /api/live", s.live)
	m.HandleFunc("GET /api/telemetry/partitions", s.partitions)
	m.HandleFunc("GET /api/reports/daily", s.dailyReport)

	m.HandleFunc("GET /api/jobs", s.listJobs)
	m.HandleFunc("GET /api/workflows", s.listWorkflows)
	m.HandleFunc("POST /api/workflows/nightly", s.runNightly)
	m.HandleFunc("GET /api/audit", s.audit)
	m.HandleFunc("POST /api/lab/booking-race", s.lab)

	m.Handle("GET /", http.FileServerFS(s.Static))
	return logRequests(m)
}

// --- helpers ---------------------------------------------------------------

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// fail maps domain errors to HTTP status codes.
func fail(w http.ResponseWriter, err error) {
	code := http.StatusInternalServerError
	switch {
	case errors.Is(err, booking.ErrSlotTaken), errors.Is(err, booking.ErrBadState),
		errors.Is(err, booking.ErrChargerUnusable):
		code = http.StatusConflict
	case errors.Is(err, booking.ErrNotFound), errors.Is(err, trip.ErrNotFound), errors.Is(err, pgx.ErrNoRows):
		code = http.StatusNotFound
	case errors.Is(err, planner.ErrUnreachable), errors.Is(err, roadgraph.ErrNoPath):
		code = http.StatusUnprocessableEntity
	case errors.Is(err, errBadRequest), errors.Is(err, booking.ErrBadSlot):
		code = http.StatusBadRequest
	}
	if code == http.StatusInternalServerError {
		slog.Error("request failed", "err", err)
	}
	writeJSON(w, code, map[string]string{"error": err.Error()})
}

var errBadRequest = errors.New("bad request")

func decode(r *http.Request, v any) error {
	dec := json.NewDecoder(http.MaxBytesReader(nil, r.Body, 1<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return errors.Join(errBadRequest, err)
	}
	return nil
}

func pathID(r *http.Request) (int64, error) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		return 0, errors.Join(errBadRequest, err)
	}
	return id, nil
}

func qInt(r *http.Request, k string, def int) int {
	if v, err := strconv.Atoi(r.URL.Query().Get(k)); err == nil {
		return v
	}
	return def
}

// actor is who the audit log records. A real app would take it from auth.
func actor(r *http.Request) string {
	if a := r.Header.Get("X-Actor"); a != "" {
		return "api:" + a
	}
	return "api:anonymous"
}

func logRequests(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		h.ServeHTTP(w, r)
		if strings.HasPrefix(r.URL.Path, "/api/") && r.URL.Path != "/api/live" && r.Method != http.MethodGet {
			slog.Info("http", "method", r.Method, "path", r.URL.Path, "took", time.Since(start).Round(time.Millisecond))
		}
	})
}

// --- network ---------------------------------------------------------------

func (s *Server) graph(w http.ResponseWriter, r *http.Request) {
	g := s.App.Graph
	type edge struct {
		A, B  int
		Speed float64
		Class int
	}
	// Send each road once: a two-way road appears as a pair of directed
	// edges, so skip the second of the pair. One-way roads are always sent.
	var edges []edge
	for _, e := range g.Edges() {
		if e.From > e.To && hasEdge(g, e.To, e.From) {
			continue
		}
		edges = append(edges, edge{e.From, e.To, e.SpeedKmh, e.Class})
	}
	var name, source string
	places := json.RawMessage("[]")
	_ = s.App.DB.QueryRow(r.Context(), `SELECT name, source, places FROM road_map`).Scan(&name, &source, &places)
	writeJSON(w, 200, map[string]any{"nodes": g.Nodes, "edges": edges, "name": name, "source": source, "places": places})
}

func hasEdge(g *roadgraph.Graph, a, b int) bool {
	for _, e := range g.Adj[a] {
		if e.To == b {
			return true
		}
	}
	return false
}

type chargerView struct {
	ID           int     `json:"id"`
	Label        string  `json:"label"`
	MaxKW        float64 `json:"max_kw"`
	Status       string  `json:"status"`
	Health       string  `json:"health"`
	BookedNow    bool    `json:"booked_now"`
	NextBookings int     `json:"next_bookings"` // live bookings in the next 4h
}

type stationView struct {
	ID       int           `json:"id"`
	Name     string        `json:"name"`
	Node     int           `json:"node"`
	X        float64       `json:"x"`
	Y        float64       `json:"y"`
	Chargers []chargerView `json:"chargers"`
}

func (s *Server) loadStations(ctx context.Context) ([]stationView, error) {
	rows, err := s.App.DB.Query(ctx, `
		SELECT s.id, s.name, s.node_id, c.id, c.label, c.max_kw, c.status, c.health,
		       EXISTS (SELECT 1 FROM bookings b WHERE b.charger_id = c.id
		               AND b.status IN ('pending_payment','confirmed') AND b.slot @> now()),
		       (SELECT count(*) FROM bookings b WHERE b.charger_id = c.id
		               AND b.status IN ('pending_payment','confirmed')
		               AND b.slot && tstzrange(now(), now() + interval '4 hours'))
		FROM stations s JOIN chargers c ON c.station_id = s.id
		ORDER BY s.id, c.label`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []stationView
	for rows.Next() {
		var sv stationView
		var c chargerView
		if err := rows.Scan(&sv.ID, &sv.Name, &sv.Node, &c.ID, &c.Label, &c.MaxKW, &c.Status, &c.Health,
			&c.BookedNow, &c.NextBookings); err != nil {
			return nil, err
		}
		if len(out) == 0 || out[len(out)-1].ID != sv.ID {
			n := s.App.Graph.Nodes[sv.Node]
			sv.X, sv.Y = n.X, n.Y
			out = append(out, sv)
		}
		out[len(out)-1].Chargers = append(out[len(out)-1].Chargers, c)
	}
	return out, rows.Err()
}

func (s *Server) stations(w http.ResponseWriter, r *http.Request) {
	st, err := s.loadStations(r.Context())
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, 200, st)
}

func (s *Server) drivers(w http.ResponseWriter, r *http.Request) {
	rows, err := s.App.DB.Query(r.Context(), `SELECT id, name, email, battery_kwh, kwh_per_km FROM drivers ORDER BY id`)
	if err != nil {
		fail(w, err)
		return
	}
	type driver struct {
		ID       int     `json:"id"`
		Name     string  `json:"name"`
		Email    string  `json:"email"`
		Battery  float64 `json:"battery_kwh"`
		KWhPerKm float64 `json:"kwh_per_km"`
	}
	out, err := pgx.CollectRows(rows, pgx.RowToStructByPos[driver])
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, 200, out)
}

// --- bookings --------------------------------------------------------------

func (s *Server) listBookings(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	out, err := s.App.Bookings.List(r.Context(), booking.Filter{
		DriverID: qInt(r, "driver_id", 0), ChargerID: qInt(r, "charger_id", 0),
		TripID: int64(qInt(r, "trip_id", 0)), Live: q.Get("live") == "true", Limit: qInt(r, "limit", 100),
	})
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, 200, out)
}

func (s *Server) createBooking(w http.ResponseWriter, r *http.Request) {
	var req booking.Request
	if err := decode(r, &req); err != nil {
		fail(w, err)
		return
	}
	b, err := s.App.Bookings.Create(r.Context(), actor(r), req)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, 201, b)
}

func (s *Server) payBooking(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		fail(w, err)
		return
	}
	b, err := s.App.Bookings.Pay(r.Context(), actor(r), id)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, 200, b)
}

func (s *Server) cancelBooking(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		fail(w, err)
		return
	}
	b, err := s.App.Bookings.Cancel(r.Context(), actor(r), id, "cancelled by driver")
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, 200, b)
}

// --- routing and trips -----------------------------------------------------

// route compares plain Dijkstra and A* on the same query.
func (s *Server) route(w http.ResponseWriter, r *http.Request) {
	var req struct {
		From int `json:"from"`
		To   int `json:"to"`
	}
	if err := decode(r, &req); err != nil {
		fail(w, err)
		return
	}
	g := s.App.Graph
	if req.From < 0 || req.From >= len(g.Nodes) || req.To < 0 || req.To >= len(g.Nodes) {
		fail(w, errors.Join(errBadRequest, errors.New("unknown node")))
		return
	}
	t0 := time.Now()
	d, err := g.Dijkstra(req.From, req.To)
	td := time.Since(t0)
	if err != nil {
		fail(w, err)
		return
	}
	t0 = time.Now()
	a, _ := g.AStar(req.From, req.To)
	ta := time.Since(t0)
	writeJSON(w, 200, map[string]any{
		"dijkstra": map[string]any{"path": d, "micros": td.Microseconds()},
		"astar":    map[string]any{"path": a, "micros": ta.Microseconds()},
	})
}

func (s *Server) planTrip(w http.ResponseWriter, r *http.Request) {
	var req trip.PlanRequest
	if err := decode(r, &req); err != nil {
		fail(w, err)
		return
	}
	t, plan, err := s.App.Trips.PlanAndBook(r.Context(), actor(r), req)
	if err != nil {
		fail(w, err)
		return
	}
	if req.DryRun {
		writeJSON(w, 200, map[string]any{"plan": plan})
		return
	}
	full, err := s.App.Trips.Get(r.Context(), t.ID)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, 201, full)
}

func (s *Server) listTrips(w http.ResponseWriter, r *http.Request) {
	out, err := s.App.Trips.List(r.Context(), qInt(r, "limit", 20))
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, 200, out)
}

func (s *Server) getTrip(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		fail(w, err)
		return
	}
	t, err := s.App.Trips.Get(r.Context(), id)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, 200, t)
}

func (s *Server) payTrip(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		fail(w, err)
		return
	}
	n, err := s.App.Trips.PayAll(r.Context(), actor(r), id)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, 200, map[string]int64{"confirmed": n})
}

func (s *Server) cancelTrip(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		fail(w, err)
		return
	}
	if err := s.App.Trips.Cancel(r.Context(), actor(r), id); err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, 200, map[string]string{"status": "cancelled"})
}

// faultNextStop makes the charger of the trip's next charging stop overheat
// in the simulator. Nothing else is touched: the telemetry pipeline has to
// notice, the job has to cancel the booking, and the trip has to re-plan.
func (s *Server) faultNextStop(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		fail(w, err)
		return
	}
	t, err := s.App.Trips.Get(r.Context(), id)
	if err != nil {
		fail(w, err)
		return
	}
	now := time.Now()
	for _, st := range t.Plan.Stops {
		if st.End.After(now) {
			s.App.Simulator.Overheat(st.ChargerID, 4*time.Minute)
			writeJSON(w, 200, map[string]any{"charger_id": st.ChargerID, "station": st.StationName,
				"message": "charger is heating up; telemetry should flag it within ~30-40 s"})
			return
		}
	}
	fail(w, errors.Join(errBadRequest, errors.New("trip has no upcoming charging stop")))
}

// --- telemetry ---------------------------------------------------------------

func (s *Server) overheat(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		fail(w, err)
		return
	}
	s.App.Simulator.Overheat(int(id), 4*time.Minute)
	writeJSON(w, 200, map[string]any{"charger_id": id, "heating_for": "4m"})
}

func (s *Server) cool(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		fail(w, err)
		return
	}
	s.App.Simulator.Cool(int(id))
	writeJSON(w, 200, map[string]any{"charger_id": id})
}

// series returns the ring-buffer readings (last 10 min) and the per-minute
// rollups (last `hours`, default 2) for one charger.
func (s *Server) series(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		fail(w, err)
		return
	}
	hours := qInt(r, "hours", 2)
	res := r.URL.Query().Get("res")
	if res != "hour" {
		res = "minute"
	}
	pts, err := telemetry.Series(r.Context(), s.App.DB, int(id), res, time.Now().Add(-time.Duration(hours)*time.Hour))
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, 200, map[string]any{"live": s.App.Live.Series(int(id)), "rollup": pts, "res": res})
}

// live streams charger status every 2 s as server-sent events.
func (s *Server) live(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", 500)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	t := time.NewTicker(2 * time.Second)
	defer t.Stop()
	for {
		st, err := s.loadStations(r.Context())
		if err != nil {
			return
		}
		body, _ := json.Marshal(map[string]any{
			"at": time.Now(), "stations": st, "telemetry": s.App.Live.Statuses(),
			"rows_written": s.App.Ingestor.Written(),
		})
		if _, err := w.Write([]byte("data: " + string(body) + "\n\n")); err != nil {
			return
		}
		flusher.Flush()
		select {
		case <-r.Context().Done():
			return
		case <-t.C:
		}
	}
}

func (s *Server) partitions(w http.ResponseWriter, r *http.Request) {
	p, err := s.App.Partitions.List(r.Context())
	if err != nil {
		fail(w, err)
		return
	}
	var wm []map[string]any
	rows, err := s.App.DB.Query(r.Context(), `SELECT name, done_until FROM rollup_watermarks ORDER BY name`)
	if err == nil {
		for rows.Next() {
			var n string
			var t time.Time
			if rows.Scan(&n, &t) == nil {
				wm = append(wm, map[string]any{"name": n, "done_until": t})
			}
		}
		rows.Close()
	}
	writeJSON(w, 200, map[string]any{"partitions": p, "watermarks": wm})
}

func (s *Server) dailyReport(w http.ResponseWriter, r *http.Request) {
	rows, err := s.App.DB.Query(r.Context(), `
		SELECT d.day::text, d.charger_id, s.name || ' ' || c.label, d.energy_kwh, d.avg_temp, d.max_temp, d.busy_pct, d.bookings
		FROM daily_report d JOIN chargers c ON c.id = d.charger_id JOIN stations s ON s.id = c.station_id
		ORDER BY d.day DESC, d.energy_kwh DESC LIMIT 200`)
	if err != nil {
		fail(w, err)
		return
	}
	type row struct {
		Day       string  `json:"day"`
		ChargerID int     `json:"charger_id"`
		Name      string  `json:"name"`
		Energy    float64 `json:"energy_kwh"`
		AvgTemp   float64 `json:"avg_temp"`
		MaxTemp   float32 `json:"max_temp"`
		BusyPct   float64 `json:"busy_pct"`
		Bookings  int     `json:"bookings"`
	}
	out, err := pgx.CollectRows(rows, pgx.RowToStructByPos[row])
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, 200, out)
}

// --- jobs, audit, lab ------------------------------------------------------

func (s *Server) listJobs(w http.ResponseWriter, r *http.Request) {
	out, err := jobs.Recent(r.Context(), s.App.DB, qInt(r, "limit", 50))
	if err != nil {
		fail(w, err)
		return
	}
	var counts []map[string]any
	rows, err := s.App.DB.Query(r.Context(), `SELECT status, count(*) FROM jobs GROUP BY 1 ORDER BY 1`)
	if err == nil {
		for rows.Next() {
			var st string
			var n int
			if rows.Scan(&st, &n) == nil {
				counts = append(counts, map[string]any{"status": st, "n": n})
			}
		}
		rows.Close()
	}
	writeJSON(w, 200, map[string]any{"jobs": out, "counts": counts})
}

func (s *Server) listWorkflows(w http.ResponseWriter, r *http.Request) {
	rows, err := s.App.DB.Query(r.Context(), `
		SELECT w.id, w.name, w.status, w.created_at, w.finished_at,
		       coalesce(json_agg(json_build_object('id', j.id, 'kind', j.kind, 'status', j.status,
		                 'depends_on', j.depends_on, 'attempts', j.attempts, 'error', j.last_error) ORDER BY j.id)
		                FILTER (WHERE j.id IS NOT NULL), '[]')
		FROM workflow_runs w LEFT JOIN jobs j ON j.workflow_id = w.id
		GROUP BY w.id ORDER BY w.id DESC LIMIT 10`)
	if err != nil {
		fail(w, err)
		return
	}
	type wf struct {
		ID         int64           `json:"id"`
		Name       string          `json:"name"`
		Status     string          `json:"status"`
		CreatedAt  time.Time       `json:"created_at"`
		FinishedAt *time.Time      `json:"finished_at"`
		Jobs       json.RawMessage `json:"jobs"`
	}
	out, err := pgx.CollectRows(rows, pgx.RowToStructByPos[wf])
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, 200, out)
}

// runNightly starts the nightly workflow now. By default it reports on
// today, so a fresh install has something to show.
func (s *Server) runNightly(w http.ResponseWriter, r *http.Request) {
	day := time.Now().UTC()
	if d := r.URL.Query().Get("day"); d != "" {
		p, err := time.Parse("2006-01-02", d)
		if err != nil {
			fail(w, errors.Join(errBadRequest, err))
			return
		}
		day = p
	}
	id, ids, err := jobs.StartWorkflow(r.Context(), s.App.DB, "nightly (manual)", app.NightlyTasks(day))
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, 201, map[string]any{"workflow_id": id, "jobs": ids})
}

func (s *Server) audit(w http.ResponseWriter, r *http.Request) {
	rows, err := s.App.DB.Query(r.Context(), `
		SELECT id, at, actor, table_name, row_id, action,
		       CASE WHEN action = 'UPDATE' THEN (
		           SELECT jsonb_object_agg(k, jsonb_build_object('from', old_row -> k, 'to', new_row -> k))
		           FROM jsonb_object_keys(new_row) k
		           WHERE old_row -> k IS DISTINCT FROM new_row -> k AND k NOT IN ('updated_at', 'plan'))
		       ELSE coalesce(new_row, old_row) - 'plan' END
		FROM audit_log
		WHERE ($1 = '' OR table_name = $1) AND ($2 = 0 OR row_id = $2)
		ORDER BY id DESC LIMIT $3`, r.URL.Query().Get("table"), qInt(r, "row_id", 0), qInt(r, "limit", 50))
	if err != nil {
		fail(w, err)
		return
	}
	type entry struct {
		ID     int64           `json:"id"`
		At     time.Time       `json:"at"`
		Actor  string          `json:"actor"`
		Table  string          `json:"table"`
		RowID  *int64          `json:"row_id"`
		Action string          `json:"action"`
		Change json.RawMessage `json:"change"`
	}
	out, err := pgx.CollectRows(rows, pgx.RowToStructByPos[entry])
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, 200, out)
}

func (s *Server) lab(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Strategy  string `json:"strategy"`
		ChargerID int    `json:"charger_id"`
		N         int    `json:"n"`
	}
	if err := decode(r, &req); err != nil {
		fail(w, err)
		return
	}
	if req.N <= 0 || req.N > 50 {
		req.N = 10
	}
	if req.ChargerID == 0 {
		req.ChargerID = 1
	}
	strategies := booking.Strategies
	if req.Strategy != "" && req.Strategy != "all" {
		strategies = []string{req.Strategy}
	}
	var out []*booking.LabResult
	for _, st := range strategies {
		res, err := booking.RunLab(r.Context(), s.App.DB, st, req.ChargerID, 4, req.N)
		if err != nil {
			fail(w, errors.Join(errBadRequest, err))
			return
		}
		out = append(out, res)
	}
	writeJSON(w, 200, out)
}
