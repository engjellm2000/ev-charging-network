// Package api is the HTTP layer: JSON endpoints, a server-sent-events feed
// of live charger status, and the embedded dashboard.
package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io/fs"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"evcharge/internal/app"
	"evcharge/internal/auth"
	"evcharge/internal/booking"
	"evcharge/internal/jobs"
	"evcharge/internal/logx"
	"evcharge/internal/metrics"
	"evcharge/internal/payments"
	"evcharge/internal/planner"
	"evcharge/internal/ratelimit"
	"evcharge/internal/roadgraph"
	"evcharge/internal/telemetry"
	"evcharge/internal/trip"
)

type Server struct {
	App           *app.App
	Static        fs.FS
	Auth          *auth.Store
	Payments      *payments.Service
	Mock          *payments.MockProvider // nil unless -mock-payments
	WebhookSecret []byte
	SecureCookies bool   // set the cookie's Secure flag (behind HTTPS)
	TrustProxy    bool   // trust X-Forwarded-For for client IPs
	MetricsToken  string // bearer token for /metrics on the public listener; empty = not served there

	stop shutdown
	feed liveFeed

	placesOnce sync.Once
	placesJSON []byte

	// Rate limits. Created by Routes if nil.
	APILimit     *ratelimit.Limiter // every API call, per user or IP
	LoginIPLimit *ratelimit.Limiter // login attempts per IP
	LoginIDLimit *ratelimit.Limiter // login attempts per email (stops spraying one account from many IPs)
	HeavyLimit   *ratelimit.Limiter // expensive calls: planning, the lab, workflows
	LimitStore   ratelimit.Store    // shared buckets for all limiters (nil: per process)
}

// Routes builds the handler. Access levels:
//
//	public    map, stations, live feed, login, static files
//	user      own trips, bookings, payments, charts
//	operator  fault injection, lab, jobs, workflows, audit, all drivers
//
// The payment webhook and the mock provider's checkout pages sit outside
// the session middleware: the webhook authenticates by signature, and
// checkout pages belong to the (pretend) provider, not to our API.
func (s *Server) Routes() http.Handler {
	if s.APILimit == nil {
		s.APILimit = ratelimit.New(20, 60).Named("api") // 20 req/s sustained, bursts of 60
	}
	if s.LoginIPLimit == nil {
		s.LoginIPLimit = ratelimit.PerMinute(10, 10).Named("login_ip")
	}
	if s.LoginIDLimit == nil {
		s.LoginIDLimit = ratelimit.PerMinute(5, 5).Named("login_email")
	}
	if s.HeavyLimit == nil {
		s.HeavyLimit = ratelimit.PerMinute(30, 10).Named("heavy")
	}
	if s.LimitStore != nil {
		for _, l := range []*ratelimit.Limiter{s.APILimit, s.LoginIPLimit, s.LoginIDLimit, s.HeavyLimit} {
			l.Store = s.LimitStore
		}
	}
	user, op := auth.RequireUser, auth.RequireOperator
	heavy := func(h http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if ok, wait := s.HeavyLimit.AllowCtx(r.Context(), s.clientKey(r)); !ok {
				ratelimit.TooMany(w, wait)
				return
			}
			h(w, r)
		}
	}

	m := http.NewServeMux()
	handle(m, "POST /api/login", s.login)
	handle(m, "POST /api/logout", s.logout)
	handle(m, "GET /api/me", s.me)

	handle(m, "GET /api/graph", s.graph)
	handle(m, "GET /api/stations", s.stations)
	handle(m, "GET /api/places", s.places)
	handle(m, "GET /api/live", s.live)
	handle(m, "GET /api/drivers", op(s.drivers))

	handle(m, "GET /api/bookings", user(s.listBookings))
	handle(m, "POST /api/bookings", user(s.createBooking))
	handle(m, "POST /api/bookings/{id}/cancel", user(s.cancelBooking))

	handle(m, "POST /api/route", user(heavy(s.route)))
	handle(m, "POST /api/trips", user(heavy(s.planTrip)))
	handle(m, "GET /api/trips", user(s.listTrips))
	handle(m, "GET /api/trips/{id}", user(s.getTrip))
	handle(m, "POST /api/trips/{id}/checkout", user(s.checkout))
	handle(m, "POST /api/trips/{id}/cancel", user(s.cancelTrip))
	handle(m, "POST /api/trips/{id}/fault-next-stop", op(s.faultNextStop))

	handle(m, "POST /api/chargers/{id}/overheat", op(s.overheat))
	handle(m, "POST /api/chargers/{id}/cool", op(s.cool))
	handle(m, "GET /api/chargers/{id}/series", user(s.series))
	handle(m, "GET /api/telemetry/partitions", op(s.partitions))
	handle(m, "GET /api/reports/daily", op(s.dailyReport))

	handle(m, "GET /api/jobs", op(s.listJobs))
	handle(m, "GET /api/workflows", op(s.listWorkflows))
	handle(m, "POST /api/workflows/nightly", op(heavy(s.runNightly)))
	handle(m, "GET /api/audit", op(s.audit))
	handle(m, "GET /api/ops/health", op(s.opsHealth))
	handle(m, "POST /api/lab/booking-race", op(heavy(s.lab)))

	handle(m, "GET /", securityHeaders(http.FileServerFS(s.Static)).ServeHTTP)

	// Session -> CSRF check -> per-client rate limit -> routes. The limiter
	// runs after the session is loaded so logged-in users are limited per
	// user rather than per shared office IP.
	api := s.Auth.Middleware(s.APILimit.Middleware(s.clientKey, m))

	s.stop.ch = make(chan struct{})
	root := http.NewServeMux()
	handle(root, "GET /healthz", s.healthz)
	handle(root, "GET /readyz", s.readyz)
	handle(root, "POST /api/webhooks/payments", s.webhook)
	if s.MetricsToken != "" {
		// On the public listener only with a bearer token. Without one, use
		// the separate -ops-addr listener (OpsHandler).
		handle(root, "GET /metrics", s.guardOps(metrics.Default.Handler().ServeHTTP))
	}
	if s.Mock != nil {
		s.Mock.Routes(root)
	}
	root.Handle("/", api)
	return s.logRequests(root)
}

// clientKey is the rate-limit key: the user when logged in, else the IP.
func (s *Server) clientKey(r *http.Request) string {
	if u := auth.FromContext(r.Context()); u != nil {
		return "u:" + strconv.Itoa(u.ID)
	}
	return "ip:" + ratelimit.ClientIP(r, s.TrustProxy)
}

func securityHeaders(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("Referrer-Policy", "same-origin")
		h.ServeHTTP(w, r)
	})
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
	case errors.Is(err, booking.ErrNotFound), errors.Is(err, trip.ErrNotFound), errors.Is(err, pgx.ErrNoRows),
		errors.Is(err, payments.ErrNotFound):
		code = http.StatusNotFound
	case errors.Is(err, planner.ErrUnreachable), errors.Is(err, roadgraph.ErrNoPath):
		code = http.StatusUnprocessableEntity
	case errors.Is(err, errBadRequest), errors.Is(err, booking.ErrBadSlot), errors.Is(err, payments.ErrNothingToPay):
		code = http.StatusBadRequest
	}
	body := map[string]string{"error": err.Error()}
	if rec, ok := w.(*statusRecorder); ok {
		rec.err = err // the access log line reports it, with the request ID
		if code == http.StatusInternalServerError {
			body = map[string]string{"error": "internal error", "request_id": rec.id}
		}
	} else if code == http.StatusInternalServerError {
		slog.Error("request failed", "err", err)
	}
	writeJSON(w, code, body)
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

// actor is who the audit log records: the logged-in user.
func actor(r *http.Request) string {
	if u := auth.FromContext(r.Context()); u != nil {
		return u.Actor()
	}
	return "anonymous"
}

func me(r *http.Request) *auth.User { return auth.FromContext(r.Context()) }

type routeKey struct{}

// handle registers h and records which pattern matched, so metrics and logs
// can group requests by route ("GET /api/trips/{id}") rather than by raw
// path, which would make a new series for every id.
func handle(m *http.ServeMux, pattern string, h http.HandlerFunc) {
	m.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
		if p, _ := r.Context().Value(routeKey{}).(*string); p != nil {
			*p = pattern
		}
		h(w, r)
	})
}

// statusRecorder remembers the response code. It passes Flush through so
// the server-sent-events feed still streams.
type statusRecorder struct {
	http.ResponseWriter
	code int
	id   string // request ID
	err  error  // set by fail()
}

func (s *statusRecorder) WriteHeader(code int) { s.code = code; s.ResponseWriter.WriteHeader(code) }
func (s *statusRecorder) Flush() {
	if f, ok := s.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}
func (s *statusRecorder) Unwrap() http.ResponseWriter { return s.ResponseWriter }

var (
	metricRequests = metrics.NewCounter("evcharge_http_requests_total", "HTTP requests by route and status code.", "route", "code")
	metricLatency  = metrics.NewHistogram("evcharge_http_request_seconds", "HTTP request latency by route.", metrics.DefBuckets, "route")
)

var validRequestID = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)

// logRequests gives every request an ID (echoed in X-Request-ID and put
// in the context for log lines), records metrics by route, and writes one
// access log line per write, error, or slow request.
func (s *Server) logRequests(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		id := r.Header.Get("X-Request-ID")
		if !s.TrustProxy || !validRequestID.MatchString(id) {
			id = auth.RandomToken(9)
		}
		w.Header().Set("X-Request-ID", id)
		route := "unmatched"
		ctx := logx.WithRequestID(context.WithValue(r.Context(), routeKey{}, &route), id)
		r = r.WithContext(ctx)
		rec := &statusRecorder{ResponseWriter: w, code: http.StatusOK, id: id}
		h.ServeHTTP(rec, r)
		took := time.Since(start)
		metricRequests.Inc(route, strconv.Itoa(rec.code))
		if route == "GET /api/live" {
			return // a stream, not a request/response
		}
		metricLatency.Observe(took.Seconds(), route)
		attrs := []any{"method", r.Method, "route", route, "path", r.URL.Path, "code", rec.code,
			"took", took.Round(time.Millisecond)}
		if u := auth.FromContext(r.Context()); u != nil {
			attrs = append(attrs, "user", u.ID)
		}
		switch {
		case rec.code >= 500:
			slog.ErrorContext(ctx, "http", append(attrs, "err", rec.err)...)
		case took > time.Second:
			slog.WarnContext(ctx, "http slow", attrs...)
		case r.Method != http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/"):
			if rec.err != nil {
				attrs = append(attrs, "err", rec.err)
			}
			slog.InfoContext(ctx, "http", attrs...)
		}
	})
}

// guardOps requires METRICS_TOKEN as a bearer token. It never trusts the
// peer address: behind a reverse proxy on the same host every request
// would look like it came from localhost.
func (s *Server) guardOps(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		if s.MetricsToken == "" || subtle.ConstantTimeCompare([]byte(got), []byte(s.MetricsToken)) != 1 {
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "metrics token required"})
			return
		}
		h(w, r)
	}
}

// OpsHandler serves /metrics and Go's profiler with no authentication. It
// is meant for a separate listener bound to a private address (-ops-addr),
// never for the public one.
func (s *Server) OpsHandler() http.Handler {
	m := http.NewServeMux()
	m.Handle("GET /metrics", metrics.Default.Handler())
	m.HandleFunc("GET /debug/pprof/", pprof.Index)
	m.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
	m.HandleFunc("GET /debug/pprof/trace", pprof.Trace)
	m.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
	return m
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

// places lists the map's named places with the road node nearest to each,
// so a phone can offer "from" and "to" by name without downloading the
// whole road graph.
func (s *Server) places(w http.ResponseWriter, r *http.Request) {
	s.placesOnce.Do(func() {
		var raw []struct {
			Name string  `json:"name"`
			Kind string  `json:"kind"`
			X    float64 `json:"x"`
			Y    float64 `json:"y"`
		}
		var body []byte
		if err := s.App.DB.QueryRow(r.Context(), `SELECT places FROM road_map`).Scan(&body); err == nil {
			_ = json.Unmarshal(body, &raw)
		}
		rank := map[string]int{"city": 0, "town": 1}
		type place struct {
			Name string `json:"name"`
			Kind string `json:"kind"`
			Node int    `json:"node"`
		}
		out := make([]place, 0, len(raw))
		for _, p := range raw {
			out = append(out, place{p.Name, p.Kind, s.App.Graph.Nearest(p.X, p.Y)})
		}
		sort.SliceStable(out, func(i, j int) bool {
			ri, ok := rank[out[i].Kind]
			if !ok {
				ri = 2
			}
			rj, ok := rank[out[j].Kind]
			if !ok {
				rj = 2
			}
			if ri != rj {
				return ri < rj
			}
			return out[i].Name < out[j].Name
		})
		s.placesJSON, _ = json.Marshal(out)
	})
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "public, max-age=3600")
	_, _ = w.Write(s.placesJSON)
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
	driverID := qInt(r, "driver_id", 0)
	if !me(r).IsOperator() {
		driverID = me(r).ID // drivers only ever see their own bookings
	}
	out, err := s.App.Bookings.List(r.Context(), booking.Filter{
		DriverID: driverID, ChargerID: qInt(r, "charger_id", 0),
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
	if !me(r).IsOperator() || req.DriverID == 0 {
		req.DriverID = me(r).ID
	}
	if !me(r).IsOperator() {
		if err := s.checkDriverBooking(r.Context(), me(r).ID, req); err != nil {
			fail(w, err)
			return
		}
	}
	b, err := s.App.Bookings.Create(r.Context(), actor(r), req)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, 201, b)
}

// Limits on bookings a driver makes directly (outside a trip). Without
// them one account could hold every charger for days: the bookings expire
// after the payment window, and could simply be made again.
const (
	maxDirectSlot    = 2 * time.Hour
	maxDirectAhead   = 24 * time.Hour
	maxDirectUnpaid  = 2
	directStartGrace = 5 * time.Minute
)

func (s *Server) checkDriverBooking(ctx context.Context, driverID int, req booking.Request) error {
	bad := func(msg string) error { return errors.Join(errBadRequest, errors.New(msg)) }
	now := time.Now()
	switch {
	case req.TripID != nil:
		return bad("trip bookings are made by planning a trip")
	case req.End.Sub(req.Start) > maxDirectSlot:
		return bad("a booking can be at most 2 hours long")
	case req.Start.Before(now.Add(-directStartGrace)):
		return bad("a booking can't start in the past")
	case req.Start.After(now.Add(maxDirectAhead)):
		return bad("a booking can start at most 24 hours ahead")
	}
	var unpaid int
	if err := s.App.DB.QueryRow(ctx, `SELECT count(*) FROM bookings
		WHERE driver_id = $1 AND trip_id IS NULL AND status = 'pending_payment'`, driverID).Scan(&unpaid); err != nil {
		return err
	}
	if unpaid >= maxDirectUnpaid {
		return bad("you already have 2 unpaid bookings; wait for them to expire or cancel one")
	}
	return nil
}

func (s *Server) cancelBooking(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		fail(w, err)
		return
	}
	if bk, err := s.App.Bookings.Get(r.Context(), id); err != nil || (bk.DriverID != me(r).ID && !me(r).IsOperator()) {
		fail(w, booking.ErrNotFound)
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
	if !me(r).IsOperator() || req.DriverID == 0 {
		req.DriverID = me(r).ID // drivers plan for themselves only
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
	driverID := me(r).ID
	if me(r).IsOperator() {
		driverID = 0 // operators see everyone's trips
	}
	out, err := s.App.Trips.List(r.Context(), driverID, qInt(r, "limit", 20))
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
	t, err := s.ownTrip(r, id)
	if err != nil {
		fail(w, err)
		return
	}
	t.Payments, _ = s.Payments.ForTrip(r.Context(), id)
	writeJSON(w, 200, t)
}

func (s *Server) cancelTrip(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		fail(w, err)
		return
	}
	if _, err := s.ownTrip(r, id); err != nil {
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
			if err := s.App.Fault(r.Context(), st.ChargerID, 4*time.Minute); err != nil {
				fail(w, err)
				return
			}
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
	if err := s.App.Fault(r.Context(), int(id), 4*time.Minute); err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, 200, map[string]any{"charger_id": id, "heating_for": "4m"})
}

func (s *Server) cool(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		fail(w, err)
		return
	}
	if err := s.App.Fault(r.Context(), int(id), 0); err != nil {
		fail(w, err)
		return
	}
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

// liveFeed shares one station snapshot between every open live stream, so
// the database sees one query per tick however many dashboards are open,
// and caps how many streams one address can hold open.
type liveFeed struct {
	mu      sync.Mutex
	at      time.Time
	data    []stationView
	streams map[string]int
}

// invalidate forces the next stations call to reload.
func (f *liveFeed) invalidate() {
	f.mu.Lock()
	f.data = nil
	f.mu.Unlock()
}

const maxStreamsPerIP = 4

func (f *liveFeed) join(ip string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.streams == nil {
		f.streams = map[string]int{}
	}
	if f.streams[ip] >= maxStreamsPerIP {
		return false
	}
	f.streams[ip]++
	return true
}

func (f *liveFeed) leave(ip string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.streams[ip]--; f.streams[ip] <= 0 {
		delete(f.streams, ip)
	}
}

// stations returns a snapshot at most 1.5 s old. The lock is held while
// loading, so concurrent streams wait for one query instead of each
// running their own.
func (f *liveFeed) stations(ctx context.Context, load func(context.Context) ([]stationView, error)) ([]stationView, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.data != nil && time.Since(f.at) < 1500*time.Millisecond {
		return f.data, nil
	}
	data, err := load(ctx)
	if err != nil {
		return nil, err
	}
	f.data, f.at = data, time.Now()
	return data, nil
}

// live streams charger status as server-sent events: every 2 s, and at
// once when any instance reports a charger change.
func (s *Server) live(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", 500)
		return
	}
	ip := ratelimit.ClientIP(r, s.TrustProxy)
	if !s.feed.join(ip) {
		ratelimit.TooMany(w, 30*time.Second)
		return
	}
	defer s.feed.leave(ip)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	t := time.NewTicker(2 * time.Second)
	defer t.Stop()
	for {
		st, err := s.feed.stations(r.Context(), s.loadStations)
		if err != nil {
			return
		}
		body, _ := json.Marshal(map[string]any{
			"at": time.Now(), "stations": st, "telemetry": s.App.Live.Statuses(),
			"rows_written": s.App.Live.Received(),
		})
		if _, err := w.Write([]byte("data: " + string(body) + "\n\n")); err != nil {
			return
		}
		flusher.Flush()
		select {
		case <-r.Context().Done():
			return
		case <-s.stop.ch: // server is shutting down; the browser reconnects elsewhere
			return
		case <-t.C:
		case <-s.App.Changes.Wait():
			s.feed.invalidate()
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
