// Command loadgen puts the running app under load: many simulated drivers
// plan trips, book every stop, pay through MockPay and wait for the
// webhook to confirm, all at once, while the charger telemetry keeps
// streaming in the server.
//
// It reports client-side latency per route (p50/p95/p99), throughput,
// status codes, the time from paying to confirmed bookings, and the
// server's own counters scraped from /metrics before and after: booking
// conflicts at the exclusion constraint, job queue lag, and Postgres pool
// waits.
//
// It needs the database too (DATABASE_URL) to create its drivers and their
// sessions directly; signing in through /api/login would make it a bcrypt
// benchmark and run into the login rate limit.
//
// The server must run with -mock-payments (the drivers pay through MockPay).
// Server-side figures come from /api/ops/health, read with an operator
// session, which sums the counters of every instance; that works the same
// for one server and for a cluster behind a proxy:
//
//	evcharge serve -addr 127.0.0.1:8090 -mock-payments
//	loadgen -url http://127.0.0.1:8090 -drivers 200 -duration 60s
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"text/tabwriter"
	"time"

	"evcharge/internal/auth"
	"evcharge/internal/db"
)

func main() {
	base := flag.String("url", "http://127.0.0.1:8090", "app base URL")
	drivers := flag.Int("drivers", 200, "simulated drivers running at once")
	duration := flag.Duration("duration", 60*time.Second, "how long to run")
	think := flag.Duration("think", 2*time.Second, "average pause between a driver's actions")
	payRatio := flag.Float64("pay", 0.8, "share of booked trips that get paid")
	cancelRatio := flag.Float64("cancel", 0.1, "share of booked trips cancelled straight away")
	hotspot := flag.Float64("hotspot", 0.4, "share of trips on a few shared routes (forces contention for the same chargers)")
	out := flag.String("out", "", "also write the results as JSON to this file")
	flag.Parse()

	ctx := context.Background()
	pool, err := db.Open(ctx, db.URL())
	must(err)
	defer pool.Close()

	fmt.Printf("setting up %d drivers...\n", *drivers)
	sessions := setupDrivers(ctx, &auth.Store{DB: pool}, *drivers)
	nodes := fetchNodes(*base)
	opCookie := operatorSession(ctx, &auth.Store{DB: pool})

	before, instances := scrape(*base, opCookie)
	fmt.Printf("%d app instance(s) behind %s\n", instances, *base)
	r := &run{base: *base, rec: newRecorder(), payRatio: *payRatio, cancelRatio: *cancelRatio,
		hotspot: *hotspot, think: *think, nodes: nodes, routes: hotRoutes(nodes)}
	deadline := time.Now().Add(*duration)
	fmt.Printf("running for %s against %s...\n", *duration, *base)
	start := time.Now()
	var wg sync.WaitGroup
	for i, s := range sessions {
		wg.Add(1)
		go func(i int, s session) {
			defer wg.Done()
			// Stagger starts over the first think period so drivers don't all fire at t=0.
			time.Sleep(time.Duration(rand.Int64N(int64(*think) + 1)))
			r.driver(s, deadline)
		}(i, s)
	}
	wg.Wait()
	elapsed := time.Since(start)
	// Let in-flight webhooks and jobs finish, and every instance send a
	// heartbeat with its final counters (every 3 s), before the last read.
	time.Sleep(5 * time.Second)
	after, _ := scrape(*base, opCookie)

	res := r.report(elapsed, before, after)
	if *out != "" {
		b, _ := json.MarshalIndent(res, "", "  ")
		must(os.WriteFile(*out, b, 0o644))
		fmt.Printf("\nresults written to %s\n", *out)
	}
}

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "loadgen:", err)
		os.Exit(1)
	}
}

// ---- setup ------------------------------------------------------------------

type session struct {
	driverID int
	client   *http.Client
	cookie   string
	csrf     string
}

func setupDrivers(ctx context.Context, st *auth.Store, n int) []session {
	_, err := st.DB.Exec(ctx, `
		INSERT INTO drivers (name, email, battery_kwh, kwh_per_km)
		SELECT 'Load driver ' || i, 'load-' || i || '@example.test',
		       (ARRAY[40, 60, 75, 95])[1 + i % 4], (ARRAY[0.15, 0.17, 0.18, 0.24])[1 + i % 4]
		FROM generate_series(1, $1) AS i
		ON CONFLICT (email) DO NOTHING`, n)
	must(err)
	rows, err := st.DB.Query(ctx, `SELECT id FROM drivers WHERE email LIKE 'load-%@example.test' ORDER BY id LIMIT $1`, n)
	must(err)
	var ids []int
	for rows.Next() {
		var id int
		must(rows.Scan(&id))
		ids = append(ids, id)
	}
	must(rows.Err())
	transport := &http.Transport{MaxIdleConns: n * 2, MaxIdleConnsPerHost: n * 2, IdleConnTimeout: time.Minute}
	var out []session
	for _, id := range ids {
		token, csrf, err := st.CreateSession(ctx, id)
		must(err)
		out = append(out, session{driverID: id, cookie: token, csrf: csrf, client: &http.Client{
			Transport: transport, Timeout: 30 * time.Second,
			// MockPay answers with a redirect back to the dashboard; we only need its status.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}})
	}
	return out
}

type node struct {
	ID   int
	X, Y float64
}

func fetchNodes(base string) []node {
	resp, err := http.Get(base + "/api/graph")
	must(err)
	defer resp.Body.Close()
	var g struct {
		Nodes []struct {
			ID int     `json:"id"`
			X  float64 `json:"x"`
			Y  float64 `json:"y"`
		} `json:"nodes"`
	}
	must(json.NewDecoder(resp.Body).Decode(&g))
	out := make([]node, len(g.Nodes))
	for i, n := range g.Nodes {
		out[i] = node{n.ID, n.X, n.Y}
	}
	return out
}

// hotRoutes picks a few long routes that many drivers share, so they
// compete for the same chargers at the same times.
func hotRoutes(nodes []node) [][2]int {
	corner := func(fx, fy float64) int {
		best, bd := 0, math.Inf(1)
		for _, n := range nodes {
			if d := fx*n.X + fy*n.Y; d < bd {
				best, bd = n.ID, d
			}
		}
		return best
	}
	n, s, w, e := corner(0, 1), corner(0, -1), corner(1, 0), corner(-1, 0)
	return [][2]int{{n, s}, {s, n}, {w, e}, {n, e}}
}

// ---- the simulated driver ---------------------------------------------------

type run struct {
	base                           string
	rec                            *recorder
	payRatio, cancelRatio, hotspot float64
	think                          time.Duration
	nodes                          []node
	routes                         [][2]int
	booked, paid, confirmed        atomic.Int64
}

func (r *run) pause() {
	time.Sleep(time.Duration(float64(r.think) * (0.5 + rand.Float64())))
}

func (r *run) driver(s session, deadline time.Time) {
	for time.Now().Before(deadline) {
		var from, to int
		if rand.Float64() < r.hotspot {
			rt := r.routes[rand.IntN(len(r.routes))]
			from, to = rt[0], rt[1]
		} else {
			from, to = r.farApart()
		}
		var trip struct {
			ID       int64 `json:"id"`
			Bookings []struct {
				Status string `json:"status"`
			} `json:"bookings"`
		}
		code := r.call(s, "POST", "/api/trips", "plan+book", map[string]any{
			"origin": from, "dest": to, "start_soc": 0.25 + 0.2*rand.Float64(),
		}, &trip)
		if code != http.StatusCreated {
			r.pause()
			continue
		}
		r.booked.Add(1)
		roll := rand.Float64()
		switch {
		case len(trip.Bookings) == 0:
			// A trip short enough to need no charging: nothing to pay.
		case roll < r.cancelRatio:
			r.call(s, "POST", fmt.Sprintf("/api/trips/%d/cancel", trip.ID), "cancel", nil, nil)
		case roll < r.cancelRatio+r.payRatio:
			r.pay(s, trip.ID)
		}
		r.call(s, "GET", "/api/trips?limit=8", "list trips", nil, nil)
		r.pause()
	}
}

func (r *run) farApart() (int, int) {
	for {
		a, b := r.nodes[rand.IntN(len(r.nodes))], r.nodes[rand.IntN(len(r.nodes))]
		if math.Hypot(a.X-b.X, a.Y-b.Y) > 35 {
			return a.ID, b.ID
		}
	}
}

// pay runs checkout, "pays" on MockPay, then polls the trip until every
// booking is confirmed by the webhook. The time from pressing Pay to
// confirmation covers the webhook, the job queue and the payment job.
func (r *run) pay(s session, tripID int64) {
	var p struct {
		ProviderRef string `json:"provider_ref"`
	}
	if r.call(s, "POST", fmt.Sprintf("/api/trips/%d/checkout", tripID), "checkout", nil, &p) != http.StatusOK {
		return
	}
	start := time.Now()
	form := url.Values{"result": {"succeeded"}}
	req, _ := http.NewRequest("POST", r.base+"/mockpay/"+p.ProviderRef, strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := s.client.Do(req)
	if err != nil {
		r.rec.add("mockpay", 0, time.Since(start))
		return
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	r.rec.add("mockpay", resp.StatusCode, time.Since(start))
	r.paid.Add(1)
	for time.Since(start) < 30*time.Second {
		time.Sleep(200 * time.Millisecond)
		var t struct {
			Bookings []struct {
				Status string `json:"status"`
			} `json:"bookings"`
		}
		if r.call(s, "GET", fmt.Sprintf("/api/trips/%d", tripID), "poll trip", nil, &t) != http.StatusOK {
			continue
		}
		done := true
		for _, b := range t.Bookings {
			if b.Status == "pending_payment" {
				done = false
			}
		}
		if done {
			r.confirmed.Add(1)
			r.rec.add("pay → confirmed", 200, time.Since(start))
			return
		}
	}
	r.rec.add("pay → confirmed", 0, time.Since(start)) // timed out
}

func (r *run) call(s session, method, path, op string, body any, into any) int {
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = strings.NewReader(string(b))
	}
	req, _ := http.NewRequest(method, r.base+path, rd)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(auth.CSRFHeader, s.csrf)
	req.AddCookie(&http.Cookie{Name: auth.CookieName, Value: s.cookie})
	start := time.Now()
	resp, err := s.client.Do(req)
	if err != nil {
		r.rec.add(op, 0, time.Since(start))
		return 0
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	r.rec.add(op, resp.StatusCode, time.Since(start))
	if into != nil && resp.StatusCode < 300 {
		_ = json.Unmarshal(data, into)
	}
	return resp.StatusCode
}

// ---- client-side recording --------------------------------------------------

type recorder struct {
	mu    sync.Mutex
	times map[string][]time.Duration
	codes map[string]map[int]int
}

func newRecorder() *recorder {
	return &recorder{times: map[string][]time.Duration{}, codes: map[string]map[int]int{}}
}

func (r *recorder) add(op string, code int, d time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if code >= 200 && code < 400 {
		r.times[op] = append(r.times[op], d)
	}
	if r.codes[op] == nil {
		r.codes[op] = map[int]int{}
	}
	r.codes[op][code]++
}

func pctl(ds []time.Duration, p float64) time.Duration {
	if len(ds) == 0 {
		return 0
	}
	i := int(math.Ceil(p*float64(len(ds)))) - 1
	return ds[max(0, min(i, len(ds)-1))]
}

// ---- server metrics -------------------------------------------------------

// scrape reads /metrics into "name{labels}" -> value.
// operatorSession signs in an existing operator account (made by seed)
// directly in the database, for reading /api/ops/health.
func operatorSession(ctx context.Context, st *auth.Store) string {
	var id int
	must(st.DB.QueryRow(ctx, `SELECT id FROM drivers WHERE role = 'operator' ORDER BY id LIMIT 1`).Scan(&id))
	token, _, err := st.CreateSession(ctx, id)
	must(err)
	return token
}

// scrape returns the cluster's summed metrics and how many instances
// reported them.
func scrape(base, cookie string) (map[string]float64, int) {
	req, _ := http.NewRequest(http.MethodGet, base+"/api/ops/health", nil)
	req.AddCookie(&http.Cookie{Name: auth.CookieName, Value: cookie})
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return map[string]float64{}, 0
	}
	defer resp.Body.Close()
	var body struct {
		Metrics   map[string]float64 `json:"metrics"`
		Instances []json.RawMessage  `json:"instances"`
	}
	if resp.StatusCode != http.StatusOK || json.NewDecoder(resp.Body).Decode(&body) != nil {
		return map[string]float64{}, 0
	}
	return body.Metrics, len(body.Instances)
}

func delta(before, after map[string]float64, prefix string) map[string]float64 {
	out := map[string]float64{}
	for k, v := range after {
		if strings.HasPrefix(k, prefix) {
			out[k] = v - before[k]
		}
	}
	return out
}

// histQuantile estimates a quantile from the change in a histogram's
// buckets over the run (summed over all label sets), like PromQL's
// histogram_quantile: linear interpolation inside the bucket.
func histQuantile(before, after map[string]float64, name string, q float64) (float64, float64) {
	byLE := map[float64]float64{}
	for k, v := range delta(before, after, name+"_bucket") {
		i := strings.Index(k, `le="`)
		leStr := k[i+4 : strings.Index(k[i+4:], `"`)+i+4]
		le := math.Inf(1)
		if leStr != "+Inf" {
			le, _ = strconv.ParseFloat(leStr, 64)
		}
		byLE[le] += v
	}
	var les []float64
	for le := range byLE {
		les = append(les, le)
	}
	sort.Float64s(les)
	if len(les) == 0 || byLE[math.Inf(1)] == 0 {
		return 0, 0
	}
	total := byLE[math.Inf(1)]
	target := q * total
	prevLE, prevCount := 0.0, 0.0
	for _, le := range les {
		if byLE[le] >= target {
			if math.IsInf(le, 1) {
				return prevLE, total
			}
			if byLE[le] == prevCount {
				return le, total
			}
			return prevLE + (le-prevLE)*(target-prevCount)/(byLE[le]-prevCount), total
		}
		prevLE, prevCount = le, byLE[le]
	}
	return prevLE, total
}

// ---- report -------------------------------------------------------------------

type OpResult struct {
	Op     string         `json:"op"`
	OK     int            `json:"ok"`
	PerSec float64        `json:"per_sec"`
	P50ms  float64        `json:"p50_ms"`
	P95ms  float64        `json:"p95_ms"`
	P99ms  float64        `json:"p99_ms"`
	MaxMs  float64        `json:"max_ms"`
	Codes  map[string]int `json:"codes"`
}

type Result struct {
	Seconds          float64            `json:"seconds"`
	TripsBooked      int64              `json:"trips_booked"`
	TripsPerSec      float64            `json:"trips_per_sec"`
	Paid             int64              `json:"paid"`
	Confirmed        int64              `json:"confirmed"`
	Ops              []OpResult         `json:"ops"`
	BookingAttempts  map[string]float64 `json:"booking_attempts"`
	QueueLagP95ms    float64            `json:"queue_lag_p95_ms"`
	JobsRun          float64            `json:"jobs_run"`
	PoolEmptyAcquire float64            `json:"pool_empty_acquires"`
	PoolWaitSeconds  float64            `json:"pool_wait_seconds"`
	RateLimited      map[string]float64 `json:"rate_limited"`
	ServerP95ms      map[string]float64 `json:"server_p95_ms"`
}

func label(k, name string) string {
	i := strings.Index(k, name+`="`)
	if i < 0 {
		return ""
	}
	rest := k[i+len(name)+2:]
	return rest[:strings.IndexByte(rest, '"')]
}

func ms(d time.Duration) float64 { return math.Round(float64(d.Microseconds())/100) / 10 }

func (r *run) report(elapsed time.Duration, before, after map[string]float64) Result {
	res := Result{Seconds: elapsed.Seconds(), TripsBooked: r.booked.Load(), Paid: r.paid.Load(), Confirmed: r.confirmed.Load(),
		BookingAttempts: map[string]float64{}, RateLimited: map[string]float64{}, ServerP95ms: map[string]float64{}}
	res.TripsPerSec = float64(res.TripsBooked) / elapsed.Seconds()

	r.rec.mu.Lock()
	var ops []string
	for op := range r.rec.codes {
		ops = append(ops, op)
	}
	sort.Strings(ops)
	for _, op := range ops {
		ds := r.rec.times[op]
		sort.Slice(ds, func(i, j int) bool { return ds[i] < ds[j] })
		o := OpResult{Op: op, OK: len(ds), PerSec: float64(len(ds)) / elapsed.Seconds(), Codes: map[string]int{},
			P50ms: ms(pctl(ds, .5)), P95ms: ms(pctl(ds, .95)), P99ms: ms(pctl(ds, .99)), MaxMs: ms(pctl(ds, 1))}
		for c, n := range r.rec.codes[op] {
			o.Codes[strconv.Itoa(c)] = n
		}
		res.Ops = append(res.Ops, o)
	}
	r.rec.mu.Unlock()

	for k, v := range delta(before, after, "evcharge_trip_booking_attempts_total") {
		res.BookingAttempts[label(k, "result")] = v
	}
	for k, v := range delta(before, after, "evcharge_rate_limited_total") {
		if v > 0 {
			res.RateLimited[label(k, "limiter")] = v
		}
	}
	lag, n := histQuantile(before, after, "evcharge_job_queue_lag_seconds", .95)
	res.QueueLagP95ms, res.JobsRun = math.Round(lag*10000)/10, n
	res.PoolEmptyAcquire = after["evcharge_db_pool_empty_acquires_total"] - before["evcharge_db_pool_empty_acquires_total"]
	res.PoolWaitSeconds = math.Round((after["evcharge_db_pool_wait_seconds_total"]-before["evcharge_db_pool_wait_seconds_total"])*1000) / 1000
	for _, route := range []string{"POST /api/trips", "POST /api/trips/{id}/checkout", "POST /api/webhooks/payments", "GET /api/trips/{id}"} {
		sub := map[string]float64{}
		for k, v := range after {
			if strings.HasPrefix(k, "evcharge_http_request_seconds_bucket") && label(k, "route") == route {
				sub[k] = v
			}
		}
		bsub := map[string]float64{}
		for k := range sub {
			bsub[k] = before[k]
		}
		p, _ := histQuantile(bsub, sub, "evcharge_http_request_seconds", .95)
		res.ServerP95ms[route] = math.Round(p*10000) / 10
	}

	fmt.Printf("\n%.0f s, %d trips booked (%.1f/s), %d paid, %d confirmed by webhook\n\n",
		res.Seconds, res.TripsBooked, res.TripsPerSec, res.Paid, res.Confirmed)
	tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', tabwriter.AlignRight)
	fmt.Fprintln(tw, "operation\tok\tper s\tp50 ms\tp95 ms\tp99 ms\tmax ms\tstatus codes\t")
	for _, o := range res.Ops {
		var cs []string
		for c, n := range o.Codes {
			cs = append(cs, fmt.Sprintf("%s×%d", c, n))
		}
		sort.Strings(cs)
		fmt.Fprintf(tw, "%s\t%d\t%.1f\t%.1f\t%.1f\t%.1f\t%.1f\t%s\t\n", o.Op, o.OK, o.PerSec, o.P50ms, o.P95ms, o.P99ms, o.MaxMs, strings.Join(cs, " "))
	}
	tw.Flush()
	fmt.Printf("\nserver side\n")
	fmt.Printf("  trip booking attempts: %v\n", res.BookingAttempts)
	fmt.Printf("  job queue lag p95:     %.1f ms over %.0f jobs\n", res.QueueLagP95ms, res.JobsRun)
	fmt.Printf("  pool:                  %.0f acquires had to wait, %.3f s waited in total\n", res.PoolEmptyAcquire, res.PoolWaitSeconds)
	fmt.Printf("  rate limited:          %v\n", res.RateLimited)
	fmt.Printf("  server p95 (ms):       %v\n", res.ServerP95ms)
	return res
}
