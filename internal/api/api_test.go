package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"evcharge/internal/api"
	"evcharge/internal/app"
	"evcharge/internal/auth"
	"evcharge/internal/jobs"
	"evcharge/internal/payments"
	"evcharge/internal/ratelimit"
	"evcharge/internal/testdb"
	"evcharge/web"
)

var secret = []byte("whsec_test_secret")

type env struct {
	t    *testing.T
	pool *pgxpool.Pool
	app  *app.App
	srv  *httptest.Server
}

func setup(t *testing.T) *env {
	pool := testdb.Open(t, "api")
	ctx := context.Background()
	a, err := app.New(ctx, pool, 1)
	if err != nil {
		t.Fatal(err)
	}
	pool.Exec(ctx, `DELETE FROM bookings`) // no background bookings in the way
	st := &auth.Store{DB: pool}
	for id, pw := range map[int]string{1: "ava-password-1", 2: "ben-password-2", 5: "ops-password-5"} {
		if err := st.SetPassword(ctx, id, pw); err != nil {
			t.Fatal(err)
		}
	}
	s := &api.Server{App: a, Static: web.FS, Auth: a.Auth, Payments: a.Payments, WebhookSecret: secret,
		MetricsToken: "metrics-test-token"}
	srv := httptest.NewServer(s.Routes())
	t.Cleanup(srv.Close)
	a.Payments.CheckoutBase = srv.URL + "/mockpay/"
	return &env{t, pool, a, srv}
}

// client is a browser: a cookie jar plus the CSRF token from /api/me.
type client struct {
	e    *env
	http *http.Client
	csrf string
}

func (e *env) anon() *client {
	jar, _ := cookiejar.New(nil)
	return &client{e: e, http: &http.Client{Jar: jar}}
}

func (e *env) login(email, pw string) *client {
	c := e.anon()
	code, body := c.do("POST", "/api/login", map[string]string{"email": email, "password": pw})
	if code != 200 {
		e.t.Fatalf("login %s: %d %s", email, code, body)
	}
	var u auth.User
	json.Unmarshal(body, &u)
	c.csrf = u.CSRF
	return c
}

func (c *client) do(method, path string, payload any) (int, []byte) {
	var r io.Reader
	if payload != nil {
		b, _ := json.Marshal(payload)
		r = bytes.NewReader(b)
	}
	req, _ := http.NewRequest(method, c.e.srv.URL+path, r)
	req.Header.Set("Content-Type", "application/json")
	if c.csrf != "" {
		req.Header.Set(auth.CSRFHeader, c.csrf)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		c.e.t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, body
}

// planTrip books a long trip for the logged-in user and returns its id.
func (c *client) planTrip() int64 {
	g := c.e.app.Graph
	north, south := 0, 0
	for _, n := range g.Nodes {
		if n.Y < g.Nodes[north].Y {
			north = n.ID
		}
		if n.Y > g.Nodes[south].Y {
			south = n.ID
		}
	}
	code, body := c.do("POST", "/api/trips", map[string]any{"origin": north, "dest": south, "start_soc": 0.35})
	if code != 201 {
		c.e.t.Fatalf("plan trip: %d %s", code, body)
	}
	var t struct{ ID int64 }
	json.Unmarshal(body, &t)
	return t.ID
}

func TestAccessControl(t *testing.T) {
	e := setup(t)
	anon := e.anon()
	if code, _ := anon.do("GET", "/api/graph", nil); code != 200 {
		t.Fatalf("map should be public, got %d", code)
	}
	if code, _ := anon.do("GET", "/api/trips", nil); code != 401 {
		t.Fatalf("trips without login: %d, want 401", code)
	}
	if code, _ := anon.do("POST", "/api/login", map[string]string{"email": "ava@example.test", "password": "wrong-password"}); code != 401 {
		t.Fatalf("bad password: %d, want 401", code)
	}

	ava := e.login("ava@example.test", "ava-password-1")
	ben := e.login("ben@example.test", "ben-password-2")
	ops := e.login("ops@example.test", "ops-password-5")

	tripID := ava.planTrip()
	if code, _ := ben.do("GET", fmt.Sprintf("/api/trips/%d", tripID), nil); code != 404 {
		t.Fatalf("Ben reading Ava's trip: %d, want 404", code)
	}
	if code, _ := ben.do("POST", fmt.Sprintf("/api/trips/%d/cancel", tripID), nil); code != 404 {
		t.Fatalf("Ben cancelling Ava's trip: %d, want 404", code)
	}
	if code, _ := ops.do("GET", fmt.Sprintf("/api/trips/%d", tripID), nil); code != 200 {
		t.Fatalf("operator reading Ava's trip: %d, want 200", code)
	}
	// A driver can't plan for someone else: the driver_id is overridden.
	code, body := ben.do("POST", "/api/trips", map[string]any{"driver_id": 1, "origin": 0, "dest": 50, "start_soc": 0.9})
	var tr struct {
		DriverID int `json:"driver_id"`
	}
	json.Unmarshal(body, &tr)
	if code != 201 || tr.DriverID != 2 {
		t.Fatalf("Ben planning as Ava: %d driver %d, want 201 driver 2", code, tr.DriverID)
	}
	// Operator-only endpoints.
	if code, _ := ava.do("POST", "/api/chargers/1/overheat", nil); code != 403 {
		t.Fatalf("driver injecting a fault: %d, want 403", code)
	}
	if code, _ := ops.do("GET", "/api/audit", nil); code != 200 {
		t.Fatalf("operator audit: %d", code)
	}
	// Bookings list is scoped to the driver.
	_, body = ben.do("GET", "/api/bookings", nil)
	if strings.Contains(string(body), `"driver_id":1,`) {
		t.Fatal("Ben can see Ava's bookings")
	}
	// The audit log names the user, not a header the client chose.
	var actor string
	e.pool.QueryRow(context.Background(), `SELECT actor FROM audit_log WHERE table_name = 'trips' AND row_id = $1 AND action = 'INSERT'`, tripID).Scan(&actor)
	if actor != "user:1" {
		t.Fatalf("audit actor %q, want user:1", actor)
	}
	// Logout ends the session.
	ava.do("POST", "/api/logout", nil)
	if code, _ := ava.do("GET", "/api/trips", nil); code != 401 {
		t.Fatalf("after logout: %d, want 401", code)
	}
}

func TestCSRFIsRequiredForWrites(t *testing.T) {
	e := setup(t)
	ava := e.login("ava@example.test", "ava-password-1")
	token := ava.csrf
	ava.csrf = "" // a forged cross-site request carries the cookie but not the token
	if code, _ := ava.do("POST", "/api/trips", map[string]any{"origin": 0, "dest": 5, "start_soc": 0.8}); code != 403 {
		t.Fatalf("write without CSRF token: %d, want 403", code)
	}
	ava.csrf = "wrong"
	if code, _ := ava.do("POST", "/api/trips", map[string]any{"origin": 0, "dest": 5, "start_soc": 0.8}); code != 403 {
		t.Fatalf("write with wrong CSRF token: %d, want 403", code)
	}
	ava.csrf = token
	if code, _ := ava.do("GET", "/api/trips", nil); code != 200 {
		t.Fatal("reads don't need the token")
	}
}

func TestLoginIsRateLimited(t *testing.T) {
	e := setup(t)
	s := &api.Server{App: e.app, Static: web.FS, Auth: e.app.Auth, Payments: e.app.Payments, WebhookSecret: secret,
		LoginIDLimit: ratelimit.PerMinute(3, 3)}
	srv := httptest.NewServer(s.Routes())
	defer srv.Close()
	var last *http.Response
	for i := 0; i < 4; i++ {
		b, _ := json.Marshal(map[string]string{"email": "ava@example.test", "password": "guess-" + fmt.Sprint(i)})
		resp, err := http.Post(srv.URL+"/api/login", "application/json", bytes.NewReader(b))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		last = resp
	}
	if last.StatusCode != 429 || last.Header.Get("Retry-After") == "" {
		t.Fatalf("4th guess: %d (Retry-After %q), want 429 with Retry-After", last.StatusCode, last.Header.Get("Retry-After"))
	}
}

// runJobs processes queued jobs of one kind, like a worker would.
func runJobs(t *testing.T, e *env, kind string) {
	ctx := context.Background()
	for {
		var id int64
		if err := e.pool.QueryRow(ctx, `SELECT id FROM jobs WHERE kind = $1 AND status = 'queued' ORDER BY id LIMIT 1`, kind).Scan(&id); err != nil {
			return
		}
		e.pool.Exec(ctx, `UPDATE jobs SET priority = 10000 WHERE id = $1`, id) // make sure Claim picks this one
		j, err := jobs.Claim(ctx, e.pool, "test")
		if err != nil || j == nil {
			t.Fatalf("claim: %v", err)
		}
		var p struct {
			EventID string `json:"event_id"`
		}
		j.Decode(&p)
		if err := e.app.Payments.ProcessEvent(ctx, p.EventID); err != nil {
			t.Fatal(err)
		}
		jobs.Complete(ctx, e.pool, j, "test")
	}
}

func (e *env) sendWebhook(ev payments.Event, at time.Time, key []byte) (int, []byte) {
	body, _ := json.Marshal(ev)
	req, _ := http.NewRequest("POST", e.srv.URL+"/api/webhooks/payments", bytes.NewReader(body))
	req.Header.Set(payments.SignatureHeader, payments.Sign(key, at, body))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, b
}

func TestCheckoutAndWebhook(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	ava := e.login("ava@example.test", "ava-password-1")
	tripID := ava.planTrip()

	code, body := ava.do("POST", fmt.Sprintf("/api/trips/%d/checkout", tripID), nil)
	if code != 200 {
		t.Fatalf("checkout: %d %s", code, body)
	}
	var p payments.Payment
	json.Unmarshal(body, &p)
	if p.AmountCents <= 0 || !strings.HasSuffix(p.CheckoutURL, p.ProviderRef) || len(p.BookingIDs) == 0 {
		t.Fatalf("payment %+v", p)
	}
	// Checking out again returns the same open checkout.
	_, body2 := ava.do("POST", fmt.Sprintf("/api/trips/%d/checkout", tripID), nil)
	var p2 payments.Payment
	json.Unmarshal(body2, &p2)
	if p2.ID != p.ID {
		t.Fatalf("second checkout made a new payment %d, want %d", p2.ID, p.ID)
	}

	ev := payments.Event{ID: "evt_ok_1", Type: "payment.succeeded"}
	ev.Data.ProviderRef, ev.Data.AmountCents, ev.Data.Currency = p.ProviderRef, p.AmountCents, "EUR"

	// Forged and stale webhooks are refused and change nothing.
	if code, _ := e.sendWebhook(ev, time.Now(), []byte("attacker")); code != 401 {
		t.Fatalf("forged webhook: %d, want 401", code)
	}
	if code, _ := e.sendWebhook(ev, time.Now().Add(-time.Hour), secret); code != 401 {
		t.Fatalf("stale webhook: %d, want 401", code)
	}
	// The real one, delivered twice.
	if code, b := e.sendWebhook(ev, time.Now(), secret); code != 200 || strings.Contains(string(b), `"duplicate":true`) {
		t.Fatalf("webhook: %d %s", code, b)
	}
	if _, b := e.sendWebhook(ev, time.Now(), secret); !strings.Contains(string(b), `"duplicate":true`) {
		t.Fatalf("second delivery should be flagged duplicate: %s", b)
	}
	var queued int
	e.pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE kind = $1`, payments.JobProcessEvent).Scan(&queued)
	if queued != 1 {
		t.Fatalf("%d processing jobs, want exactly 1 despite two deliveries", queued)
	}
	runJobs(t, e, payments.JobProcessEvent)

	var status string
	e.pool.QueryRow(ctx, `SELECT status FROM payments WHERE id = $1`, p.ID).Scan(&status)
	var pending, confirmed int
	e.pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE status = 'pending_payment'), count(*) FILTER (WHERE status = 'confirmed')
		FROM bookings WHERE trip_id = $1`, tripID).Scan(&pending, &confirmed)
	if status != "succeeded" || pending != 0 || confirmed != len(p.BookingIDs) {
		t.Fatalf("payment %s, bookings pending %d confirmed %d", status, pending, confirmed)
	}
	if code, _ := ava.do("POST", fmt.Sprintf("/api/trips/%d/checkout", tripID), nil); code != 400 {
		t.Fatalf("checkout of a paid trip: %d, want 400 (nothing to pay)", code)
	}
}

// Money that arrives after the bookings expired must not be kept silently.
func TestLatePaymentIsFlaggedForRefund(t *testing.T) {
	e := setup(t)
	ctx := context.Background()
	ava := e.login("ava@example.test", "ava-password-1")
	tripID := ava.planTrip()
	_, body := ava.do("POST", fmt.Sprintf("/api/trips/%d/checkout", tripID), nil)
	var p payments.Payment
	json.Unmarshal(body, &p)

	for _, id := range p.BookingIDs { // the 10-minute window passes
		e.app.Bookings.ExpireIfUnpaid(ctx, id)
	}
	ev := payments.Event{ID: "evt_late", Type: "payment.succeeded"}
	ev.Data.ProviderRef, ev.Data.AmountCents, ev.Data.Currency = p.ProviderRef, p.AmountCents, "EUR"
	if code, _ := e.sendWebhook(ev, time.Now(), secret); code != 200 {
		t.Fatal("webhook refused")
	}
	runJobs(t, e, payments.JobProcessEvent)
	var status, note string
	e.pool.QueryRow(ctx, `SELECT status, coalesce(note, '') FROM payments WHERE id = $1`, p.ID).Scan(&status, &note)
	if status != "refund_due" || !strings.Contains(note, "expired") {
		t.Fatalf("status %s note %q, want refund_due", status, note)
	}
}

func TestDirectBookingLimits(t *testing.T) {
	e := setup(t)
	ava := e.login("ava@example.test", "ava-password-1")
	at := time.Now().Add(time.Hour).Truncate(time.Minute)
	book := func(charger int, start time.Time, d time.Duration) int {
		code, _ := ava.do("POST", "/api/bookings", map[string]any{"charger_id": charger, "start": start, "end": start.Add(d)})
		return code
	}
	if code := book(5, at, 3*time.Hour); code != 400 {
		t.Fatalf("3-hour booking: %d, want 400", code)
	}
	if code := book(5, at.Add(72*time.Hour), time.Hour); code != 400 {
		t.Fatalf("booking 3 days ahead: %d, want 400", code)
	}
	if code := book(5, at.Add(-2*time.Hour), time.Hour); code != 400 {
		t.Fatalf("booking in the past: %d, want 400", code)
	}
	if book(5, at, time.Hour) != 201 || book(6, at, time.Hour) != 201 {
		t.Fatal("two normal bookings should succeed")
	}
	if code := book(7, at, time.Hour); code != 400 {
		t.Fatalf("third unpaid booking: %d, want 400", code)
	}
}

// /metrics is only on the public listener with the bearer token, and the
// profiler never is (it lives on the separate ops listener).
func TestOpsEndpointsNeedToken(t *testing.T) {
	e := setup(t)
	get := func(path, token string) int {
		req, _ := http.NewRequest("GET", e.srv.URL+path, nil)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	if code := get("/metrics", ""); code != 401 {
		t.Fatalf("metrics without token: %d, want 401", code)
	}
	if code := get("/metrics", "metrics-test-token"); code != 200 {
		t.Fatalf("metrics with token: %d, want 200", code)
	}
	if code := get("/debug/pprof/", "metrics-test-token"); code == 200 {
		t.Fatal("pprof must not be served on the public listener")
	}
}

// The phone view picks places by name; each must map to a real road node.
func TestPlacesHaveNodes(t *testing.T) {
	e := setup(t)
	resp, err := http.Get(e.srv.URL + "/api/places")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var places []struct {
		Name string `json:"name"`
		Kind string `json:"kind"`
		Node int    `json:"node"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&places); err != nil {
		t.Fatal(err)
	}
	if len(places) == 0 {
		t.Skip("seeded map has no named places")
	}
	n := len(e.app.Graph.Nodes)
	for _, p := range places {
		if p.Name == "" || p.Node < 0 || p.Node >= n {
			t.Fatalf("bad place %+v", p)
		}
	}
}
