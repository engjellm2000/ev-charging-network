package payments

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"html/template"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"evcharge/internal/auth"
)

// MockProvider stands in for a real payment provider during development.
// It serves a hosted checkout page and, when the driver pays or declines,
// sends a signed webhook to the app the way a real provider would: over
// HTTP, signed with the shared secret, and "at least once". To show that,
// it deliberately delivers every event twice.
//
// It only runs when the server is started with -mock-payments. In
// production a real provider replaces it, and nothing else changes.
type MockProvider struct {
	Payments   *Service
	Secret     []byte
	WebhookURL string // e.g. http://127.0.0.1:8080/api/webhooks/payments
	ReturnURL  string // where the browser goes after checkout; "?trip=<id>" is added
	Client     *http.Client
}

var checkoutPage = template.Must(template.New("checkout").Parse(`<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>MockPay checkout</title>
<style>
 body { font: 16px/1.5 system-ui, sans-serif; background: #F3F1FA; color: #222; display: grid; place-items: center; min-height: 100vh; margin: 0; }
 main { background: #fff; padding: 28px 32px; border-radius: 10px; width: min(380px, 90vw); box-shadow: 0 2px 14px rgba(40,20,90,.12); }
 h1 { margin: 0 0 4px; font-size: 20px; color: #4B2E9A; }
 .amt { font-size: 34px; font-weight: 700; margin: 14px 0; }
 p { color: #555; margin: 0 0 6px; }
 form { display: flex; gap: 10px; margin-top: 20px; }
 button { flex: 1; padding: 10px; border-radius: 6px; font: inherit; cursor: pointer; border: 1px solid #4B2E9A; }
 .pay { background: #4B2E9A; color: #fff; } .decline { background: #fff; color: #4B2E9A; }
 small { display: block; margin-top: 16px; color: #888; }
</style></head><body><main>
<h1>MockPay</h1>
<p>Test checkout. No real money moves.</p>
<div class="amt">€{{.Amount}}</div>
<p>Charging bookings for trip {{.TripID}} ({{.Stops}} {{if eq .Stops 1}}stop{{else}}stops{{end}})</p>
{{if eq .Status "pending"}}
<form method="post">
  <button class="pay" name="result" value="succeeded">Pay €{{.Amount}}</button>
  <button class="decline" name="result" value="failed">Decline</button>
</form>
{{else}}<p><b>This checkout is already {{.Status}}.</b></p>{{end}}
<small>Reference {{.Ref}}</small>
</main></body></html>`))

func (m *MockProvider) Routes(mux *http.ServeMux) {
	mux.HandleFunc("GET /mockpay/{ref}", m.page)
	mux.HandleFunc("POST /mockpay/{ref}", m.submit)
}

func (m *MockProvider) page(w http.ResponseWriter, r *http.Request) {
	p, err := m.Payments.ByRef(r.Context(), r.PathValue("ref"))
	if err != nil {
		http.Error(w, "unknown checkout", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_ = checkoutPage.Execute(w, map[string]any{
		"Amount": fmt.Sprintf("%.2f", float64(p.AmountCents)/100), "TripID": p.TripID,
		"Stops": len(p.BookingIDs), "Status": p.Status, "Ref": p.ProviderRef,
	})
}

func (m *MockProvider) submit(w http.ResponseWriter, r *http.Request) {
	p, err := m.Payments.ByRef(r.Context(), r.PathValue("ref"))
	if err != nil {
		http.Error(w, "unknown checkout", http.StatusNotFound)
		return
	}
	result := r.FormValue("result")
	if result != "succeeded" && result != "failed" {
		http.Error(w, "bad result", http.StatusBadRequest)
		return
	}
	ev := Event{ID: "evt_" + auth.RandomToken(12), Type: "payment." + result}
	ev.Data.ProviderRef = p.ProviderRef
	ev.Data.AmountCents = p.AmountCents
	ev.Data.Currency = p.Currency
	body, _ := json.Marshal(ev)
	go m.deliver(body) // providers send webhooks asynchronously
	ret := m.ReturnURL
	if q := r.URL.Query().Get("return"); SafeReturnPath(q) {
		ret = q // e.g. the phone view, which sent the driver here
	}
	http.Redirect(w, r, fmt.Sprintf("%s?trip=%d&checkout=%s", ret, p.TripID, result), http.StatusSeeOther)
}

// SafeReturnPath accepts only a path on this site ("/drive/"), never
// another host ("//evil.example", "https://..."), so the checkout can't be
// used to send people elsewhere.
func SafeReturnPath(p string) bool {
	return strings.HasPrefix(p, "/") && !strings.HasPrefix(p, "//") && !strings.ContainsAny(p, "\\?#\r\n")
}

// deliver posts the event with retries, then posts it once more to
// simulate at-least-once delivery.
func (m *MockProvider) deliver(body []byte) {
	client := m.Client
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	send := func() error {
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, m.WebhookURL, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(SignatureHeader, Sign(m.Secret, time.Now(), body))
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		resp.Body.Close()
		if resp.StatusCode >= 300 {
			return fmt.Errorf("webhook answered %s", resp.Status)
		}
		return nil
	}
	for attempt, wait := 1, 500*time.Millisecond; attempt <= 5; attempt, wait = attempt+1, wait*2 {
		if err := send(); err != nil {
			slog.Warn("mockpay: webhook delivery failed, retrying", "attempt", attempt, "err", err)
			time.Sleep(wait)
			continue
		}
		time.Sleep(2 * time.Second)
		if err := send(); err == nil {
			slog.Info("mockpay: delivered the same event a second time (at-least-once)")
		}
		return
	}
}
