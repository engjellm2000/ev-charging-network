package api

import (
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"evcharge/internal/auth"
	"evcharge/internal/metrics"
	"evcharge/internal/payments"
	"evcharge/internal/ratelimit"
	"evcharge/internal/trip"
)

func (s *Server) login(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Email    string `json:"email"`
		Password string `json:"password"`
	}
	if err := decode(r, &req); err != nil {
		fail(w, err)
		return
	}
	// Two limits: per IP (one machine guessing many accounts) and per email
	// (many machines guessing one account).
	if ok, wait := s.LoginIPLimit.AllowCtx(r.Context(), ratelimit.ClientIP(r, s.TrustProxy)); !ok {
		ratelimit.TooMany(w, wait)
		return
	}
	if ok, wait := s.LoginIDLimit.AllowCtx(r.Context(), strings.ToLower(strings.TrimSpace(req.Email))); !ok {
		ratelimit.TooMany(w, wait)
		return
	}
	u, token, err := s.Auth.Login(r.Context(), req.Email, req.Password)
	if errors.Is(err, auth.ErrBadLogin) {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": err.Error()})
		return
	}
	if err != nil {
		fail(w, err)
		return
	}
	auth.SetCookie(w, token, s.SecureCookies)
	writeJSON(w, 200, u)
}

func (s *Server) logout(w http.ResponseWriter, r *http.Request) {
	if c, err := r.Cookie(auth.CookieName); err == nil {
		_ = s.Auth.Logout(r.Context(), c.Value)
	}
	auth.ClearCookie(w, s.SecureCookies)
	writeJSON(w, 200, map[string]string{"status": "logged out"})
}

// me returns the logged-in user, including the CSRF token the page must
// send back on writes. A page on another site can't read this response
// (same-origin policy), so it can't learn the token.
func (s *Server) me(w http.ResponseWriter, r *http.Request) {
	u := auth.FromContext(r.Context())
	if u == nil {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": auth.ErrUnauthorized.Error()})
		return
	}
	writeJSON(w, 200, u)
}

// ownTrip loads a trip the caller may see: their own, or any for an
// operator. Other people's trips look exactly like missing ones.
func (s *Server) ownTrip(r *http.Request, id int64) (*trip.Trip, error) {
	t, err := s.App.Trips.Get(r.Context(), id)
	if err != nil {
		return nil, err
	}
	if u := me(r); t.DriverID != u.ID && !u.IsOperator() {
		return nil, trip.ErrNotFound
	}
	return t, nil
}

func (s *Server) checkout(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r)
	if err != nil {
		fail(w, err)
		return
	}
	p, err := s.Payments.Checkout(r.Context(), me(r), id)
	if err != nil {
		fail(w, err)
		return
	}
	writeJSON(w, 200, p)
}

// webhook receives payment events from the provider. It authenticates the
// request by its signature, stores the event once, and leaves the work to
// a job, so the provider gets a fast 200.
func (s *Server) webhook(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<10))
	if err != nil {
		writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "body too large"})
		return
	}
	if err := payments.Verify(s.WebhookSecret, r.Header.Get(payments.SignatureHeader), body, time.Now()); err != nil {
		if errors.Is(err, payments.ErrStale) {
			metricWebhooks.Inc("stale")
		} else {
			metricWebhooks.Inc("bad_signature")
		}
		slog.Warn("rejected payment webhook", "err", err, "ip", ratelimit.ClientIP(r, s.TrustProxy))
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": err.Error()})
		return
	}
	dup, err := s.Payments.ReceiveWebhook(r.Context(), body)
	if err != nil {
		metricWebhooks.Inc("malformed")
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if dup {
		metricWebhooks.Inc("duplicate")
	} else {
		metricWebhooks.Inc("accepted")
	}
	if dup {
		slog.Info("payment webhook: duplicate delivery ignored")
	}
	writeJSON(w, 200, map[string]bool{"received": true, "duplicate": dup})
}

var metricWebhooks = metrics.NewCounter("evcharge_payment_webhooks_total",
	"Payment webhook deliveries by result (accepted, duplicate, bad_signature, stale, malformed).", "result")
