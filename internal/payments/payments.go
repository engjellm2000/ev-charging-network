// Package payments takes payment for a trip's bookings through an external
// provider's hosted checkout and signed webhooks.
//
// Flow:
//  1. Checkout: the app prices the trip's unpaid bookings, records a
//     pending payment (with the exact booking ids it covers), and sends the
//     driver to the provider's checkout page.
//  2. The provider calls POST /api/webhooks/payments with a signed event.
//     The handler checks the signature and timestamp, stores the event
//     once (deduplicated by event id), and enqueues a job in the same
//     transaction. It answers 200 straight away; providers retry on slow
//     or failed replies.
//  3. The job applies the event: on success it confirms the covered
//     bookings that are still pending. If some expired before the money
//     arrived, the payment is marked refund_due instead of silently keeping it.
//
// The browser redirect back from checkout is never trusted as proof of
// payment; only a verified webhook confirms bookings.
package payments

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"evcharge/internal/auth"
	"evcharge/internal/booking"
	"evcharge/internal/db"
	"evcharge/internal/jobs"
)

const (
	SignatureHeader = "Payment-Signature"
	JobProcessEvent = "process_payment_event"
	Tolerance       = 5 * time.Minute // max age of a signed webhook

	PricePerKWhCents = 45  // €0.45 per kWh
	FeePerStopCents  = 100 // €1.00 booking fee per stop
)

var (
	ErrBadSignature = errors.New("webhook signature is missing, malformed or wrong")
	ErrStale        = errors.New("webhook timestamp is outside the allowed window")
	ErrNothingToPay = errors.New("this trip has no unpaid bookings")
	ErrNotFound     = errors.New("payment not found")
)

// ---- signatures -------------------------------------------------------------

// Sign returns the header value for body at time ts:
// "t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<body>")>".
// The timestamp is inside the MAC, so an old request can't be replayed with
// a new timestamp.
func Sign(secret []byte, ts time.Time, body []byte) string {
	t := strconv.FormatInt(ts.Unix(), 10)
	return "t=" + t + ",v1=" + mac(secret, t, body)
}

func mac(secret []byte, t string, body []byte) string {
	m := hmac.New(sha256.New, secret)
	m.Write([]byte(t))
	m.Write([]byte("."))
	m.Write(body)
	return hex.EncodeToString(m.Sum(nil))
}

// Verify checks a signature header against body. It accepts any v1 entry,
// so the provider can sign with an old and a new secret while rotating.
func Verify(secret []byte, header string, body []byte, now time.Time) error {
	var t string
	var sigs []string
	for _, part := range strings.Split(header, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			continue
		}
		switch k {
		case "t":
			t = v
		case "v1":
			sigs = append(sigs, v)
		}
	}
	if t == "" || len(sigs) == 0 {
		return ErrBadSignature
	}
	sec, err := strconv.ParseInt(t, 10, 64)
	if err != nil {
		return ErrBadSignature
	}
	if d := now.Sub(time.Unix(sec, 0)); math.Abs(d.Seconds()) > Tolerance.Seconds() {
		return ErrStale
	}
	want := mac(secret, t, body)
	for _, s := range sigs {
		if hmac.Equal([]byte(s), []byte(want)) { // constant-time
			return nil
		}
	}
	return ErrBadSignature
}

// ---- events -------------------------------------------------------------------

// Event is what the provider sends.
type Event struct {
	ID   string `json:"id"`
	Type string `json:"type"` // payment.succeeded | payment.failed
	Data struct {
		ProviderRef string `json:"provider_ref"`
		AmountCents int    `json:"amount_cents"`
		Currency    string `json:"currency"`
	} `json:"data"`
}

// ---- service --------------------------------------------------------------

type Payment struct {
	ID          int64     `json:"id"`
	TripID      int64     `json:"trip_id"`
	DriverID    int       `json:"driver_id"`
	AmountCents int       `json:"amount_cents"`
	Currency    string    `json:"currency"`
	Status      string    `json:"status"`
	ProviderRef string    `json:"provider_ref"`
	BookingIDs  []int64   `json:"booking_ids"`
	Note        *string   `json:"note"`
	CreatedAt   time.Time `json:"created_at"`
	CheckoutURL string    `json:"checkout_url,omitempty"`
}

const payCols = `id, trip_id, driver_id, amount_cents, currency, status, provider_ref, booking_ids, note, created_at`

func scanPayment(row pgx.Row) (*Payment, error) {
	p := &Payment{}
	err := row.Scan(&p.ID, &p.TripID, &p.DriverID, &p.AmountCents, &p.Currency, &p.Status, &p.ProviderRef, &p.BookingIDs, &p.Note, &p.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	return p, err
}

type Service struct {
	DB *pgxpool.Pool
	// CheckoutBase is the provider's hosted checkout URL; the payment's
	// provider_ref is appended.
	CheckoutBase string
}

// Price is the amount for a set of bookings: energy at the per-kWh price
// plus a fee per stop.
func Price(energyKWh []float64) int {
	total := 0.0
	for _, e := range energyKWh {
		total += math.Max(0, e)*PricePerKWhCents + FeePerStopCents
	}
	return int(math.Round(total))
}

// Checkout starts payment for the trip's unpaid bookings. An open
// checkout for the same trip is returned again rather than duplicated,
// unless the set of unpaid bookings changed (e.g. after a re-plan).
func (s *Service) Checkout(ctx context.Context, u *auth.User, tripID int64) (*Payment, error) {
	var p *Payment
	err := pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		if err := db.SetActor(ctx, tx, u.Actor()); err != nil {
			return err
		}
		var owner int
		var plan []byte
		err := tx.QueryRow(ctx, `SELECT driver_id, plan FROM trips WHERE id = $1 FOR UPDATE`, tripID).Scan(&owner, &plan)
		if errors.Is(err, pgx.ErrNoRows) || (err == nil && owner != u.ID && !u.IsOperator()) {
			return ErrNotFound // don't reveal other people's trips
		}
		if err != nil {
			return err
		}
		// Unpaid bookings and the energy planned for each.
		var stops struct {
			Stops []struct {
				ChargerID int       `json:"charger_id"`
				Start     time.Time `json:"start"`
				EnergyKWh float64   `json:"energy_kwh"`
			} `json:"stops"`
		}
		_ = json.Unmarshal(plan, &stops)
		rows, err := tx.Query(ctx, `SELECT id, charger_id, lower(slot) FROM bookings
			WHERE trip_id = $1 AND status = 'pending_payment' ORDER BY id`, tripID)
		if err != nil {
			return err
		}
		var ids []int64
		var energy []float64
		for rows.Next() {
			var id int64
			var c int
			var start time.Time
			if err := rows.Scan(&id, &c, &start); err != nil {
				return err
			}
			e := 0.0
			for _, st := range stops.Stops {
				if st.ChargerID == c && st.Start.Equal(start) {
					e = st.EnergyKWh
				}
			}
			ids = append(ids, id)
			energy = append(energy, e)
		}
		rows.Close()
		if len(ids) == 0 {
			return ErrNothingToPay
		}

		existing, err := scanPayment(tx.QueryRow(ctx, `SELECT `+payCols+` FROM payments WHERE trip_id = $1 AND status = 'pending'`, tripID))
		if err == nil && sameIDs(existing.BookingIDs, ids) {
			p = existing
			return nil
		}
		if err == nil { // stale checkout for a different set of bookings
			if _, err := tx.Exec(ctx, `UPDATE payments SET status = 'failed', note = 'superseded by a new checkout', updated_at = now() WHERE id = $1`, existing.ID); err != nil {
				return err
			}
		} else if !errors.Is(err, ErrNotFound) {
			return err
		}
		p, err = scanPayment(tx.QueryRow(ctx, `
			INSERT INTO payments (trip_id, driver_id, amount_cents, provider_ref, booking_ids)
			VALUES ($1, $2, $3, $4, $5) RETURNING `+payCols,
			tripID, owner, Price(energy), "pay_"+auth.RandomToken(12), ids))
		return err
	})
	if p != nil {
		p.CheckoutURL = s.CheckoutBase + p.ProviderRef
	}
	return p, err
}

func sameIDs(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// ReceiveWebhook stores a verified event and enqueues its processing, in
// one transaction. It returns duplicate=true if the event was seen before.
func (s *Service) ReceiveWebhook(ctx context.Context, body []byte) (duplicate bool, err error) {
	var ev Event
	if err := json.Unmarshal(body, &ev); err != nil || ev.ID == "" || ev.Type == "" {
		return false, fmt.Errorf("malformed event: %w", errors.Join(err, errors.New("need id and type")))
	}
	err = pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `INSERT INTO webhook_events (event_id, type, payload) VALUES ($1, $2, $3)
			ON CONFLICT (event_id) DO NOTHING`, ev.ID, ev.Type, body)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			duplicate = true
			return nil
		}
		_, _, err = jobs.Enqueue(ctx, tx, JobProcessEvent, map[string]string{"event_id": ev.ID},
			jobs.Options{Priority: jobs.PriorityHigh, DedupeKey: "payment_event:" + ev.ID})
		return err
	})
	return duplicate, err
}

// ProcessEvent is the process_payment_event job. It is idempotent: a
// payment that is no longer pending is left alone.
func (s *Service) ProcessEvent(ctx context.Context, eventID string) error {
	return pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		if err := db.SetActor(ctx, tx, "webhook:payments"); err != nil {
			return err
		}
		var body []byte
		if err := tx.QueryRow(ctx, `SELECT payload FROM webhook_events WHERE event_id = $1`, eventID).Scan(&body); err != nil {
			return jobs.Permanent(fmt.Errorf("event %s: %w", eventID, err))
		}
		var ev Event
		if err := json.Unmarshal(body, &ev); err != nil {
			return jobs.Permanent(err)
		}
		// Lock order matches Checkout and Replan: trip, then payment, then
		// chargers. Locking the trip makes a payment and a re-plan of the same
		// trip take turns instead of deadlocking over its bookings.
		var tripID int64
		err := tx.QueryRow(ctx, `SELECT trip_id FROM payments WHERE provider_ref = $1`, ev.Data.ProviderRef).Scan(&tripID)
		if errors.Is(err, pgx.ErrNoRows) {
			return jobs.Permanent(fmt.Errorf("event %s refers to unknown payment %q", eventID, ev.Data.ProviderRef))
		}
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `SELECT 1 FROM trips WHERE id = $1 FOR UPDATE`, tripID); err != nil {
			return err
		}
		p, err := scanPayment(tx.QueryRow(ctx, `SELECT `+payCols+` FROM payments WHERE provider_ref = $1 FOR UPDATE`, ev.Data.ProviderRef))
		if err != nil {
			return err
		}
		if p.Status != "pending" {
			return nil // already settled by an earlier event
		}
		setStatus := func(status, note string) error {
			_, err := tx.Exec(ctx, `UPDATE payments SET status = $2, note = $3, updated_at = now() WHERE id = $1`, p.ID, status, note)
			return err
		}
		switch ev.Type {
		case "payment.failed":
			return setStatus("failed", "declined by provider")
		case "payment.succeeded":
		default:
			return nil // event types we don't use are accepted and ignored
		}
		if ev.Data.AmountCents != p.AmountCents || !strings.EqualFold(ev.Data.Currency, p.Currency) {
			return setStatus("refund_due", fmt.Sprintf("amount mismatch: charged %d %s, expected %d %s",
				ev.Data.AmountCents, ev.Data.Currency, p.AmountCents, p.Currency))
		}
		if err := booking.LockChargersOfBookings(ctx, tx, p.BookingIDs); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `UPDATE bookings SET status = 'confirmed', paid_at = now()
			WHERE id = ANY ($1) AND status = 'pending_payment'`, p.BookingIDs)
		if err != nil {
			return err
		}
		if n := tag.RowsAffected(); n < int64(len(p.BookingIDs)) {
			return setStatus("refund_due", fmt.Sprintf("paid, but %d of %d bookings had already expired or been cancelled",
				int64(len(p.BookingIDs))-n, len(p.BookingIDs)))
		}
		return setStatus("succeeded", "")
	})
}

// ForTrip lists a trip's payments, newest first.
func (s *Service) ForTrip(ctx context.Context, tripID int64) ([]Payment, error) {
	rows, err := s.DB.Query(ctx, `SELECT `+payCols+` FROM payments WHERE trip_id = $1 ORDER BY id DESC`, tripID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Payment, error) {
		p, err := scanPayment(r)
		if err != nil {
			return Payment{}, err
		}
		return *p, nil
	})
}

// ByRef loads a payment by provider reference (used by the mock provider).
func (s *Service) ByRef(ctx context.Context, ref string) (*Payment, error) {
	return scanPayment(s.DB.QueryRow(ctx, `SELECT `+payCols+` FROM payments WHERE provider_ref = $1`, ref))
}
