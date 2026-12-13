// Package booking reserves charger time slots. Double-booking is prevented
// by the bookings_no_overlap exclusion constraint, not by app code.
package booking

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"evcharge/internal/db"
	"evcharge/internal/jobs"
	"evcharge/internal/planner"
)

var (
	ErrSlotTaken       = errors.New("charger already booked for an overlapping slot")
	ErrChargerUnusable = errors.New("charger is not available (maintenance, offline or overheated)")
	ErrNotFound        = errors.New("booking not found")
	ErrBadState        = errors.New("booking is not in a state that allows this")
	ErrBadSlot         = errors.New("slot must have start < end")
)

// PaymentWindow is how long a booking may stay unpaid before the
// expire_booking job cancels it.
var PaymentWindow = 10 * time.Minute

const JobExpire = "expire_booking"

type Booking struct {
	ID           int64      `json:"id"`
	ChargerID    int        `json:"charger_id"`
	DriverID     int        `json:"driver_id"`
	TripID       *int64     `json:"trip_id"`
	Start        time.Time  `json:"start"`
	End          time.Time  `json:"end"`
	Status       string     `json:"status"`
	CancelReason *string    `json:"cancel_reason"`
	CreatedAt    time.Time  `json:"created_at"`
	PaidAt       *time.Time `json:"paid_at"`
}

type Request struct {
	ChargerID int       `json:"charger_id"`
	DriverID  int       `json:"driver_id"`
	TripID    *int64    `json:"trip_id,omitempty"`
	Start     time.Time `json:"start"`
	End       time.Time `json:"end"`
}

const cols = `id, charger_id, driver_id, trip_id, lower(slot), upper(slot), status, cancel_reason, created_at, paid_at`

func scan(row pgx.Row) (*Booking, error) {
	b := &Booking{}
	err := row.Scan(&b.ID, &b.ChargerID, &b.DriverID, &b.TripID, &b.Start, &b.End, &b.Status, &b.CancelReason, &b.CreatedAt, &b.PaidAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	return b, err
}

type Service struct{ DB *pgxpool.Pool }

// Create books one slot in its own transaction.
func (s *Service) Create(ctx context.Context, actor string, r Request) (*Booking, error) {
	var b *Booking
	err := pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		if err := db.SetActor(ctx, tx, actor); err != nil {
			return err
		}
		var err error
		b, err = CreateTx(ctx, tx, r)
		return err
	})
	return b, err
}

// CreateTx books one slot inside the caller's transaction, so a trip can
// book all of its stops atomically. It:
//  1. reads and locks the charger (FOR NO KEY UPDATE). This blocks a
//     concurrent "mark overheated" until we commit, so we never book a
//     charger that went bad during this transaction, and it makes writers
//     for one charger take turns (see LockChargers);
//  2. inserts the booking; the exclusion constraint rejects an overlap;
//  3. enqueues the payment-expiry job in the same transaction.
func CreateTx(ctx context.Context, tx pgx.Tx, r Request) (*Booking, error) {
	if !r.Start.Before(r.End) {
		return nil, ErrBadSlot
	}
	var status, health string
	err := tx.QueryRow(ctx, `SELECT status, health FROM chargers WHERE id = $1 FOR NO KEY UPDATE`, r.ChargerID).Scan(&status, &health)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("charger %d: %w", r.ChargerID, ErrNotFound)
	}
	if err != nil {
		return nil, err
	}
	if status != "available" || health != "ok" {
		return nil, fmt.Errorf("charger %d (%s/%s): %w", r.ChargerID, status, health, ErrChargerUnusable)
	}

	// A savepoint, so a constraint violation leaves the outer transaction
	// usable. The caller decides whether to retry or give up.
	sp, err := tx.Begin(ctx)
	if err != nil {
		return nil, err
	}
	b, err := scan(sp.QueryRow(ctx, `
		INSERT INTO bookings (charger_id, driver_id, trip_id, slot)
		VALUES ($1, $2, $3, tstzrange($4, $5, '[)'))
		RETURNING `+cols, r.ChargerID, r.DriverID, r.TripID, r.Start, r.End))
	if err != nil {
		_ = sp.Rollback(ctx)
		if db.SQLState(err) == db.ExclusionViolation {
			return nil, fmt.Errorf("charger %d %s–%s: %w", r.ChargerID,
				r.Start.Format("15:04"), r.End.Format("15:04"), ErrSlotTaken)
		}
		return nil, err
	}
	if err := sp.Commit(ctx); err != nil {
		return nil, err
	}

	_, _, err = jobs.Enqueue(ctx, tx, JobExpire, map[string]int64{"booking_id": b.ID}, jobs.Options{
		Priority:  jobs.PriorityNormal,
		RunAt:     b.CreatedAt.Add(PaymentWindow),
		DedupeKey: fmt.Sprintf("expire_booking:%d", b.ID),
	})
	return b, err
}

// Get loads one booking.
func (s *Service) Get(ctx context.Context, id int64) (*Booking, error) {
	return scan(s.DB.QueryRow(ctx, `SELECT `+cols+` FROM bookings WHERE id = $1`, id))
}

// transition moves one booking from an allowed status to a new one.
func transition(ctx context.Context, q jobs.DBTX, id int64, from []string, to string, reason *string) (*Booking, error) {
	b, err := scan(q.QueryRow(ctx, `
		UPDATE bookings
		SET status = $3, cancel_reason = coalesce($4, cancel_reason),
		    paid_at = CASE WHEN $3 = 'confirmed' THEN now() ELSE paid_at END
		WHERE id = $1 AND status = ANY ($2)
		RETURNING `+cols, id, from, to, reason))
	if errors.Is(err, ErrNotFound) {
		var exists bool
		_ = q.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM bookings WHERE id = $1)`, id).Scan(&exists)
		if exists {
			return nil, ErrBadState
		}
	}
	return b, err
}

func (s *Service) inTx(ctx context.Context, actor string, fn func(pgx.Tx) error) error {
	return pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		if err := db.SetActor(ctx, tx, actor); err != nil {
			return err
		}
		return fn(tx)
	})
}

// Pay confirms a booking that is waiting for payment.
func (s *Service) Pay(ctx context.Context, actor string, id int64) (b *Booking, err error) {
	err = s.inTx(ctx, actor, func(tx pgx.Tx) error {
		if err := LockChargersOfBookings(ctx, tx, []int64{id}); err != nil {
			return err
		}
		b, err = transition(ctx, tx, id, []string{"pending_payment"}, "confirmed", nil)
		return err
	})
	return b, err
}

// Lock ordering for anything that writes live bookings.
//
// The exclusion constraint is checked after the new index entry goes in.
// So when two transactions write overlapping live slots at the same
// moment, each one finds the other's uncommitted row and waits for it to
// finish: a deadlock, which Postgres only breaks after deadlock_timeout
// (1 s). The writes can be two inserts, or an insert and a confirm
// (pending_payment -> confirmed writes a new row version that the
// constraint checks again). Under load this showed up as 500s and
// multi-second tails.
//
// So every writer of live bookings first locks the chargers involved with
// FOR NO KEY UPDATE, in charger id order. Writers for the same charger take
// turns (each holds the lock for a few milliseconds), writers for
// different chargers still run in parallel, and the loser of a race gets an
// ordinary exclusion error and re-plans. Sorting by id keeps two multi-stop
// trips from locking the same chargers in opposite orders. FOR NO KEY
// UPDATE rather than FOR UPDATE leaves the foreign-key checks of bookings
// (FOR KEY SHARE) unblocked.

// LockChargers locks the chargers for writing bookings, in id order.
func LockChargers(ctx context.Context, tx pgx.Tx, chargerIDs []int) error {
	_, err := tx.Exec(ctx, `SELECT 1 FROM chargers WHERE id = ANY ($1) ORDER BY id FOR NO KEY UPDATE`, chargerIDs)
	return err
}

// LockChargersOfBookings takes FOR NO KEY UPDATE on the chargers of these
// bookings, in id order. Used before confirming bookings.
func LockChargersOfBookings(ctx context.Context, tx pgx.Tx, bookingIDs []int64) error {
	_, err := tx.Exec(ctx, `SELECT 1 FROM chargers WHERE id IN (SELECT charger_id FROM bookings WHERE id = ANY ($1))
		ORDER BY id FOR NO KEY UPDATE`, bookingIDs)
	return err
}

// Cancel cancels a live booking.
func (s *Service) Cancel(ctx context.Context, actor string, id int64, reason string) (b *Booking, err error) {
	err = s.inTx(ctx, actor, func(tx pgx.Tx) error {
		b, err = CancelTx(ctx, tx, id, reason)
		return err
	})
	return b, err
}

func CancelTx(ctx context.Context, tx pgx.Tx, id int64, reason string) (*Booking, error) {
	return transition(ctx, tx, id, []string{"pending_payment", "confirmed"}, "cancelled", &reason)
}

// ExpireIfUnpaid is the expire_booking job. If the booking was paid or
// cancelled in the meantime it does nothing, so the job is safe to run
// more than once.
func (s *Service) ExpireIfUnpaid(ctx context.Context, id int64) (expired bool, err error) {
	err = s.inTx(ctx, "job:expire_booking", func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
			UPDATE bookings SET status = 'expired', cancel_reason = 'not paid within payment window'
			WHERE id = $1 AND status = 'pending_payment'`, id)
		expired = tag.RowsAffected() == 1
		return err
	})
	return expired, err
}

type Filter struct {
	DriverID  int
	ChargerID int
	TripID    int64
	Live      bool // only pending_payment / confirmed
	Limit     int
}

func (s *Service) List(ctx context.Context, f Filter) ([]Booking, error) {
	if f.Limit <= 0 || f.Limit > 500 {
		f.Limit = 100
	}
	rows, err := s.DB.Query(ctx, `
		SELECT `+cols+` FROM bookings
		WHERE ($1 = 0 OR driver_id = $1) AND ($2 = 0 OR charger_id = $2) AND ($3 = 0 OR trip_id = $3)
		  AND (NOT $4 OR status IN ('pending_payment', 'confirmed'))
		ORDER BY lower(slot) DESC LIMIT $5`, f.DriverID, f.ChargerID, f.TripID, f.Live, f.Limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Booking, error) {
		b, err := scan(r)
		if err != nil {
			return Booking{}, err
		}
		return *b, nil
	})
}

// LoadSchedule snapshots every live booking that overlaps [from, to) into
// a planner.Schedule. The planner checks availability against it; the
// constraint is still the final say when the plan is booked.
func LoadSchedule(ctx context.Context, q jobs.DBTX, from, to time.Time, excludeTrip int64) (planner.Schedule, error) {
	rows, err := q.Query(ctx, `
		SELECT charger_id, lower(slot), upper(slot) FROM bookings
		WHERE status IN ('pending_payment', 'confirmed')
		  AND slot && tstzrange($1, $2, '[)')
		  AND (trip_id IS NULL OR trip_id <> $3)
		ORDER BY charger_id, lower(slot)`, from, to, excludeTrip)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	sc := planner.Schedule{}
	for rows.Next() {
		var c int
		var s, e time.Time
		if err := rows.Scan(&c, &s, &e); err != nil {
			return nil, err
		}
		sc.Add(c, s, e)
	}
	return sc, rows.Err()
}
