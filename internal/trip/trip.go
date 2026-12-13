// Package trip joins the pieces: it plans a route using only chargers that
// are healthy (telemetry) and free (bookings), books every stop in one
// transaction, and re-plans when a charger fails.
package trip

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"evcharge/internal/booking"
	"evcharge/internal/db"
	"evcharge/internal/jobs"
	"evcharge/internal/metrics"
	"evcharge/internal/planner"
	"evcharge/internal/roadgraph"
)

const JobReplan = "replan_trip"

var ErrNotFound = errors.New("trip not found")

type Service struct {
	DB    *pgxpool.Pool
	Graph *roadgraph.Graph
	Now   func() time.Time
}

func (s *Service) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

type PlanRequest struct {
	DriverID    int        `json:"driver_id"`
	Origin      int        `json:"origin"`
	Dest        int        `json:"dest"`
	StartSoC    float64    `json:"start_soc"`
	ReserveSoC  float64    `json:"reserve_soc"`
	MaxChargeKW float64    `json:"max_charge_kw"`
	Depart      *time.Time `json:"depart,omitempty"`
	DryRun      bool       `json:"dry_run"` // plan only, book nothing
}

type Trip struct {
	ID        int64             `json:"id"`
	DriverID  int               `json:"driver_id"`
	Origin    int               `json:"origin"`
	Dest      int               `json:"dest"`
	StartSoC  float64           `json:"start_soc"`
	DepartAt  time.Time         `json:"depart_at"`
	Status    string            `json:"status"`
	Revision  int               `json:"revision"`
	Note      *string           `json:"note"`
	Plan      *StoredPlan       `json:"plan"`
	Bookings  []booking.Booking `json:"bookings,omitempty"`
	Position  *Position         `json:"position,omitempty"`
	Payments  any               `json:"payments,omitempty"` // filled in by the API
	UpdatedAt time.Time         `json:"updated_at"`
}

// StoredPlan is what trips.plan holds: the plan plus the vehicle it was
// made for, so a re-plan can use the same car.
type StoredPlan struct {
	planner.Plan
	Vehicle planner.Vehicle `json:"vehicle"`
}

// candidates loads every station with its chargers that may be planned on:
// operator status "available" and telemetry health "ok".
func candidates(ctx context.Context, q jobs.DBTX, exclude map[int]bool) ([]planner.Station, error) {
	rows, err := q.Query(ctx, `
		SELECT s.id, s.name, s.node_id, c.id, c.max_kw
		FROM stations s JOIN chargers c ON c.station_id = s.id
		WHERE c.status = 'available' AND c.health = 'ok'
		ORDER BY s.id, c.max_kw DESC, c.id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []planner.Station
	for rows.Next() {
		var sid, node, cid int
		var name string
		var kw float64
		if err := rows.Scan(&sid, &name, &node, &cid, &kw); err != nil {
			return nil, err
		}
		if exclude[cid] {
			continue
		}
		if len(out) == 0 || out[len(out)-1].ID != sid {
			out = append(out, planner.Station{ID: sid, Name: name, Node: node})
		}
		st := &out[len(out)-1]
		st.Chargers = append(st.Chargers, planner.Charger{ID: cid, MaxKW: kw})
	}
	return out, rows.Err()
}

func (s *Service) vehicle(ctx context.Context, r PlanRequest) (planner.Vehicle, error) {
	v := planner.Vehicle{StartSoC: r.StartSoC, ReserveSoC: r.ReserveSoC, MaxChargeKW: r.MaxChargeKW}
	err := s.DB.QueryRow(ctx, `SELECT battery_kwh, kwh_per_km FROM drivers WHERE id = $1`, r.DriverID).
		Scan(&v.BatteryKWh, &v.KWhPerKm)
	if errors.Is(err, pgx.ErrNoRows) {
		return v, fmt.Errorf("driver %d not found", r.DriverID)
	}
	if v.ReserveSoC <= 0 {
		v.ReserveSoC = 0.10
	}
	if v.MaxChargeKW <= 0 {
		v.MaxChargeKW = 150
	}
	if v.StartSoC <= v.ReserveSoC || v.StartSoC > 1 {
		return v, fmt.Errorf("start_soc must be between reserve (%.0f%%) and 100%%", v.ReserveSoC*100)
	}
	return v, err
}

// retryable reports whether a booking failure means "plan again": someone
// took the slot, or the charger went bad, after we took our snapshot.
// retryable errors mean another transaction got there first: plan again
// from fresh data. Deadlocks shouldn't happen given the lock ordering, but
// if one does it is the same kind of lost race.
func retryable(err error) bool {
	return errors.Is(err, booking.ErrSlotTaken) || errors.Is(err, booking.ErrChargerUnusable) ||
		db.SQLState(err) == db.DeadlockDetected
}

const maxAttempts = 4

// PlanAndBook plans a trip and books every charging stop atomically. If a
// stop can't be booked (someone else won the race, or the charger failed),
// the whole transaction rolls back, so the trip, its bookings and their jobs
// all disappear together. It then plans again from fresh data, up to
// maxAttempts times.
func (s *Service) PlanAndBook(ctx context.Context, actor string, r PlanRequest) (*Trip, *planner.Plan, error) {
	v, err := s.vehicle(ctx, r)
	if err != nil {
		return nil, nil, err
	}
	depart := s.now().Truncate(time.Minute)
	if r.Depart != nil && r.Depart.After(depart) {
		depart = *r.Depart
	}
	exclude := map[int]bool{}
	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		plan, err := s.plan(ctx, s.DB, r.Origin, r.Dest, depart, v, exclude, 0)
		if err != nil {
			return nil, nil, err
		}
		if r.DryRun {
			return nil, plan, nil
		}
		var t *Trip
		failedStop := -1
		err = pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
			if err := db.SetActor(ctx, tx, actor); err != nil {
				return err
			}
			sp := &StoredPlan{Plan: *plan, Vehicle: v}
			body, _ := json.Marshal(sp)
			t = &Trip{DriverID: r.DriverID, Origin: r.Origin, Dest: r.Dest, StartSoC: v.StartSoC,
				DepartAt: depart, Status: "planned", Revision: 1, Plan: sp}
			if err := tx.QueryRow(ctx, `
				INSERT INTO trips (driver_id, origin_node, dest_node, start_soc, depart_at, plan)
				VALUES ($1, $2, $3, $4, $5, $6) RETURNING id, updated_at`,
				r.DriverID, r.Origin, r.Dest, v.StartSoC, depart, body).Scan(&t.ID, &t.UpdatedAt); err != nil {
				return err
			}
			bks, idx, err := bookStops(ctx, tx, t.ID, r.DriverID, plan.Stops)
			failedStop = idx
			t.Bookings = bks
			return err
		})
		if err == nil {
			metricBooking.Inc("booked")
			return t, plan, nil
		}
		if !retryable(err) {
			metricBooking.Inc("error")
			return nil, nil, err
		}
		if errors.Is(err, booking.ErrChargerUnusable) {
			metricBooking.Inc("charger_unusable")
		} else if db.SQLState(err) == db.DeadlockDetected {
			metricBooking.Inc("deadlock")
		} else {
			metricBooking.Inc("slot_conflict") // the exclusion constraint said no
		}
		lastErr = err
		if errors.Is(err, booking.ErrChargerUnusable) && failedStop >= 0 {
			exclude[plan.Stops[failedStop].ChargerID] = true
		}
		slog.InfoContext(ctx, "trip booking lost a race; planning again", "attempt", attempt, "err", err)
	}
	metricBooking.Inc("gave_up")
	return nil, nil, fmt.Errorf("could not book a consistent set of stops after %d attempts: %w", maxAttempts, lastErr)
}

// metricBooking counts each attempt to book a whole trip in one
// transaction. slot_conflict means the exclusion constraint rejected a
// slot that looked free in the planner's snapshot; the trip is re-planned.
var metricBooking = metrics.NewCounter("evcharge_trip_booking_attempts_total",
	"Attempts to book all stops of a trip, by result.", "result")

// bookStops books each stop in tx. On error it also returns the index of
// the failing stop; the caller rolls back the transaction.
func bookStops(ctx context.Context, tx pgx.Tx, tripID int64, driverID int, stops []planner.Stop) ([]booking.Booking, int, error) {
	// Lock every stop's charger up front, in id order, before inserting
	// any booking (see booking.LockChargers).
	ids := make([]int, 0, len(stops))
	for _, st := range stops {
		ids = append(ids, st.ChargerID)
	}
	if err := booking.LockChargers(ctx, tx, ids); err != nil {
		return nil, 0, err
	}
	var out []booking.Booking
	for i, st := range stops {
		b, err := booking.CreateTx(ctx, tx, booking.Request{
			ChargerID: st.ChargerID, DriverID: driverID, TripID: &tripID, Start: st.Start, End: st.End,
		})
		if err != nil {
			return nil, i, fmt.Errorf("stop %d at %s: %w", i+1, st.StationName, err)
		}
		out = append(out, *b)
	}
	return out, -1, nil
}

// plan snapshots bookings for the next day and runs the planner. Bookings
// of excludeTrip don't count as busy (they are about to be replaced).
func (s *Service) plan(ctx context.Context, q jobs.DBTX, origin, dest int, depart time.Time, v planner.Vehicle, exclude map[int]bool, excludeTrip int64) (*planner.Plan, error) {
	stations, err := candidates(ctx, q, exclude)
	if err != nil {
		return nil, err
	}
	sched, err := booking.LoadSchedule(ctx, q, depart.Add(-time.Hour), depart.Add(24*time.Hour), excludeTrip)
	if err != nil {
		return nil, err
	}
	return planner.PlanTrip(s.Graph, planner.Request{
		Origin: origin, Dest: dest, Depart: depart, Vehicle: v,
		Stations: stations, Avail: sched, MaxWait: 20 * time.Minute,
	})
}

// Get loads a trip with its bookings and current estimated position.
func (s *Service) Get(ctx context.Context, id int64) (*Trip, error) {
	t, err := getTrip(ctx, s.DB, id, false)
	if err != nil {
		return nil, err
	}
	bs := booking.Service{DB: s.DB}
	t.Bookings, err = bs.List(ctx, booking.Filter{TripID: id, Limit: 100})
	if err != nil {
		return nil, err
	}
	if t.Plan != nil && t.Status != "cancelled" {
		p := Locate(s.Graph, &t.Plan.Plan, s.now())
		t.Position = &p
	}
	return t, nil
}

const tripCols = `id, driver_id, origin_node, dest_node, start_soc, depart_at, status, revision, note, plan, updated_at`

func scanTrip(row pgx.Row) (*Trip, error) {
	t := &Trip{}
	var body []byte
	err := row.Scan(&t.ID, &t.DriverID, &t.Origin, &t.Dest, &t.StartSoC, &t.DepartAt,
		&t.Status, &t.Revision, &t.Note, &body, &t.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	t.Plan = &StoredPlan{}
	if err := json.Unmarshal(body, t.Plan); err != nil {
		return nil, err
	}
	return t, nil
}

func getTrip(ctx context.Context, q jobs.DBTX, id int64, lock bool) (*Trip, error) {
	sql := `SELECT ` + tripCols + ` FROM trips WHERE id = $1`
	if lock {
		sql += ` FOR UPDATE`
	}
	return scanTrip(q.QueryRow(ctx, sql, id))
}

// List returns recent trips without bookings: one driver's, or everyone's
// when driverID is 0. limit is clamped to 1..100.
func (s *Service) List(ctx context.Context, driverID, limit int) ([]Trip, error) {
	limit = max(1, min(limit, 100))
	rows, err := s.DB.Query(ctx, `SELECT `+tripCols+` FROM trips WHERE ($1 = 0 OR driver_id = $1)
		ORDER BY id DESC LIMIT $2`, driverID, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Trip, error) {
		t, err := scanTrip(r)
		if err != nil {
			return Trip{}, err
		}
		return *t, nil
	})
}

// Cancel cancels a trip and frees every live booking it holds.
func (s *Service) Cancel(ctx context.Context, actor string, id int64) error {
	return pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		if err := db.SetActor(ctx, tx, actor); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `UPDATE trips SET status = 'cancelled', updated_at = now() WHERE id = $1 AND status IN ('planned','replanning')`, id)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return ErrNotFound
		}
		_, err = tx.Exec(ctx, `UPDATE bookings SET status = 'cancelled', cancel_reason = 'trip cancelled'
		                      WHERE trip_id = $1 AND status IN ('pending_payment','confirmed')`, id)
		return err
	})
}
