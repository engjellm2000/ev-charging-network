package trip

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"

	"evcharge/internal/booking"
	"evcharge/internal/db"
	"evcharge/internal/jobs"
	"evcharge/internal/planner"
)

// Replan rebuilds the rest of a trip from where the car is now. It is
// called from the replan_trip job, e.g. after a charger on the route
// overheated and its booking was cancelled.
//
// All in one transaction, with the trip row locked so two re-plans of the
// same trip can't interleave:
//  1. Locate the car on the current plan.
//  2. Keep what is done, plus a charge in progress on a booking that is
//     still live. Cancel every other future booking of the trip.
//  3. Plan from the resume point; book the new stops in a savepoint,
//     retrying on races.
//  4. Store the joined plan (done part + new part) as the next revision.
func (s *Service) Replan(ctx context.Context, tripID int64, reason string) (*Trip, error) {
	var out *Trip
	err := pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		if err := db.SetActor(ctx, tx, "job:replan_trip"); err != nil {
			return err
		}
		t, err := getTrip(ctx, tx, tripID, true)
		if err != nil {
			return err
		}
		out = t
		if t.Status != "planned" && t.Status != "replanning" {
			return nil // cancelled, failed or completed: nothing to do
		}
		now := s.now()
		old := &t.Plan.Plan
		pos := Locate(s.Graph, old, now)
		if pos.Phase == "arrived" {
			_, err := tx.Exec(ctx, `UPDATE trips SET status = 'completed', updated_at = now() WHERE id = $1`, tripID)
			t.Status = "completed"
			return err
		}

		// Where and when the rest of the trip starts.
		resumeNode, resumeAt, resumeSoC := pos.Node, pos.At, pos.SoC
		keepCurrentStop := false
		if pos.Phase == "not_started" && now.After(resumeAt) {
			resumeAt = now
		}
		if pos.Phase == "charging" {
			st := old.Stops[pos.StopIndex]
			var live bool
			if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM bookings WHERE trip_id = $1 AND charger_id = $2
				AND status IN ('pending_payment','confirmed') AND slot @> $3::timestamptz)`, tripID, st.ChargerID, now).Scan(&live); err != nil {
				return err
			}
			if live { // charging normally: finish this charge, then go on
				keepCurrentStop = true
				resumeAt, resumeSoC = st.End, st.DepartSoC
			} else { // this charger failed under us: leave now with what we have
				resumeAt = now
			}
		}

		// Lock the chargers of the bookings we are about to cancel first
		// (booking.LockChargers). Cancelling marks those rows as changed by
		// this transaction; without the lock, another booker could hold one
		// of these chargers, wait on a cancelled row, while we wait on its
		// charger in bookStops: a deadlock.
		var cancelChargers []int
		rows, err := tx.Query(ctx, `SELECT DISTINCT charger_id FROM bookings WHERE trip_id = $1
			AND status IN ('pending_payment','confirmed') AND lower(slot) > $2`, tripID, now)
		if err != nil {
			return err
		}
		if cancelChargers, err = pgx.CollectRows(rows, pgx.RowTo[int]); err != nil {
			return err
		}
		if err := booking.LockChargers(ctx, tx, cancelChargers); err != nil {
			return err
		}

		// Free every booking that starts after now; the new plan replaces them.
		if _, err := tx.Exec(ctx, `
			UPDATE bookings SET status = 'cancelled', cancel_reason = $2
			WHERE trip_id = $1 AND status IN ('pending_payment','confirmed') AND lower(slot) > $3`,
			tripID, "replanned: "+reason, now); err != nil {
			return err
		}

		v := t.Plan.Vehicle
		v.StartSoC = resumeSoC
		var next *planner.Plan
		var lastErr error
		for attempt := 1; attempt <= maxAttempts; attempt++ {
			next, err = s.plan(ctx, tx, resumeNode, t.Dest, resumeAt, v, nil, tripID)
			if err != nil {
				break
			}
			sp, err2 := tx.Begin(ctx) // savepoint: a lost race undoes only this attempt
			if err2 != nil {
				return err2
			}
			_, _, err = bookStops(ctx, sp, tripID, t.DriverID, next.Stops)
			if err == nil {
				err = sp.Commit(ctx)
				break
			}
			_ = sp.Rollback(ctx)
			lastErr = err
			if !retryable(err) {
				return err
			}
			slog.Info("replan lost a booking race; trying again", "trip", tripID, "attempt", attempt, "err", err)
			next = nil
		}
		if errors.Is(err, planner.ErrUnreachable) || (next == nil && lastErr != nil) {
			why := "no feasible route from current position"
			if lastErr != nil {
				why = lastErr.Error()
			}
			note := fmt.Sprintf("re-plan failed (%s): %s", reason, why)
			_, err := tx.Exec(ctx, `UPDATE trips SET status = 'failed', note = $2, updated_at = now() WHERE id = $1`, tripID, note)
			t.Status, t.Note = "failed", &note
			return err
		}
		if err != nil {
			return err
		}

		merged := joinPlans(s, old, pos, keepCurrentStop, next)
		sp := &StoredPlan{Plan: *merged, Vehicle: t.Plan.Vehicle}
		body, _ := json.Marshal(sp)
		note := fmt.Sprintf("revision %d at %s: %s", t.Revision+1, now.Format("15:04:05"), reason)
		if _, err := tx.Exec(ctx, `UPDATE trips SET plan = $2, revision = revision + 1, status = 'planned',
			note = $3, updated_at = now() WHERE id = $1`, tripID, body, note); err != nil {
			return err
		}
		t.Plan, t.Revision, t.Status, t.Note = sp, t.Revision+1, "planned", &note
		return nil
	})
	return out, err
}

// joinPlans returns the old plan up to the resume point followed by the new
// plan, so the map shows the whole journey.
func joinPlans(s *Service, old *planner.Plan, pos Position, keepCurrentStop bool, next *planner.Plan) *planner.Plan {
	out := &planner.Plan{Origin: old.Origin, Dest: old.Dest, Depart: old.Depart, StatesVisited: next.StatesVisited}
	switch pos.Phase {
	case "not_started":
		// Nothing done yet.
	case "driving":
		out.Legs = append(out.Legs, old.Legs[:pos.LegIndex]...)
		out.Stops = append(out.Stops, old.Stops[:pos.StopIndex]...)
		leg := old.Legs[pos.LegIndex]
		if pos.PathIndex > 0 { // part of the current leg already driven
			mins, _ := legProfile(s.Graph, leg)
			if leg.Km > 0 {
				leg.EnergyKWh *= pos.KmDone / leg.Km
			}
			leg.Path = append([]int(nil), leg.Path[:pos.PathIndex+1]...)
			leg.ToNode = pos.Node
			leg.Arrive = pos.At
			leg.Minutes = mins[pos.PathIndex]
			leg.Km = pos.KmDone
			leg.EndSoC = pos.SoC
			out.Legs = append(out.Legs, leg)
		}
	case "charging":
		out.Legs = append(out.Legs, old.Legs[:pos.LegIndex+1]...)
		out.Stops = append(out.Stops, old.Stops[:pos.StopIndex]...)
		if keepCurrentStop {
			out.Stops = append(out.Stops, old.Stops[pos.StopIndex])
		}
	}
	// A plan must alternate leg, stop, leg (Locate relies on it). If the kept
	// part ends with a leg (the car was driving, or its charger failed
	// before it could charge), that leg and the first new leg are one
	// continuous drive: merge them.
	newLegs := next.Legs
	if len(out.Legs) > len(out.Stops) && len(newLegs) > 0 {
		last := &out.Legs[len(out.Legs)-1]
		first := newLegs[0]
		last.Path = append(append([]int(nil), last.Path...), first.Path[1:]...)
		last.ToNode = first.ToNode
		last.Arrive = first.Arrive
		last.Km += first.Km
		last.Minutes += first.Minutes
		last.EnergyKWh += first.EnergyKWh
		last.EndSoC = first.EndSoC
		newLegs = newLegs[1:]
	}
	out.Legs = append(out.Legs, newLegs...)
	out.Stops = append(out.Stops, next.Stops...)
	out.Arrive, out.FinalSoC = next.Arrive, next.FinalSoC
	for _, l := range out.Legs {
		out.Km += l.Km
		out.DriveMinutes += l.Minutes
	}
	for _, st := range out.Stops {
		out.ChargeMinutes += st.End.Sub(st.Start).Minutes()
		out.WaitMinutes += st.Start.Sub(st.Arrive).Minutes()
	}
	return out
}

// RequestReplan enqueues a replan job inside tx. The dedupe key means a
// burst of failures produces only one pending re-plan per trip.
func RequestReplan(ctx context.Context, tx jobs.DBTX, tripID int64, reason string) error {
	_, _, err := jobs.Enqueue(ctx, tx, JobReplan, map[string]any{"trip_id": tripID, "reason": reason}, jobs.Options{
		Priority:  jobs.PriorityHigh,
		DedupeKey: fmt.Sprintf("replan:%d", tripID),
	})
	return err
}

// HandleOverheat runs in the charger_overheated job. In one transaction it
// marks the charger unhealthy, cancels its bookings that haven't ended, and
// asks for a re-plan of every affected trip. A booking in progress
// elsewhere can't sneak in: CreateTx holds a lock on the charger row,
// which this UPDATE has to wait for.
func HandleOverheat(ctx context.Context, tx pgx.Tx, chargerID int, tempC float64, now time.Time) (cancelled int, err error) {
	if err := db.SetActor(ctx, tx, "job:charger_overheated"); err != nil {
		return 0, err
	}
	if _, err := tx.Exec(ctx, `UPDATE chargers SET health = 'overheated', updated_at = now() WHERE id = $1`, chargerID); err != nil {
		return 0, err
	}
	reason := fmt.Sprintf("charger %d overheated (%.1f °C)", chargerID, tempC)
	rows, err := tx.Query(ctx, `
		UPDATE bookings SET status = 'cancelled', cancel_reason = $2
		WHERE charger_id = $1 AND status IN ('pending_payment','confirmed') AND upper(slot) > $3
		RETURNING id, trip_id`, chargerID, reason, now)
	if err != nil {
		return 0, err
	}
	var tripIDs []int64
	for rows.Next() {
		var id int64
		var trip *int64
		if err := rows.Scan(&id, &trip); err != nil {
			return 0, err
		}
		cancelled++
		if trip != nil {
			tripIDs = append(tripIDs, *trip)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	for _, id := range tripIDs {
		if _, err := tx.Exec(ctx, `UPDATE trips SET status = 'replanning', updated_at = now() WHERE id = $1 AND status = 'planned'`, id); err != nil {
			return 0, err
		}
		if err := RequestReplan(ctx, tx, id, reason); err != nil {
			return 0, err
		}
	}
	return cancelled, nil
}
