package trip

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"evcharge/internal/booking"
	"evcharge/internal/jobs"
	"evcharge/internal/roadgraph"
	"evcharge/internal/testdb"
)

// A long trip for Ava (40 kWh) at 35% charge, from the northernmost to the
// southernmost node of the seeded map.
func longTrip(t *testing.T) (*Service, PlanRequest) {
	pool := testdb.Open(t, "trip")
	g, err := roadgraph.Load(context.Background(), pool)
	if err != nil {
		t.Fatal(err)
	}
	// Remove background bookings so results don't depend on the random seed.
	pool.Exec(context.Background(), `DELETE FROM bookings`)
	north, south := 0, 0
	for _, n := range g.Nodes {
		if n.Y < g.Nodes[north].Y {
			north = n.ID
		}
		if n.Y > g.Nodes[south].Y {
			south = n.ID
		}
	}
	return &Service{DB: pool, Graph: g}, PlanRequest{DriverID: 1, Origin: north, Dest: south, StartSoC: 0.35}
}

func TestPlanAndBookBooksEveryStop(t *testing.T) {
	s, req := longTrip(t)
	ctx := context.Background()
	tr, plan, err := s.PlanAndBook(ctx, "test", req)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Stops) == 0 {
		t.Fatal("expected at least one charging stop")
	}
	if len(tr.Bookings) != len(plan.Stops) {
		t.Fatalf("%d bookings for %d stops", len(tr.Bookings), len(plan.Stops))
	}
	for i, b := range tr.Bookings {
		st := plan.Stops[i]
		if b.ChargerID != st.ChargerID || !b.Start.Equal(st.Start) || b.Status != "pending_payment" {
			t.Fatalf("booking %d %+v doesn't match stop %+v", i, b, st)
		}
	}
	if n, _ := s.PayAll(ctx, "test", tr.ID); n != int64(len(plan.Stops)) {
		t.Fatalf("paid %d", n)
	}
}

// If any stop can't be booked, nothing is: no trip row, no bookings, no
// expiry jobs.
func TestBookingIsAllOrNothing(t *testing.T) {
	s, req := longTrip(t)
	ctx := context.Background()
	req.DryRun = true
	_, plan, err := s.PlanAndBook(ctx, "test", req)
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.Stops) < 1 {
		t.Fatal("need a stop")
	}
	// Someone else takes the slot of the last stop.
	last := plan.Stops[len(plan.Stops)-1]
	if _, err := s.DB.Exec(ctx, `INSERT INTO bookings (charger_id, driver_id, slot, status) VALUES ($1, 4, tstzrange($2, $3), 'confirmed')`,
		last.ChargerID, last.Start, last.End); err != nil {
		t.Fatal(err)
	}
	var tripsBefore, bookingsBefore, jobsBefore int
	s.DB.QueryRow(ctx, `SELECT (SELECT count(*) FROM trips), (SELECT count(*) FROM bookings), (SELECT count(*) FROM jobs)`).
		Scan(&tripsBefore, &bookingsBefore, &jobsBefore)

	err = pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		var id int64
		if err := tx.QueryRow(ctx, `INSERT INTO trips (driver_id, origin_node, dest_node, start_soc, depart_at, plan)
			VALUES (1, 0, 1, 0.5, now(), '{}') RETURNING id`).Scan(&id); err != nil {
			return err
		}
		_, _, err := bookStops(ctx, tx, id, 1, plan.Stops)
		return err
	})
	if !errors.Is(err, booking.ErrSlotTaken) {
		t.Fatalf("want ErrSlotTaken, got %v", err)
	}
	var tripsAfter, bookingsAfter, jobsAfter int
	s.DB.QueryRow(ctx, `SELECT (SELECT count(*) FROM trips), (SELECT count(*) FROM bookings), (SELECT count(*) FROM jobs)`).
		Scan(&tripsAfter, &bookingsAfter, &jobsAfter)
	if tripsAfter != tripsBefore || bookingsAfter != bookingsBefore || jobsAfter != jobsBefore {
		t.Fatalf("partial booking leaked: trips %d->%d bookings %d->%d jobs %d->%d",
			tripsBefore, tripsAfter, bookingsBefore, bookingsAfter, jobsBefore, jobsAfter)
	}

	// The real PlanAndBook sees the conflict and plans around it.
	req.DryRun = false
	tr, _, err := s.PlanAndBook(ctx, "test", req)
	if err != nil {
		t.Fatalf("PlanAndBook should plan around the taken slot: %v", err)
	}
	for _, b := range tr.Bookings {
		if b.ChargerID == last.ChargerID && b.Start.Before(last.End) && last.Start.Before(b.End) {
			t.Fatal("booked the taken slot")
		}
	}
}

// The full chain: a charger on the route overheats, the job cancels its
// booking and enqueues a re-plan, and the re-plan books a route that
// avoids it.
func TestOverheatCancelsAndReplans(t *testing.T) {
	s, req := longTrip(t)
	ctx := context.Background()
	tr, plan, err := s.PlanAndBook(ctx, "test", req)
	if err != nil {
		t.Fatal(err)
	}
	bad := plan.Stops[0].ChargerID

	err = pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		n, err := HandleOverheat(ctx, tx, bad, 88, time.Now())
		if n == 0 && err == nil {
			t.Error("no bookings cancelled")
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	var status string
	s.DB.QueryRow(ctx, `SELECT status FROM trips WHERE id = $1`, tr.ID).Scan(&status)
	if status != "replanning" {
		t.Fatalf("trip status %q, want replanning", status)
	}
	j, err := jobs.Claim(ctx, s.DB, "test")
	if err != nil || j == nil || j.Kind != JobReplan {
		t.Fatalf("expected a replan job to be first in line (it outranks expiry jobs), got %+v %v", j, err)
	}

	after, err := s.Replan(ctx, tr.ID, "test overheat")
	if err != nil {
		t.Fatal(err)
	}
	if after.Status != "planned" || after.Revision != 2 {
		t.Fatalf("status %s revision %d", after.Status, after.Revision)
	}
	for _, st := range after.Plan.Stops {
		if st.ChargerID == bad {
			t.Fatal("re-plan still uses the overheated charger")
		}
	}
	live, _ := (&booking.Service{DB: s.DB}).List(ctx, booking.Filter{TripID: tr.ID, Live: true})
	if len(live) != len(after.Plan.Stops) {
		t.Fatalf("%d live bookings for %d planned stops", len(live), len(after.Plan.Stops))
	}
	for _, b := range live {
		if b.ChargerID == bad {
			t.Fatal("a live booking remains on the overheated charger")
		}
	}
}

// Mid-trip: the car is halfway along its first leg. The re-plan keeps the
// driven part and starts from the next node with the right charge.
func TestReplanMidTripStartsFromCurrentPosition(t *testing.T) {
	s, req := longTrip(t)
	ctx := context.Background()
	tr, plan, err := s.PlanAndBook(ctx, "test", req)
	if err != nil {
		t.Fatal(err)
	}
	leg := plan.Legs[0]
	mid := leg.Depart.Add(leg.Arrive.Sub(leg.Depart) / 2)
	s.Now = func() time.Time { return mid }

	pos := Locate(s.Graph, plan, mid)
	if pos.Phase != "driving" || pos.SoC >= leg.StartSoC || pos.SoC <= leg.EndSoC {
		t.Fatalf("position %+v", pos)
	}
	after, err := s.Replan(ctx, tr.ID, "test")
	if err != nil {
		t.Fatal(err)
	}
	p := after.Plan
	// Legs and stops must still alternate, with the driven part and the new
	// part joined into one leg that passes through the car's position.
	if len(p.Legs) != len(p.Stops)+1 {
		t.Fatalf("%d legs, %d stops: want legs = stops + 1", len(p.Legs), len(p.Stops))
	}
	if p.Legs[0].Path[pos.PathIndex] != pos.Node || p.Legs[0].FromNode != req.Origin {
		t.Fatalf("first leg doesn't start at origin and pass through position node %d", pos.Node)
	}
	// Right after the re-plan the car is still driving, not charging.
	if now := Locate(s.Graph, &p.Plan, mid.Add(time.Minute)); now.Phase != "driving" {
		t.Fatalf("after re-plan the car should still be driving, got %s", now.Phase)
	}
	if p.Legs[len(p.Legs)-1].ToNode != req.Dest {
		t.Fatal("plan no longer ends at destination")
	}
}
