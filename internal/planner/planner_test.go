package planner

import (
	"errors"
	"testing"
	"time"

	"evcharge/internal/roadgraph"
)

var t0 = time.Date(2026, 12, 13, 9, 0, 0, 0, time.UTC)

func testGraph() *roadgraph.Graph { return roadgraph.GenerateGrid(roadgraph.DefaultGrid) }

func cornerToCorner(g *roadgraph.Graph) (int, int) { return 0, len(g.Nodes) - 1 }

// Stations every few km along the diagonal and the edges, so long trips are possible.
func testStations(g *roadgraph.Graph) []Station {
	c := roadgraph.DefaultGrid
	var out []Station
	id := 1
	for _, xy := range [][2]int{{7, 0}, {14, 7}, {21, 7}, {21, 14}, {28, 14}, {28, 21}, {35, 7}, {7, 7}, {14, 14}} {
		node := xy[1]*c.W + xy[0]
		out = append(out, Station{ID: id, Name: "S", Node: node, Chargers: []Charger{{ID: id*10 + 1, MaxKW: 150}, {ID: id*10 + 2, MaxKW: 50}}})
		id++
	}
	return out
}

func car(startSoC float64) Vehicle {
	return Vehicle{BatteryKWh: 40, KWhPerKm: 0.16, StartSoC: startSoC, ReserveSoC: 0.1, MaxChargeKW: 120}
}

func TestShortTripNeedsNoStop(t *testing.T) {
	g := testGraph()
	p, err := PlanTrip(g, Request{Origin: 0, Dest: 3, Depart: t0, Vehicle: car(0.9), Stations: testStations(g), Avail: Schedule{}})
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Stops) != 0 || len(p.Legs) != 1 {
		t.Fatalf("want 1 leg 0 stops, got %d legs %d stops", len(p.Legs), len(p.Stops))
	}
}

func checkFeasible(t *testing.T, p *Plan, v Vehicle) {
	t.Helper()
	if len(p.Legs) != len(p.Stops)+1 {
		t.Fatalf("legs %d / stops %d: want legs = stops+1", len(p.Legs), len(p.Stops))
	}
	soc := v.StartSoC
	for i, leg := range p.Legs {
		need := leg.Km * v.KWhPerKm / v.BatteryKWh
		if soc-need < v.ReserveSoC-1e-6 {
			t.Fatalf("leg %d would drop below reserve: soc %.3f need %.3f", i, soc, need)
		}
		soc -= need
		if i < len(p.Stops) {
			st := p.Stops[i]
			if st.Start.Before(leg.Arrive) {
				t.Fatalf("stop %d starts before arrival", i)
			}
			soc = st.DepartSoC
		}
	}
}

func TestLongTripChargesAndStaysAboveReserve(t *testing.T) {
	g := testGraph()
	o, d := cornerToCorner(g)
	v := car(0.5)
	p, err := PlanTrip(g, Request{Origin: o, Dest: d, Depart: t0, Vehicle: v, Stations: testStations(g), Avail: Schedule{}})
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Stops) == 0 {
		t.Fatalf("a %.0f km trip on a 40 kWh car at 50%% should need a stop", p.Km)
	}
	checkFeasible(t, p, v)
	t.Logf("%.0f km, %d stops, drive %.0f min, charge %.0f min, arrive soc %.0f%%",
		p.Km, len(p.Stops), p.DriveMinutes, p.ChargeMinutes, p.FinalSoC*100)
}

func TestUnreachableWithoutStations(t *testing.T) {
	g := testGraph()
	o, d := cornerToCorner(g)
	_, err := PlanTrip(g, Request{Origin: o, Dest: d, Depart: t0, Vehicle: car(0.3), Avail: Schedule{}})
	if !errors.Is(err, ErrUnreachable) {
		t.Fatalf("want ErrUnreachable, got %v", err)
	}
}

// A charger booked solid must not be used; the planner picks another
// charger or station, or waits for a free slot.
func TestPlannerRespectsBookings(t *testing.T) {
	g := testGraph()
	o, d := cornerToCorner(g)
	v := car(0.5)
	st := testStations(g)
	free, err := PlanTrip(g, Request{Origin: o, Dest: d, Depart: t0, Vehicle: v, Stations: st, Avail: Schedule{}})
	if err != nil {
		t.Fatal(err)
	}
	busy := Schedule{}
	first := free.Stops[0]
	busy.Add(first.ChargerID, t0.Add(-time.Hour), t0.Add(24*time.Hour))
	p, err := PlanTrip(g, Request{Origin: o, Dest: d, Depart: t0, Vehicle: v, Stations: st, Avail: busy})
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range p.Stops {
		if s.ChargerID == first.ChargerID {
			t.Fatalf("planner used charger %d although it is booked all day", s.ChargerID)
		}
	}
	checkFeasible(t, p, v)
}

func TestEarliestFree(t *testing.T) {
	sc := Schedule{}
	sc.Add(1, t0, t0.Add(30*time.Minute))
	sc.Add(1, t0.Add(40*time.Minute), t0.Add(60*time.Minute))
	// 20 minutes needed from t0: [t0,30) busy, the 10-minute gap is too short, so free at 60.
	s, ok := sc.EarliestFree(1, t0, 20*time.Minute, time.Hour)
	if !ok || !s.Equal(t0.Add(60*time.Minute)) {
		t.Fatalf("got %v %v, want t0+60m", s, ok)
	}
	// 10 minutes fits exactly into the gap [30,40).
	s, ok = sc.EarliestFree(1, t0, 10*time.Minute, time.Hour)
	if !ok || !s.Equal(t0.Add(30*time.Minute)) {
		t.Fatalf("got %v %v, want t0+30m", s, ok)
	}
	// Max wait too short.
	if _, ok := sc.EarliestFree(1, t0, 20*time.Minute, 15*time.Minute); ok {
		t.Fatal("expected no slot within 15 minutes")
	}
}

func TestChargeCurveTapers(t *testing.T) {
	v := car(0.1)
	low := ChargeMinutes(v, 150, 0.2, 0.4)  // 20% below the taper
	high := ChargeMinutes(v, 150, 0.8, 1.0) // 20% in the taper
	if high <= low*1.5 {
		t.Fatalf("80->100%% (%.1f min) should be much slower than 20->40%% (%.1f min)", high, low)
	}
	if ChargeMinutes(v, 50, 0.2, 0.4) <= low {
		t.Fatal("a 50 kW charger should be slower than a 150 kW one")
	}
}
