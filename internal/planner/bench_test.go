package planner

import (
	"math/rand"
	"testing"
	"time"

	"evcharge/internal/osm"
)

// BenchmarkPlanTripLuxembourg plans cross-country trips on the real map
// with 22 stations and a busy day of bookings, like the app under load.
func BenchmarkPlanTripLuxembourg(b *testing.B) {
	m, err := osm.Load("luxembourg")
	if err != nil {
		b.Fatal(err)
	}
	g := m.Graph()
	rng := rand.New(rand.NewSource(1))
	n := len(g.Nodes)
	var stations []Station
	cid := 1
	for i := 0; i < 22; i++ {
		st := Station{ID: i + 1, Name: "S", Node: rng.Intn(n)}
		for k := 0; k < 3; k++ {
			st.Chargers = append(st.Chargers, Charger{ID: cid, MaxKW: []float64{50, 150, 350}[k]})
			cid++
		}
		stations = append(stations, st)
	}
	t0 := time.Date(2026, 6, 1, 8, 0, 0, 0, time.UTC)
	sched := Schedule{}
	for i := 0; i < 4000; i++ { // about 60 bookings per charger over the day
		s := t0.Add(time.Duration(rng.Intn(24*60)) * time.Minute)
		sched.Add(1+rng.Intn(cid-1), s, s.Add(time.Duration(10+rng.Intn(30))*time.Minute))
	}
	v := Vehicle{BatteryKWh: 40, KWhPerKm: 0.18, StartSoC: 0.35, ReserveSoC: 0.1, MaxChargeKW: 100}
	type od struct{ o, d int }
	var trips []od
	for len(trips) < 50 {
		o, d := rng.Intn(n), rng.Intn(n)
		if g.Dist(o, d) > 60 {
			trips = append(trips, od{o, d})
		}
	}
	for _, st := range stations { // warm the station caches, as a running server has
		g.CachedTree(st.Node)
	}
	_, _ = PlanTrip(g, Request{Origin: trips[0].o, Dest: trips[0].d, Depart: t0, Vehicle: v, Stations: stations, Avail: sched})
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tr := trips[i%len(trips)]
		_, _ = PlanTrip(g, Request{Origin: tr.o, Dest: tr.d, Depart: t0, Vehicle: v, Stations: stations, Avail: sched})
	}
}

// BenchmarkScheduleBuild builds a day's schedule the way LoadSchedule
// does (rows arrive sorted by charger, then start).
func BenchmarkScheduleBuild(b *testing.B) {
	t0 := time.Date(2026, 6, 1, 8, 0, 0, 0, time.UTC)
	for i := 0; i < b.N; i++ {
		sc := Schedule{}
		for c := 1; c <= 67; c++ {
			for k := 0; k < 60; k++ {
				s := t0.Add(time.Duration(k*20) * time.Minute)
				sc.Add(c, s, s.Add(15*time.Minute))
			}
		}
	}
}
