// Package seed builds the demo region.
package seed

import (
	"context"
	"fmt"
	"math/rand"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"evcharge/internal/db"
	"evcharge/internal/roadgraph"
)

var stationNames = []string{
	"Northgate", "Riverside", "Old Mill", "Harbour Point", "Elm Cross", "Quarry Hill",
	"Fennwick", "Brightwater", "Stonebridge", "Lark Rise", "Ashford Junction", "Copper Lane",
	"Westmere", "Kestrel Park", "Saltmarsh", "Highfield", "Marrow End", "Pinecrest",
	"Thornbury", "Galewood", "Redcliff", "Oakhaven",
}

// Seed wipes the app data and builds a fresh region: road graph, stations,
// chargers, drivers, and background bookings from other drivers, so
// availability matters when planning.
func Seed(ctx context.Context, pool *pgxpool.Pool) error {
	g := roadgraph.GenerateGrid(roadgraph.DefaultGrid)
	r := rand.New(rand.NewSource(7))
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if err := db.SetActor(ctx, tx, "seed"); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `TRUNCATE bookings, trips, chargers, stations, drivers, audit_log,
			jobs, workflow_runs, schedules, booking_lab, readings_minute, readings_hour, daily_report,
			rollup_watermarks RESTART IDENTITY CASCADE`); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `TRUNCATE readings`); err != nil {
			return err
		}
		if err := g.Save(ctx, tx); err != nil {
			return err
		}

		// Spread stations out: pick random nodes at least 16 km apart,
		// preferring highway intersections (on a highway row or column).
		var picked []int
		onHighway := func(id int) bool {
			c := roadgraph.DefaultGrid
			return (id%c.W)%c.HighwayEvery == 0 || (id/c.W)%c.HighwayEvery == 0
		}
		for tries := 0; len(picked) < len(stationNames) && tries < 20000; tries++ {
			id := r.Intn(len(g.Nodes))
			if !onHighway(id) && r.Float64() < 0.6 {
				continue
			}
			ok := true
			for _, p := range picked {
				if g.Dist(p, id) < 16 {
					ok = false
					break
				}
			}
			if ok {
				picked = append(picked, id)
			}
		}
		powers := []float64{50, 150, 150, 350}
		for i, node := range picked {
			var sid int
			if err := tx.QueryRow(ctx, `INSERT INTO stations (name, node_id) VALUES ($1, $2) RETURNING id`,
				stationNames[i], node).Scan(&sid); err != nil {
				return err
			}
			n := 2 + r.Intn(3)
			for c := 0; c < n; c++ {
				if _, err := tx.Exec(ctx, `INSERT INTO chargers (station_id, label, max_kw) VALUES ($1, $2, $3)`,
					sid, string(rune('A'+c)), powers[r.Intn(len(powers))]); err != nil {
					return err
				}
			}
		}

		drivers := []struct {
			name, email string
			kwh, eff    float64
		}{
			{"Ava (city hatchback)", "ava@example.test", 40, 0.15},
			{"Ben (family saloon)", "ben@example.test", 75, 0.18},
			{"Cy (big SUV)", "cy@example.test", 95, 0.24},
			{"Fleet (other drivers)", "fleet@example.test", 60, 0.18},
		}
		for _, d := range drivers {
			if _, err := tx.Exec(ctx, `INSERT INTO drivers (name, email, battery_kwh, kwh_per_km) VALUES ($1, $2, $3, $4)`,
				d.name, d.email, d.kwh, d.eff); err != nil {
				return err
			}
		}

		// Background demand: "fleet" bookings over the next 8 hours, about
		// 35% of charger time. Back-to-back slots per charger, so they never
		// overlap. They are confirmed, so they never expire.
		rows, err := tx.Query(ctx, `SELECT id FROM chargers`)
		if err != nil {
			return err
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[int])
		if err != nil {
			return err
		}
		now := time.Now().Truncate(5 * time.Minute)
		booked := 0
		for _, c := range ids {
			t := now.Add(time.Duration(r.Intn(60)) * time.Minute)
			for t.Before(now.Add(8 * time.Hour)) {
				dur := time.Duration(20+5*r.Intn(7)) * time.Minute
				if r.Float64() < 0.5 {
					if _, err := tx.Exec(ctx, `INSERT INTO bookings (charger_id, driver_id, slot, status, paid_at)
						VALUES ($1, 4, tstzrange($2, $3, '[)'), 'confirmed', now())`, c, t, t.Add(dur)); err != nil {
						return err
					}
					booked++
				}
				t = t.Add(dur + time.Duration(5*r.Intn(8))*time.Minute)
			}
		}
		fmt.Printf("seeded %d road nodes, %d stations, %d chargers, %d drivers, %d background bookings\n",
			len(g.Nodes), len(picked), len(ids), len(drivers), booked)
		return nil
	})
}
