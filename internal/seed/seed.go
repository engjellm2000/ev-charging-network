// Package seed builds the demo region.
package seed

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"evcharge/internal/auth"
	"evcharge/internal/db"
	"evcharge/internal/osm"
	"evcharge/internal/roadgraph"
)

var stationNames = []string{
	"Northgate", "Riverside", "Old Mill", "Harbour Point", "Elm Cross", "Quarry Hill",
	"Fennwick", "Brightwater", "Stonebridge", "Lark Rise", "Ashford Junction", "Copper Lane",
	"Westmere", "Kestrel Park", "Saltmarsh", "Highfield", "Marrow End", "Pinecrest",
	"Thornbury", "Galewood", "Redcliff", "Oakhaven",
}

// DefaultMap is the region used when none is given.
const DefaultMap = "luxembourg"

// Region is a road graph plus the hints the seed needs to place stations.
type Region struct {
	Name   string
	Source string
	Graph  *roadgraph.Graph
	Places []osm.Place
	// Major reports whether a node is on a motorway, trunk or primary road.
	Major func(node int) bool
}

// LoadRegion returns "grid" (the made-up region) or an embedded OSM map.
func LoadRegion(name string) (*Region, error) {
	if name == "" {
		name = DefaultMap
	}
	if name == "grid" {
		c := roadgraph.DefaultGrid
		return &Region{Name: "Made-up grid", Source: "generated", Graph: roadgraph.GenerateGrid(c),
			Major: func(id int) bool { return (id%c.W)%c.HighwayEvery == 0 || (id/c.W)%c.HighwayEvery == 0 }}, nil
	}
	m, err := osm.Load(name)
	if err != nil {
		return nil, err
	}
	g := m.Graph()
	major := make([]bool, len(g.Nodes))
	for _, es := range g.Adj {
		for _, e := range es {
			if e.Class <= osm.ClassPrimary {
				major[e.From], major[e.To] = true, true
			}
		}
	}
	return &Region{Name: m.Name, Source: m.Source, Graph: g, Places: m.Places,
		Major: func(id int) bool { return major[id] }}, nil
}

// Seed wipes the app data and builds a fresh region: road graph, stations,
// chargers, drivers, and background bookings from other drivers, so
// availability matters when planning.
//
// Every demo account gets a fresh random password. If credFile is set, the
// passwords are written there (it is git-ignored); otherwise nobody can log
// in until a password is set, which is what the tests want.
func Seed(ctx context.Context, pool *pgxpool.Pool, mapName, credFile string) error {
	reg, err := LoadRegion(mapName)
	if err != nil {
		return err
	}
	g := reg.Graph
	r := rand.New(rand.NewSource(7))
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if err := db.SetActor(ctx, tx, "seed"); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `TRUNCATE bookings, trips, chargers, stations, drivers, audit_log,
			jobs, workflow_runs, schedules, booking_lab, readings_minute, readings_hour, daily_report,
			rollup_watermarks, road_map, payments, webhook_events, sessions RESTART IDENTITY CASCADE`); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `TRUNCATE readings`); err != nil {
			return err
		}
		if err := g.Save(ctx, tx); err != nil {
			return err
		}
		places, _ := json.Marshal(reg.Places)
		if _, err := tx.Exec(ctx, `INSERT INTO road_map (name, source, places) VALUES ($1, $2, $3)`,
			reg.Name, reg.Source, places); err != nil {
			return err
		}

		// Spread stations out: random nodes on major roads, at least
		// spacing km apart. Spacing scales with the region, about a
		// tenth of its diagonal.
		minX, minY, maxX, maxY := math.Inf(1), math.Inf(1), math.Inf(-1), math.Inf(-1)
		for _, n := range g.Nodes {
			minX, minY, maxX, maxY = math.Min(minX, n.X), math.Min(minY, n.Y), math.Max(maxX, n.X), math.Max(maxY, n.Y)
		}
		spacing := math.Hypot(maxX-minX, maxY-minY) / 10.5
		var picked []int
		for tries := 0; len(picked) < 22 && tries < 50000; tries++ {
			id := r.Intn(len(g.Nodes))
			if !reg.Major(id) && r.Float64() < 0.8 {
				continue
			}
			ok := true
			for _, p := range picked {
				if g.Dist(p, id) < spacing {
					ok = false
					break
				}
			}
			if ok {
				picked = append(picked, id)
			}
		}
		names := stationNamesFor(g, picked, reg.Places)
		powers := []float64{50, 150, 150, 350}
		for i, node := range picked {
			var sid int
			if err := tx.QueryRow(ctx, `INSERT INTO stations (name, node_id) VALUES ($1, $2) RETURNING id`,
				names[i], node).Scan(&sid); err != nil {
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
			name, email, role string
			kwh, eff          float64
			login             bool
		}{
			{"Ava (city hatchback)", "ava@example.test", "driver", 40, 0.15, true},
			{"Ben (family saloon)", "ben@example.test", "driver", 75, 0.18, true},
			{"Cy (big SUV)", "cy@example.test", "driver", 95, 0.24, true},
			{"Fleet (other drivers)", "fleet@example.test", "driver", 60, 0.18, false},
			{"Olivia (network operator)", "ops@example.test", "operator", 60, 0.17, true},
		}
		var creds strings.Builder
		creds.WriteString("# Demo logins created by `evcharge seed`. Local development only; regenerated on every seed.\n")
		for _, d := range drivers {
			var hash *string
			if d.login && credFile != "" {
				pw := auth.RandomToken(12)
				h, err := auth.HashPassword(pw)
				if err != nil {
					return err
				}
				hash = &h
				fmt.Fprintf(&creds, "%-22s %-9s %s\n", d.email, d.role, pw)
			}
			if _, err := tx.Exec(ctx, `INSERT INTO drivers (name, email, battery_kwh, kwh_per_km, role, password_hash)
				VALUES ($1, $2, $3, $4, $5, $6)`, d.name, d.email, d.kwh, d.eff, d.role, hash); err != nil {
				return err
			}
		}
		if credFile == "-" {
			fmt.Print(creds.String())
		} else if credFile != "" {
			if err := os.MkdirAll(filepath.Dir(credFile), 0o755); err != nil {
				return err
			}
			if err := os.WriteFile(credFile, []byte(creds.String()), 0o600); err != nil {
				return err
			}
			fmt.Printf("demo logins written to %s\n", credFile)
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

// stationNamesFor names each station after the nearest town or village not
// already used (within 8 km), and falls back to made-up names.
func stationNamesFor(g *roadgraph.Graph, nodes []int, places []osm.Place) []string {
	used := map[string]bool{}
	out := make([]string, len(nodes))
	fallback := 0
	for i, id := range nodes {
		n := g.Nodes[id]
		best, bestD := "", 8.0
		for _, p := range places {
			if used[p.Name] {
				continue
			}
			if d := math.Hypot(p.X-n.X, p.Y-n.Y); d < bestD {
				best, bestD = p.Name, d
			}
		}
		if best == "" {
			best = stationNames[fallback%len(stationNames)]
			fallback++
		}
		used[best] = true
		out[i] = best
	}
	return out
}
