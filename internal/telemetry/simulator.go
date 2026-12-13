package telemetry

import (
	"context"
	"log/slog"
	"math"
	"math/rand"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Simulator makes every charger send a reading every Interval. Power
// follows real bookings: a charger with a live booking slot right now draws
// power, and some others get random walk-in sessions. Temperature follows
// power with lag and noise. Overheat injects a fault for testing.
type Simulator struct {
	DB       *pgxpool.Pool
	Out      chan<- Reading
	Interval time.Duration

	mu       sync.Mutex
	chargers map[int]*simCharger
	rng      *rand.Rand
}

type simCharger struct {
	id        int
	maxKW     float64
	power     float64
	temp      float64
	walkIn    time.Time // walk-in session lasts until this time
	heatUntil time.Time // fault injection: heat up until this time
	booked    bool
}

func NewSimulator(db *pgxpool.Pool, out chan<- Reading) *Simulator {
	return &Simulator{DB: db, Out: out, Interval: 2 * time.Second,
		chargers: map[int]*simCharger{}, rng: rand.New(rand.NewSource(time.Now().UnixNano()))}
}

// Overheat makes the charger run hot for d.
func (s *Simulator) Overheat(id int, d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if c, ok := s.chargers[id]; ok {
		c.heatUntil = time.Now().Add(d)
	}
}

// Cool ends an injected fault early.
func (s *Simulator) Cool(id int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if c, ok := s.chargers[id]; ok {
		c.heatUntil = time.Time{}
	}
}

func (s *Simulator) Run(ctx context.Context) {
	tick := time.NewTicker(s.Interval)
	defer tick.Stop()
	refresh := time.NewTicker(10 * time.Second)
	defer refresh.Stop()
	s.refresh(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-refresh.C:
			s.refresh(ctx)
		case now := <-tick.C:
			for _, r := range s.step(now) {
				select {
				case s.Out <- r:
				case <-ctx.Done():
					return
				}
			}
		}
	}
}

// refresh reloads the charger list and which chargers have a live booking now.
func (s *Simulator) refresh(ctx context.Context) {
	rows, err := s.DB.Query(ctx, `
		SELECT c.id, c.max_kw,
		       EXISTS (SELECT 1 FROM bookings b WHERE b.charger_id = c.id
		               AND b.status IN ('pending_payment','confirmed') AND b.slot @> now())
		FROM chargers c WHERE c.status <> 'offline'`)
	if err != nil {
		if ctx.Err() == nil {
			slog.Warn("simulator refresh", "err", err)
		}
		return
	}
	defer rows.Close()
	s.mu.Lock()
	defer s.mu.Unlock()
	seen := map[int]bool{}
	for rows.Next() {
		var id int
		var kw float64
		var booked bool
		if err := rows.Scan(&id, &kw, &booked); err != nil {
			return
		}
		seen[id] = true
		c, ok := s.chargers[id]
		if !ok {
			c = &simCharger{id: id, maxKW: kw, temp: 20 + s.rng.Float64()*4}
			s.chargers[id] = c
		}
		c.maxKW, c.booked = kw, booked
	}
	for id := range s.chargers {
		if !seen[id] {
			delete(s.chargers, id)
		}
	}
}

func (s *Simulator) step(now time.Time) []Reading {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Reading, 0, len(s.chargers))
	for _, c := range s.chargers {
		// Walk-ins: about one new session per charger every 15 minutes.
		if now.After(c.walkIn) && s.rng.Float64() < s.Interval.Seconds()/900 {
			c.walkIn = now.Add(time.Duration(10+s.rng.Intn(30)) * time.Minute)
		}
		hot := now.Before(c.heatUntil)
		target := 0.0
		if c.booked || now.Before(c.walkIn) {
			target = c.maxKW * (0.55 + 0.4*s.rng.Float64())
		}
		if hot {
			target = math.Max(target, c.maxKW*0.5) // a faulty unit runs hot
		}
		c.power += (target-c.power)*0.35 + s.rng.NormFloat64()*c.maxKW*0.01
		c.power = math.Max(0, math.Min(c.maxKW, c.power))

		// Temperature moves toward an equilibrium set by the load.
		eq := 22 + 30*(c.power/c.maxKW)
		rate := 0.08
		if hot {
			eq, rate = 98, 0.12
		}
		c.temp += (eq-c.temp)*rate + s.rng.NormFloat64()*0.3

		status := int16(0)
		if c.power > 1 {
			status = 1
		}
		if c.temp > 85 {
			status = 2
		}
		out = append(out, Reading{ChargerID: c.id, TS: now.UTC(), PowerKW: round1(c.power), TempC: round1(c.temp), Status: status})
	}
	return out
}

func round1(x float64) float64 { return math.Round(x*10) / 10 }
