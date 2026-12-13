// Package planner finds EV routes with charging stops.
//
// The road search (roadgraph) answers "fastest way from A to B". The battery
// turns that into a harder problem: the car can only drive as far as its
// charge allows, charging takes time that depends on the charger and the
// state of charge (SoC), and a charger is only usable if it is healthy and
// free at the moment the car gets there.
//
// The approach:
//  1. Hubs are the origin, the destination and every candidate station.
//     Drive times between hubs come from shortest-path trees cached per
//     station: one forward (station to everywhere) and one reverse
//     (everywhere to the station). So a plan does a single A* search of
//     its own, origin to destination, for the drive without stops.
//  2. A second Dijkstra runs over states (hub, SoC rounded down to 1%,
//     charged-here flag). The cost is elapsed time since departure. A state
//     can drive to another hub if the energy for that leg leaves at least the
//     reserve, or charge (once per stop) to a higher SoC level.
//  3. A charge step asks Availability for the earliest free slot on each
//     charger at that station, starting at the arrival time it has just
//     computed. Waiting counts as time, so a short queue can still beat a
//     detour.
package planner

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"time"

	"evcharge/internal/roadgraph"
)

type Vehicle struct {
	BatteryKWh  float64 `json:"battery_kwh"`
	KWhPerKm    float64 `json:"kwh_per_km"`
	StartSoC    float64 `json:"start_soc"`     // 0..1
	ReserveSoC  float64 `json:"reserve_soc"`   // never plan below this
	MaxChargeKW float64 `json:"max_charge_kw"` // car's own limit
}

type Charger struct {
	ID    int     `json:"id"`
	MaxKW float64 `json:"max_kw"`
}

type Station struct {
	ID       int       `json:"id"`
	Name     string    `json:"name"`
	Node     int       `json:"node"`
	Chargers []Charger `json:"chargers"` // only chargers that may be used
}

// Availability reports when a charger is free.
type Availability interface {
	// EarliestFree returns the first start time s, with t <= s <= t+maxWait,
	// such that the charger is free for all of [s, s+dur).
	EarliestFree(chargerID int, t time.Time, dur, maxWait time.Duration) (time.Time, bool)
}

type Request struct {
	Origin, Dest int
	Depart       time.Time
	Vehicle      Vehicle
	Stations     []Station
	Avail        Availability
	MaxWait      time.Duration // longest acceptable wait at one charger
}

type Stop struct {
	StationID   int       `json:"station_id"`
	StationName string    `json:"station_name"`
	Node        int       `json:"node"`
	ChargerID   int       `json:"charger_id"`
	ChargerKW   float64   `json:"charger_kw"`
	Arrive      time.Time `json:"arrive"`
	Start       time.Time `json:"start"` // booked slot start
	End         time.Time `json:"end"`   // booked slot end
	ArriveSoC   float64   `json:"arrive_soc"`
	DepartSoC   float64   `json:"depart_soc"`
	EnergyKWh   float64   `json:"energy_kwh"`
}

type Leg struct {
	FromNode  int       `json:"from_node"`
	ToNode    int       `json:"to_node"`
	Path      []int     `json:"path"`
	Km        float64   `json:"km"`
	Minutes   float64   `json:"minutes"`
	EnergyKWh float64   `json:"energy_kwh"`
	Depart    time.Time `json:"depart"`
	Arrive    time.Time `json:"arrive"`
	StartSoC  float64   `json:"start_soc"`
	EndSoC    float64   `json:"end_soc"`
}

type Plan struct {
	Origin        int       `json:"origin"`
	Dest          int       `json:"dest"`
	Depart        time.Time `json:"depart"`
	Arrive        time.Time `json:"arrive"`
	Legs          []Leg     `json:"legs"`
	Stops         []Stop    `json:"stops"`
	Km            float64   `json:"km"`
	DriveMinutes  float64   `json:"drive_minutes"`
	ChargeMinutes float64   `json:"charge_minutes"`
	WaitMinutes   float64   `json:"wait_minutes"`
	FinalSoC      float64   `json:"final_soc"`
	StatesVisited int       `json:"states_visited"`
}

var ErrUnreachable = errors.New("destination unreachable with this battery and the available chargers")

const (
	socLevels      = 100  // SoC is tracked in 1% buckets
	chargeStep     = 5    // charge targets are multiples of 5%
	stopOverhead   = 3.0  // minutes to park and plug in
	slotGranuleMin = 5    // bookings are rounded up to 5 minutes
	taperFrom      = 0.80 // charging slows above 80%
)

// ChargeMinutes is how long it takes to charge from soc a to b (0..1) on a
// charger of the given power. Full power up to 80%, then the power tapers
// linearly to 25% of that at 100%, as real batteries do.
//
// Time is energy over power, integrated over the SoC range. Below the taper
// the power is constant, so that part is a division. In the taper the
// power is p·(1 − k(s − 0.8)) with k = 3.75, and the integral of
// 1/(1 − k(s − 0.8)) is −ln(1 − k(s − 0.8))/k. So the whole curve has a
// closed form: a couple of logarithms instead of a loop. The planner asks
// this for every charge target at every charger it considers, which made
// the loop the planner's single biggest cost.
func ChargeMinutes(v Vehicle, chargerKW, a, b float64) float64 {
	p := math.Min(chargerKW, v.MaxChargeKW)
	if p <= 0 || b <= a {
		return 0
	}
	const k = 0.75 / (1 - taperFrom)
	units := 0.0 // ∫ ds / (power as a share of p)
	if a < taperFrom {
		units += math.Min(b, taperFrom) - a
	}
	if b > taperFrom {
		lo := math.Max(a, taperFrom)
		units += (math.Log(1-k*(lo-taperFrom)) - math.Log(1-k*(b-taperFrom))) / k
	}
	return v.BatteryKWh * units / p * 60
}

type stateKey struct {
	hub     int
	soc     int // percent, floor
	charged bool
}

type label struct {
	key    stateKey
	t      float64 // minutes since departure
	soc    float64 // exact SoC
	prev   int     // index into labels, -1 for start
	charge *Stop   // set if this label was reached by charging
}

type pqItem struct {
	idx int
	t   float64
}

type pq []pqItem

func (h *pq) push(x pqItem) {
	*h = append(*h, x)
	a := *h
	for i := len(a) - 1; i > 0; {
		p := (i - 1) / 2
		if a[p].t <= a[i].t {
			break
		}
		a[p], a[i] = a[i], a[p]
		i = p
	}
}

func (h *pq) pop() pqItem {
	a := *h
	top := a[0]
	n := len(a) - 1
	a[0] = a[n]
	a = a[:n]
	for i := 0; ; {
		l, r, m := 2*i+1, 2*i+2, i
		if l < n && a[l].t < a[m].t {
			m = l
		}
		if r < n && a[r].t < a[m].t {
			m = r
		}
		if m == i {
			break
		}
		a[m], a[i] = a[i], a[m]
		i = m
	}
	*h = a
	return top
}

// Plan finds the fastest feasible trip. It returns ErrUnreachable if the
// destination can't be reached with the reserve kept.
func PlanTrip(g *roadgraph.Graph, req Request) (*Plan, error) {
	v := req.Vehicle
	if v.BatteryKWh <= 0 || v.KWhPerKm <= 0 {
		return nil, fmt.Errorf("invalid vehicle")
	}
	if v.MaxChargeKW <= 0 {
		v.MaxChargeKW = 150
	}
	if req.MaxWait <= 0 {
		req.MaxWait = 20 * time.Minute
	}
	if req.Origin < 0 || req.Origin >= len(g.Nodes) || req.Dest < 0 || req.Dest >= len(g.Nodes) {
		return nil, fmt.Errorf("unknown node")
	}

	// Hubs: 0 = origin, 1 = destination, 2.. = stations.
	hubNode := []int{req.Origin, req.Dest}
	for _, s := range req.Stations {
		hubNode = append(hubNode, s.Node)
	}
	// drive returns the fastest drive between two hubs. From a station the
	// station's cached tree answers; from the origin to a station, the
	// station's cached reverse tree. Only origin to destination needs a
	// search of its own, done once with A*.
	var direct *roadgraph.Path
	drive := func(from, to int) (mins, km float64) {
		switch {
		case from >= 2:
			t := g.CachedTree(hubNode[from])
			return t.Minutes[hubNode[to]], t.Km[hubNode[to]]
		case to >= 2:
			t := g.CachedTreeTo(hubNode[to])
			return t.Minutes[req.Origin], t.Km[req.Origin]
		default: // origin to destination
			if direct == nil {
				// No road is shorter than the straight line (less 5% for map
				// projection error). If the battery can't cover even that, the
				// direct drive is impossible and the search can be skipped.
				minKm := 0.95 * g.Dist(req.Origin, req.Dest)
				if minKm*v.KWhPerKm/v.BatteryKWh > v.StartSoC-v.ReserveSoC {
					direct = &roadgraph.Path{Minutes: math.Inf(1)}
					return direct.Minutes, 0
				}
				p, err := g.AStar(req.Origin, req.Dest)
				if err != nil {
					p = roadgraph.Path{Minutes: math.Inf(1)}
				}
				direct = &p
			}
			return direct.Minutes, direct.Km
		}
	}
	path := func(from, to int) (roadgraph.Path, error) {
		switch {
		case from >= 2:
			return g.CachedTree(hubNode[from]).PathTo(hubNode[to])
		case to >= 2:
			return g.CachedTreeTo(hubNode[to]).PathFrom(req.Origin)
		default:
			drive(0, 1)
			if math.IsInf(direct.Minutes, 1) {
				return roadgraph.Path{}, roadgraph.ErrNoPath
			}
			return *direct, nil
		}
	}

	var labels []label
	best := map[stateKey]float64{}
	var q pq
	add := func(l label) {
		if old, ok := best[l.key]; ok && old <= l.t {
			return
		}
		best[l.key] = l.t
		labels = append(labels, l)
		q.push(pqItem{len(labels) - 1, l.t})
	}
	add(label{key: stateKey{0, pct(v.StartSoC), false}, soc: v.StartSoC, prev: -1})

	closed := map[stateKey]bool{}
	goal := -1
	for len(q) > 0 {
		it := q.pop()
		cur := labels[it.idx]
		if closed[cur.key] || best[cur.key] < cur.t {
			continue
		}
		closed[cur.key] = true
		h := cur.key.hub
		if h == 1 {
			goal = it.idx
			break
		}
		usable := cur.soc - v.ReserveSoC

		// Drive to the destination or to another station.
		for to := 1; to < len(hubNode); to++ {
			if to == h {
				continue
			}
			mins, km := drive(h, to)
			if math.IsInf(mins, 1) {
				continue
			}
			need := km * v.KWhPerKm / v.BatteryKWh
			if need > usable+1e-9 {
				continue
			}
			soc := cur.soc - need
			add(label{key: stateKey{to, pct(soc), false}, t: cur.t + mins, soc: soc, prev: it.idx})
		}

		// Charge here (once per visit) at the first charger that is free.
		if h >= 2 && !cur.key.charged {
			st := req.Stations[h-2]
			arrive := req.Depart.Add(minutes(cur.t))
			// A longer charge can only start at the same time or later, so a
			// charger with no slot for one target has none for higher ones.
			full := make([]bool, len(st.Chargers))
			for target := (pct(cur.soc)/chargeStep + 1) * chargeStep; target <= socLevels; target += chargeStep {
				goalSoC := float64(target) / 100
				var bestStop *Stop
				for ci, c := range st.Chargers {
					if full[ci] {
						continue
					}
					cm := ChargeMinutes(v, c.MaxKW, cur.soc, goalSoC) + stopOverhead
					dur := roundUp(minutes(cm), slotGranuleMin*time.Minute)
					start, ok := req.Avail.EarliestFree(c.ID, arrive, dur, req.MaxWait)
					if !ok {
						full[ci] = true
						continue
					}
					end := start.Add(dur)
					if bestStop == nil || end.Before(bestStop.End) {
						bestStop = &Stop{
							StationID: st.ID, StationName: st.Name, Node: st.Node,
							ChargerID: c.ID, ChargerKW: c.MaxKW,
							Arrive: arrive, Start: start, End: end,
							ArriveSoC: cur.soc, DepartSoC: goalSoC,
							EnergyKWh: (goalSoC - cur.soc) * v.BatteryKWh,
						}
					}
				}
				if bestStop == nil {
					continue
				}
				t := bestStop.End.Sub(req.Depart).Minutes()
				add(label{key: stateKey{h, target, true}, t: t, soc: goalSoC, prev: it.idx, charge: bestStop})
			}
		}
	}
	if goal < 0 {
		return nil, ErrUnreachable
	}

	// Walk back from the goal and rebuild legs and stops in order.
	var chain []label
	for i := goal; i != -1; i = labels[i].prev {
		chain = append(chain, labels[i])
	}
	for i, j := 0, len(chain)-1; i < j; i, j = i+1, j-1 {
		chain[i], chain[j] = chain[j], chain[i]
	}
	p := &Plan{Origin: req.Origin, Dest: req.Dest, Depart: req.Depart, StatesVisited: len(closed)}
	for i := 1; i < len(chain); i++ {
		prev, cur := chain[i-1], chain[i]
		if cur.charge != nil {
			s := *cur.charge
			p.Stops = append(p.Stops, s)
			p.ChargeMinutes += s.End.Sub(s.Start).Minutes()
			p.WaitMinutes += s.Start.Sub(s.Arrive).Minutes()
			continue
		}
		from, to := hubNode[prev.key.hub], hubNode[cur.key.hub]
		route, err := path(prev.key.hub, cur.key.hub)
		if err != nil {
			return nil, err
		}
		leg := Leg{
			FromNode: from, ToNode: to, Path: route.Nodes, Km: route.Km, Minutes: route.Minutes,
			EnergyKWh: route.Km * v.KWhPerKm,
			Depart:    req.Depart.Add(minutes(prev.t)), Arrive: req.Depart.Add(minutes(cur.t)),
			StartSoC: prev.soc, EndSoC: cur.soc,
		}
		p.Legs = append(p.Legs, leg)
		p.Km += leg.Km
		p.DriveMinutes += leg.Minutes
	}
	last := chain[len(chain)-1]
	p.Arrive = req.Depart.Add(minutes(last.t))
	p.FinalSoC = last.soc
	return p, nil
}

func pct(soc float64) int {
	p := int(math.Floor(soc*100 + 1e-9))
	return max(0, min(socLevels, p))
}

func minutes(m float64) time.Duration { return time.Duration(m * float64(time.Minute)) }

func roundUp(d, unit time.Duration) time.Duration {
	return (d + unit - 1) / unit * unit
}

// Interval is a busy period on one charger.
type Interval struct {
	Start, End time.Time
	reach      time.Time // the latest End of this and every earlier interval
}

// Schedule is an in-memory Availability built from a snapshot of bookings.
// Each charger's intervals are kept sorted by start. Because a long early
// booking can outlast later ones, each interval also records the latest end
// so far (reach); reach only grows along the list, so EarliestFree can
// binary-search past everything that ends before the car arrives.
type Schedule map[int][]Interval

// Add marks [s, e) as busy on charger c. Adding in start order (as
// LoadSchedule does) appends; out of order it inserts in place.
func (sc Schedule) Add(c int, s, e time.Time) {
	ivs := sc[c]
	i := sort.Search(len(ivs), func(k int) bool { return ivs[k].Start.After(s) })
	ivs = slices.Insert(ivs, i, Interval{Start: s, End: e})
	for k := i; k < len(ivs); k++ {
		r := ivs[k].End
		if k > 0 && ivs[k-1].reach.After(r) {
			r = ivs[k-1].reach
		}
		ivs[k].reach = r
	}
	sc[c] = ivs
}

func (sc Schedule) EarliestFree(c int, t time.Time, dur, maxWait time.Duration) (time.Time, bool) {
	cand := t.Truncate(time.Minute)
	if cand.Before(t) {
		cand = cand.Add(time.Minute) // never start before the car arrives
	}
	ivs := sc[c]
	// Every interval before i ends by cand, so none of them can overlap.
	i := sort.Search(len(ivs), func(k int) bool { return ivs[k].reach.After(cand) })
	for _, iv := range ivs[i:] { // sorted by start
		if !iv.End.After(cand) {
			continue
		}
		if !iv.Start.Before(cand.Add(dur)) {
			break // this and every later interval start after our slot ends
		}
		cand = iv.End // overlap: try right after this booking
	}
	if cand.Sub(t) > maxWait {
		return time.Time{}, false
	}
	return cand, true
}
