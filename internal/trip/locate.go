package trip

import (
	"time"

	"evcharge/internal/planner"
	"evcharge/internal/roadgraph"
)

// Position is where the car is expected to be at a given moment if it
// follows the plan. For a car that is driving, Node is the next node it
// will reach and At is when it gets there. A re-plan starts from that
// node, because the car can't turn around mid-road.
type Position struct {
	Phase     string    `json:"phase"` // not_started | driving | charging | arrived
	X         float64   `json:"x"`     // interpolated, for the map
	Y         float64   `json:"y"`
	Node      int       `json:"node"`
	At        time.Time `json:"at"`
	SoC       float64   `json:"soc"`
	LegIndex  int       `json:"leg_index"`
	StopIndex int       `json:"stop_index"`
	PathIndex int       `json:"path_index"` // index of Node within the leg's path
	KmDone    float64   `json:"km_done"`    // within the current leg
}

// legProfile returns cumulative minutes and km at each node of a leg's path.
func legProfile(g *roadgraph.Graph, leg planner.Leg) (mins, km []float64) {
	mins = make([]float64, len(leg.Path))
	km = make([]float64, len(leg.Path))
	for i := 1; i < len(leg.Path); i++ {
		mins[i], km[i] = mins[i-1], km[i-1]
		for _, e := range g.Adj[leg.Path[i-1]] {
			if e.To == leg.Path[i] {
				mins[i] += e.Minutes()
				km[i] += e.LengthKm
				break
			}
		}
	}
	return mins, km
}

// Locate places the car on its plan at time now. The plan alternates
// leg, stop, leg, stop, ..., leg.
func Locate(g *roadgraph.Graph, p *planner.Plan, now time.Time) Position {
	node := func(id int) (float64, float64) { return g.Nodes[id].X, g.Nodes[id].Y }
	if len(p.Legs) == 0 || now.Before(p.Depart) {
		x, y := node(p.Origin)
		soc := p.FinalSoC
		if len(p.Legs) > 0 {
			soc = p.Legs[0].StartSoC
		}
		return Position{Phase: "not_started", X: x, Y: y, Node: p.Origin, At: p.Depart, SoC: soc}
	}
	for i, leg := range p.Legs {
		if now.Before(leg.Arrive) && !now.Before(leg.Depart) {
			mins, km := legProfile(g, leg)
			el := now.Sub(leg.Depart).Minutes()
			j := 1
			for j < len(mins)-1 && mins[j] < el {
				j++
			}
			// Interpolate between path[j-1] and path[j] for the map marker.
			x0, y0 := node(leg.Path[j-1])
			x1, y1 := node(leg.Path[j])
			f := 0.0
			if span := mins[j] - mins[j-1]; span > 0 {
				f = min(1, max(0, (el-mins[j-1])/span))
			}
			frac := 0.0
			if leg.Km > 0 {
				frac = km[j] / leg.Km
			}
			return Position{
				Phase: "driving", X: x0 + (x1-x0)*f, Y: y0 + (y1-y0)*f,
				Node: leg.Path[j], At: leg.Depart.Add(time.Duration(mins[j] * float64(time.Minute))),
				SoC:      leg.StartSoC - (leg.StartSoC-leg.EndSoC)*frac,
				LegIndex: i, StopIndex: i, PathIndex: j, KmDone: km[j],
			}
		}
		if i < len(p.Stops) {
			st := p.Stops[i]
			if !now.Before(leg.Arrive) && now.Before(st.End) {
				x, y := node(st.Node)
				return Position{Phase: "charging", X: x, Y: y, Node: st.Node, At: now, SoC: st.ArriveSoC,
					LegIndex: i, StopIndex: i, PathIndex: len(leg.Path) - 1, KmDone: leg.Km}
			}
		}
	}
	x, y := node(p.Dest)
	last := len(p.Legs) - 1
	return Position{Phase: "arrived", X: x, Y: y, Node: p.Dest, At: p.Arrive, SoC: p.FinalSoC,
		LegIndex: last, StopIndex: len(p.Stops), PathIndex: len(p.Legs[last].Path) - 1}
}
