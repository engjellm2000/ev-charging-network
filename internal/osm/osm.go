// Package osm turns an OpenStreetMap extract (Overpass JSON) into the road
// graph the planner uses, and stores the result as a compact map file that
// ships inside the binary.
package osm

import (
	"embed"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"

	"evcharge/internal/roadgraph"
)

// Map is the compact, committed form of an imported region.
type Map struct {
	Name   string       `json:"name"`
	Source string       `json:"source"`
	Lat0   float64      `json:"lat0"` // projection origin: north-west corner
	Lon0   float64      `json:"lon0"`
	KmLon  float64      `json:"km_per_deg_lon"`
	Nodes  [][2]float64 `json:"nodes"` // x_km, y_km (y grows southwards)
	// Edges are directed: from, to, length km, speed km/h, class.
	Edges  [][5]float64 `json:"edges"`
	Places []Place      `json:"places,omitempty"`
}

// Place is a named settlement, used to give stations real-sounding names.
type Place struct {
	Name string  `json:"name"`
	Kind string  `json:"kind"` // city, town, village
	X    float64 `json:"x"`
	Y    float64 `json:"y"`
}

// Road classes, used for drawing and station placement.
const (
	ClassMotorway  = 0 // motorway, trunk
	ClassPrimary   = 1
	ClassSecondary = 2
)

//go:embed maps/*.json
var mapsFS embed.FS

// Load returns an embedded map by name, e.g. "luxembourg".
func Load(name string) (*Map, error) {
	f, err := mapsFS.Open("maps/" + name + ".json")
	if err != nil {
		return nil, fmt.Errorf("map %q not found: %w", name, err)
	}
	defer f.Close()
	var m Map
	return &m, json.NewDecoder(f).Decode(&m)
}

// Graph builds the road graph from the map.
func (m *Map) Graph() *roadgraph.Graph {
	g := &roadgraph.Graph{Nodes: make([]roadgraph.Node, len(m.Nodes)), Adj: make([][]roadgraph.Edge, len(m.Nodes))}
	for i, n := range m.Nodes {
		g.Nodes[i] = roadgraph.Node{ID: i, X: n[0], Y: n[1]}
	}
	for _, e := range m.Edges {
		g.AddEdge(roadgraph.Edge{From: int(e[0]), To: int(e[1]), LengthKm: e[2], SpeedKmh: e[3], Class: int(e[4])})
	}
	return g
}

// ---- import ---------------------------------------------------------------

type element struct {
	Type  string            `json:"type"`
	ID    int64             `json:"id"`
	Lat   float64           `json:"lat"`
	Lon   float64           `json:"lon"`
	Nodes []int64           `json:"nodes"`
	Tags  map[string]string `json:"tags"`
}

type overpass struct {
	Elements []element `json:"elements"`
}

// ImportOptions tune the import.
type ImportOptions struct {
	Name    string
	ShapeKm float64 // keep a shape point at least this often along a road
	Source  string
}

// defaultSpeed is used when a way has no usable maxspeed tag. Values are
// typical for Luxembourg/central Europe.
var defaultSpeed = map[string]float64{
	"motorway": 120, "trunk": 90, "primary": 80, "secondary": 70,
	"motorway_link": 60, "trunk_link": 50, "primary_link": 40, "secondary_link": 40,
}

func classOf(hw string) int {
	switch strings.TrimSuffix(hw, "_link") {
	case "motorway", "trunk":
		return ClassMotorway
	case "primary":
		return ClassPrimary
	}
	return ClassSecondary
}

// parseSpeed reads maxspeed tags such as "90", "50 mph" or "FR:urban".
// It returns 0 when the tag isn't a number.
func parseSpeed(s string) float64 {
	s = strings.TrimSpace(strings.Split(s, ";")[0])
	mph := strings.HasSuffix(s, "mph")
	s = strings.TrimSpace(strings.TrimSuffix(s, "mph"))
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || v <= 0 || v > 200 {
		return 0
	}
	if mph {
		v *= 1.609
	}
	return v
}

func haversineKm(lat1, lon1, lat2, lon2 float64) float64 {
	const r = 6371.0
	p1, p2 := lat1*math.Pi/180, lat2*math.Pi/180
	dp, dl := p2-p1, (lon2-lon1)*math.Pi/180
	a := math.Sin(dp/2)*math.Sin(dp/2) + math.Cos(p1)*math.Cos(p2)*math.Sin(dl/2)*math.Sin(dl/2)
	return 2 * r * math.Asin(math.Sqrt(a))
}

// Import reads one or more Overpass JSON files (ways with their nodes, and
// optionally place nodes) and builds a Map. Steps:
//
//  1. Find junctions: nodes shared by two or more ways, plus way ends.
//  2. Walk each way and cut it into edges at junctions. Between junctions,
//     keep a shape point every ShapeKm so curves still look like curves,
//     and drop the rest. This shrinks the graph several times over without
//     changing any route.
//  3. Add each edge in the directions the way allows (oneway tags;
//     motorways are one-way by default).
//  4. Keep only the largest strongly connected component, so every node
//     can reach every other node. Fragments cut off at the border are dropped.
func Import(inputs []io.Reader, opt ImportOptions) (*Map, error) {
	var op overpass
	for i, r := range inputs {
		var part overpass
		if err := json.NewDecoder(r).Decode(&part); err != nil {
			return nil, fmt.Errorf("parse overpass json (input %d): %w", i+1, err)
		}
		op.Elements = append(op.Elements, part.Elements...)
	}
	if opt.ShapeKm <= 0 {
		opt.ShapeKm = 0.3
	}
	type ll struct{ lat, lon float64 }
	coords := map[int64]ll{}
	var ways []element
	var places []element
	for _, e := range op.Elements {
		switch e.Type {
		case "node":
			coords[e.ID] = ll{e.Lat, e.Lon}
			if e.Tags["place"] != "" && e.Tags["name"] != "" {
				places = append(places, e)
			}
		case "way":
			if _, ok := defaultSpeed[e.Tags["highway"]]; ok && len(e.Nodes) >= 2 {
				ways = append(ways, e)
			}
		}
	}
	if len(ways) == 0 {
		return nil, fmt.Errorf("no drivable ways in input")
	}

	// Projection: equirectangular around the middle latitude. Over a
	// region this size the distortion is well under 1%.
	minLat, maxLat, minLon := math.Inf(1), math.Inf(-1), math.Inf(1)
	for _, w := range ways {
		for _, id := range w.Nodes {
			c, ok := coords[id]
			if !ok {
				continue
			}
			minLat, maxLat, minLon = math.Min(minLat, c.lat), math.Max(maxLat, c.lat), math.Min(minLon, c.lon)
		}
	}
	midLat := (minLat + maxLat) / 2
	kmLon := 111.32 * math.Cos(midLat*math.Pi/180)
	const kmLat = 110.57
	project := func(c ll) (float64, float64) { return (c.lon - minLon) * kmLon, (maxLat - c.lat) * kmLat }

	// 1. junctions
	uses := map[int64]int{}
	for _, w := range ways {
		for i, id := range w.Nodes {
			uses[id]++
			if i == 0 || i == len(w.Nodes)-1 {
				uses[id]++ // ends always count as junctions
			}
		}
	}

	m := &Map{Name: opt.Name, Source: opt.Source, Lat0: maxLat, Lon0: minLon, KmLon: kmLon}
	index := map[int64]int{}
	nodeFor := func(id int64) int {
		if i, ok := index[id]; ok {
			return i
		}
		x, y := project(coords[id])
		index[id] = len(m.Nodes)
		m.Nodes = append(m.Nodes, [2]float64{round3(x), round3(y)})
		return index[id]
	}
	type key struct{ a, b int }
	best := map[key][5]float64{} // keep the fastest parallel edge
	addEdge := func(a, b int, km, speed float64, class int) {
		if a == b || km <= 0 {
			return
		}
		e := [5]float64{float64(a), float64(b), round3(km), speed, float64(class)}
		if old, ok := best[key{a, b}]; !ok || km/speed < old[2]/old[3] {
			best[key{a, b}] = e
		}
	}

	// 2 + 3. cut ways into edges
	for _, w := range ways {
		hw := w.Tags["highway"]
		speed := parseSpeed(w.Tags["maxspeed"])
		if speed == 0 {
			speed = defaultSpeed[hw]
		}
		class := classOf(hw)
		forward, backward := true, true
		switch w.Tags["oneway"] {
		case "yes", "true", "1":
			backward = false
		case "-1", "reverse":
			forward = false
		case "no", "false", "0":
		default:
			if hw == "motorway" || hw == "motorway_link" || w.Tags["junction"] == "roundabout" {
				backward = false
			}
		}
		var prev int64 = -1
		start, acc := -1, 0.0
		for _, id := range w.Nodes {
			c, ok := coords[id]
			if !ok {
				prev = -1 // the extract cut this way; restart after the gap
				start, acc = -1, 0
				continue
			}
			if prev >= 0 {
				p := coords[prev]
				acc += haversineKm(p.lat, p.lon, c.lat, c.lon)
			}
			prev = id
			keep := start < 0 || uses[id] >= 2 || acc >= opt.ShapeKm
			if !keep {
				continue
			}
			cur := nodeFor(id)
			if start >= 0 {
				if forward {
					addEdge(start, cur, acc, speed, class)
				}
				if backward {
					addEdge(cur, start, acc, speed, class)
				}
			}
			start, acc = cur, 0
		}
	}
	for _, e := range best {
		m.Edges = append(m.Edges, e)
	}

	// 4. largest strongly connected component, renumbered 0..n-1
	keepNodes := largestSCC(len(m.Nodes), m.Edges)
	remap := make([]int, len(m.Nodes))
	var nodes [][2]float64
	for i := range m.Nodes {
		remap[i] = -1
		if keepNodes[i] {
			remap[i] = len(nodes)
			nodes = append(nodes, m.Nodes[i])
		}
	}
	var edges [][5]float64
	for _, e := range m.Edges {
		a, b := remap[int(e[0])], remap[int(e[1])]
		if a >= 0 && b >= 0 {
			e[0], e[1] = float64(a), float64(b)
			edges = append(edges, e)
		}
	}
	sort.Slice(edges, func(i, j int) bool {
		if edges[i][0] != edges[j][0] {
			return edges[i][0] < edges[j][0]
		}
		return edges[i][1] < edges[j][1]
	})
	m.Nodes, m.Edges = nodes, edges

	for _, p := range places {
		kind := p.Tags["place"]
		if kind != "city" && kind != "town" && kind != "village" {
			continue
		}
		x, y := project(ll{p.Lat, p.Lon})
		m.Places = append(m.Places, Place{Name: p.Tags["name"], Kind: kind, X: round3(x), Y: round3(y)})
	}
	sort.Slice(m.Places, func(i, j int) bool { return m.Places[i].Name < m.Places[j].Name })
	return m, nil
}

func round3(x float64) float64 { return math.Round(x*1000) / 1000 }

// largestSCC marks the nodes of the largest strongly connected component,
// using Kosaraju's algorithm with explicit stacks (no recursion, so long
// roads can't overflow the stack).
func largestSCC(n int, edges [][5]float64) []bool {
	fwd := make([][]int, n)
	rev := make([][]int, n)
	for _, e := range edges {
		a, b := int(e[0]), int(e[1])
		fwd[a] = append(fwd[a], b)
		rev[b] = append(rev[b], a)
	}
	// Pass 1: order nodes by DFS finish time on the forward graph.
	seen := make([]bool, n)
	order := make([]int, 0, n)
	type frame struct{ v, i int }
	for s := 0; s < n; s++ {
		if seen[s] {
			continue
		}
		stack := []frame{{s, 0}}
		seen[s] = true
		for len(stack) > 0 {
			top := &stack[len(stack)-1]
			if top.i < len(fwd[top.v]) {
				w := fwd[top.v][top.i]
				top.i++
				if !seen[w] {
					seen[w] = true
					stack = append(stack, frame{w, 0})
				}
				continue
			}
			order = append(order, top.v)
			stack = stack[:len(stack)-1]
		}
	}
	// Pass 2: on the reversed graph, in reverse finish order, each DFS tree
	// is one strongly connected component.
	comp := make([]int, n)
	for i := range comp {
		comp[i] = -1
	}
	sizes := []int{}
	for i := n - 1; i >= 0; i-- {
		s := order[i]
		if comp[s] >= 0 {
			continue
		}
		c := len(sizes)
		sizes = append(sizes, 0)
		stack := []int{s}
		comp[s] = c
		for len(stack) > 0 {
			v := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			sizes[c]++
			for _, w := range rev[v] {
				if comp[w] < 0 {
					comp[w] = c
					stack = append(stack, w)
				}
			}
		}
	}
	bestC := 0
	for c, sz := range sizes {
		if sz > sizes[bestC] {
			bestC = c
		}
	}
	keep := make([]bool, n)
	for v := range keep {
		keep[v] = comp[v] == bestC
	}
	return keep
}
