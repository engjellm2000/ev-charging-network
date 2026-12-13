// Package roadgraph holds the road network and the shortest-path searches
// over it (Dijkstra and A*).
package roadgraph

import (
	"context"
	"math"
	"math/rand"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Node struct {
	ID int     `json:"id"`
	X  float64 `json:"x"` // km
	Y  float64 `json:"y"` // km
}

type Edge struct {
	From     int     `json:"from"`
	To       int     `json:"to"`
	LengthKm float64 `json:"length_km"`
	SpeedKmh float64 `json:"speed_kmh"`
	Class    int     `json:"class"` // 0 motorway/trunk, 1 primary, 2 secondary or local
}

// Minutes is the travel time of the edge in minutes.
func (e Edge) Minutes() float64 { return e.LengthKm / e.SpeedKmh * 60 }

// Graph is a directed graph stored as adjacency lists. Nodes are indexed by
// position, and Node.ID always equals its index.
type Graph struct {
	// Shortest-path trees from fixed sources (see CachedTree).
	cacheMu sync.Mutex
	trees   map[int]*cachedTree // from a source (CachedTree)
	toTrees map[int]*cachedTree // to a destination (CachedTreeTo)
	rev     [][]Edge            // edges reversed, built on first use

	Nodes    []Node
	Adj      [][]Edge
	MaxSpeed float64 // used by the A* heuristic
}

// AddEdge adds one directed edge.
func (g *Graph) AddEdge(e Edge) {
	g.cacheMu.Lock()
	g.trees, g.toTrees, g.rev = nil, nil, nil // stale once the graph changes
	g.cacheMu.Unlock()
	g.Adj[e.From] = append(g.Adj[e.From], e)
	if e.SpeedKmh > g.MaxSpeed {
		g.MaxSpeed = e.SpeedKmh
	}
}

// Edges returns every directed edge.
func (g *Graph) Edges() []Edge {
	var out []Edge
	for _, es := range g.Adj {
		out = append(out, es...)
	}
	return out
}

// Dist is the straight-line distance between two nodes in km.
func (g *Graph) Dist(a, b int) float64 {
	dx := g.Nodes[a].X - g.Nodes[b].X
	dy := g.Nodes[a].Y - g.Nodes[b].Y
	return math.Hypot(dx, dy)
}

// Nearest returns the node closest to (x, y).
func (g *Graph) Nearest(x, y float64) int {
	best, bestD := 0, math.Inf(1)
	for _, n := range g.Nodes {
		if d := math.Hypot(n.X-x, n.Y-y); d < bestD {
			best, bestD = n.ID, d
		}
	}
	return best
}

// GridConfig describes the made-up region.
type GridConfig struct {
	W, H         int     // intersections across and down
	SpacingKm    float64 // distance between neighbouring intersections
	HighwayEvery int     // every Nth row and column is a highway
	RemoveFrac   float64 // share of local roads removed, to make blocks and detours
	Seed         int64
}

// DefaultGrid is a 36 x 24 region of about 140 x 92 km. It's large enough
// that crossing it needs a charging stop when the battery starts low.
var DefaultGrid = GridConfig{W: 36, H: 24, SpacingKm: 4, HighwayEvery: 7, RemoveFrac: 0.18, Seed: 42}

// GenerateGrid builds a reproducible region: a jittered grid of local roads
// (50 km/h), faster highways on some rows and columns (110 km/h), and some
// local roads removed. All roads are two-way, and the graph stays connected.
func GenerateGrid(c GridConfig) *Graph {
	r := rand.New(rand.NewSource(c.Seed))
	g := &Graph{}
	id := func(x, y int) int { return y*c.W + x }
	for y := 0; y < c.H; y++ {
		for x := 0; x < c.W; x++ {
			jx, jy := (r.Float64()-0.5)*c.SpacingKm*0.35, (r.Float64()-0.5)*c.SpacingKm*0.35
			if x%c.HighwayEvery == 0 {
				jx = 0
			}
			if y%c.HighwayEvery == 0 {
				jy = 0
			}
			g.Nodes = append(g.Nodes, Node{ID: id(x, y), X: float64(x)*c.SpacingKm + jx, Y: float64(y)*c.SpacingKm + jy})
		}
	}
	g.Adj = make([][]Edge, len(g.Nodes))

	// Union-find keeps the graph connected while roads are removed: a road
	// may be dropped only if its two ends are already joined some other way.
	// Highways are added first and never removed.
	parent := make([]int, len(g.Nodes))
	for i := range parent {
		parent[i] = i
	}
	var find func(int) int
	find = func(a int) int {
		for parent[a] != a {
			parent[a] = parent[parent[a]]
			a = parent[a]
		}
		return a
	}
	type cand struct {
		a, b    int
		highway bool
	}
	var cands []cand
	for y := 0; y < c.H; y++ {
		for x := 0; x < c.W; x++ {
			if x+1 < c.W {
				cands = append(cands, cand{id(x, y), id(x+1, y), y%c.HighwayEvery == 0})
			}
			if y+1 < c.H {
				cands = append(cands, cand{id(x, y), id(x, y+1), x%c.HighwayEvery == 0})
			}
		}
	}
	r.Shuffle(len(cands), func(i, j int) { cands[i], cands[j] = cands[j], cands[i] })
	// Highways first, then local roads, so highways always join the union.
	ordered := make([]cand, 0, len(cands))
	for _, cd := range cands {
		if cd.highway {
			ordered = append(ordered, cd)
		}
	}
	for _, cd := range cands {
		if !cd.highway {
			ordered = append(ordered, cd)
		}
	}
	for _, cd := range ordered {
		ra, rb := find(cd.a), find(cd.b)
		if !cd.highway && ra == rb && r.Float64() < c.RemoveFrac {
			continue // safe to drop: still connected through other roads
		}
		parent[ra] = rb
		speed, class := 50.0, 2
		if cd.highway {
			speed, class = 110, 0
		}
		l := g.Dist(cd.a, cd.b) * 1.05 // roads are never perfectly straight
		g.AddEdge(Edge{From: cd.a, To: cd.b, LengthKm: l, SpeedKmh: speed, Class: class})
		g.AddEdge(Edge{From: cd.b, To: cd.a, LengthKm: l, SpeedKmh: speed, Class: class})
	}
	return g
}

// Save writes the graph into road_nodes / road_edges, replacing what was there.
func (g *Graph) Save(ctx context.Context, tx pgx.Tx) error {
	if _, err := tx.Exec(ctx, `TRUNCATE road_edges, road_nodes CASCADE`); err != nil {
		return err
	}
	nodeRows := make([][]any, len(g.Nodes))
	for i, n := range g.Nodes {
		nodeRows[i] = []any{n.ID, n.X, n.Y}
	}
	if _, err := tx.CopyFrom(ctx, pgx.Identifier{"road_nodes"}, []string{"id", "x_km", "y_km"}, pgx.CopyFromRows(nodeRows)); err != nil {
		return err
	}
	var edgeRows [][]any
	for _, e := range g.Edges() {
		edgeRows = append(edgeRows, []any{e.From, e.To, e.LengthKm, e.SpeedKmh, e.Class})
	}
	_, err := tx.CopyFrom(ctx, pgx.Identifier{"road_edges"}, []string{"from_node", "to_node", "length_km", "speed_kmh", "class"}, pgx.CopyFromRows(edgeRows))
	return err
}

// Load reads the graph from the database. Node ids must be 0..n-1.
func Load(ctx context.Context, pool *pgxpool.Pool) (*Graph, error) {
	g := &Graph{}
	rows, err := pool.Query(ctx, `SELECT id, x_km, y_km FROM road_nodes ORDER BY id`)
	if err != nil {
		return nil, err
	}
	nodes, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Node, error) {
		var n Node
		err := r.Scan(&n.ID, &n.X, &n.Y)
		return n, err
	})
	if err != nil {
		return nil, err
	}
	g.Nodes = nodes
	g.Adj = make([][]Edge, len(nodes))
	rows, err = pool.Query(ctx, `SELECT from_node, to_node, length_km, speed_kmh, class FROM road_edges`)
	if err != nil {
		return nil, err
	}
	edges, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Edge, error) {
		var e Edge
		err := r.Scan(&e.From, &e.To, &e.LengthKm, &e.SpeedKmh, &e.Class)
		return e, err
	})
	if err != nil {
		return nil, err
	}
	for _, e := range edges {
		g.AddEdge(e)
	}
	return g, nil
}
