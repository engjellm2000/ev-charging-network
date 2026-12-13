package roadgraph

import (
	"math"
	"math/rand"
	"testing"
)

func TestGridIsConnected(t *testing.T) {
	g := GenerateGrid(DefaultGrid)
	tree := g.DijkstraAll(0)
	for v, m := range tree.Minutes {
		if math.IsInf(m, 1) {
			t.Fatalf("node %d unreachable from 0", v)
		}
	}
}

// A* must find routes exactly as fast as Dijkstra (its heuristic is
// admissible) while exploring fewer nodes.
func TestAStarMatchesDijkstra(t *testing.T) {
	g := GenerateGrid(DefaultGrid)
	r := rand.New(rand.NewSource(1))
	var dVisited, aVisited int
	for i := 0; i < 300; i++ {
		s, d := r.Intn(len(g.Nodes)), r.Intn(len(g.Nodes))
		dp, err := g.Dijkstra(s, d)
		if err != nil {
			t.Fatal(err)
		}
		ap, err := g.AStar(s, d)
		if err != nil {
			t.Fatal(err)
		}
		if math.Abs(dp.Minutes-ap.Minutes) > 1e-9 {
			t.Fatalf("%d->%d: dijkstra %.4f min, A* %.4f min", s, d, dp.Minutes, ap.Minutes)
		}
		if ap.Nodes[0] != s || ap.Nodes[len(ap.Nodes)-1] != d {
			t.Fatalf("A* path endpoints wrong: %v", ap.Nodes)
		}
		dVisited += dp.Visited
		aVisited += ap.Visited
	}
	if aVisited >= dVisited {
		t.Fatalf("A* visited %d nodes, Dijkstra %d; expected A* to explore less", aVisited, dVisited)
	}
	t.Logf("nodes visited over 300 queries: Dijkstra %d, A* %d (%.0f%%)", dVisited, aVisited, 100*float64(aVisited)/float64(dVisited))
}

func TestPathTimesAddUp(t *testing.T) {
	g := GenerateGrid(DefaultGrid)
	p, err := g.AStar(0, len(g.Nodes)-1)
	if err != nil {
		t.Fatal(err)
	}
	sum := 0.0
	for i := 1; i < len(p.Nodes); i++ {
		found := false
		for _, e := range g.Adj[p.Nodes[i-1]] {
			if e.To == p.Nodes[i] {
				sum += e.Minutes()
				found = true
			}
		}
		if !found {
			t.Fatalf("path uses missing edge %d->%d", p.Nodes[i-1], p.Nodes[i])
		}
	}
	if math.Abs(sum-p.Minutes) > 1e-9 {
		t.Fatalf("edge sum %.3f != path minutes %.3f", sum, p.Minutes)
	}
}

// On a map with one-way roads, a reverse tree's time from v to dst must be
// the forward search's time from v to dst, and its path must be drivable.
func TestReverseTreeMatchesForward(t *testing.T) {
	g := GenerateGrid(DefaultGrid)
	// Make some streets one-way by dropping one direction.
	for u := range g.Adj {
		if u%3 == 0 && len(g.Adj[u]) > 1 {
			g.Adj[u] = g.Adj[u][1:]
		}
	}
	rng := rand.New(rand.NewSource(5))
	n := len(g.Nodes)
	for i := 0; i < 20; i++ {
		dst := rng.Intn(n)
		rev := g.CachedTreeTo(dst)
		for j := 0; j < 20; j++ {
			src := rng.Intn(n)
			fwd := g.DijkstraAll(src)
			if math.Abs(fwd.Minutes[dst]-rev.Minutes[src]) > 1e-9 && !(math.IsInf(fwd.Minutes[dst], 1) && math.IsInf(rev.Minutes[src], 1)) {
				t.Fatalf("%d→%d: forward %v min, reverse %v min", src, dst, fwd.Minutes[dst], rev.Minutes[src])
			}
			p, err := rev.PathFrom(src)
			if err != nil {
				continue // unreachable both ways, checked above
			}
			if p.Nodes[0] != src || p.Nodes[len(p.Nodes)-1] != dst {
				t.Fatalf("path runs %d→%d, want %d→%d", p.Nodes[0], p.Nodes[len(p.Nodes)-1], src, dst)
			}
			total := 0.0
			for k := 0; k+1 < len(p.Nodes); k++ {
				best := math.Inf(1)
				for _, e := range g.Adj[p.Nodes[k]] {
					if e.To == p.Nodes[k+1] {
						best = math.Min(best, e.Minutes())
					}
				}
				if math.IsInf(best, 1) {
					t.Fatalf("path uses %d→%d, which is not a road in that direction", p.Nodes[k], p.Nodes[k+1])
				}
				total += best
			}
			if math.Abs(total-p.Minutes) > 1e-6 {
				t.Fatalf("path edges add up to %v min, tree says %v", total, p.Minutes)
			}
		}
	}
}
