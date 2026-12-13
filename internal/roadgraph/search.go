package roadgraph

import (
	"errors"
	"math"
	"sync"
)

// ErrNoPath means the destination can't be reached.
var ErrNoPath = errors.New("no path")

// Path is a route through the graph. Edge weight is travel time.
type Path struct {
	Nodes   []int   `json:"nodes"`
	Minutes float64 `json:"minutes"`
	Km      float64 `json:"km"`
	Visited int     `json:"visited"` // nodes taken off the heap (search effort)
}

// item and minHeap make a small binary heap keyed on prio. Stale entries
// are skipped when popped (lazy deletion), so there is no decrease-key.
type item struct {
	node int
	prio float64
}

type minHeap []item

func (h *minHeap) push(it item) {
	*h = append(*h, it)
	a := *h
	i := len(a) - 1
	for i > 0 {
		p := (i - 1) / 2
		if a[p].prio <= a[i].prio {
			break
		}
		a[p], a[i] = a[i], a[p]
		i = p
	}
}

func (h *minHeap) pop() item {
	a := *h
	top := a[0]
	last := len(a) - 1
	a[0] = a[last]
	a = a[:last]
	i := 0
	for {
		l, r, m := 2*i+1, 2*i+2, i
		if l < len(a) && a[l].prio < a[m].prio {
			m = l
		}
		if r < len(a) && a[r].prio < a[m].prio {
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

// Tree is the result of a one-to-all Dijkstra: best time, distance and
// parent node for every node reachable from Source.
//
// A reverse tree (Reverse = true, from CachedTreeTo) runs the other way:
// Minutes[v] is the time from v *to* Source, and Prev[v] is the next node
// on the way there.
type Tree struct {
	Source  int
	Minutes []float64 // +Inf if unreachable
	Km      []float64
	Prev    []int // -1 for the source and unreachable nodes
	Reverse bool
}

// PathFrom rebuilds the path from src to a reverse tree's Source.
func (t *Tree) PathFrom(src int) (Path, error) {
	if !t.Reverse {
		return Path{}, errors.New("PathFrom needs a reverse tree")
	}
	if math.IsInf(t.Minutes[src], 1) {
		return Path{}, ErrNoPath
	}
	var nodes []int
	for v := src; v != -1; v = t.Prev[v] {
		nodes = append(nodes, v)
	}
	return Path{Nodes: nodes, Minutes: t.Minutes[src], Km: t.Km[src]}, nil
}

// PathTo rebuilds the path from the tree's source to dst.
func (t *Tree) PathTo(dst int) (Path, error) {
	if t.Reverse {
		return Path{}, errors.New("PathTo needs a forward tree")
	}
	if math.IsInf(t.Minutes[dst], 1) {
		return Path{}, ErrNoPath
	}
	var nodes []int
	for v := dst; v != -1; v = t.Prev[v] {
		nodes = append(nodes, v)
	}
	for i, j := 0, len(nodes)-1; i < j; i, j = i+1, j-1 {
		nodes[i], nodes[j] = nodes[j], nodes[i]
	}
	return Path{Nodes: nodes, Minutes: t.Minutes[dst], Km: t.Km[dst]}, nil
}

// search is shared by Dijkstra and A*. h is the heuristic: a lower bound on
// minutes from a node to dst. With h == 0 this is plain Dijkstra. If dst < 0
// it explores the whole graph.
func (g *Graph) search(src, dst int, h func(int) float64) (*Tree, int) {
	return searchOn(g.Adj, src, dst, h)
}

// searchOn runs the search over adjacency lists adj: the graph's own, or
// its reverse.
func searchOn(adj [][]Edge, src, dst int, h func(int) float64) (*Tree, int) {
	n := len(adj)
	t := &Tree{Source: src, Minutes: make([]float64, n), Km: make([]float64, n), Prev: make([]int, n)}
	for i := range t.Minutes {
		t.Minutes[i] = math.Inf(1)
		t.Prev[i] = -1
	}
	done := make([]bool, n)
	t.Minutes[src] = 0
	heap := minHeap{{src, h(src)}}
	visited := 0
	for len(heap) > 0 {
		it := heap.pop()
		u := it.node
		if done[u] {
			continue // stale entry
		}
		done[u] = true
		visited++
		if u == dst {
			break
		}
		for _, e := range adj[u] {
			nt := t.Minutes[u] + e.Minutes()
			if nt < t.Minutes[e.To] {
				t.Minutes[e.To] = nt
				t.Km[e.To] = t.Km[u] + e.LengthKm
				t.Prev[e.To] = u
				heap.push(item{e.To, nt + h(e.To)})
			}
		}
	}
	return t, visited
}

func zero(int) float64 { return 0 }

// DijkstraAll returns the fastest-route tree from src to every node.
func (g *Graph) DijkstraAll(src int) *Tree {
	t, _ := g.search(src, -1, zero)
	return t
}

// CachedTree is DijkstraAll for sources that recur, such as charging
// stations: the road network doesn't change while the app runs, so each
// tree is computed once and shared. Callers must not modify the result.
// Concurrent first calls for the same source compute it only once.
func (g *Graph) CachedTree(src int) *Tree {
	g.cacheMu.Lock()
	if g.trees == nil {
		g.trees = map[int]*cachedTree{}
	}
	c := g.trees[src]
	if c == nil {
		c = &cachedTree{}
		g.trees[src] = c
	}
	g.cacheMu.Unlock()
	c.once.Do(func() { c.tree = g.DijkstraAll(src) })
	return c.tree
}

// CachedTreeTo is the reverse of CachedTree: the fastest route from every
// node to dst, computed once by searching backwards along reversed edges.
// With one cached per charging station, a trip's origin can look up its
// time to every station without searching the map from the origin.
func (g *Graph) CachedTreeTo(dst int) *Tree {
	g.cacheMu.Lock()
	if g.toTrees == nil {
		g.toTrees = map[int]*cachedTree{}
	}
	if g.rev == nil {
		g.rev = make([][]Edge, len(g.Adj))
		for _, es := range g.Adj {
			for _, e := range es {
				g.rev[e.To] = append(g.rev[e.To], Edge{From: e.To, To: e.From, LengthKm: e.LengthKm,
					SpeedKmh: e.SpeedKmh, Class: e.Class})
			}
		}
	}
	rev := g.rev
	c := g.toTrees[dst]
	if c == nil {
		c = &cachedTree{}
		g.toTrees[dst] = c
	}
	g.cacheMu.Unlock()
	c.once.Do(func() {
		c.tree, _ = searchOn(rev, dst, -1, zero)
		c.tree.Reverse = true
	})
	return c.tree
}

type cachedTree struct {
	once sync.Once
	tree *Tree
}

// Dijkstra finds the fastest route from src to dst.
func (g *Graph) Dijkstra(src, dst int) (Path, error) {
	t, visited := g.search(src, dst, zero)
	p, err := t.PathTo(dst)
	p.Visited = visited
	return p, err
}

// AStar finds the same fastest route as Dijkstra but searches toward the
// goal first. The heuristic (straight-line distance at the top speed of any
// road) never overestimates, so the result is still optimal.
func (g *Graph) AStar(src, dst int) (Path, error) {
	h := func(v int) float64 { return g.Dist(v, dst) / g.MaxSpeed * 60 }
	t, visited := g.search(src, dst, h)
	p, err := t.PathTo(dst)
	p.Visited = visited
	return p, err
}
