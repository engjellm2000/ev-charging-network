package osm

import (
	"io"
	"math"
	"strings"
	"testing"
)

// A tiny hand-made extract: a two-way primary road A-B-C, a one-way
// motorway C->D, and a dead-end one-way stub E->A that can't be left.
const sample = `{"elements":[
 {"type":"node","id":1,"lat":49.60,"lon":6.10},
 {"type":"node","id":2,"lat":49.61,"lon":6.10},
 {"type":"node","id":3,"lat":49.62,"lon":6.10},
 {"type":"node","id":4,"lat":49.63,"lon":6.10},
 {"type":"node","id":5,"lat":49.59,"lon":6.10},
 {"type":"node","id":9,"lat":49.615,"lon":6.11,"tags":{"place":"town","name":"Sampletown"}},
 {"type":"way","id":10,"nodes":[1,2,3],"tags":{"highway":"primary","maxspeed":"90"}},
 {"type":"way","id":11,"nodes":[3,4],"tags":{"highway":"motorway"}},
 {"type":"way","id":12,"nodes":[4,3],"tags":{"highway":"motorway"}},
 {"type":"way","id":13,"nodes":[5,1],"tags":{"highway":"secondary","oneway":"yes"}}
]}`

func TestImport(t *testing.T) {
	m, err := Import([]io.Reader{strings.NewReader(sample)}, ImportOptions{Name: "t", ShapeKm: 5})
	if err != nil {
		t.Fatal(err)
	}
	// Node 2 is mid-way and not a junction, and ShapeKm is large, so it is
	// dropped. Node 5 can be left but never reached, so it isn't in the
	// strongly connected part. That leaves 1, 3 and 4.
	if len(m.Nodes) != 3 {
		t.Fatalf("nodes %v, want 3", m.Nodes)
	}
	g := m.Graph()
	p, err := g.Dijkstra(0, 2)
	if err != nil {
		t.Fatal(err)
	}
	// 1 -> 3 is about 2.2 km at 90 km/h, 3 -> 4 about 1.1 km at 120 km/h.
	if math.Abs(p.Km-3.34) > 0.05 {
		t.Fatalf("route km %.3f, want about 3.34", p.Km)
	}
	if len(m.Places) != 1 || m.Places[0].Name != "Sampletown" {
		t.Fatalf("places %+v", m.Places)
	}
}

func TestParseSpeed(t *testing.T) {
	for in, want := range map[string]float64{"90": 90, "50 mph": 80.45, "FR:urban": 0, "130;110": 130, "": 0} {
		if got := parseSpeed(in); math.Abs(got-want) > 0.01 {
			t.Errorf("%q: got %v want %v", in, got, want)
		}
	}
}

func TestEmbeddedLuxembourgIsConnected(t *testing.T) {
	m, err := Load("luxembourg")
	if err != nil {
		t.Fatal(err)
	}
	g := m.Graph()
	tree := g.DijkstraAll(0)
	for v, d := range tree.Minutes {
		if math.IsInf(d, 1) {
			t.Fatalf("node %d unreachable", v)
		}
	}
	t.Logf("%d nodes, %d edges, %d places", len(m.Nodes), len(m.Edges), len(m.Places))
}
