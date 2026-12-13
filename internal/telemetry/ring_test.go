package telemetry

import (
	"math"
	"testing"
	"time"
)

func TestRingWrapsAndKeepsNewest(t *testing.T) {
	r := NewRing[int](3)
	for i := 1; i <= 5; i++ {
		r.Push(i)
	}
	if r.Len() != 3 || r.At(0) != 5 || r.At(2) != 3 {
		t.Fatalf("len %d at0 %d at2 %d", r.Len(), r.At(0), r.At(2))
	}
	got := r.Snapshot()
	if len(got) != 3 || got[0] != 3 || got[1] != 4 || got[2] != 5 {
		t.Fatalf("snapshot %v, want [3 4 5]", got)
	}
}

func TestMovingAvgMatchesNaive(t *testing.T) {
	m := NewMovingAvg(4)
	var all []float64
	for i := 0; i < 50; i++ {
		v := math.Sin(float64(i)) * 10
		all = append(all, v)
		got := m.Add(v)
		lo := max(0, len(all)-4)
		sum := 0.0
		for _, x := range all[lo:] {
			sum += x
		}
		want := sum / float64(len(all)-lo)
		if math.Abs(got-want) > 1e-9 {
			t.Fatalf("step %d: got %.6f want %.6f", i, got, want)
		}
	}
}

func TestWindowIsTimeBased(t *testing.T) {
	r := NewRing[Reading](100)
	base := time.Now()
	for i := 0; i < 60; i++ { // a reading every 2 s for 2 minutes
		r.Push(Reading{TS: base.Add(time.Duration(i*2) * time.Second), PowerKW: float64(i), TempC: 20})
	}
	w := Window(r, 10*time.Second) // newest at 118 s; window covers 108..118 s = 6 readings
	if w.N != 6 {
		t.Fatalf("window n = %d, want 6", w.N)
	}
	if w.MaxPower != 59 || math.Abs(w.AvgPower-56.5) > 1e-9 {
		t.Fatalf("avg %.2f max %.2f", w.AvgPower, w.MaxPower)
	}
}

// The alarm needs the smoothed temperature to cross the line, and
// hysteresis stops it flapping.
func TestOverheatHysteresis(t *testing.T) {
	l := NewLive(100, 5)
	now := time.Now()
	var events []bool
	feed := func(temp float64, n int) {
		for i := 0; i < n; i++ {
			now = now.Add(2 * time.Second)
			if tr := l.add(Reading{ChargerID: 1, TS: now, TempC: temp}); tr != nil {
				events = append(events, tr.Overheated)
			}
		}
	}
	feed(40, 5)
	feed(95, 1) // one spike: average stays below 70
	feed(40, 5)
	if len(events) != 0 {
		t.Fatalf("single spike raised an alarm: %v", events)
	}
	feed(90, 6) // sustained heat
	feed(60, 6) // cooling, but 60 is above the recovery threshold
	feed(40, 6) // properly cool
	if len(events) != 2 || !events[0] || events[1] {
		t.Fatalf("events %v, want [true false]", events)
	}
}
