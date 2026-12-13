package planner

import (
	"math"
	"math/rand"
	"testing"
	"time"
)

// The closed form must match the charge curve integrated numerically.
func TestChargeMinutesMatchesIntegral(t *testing.T) {
	v := Vehicle{BatteryKWh: 75, MaxChargeKW: 150}
	numeric := func(kw, a, b float64) float64 {
		p := math.Min(kw, v.MaxChargeKW)
		const n = 200000
		h := (b - a) / n
		mins := 0.0
		for i := 0; i < n; i++ {
			s := a + (float64(i)+0.5)*h // midpoint rule
			pw := p
			if s >= taperFrom {
				pw = p * (1 - 0.75*(s-taperFrom)/(1-taperFrom))
			}
			mins += v.BatteryKWh * h / pw * 60
		}
		return mins
	}
	for _, c := range [][3]float64{{150, 0.1, 0.8}, {150, 0.8, 1}, {50, 0.35, 0.95}, {350, 0.79, 0.81}, {22, 0.5, 0.55}} {
		got, want := ChargeMinutes(v, c[0], c[1], c[2]), numeric(c[0], c[1], c[2])
		if math.Abs(got-want) > 1e-6*want {
			t.Errorf("%v kW %.2f→%.2f: closed form %.6f min, numeric %.6f", c[0], c[1], c[2], got, want)
		}
	}
}

// naiveEarliestFree is the original linear scan, kept as the reference.
func naiveEarliestFree(ivs []Interval, t time.Time, dur, maxWait time.Duration) (time.Time, bool) {
	cand := t.Truncate(time.Minute)
	if cand.Before(t) {
		cand = cand.Add(time.Minute)
	}
	for _, iv := range ivs {
		if !iv.End.After(cand) {
			continue
		}
		if !iv.Start.Before(cand.Add(dur)) {
			break
		}
		cand = iv.End
	}
	if cand.Sub(t) > maxWait {
		return time.Time{}, false
	}
	return cand, true
}

// The binary search must give the same answer as the scan, including on
// schedules with overlapping and out-of-order intervals.
func TestEarliestFreeMatchesScan(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	t0 := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	for round := 0; round < 200; round++ {
		sc := Schedule{}
		for i := 0; i < rng.Intn(40); i++ {
			s := t0.Add(time.Duration(rng.Intn(600)) * time.Minute)
			sc.Add(1, s, s.Add(time.Duration(1+rng.Intn(120))*time.Minute))
		}
		for q := 0; q < 50; q++ {
			at := t0.Add(time.Duration(rng.Intn(700*60)) * time.Second)
			dur := time.Duration(5+rng.Intn(60)) * time.Minute
			wait := time.Duration(rng.Intn(90)) * time.Minute
			gs, gok := sc.EarliestFree(1, at, dur, wait)
			ws, wok := naiveEarliestFree(sc[1], at, dur, wait)
			if gs != ws || gok != wok {
				t.Fatalf("round %d: got %v %v, scan says %v %v", round, gs, gok, ws, wok)
			}
		}
	}
}
