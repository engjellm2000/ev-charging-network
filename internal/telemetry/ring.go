// Package telemetry simulates charger readings, keeps recent ones in
// memory, stores them in day partitions, and rolls them up.
package telemetry

import "time"

// Reading is one sample from one charger.
type Reading struct {
	ChargerID int       `json:"charger_id"`
	TS        time.Time `json:"ts"`
	PowerKW   float64   `json:"power_kw"`
	TempC     float64   `json:"temp_c"`
	Status    int16     `json:"status"` // 0 idle, 1 charging, 2 fault
}

// Ring is a fixed-size circular buffer. Once full, each Push overwrites the
// oldest item. Memory stays constant however long the app runs.
type Ring[T any] struct {
	buf  []T
	head int // index where the next Push goes
	size int
}

func NewRing[T any](capacity int) *Ring[T] {
	return &Ring[T]{buf: make([]T, capacity)}
}

func (r *Ring[T]) Push(v T) {
	r.buf[r.head] = v
	r.head = (r.head + 1) % len(r.buf)
	if r.size < len(r.buf) {
		r.size++
	}
}

func (r *Ring[T]) Len() int { return r.size }
func (r *Ring[T]) Cap() int { return len(r.buf) }

// At returns the i-th newest item: At(0) is the latest.
func (r *Ring[T]) At(i int) T {
	return r.buf[(r.head-1-i+2*len(r.buf))%len(r.buf)]
}

// Snapshot copies the contents, oldest first.
func (r *Ring[T]) Snapshot() []T {
	out := make([]T, r.size)
	for i := 0; i < r.size; i++ {
		out[r.size-1-i] = r.At(i)
	}
	return out
}

// MovingAvg is the mean of the last N values, updated in O(1): it keeps a
// running sum, and each new value replaces the one falling out of the window.
type MovingAvg struct {
	ring *Ring[float64]
	sum  float64
}

func NewMovingAvg(n int) *MovingAvg { return &MovingAvg{ring: NewRing[float64](n)} }

func (m *MovingAvg) Add(v float64) float64 {
	if m.ring.Len() == m.ring.Cap() {
		m.sum -= m.ring.At(m.ring.Cap() - 1) // the oldest value, about to be overwritten
	}
	m.ring.Push(v)
	m.sum += v
	return m.Value()
}

func (m *MovingAvg) Value() float64 {
	if m.ring.Len() == 0 {
		return 0
	}
	return m.sum / float64(m.ring.Len())
}

func (m *MovingAvg) Full() bool { return m.ring.Len() == m.ring.Cap() }

// WindowStats summarises the readings in a time window that ends at the
// newest reading.
type WindowStats struct {
	N        int     `json:"n"`
	AvgPower float64 `json:"avg_power_kw"`
	MaxPower float64 `json:"max_power_kw"`
	AvgTemp  float64 `json:"avg_temp_c"`
	MaxTemp  float64 `json:"max_temp_c"`
}

// Window walks back from the newest reading until it leaves the window
// (O(items in window)). Unlike MovingAvg, the window is in time rather than
// in samples, so a gap in readings doesn't stretch it.
func Window(r *Ring[Reading], d time.Duration) WindowStats {
	var s WindowStats
	if r.Len() == 0 {
		return s
	}
	cutoff := r.At(0).TS.Add(-d)
	for i := 0; i < r.Len(); i++ {
		x := r.At(i)
		if x.TS.Before(cutoff) {
			break
		}
		s.N++
		s.AvgPower += x.PowerKW
		s.AvgTemp += x.TempC
		s.MaxPower = max(s.MaxPower, x.PowerKW)
		s.MaxTemp = max(s.MaxTemp, x.TempC)
	}
	s.AvgPower /= float64(s.N)
	s.AvgTemp /= float64(s.N)
	return s
}
